import json
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaConnectionError
from aiokafka.structs import ConsumerRecord

from jobs import moderation_worker
from jobs.outbox_relay import publish_batch
from moderation_events import DLQ_TOPIC, REQUESTS_TOPIC, ModerationRequestEvent
from repositories.moderation_tasks import ModerationTaskRepository
from services.moderation import ModerationService
from storage.moderation_tasks import PostgresModerationStorage

pytestmark = pytest.mark.integration


@pytest.fixture
def producer():
    return Mock(spec=AIOKafkaProducer)


@pytest.fixture
async def queued_task(pool, cache, db_connection, db_advertisement):
    repository = ModerationTaskRepository(PostgresModerationStorage(pool), cache)
    task_id = await repository.enqueue(db_advertisement.id)
    row = await db_connection.fetchrow("SELECT key, payload FROM outbox")
    return task_id, ConsumerRecord(
        topic=REQUESTS_TOPIC,
        partition=2,
        offset=13,
        timestamp=0,
        timestamp_type=0,
        key=row["key"].encode(),
        value=row["payload"].encode(),
        checksum=None,
        serialized_key_size=len(row["key"]),
        serialized_value_size=len(row["payload"]),
        headers=(),
    )


@pytest.fixture
def consumer(queued_task):
    _, message = queued_task
    consumer = MagicMock(spec=AIOKafkaConsumer)
    consumer.__aiter__.return_value = [message]
    return consumer


@pytest.fixture
def service():
    return Mock(predict=AsyncMock(wraps=ModerationService().predict))


@pytest.fixture
def sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(moderation_worker.asyncio, "sleep", sleep)
    return sleep


async def test_relay_publishes_only_unpublished(pool, producer, db_connection, queued_task):
    _, message = queued_task
    published_id = await db_connection.fetchval(
        """
        INSERT INTO outbox (event_id, topic, key, payload, published_at)
        VALUES (gen_random_uuid(), $1, 'published', '{}'::jsonb, now() - INTERVAL '1 hour')
        RETURNING event_id
        """,
        REQUESTS_TOPIC,
    )
    existing_timestamp = await db_connection.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", published_id
    )

    assert await publish_batch(pool, producer) == 1
    assert await publish_batch(pool, producer) == 0
    call = producer.send_and_wait
    call.assert_awaited_once()
    assert call.call_args.args == (REQUESTS_TOPIC,)
    assert call.call_args.kwargs["key"] == message.key
    assert json.loads(call.call_args.kwargs["value"]) == json.loads(message.value)
    assert await db_connection.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", published_id
    ) == existing_timestamp
    assert not await db_connection.fetchval("SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL)")


async def test_relay_retries_record_after_publish_failure(pool, producer, db_connection, queued_task):
    producer.send_and_wait.side_effect = [KafkaConnectionError("offline"), None]

    with pytest.raises(KafkaConnectionError):
        await publish_batch(pool, producer)
    assert await db_connection.fetchval("SELECT published_at FROM outbox") is None

    assert await publish_batch(pool, producer) == 1
    assert producer.send_and_wait.await_count == 2
    assert await db_connection.fetchval("SELECT published_at FROM outbox") is not None


async def test_worker_skips_duplicate(pool, cache, producer, service, consumer, queued_task, db_connection):
    task_id, message = queued_task
    assert (await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)).status == 'pending'
    consumer.__aiter__.return_value = [message, message]

    await moderation_worker.consume(consumer, pool, producer, service, cache)

    service.predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    event = ModerationRequestEvent.model_validate_json(message.value)
    assert await db_connection.fetchval("SELECT event_id FROM processed_events") == event.event_id
    result = await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)
    assert (result.status, result.is_violation) == ("completed", True)
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(REQUESTS_TOPIC, 2): 14})


async def test_worker_retries_timeouts(pool, cache, producer, service, consumer, queued_task, db_connection, sleep):
    task_id, _ = queued_task
    service.predict.side_effect = [TimeoutError(), TimeoutError(), True]

    await moderation_worker.consume(consumer, pool, producer, service, cache)

    result = await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)
    assert (result.status, result.is_violation) == ("completed", True)
    assert service.predict.call_count == 3
    assert sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("delete_item", [True, False], ids=["permanent", "retry_exhausted"])
async def test_worker_sends_failure_to_dlq_before_commit(
    delete_item, pool, cache, producer, service, consumer, queued_task, db_advertisement, db_connection, sleep
):
    task_id, message = queued_task
    assert (await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)).status == 'pending'
    if delete_item:
        await db_connection.execute("DELETE FROM advertisements WHERE id = $1", db_advertisement.id)
    else:
        service.predict.side_effect = moderation_worker.TemporaryModerationError("model unavailable")

    async def check_commit(offsets):
        producer.send_and_wait.assert_awaited_once()
        result = await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)
        assert result.status == "failed"
        assert result.is_violation is None
        assert result.error_message
        assert offsets == {TopicPartition(REQUESTS_TOPIC, 2): 14}

    consumer.commit.side_effect = check_commit
    await moderation_worker.consume(consumer, pool, producer, service, cache)

    consumer.commit.assert_awaited_once()
    assert sleep.await_count == (0 if delete_item else 2)
    assert service.predict.call_count == (0 if delete_item else 3)
    (topic,), send = producer.send_and_wait.call_args
    assert topic == DLQ_TOPIC
    assert send["key"] == message.key
    dlq = json.loads(send["value"])
    assert dlq["original_message"] == json.loads(message.value)
    assert dlq["error_type"] == (
        "PermanentModerationError" if delete_item else "TemporaryModerationError"
    )
    assert dlq["attempts"] == (1 if delete_item else 3)
    assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (REQUESTS_TOPIC, 2, 13)
    assert dlq["failed_at"]


async def test_failed_dlq_publish_does_not_commit(
    pool, cache, producer, service, consumer, queued_task, db_connection
):
    task_id, _ = queued_task
    service.predict.side_effect = moderation_worker.PermanentModerationError("invalid input")
    producer.send_and_wait.side_effect = KafkaConnectionError("offline")

    with pytest.raises(KafkaConnectionError):
        await moderation_worker.consume(consumer, pool, producer, service, cache)

    consumer.commit.assert_not_awaited()
    result = await ModerationTaskRepository(PostgresModerationStorage(pool), cache).get_result(task_id)
    assert result.status == "pending"
    assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 0
