import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaConnectionError
from aiokafka.structs import ConsumerRecord
from prometheus_client import REGISTRY

from jobs.outbox_relay import publish_batch, update_outbox_metrics
from moderation_events import DLQ_TOPIC, REQUESTS_TOPIC, ModerationRequestEvent
from repositories.moderation_tasks import ModerationTaskRepository
from services import moderation
from services.moderation import ModerationService
from settings import ModelSettings
from storage.moderation_tasks import PostgresModerationStorage
from workers import moderation_worker

pytestmark = pytest.mark.integration


def task_repository(pool, cache):
    return ModerationTaskRepository(PostgresModerationStorage(pool), cache)


@pytest.fixture
def producer():
    return Mock(spec=AIOKafkaProducer)


@pytest.fixture
async def queued_task(pool, cache, db_connection, db_advertisement):
    repository = task_repository(pool, cache)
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
    consumer.stop_signal = asyncio.Event()
    consumer.records = [message]

    async def getmany(**kwargs):
        if not consumer.records:
            consumer.stop_signal.set()
            return {}
        return {TopicPartition(message.topic, message.partition): [consumer.records.pop(0)]}

    consumer.getmany.side_effect = getmany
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
    assert (await task_repository(pool, cache).get_result(task_id)).status == 'pending'
    duplicates = REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"})
    completed = REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"})
    consumer.records = [message, message]

    await moderation_worker.consume(consumer, pool, producer, service, cache, consumer.stop_signal)

    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"}) - duplicates == 1
    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"}) - completed == 1
    service.predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    event = ModerationRequestEvent.model_validate_json(message.value)
    assert await db_connection.fetchval("SELECT event_id FROM processed_events") == event.event_id
    result = await task_repository(pool, cache).get_result(task_id)
    assert (result.status, result.is_violation) == ("completed", True)
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(REQUESTS_TOPIC, 2): 14})


async def test_worker_retries_timeouts(pool, cache, producer, service, consumer, queued_task, db_connection, sleep):
    task_id, _ = queued_task
    service.predict.side_effect = [TimeoutError(), TimeoutError(), True]
    before = REGISTRY.get_sample_value("moderation_retries_total")

    await moderation_worker.consume(consumer, pool, producer, service, cache, consumer.stop_signal)

    result = await task_repository(pool, cache).get_result(task_id)
    assert (result.status, result.is_violation) == ("completed", True)
    assert service.predict.call_count == 3
    assert sleep.await_count == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("delete_item", [True, False], ids=["permanent", "retry_exhausted"])
async def test_worker_sends_failure_to_dlq_before_commit(
    delete_item, pool, cache, producer, service, consumer, queued_task, db_advertisement, db_connection, sleep
):
    task_id, message = queued_task
    assert (await task_repository(pool, cache).get_result(task_id)).status == 'pending'
    if delete_item:
        await db_connection.execute("DELETE FROM advertisements WHERE id = $1", db_advertisement.id)
    else:
        service.predict.side_effect = moderation_worker.TemporaryModerationError("model unavailable")

    async def check_commit(offsets):
        producer.send_and_wait.assert_awaited_once()
        result = await task_repository(pool, cache).get_result(task_id)
        assert result.status == "failed"
        assert result.is_violation is None
        assert result.error_message
        assert offsets == {TopicPartition(REQUESTS_TOPIC, 2): 14}

    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq_count = REGISTRY.get_sample_value("moderation_dlq_total")
    e2e = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    failures = REGISTRY.get_sample_value("moderation_messages_total", {"status": "failed"})
    consumer.commit.side_effect = check_commit
    await moderation_worker.consume(consumer, pool, producer, service, cache, consumer.stop_signal)

    consumer.commit.assert_awaited_once()
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == (0 if delete_item else 2)
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq_count == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - e2e == 1
    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "failed"}) - failures == 1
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

    before = REGISTRY.get_sample_value("moderation_dlq_total")
    with pytest.raises(KafkaConnectionError):
        await moderation_worker.consume(consumer, pool, producer, service, cache, consumer.stop_signal)

    assert REGISTRY.get_sample_value("moderation_dlq_total") == before
    consumer.commit.assert_not_awaited()
    result = await task_repository(pool, cache).get_result(task_id)
    assert result.status == "pending"
    assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 0


async def test_worker_model_timeout_is_temporary(
    pool, cache, queued_task, monkeypatch,
):
    monkeypatch.setattr(moderation, "sleep", asyncio.sleep)
    service = ModerationService(ModelSettings(delay_min_s=0.05, delay_max_s=0.05, timeout_s=0.005))
    _, message = queued_task
    event = ModerationRequestEvent.model_validate_json(message.value)

    with pytest.raises(moderation_worker.TemporaryModerationError, match="timed out"):
        await moderation_worker.process_event(pool, event, service, cache)
    assert (await task_repository(pool, cache).get_result(event.task_id)).status == "pending"


async def test_outbox_metrics_follow_publication(pool, producer, db_connection, queued_task):
    await db_connection.execute("UPDATE outbox SET created_at = now() - INTERVAL '30 seconds'")
    await update_outbox_metrics(pool)
    pending = REGISTRY.get_sample_value("outbox_unpublished")
    age = REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds")
    assert age >= 30

    assert await publish_batch(pool, producer) == 1
    await update_outbox_metrics(pool)
    assert pending - REGISTRY.get_sample_value("outbox_unpublished") == 1
    assert REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") == 0


async def test_redelivery_after_restart_uses_database(
    pool, cache, producer, service, queued_task, db_connection,
):
    task_id, message = queued_task
    await moderation_worker.handle_message(pool, producer, message, service, cache)
    await moderation_worker.handle_message(pool, producer, message, service, cache)
    service.predict.assert_awaited_once()
    assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 1
    assert (await task_repository(pool, cache).get_result(task_id)).status == "completed"
