import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from moderation_events import DLQ_TOPIC, REQUESTS_TOPIC
from workers import moderation_worker as worker


@pytest.mark.parametrize(
    ("attempt", "expected"), [(0, 0.5), (1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0), (50, 8.0)]
)
@pytest.mark.parametrize("jitter_fraction", [0, 0.5, 1])
def test_backoff_delay(attempt, expected, jitter_fraction, monkeypatch):
    uniform = Mock(return_value=worker.BACKOFF_JITTER * jitter_fraction)
    monkeypatch.setattr(worker.random, "uniform", uniform)

    assert worker.backoff_delay(attempt) == expected + worker.BACKOFF_JITTER * jitter_fraction
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER)


@pytest.mark.parametrize(
    ("value", "original"),
    [
        (None, None),
        (b"{broken", "{broken"),
        (b'{"item_id": NaN}', '{"item_id": NaN}'),
        (b"\xff", {"encoding": "base64", "data": "/w=="}),
    ],
)
async def test_invalid_message_without_task_goes_to_dlq(value, original):
    message = SimpleNamespace(topic=REQUESTS_TOPIC, partition=1, offset=3, key=b"9", value=value,
                              headers=[("trace_id", b"test-dlq")])
    producer = Mock(send_and_wait=AsyncMock())
    pool, service = Mock(), Mock()

    await worker.handle_message(pool, producer, message, service, Mock())

    producer.send_and_wait.assert_awaited_once()
    (topic,), send = producer.send_and_wait.call_args
    assert topic == DLQ_TOPIC
    assert send["key"] == b"9"
    assert send["headers"] == [("trace_id", b"test-dlq")]
    payload = json.loads(send["value"])
    assert payload["original_message"] == original
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["attempts"] == 1
    pool.acquire.assert_not_called()
    service.predict.assert_not_called()


async def test_shutdown_drains_only_current_message(monkeypatch):
    import asyncio

    from aiokafka import TopicPartition

    stop = asyncio.Event()
    active = asyncio.Event()
    finish = asyncio.Event()
    topic = TopicPartition(REQUESTS_TOPIC, 0)
    message = SimpleNamespace(topic=REQUESTS_TOPIC, partition=0, offset=23)
    consumer = Mock(getmany=AsyncMock(return_value={topic: [message]}), commit=AsyncMock())

    async def process(*args):
        active.set()
        await finish.wait()

    handle = AsyncMock(side_effect=process)
    monkeypatch.setattr(worker, "handle_message", handle)
    job = asyncio.create_task(worker.consume(consumer, Mock(), Mock(), Mock(), Mock(), stop))
    await asyncio.wait_for(active.wait(), 1)
    stop.set()
    consumer.commit.assert_not_awaited()
    finish.set()
    await asyncio.wait_for(job, 1)
    handle.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({topic: 24})
    consumer.getmany.assert_awaited_once()


async def test_retries_stop_after_three_attempts(monkeypatch):
    process = AsyncMock(side_effect=worker.TemporaryModerationError("offline"))
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    attempts, error = await worker.handle_with_retry(Mock(), Mock(), Mock(), Mock())
    assert attempts == process.await_count == 3
    assert isinstance(error, worker.TemporaryModerationError)
    assert sleep.await_count == 2


def test_recent_events_eviction():
    recent = worker.LRUCache(2)
    recent.put(1, True)
    recent.put(2, True)
    assert recent.get(1)
    recent.put(3, True)
    assert 2 not in recent and 1 in recent and 3 in recent
