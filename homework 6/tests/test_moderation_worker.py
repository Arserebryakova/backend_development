import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import moderation_worker as worker
from moderation_events import DLQ_TOPIC, REQUESTS_TOPIC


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
