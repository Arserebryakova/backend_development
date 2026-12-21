from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from clients import kafka
from moderation_events import REQUESTS_TOPIC
from scripts import inspect_event


async def test_consumer_group_and_manual_commit(monkeypatch):
    consumer = MagicMock(spec=AIOKafkaConsumer)
    factory = Mock(return_value=consumer)
    monkeypatch.setattr(kafka, "AIOKafkaConsumer", factory)
    monkeypatch.setenv("KAFKA_GROUP_ID", "test-group")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
    async with kafka.open_consumer() as current:
        assert current is consumer
        consumer.start.assert_awaited_once()
        factory.assert_called_once_with(
            REQUESTS_TOPIC, bootstrap_servers="broker:29092", group_id="test-group",
            auto_offset_reset="earliest", enable_auto_commit=False,
        )
    consumer.stop.assert_awaited_once()


async def test_producer_is_closed_on_startup_error(monkeypatch):
    producer = MagicMock(spec=AIOKafkaProducer)
    producer.start.side_effect = OSError("offline")
    monkeypatch.setattr(kafka, "AIOKafkaProducer", Mock(return_value=producer))
    with pytest.raises(OSError, match="offline"):
        async with kafka.open_producer():
            pytest.fail("Producer did not start")
    producer.stop.assert_awaited_once()


async def test_inspection_does_not_change_worker_offsets(monkeypatch):
    consumer = MagicMock(spec=AIOKafkaConsumer)
    topic = TopicPartition(REQUESTS_TOPIC, 2)
    consumer.__aenter__.return_value = consumer
    consumer.assignment.return_value = {topic}
    consumer.beginning_offsets = AsyncMock(return_value={topic: 0})
    consumer.end_offsets = AsyncMock(return_value={topic: 90})
    message = SimpleNamespace(
        headers=[("trace_id", b"test")], topic=topic.topic, partition=2, offset=88,
        value=b'{"task_id": 7}',
    )
    consumer.getmany.return_value = {topic: [message]}
    factory = Mock(return_value=consumer)
    monkeypatch.setattr(inspect_event, "AIOKafkaConsumer", factory)
    result = await inspect_event.find_event("test")
    assert result["payload"] == {"task_id": 7}
    assert factory.call_args.kwargs["group_id"] is None
    assert factory.call_args.kwargs["enable_auto_commit"] is False
    consumer.seek.assert_called_once_with(topic, 40)
    consumer.commit.assert_not_awaited()
