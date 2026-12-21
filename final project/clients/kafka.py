from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from moderation_events import REQUESTS_TOPIC
from settings import Settings


def bootstrap_servers() -> str:
    return Settings().kafka_bootstrap_servers


@asynccontextmanager
async def open_producer() -> AsyncIterator[AIOKafkaProducer]:
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers(),
        acks="all",
        request_timeout_ms=5_000,
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()


@asynccontextmanager
async def open_consumer() -> AsyncIterator[AIOKafkaConsumer]:
    settings = Settings()
    consumer = AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    try:
        await consumer.start()
        yield consumer
    finally:
        await consumer.stop()
