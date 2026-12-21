import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from asyncpg import Pool
from prometheus_client import Gauge, start_http_server

from clients.kafka import open_producer
from clients.postgres import TRANSIENT_DATABASE_ERRORS, create_pool
from observability.tracing import configure_logging, trace
from settings import Settings
from storage.outbox import backlog, pending_batch

logger = logging.getLogger(__name__)
unpublished = Gauge("outbox_unpublished", "Unpublished outbox rows")
oldest_age = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest pending event")
POLL_INTERVAL = 0.5
RETRY_INTERVAL = 2


async def update_outbox_metrics(pool: Pool) -> None:
    row = await backlog(pool)
    unpublished.set(row["pending"])
    oldest_age.set(row["age"])


async def monitor_outbox(pool: Pool) -> None:
    # Continue sampling even while the producer cannot connect to Kafka.
    while True:
        try:
            await update_outbox_metrics(pool)
        except TRANSIENT_DATABASE_ERRORS as exc:
            logger.warning("Cannot collect outbox metrics: %s", exc)
        await asyncio.sleep(2)


async def publish_batch(pool: Pool, producer: AIOKafkaProducer, limit: int = 50) -> int:
    async with pending_batch(pool, limit) as rows:
        for row in rows:
            with trace(row["trace_id"]) as request_id:
                await producer.send_and_wait(
                    row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
                    headers=[("trace_id", request_id.encode())],
                )
                logger.info("Published event %s to %s", row["event_id"], row["topic"])
    return len(rows)


async def run() -> None:
    configure_logging("relay")
    settings = Settings()
    start_http_server(settings.relay_metrics_port, addr=settings.metrics_host)
    async with create_pool() as pool, asyncio.TaskGroup() as group:
        group.create_task(monitor_outbox(pool))
        while True:
            try:
                async with open_producer() as producer:
                    while True:
                        if not await publish_batch(pool, producer):
                            await asyncio.sleep(POLL_INTERVAL)
            except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
                logger.warning("Outbox relay lost its connection, retrying: %s", exc)
                await asyncio.sleep(RETRY_INTERVAL)


if __name__ == "__main__":
    asyncio.run(run())
