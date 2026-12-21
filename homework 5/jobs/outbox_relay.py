import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from asyncpg import Pool

from database import TRANSIENT_DATABASE_ERRORS, create_pool
from jobs.kafka import open_producer

logger = logging.getLogger(__name__)
POLL_INTERVAL = 0.5
RETRY_INTERVAL = 2


async def publish_batch(pool: Pool, producer: AIOKafkaProducer, limit: int = 50) -> int:
    async with pool.acquire() as connection, connection.transaction():
        rows = await connection.fetch(
            """
            SELECT event_id, topic, key, payload::text AS payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        for row in rows:
            await producer.send_and_wait(
                row["topic"], key=row["key"].encode(), value=row["payload"].encode()
            )
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                row["event_id"],
            )
    return len(rows)


async def run() -> None:
    while True:
        try:
            async with open_producer() as producer, create_pool() as pool:
                while True:
                    if not await publish_batch(pool, producer):
                        await asyncio.sleep(POLL_INTERVAL)
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            logger.warning("Outbox relay lost its connection, retrying: %s", exc)
            await asyncio.sleep(RETRY_INTERVAL)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
