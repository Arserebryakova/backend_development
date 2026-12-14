import asyncio
import base64
import json
import logging
import math
import random
from datetime import UTC, datetime
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from asyncpg import Connection, Pool
from pydantic import TypeAdapter, ValidationError

from database import TRANSIENT_DATABASE_ERRORS, create_pool
from jobs.kafka import bootstrap_servers, open_producer
from moderation_events import DLQ_TOPIC, REQUESTS_TOPIC, ModerationRequestEvent
from repositories.advertisements import AdvertisementRepository
from prediction_cache import PredictionCache, create_redis
from redis.exceptions import RedisError
from schemas import DatabaseId
from services.moderation import ModerationService

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_MAX = 8.0
BACKOFF_JITTER = 0.25
BACKOFF_MAX_EXPONENT = math.ceil(math.log2(BACKOFF_MAX / BACKOFF_BASE))
RECONNECT_INTERVAL = 2
database_id = TypeAdapter(DatabaseId)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    # Cap the exponent before computing the delay even on long outages.
    attempt = min(attempt, BACKOFF_MAX_EXPONENT)
    return min(BACKOFF_BASE * 2**attempt, BACKOFF_MAX) + random.uniform(0, BACKOFF_JITTER)


async def claim_event(connection: Connection, event_id: UUID) -> bool:
    claimed = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING
        RETURNING event_id
        """,
        event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate moderation event %s", event_id)
    return claimed is not None


async def process_event(
    pool: Pool, event: ModerationRequestEvent, service: ModerationService, cache: PredictionCache
) -> None:
    try:
        async with pool.acquire() as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                return

            task = await connection.fetchrow(
                "SELECT item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE",
                event.task_id,
            )
            if task is None and await connection.fetchval(
                "SELECT is_closed FROM advertisements WHERE id = $1", event.item_id,
            ):
                # A queued event can arrive after /close has removed its task.
                return
            if task is None or task["item_id"] != event.item_id:
                raise PermanentModerationError(f"Unknown task {event.task_id} for item {event.item_id}")
            if task["status"] != "pending":
                return

            advertisement = await AdvertisementRepository(connection).get_prediction_data(
                event.item_id
            )
            if advertisement is None:
                raise PermanentModerationError(f"Advertisement {event.item_id} not found")

            try:
                is_violation = await service.predict(advertisement)
            except TimeoutError as exc:
                raise TemporaryModerationError("Model prediction timed out") from exc
            except (TemporaryModerationError, PermanentModerationError):
                raise
            except Exception as exc:
                raise PermanentModerationError(f"Prediction failed: {exc}") from exc

            await connection.execute(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1
                """,
                event.task_id,
                is_violation,
            )
            await cache.delete_task(event.task_id)
    except (*TRANSIENT_DATABASE_ERRORS, RedisError) as exc:
        raise TemporaryModerationError(f"Database operation failed: {exc}") from exc


async def handle_with_retry(
    pool: Pool, event: ModerationRequestEvent, service: ModerationService, cache: PredictionCache
) -> tuple[int, TemporaryModerationError | PermanentModerationError | None]:
    attempt = 1
    while True:
        try:
            await process_event(pool, event, service, cache)
        except PermanentModerationError as exc:
            return attempt, exc
        except TemporaryModerationError as exc:
            if attempt == MAX_ATTEMPTS:
                return attempt, exc
            logger.warning("Event %s failed on attempt %s: %s", event.event_id, attempt, exc)
            await asyncio.sleep(backoff_delay(attempt - 1))
            attempt += 1
        else:
            return attempt, None


def original_message(value: bytes | None) -> object:
    if value is None:
        return None
    try:
        text = value.decode("utf-8")
    except UnicodeDecodeError:
        return {"encoding": "base64", "data": base64.b64encode(value).decode("ascii")}
    try:
        payload = json.loads(text)
        # Python accepts non-finite numbers that cannot appear in the DLQ JSON.
        json.dumps(payload, allow_nan=False)
        return payload
    except (ValueError, RecursionError):
        return text


def message_id(payload: object, field: str) -> int | None:
    if not isinstance(payload, dict):
        return None
    try:
        return database_id.validate_python(payload.get(field), strict=True)
    except ValidationError:
        return None


async def publish_failure(
    pool: Pool,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    event: ModerationRequestEvent | None,
    error: Exception,
    attempts: int,
    cache: PredictionCache,
) -> None:
    payload = original_message(message.value)
    task_id = event.task_id if event else message_id(payload, "task_id")
    item_id = event.item_id if event else message_id(payload, "item_id")
    error_message = str(error).replace("\x00", "\\x00")
    dlq_value = json.dumps(
        {
            "original_message": payload,
            "error_type": type(error).__name__,
            "error_message": error_message,
            "attempts": attempts,
            "failed_at": datetime.now(UTC).isoformat(),
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
        }
    ).encode()

    if task_id is None:
        await producer.send_and_wait(DLQ_TOPIC, key=message.key, value=dlq_value)
        return

    async with pool.acquire() as connection, connection.transaction():
        if event is not None and not await claim_event(connection, event.event_id):
            return
        await connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending' AND ($3::integer IS NULL OR item_id = $3)
            """,
            task_id,
            error_message,
            item_id,
        )
        await cache.delete_task(task_id)
        # A failed publish rolls back both the status and the deduplication marker.
        await producer.send_and_wait(DLQ_TOPIC, key=message.key, value=dlq_value)


async def handle_message(
    pool: Pool, producer: AIOKafkaProducer, message: ConsumerRecord, service: ModerationService, cache: PredictionCache
) -> None:
    event = None
    try:
        event = ModerationRequestEvent.model_validate_json(message.value)
    except ValidationError as exc:
        invalid_fields = ", ".join(
            ".".join(map(str, issue["loc"])) or issue["type"]
            for issue in exc.errors()
        )
        attempts, error = 1, PermanentModerationError(
            f"Invalid moderation event: {invalid_fields}"
        )
    else:
        attempts, error = await handle_with_retry(pool, event, service, cache)

    if error is None:
        return
    logger.warning(
        "Moderation failed at %s/%s/%s after %s attempts: %s",
        message.topic, message.partition, message.offset, attempts, error,
    )
    while True:
        try:
            await publish_failure(pool, producer, message, event, error, attempts, cache)
            return
        except (*TRANSIENT_DATABASE_ERRORS, RedisError) as exc:
            logger.warning("Could not save failed moderation result, retrying: %s", exc)
            await asyncio.sleep(RECONNECT_INTERVAL)


async def consume(
    consumer: AIOKafkaConsumer, pool: Pool, producer: AIOKafkaProducer, service: ModerationService, cache: PredictionCache
) -> None:
    async for message in consumer:
        await handle_message(pool, producer, message, service, cache)
        partition = TopicPartition(message.topic, message.partition)
        await consumer.commit({partition: message.offset + 1})


async def run() -> None:
    service = ModerationService()
    while True:
        try:
            async with create_pool() as pool, open_producer() as producer, create_redis() as redis:
                consumer = AIOKafkaConsumer(
                    REQUESTS_TOPIC,
                    bootstrap_servers=bootstrap_servers(),
                    group_id="moderation-worker",
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                )
                try:
                    await consumer.start()
                    await consume(consumer, pool, producer, service, PredictionCache(redis))
                finally:
                    await consumer.stop()
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            logger.warning("Moderation worker disconnected, retrying: %s", exc)
            await asyncio.sleep(RECONNECT_INTERVAL)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
