import asyncio
import base64
import json
import logging
import math
import random
import signal
from datetime import UTC, datetime

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from aiokafka.errors import KafkaError
from asyncpg import Pool
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import TypeAdapter, ValidationError

from clients.kafka import open_consumer, open_producer
from clients.postgres import TRANSIENT_DATABASE_ERRORS, acquire, create_pool
from clients.redis import create_redis
from moderation_events import DLQ_TOPIC, ModerationRequestEvent
from observability.tracing import configure_logging, trace, trace_id
from repositories.advertisements import AdvertisementRepository
from repositories.cache import optional_cache
from schemas import DatabaseId
from services.moderation import ModelError, ModerationService
from settings import Settings
from storage.advertisements import AdvertisementStorage
from storage.events import claim_event, complete, fail, lookup
from storage.redis import PredictionCache
from workers.recent import LRUCache

logger = logging.getLogger(__name__)
messages = Counter("moderation_messages_total", "Final message outcomes", ["status"])
retries = Counter("moderation_retries_total", "Repeated attempts after temporary failures")
dlq = Counter("moderation_dlq_total", "Acknowledged DLQ publications")
task_duration = Histogram(
    "moderation_task_e2e_seconds", "Task creation to persisted decision",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 8, 10, 15, 30, 60, 120, 300, 600, 1800, 3600),
)
for status in ("completed", "duplicate", "failed"):
    messages.labels(status)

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


async def process_event(
    pool: Pool, event: ModerationRequestEvent, service: ModerationService, cache: PredictionCache,
) -> str:
    try:
        async with acquire(pool) as connection:
            task, closed = await lookup(connection, event)
            if closed:
                return "duplicate"
            if task is None or task["item_id"] != event.item_id:
                raise PermanentModerationError(f"Unknown task {event.task_id} for item {event.item_id}")
            if task["processed"] or task["status"] != "pending":
                return "duplicate"

            ads = AdvertisementRepository(AdvertisementStorage(connection))
            advertisement = await ads.get_prediction_data(event.item_id)
            if advertisement is None:
                raise PermanentModerationError(f"Advertisement {event.item_id} not found")

        try:
            is_violation = await service.predict(advertisement)
        except TimeoutError as exc:
            raise TemporaryModerationError("Model prediction timed out") from exc
        except ModelError as exc:
            raise TemporaryModerationError(str(exc)) from exc
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as exc:
            raise PermanentModerationError(f"Prediction failed: {exc}") from exc

        # Another delivery or /close may have finished during prediction.
        async with acquire(pool) as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                return "duplicate"
            elapsed = await complete(connection, event, is_violation)
        if elapsed is None:
            return "duplicate"
        task_duration.observe(elapsed)
        with optional_cache():
            await cache.delete_task(event.task_id)
        logger.info("Completed task %s, event %s", event.task_id, event.event_id)
        return "completed"
    except TRANSIENT_DATABASE_ERRORS as exc:
        raise TemporaryModerationError(f"Database operation failed: {exc}") from exc


async def handle_with_retry(
    pool: Pool, event: ModerationRequestEvent, service: ModerationService, cache: PredictionCache
) -> tuple[int, TemporaryModerationError | PermanentModerationError | None]:
    attempt = 1
    while True:
        try:
            status = await process_event(pool, event, service, cache)
        except PermanentModerationError as exc:
            return attempt, exc
        except TemporaryModerationError as exc:
            if attempt == MAX_ATTEMPTS:
                return attempt, exc
            logger.warning("Event %s failed on attempt %s: %s", event.event_id, attempt, exc)
            await asyncio.sleep(backoff_delay(attempt - 1))
            retries.inc()
            attempt += 1
        else:
            messages.labels(status).inc()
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

    async def send_dlq() -> None:
        await producer.send_and_wait(
            DLQ_TOPIC, key=message.key, value=dlq_value,
            headers=[("trace_id", trace_id.get().encode())],
        )
        dlq.inc()

    if task_id is None:
        await send_dlq()
        messages.labels("failed").inc()
        return

    async with acquire(pool) as connection, connection.transaction():
        if event is not None and not await claim_event(connection, event.event_id):
            messages.labels("duplicate").inc()
            return
        elapsed = await fail(connection, task_id, error_message, item_id)
        # A failed publish rolls back both the status and the deduplication marker.
        await send_dlq()
    if elapsed is not None:
        task_duration.observe(elapsed)
    messages.labels("failed").inc()
    with optional_cache():
        await cache.delete_task(task_id)


async def handle_message(
    pool: Pool, producer: AIOKafkaProducer, message: ConsumerRecord, service: ModerationService, cache: PredictionCache
) -> None:
    headers = dict(getattr(message, "headers", ()) or ())
    value = headers.get("trace_id") or b""
    with trace(value.decode("utf-8", errors="replace")):
        await process_message(pool, producer, message, service, cache)


async def process_message(
    pool: Pool, producer: AIOKafkaProducer, message: ConsumerRecord,
    service: ModerationService, cache: PredictionCache,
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
        except TRANSIENT_DATABASE_ERRORS as exc:
            logger.warning("Could not save failed moderation result, retrying: %s", exc)
            await asyncio.sleep(RECONNECT_INTERVAL)


async def consume(
    consumer: AIOKafkaConsumer, pool: Pool, producer: AIOKafkaProducer,
    service: ModerationService, cache: PredictionCache, stop: asyncio.Event | None = None,
) -> None:
    stop = stop or asyncio.Event()
    recent: LRUCache[tuple[str, int, int], bool] = LRUCache(capacity=4096)
    while not stop.is_set():
        # A short poll lets an idle worker notice shutdown. Once processing starts
        # we finish the message and commit only its offset, even after SIGTERM.
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        if stop.is_set():
            return
        for partition, batch in batches.items():
            for message in batch:
                key = (message.topic, message.partition, message.offset)
                if recent.get(key):
                    messages.labels("duplicate").inc()
                else:
                    await handle_message(pool, producer, message, service, cache)
                    recent.put(key, True)
                await consumer.commit({partition: message.offset + 1})
                if stop.is_set():
                    return


async def serve(stop: asyncio.Event) -> None:
    service = ModerationService()
    while not stop.is_set():
        try:
            async with (
                create_pool() as pool, open_producer() as producer,
                create_redis() as redis, open_consumer() as consumer,
            ):
                await consume(consumer, pool, producer, service, PredictionCache(redis), stop)
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            logger.warning("Moderation worker disconnected, retrying: %s", exc)
            await asyncio.sleep(RECONNECT_INTERVAL)


async def run() -> None:
    configure_logging("worker")
    settings = Settings()
    start_http_server(settings.worker_metrics_port, addr=settings.metrics_host)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        async with asyncio.TaskGroup() as group:
            worker = group.create_task(serve(stop))
            await stop.wait()
            logger.info("Stopping after the current message")
            try:
                await asyncio.wait_for(worker, settings.shutdown_timeout_s)
            except TimeoutError:
                logger.warning("Shutdown timed out, Kafka will redeliver uncommitted records")
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


if __name__ == "__main__":
    asyncio.run(run())
