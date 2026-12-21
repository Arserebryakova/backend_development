import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from observability import metrics
from observability.tracing import configure_logging
from services.moderation import SyncModerationService
from storage.redis import PredictionCache, create_redis

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
TRANSIENT_DATABASE_ERRORS = (
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.SerializationError,
    asyncpg.DeadlockDetectedError,
    asyncpg.QueryCanceledError,
)


def database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def create_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        database_url(),
        min_size=0,
        max_size=10,
        timeout=5,
        command_timeout=5,
    )


@asynccontextmanager
async def acquire(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    try:
        connection = await pool.acquire(timeout=0.25)
    except TimeoutError:
        metrics.db_timeouts.inc()
        raise
    try:
        with metrics.db_in_use.track_inprogress():
            yield connection
    finally:
        await pool.release(connection)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    configure_logging("api")
    app.state.model = SyncModerationService()
    async with create_pool() as pool, create_redis() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield
