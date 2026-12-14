import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from prediction_cache import PredictionCache, create_redis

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
        min_size=1,
        max_size=10,
        timeout=5,
        command_timeout=5,
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with create_pool() as pool, create_redis() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield
