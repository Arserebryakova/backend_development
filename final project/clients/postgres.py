from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from observability import metrics
from settings import Settings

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
    return Settings().database_url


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


async def ping(pool: asyncpg.Pool) -> None:
    async with acquire(pool) as connection:
        await connection.fetchval("SELECT 1", timeout=0.2)
