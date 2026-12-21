import asyncio

import asyncpg
from redis.exceptions import RedisError

from clients.postgres import ping
from storage.redis import PredictionCache


async def check_database(pool: asyncpg.Pool) -> bool:
    try:
        async with asyncio.timeout(0.5):
            await ping(pool)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return False
    return True


async def check_cache(cache: PredictionCache) -> bool:
    try:
        async with asyncio.timeout(0.2):
            await cache.ping()
    except (RedisError, OSError):
        return False
    return True


async def readiness(pool: asyncpg.Pool, cache: PredictionCache) -> dict:
    db_ok, cache_ok = await asyncio.gather(check_database(pool), check_cache(cache))
    if not db_ok:
        return {"status": "unavailable", "unavailable": ["postgresql"]}
    if not cache_ok:
        return {"status": "degraded", "unavailable": ["redis"]}
    return {"status": "ok"}
