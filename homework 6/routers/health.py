import asyncio

import asyncpg
from fastapi import APIRouter, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from database import acquire

router = APIRouter()


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready", responses={503: {"description": "PostgreSQL недоступен"}})
async def ready(request: Request, response: Response):
    try:
        async with asyncio.timeout(0.5), acquire(request.app.state.db_pool) as connection:
            await connection.fetchval("SELECT 1", timeout=0.2)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        response.status_code = 503
        return {"status": "unavailable", "unavailable": ["postgresql"]}

    try:
        async with asyncio.timeout(0.2):
            await request.app.state.prediction_cache.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "unavailable": ["redis"]}
    return {"status": "ok"}
