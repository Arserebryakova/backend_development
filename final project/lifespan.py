from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from clients.postgres import create_pool
from clients.redis import create_redis
from observability.tracing import configure_logging
from services.moderation import SyncModerationService
from storage.redis import PredictionCache


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    configure_logging("api")
    app.state.model = SyncModerationService()
    async with create_pool() as pool, create_redis() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield
