from collections.abc import AsyncIterator
from functools import lru_cache
from typing import Annotated

import asyncpg
from fastapi import Depends, Request

from repositories.advertisements import AdvertisementRepository
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from repositories.users import UserRepository
from services.moderation import ModerationService


@lru_cache
def get_prediction_repository() -> PredictionRepository:
    return PredictionRepository()


def get_moderation_service(
    repository: Annotated[PredictionRepository, Depends(get_prediction_repository)],
) -> ModerationService:
    return ModerationService(repository)


async def get_connection(request: Request) -> AsyncIterator[asyncpg.Connection]:
    async with request.app.state.db_pool.acquire() as connection:
        yield connection


def get_user_repository(
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> UserRepository:
    return UserRepository(connection)


def get_advertisement_repository(
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> AdvertisementRepository:
    return AdvertisementRepository(connection)


def get_moderation_task_repository(
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> ModerationTaskRepository:
    return ModerationTaskRepository(connection)
