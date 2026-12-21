from fastapi import Request

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService
from storage.moderation_tasks import PostgresModerationStorage
from storage.predictions import PostgresPredictionStorage


async def get_prediction_repository(request: Request) -> PredictionRepository:
    state = request.app.state
    return PredictionRepository(PostgresPredictionStorage(state.db_pool), state.prediction_cache)


async def get_moderation_service(request: Request) -> ModerationService:
    return request.app.state.model


async def get_moderation_task_repository(request: Request) -> ModerationTaskRepository:
    state = request.app.state
    return ModerationTaskRepository(PostgresModerationStorage(state.db_pool), state.prediction_cache)
