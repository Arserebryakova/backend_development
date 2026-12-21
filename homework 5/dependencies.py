from fastapi import Request

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService
from storage.moderation_tasks import PostgresModerationStorage
from storage.predictions import PostgresPredictionStorage


def get_prediction_repository(request: Request) -> PredictionRepository:
    storage = PostgresPredictionStorage(request.app.state.db_pool)
    return PredictionRepository(storage, request.app.state.prediction_cache)


def get_moderation_service() -> ModerationService:
    return ModerationService()


def get_moderation_task_repository(request: Request) -> ModerationTaskRepository:
    storage = PostgresModerationStorage(request.app.state.db_pool)
    return ModerationTaskRepository(storage, request.app.state.prediction_cache)
