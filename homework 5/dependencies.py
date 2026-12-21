from fastapi import Request

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService


def get_prediction_repository(request: Request) -> PredictionRepository:
    return PredictionRepository(request.app.state.db_pool, request.app.state.prediction_cache)


def get_moderation_service() -> ModerationService:
    return ModerationService()


def get_moderation_task_repository(request: Request) -> ModerationTaskRepository:
    return ModerationTaskRepository(request.app.state.db_pool, request.app.state.prediction_cache)
