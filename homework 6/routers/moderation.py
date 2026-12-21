from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path

from dependencies import get_moderation_task_repository
from repositories.moderation_tasks import ModerationTaskRepository
from schemas import (
    AsyncPredictionRequest,
    DatabaseId,
    ErrorResponse,
    ModerationResult,
    ModerationTaskAccepted,
    ValidationErrorResponse,
)

router = APIRouter()


@router.post(
    "/async_predict",
    status_code=202,
    summary="Поставить объявление в очередь модерации",
    responses={
        400: {"model": ValidationErrorResponse},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
    },
)
async def async_predict(
    request: AsyncPredictionRequest,
    repository: Annotated[ModerationTaskRepository, Depends(get_moderation_task_repository)],
) -> ModerationTaskAccepted:
    task_id = await repository.enqueue(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return ModerationTaskAccepted(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    summary="Получить результат модерации",
    responses={
        400: {"model": ValidationErrorResponse},
        404: {"model": ErrorResponse, "description": "Задача не найдена"},
    },
)
async def moderation_result(
    task_id: Annotated[DatabaseId, Path()],
    repository: Annotated[ModerationTaskRepository, Depends(get_moderation_task_repository)],
) -> ModerationResult:
    result = await repository.get_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return result
