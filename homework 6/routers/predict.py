from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from pydantic import StrictBool

from dependencies import get_moderation_service, get_prediction_repository
from repositories.predictions import PredictionRepository
from schemas import DatabaseId, ErrorResponse, PredictionRequest, ValidationErrorResponse
from services.moderation import ModerationService
from services.prediction_audit import audit_prediction

router = APIRouter()


@router.post(
    "/predict",
    response_model=StrictBool,
    summary="Проверить объявление на нарушения",
    response_description="true — есть нарушение, false — нарушений нет",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректные данные"},
        404: {"model": ErrorResponse, "description": "Объявление закрыто"},
        503: {"model": ErrorResponse, "description": "Модель или БД недоступна"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
    },
)
async def predict(
    advertisement: PredictionRequest,
    repository: Annotated[PredictionRepository, Depends(get_prediction_repository)],
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    """Нарушение: продавец не подтверждён и у объявления нет изображений."""
    is_violation = await repository.predict(advertisement.item_id, service, advertisement)
    if is_violation is None:
        raise HTTPException(status_code=404, detail="Advertisement is closed")
    background_tasks.add_task(audit_prediction, advertisement.item_id, is_violation, "/predict")
    return is_violation


@router.post(
    "/simple_predict",
    response_model=StrictBool,
    summary="Проверить объявление по идентификатору",
    response_description="true — есть нарушение, false — нарушений нет",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректные данные"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
        503: {"model": ErrorResponse, "description": "Модель или БД недоступна"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    item_id: Annotated[DatabaseId, Query()],
    repository: Annotated[PredictionRepository, Depends(get_prediction_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    is_violation = await repository.predict(item_id, service)
    if is_violation is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    background_tasks.add_task(audit_prediction, item_id, is_violation, "/simple_predict")
    return is_violation


@router.post(
    "/close",
    status_code=204,
    summary="Закрыть объявление и удалить результаты модерации",
    responses={400: {"model": ValidationErrorResponse}, 404: {"model": ErrorResponse}},
)
async def close(
    item_id: Annotated[DatabaseId, Query()],
    repository: Annotated[PredictionRepository, Depends(get_prediction_repository)],
) -> None:
    if not await repository.close(item_id):
        raise HTTPException(status_code=404, detail="Advertisement not found")
