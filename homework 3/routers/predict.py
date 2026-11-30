from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import StrictBool

from dependencies import get_advertisement_repository, get_moderation_service
from repositories.advertisements import AdvertisementRepository
from schemas import ErrorResponse, PredictionRequest, ValidationErrorResponse
from services.moderation import ModerationService

router = APIRouter()


@router.post(
    "/predict",
    response_model=StrictBool,
    summary="Проверить объявление на нарушения",
    response_description="true — есть нарушение, false — нарушений нет",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректные данные"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
    },
)
def predict(
    advertisement: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    """Нарушение: продавец не подтверждён и у объявления нет изображений."""
    return service.predict(advertisement)


@router.post(
    "/simple_predict",
    response_model=StrictBool,
    summary="Проверить объявление по идентификатору",
    response_description="true — есть нарушение, false — нарушений нет",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректные данные"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2**31 - 1)],
    repository: Annotated[
        AdvertisementRepository, Depends(get_advertisement_repository)
    ],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    """Получить объявление с продавцом одним JOIN и проверить прежним методом."""
    advertisement = await repository.get_prediction_data(item_id)
    if advertisement is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return service.predict(advertisement)

