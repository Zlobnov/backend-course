import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query

from database import get_connection
from repositories.advertisements import AdvertisementRepository
from repositories.postgres import ItemRepository
from schemas import Advertisement
from services.moderation import ModerationService

router = APIRouter()
logger = logging.getLogger(__name__)
repository = AdvertisementRepository()


def get_moderation_service() -> ModerationService:
    return ModerationService(repository)


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный запрос"},
        500: {"description": "Ошибка при проверке объявления"},
    },
)
async def predict(
    advertisement: Advertisement,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        return service.predict(advertisement)
    except Exception:
        logger.exception("Ошибка при проверке объявления")
        raise HTTPException(status_code=500, detail="Internal server error") from None


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный идентификатор"},
        404: {"description": "Объявление не найдено"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> bool:
    advertisement = await ItemRepository(connection).get_for_prediction(item_id)
    if advertisement is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return ModerationService.has_violation(advertisement)
