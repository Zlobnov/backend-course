import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from repositories.advertisements import AdvertisementRepository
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
