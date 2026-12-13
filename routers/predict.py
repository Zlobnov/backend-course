import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query

from database import get_connection
from repositories.advertisements import AdvertisementRepository
from repositories.postgres import ItemRepository
from repositories.tasks import TaskRepository
from schemas import Advertisement, ModerationRequest
from services.audit import audit_prediction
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
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        result = service.predict(advertisement)
        background_tasks.add_task(audit_prediction, advertisement.item_id, result, "/predict")
        return result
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
    background_tasks: BackgroundTasks,
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> bool:
    advertisement = await ItemRepository(connection).get_for_prediction(item_id)
    if advertisement is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    result = ModerationService.has_violation(advertisement)
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result


@router.post("/async_predict")
async def async_predict(
    request: ModerationRequest,
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
):
    task_id = await TaskRepository(connection).create(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return {"task_id": task_id, "status": "pending"}


@router.get("/moderation_result/{task_id}")
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2_147_483_647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
):
    result = await TaskRepository(connection).get(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return dict(result)
