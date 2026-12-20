import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request

from database import get_connection, open_connection
from repositories.advertisements import AdvertisementRepository
from repositories.predictions import PredictionRepository
from repositories.tasks import TaskRepository
from schemas import Advertisement, ModerationRequest
from services import moderation
from services.audit import audit_prediction
from services.moderation import ModerationService

router = APIRouter()
logger = logging.getLogger(__name__)
repository = AdvertisementRepository()


def get_moderation_service() -> ModerationService:
    return ModerationService(repository)


async def get_prediction_repository(request: Request):
    state = request.app.state
    return PredictionRepository(state.cache, lambda: open_connection(state.pool))


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный запрос"},
        503: {"description": "Модель недоступна"},
        500: {"description": "Ошибка при проверке объявления"},
    },
)
async def predict(
    advertisement: Advertisement,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        result = await moderation.run_model(lambda: service.predict(advertisement))
        background_tasks.add_task(audit_prediction, advertisement.item_id, result, "/predict")
        return result
    except (moderation.ModelBusy, moderation.ModelError, moderation.ModelTimeout):
        raise
    except Exception:
        logger.exception("Ошибка при проверке объявления")
        raise HTTPException(status_code=500, detail="Internal server error") from None


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный идентификатор"},
        503: {"description": "Модель или БД недоступна"},
        404: {"description": "Объявление не найдено"},
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    predictions: Annotated[PredictionRepository, Depends(get_prediction_repository)],
) -> bool:
    result = await predictions.predict_item(item_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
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
    predictions: Annotated[PredictionRepository, Depends(get_prediction_repository)],
):
    result = await predictions.get_task(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return result


@router.post("/close")
async def close(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    predictions: Annotated[PredictionRepository, Depends(get_prediction_repository)],
):
    if not await predictions.close(item_id):
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return {"item_id": item_id, "is_closed": True}
