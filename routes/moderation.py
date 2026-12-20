from functools import partial

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request
from redis.exceptions import RedisError

import metrics
from audit import write_prediction
from clients.postgres import acquire
from repositories.catalog import PooledItems
from repositories.moderation import ModerationRepository
from services.moderation import ModerationService
from models.schemas import (
    MAX_ID,
    AsyncPredictRequest,
    ModerationResult,
    ModerationTask,
    PredictRequest,
)

router = APIRouter()


async def get_items(request: Request):
    return PooledItems(request.app.state.pool)


async def get_moderation_service(request: Request, items=Depends(get_items)):
    cache = getattr(request.app.state, "prediction_cache", None)
    return ModerationService(items, cache, getattr(request.app.state, "slots", None))


def get_moderation_repository(request: Request) -> ModerationRepository:
    return ModerationRepository(
        partial(acquire, request.app.state.pool), request.app.state.prediction_cache
    )


@router.post("/predict", response_model=bool)
async def predict(
    advertisement: PredictRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    result = await service.predict(advertisement)
    background_tasks.add_task(write_prediction, advertisement.item_id, result, "/predict")
    return result


@router.post("/simple_predict", response_model=bool)
async def simple_predict(
    background_tasks: BackgroundTasks,
    item_id: int = Query(gt=0, le=MAX_ID),
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        result = await service.simple_predict(item_id)
    except LookupError:
        raise HTTPException(status_code=404, detail="Item not found")
    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result


@router.post("/async_predict", response_model=ModerationTask)
async def async_predict(
    payload: AsyncPredictRequest,
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    task = await repository.create_task(payload.item_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return dict(task)


@router.get("/moderation_result/{task_id}", response_model=ModerationResult)
async def moderation_result(
    task_id: int = Path(gt=0, le=MAX_ID),
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    task = await repository.get_result(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return task


@router.post("/close", status_code=204)
async def close_item(
    item_id: int = Query(gt=0, le=MAX_ID),
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    try:
        closed = await repository.close_item(item_id)
    except (RedisError, OSError):
        metrics.cache.labels("error").inc()
        raise HTTPException(status_code=503, detail="Could not invalidate cached results")
    if not closed:
        raise HTTPException(status_code=404, detail="Item not found")
