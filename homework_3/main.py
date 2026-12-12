from contextlib import asynccontextmanager

import asyncpg
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from audit import write_prediction
from prediction_cache import PredictionCache
from repository import ItemRepository, ModerationRepository
from schemas import (
    MAX_ID, AsyncPredictRequest, ModerationResult, ModerationTask, PredictRequest,
)
from service import ModerationService
from settings import DATABASE_URL, REDIS_URL


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5) as pool,
        Redis.from_url(REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as redis,
    ):
        app.state.pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.exception_handler(Exception)
async def internal_error_handler(request: Request, exc: Exception):
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


async def get_connection(request: Request):
    async with request.app.state.pool.acquire() as connection:
        yield connection


def get_moderation_service(connection=Depends(get_connection)):
    return ModerationService(ItemRepository(connection))


def get_moderation_repository(request: Request) -> ModerationRepository:
    return ModerationRepository(request.app.state.pool.acquire, request.app.state.prediction_cache)


@app.post("/predict", response_model=bool)
async def predict(
    advertisement: PredictRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    result = await service.predict(advertisement)
    background_tasks.add_task(write_prediction, advertisement.item_id, result, "/predict")
    return result


@app.post("/simple_predict", response_model=bool)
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


@app.post("/async_predict", response_model=ModerationTask)
async def async_predict(
    payload: AsyncPredictRequest,
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    task = await repository.create_task(payload.item_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return dict(task)


@app.get("/moderation_result/{task_id}", response_model=ModerationResult)
async def moderation_result(
    task_id: int = Path(gt=0, le=MAX_ID),
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    task = await repository.get_result(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return task


@app.post("/close", status_code=204)
async def close_item(
    item_id: int = Query(gt=0, le=MAX_ID),
    repository: ModerationRepository = Depends(get_moderation_repository),
):
    try:
        closed = await repository.close_item(item_id)
    except RedisError:
        raise HTTPException(status_code=503, detail="Could not invalidate cached results")
    if not closed:
        raise HTTPException(status_code=404, detail="Item not found")
