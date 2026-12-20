import asyncio
import logging
from contextlib import asynccontextmanager
from functools import partial

import asyncpg
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

import metrics
import settings
from tracing import RequestTrace, json_logs, trace
from audit import write_prediction
from prediction_cache import PredictionCache
from repository import ItemRepository, ModerationRepository
from schemas import (
    MAX_ID,
    AsyncPredictRequest,
    ModerationResult,
    ModerationTask,
    PredictRequest,
)
from service import ModelBusy, ModelError, ModerationService
from settings import DATABASE_URL, REDIS_URL


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        asyncpg.create_pool(DATABASE_URL, min_size=0, max_size=5) as pool,
        Redis.from_url(
            REDIS_URL, socket_connect_timeout=0.15, socket_timeout=0.15, retry=Retry(NoBackoff(), 0)
        ) as redis,
    ):
        app.state.pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        metrics.pool_used.set_function(lambda: pool.get_size() - pool.get_idle_size())
        limit = settings.MODEL_MAX_CONCURRENCY
        app.state.slots = asyncio.Semaphore(limit) if limit else None
        with json_logs("api"):
            yield


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.exception_handler(Exception)
async def internal_error_handler(request: Request, exc: Exception):
    with trace(request.state.trace_id) as value:
        logging.getLogger("api").exception("Unhandled exception", exc_info=exc)
        return JSONResponse(status_code=500, content={"detail": "Internal server error"},
                            headers={"X-Request-ID": value})


app.middleware("http")(metrics.monitor)
app.add_middleware(RequestTrace)


@app.exception_handler(ModelBusy)
async def busy(request, exc):
    return JSONResponse({"detail": "Model overloaded. Retry later"}, status_code=503,
                        headers={"Retry-After": "1"})


@app.get("/metrics", include_in_schema=False)
async def export_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(0.5):
            await request.app.state.pool.fetchval("SELECT 1")
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    try:
        await request.app.state.prediction_cache.client.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.exception_handler(ModelError)
async def model_error(request, exc):
    return JSONResponse({"detail": f"{exc}. Try /async_predict"}, status_code=503)


@asynccontextmanager
async def acquire(pool):
    try:
        connection = await pool.acquire(timeout=0.3)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        raise HTTPException(503, "Database unavailable") from exc
    try:
        yield connection
    finally:
        await pool.release(connection)


class PooledItems:
    def __init__(self, pool):
        self.pool = pool

    async def get_for_prediction(self, item_id):
        async with acquire(self.pool) as connection:
            return await ItemRepository(connection).get_for_prediction(item_id)


async def get_items(request: Request):
    return PooledItems(request.app.state.pool)


async def get_moderation_service(request: Request, items=Depends(get_items)):
    cache = getattr(request.app.state, "prediction_cache", None)
    return ModerationService(items, cache.client if cache else None, getattr(request.app.state, "slots", None))


def get_moderation_repository(request: Request) -> ModerationRepository:
    return ModerationRepository(
        partial(acquire, request.app.state.pool), request.app.state.prediction_cache
    )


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
    except (RedisError, OSError):
        metrics.cache.labels("error").inc()
        raise HTTPException(status_code=503, detail="Could not invalidate cached results")
    if not closed:
        raise HTTPException(status_code=404, detail="Item not found")
