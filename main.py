import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from fastapi import FastAPI, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

import metrics
import settings
from tracing import RequestTrace, json_logs, trace
from clients.postgres import PoolUnavailable
from clients.redis_cache import PredictionCache, redis_client
from routes.moderation import router
from services.moderation import ModelBusy, ModelError
from settings import DATABASE_URL, REDIS_URL


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        asyncpg.create_pool(DATABASE_URL, min_size=0, max_size=5) as pool,
        redis_client(REDIS_URL) as redis,
    ):
        app.state.pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        metrics.pool_used.set_function(lambda: pool.get_size() - pool.get_idle_size())
        limit = settings.MODEL_MAX_CONCURRENCY
        app.state.slots = asyncio.Semaphore(limit) if limit else None
        try:
            with json_logs("api"):
                yield
        finally:
            del app.state.prediction_cache
            del app.state.slots
            metrics.pool_used.set_function(lambda: 0)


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


@app.exception_handler(PoolUnavailable)
async def pool_error(request, exc):
    return JSONResponse({"detail": "Database unavailable"}, status_code=503)


app.include_router(router)
