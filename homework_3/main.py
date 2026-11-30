import os
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from repository import ItemRepository
from schemas import PredictRequest
from service import ModerationService

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw"
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5) as pool:
        app.state.pool = pool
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


@app.post("/predict", response_model=bool)
async def predict(
    advertisement: PredictRequest,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    return service.predict(advertisement)


@app.post("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: int = Query(gt=0, le=2147483647),
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        return await service.simple_predict(item_id)
    except LookupError:
        raise HTTPException(status_code=404, detail="Item not found")
