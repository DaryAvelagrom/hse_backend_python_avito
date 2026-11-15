from fastapi import Depends, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from repository import ModerationRepository
from schemas import PredictRequest
from service import ModerationService

app = FastAPI()


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.exception_handler(Exception)
async def internal_error_handler(request: Request, exc: Exception):
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


def get_moderation_service() -> ModerationService:
    return ModerationService(ModerationRepository())


@app.post("/predict", response_model=bool)
def predict(
    advertisement: PredictRequest,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    return service.predict(advertisement)
