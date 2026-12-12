from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

MAX_ID = 2147483647


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", str_strip_whitespace=True)

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: int = Field(gt=0, le=MAX_ID)


class ModerationTask(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]


class ModerationResult(ModerationTask):
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(AsyncPredictRequest):
    event_id: UUID
    task_id: int = Field(gt=0, le=MAX_ID)
    created_at: AwareDatetime
