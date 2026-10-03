from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

MAX_BATCH = 1000


class Event(BaseModel):
    event_id: UUID
    source: str = Field(min_length=1, max_length=64)
    type: str = Field(min_length=1, max_length=64)
    ts: datetime
    user_id: str = Field(min_length=1, max_length=128)
    value: float | None = None
    props: dict[str, Any] | None = None

    @field_validator("ts")
    @classmethod
    def utc(cls, v: datetime) -> datetime:
        return v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v.astimezone(timezone.utc)


class IngestResult(BaseModel):
    accepted: int
    rejected: list[dict[str, Any]]
