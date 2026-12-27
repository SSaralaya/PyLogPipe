from datetime import datetime, timezone
from typing import Any, Literal
from uuid import uuid4
from pydantic import BaseModel, Field, ConfigDict, field_validator

Level = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

class LogEvent(BaseModel):
    model_config = ConfigDict(extra="allow")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    level: Level = "INFO"
    service: str = Field(min_length=1, max_length=128)
    message: str = Field(min_length=1, max_length=16_000)
    trace_id: str | None = Field(default=None, max_length=128)
    host: str | None = Field(default=None, max_length=255)
    event_id: str = Field(default_factory=lambda: str(uuid4()))

    @field_validator("level", mode="before")
    @classmethod
    def normalize_level(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("timestamp")
    @classmethod
    def ensure_timezone(cls, value):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

class LogBatch(BaseModel):
    events: list[LogEvent] = Field(min_length=1, max_length=1000)

class SearchResponse(BaseModel):
    total: int
    events: list[dict[str, Any]]
