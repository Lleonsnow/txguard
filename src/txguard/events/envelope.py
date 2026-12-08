from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class EventEnvelope[T](BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: str
    event_version: int = 1
    occurred_at: datetime
    producer: str
    payload: T
