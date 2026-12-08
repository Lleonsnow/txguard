from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class Decision(StrEnum):
    APPROVE = "approve"
    REVIEW = "review"
    DECLINE = "decline"


class DecisionMade(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    decision: Decision
    reasons: list[str] = Field(default_factory=list)
    score: float = Field(ge=0.0, le=1.0)
    created_at: datetime
