from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from txguard.events.features import FeatureVector


class Channel(StrEnum):
    CARD_PRESENT = "card_present"
    ECOM = "ecom"
    P2P = "p2p"


class TransactionCreated(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    merchant_id: str
    mcc: str
    amount: Decimal
    currency: str = "USD"
    country: str
    device_id: str
    ip: str
    channel: Channel
    created_at: datetime


class TransactionEnriched(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction: TransactionCreated
    features: FeatureVector


class TransactionScored(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    created_at: datetime
    score: float = Field(ge=0.0, le=1.0)
    model_version: str
    rules_hit: list[str] = Field(default_factory=list)
    features: FeatureVector
