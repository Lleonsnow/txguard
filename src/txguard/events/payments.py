from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class PspChargeSucceeded(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    provider_event_id: str
    provider_charge_id: str
    occurred_at: datetime


class PspChargeFailed(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    provider_event_id: str
    provider_charge_id: str
    reason: str
    occurred_at: datetime


class PspRefundSucceeded(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    refund_id: UUID
    amount: Decimal
    provider_event_id: str
    provider_refund_id: str
    occurred_at: datetime


class PspRefundFailed(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    refund_id: UUID
    amount: Decimal
    provider_event_id: str
    reason: str
    occurred_at: datetime


class RefundRequested(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    refund_id: UUID
    amount: Decimal
    idempotency_key: str
    occurred_at: datetime
