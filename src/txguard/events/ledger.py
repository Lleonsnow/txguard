from __future__ import annotations

from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class LedgerFundsHeld(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    balance_after: Decimal


class LedgerFundsCaptured(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    balance_after: Decimal


class LedgerFundsReleased(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    balance_after: Decimal


class LedgerChargeRequested(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal


class LedgerLimitExceeded(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal
    reason: str


class LedgerFundsRefunded(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    refund_id: UUID
    amount: Decimal
    balance_after: Decimal
