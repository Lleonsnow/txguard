from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class AccountLimits:
    per_tx: Decimal
    daily: Decimal


def check_hold_allowed(
    amount: Decimal,
    *,
    limits: AccountLimits,
    spent_today: Decimal,
) -> bool:
    if amount <= 0:
        return False
    return amount <= limits.per_tx and spent_today + amount <= limits.daily
