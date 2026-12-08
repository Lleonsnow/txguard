from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum


class PaymentStatus(StrEnum):
    CHARGING = "charging"
    CAPTURED = "captured"
    PARTIALLY_REFUNDED = "partially_refunded"
    REFUNDED = "refunded"
    FAILED = "failed"


class PaymentEvent(StrEnum):
    CHARGE_SUCCEEDED = "charge_succeeded"
    CHARGE_FAILED = "charge_failed"
    REFUND_SUCCEEDED = "refund_succeeded"
    REFUND_FAILED = "refund_failed"


@dataclass(frozen=True)
class PaymentState:
    status: PaymentStatus
    captured: Decimal
    refunded: Decimal


@dataclass(frozen=True)
class TransitionResult:
    state: PaymentState
    applied: bool


_REFUNDABLE = frozenset({PaymentStatus.CAPTURED, PaymentStatus.PARTIALLY_REFUNDED})


def apply_payment_event(
    state: PaymentState,
    event: PaymentEvent,
    *,
    amount: Decimal = Decimal("0"),
) -> TransitionResult:
    """Apply a provider event. Stale/duplicate/out-of-order events leave state unchanged."""
    if event == PaymentEvent.CHARGE_SUCCEEDED:
        if state.status != PaymentStatus.CHARGING:
            return TransitionResult(state, False)
        return TransitionResult(
            PaymentState(PaymentStatus.CAPTURED, amount, Decimal("0")),
            True,
        )

    if event == PaymentEvent.CHARGE_FAILED:
        if state.status != PaymentStatus.CHARGING:
            return TransitionResult(state, False)
        return TransitionResult(
            PaymentState(PaymentStatus.FAILED, Decimal("0"), Decimal("0")),
            True,
        )

    if event == PaymentEvent.REFUND_FAILED:
        return TransitionResult(state, False)

    if event == PaymentEvent.REFUND_SUCCEEDED:
        if amount <= 0:
            return TransitionResult(state, False)
        if state.status not in _REFUNDABLE:
            return TransitionResult(state, False)
        if state.refunded + amount > state.captured:
            return TransitionResult(state, False)
        new_refunded = state.refunded + amount
        new_status = (
            PaymentStatus.REFUNDED
            if new_refunded >= state.captured
            else PaymentStatus.PARTIALLY_REFUNDED
        )
        return TransitionResult(
            PaymentState(new_status, state.captured, new_refunded),
            True,
        )

    return TransitionResult(state, False)


def can_reserve_refund(state: PaymentState, amount: Decimal) -> bool:
    if amount <= 0:
        return False
    if state.status not in _REFUNDABLE:
        return False
    return state.captured - state.refunded >= amount
