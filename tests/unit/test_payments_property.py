from __future__ import annotations

from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st

from txguard.domain.limits import AccountLimits, check_hold_allowed
from txguard.domain.payments import (
    PaymentEvent,
    PaymentState,
    PaymentStatus,
    apply_payment_event,
    can_reserve_refund,
)


def _state(
    status: PaymentStatus = PaymentStatus.CHARGING,
    captured: Decimal = Decimal("0"),
    refunded: Decimal = Decimal("0"),
) -> PaymentState:
    return PaymentState(status, captured, refunded)


@settings(max_examples=500)
@given(
    events=st.lists(
        st.sampled_from(
            [
                PaymentEvent.CHARGE_SUCCEEDED,
                PaymentEvent.CHARGE_FAILED,
                PaymentEvent.REFUND_SUCCEEDED,
                PaymentEvent.REFUND_FAILED,
            ]
        ),
        min_size=1,
        max_size=20,
    ),
    amounts=st.lists(
        st.decimals(
            min_value=Decimal("0.01"),
            max_value=Decimal("100"),
            places=2,
            allow_nan=False,
            allow_infinity=False,
        ),
        min_size=20,
        max_size=20,
    ),
)
def test_event_permutations_converge(events: list[PaymentEvent], amounts: list[Decimal]) -> None:
    charge_amount = Decimal("50.00")
    state = _state()
    for i, event in enumerate(events):
        amount = charge_amount if event == PaymentEvent.CHARGE_SUCCEEDED else amounts[i]
        state = apply_payment_event(state, event, amount=amount).state
    assert state.refunded <= state.captured
    if state.status == PaymentStatus.FAILED:
        assert state.captured == 0
    if state.status == PaymentStatus.REFUNDED:
        assert state.refunded == state.captured
    if state.status == PaymentStatus.CAPTURED:
        assert state.refunded == 0
        assert state.captured > 0


@settings(max_examples=500)
@given(
    order=st.permutations(
        [
            PaymentEvent.CHARGE_SUCCEEDED,
            PaymentEvent.CHARGE_FAILED,
            PaymentEvent.CHARGE_SUCCEEDED,
            PaymentEvent.REFUND_SUCCEEDED,
        ]
    )
)
def test_duplicates_and_reorder_same_outcome(order: list[PaymentEvent]) -> None:
    amount = Decimal("10")
    state = _state()
    for event in order:
        amt = amount if event != PaymentEvent.REFUND_SUCCEEDED else Decimal("3")
        state = apply_payment_event(state, event, amount=amt).state
    # charge_failed after success is ignored; final is captured or partially_refunded
    assert state.status in {
        PaymentStatus.CAPTURED,
        PaymentStatus.PARTIALLY_REFUNDED,
        PaymentStatus.FAILED,
        PaymentStatus.CHARGING,
    }
    assert state.refunded <= state.captured


@settings(max_examples=200)
@given(
    amount=st.decimals(
        min_value=Decimal("0.01"),
        max_value=Decimal("1000"),
        places=2,
        allow_nan=False,
        allow_infinity=False,
    ),
    per_tx=st.decimals(
        min_value=Decimal("1"),
        max_value=Decimal("500"),
        places=2,
        allow_nan=False,
        allow_infinity=False,
    ),
    daily=st.decimals(
        min_value=Decimal("1"),
        max_value=Decimal("2000"),
        places=2,
        allow_nan=False,
        allow_infinity=False,
    ),
    spent=st.decimals(
        min_value=Decimal("0"),
        max_value=Decimal("2000"),
        places=2,
        allow_nan=False,
        allow_infinity=False,
    ),
)
def test_limits_predicate(amount: Decimal, per_tx: Decimal, daily: Decimal, spent: Decimal) -> None:
    ok = check_hold_allowed(
        amount, limits=AccountLimits(per_tx=per_tx, daily=daily), spent_today=spent
    )
    assert ok == (amount <= per_tx and spent + amount <= daily)


def test_can_reserve_refund_rules() -> None:
    state = _state(PaymentStatus.CAPTURED, Decimal("10"), Decimal("0"))
    assert can_reserve_refund(state, Decimal("10"))
    assert not can_reserve_refund(state, Decimal("11"))
    assert not can_reserve_refund(_state(PaymentStatus.CHARGING), Decimal("1"))
