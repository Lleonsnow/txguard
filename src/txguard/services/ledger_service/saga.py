from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.domain.payments import PaymentEvent, PaymentState, PaymentStatus, apply_payment_event
from txguard.events.decision import Decision

INITIAL_BALANCE = Decimal("100000")

_HOLD_SQL = text(
    """
    WITH lim AS (
        SELECT
            COALESCE(
                (SELECT per_tx FROM account_limits WHERE account_id = :account_id),
                :default_per_tx
            ) AS per_tx,
            COALESCE(
                (SELECT daily FROM account_limits WHERE account_id = :account_id),
                :default_daily
            ) AS daily
    ),
    spent AS (
        SELECT COALESCE(SUM(h.amount), 0) AS total
        FROM ledger_entries h
        WHERE h.account_id = :account_id
          AND h.kind = 'hold'
          AND h.created_at >= :day_start
          AND NOT EXISTS (
              SELECT 1 FROM ledger_entries r
              WHERE r.transaction_id = h.transaction_id AND r.kind = 'release'
          )
    ),
    entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        SELECT :transaction_id, :account_id, 'hold', :amount
        FROM lim, spent
        WHERE :amount <= lim.per_tx
          AND spent.total + :amount <= lim.daily
        ON CONFLICT (transaction_id, kind) WHERE refund_id IS NULL DO NOTHING
        RETURNING amount
    )
    INSERT INTO accounts (account_id, balance, held)
    SELECT :account_id, :initial_balance, amount FROM entry
    ON CONFLICT (account_id) DO UPDATE SET held = accounts.held + EXCLUDED.held
    RETURNING balance
    """
)

_SETTLE_SQL = text(
    """
    WITH entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        SELECT :transaction_id, :account_id, :kind, :amount
        WHERE EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind = 'hold'
        )
        AND NOT EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')
        )
        ON CONFLICT (transaction_id, kind) WHERE refund_id IS NULL DO NOTHING
        RETURNING amount
    )
    UPDATE accounts
    SET held = held - entry.amount,
        balance = balance - CASE WHEN :kind = 'capture' THEN entry.amount ELSE 0 END
    FROM entry
    WHERE accounts.account_id = :account_id
    RETURNING balance
    """
)

_REFUND_SQL = text(
    """
    WITH entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount, refund_id)
        SELECT :transaction_id, :account_id, 'refund', :amount, :refund_id
        WHERE EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind = 'capture'
        )
        ON CONFLICT (refund_id) WHERE kind = 'refund' DO NOTHING
        RETURNING amount
    )
    UPDATE accounts
    SET balance = balance + entry.amount
    FROM entry
    WHERE accounts.account_id = :account_id
    RETURNING balance
    """
)

_UPSERT_CHARGING = text(
    """
    INSERT INTO payments (transaction_id, account_id, status, amount, captured, refunded)
    VALUES (:transaction_id, :account_id, 'charging', :amount, 0, 0)
    ON CONFLICT (transaction_id) DO NOTHING
    RETURNING transaction_id
    """
)

_SETTLE_KIND = {
    Decision.APPROVE: ("capture", "funds_captured"),
    Decision.DECLINE: ("release", "funds_released"),
}
_EVENT_KIND = {"capture": "funds_captured", "release": "funds_released"}


class HoldMissingError(Exception):
    """Decision arrived before hold; retry later."""


class LimitExceededError(Exception):
    """Hold blocked by account limits."""


async def _balance(session: AsyncSession, account_id: str) -> Decimal:
    balance = await session.scalar(
        text("SELECT balance FROM accounts WHERE account_id = :account_id"),
        {"account_id": account_id},
    )
    return balance if balance is not None else INITIAL_BALANCE


async def _hold_exists(session: AsyncSession, transaction_id: UUID) -> bool:
    found = await session.scalar(
        text(
            "SELECT 1 FROM ledger_entries WHERE transaction_id = :transaction_id AND kind = 'hold'"
        ),
        {"transaction_id": transaction_id},
    )
    return found is not None


async def apply_hold(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
    default_per_tx: Decimal,
    default_daily: Decimal,
    day_start: datetime,
) -> tuple[Decimal, bool, bool]:
    """Returns (balance_after, created, limit_exceeded)."""
    if await _hold_exists(session, transaction_id):
        return await _balance(session, account_id), False, False

    balance = await session.scalar(
        _HOLD_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "amount": amount,
            "initial_balance": INITIAL_BALANCE,
            "default_per_tx": default_per_tx,
            "default_daily": default_daily,
            "day_start": day_start,
        },
    )
    if balance is not None:
        return balance, True, False

    if await _hold_exists(session, transaction_id):
        return await _balance(session, account_id), False, False
    return await _balance(session, account_id), False, True


async def apply_decision(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
    decision: Decision,
    psp_enabled: bool,
) -> tuple[str | None, Decimal]:
    """
    Returns (event_kind or None, balance_after).
    event_kind: funds_captured / funds_released / charge_requested / None (review).
    """
    if decision == Decision.REVIEW:
        if not await _hold_exists(session, transaction_id):
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return None, await _balance(session, account_id)

    if decision not in _SETTLE_KIND:
        raise ValueError(f"unknown decision: {decision}")

    if decision == Decision.APPROVE and psp_enabled:
        if not await _hold_exists(session, transaction_id):
            raise HoldMissingError(f"hold missing for {transaction_id}")
        settled = await session.scalar(
            text(
                "SELECT kind FROM ledger_entries"
                " WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')"
            ),
            {"transaction_id": transaction_id},
        )
        if settled == "release":
            return "funds_released", await _balance(session, account_id)
        if settled == "capture":
            return "charge_requested", await _balance(session, account_id)
        payment_status = await session.scalar(
            text("SELECT status FROM payments WHERE transaction_id = :transaction_id"),
            {"transaction_id": transaction_id},
        )
        if payment_status is None:
            await session.execute(
                _UPSERT_CHARGING,
                {
                    "transaction_id": transaction_id,
                    "account_id": account_id,
                    "amount": amount,
                },
            )
        return "charge_requested", await _balance(session, account_id)

    if decision == Decision.DECLINE and await session.scalar(
        text("SELECT 1 FROM payments WHERE transaction_id = :transaction_id"),
        {"transaction_id": transaction_id},
    ):
        return None, await _balance(session, account_id)

    kind, event_kind = _SETTLE_KIND[decision]
    balance = await session.scalar(
        _SETTLE_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "kind": kind,
            "amount": amount,
        },
    )
    if balance is not None:
        return event_kind, balance
    settled = await session.scalar(
        text(
            "SELECT kind FROM ledger_entries"
            " WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')"
        ),
        {"transaction_id": transaction_id},
    )
    if settled is None:
        raise HoldMissingError(f"hold missing for {transaction_id}")
    return _EVENT_KIND[settled], await _balance(session, account_id)


async def apply_psp_charge_succeeded(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
) -> tuple[str | None, Decimal]:
    row = await session.execute(
        text(
            "SELECT status, captured, refunded FROM payments WHERE transaction_id = :transaction_id"
        ),
        {"transaction_id": transaction_id},
    )
    payment = row.mappings().first()
    if payment is None:
        await session.execute(
            _UPSERT_CHARGING,
            {
                "transaction_id": transaction_id,
                "account_id": account_id,
                "amount": amount,
            },
        )
        state = PaymentState(PaymentStatus.CHARGING, Decimal("0"), Decimal("0"))
    else:
        state = PaymentState(
            PaymentStatus(payment["status"]),
            Decimal(payment["captured"]),
            Decimal(payment["refunded"]),
        )

    result = apply_payment_event(state, PaymentEvent.CHARGE_SUCCEEDED, amount=amount)
    if result.applied:
        await session.execute(
            text(
                "UPDATE payments SET status = :status, captured = :captured,"
                " refunded = :refunded, updated_at = now()"
                " WHERE transaction_id = :transaction_id"
            ),
            {
                "transaction_id": transaction_id,
                "status": result.state.status.value,
                "captured": result.state.captured,
                "refunded": result.state.refunded,
            },
        )

    balance = await session.scalar(
        _SETTLE_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "kind": "capture",
            "amount": amount,
        },
    )
    if balance is not None:
        return "funds_captured", balance
    settled = await session.scalar(
        text(
            "SELECT kind FROM ledger_entries"
            " WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')"
        ),
        {"transaction_id": transaction_id},
    )
    if settled is None:
        if not await _hold_exists(session, transaction_id):
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return None, await _balance(session, account_id)
    return _EVENT_KIND[settled], await _balance(session, account_id)


async def apply_psp_charge_failed(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
) -> tuple[str | None, Decimal]:
    row = await session.execute(
        text(
            "SELECT status, captured, refunded FROM payments WHERE transaction_id = :transaction_id"
        ),
        {"transaction_id": transaction_id},
    )
    payment = row.mappings().first()
    if payment is not None:
        state = PaymentState(
            PaymentStatus(payment["status"]),
            Decimal(payment["captured"]),
            Decimal(payment["refunded"]),
        )
        result = apply_payment_event(state, PaymentEvent.CHARGE_FAILED)
        if result.applied:
            await session.execute(
                text(
                    "UPDATE payments SET status = :status, captured = :captured,"
                    " refunded = :refunded, updated_at = now()"
                    " WHERE transaction_id = :transaction_id"
                ),
                {
                    "transaction_id": transaction_id,
                    "status": result.state.status.value,
                    "captured": result.state.captured,
                    "refunded": result.state.refunded,
                },
            )

    balance = await session.scalar(
        _SETTLE_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "kind": "release",
            "amount": amount,
        },
    )
    if balance is not None:
        return "funds_released", balance
    settled = await session.scalar(
        text(
            "SELECT kind FROM ledger_entries"
            " WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')"
        ),
        {"transaction_id": transaction_id},
    )
    if settled is None:
        if not await _hold_exists(session, transaction_id):
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return None, await _balance(session, account_id)
    return _EVENT_KIND[settled], await _balance(session, account_id)


async def apply_psp_refund_succeeded(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    refund_id: UUID,
    amount: Decimal,
) -> tuple[str | None, Decimal]:
    moved = await session.scalar(
        text(
            "UPDATE refunds SET status = 'succeeded'"
            " WHERE refund_id = :refund_id AND status = 'pending'"
            " RETURNING refund_id"
        ),
        {"refund_id": refund_id},
    )
    row = await session.execute(
        text(
            "SELECT status, captured, refunded FROM payments"
            " WHERE transaction_id = :transaction_id FOR UPDATE"
        ),
        {"transaction_id": transaction_id},
    )
    payment = row.mappings().first()
    if moved is not None and payment is not None:
        state = PaymentState(
            PaymentStatus(payment["status"]),
            Decimal(payment["captured"]),
            Decimal(payment["refunded"]),
        )
        result = apply_payment_event(state, PaymentEvent.REFUND_SUCCEEDED, amount=amount)
        await session.execute(
            text(
                "UPDATE payments SET status = :status, refunded = :refunded,"
                " reserved = reserved - :amount, updated_at = now()"
                " WHERE transaction_id = :transaction_id"
            ),
            {
                "transaction_id": transaction_id,
                "status": result.state.status.value,
                "refunded": result.state.refunded,
                "amount": amount,
            },
        )

    balance = await session.scalar(
        _REFUND_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "amount": amount,
            "refund_id": refund_id,
        },
    )
    if balance is not None:
        return "funds_refunded", balance
    return None, await _balance(session, account_id)
