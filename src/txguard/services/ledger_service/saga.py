from __future__ import annotations

from decimal import Decimal
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.events.decision import Decision

INITIAL_BALANCE = Decimal("100000")

_HOLD_SQL = text(
    """
    WITH entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        VALUES (:transaction_id, :account_id, 'hold', :amount)
        ON CONFLICT (transaction_id, kind) DO NOTHING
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
        ON CONFLICT (transaction_id, kind) DO NOTHING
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

_SETTLE_KIND = {
    Decision.APPROVE: ("capture", "funds_captured"),
    Decision.DECLINE: ("release", "funds_released"),
}
_EVENT_KIND = {"capture": "funds_captured", "release": "funds_released"}


class HoldMissingError(Exception):
    """Decision arrived before hold; retry later."""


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
) -> tuple[Decimal, bool]:
    """Returns (balance_after, created). created=False if already held."""
    balance = await session.scalar(
        _HOLD_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "amount": amount,
            "initial_balance": INITIAL_BALANCE,
        },
    )
    if balance is None:
        return await _balance(session, account_id), False
    return balance, True


async def apply_decision(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
    decision: Decision,
) -> tuple[str | None, Decimal]:
    """
    Returns (event_kind or None, balance_after).
    event_kind is funds_captured / funds_released / None (review).
    A transaction settles once: a later conflicting decision (redelivery re-scored
    differently) changes nothing and returns the outcome already recorded.
    """
    if decision == Decision.REVIEW:
        if not await _hold_exists(session, transaction_id):
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return None, await _balance(session, account_id)

    if decision not in _SETTLE_KIND:
        raise ValueError(f"unknown decision: {decision}")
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
