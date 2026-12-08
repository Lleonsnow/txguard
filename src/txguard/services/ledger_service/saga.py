from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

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
    ),
    acc AS (
        INSERT INTO accounts (account_id, balance, held)
        SELECT :account_id, :initial_balance, amount FROM entry
        ON CONFLICT (account_id) DO UPDATE SET held = accounts.held + EXCLUDED.held
        RETURNING balance
    )
    SELECT
        COALESCE(
            (SELECT balance FROM acc),
            (SELECT balance FROM accounts WHERE account_id = :account_id),
            :initial_balance
        ) AS balance,
        EXISTS (SELECT 1 FROM entry) AS created,
        (
            NOT EXISTS (SELECT 1 FROM entry)
            AND NOT EXISTS (
                SELECT 1 FROM ledger_entries
                WHERE transaction_id = :transaction_id AND kind = 'hold'
            )
        ) AS limit_exceeded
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

_SETTLE_DECLINE_SQL = text(
    """
    WITH entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        SELECT :transaction_id, :account_id, 'release', :amount
        WHERE EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind = 'hold'
        )
        AND NOT EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')
        )
        AND NOT EXISTS (
            SELECT 1 FROM payments WHERE transaction_id = :transaction_id
        )
        ON CONFLICT (transaction_id, kind) WHERE refund_id IS NULL DO NOTHING
        RETURNING amount
    )
    UPDATE accounts
    SET held = held - entry.amount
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

_CHARGE_REQUESTED_SQL = text(
    """
    WITH inserted AS (
        INSERT INTO payments (transaction_id, account_id, status, amount, captured, refunded)
        SELECT :transaction_id, :account_id, 'charging', :amount, 0, 0
        WHERE EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind = 'hold'
        )
        AND NOT EXISTS (
            SELECT 1 FROM ledger_entries
            WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')
        )
        ON CONFLICT (transaction_id) DO NOTHING
        RETURNING transaction_id
    )
    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM ledger_entries
                WHERE transaction_id = :transaction_id AND kind = 'release'
            ) THEN 'funds_released'
            WHEN EXISTS (SELECT 1 FROM inserted)
              OR EXISTS (SELECT 1 FROM payments WHERE transaction_id = :transaction_id)
              OR EXISTS (
                SELECT 1 FROM ledger_entries
                WHERE transaction_id = :transaction_id AND kind = 'capture'
              )
              OR EXISTS (
                SELECT 1 FROM ledger_entries
                WHERE transaction_id = :transaction_id AND kind = 'hold'
              )
            THEN 'charge_requested'
            ELSE NULL
        END AS event_kind,
        COALESCE(
            (SELECT balance FROM accounts WHERE account_id = :account_id),
            :initial_balance
        ) AS balance
    """
)

_PSP_CAPTURE_SQL = text(
    """
    WITH pay AS (
        INSERT INTO payments (transaction_id, account_id, status, amount, captured, refunded)
        VALUES (:transaction_id, :account_id, 'captured', :amount, :amount, 0)
        ON CONFLICT (transaction_id) DO UPDATE
        SET status = 'captured',
            captured = EXCLUDED.captured,
            refunded = 0,
            updated_at = now()
        WHERE payments.status = 'charging'
        RETURNING transaction_id
    ),
    entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        SELECT :transaction_id, :account_id, 'capture', :amount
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
        balance = balance - entry.amount
    FROM entry
    WHERE accounts.account_id = :account_id
    RETURNING balance
    """
)

_PSP_RELEASE_SQL = text(
    """
    WITH updated AS (
        UPDATE payments
        SET status = 'failed', captured = 0, refunded = 0, updated_at = now()
        WHERE transaction_id = :transaction_id AND status = 'charging'
        RETURNING transaction_id
    ),
    entry AS (
        INSERT INTO ledger_entries (transaction_id, account_id, kind, amount)
        SELECT :transaction_id, :account_id, 'release', :amount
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
    SET held = held - entry.amount
    FROM entry
    WHERE accounts.account_id = :account_id
    RETURNING balance
    """
)

_PSP_REFUND_SQL = text(
    """
    WITH moved AS (
        UPDATE refunds SET status = 'succeeded'
        WHERE refund_id = :refund_id AND status = 'pending'
        RETURNING transaction_id, amount
    ),
    pay AS (
        UPDATE payments p
        SET status = CASE
                WHEN p.status IN ('captured', 'partially_refunded')
                     AND p.refunded + :amount <= p.captured
                THEN CASE
                    WHEN p.refunded + :amount >= p.captured THEN 'refunded'
                    ELSE 'partially_refunded'
                END
                ELSE p.status
            END,
            refunded = CASE
                WHEN p.status IN ('captured', 'partially_refunded')
                     AND p.refunded + :amount <= p.captured
                THEN p.refunded + :amount
                ELSE p.refunded
            END,
            reserved = p.reserved - :amount,
            updated_at = now()
        FROM moved
        WHERE p.transaction_id = moved.transaction_id
        RETURNING p.transaction_id
    ),
    entry AS (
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


async def _settled_kind(session: AsyncSession, transaction_id: UUID) -> str | None:
    kind = await session.scalar(
        text(
            "SELECT kind FROM ledger_entries"
            " WHERE transaction_id = :transaction_id AND kind IN ('capture', 'release')"
        ),
        {"transaction_id": transaction_id},
    )
    return str(kind) if kind is not None else None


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
    row = (
        await session.execute(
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
    ).one()
    return Decimal(str(row.balance)), bool(row.created), bool(row.limit_exceeded)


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
        row = (
            await session.execute(
                _CHARGE_REQUESTED_SQL,
                {
                    "transaction_id": transaction_id,
                    "account_id": account_id,
                    "amount": amount,
                    "initial_balance": INITIAL_BALANCE,
                },
            )
        ).one()
        if row.event_kind is None:
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return str(row.event_kind), Decimal(str(row.balance))

    if decision == Decision.DECLINE:
        balance = await session.scalar(
            _SETTLE_DECLINE_SQL,
            {
                "transaction_id": transaction_id,
                "account_id": account_id,
                "amount": amount,
            },
        )
        if balance is not None:
            return "funds_released", balance
        if await session.scalar(
            text("SELECT 1 FROM payments WHERE transaction_id = :transaction_id"),
            {"transaction_id": transaction_id},
        ):
            return None, await _balance(session, account_id)
        settled = await _settled_kind(session, transaction_id)
        if settled is None:
            raise HoldMissingError(f"hold missing for {transaction_id}")
        return _EVENT_KIND[settled], await _balance(session, account_id)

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
    settled = await _settled_kind(session, transaction_id)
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
    balance = await session.scalar(
        _PSP_CAPTURE_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "amount": amount,
        },
    )
    if balance is not None:
        return "funds_captured", balance
    settled = await _settled_kind(session, transaction_id)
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
    balance = await session.scalar(
        _PSP_RELEASE_SQL,
        {
            "transaction_id": transaction_id,
            "account_id": account_id,
            "amount": amount,
        },
    )
    if balance is not None:
        return "funds_released", balance
    settled = await _settled_kind(session, transaction_id)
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
    balance = await session.scalar(
        _PSP_REFUND_SQL,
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
