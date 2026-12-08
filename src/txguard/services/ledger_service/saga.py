from __future__ import annotations

from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.common.models import AccountRow, LedgerEntryRow
from txguard.events.decision import Decision

INITIAL_BALANCE = Decimal("100000")


class HoldMissingError(Exception):
    """Decision arrived before hold; retry later."""


async def _get_or_create_account(session: AsyncSession, account_id: str) -> AccountRow:
    """Row-locked: hold and decision of one account may be handled by different instances."""
    await session.execute(
        insert(AccountRow)
        .values(account_id=account_id, balance=INITIAL_BALANCE, held=Decimal("0"))
        .on_conflict_do_nothing(index_elements=[AccountRow.account_id])
    )
    account = await session.scalar(
        select(AccountRow)
        .where(AccountRow.account_id == account_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    assert account is not None
    return account


async def _entry_exists(session: AsyncSession, transaction_id: UUID, kind: str) -> bool:
    result = await session.scalar(
        select(LedgerEntryRow.id).where(
            LedgerEntryRow.transaction_id == transaction_id,
            LedgerEntryRow.kind == kind,
        )
    )
    return result is not None


async def apply_hold(
    session: AsyncSession,
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
) -> tuple[Decimal, bool]:
    """Returns (balance_after, created). created=False if already held."""
    if await _entry_exists(session, transaction_id, "hold"):
        account = await _get_or_create_account(session, account_id)
        return account.balance, False

    account = await _get_or_create_account(session, account_id)
    try:
        async with session.begin_nested():
            session.add(
                LedgerEntryRow(
                    transaction_id=transaction_id,
                    account_id=account_id,
                    kind="hold",
                    amount=amount,
                )
            )
            account.held = account.held + amount
            await session.flush()
    except IntegrityError:
        await session.refresh(account)
        return account.balance, False
    return account.balance, True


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
    """
    hold = await session.scalar(
        select(LedgerEntryRow).where(
            LedgerEntryRow.transaction_id == transaction_id,
            LedgerEntryRow.kind == "hold",
        )
    )
    if hold is None:
        raise HoldMissingError(f"hold missing for {transaction_id}")

    account = await _get_or_create_account(session, account_id)

    if decision == Decision.REVIEW:
        return None, account.balance

    if decision == Decision.APPROVE:
        if await _entry_exists(session, transaction_id, "capture"):
            return "funds_captured", account.balance
        session.add(
            LedgerEntryRow(
                transaction_id=transaction_id,
                account_id=account_id,
                kind="capture",
                amount=amount,
            )
        )
        account.held = account.held - amount
        account.balance = account.balance - amount
        await session.flush()
        return "funds_captured", account.balance

    if decision == Decision.DECLINE:
        if await _entry_exists(session, transaction_id, "release"):
            return "funds_released", account.balance
        session.add(
            LedgerEntryRow(
                transaction_id=transaction_id,
                account_id=account_id,
                kind="release",
                amount=amount,
            )
        )
        account.held = account.held - amount
        await session.flush()
        return "funds_released", account.balance

    raise ValueError(f"unknown decision: {decision}")
