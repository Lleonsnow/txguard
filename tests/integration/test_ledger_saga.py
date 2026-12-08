from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.ids import new_uuid7
from txguard.common.models import AccountRow, LedgerEntryRow
from txguard.events.decision import Decision
from txguard.services.ledger_service.saga import HoldMissingError, apply_decision, apply_hold


@pytest.mark.asyncio
async def test_held_equals_review_amounts(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    review_amounts = [Decimal("10.00"), Decimal("25.50"), Decimal("3.25")]
    approve_amount = Decimal("40.00")
    decline_amount = Decimal("15.00")

    ops: list[tuple[str, Decimal, Decision]] = [
        ("rev-1", review_amounts[0], Decision.REVIEW),
        ("rev-2", review_amounts[1], Decision.REVIEW),
        ("rev-3", review_amounts[2], Decision.REVIEW),
        ("ok-1", approve_amount, Decision.APPROVE),
        ("bad-1", decline_amount, Decision.DECLINE),
    ]

    async with session_factory() as session:
        for label, amount, decision in ops:
            tx_id = new_uuid7()
            account_id = f"acc-{label}"
            await apply_hold(
                session,
                transaction_id=tx_id,
                account_id=account_id,
                amount=amount,
            )
            await apply_decision(
                session,
                transaction_id=tx_id,
                account_id=account_id,
                amount=amount,
                decision=decision,
            )
        await session.commit()

        held_total = await session.scalar(select(func.coalesce(func.sum(AccountRow.held), 0)))
        assert Decimal(str(held_total)) == sum(review_amounts)


@pytest.mark.asyncio
async def test_decision_before_hold_raises(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        with pytest.raises(HoldMissingError):
            await apply_decision(
                session,
                transaction_id=new_uuid7(),
                account_id="acc-x",
                amount=Decimal("1.00"),
                decision=Decision.APPROVE,
            )


@pytest.mark.asyncio
async def test_hold_idempotent(session_factory: async_sessionmaker[AsyncSession]) -> None:
    tx_id = new_uuid7()
    async with session_factory() as session:
        _, created1 = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-1", amount=Decimal("5")
        )
        _, created2 = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-1", amount=Decimal("5")
        )
        await session.commit()
        assert created1 is True
        assert created2 is False
        count = await session.scalar(
            select(func.count()).select_from(LedgerEntryRow).where(LedgerEntryRow.kind == "hold")
        )
        assert count == 1


@pytest.mark.asyncio
async def test_concurrent_holds_on_one_account_do_not_lose_updates(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async def hold() -> None:
        async with session_factory() as session:
            await apply_hold(
                session, transaction_id=new_uuid7(), account_id="acc-race", amount=Decimal("1")
            )
            await session.commit()

    await asyncio.gather(*(hold() for _ in range(20)))

    async with session_factory() as session:
        account = await session.get(AccountRow, "acc-race")
        assert account is not None
        assert account.held == Decimal("20")
