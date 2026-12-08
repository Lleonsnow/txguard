from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from opentelemetry.trace import INVALID_SPAN_CONTEXT
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from txguard.common.config import Settings
from txguard.common.db import close_db, init_db
from txguard.common.ids import new_uuid7
from txguard.common.models import AccountRow, LedgerEntryRow, PaymentRow
from txguard.events.decision import Decision
from txguard.services.ledger_service import worker as ledger_worker
from txguard.services.ledger_service.saga import (
    INITIAL_BALANCE,
    HoldMissingError,
    apply_decision,
    apply_hold,
    apply_psp_charge_failed,
    apply_psp_charge_succeeded,
)
from txguard.services.ledger_service.worker import _apply_batch, _Op

_HOLD_KW = {
    "default_per_tx": Decimal("1000000"),
    "default_daily": Decimal("10000000"),
    "day_start": datetime(2026, 1, 1, tzinfo=UTC),
}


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
                **_HOLD_KW,
            )
            await apply_decision(
                session,
                transaction_id=tx_id,
                account_id=account_id,
                amount=amount,
                decision=decision,
                psp_enabled=False,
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
                psp_enabled=False,
            )


@pytest.mark.asyncio
async def test_decision_before_transaction_same_result(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("7.00")
    async with session_factory() as session:
        _, hold_created, _ = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-early", amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-early",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=False,
        )
        _, late_created, _ = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-early", amount=amount, **_HOLD_KW
        )
        await session.commit()

        account = await session.get(AccountRow, "acc-early")
        assert account is not None
        assert (hold_created, late_created) == (True, False)
        assert account.held == Decimal("0")
        assert account.balance == INITIAL_BALANCE - amount


@pytest.mark.asyncio
async def test_hold_idempotent(session_factory: async_sessionmaker[AsyncSession]) -> None:
    tx_id = new_uuid7()
    async with session_factory() as session:
        _, created1, _ = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-1", amount=Decimal("5"), **_HOLD_KW
        )
        _, created2, _ = await apply_hold(
            session, transaction_id=tx_id, account_id="acc-1", amount=Decimal("5"), **_HOLD_KW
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
                session,
                transaction_id=new_uuid7(),
                account_id="acc-race",
                amount=Decimal("1"),
                **_HOLD_KW,
            )
            await session.commit()

    await asyncio.gather(*(hold() for _ in range(20)))

    async with session_factory() as session:
        account = await session.get(AccountRow, "acc-race")
        assert account is not None
        assert account.held == Decimal("20")


@pytest.mark.asyncio
async def test_batch_failure_isolated_to_bad_event(
    db_engine: AsyncEngine, postgres_dsn: str
) -> None:
    init_db(Settings(postgres_dsn=postgres_dsn))
    ledger_worker._settings = Settings(postgres_dsn=postgres_dsn, psp_enabled=False)
    try:
        loop = asyncio.get_running_loop()

        def op(account_id: str, decision: Decision | None) -> _Op:
            return _Op(
                transaction_id=new_uuid7(),
                account_id=account_id,
                amount=Decimal("3"),
                decision=decision,
                psp_event=None,
                refund_id=None,
                future=loop.create_future(),
                span_context=INVALID_SPAN_CONTEXT,
            )

        good = [op("acc-b1", None), op("acc-b2", Decision.APPROVE), op("acc-b3", Decision.DECLINE)]
        bad = op("x" * 200, None)
        await _apply_batch([*good, bad], asyncio.Semaphore(0))

        kinds = [(await o.future).kind for o in good]
        assert kinds == [None, "funds_captured", "funds_released"]
        with pytest.raises(DBAPIError):
            await bad.future
    finally:
        await close_db()
        ledger_worker._settings = None


@pytest.mark.asyncio
async def test_conflicting_decision_does_not_settle_twice(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("9.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-twice", amount=amount, **_HOLD_KW
        )
        first = await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-twice",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=False,
        )
        second = await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-twice",
            amount=amount,
            decision=Decision.DECLINE,
            psp_enabled=False,
        )
        await session.commit()

        account = await session.get(AccountRow, "acc-twice")
        assert account is not None
        assert first[0] == second[0] == "funds_captured"
        assert (account.held, account.balance) == (Decimal("0"), INITIAL_BALANCE - amount)


@pytest.mark.asyncio
async def test_limit_exceeded_blocks_hold(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    async with session_factory() as session:
        _, created, limited = await apply_hold(
            session,
            transaction_id=tx_id,
            account_id="acc-lim",
            amount=Decimal("50"),
            default_per_tx=Decimal("10"),
            default_daily=Decimal("100"),
            day_start=datetime(2026, 1, 1, tzinfo=UTC),
        )
        await session.commit()
        assert created is False
        assert limited is True


@pytest.mark.asyncio
async def test_psp_approve_requests_charge(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("12.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-psp", amount=amount, **_HOLD_KW
        )
        kind, _ = await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-psp",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        await session.commit()
        assert kind == "charge_requested"
        account = await session.get(AccountRow, "acc-psp")
        assert account is not None
        assert account.held == amount


@pytest.mark.asyncio
async def test_psp_decline_after_approve_keeps_hold_for_charge(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("15.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-psp-dec", amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-psp-dec",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        kind, _ = await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-psp-dec",
            amount=amount,
            decision=Decision.DECLINE,
            psp_enabled=True,
        )
        assert kind is None
        kind, _ = await apply_psp_charge_succeeded(
            session, transaction_id=tx_id, account_id="acc-psp-dec", amount=amount
        )
        await session.commit()
        assert kind == "funds_captured"
        account = await session.get(AccountRow, "acc-psp-dec")
        assert account is not None
        assert account.held == 0
        assert account.balance == INITIAL_BALANCE - amount


@pytest.mark.asyncio
async def test_psp_charge_failed_releases_hold_once(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tx_id = new_uuid7()
    account_id = "acc-psp-fail"
    amount = Decimal("20.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id=account_id, amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id=account_id,
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        kind, _ = await apply_psp_charge_failed(
            session, transaction_id=tx_id, account_id=account_id, amount=amount
        )
        assert kind == "funds_released"
        kind, _ = await apply_psp_charge_failed(
            session, transaction_id=tx_id, account_id=account_id, amount=amount
        )
        assert kind == "funds_released"
        kind, _ = await apply_psp_charge_succeeded(
            session, transaction_id=tx_id, account_id=account_id, amount=amount
        )
        assert kind == "funds_released"
        await session.commit()

        account = await session.get(AccountRow, account_id)
        assert account is not None
        assert account.held == 0
        assert account.balance == INITIAL_BALANCE
        payment = await session.get(PaymentRow, tx_id)
        assert payment is not None
        assert payment.status == "failed"
        assert payment.captured == 0
        entries = await session.scalar(
            select(func.count())
            .select_from(LedgerEntryRow)
            .where(LedgerEntryRow.transaction_id == tx_id)
        )
        assert entries == 2


@pytest.mark.asyncio
async def test_daily_limit_ignores_released_holds(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = "acc-limit-rel"
    limits = {**_HOLD_KW, "default_daily": Decimal("100.00")}
    first, second, third = new_uuid7(), new_uuid7(), new_uuid7()
    async with session_factory() as session:
        _, created, _ = await apply_hold(
            session, transaction_id=first, account_id=account_id, amount=Decimal("80.00"), **limits
        )
        assert created
        _, created, exceeded = await apply_hold(
            session, transaction_id=second, account_id=account_id, amount=Decimal("30.00"), **limits
        )
        assert not created and exceeded

        await apply_decision(
            session,
            transaction_id=first,
            account_id=account_id,
            amount=Decimal("80.00"),
            decision=Decision.DECLINE,
            psp_enabled=False,
        )
        _, created, exceeded = await apply_hold(
            session, transaction_id=third, account_id=account_id, amount=Decimal("90.00"), **limits
        )
        await session.commit()
        assert created and not exceeded
