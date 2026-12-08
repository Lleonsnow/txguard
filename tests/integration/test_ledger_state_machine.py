from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from hypothesis import settings
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    rule,
    run_state_machine_as_test,
)
from hypothesis.strategies import decimals, sampled_from
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.ids import new_uuid7
from txguard.common.models import AccountRow, LedgerEntryRow
from txguard.events.decision import Decision
from txguard.services.ledger_service.saga import INITIAL_BALANCE, apply_decision, apply_hold

_HOLD_KW = {
    "default_per_tx": Decimal("1000000"),
    "default_daily": Decimal("10000000"),
    "day_start": datetime(2026, 1, 1, tzinfo=UTC),
}

_amount = decimals(
    min_value=Decimal("0.01"),
    max_value=Decimal("20"),
    places=2,
    allow_nan=False,
    allow_infinity=False,
)


def test_ledger_state_machine(session_factory: async_sessionmaker[AsyncSession]) -> None:
    class LedgerSM(RuleBasedStateMachine):
        def __init__(self) -> None:
            super().__init__()
            self.account_id = "acc-sm"
            self.open: dict[UUID, Decimal] = {}

        def _await(self, coro: object) -> None:
            asyncio.get_event_loop().run_until_complete(coro)  # type: ignore[arg-type]

        @initialize()
        def reset(self) -> None:
            self.open.clear()

            async def _clear() -> None:
                async with session_factory() as session:
                    await session.execute(delete(LedgerEntryRow))
                    await session.execute(delete(AccountRow))
                    await session.commit()

            self._await(_clear())

        @rule(amount=_amount)
        def do_hold(self, amount: Decimal) -> None:
            tx_id = new_uuid7()

            async def _hold() -> None:
                async with session_factory() as session:
                    _, created, limited = await apply_hold(
                        session,
                        transaction_id=tx_id,
                        account_id=self.account_id,
                        amount=amount,
                        **_HOLD_KW,
                    )
                    await session.commit()
                    if created and not limited:
                        self.open[tx_id] = amount

            self._await(_hold())

        @rule(decision=sampled_from([Decision.APPROVE, Decision.DECLINE]))
        def do_settle(self, decision: Decision) -> None:
            if not self.open:
                return
            tx_id, amount = next(iter(self.open.items()))

            async def _settle() -> None:
                async with session_factory() as session:
                    await apply_decision(
                        session,
                        transaction_id=tx_id,
                        account_id=self.account_id,
                        amount=amount,
                        decision=decision,
                        psp_enabled=False,
                    )
                    await session.commit()
                    self.open.pop(tx_id, None)

            self._await(_settle())

        @invariant()
        def money_conserved(self) -> None:
            async def _check() -> None:
                async with session_factory() as session:
                    account = await session.get(AccountRow, self.account_id)
                    held = Decimal("0") if account is None else Decimal(str(account.held))
                    balance = INITIAL_BALANCE if account is None else Decimal(str(account.balance))
                    assert held >= 0
                    assert balance + held >= 0
                    captures = Decimal(
                        str(
                            await session.scalar(
                                select(func.coalesce(func.sum(LedgerEntryRow.amount), 0)).where(
                                    LedgerEntryRow.account_id == self.account_id,
                                    LedgerEntryRow.kind == "capture",
                                )
                            )
                            or 0
                        )
                    )
                    releases = Decimal(
                        str(
                            await session.scalar(
                                select(func.coalesce(func.sum(LedgerEntryRow.amount), 0)).where(
                                    LedgerEntryRow.account_id == self.account_id,
                                    LedgerEntryRow.kind == "release",
                                )
                            )
                            or 0
                        )
                    )
                    holds = Decimal(
                        str(
                            await session.scalar(
                                select(func.coalesce(func.sum(LedgerEntryRow.amount), 0)).where(
                                    LedgerEntryRow.account_id == self.account_id,
                                    LedgerEntryRow.kind == "hold",
                                )
                            )
                            or 0
                        )
                    )
                    assert holds == captures + releases + held
                    assert balance == INITIAL_BALANCE - captures

            self._await(_check())

    run_state_machine_as_test(
        LedgerSM, settings=settings(max_examples=500, stateful_step_count=15, deadline=None)
    )
