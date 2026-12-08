from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.config import Settings
from txguard.common.db import close_db, init_db
from txguard.common.ids import new_uuid7
from txguard.events.decision import Decision
from txguard.services.ledger_service.saga import apply_decision, apply_hold
from txguard.services.reconciler.worker import run_once

_HOLD_KW = {
    "default_per_tx": Decimal("1000000"),
    "default_daily": Decimal("10000000"),
    "day_start": datetime(2026, 1, 1, tzinfo=UTC),
}


@pytest.mark.asyncio
async def test_missing_webhook_is_recovered_once(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("42.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-rec", amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-rec",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        await session.commit()

    occurred = (datetime.now(UTC) - timedelta(minutes=2)).isoformat()
    charge = {
        "charge_id": "ch_1",
        "transaction_id": str(tx_id),
        "account_id": "acc-rec",
        "amount": str(amount),
        "status": "succeeded",
        "provider_event_id": f"evt_charge_{tx_id}",
        "occurred_at": occurred,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/settlements":
            return httpx.Response(200, json={"items": [{"kind": "charge", **charge}]})
        if request.url.path == f"/charges/{tx_id}":
            return httpx.Response(200, json=charge)
        return httpx.Response(404)

    settings = Settings(postgres_dsn=postgres_dsn, psp_base_url="http://psp")
    init_db(settings)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await run_once(settings, client)
            await run_once(settings, client)
    finally:
        await close_db()

    async with session_factory() as session:
        issues = await session.scalar(
            text(
                "SELECT count(*) FROM reconciliation_issues"
                " WHERE transaction_id = :tx AND kind = 'missing_webhook'"
            ),
            {"tx": tx_id},
        )
        recovered = await session.scalar(
            text("SELECT count(*) FROM psp_events WHERE provider_event_id = :id"),
            {"id": f"evt_charge_{tx_id}"},
        )
        outbox = await session.scalar(
            text(
                "SELECT count(*) FROM outbox WHERE topic = 'payments.v1'"
                " AND payload->'payload'->>'transaction_id' = :tx"
            ),
            {"tx": str(tx_id)},
        )
    assert issues == 1
    assert recovered == 1
    assert outbox == 1


async def _age_charging_payment(
    session_factory: async_sessionmaker[AsyncSession], tx_id: object, seconds: int = 600
) -> None:
    async with session_factory() as session:
        await session.execute(
            text(
                "UPDATE payments SET updated_at = now() - make_interval(secs => :secs)"
                " WHERE transaction_id = :tx"
            ),
            {"tx": tx_id, "secs": seconds},
        )
        await session.commit()


@pytest.mark.asyncio
async def test_stuck_charging_404_rerequests_once(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("55.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-stuck", amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-stuck",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        await session.commit()

    await _age_charging_payment(session_factory, tx_id)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/settlements":
            return httpx.Response(200, json={"items": []})
        if request.url.path == f"/charges/{tx_id}":
            return httpx.Response(404)
        return httpx.Response(404)

    settings = Settings(
        postgres_dsn=postgres_dsn,
        psp_base_url="http://psp",
        reconcile_stuck_seconds=300,
    )
    init_db(settings)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await run_once(settings, client)
            await run_once(settings, client)
    finally:
        await close_db()

    async with session_factory() as session:
        issues = await session.scalar(
            text(
                "SELECT count(*) FROM reconciliation_issues"
                " WHERE transaction_id = :tx AND kind = 'stuck_charging'"
                " AND resolved_at IS NULL"
            ),
            {"tx": tx_id},
        )
        outbox = await session.scalar(
            text(
                "SELECT count(*) FROM outbox WHERE topic = 'ledger.v1'"
                " AND payload->>'event_type' = 'ledger.charge_requested'"
                " AND payload->'payload'->>'transaction_id' = :tx"
            ),
            {"tx": str(tx_id)},
        )
    assert issues == 1
    assert outbox == 1


@pytest.mark.asyncio
async def test_stuck_charging_recovers_existing_charge(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    tx_id = new_uuid7()
    amount = Decimal("66.00")
    async with session_factory() as session:
        await apply_hold(
            session, transaction_id=tx_id, account_id="acc-stuck2", amount=amount, **_HOLD_KW
        )
        await apply_decision(
            session,
            transaction_id=tx_id,
            account_id="acc-stuck2",
            amount=amount,
            decision=Decision.APPROVE,
            psp_enabled=True,
        )
        await session.commit()

    await _age_charging_payment(session_factory, tx_id)

    occurred = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    charge = {
        "charge_id": "ch_stuck",
        "transaction_id": str(tx_id),
        "account_id": "acc-stuck2",
        "amount": str(amount),
        "status": "succeeded",
        "provider_event_id": f"evt_stuck_{tx_id}",
        "occurred_at": occurred,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/settlements":
            return httpx.Response(200, json={"items": []})
        if request.url.path == f"/charges/{tx_id}":
            return httpx.Response(200, json=charge)
        return httpx.Response(404)

    settings = Settings(
        postgres_dsn=postgres_dsn,
        psp_base_url="http://psp",
        reconcile_stuck_seconds=300,
    )
    init_db(settings)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await run_once(settings, client)
    finally:
        await close_db()

    async with session_factory() as session:
        issues = await session.scalar(
            text(
                "SELECT count(*) FROM reconciliation_issues"
                " WHERE transaction_id = :tx AND kind = 'stuck_charging'"
                " AND resolved_at IS NULL"
            ),
            {"tx": tx_id},
        )
        recovered = await session.scalar(
            text("SELECT count(*) FROM psp_events WHERE provider_event_id = :id"),
            {"id": f"evt_stuck_{tx_id}"},
        )
        outbox = await session.scalar(
            text(
                "SELECT count(*) FROM outbox WHERE topic = 'payments.v1'"
                " AND payload->'payload'->>'transaction_id' = :tx"
            ),
            {"tx": str(tx_id)},
        )
    assert issues == 1
    assert recovered == 1
    assert outbox == 1
