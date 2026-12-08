from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.config import Settings
from txguard.common.db import close_db, init_db
from txguard.common.ids import new_uuid7
from txguard.common.models import PaymentRow
from txguard.services.ingest_api.app import create_app
from txguard.services.ledger_service.saga import (
    apply_hold,
    apply_psp_charge_succeeded,
    apply_psp_refund_succeeded,
)
from txguard.services.payments_service.worker import _release_refund_reserve

_HOLD_KW = {
    "default_per_tx": Decimal("1000000"),
    "default_daily": Decimal("10000000"),
    "day_start": datetime(2026, 1, 1, tzinfo=UTC),
}


@pytest.mark.asyncio
async def test_parallel_refunds_and_before_capture(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    settings = Settings(postgres_dsn=postgres_dsn, psp_webhook_secret="s")
    init_db(settings)
    app = create_app(settings)
    tx_id = new_uuid7()
    amount = Decimal("100.00")

    try:
        async with session_factory() as session:
            await apply_hold(
                session,
                transaction_id=tx_id,
                account_id="acc-rf",
                amount=amount,
                **_HOLD_KW,
            )
            session.add(
                PaymentRow(
                    transaction_id=tx_id,
                    account_id="acc-rf",
                    status="charging",
                    amount=amount,
                    captured=Decimal("0"),
                    refunded=Decimal("0"),
                )
            )
            await session.commit()

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            early = await client.post(
                f"/transactions/{tx_id}/refunds",
                json={"amount": "10.00"},
                headers={"Idempotency-Key": "early"},
            )
            assert early.status_code == 409

        async with session_factory() as session:
            await apply_psp_charge_succeeded(
                session,
                transaction_id=tx_id,
                account_id="acc-rf",
                amount=amount,
            )
            await session.commit()

        async with AsyncClient(transport=transport, base_url="http://test") as client:

            async def refund(key: str) -> int:
                resp = await client.post(
                    f"/transactions/{tx_id}/refunds",
                    json={"amount": "60.00"},
                    headers={"Idempotency-Key": key},
                )
                return resp.status_code

            codes = await asyncio.gather(refund("a"), refund("b"))
            assert sorted(codes) == [200, 409]

            ok = await client.post(
                f"/transactions/{tx_id}/refunds",
                json={"amount": "30.00"},
                headers={"Idempotency-Key": "c"},
            )
            assert ok.status_code == 200
            failing = await client.post(
                f"/transactions/{tx_id}/refunds",
                json={"amount": "10.00"},
                headers={"Idempotency-Key": "d"},
            )
            assert failing.status_code == 200
            over = await client.post(
                f"/transactions/{tx_id}/refunds",
                json={"amount": "0.01"},
                headers={"Idempotency-Key": "e"},
            )
            assert over.status_code == 409

        ok_id = UUID(ok.json()["refund_id"])
        for _ in range(2):
            async with session_factory() as session:
                await apply_psp_refund_succeeded(
                    session,
                    transaction_id=tx_id,
                    account_id="acc-rf",
                    refund_id=ok_id,
                    amount=Decimal("30.00"),
                )
                await session.commit()
            await _release_refund_reserve(UUID(failing.json()["refund_id"]))

        async with session_factory() as session:
            payment = await session.get(PaymentRow, tx_id)
            assert payment is not None
            assert payment.refunded == Decimal("30.00")
            assert payment.reserved == Decimal("60.00")
            assert payment.status == "partially_refunded"
    finally:
        await close_db()
