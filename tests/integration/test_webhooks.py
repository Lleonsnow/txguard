from __future__ import annotations

import hashlib
import hmac
import json
import time
from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.config import Settings
from txguard.common.db import close_db, init_db
from txguard.common.ids import new_uuid7
from txguard.common.models import OutboxRow, PspEventRow
from txguard.services.ingest_api.app import create_app


def _sign(secret: str, body: bytes, ts: int | None = None) -> str:
    t = int(time.time()) if ts is None else ts
    mac = hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={t},v1={mac}"


@pytest.mark.asyncio
async def test_webhook_signature_and_dedup(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    secret = "test-secret"
    settings = Settings(postgres_dsn=postgres_dsn, psp_webhook_secret=secret)
    init_db(settings)
    app = create_app(settings)
    tx_id = new_uuid7()
    payload = {
        "event_type": "psp.charge_succeeded",
        "transaction_id": str(tx_id),
        "account_id": "acc-wh",
        "amount": "10.00",
        "provider_event_id": "evt-1",
        "provider_charge_id": "ch-1",
        "occurred_at": datetime.now(UTC).isoformat(),
    }
    body = json.dumps(payload).encode()

    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            bad = await client.post(
                "/webhooks/psp",
                content=body,
                headers={"X-PSP-Signature": "t=1,v1=deadbeef", "Content-Type": "application/json"},
            )
            assert bad.status_code == 401

            stale = await client.post(
                "/webhooks/psp",
                content=body,
                headers={
                    "X-PSP-Signature": _sign(secret, body, ts=int(time.time()) - 400),
                    "Content-Type": "application/json",
                },
            )
            assert stale.status_code == 401

            ok = await client.post(
                "/webhooks/psp",
                content=body,
                headers={
                    "X-PSP-Signature": _sign(secret, body),
                    "Content-Type": "application/json",
                },
            )
            assert ok.status_code == 200
            assert ok.json()["status"] == "ok"

            dup = await client.post(
                "/webhooks/psp",
                content=body,
                headers={
                    "X-PSP-Signature": _sign(secret, body),
                    "Content-Type": "application/json",
                },
            )
            assert dup.status_code == 200
            assert dup.json()["status"] == "duplicate"

        async with session_factory() as session:
            events = await session.scalar(select(func.count()).select_from(PspEventRow))
            outbox = await session.scalar(
                select(func.count()).select_from(OutboxRow).where(OutboxRow.topic == "payments.v1")
            )
            assert events == 1
            assert outbox == 1
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_webhook_batch_dedup(
    session_factory: async_sessionmaker[AsyncSession], postgres_dsn: str
) -> None:
    secret = "test-secret"
    settings = Settings(postgres_dsn=postgres_dsn, psp_webhook_secret=secret)
    init_db(settings)
    app = create_app(settings)

    def item(provider_event_id: str) -> dict[str, str]:
        return {
            "event_type": "psp.charge_succeeded",
            "transaction_id": str(new_uuid7()),
            "account_id": "acc-whb",
            "amount": "10.00",
            "provider_event_id": provider_event_id,
            "provider_charge_id": f"ch-{provider_event_id}",
            "occurred_at": datetime.now(UTC).isoformat(),
        }

    async def send(client: AsyncClient, items: list[dict[str, str]]) -> dict[str, int]:
        body = json.dumps({"items": items}).encode()
        resp = await client.post(
            "/webhooks/psp:batch",
            content=body,
            headers={"X-PSP-Signature": _sign(secret, body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        result: dict[str, int] = resp.json()
        return result

    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            bad = await client.post(
                "/webhooks/psp:batch",
                content=b'{"items": []}',
                headers={"X-PSP-Signature": "t=1,v1=deadbeef"},
            )
            assert bad.status_code == 401

            b1, b2, b3 = item("evt-b1"), item("evt-b2"), item("evt-b3")
            first = await send(client, [b1, b1, b2])
            assert first["ok"] == 2
            second = await send(client, [b2, b3])
            assert second == {"ok": 1, "duplicate": 1}

        async with session_factory() as session:
            events = await session.scalar(select(func.count()).select_from(PspEventRow))
            outbox = await session.scalar(
                select(func.count()).select_from(OutboxRow).where(OutboxRow.topic == "payments.v1")
            )
            assert events == 3
            assert outbox == 3
    finally:
        await close_db()
