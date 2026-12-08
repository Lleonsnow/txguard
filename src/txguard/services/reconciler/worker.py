from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

import httpx
from opentelemetry import propagate
from sqlalchemy import text

from txguard.common.config import Settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.ids import new_uuid7
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_RECONCILIATION_MISMATCHES, TXG_RECONCILIATION_RUNS_TOTAL
from txguard.common.models import OutboxRow, PspEventRow
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.events.envelope import EventEnvelope
from txguard.events.payments import PspChargeSucceeded

log = get_logger(__name__)

LOCK_KEY = 7_420_001
PAY_TOPIC = "payments.v1"


async def _recover_charge(
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    transaction_id: UUID,
    account_id: str,
) -> bool:
    resp = await client.get(f"{settings.psp_base_url.rstrip('/')}/charges/{transaction_id}")
    if resp.status_code == 404:
        return False
    resp.raise_for_status()
    data = resp.json()
    provider_event_id = str(data["provider_event_id"])
    occurred_at = datetime.fromisoformat(str(data["occurred_at"]))
    payload = PspChargeSucceeded(
        transaction_id=UUID(str(data["transaction_id"])),
        account_id=str(data["account_id"]),
        amount=Decimal(str(data["amount"])),
        provider_event_id=provider_event_id,
        provider_charge_id=str(data["charge_id"]),
        occurred_at=occurred_at,
    )
    envelope: EventEnvelope[PspChargeSucceeded] = EventEnvelope(
        event_id=new_uuid7(),
        event_type="psp.charge_succeeded",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="reconciler",
        payload=payload,
    )
    headers: dict[str, str] = {}
    propagate.inject(headers)
    headers["event-type"] = "psp.charge_succeeded"

    async with get_session_factory()() as session:
        existing = await session.scalar(
            text("SELECT 1 FROM psp_events WHERE provider_event_id = :provider_event_id"),
            {"provider_event_id": provider_event_id},
        )
        if existing:
            return False
        session.add(
            PspEventRow(
                provider_event_id=provider_event_id,
                event_type="psp.charge_succeeded",
                payload=envelope.model_dump(mode="json"),
            )
        )
        session.add(
            OutboxRow(
                aggregate_id=account_id,
                topic=PAY_TOPIC,
                key=account_id,
                payload=envelope.model_dump(mode="json"),
                headers=headers,
            )
        )
        await session.commit()
    log.info("reconciler_recovered_webhook", transaction_id=str(transaction_id))
    return True


_MISMATCH_SQL = text(
    """
    SELECT t.transaction_id, t.account_id, t.amount AS psp_amount, c.amount AS ledger_amount
    FROM unnest(
        CAST(:ids AS uuid[]), CAST(:accounts AS text[]), CAST(:amounts AS numeric[])
    ) AS t(transaction_id, account_id, amount)
    LEFT JOIN ledger_entries c
        ON c.transaction_id = t.transaction_id AND c.kind = 'capture' AND c.refund_id IS NULL
    WHERE c.transaction_id IS NULL OR c.amount <> t.amount
    """
)

_OPEN_ISSUE_SQL = text(
    """
    INSERT INTO reconciliation_issues (kind, transaction_id, detail)
    SELECT :kind, :transaction_id, CAST(:detail AS jsonb)
    WHERE NOT EXISTS (
        SELECT 1 FROM reconciliation_issues
        WHERE kind = :kind AND transaction_id = :transaction_id AND resolved_at IS NULL
    )
    """
)


async def run_once(settings: Settings, client: httpx.AsyncClient) -> None:
    now = datetime.now(UTC)
    resp = await client.get(
        f"{settings.psp_base_url.rstrip('/')}/settlements",
        params={"since": (now - timedelta(hours=24)).isoformat()},
    )
    resp.raise_for_status()
    items: list[dict[str, Any]] = resp.json().get("items", [])

    cutoff = now - timedelta(seconds=settings.reconcile_grace_seconds)
    charges = [
        item
        for item in items
        if item.get("kind") == "charge"
        and datetime.fromisoformat(str(item["occurred_at"])) <= cutoff
    ]

    to_recover: list[tuple[UUID, str]] = []
    missing_webhook = 0
    amount_mismatch = 0

    async with get_session_factory()() as session:
        locked = await session.scalar(text(f"SELECT pg_try_advisory_xact_lock({LOCK_KEY})"))
        if not locked:
            await session.rollback()
            return

        rows = (
            await session.execute(
                _MISMATCH_SQL,
                {
                    "ids": [UUID(str(item["transaction_id"])) for item in charges],
                    "accounts": [str(item["account_id"]) for item in charges],
                    "amounts": [Decimal(str(item["amount"])) for item in charges],
                },
            )
        ).mappings()
        for row in rows:
            if row["ledger_amount"] is None:
                missing_webhook += 1
                kind = "missing_webhook"
                detail = {"psp": str(row["psp_amount"])}
                to_recover.append((row["transaction_id"], row["account_id"]))
            else:
                amount_mismatch += 1
                kind = "amount_mismatch"
                detail = {"psp": str(row["psp_amount"]), "ledger": str(row["ledger_amount"])}
            await session.execute(
                _OPEN_ISSUE_SQL,
                {
                    "kind": kind,
                    "transaction_id": row["transaction_id"],
                    "detail": json.dumps(detail),
                },
            )

        await session.execute(
            text(
                "UPDATE reconciliation_issues i SET resolved_at = now()"
                " WHERE i.resolved_at IS NULL AND i.kind = 'missing_webhook'"
                " AND EXISTS (SELECT 1 FROM ledger_entries c"
                "   WHERE c.transaction_id = i.transaction_id AND c.kind = 'capture')"
            )
        )
        unresolved = await session.scalar(
            text("SELECT count(*) FROM reconciliation_issues WHERE resolved_at IS NULL")
        )
        await session.commit()

    for transaction_id, account_id in to_recover:
        try:
            await _recover_charge(
                settings, client, transaction_id=transaction_id, account_id=account_id
            )
        except Exception as exc:
            log.warning(
                "reconciler_recover_failed",
                transaction_id=str(transaction_id),
                error=repr(exc),
            )

    TXG_RECONCILIATION_MISMATCHES.labels(kind="missing_webhook").set(missing_webhook)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="amount_mismatch").set(amount_mismatch)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="open").set(float(unresolved or 0))
    TXG_RECONCILIATION_RUNS_TOTAL.inc()
    log.info(
        "reconciler_run",
        checked=len(charges),
        missing_webhook=missing_webhook,
        amount_mismatch=amount_mismatch,
        open_issues=int(unresolved or 0),
    )


async def run(settings: Settings) -> None:
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    init_db(settings)

    client = httpx.AsyncClient(timeout=settings.psp_http_timeout_s)
    log.info(
        "reconciler_started",
        interval=settings.reconcile_interval_seconds,
        metrics_port=settings.metrics_port,
    )
    try:
        while True:
            try:
                await run_once(settings, client)
            except Exception as exc:
                log.warning("reconciler_run_failed", error=repr(exc))
            await asyncio.sleep(settings.reconcile_interval_seconds)
    finally:
        await client.aclose()
        await close_db()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
