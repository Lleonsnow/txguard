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
from txguard.events.ledger import LedgerChargeRequested
from txguard.events.payments import PspChargeFailed, PspChargeSucceeded, PspRefundSucceeded

log = get_logger(__name__)

LOCK_KEY = 7_420_001
PAY_TOPIC = "payments.v1"
LEDGER_TOPIC = "ledger.v1"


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
    status = str(data.get("status", "succeeded"))
    if status == "failed":
        event_type = "psp.charge_failed"
        payload: PspChargeSucceeded | PspChargeFailed = PspChargeFailed(
            transaction_id=UUID(str(data["transaction_id"])),
            account_id=str(data["account_id"]),
            amount=Decimal(str(data["amount"])),
            provider_event_id=provider_event_id,
            provider_charge_id=str(data["charge_id"]),
            reason=str(data.get("reason", "declined")),
            occurred_at=occurred_at,
        )
    else:
        event_type = "psp.charge_succeeded"
        payload = PspChargeSucceeded(
            transaction_id=UUID(str(data["transaction_id"])),
            account_id=str(data["account_id"]),
            amount=Decimal(str(data["amount"])),
            provider_event_id=provider_event_id,
            provider_charge_id=str(data["charge_id"]),
            occurred_at=occurred_at,
        )
    envelope: EventEnvelope[PspChargeSucceeded | PspChargeFailed] = EventEnvelope(
        event_id=new_uuid7(),
        event_type=event_type,
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="reconciler",
        payload=payload,
    )
    headers: dict[str, str] = {}
    propagate.inject(headers)
    headers["event-type"] = event_type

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
                event_type=event_type,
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
    log.info(
        "reconciler_recovered_webhook",
        transaction_id=str(transaction_id),
        event_type=event_type,
    )
    return True


async def _recover_refund(
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    refund_id: UUID,
    account_id: str,
) -> bool:
    resp = await client.get(f"{settings.psp_base_url.rstrip('/')}/refunds/{refund_id}")
    if resp.status_code == 404:
        return False
    resp.raise_for_status()
    data = resp.json()
    if str(data.get("status", "")) != "succeeded":
        return False
    provider_event_id = str(data["provider_event_id"])
    occurred_at = datetime.fromisoformat(str(data["occurred_at"]))
    payload = PspRefundSucceeded(
        transaction_id=UUID(str(data["transaction_id"])),
        account_id=str(data["account_id"]),
        refund_id=UUID(str(data["refund_id"])),
        amount=Decimal(str(data["amount"])),
        provider_event_id=provider_event_id,
        provider_refund_id=str(data["provider_refund_id"]),
        occurred_at=occurred_at,
    )
    envelope: EventEnvelope[PspRefundSucceeded] = EventEnvelope(
        event_id=new_uuid7(),
        event_type="psp.refund_succeeded",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="reconciler",
        payload=payload,
    )
    headers: dict[str, str] = {}
    propagate.inject(headers)
    headers["event-type"] = "psp.refund_succeeded"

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
                event_type="psp.refund_succeeded",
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
    log.info("reconciler_recovered_refund", refund_id=str(refund_id))
    return True


_CHARGE_MISMATCH_SQL = text(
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

_REFUND_MISMATCH_SQL = text(
    """
    SELECT t.refund_id, t.transaction_id, t.account_id,
           t.amount AS psp_amount, r.amount AS ledger_amount
    FROM unnest(
        CAST(:refund_ids AS uuid[]),
        CAST(:tx_ids AS uuid[]),
        CAST(:accounts AS text[]),
        CAST(:amounts AS numeric[])
    ) AS t(refund_id, transaction_id, account_id, amount)
    LEFT JOIN ledger_entries r
        ON r.refund_id = t.refund_id AND r.kind = 'refund'
    WHERE r.refund_id IS NULL OR r.amount <> t.amount
    """
)

_OPEN_ISSUE_SQL = text(
    """
    INSERT INTO reconciliation_issues (kind, transaction_id, detail)
    SELECT CAST(:kind AS varchar), CAST(:transaction_id AS uuid), CAST(:detail AS jsonb)
    WHERE NOT EXISTS (
        SELECT 1 FROM reconciliation_issues
        WHERE kind = CAST(:kind AS varchar)
          AND transaction_id = CAST(:transaction_id AS uuid)
          AND resolved_at IS NULL
          AND (
            CAST(:detail AS jsonb)->>'refund_id' IS NULL
            OR detail->>'refund_id' IS NOT DISTINCT FROM CAST(:detail AS jsonb)->>'refund_id'
          )
    )
    RETURNING id
    """
)

_STUCK_CHARGING_SQL = text(
    """
    SELECT transaction_id, account_id, amount
    FROM payments
    WHERE status = 'charging'
      AND updated_at < now() - make_interval(secs => :stuck_seconds)
    ORDER BY updated_at
    LIMIT 1000
    """
)


async def _rerequest_charge(
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
) -> bool:
    payload = LedgerChargeRequested(
        transaction_id=transaction_id,
        account_id=account_id,
        amount=amount,
    )
    envelope = EventEnvelope[LedgerChargeRequested](
        event_id=new_uuid7(),
        event_type="ledger.charge_requested",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="reconciler",
        payload=payload,
    )
    headers: dict[str, str] = {}
    propagate.inject(headers)
    headers["event-type"] = "ledger.charge_requested"

    async with get_session_factory()() as session:
        opened = (
            await session.execute(
                _OPEN_ISSUE_SQL,
                {
                    "kind": "stuck_charging",
                    "transaction_id": transaction_id,
                    "detail": json.dumps({}),
                },
            )
        ).first()
        if opened:
            session.add(
                OutboxRow(
                    aggregate_id=account_id,
                    topic=LEDGER_TOPIC,
                    key=account_id,
                    payload=envelope.model_dump(mode="json"),
                    headers=headers,
                )
            )
            log.info(
                "reconciler_rerequested_charge",
                transaction_id=str(transaction_id),
            )
        await session.commit()
    return opened is not None


async def run_once(settings: Settings, client: httpx.AsyncClient) -> None:
    now = datetime.now(UTC)
    resp = await client.get(
        f"{settings.psp_base_url.rstrip('/')}/settlements",
        params={
            "since": (now - timedelta(seconds=settings.reconcile_lookback_seconds)).isoformat()
        },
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
    refunds = [
        item
        for item in items
        if item.get("kind") == "refund"
        and datetime.fromisoformat(str(item["occurred_at"])) <= cutoff
    ]

    to_recover_charges: list[tuple[UUID, str]] = []
    to_recover_refunds: list[tuple[UUID, str]] = []
    stuck_rows: list[Any] = []
    missing_webhook = 0
    missing_refund_webhook = 0
    amount_mismatch = 0

    async with get_session_factory()() as session:
        locked = await session.scalar(text(f"SELECT pg_try_advisory_xact_lock({LOCK_KEY})"))
        if not locked:
            await session.rollback()
            return

        if charges:
            rows = (
                await session.execute(
                    _CHARGE_MISMATCH_SQL,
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
                    to_recover_charges.append((row["transaction_id"], row["account_id"]))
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

        if refunds:
            rows = (
                await session.execute(
                    _REFUND_MISMATCH_SQL,
                    {
                        "refund_ids": [UUID(str(item["refund_id"])) for item in refunds],
                        "tx_ids": [UUID(str(item["transaction_id"])) for item in refunds],
                        "accounts": [str(item["account_id"]) for item in refunds],
                        "amounts": [Decimal(str(item["amount"])) for item in refunds],
                    },
                )
            ).mappings()
            for row in rows:
                if row["ledger_amount"] is None:
                    missing_refund_webhook += 1
                    kind = "missing_refund_webhook"
                    detail = {
                        "psp": str(row["psp_amount"]),
                        "refund_id": str(row["refund_id"]),
                    }
                    to_recover_refunds.append((row["refund_id"], row["account_id"]))
                else:
                    amount_mismatch += 1
                    kind = "amount_mismatch"
                    detail = {
                        "psp": str(row["psp_amount"]),
                        "ledger": str(row["ledger_amount"]),
                        "refund_id": str(row["refund_id"]),
                    }
                await session.execute(
                    _OPEN_ISSUE_SQL,
                    {
                        "kind": kind,
                        "transaction_id": row["transaction_id"],
                        "detail": json.dumps(detail),
                    },
                )

        stuck_rows = list(
            (
                await session.execute(
                    _STUCK_CHARGING_SQL,
                    {"stuck_seconds": settings.reconcile_stuck_seconds},
                )
            ).mappings()
        )

        await session.execute(
            text(
                "UPDATE reconciliation_issues i SET resolved_at = now()"
                " WHERE i.resolved_at IS NULL AND i.kind = 'missing_webhook'"
                " AND EXISTS (SELECT 1 FROM ledger_entries c"
                "   WHERE c.transaction_id = i.transaction_id AND c.kind = 'capture')"
            )
        )
        await session.execute(
            text(
                "UPDATE reconciliation_issues i SET resolved_at = now()"
                " WHERE i.resolved_at IS NULL AND i.kind = 'missing_refund_webhook'"
                " AND EXISTS ("
                "   SELECT 1 FROM ledger_entries r"
                "   WHERE r.transaction_id = i.transaction_id AND r.kind = 'refund'"
                "     AND r.refund_id = CAST(i.detail->>'refund_id' AS uuid)"
                " )"
            )
        )
        await session.execute(
            text(
                "UPDATE reconciliation_issues i SET resolved_at = now()"
                " WHERE i.resolved_at IS NULL AND i.kind = 'stuck_charging'"
                " AND EXISTS ("
                "   SELECT 1 FROM payments p"
                "   WHERE p.transaction_id = i.transaction_id AND p.status <> 'charging'"
                " )"
            )
        )
        await session.commit()

    for transaction_id, account_id in to_recover_charges:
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

    for refund_id, account_id in to_recover_refunds:
        try:
            await _recover_refund(settings, client, refund_id=refund_id, account_id=account_id)
        except Exception as exc:
            log.warning(
                "reconciler_recover_refund_failed",
                refund_id=str(refund_id),
                error=repr(exc),
            )

    stuck_charging = len(stuck_rows)
    for row in stuck_rows:
        transaction_id = row["transaction_id"]
        account_id = str(row["account_id"])
        amount = Decimal(str(row["amount"]))
        try:
            resp = await client.get(f"{settings.psp_base_url.rstrip('/')}/charges/{transaction_id}")
            if resp.status_code == 404:
                await _rerequest_charge(
                    transaction_id=transaction_id,
                    account_id=account_id,
                    amount=amount,
                )
                continue
            resp.raise_for_status()
            async with get_session_factory()() as session:
                await session.execute(
                    _OPEN_ISSUE_SQL,
                    {
                        "kind": "stuck_charging",
                        "transaction_id": transaction_id,
                        "detail": json.dumps({}),
                    },
                )
                await session.commit()
            await _recover_charge(
                settings, client, transaction_id=transaction_id, account_id=account_id
            )
        except Exception as exc:
            log.warning(
                "reconciler_stuck_charging_failed",
                transaction_id=str(transaction_id),
                error=repr(exc),
            )

    async with get_session_factory()() as session:
        unresolved = await session.scalar(
            text("SELECT count(*) FROM reconciliation_issues WHERE resolved_at IS NULL")
        )

    TXG_RECONCILIATION_MISMATCHES.labels(kind="missing_webhook").set(missing_webhook)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="missing_refund_webhook").set(missing_refund_webhook)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="amount_mismatch").set(amount_mismatch)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="stuck_charging").set(stuck_charging)
    TXG_RECONCILIATION_MISMATCHES.labels(kind="open").set(float(unresolved or 0))
    TXG_RECONCILIATION_RUNS_TOTAL.inc()
    log.info(
        "reconciler_run",
        checked_charges=len(charges),
        checked_refunds=len(refunds),
        missing_webhook=missing_webhook,
        missing_refund_webhook=missing_refund_webhook,
        amount_mismatch=amount_mismatch,
        stuck_charging=stuck_charging,
        open_issues=int(unresolved or 0),
    )


async def run(settings: Settings) -> None:
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    init_db(settings)

    client = httpx.AsyncClient(timeout=settings.reconcile_http_timeout_s)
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
