from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import Response
from opentelemetry import propagate
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.common.config import Settings, get_settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.ids import new_uuid7
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_WEBHOOKS_TOTAL
from txguard.common.models import OutboxRow, RefundRow, TransactionRow
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.events.envelope import EventEnvelope
from txguard.events.payments import (
    PspChargeFailed,
    PspChargeSucceeded,
    PspRefundFailed,
    PspRefundSucceeded,
    RefundRequested,
)
from txguard.events.transaction import Channel, TransactionCreated

log = get_logger(__name__)

TOPIC = "transactions.v1"
EVENT_TYPE = "transaction.created"
PAY_TOPIC = "payments.v1"
WEBHOOK_MAX_AGE = timedelta(minutes=5)


class TransactionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: str
    merchant_id: str
    mcc: str
    amount: Decimal
    currency: str = "USD"
    country: str
    device_id: str
    ip: str
    channel: Channel = Channel.ECOM
    transaction_id: UUID | None = None
    created_at: datetime | None = None


class TransactionResponse(BaseModel):
    event_id: UUID
    transaction_id: UUID


class BatchTransactionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[TransactionRequest] = Field(min_length=1)


class BatchTransactionResponse(BaseModel):
    items: list[TransactionResponse]


class RefundRequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Decimal


class RefundResponse(BaseModel):
    refund_id: UUID
    transaction_id: UUID
    amount: Decimal


def _build_envelope(
    body: TransactionRequest,
    *,
    producer: str,
    now: datetime,
) -> tuple[EventEnvelope[TransactionCreated], TransactionCreated]:
    transaction_id = body.transaction_id or new_uuid7()
    created_at = body.created_at or now
    payload = TransactionCreated(
        transaction_id=transaction_id,
        account_id=body.account_id,
        merchant_id=body.merchant_id,
        mcc=body.mcc,
        amount=body.amount,
        currency=body.currency,
        country=body.country,
        device_id=body.device_id,
        ip=body.ip,
        channel=body.channel,
        created_at=created_at,
    )
    envelope: EventEnvelope[TransactionCreated] = EventEnvelope(
        event_id=new_uuid7(),
        event_type=EVENT_TYPE,
        event_version=1,
        occurred_at=now,
        producer=producer,
        payload=payload,
    )
    return envelope, payload


async def _persist(
    session: AsyncSession,
    envelope: EventEnvelope[TransactionCreated],
    payload: TransactionCreated,
) -> None:
    headers: dict[str, str] = {}
    propagate.inject(headers)
    headers["event-type"] = EVENT_TYPE
    session.add(
        TransactionRow(
            transaction_id=payload.transaction_id,
            account_id=payload.account_id,
            merchant_id=payload.merchant_id,
            mcc=payload.mcc,
            amount=payload.amount,
            currency=payload.currency,
            country=payload.country,
            device_id=payload.device_id,
            ip=payload.ip,
            channel=payload.channel.value,
            created_at=payload.created_at,
        )
    )
    session.add(
        OutboxRow(
            aggregate_id=payload.account_id,
            topic=TOPIC,
            key=payload.account_id,
            payload=envelope.model_dump(mode="json"),
            headers=headers,
        )
    )


def _verify_psp_signature(secret: str, body: bytes, signature: str | None) -> str | None:
    if not signature:
        return "bad_signature"
    parts = dict(item.split("=", 1) for item in signature.split(",") if "=" in item)
    ts_raw = parts.get("t")
    v1 = parts.get("v1")
    if not ts_raw or not v1:
        return "bad_signature"
    try:
        ts = int(ts_raw)
    except ValueError:
        return "bad_signature"
    now = int(datetime.now(UTC).timestamp())
    if abs(now - ts) > int(WEBHOOK_MAX_AGE.total_seconds()):
        return "stale"
    expected = hmac.new(secret.encode(), f"{ts_raw}.".encode() + body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, v1):
        return "bad_signature"
    return None


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        _ = app
        setup_logging(cfg.service_name, cfg.log_level, cfg.otel_endpoint)
        setup_telemetry(cfg.service_name, cfg.otel_endpoint, cfg.trace_sample_ratio)
        init_db(cfg)
        log.info("ingest_api_started")
        yield
        await close_db()
        shutdown_telemetry()
        shutdown_logging()
        log.info("ingest_api_stopped")

    app = FastAPI(title="txguard ingest-api", lifespan=lifespan)
    app.state.settings = cfg

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/transactions", response_model=TransactionResponse)
    async def create_transaction(body: TransactionRequest) -> TransactionResponse:
        now = datetime.now(UTC)
        envelope, payload = _build_envelope(body, producer=cfg.service_name, now=now)
        factory = get_session_factory()
        async with factory() as session:
            await _persist(session, envelope, payload)
            await session.commit()
        log.debug(
            "transaction_accepted",
            event_id=str(envelope.event_id),
            transaction_id=str(payload.transaction_id),
            topic=TOPIC,
        )
        return TransactionResponse(
            event_id=envelope.event_id,
            transaction_id=payload.transaction_id,
        )

    @app.post("/transactions:batch", response_model=BatchTransactionResponse)
    async def create_transactions_batch(body: BatchTransactionRequest) -> BatchTransactionResponse:
        now = datetime.now(UTC)
        responses: list[TransactionResponse] = []
        factory = get_session_factory()
        async with factory() as session:
            for item in body.items:
                envelope, payload = _build_envelope(item, producer=cfg.service_name, now=now)
                await _persist(session, envelope, payload)
                responses.append(
                    TransactionResponse(
                        event_id=envelope.event_id,
                        transaction_id=payload.transaction_id,
                    )
                )
            await session.commit()
        log.debug("transactions_batch_accepted", count=len(responses))
        return BatchTransactionResponse(items=responses)

    @app.post("/webhooks/psp")
    async def psp_webhook(
        request: Request,
        x_psp_signature: str | None = Header(default=None, alias="X-PSP-Signature"),
    ) -> dict[str, str]:
        try:
            body = await request.body()
        except Exception:
            return {"status": "disconnected"}
        outcome = _verify_psp_signature(cfg.psp_webhook_secret, body, x_psp_signature)
        if outcome is not None:
            TXG_WEBHOOKS_TOTAL.labels(outcome=outcome).inc()
            raise HTTPException(status_code=401, detail=outcome)

        try:
            data = json.loads(body)
        except json.JSONDecodeError as exc:
            TXG_WEBHOOKS_TOTAL.labels(outcome="bad_signature").inc()
            raise HTTPException(status_code=401, detail="bad_payload") from exc

        event_type = str(data.get("event_type", ""))
        provider_event_id = str(data.get("provider_event_id", ""))
        if not provider_event_id:
            TXG_WEBHOOKS_TOTAL.labels(outcome="bad_signature").inc()
            raise HTTPException(status_code=401, detail="missing_provider_event_id")
        payload_data = {k: v for k, v in data.items() if k != "event_type"}

        try:
            if event_type == "psp.charge_succeeded":
                payload_model: (
                    PspChargeSucceeded | PspChargeFailed | PspRefundSucceeded | PspRefundFailed
                ) = PspChargeSucceeded.model_validate(payload_data)
            elif event_type == "psp.charge_failed":
                payload_model = PspChargeFailed.model_validate(payload_data)
            elif event_type == "psp.refund_succeeded":
                payload_model = PspRefundSucceeded.model_validate(payload_data)
            elif event_type == "psp.refund_failed":
                payload_model = PspRefundFailed.model_validate(payload_data)
            else:
                TXG_WEBHOOKS_TOTAL.labels(outcome="ok").inc()
                return {"status": "ignored"}
        except Exception as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        envelope = EventEnvelope(
            event_id=new_uuid7(),
            event_type=event_type,
            event_version=1,
            occurred_at=datetime.now(UTC),
            producer="psp-emulator",
            payload=payload_model,
        )
        headers: dict[str, str] = {}
        propagate.inject(headers)
        headers["event-type"] = event_type
        account_id = payload_model.account_id
        payload_json = envelope.model_dump(mode="json")

        factory = get_session_factory()
        async with factory() as session:
            inserted = await session.scalar(
                text(
                    "INSERT INTO psp_events (provider_event_id, event_type, payload)"
                    " VALUES (:provider_event_id, :event_type, CAST(:payload AS jsonb))"
                    " ON CONFLICT (provider_event_id) DO NOTHING"
                    " RETURNING id"
                ),
                {
                    "provider_event_id": provider_event_id,
                    "event_type": event_type,
                    "payload": json.dumps(payload_json),
                },
            )
            if inserted is None:
                await session.rollback()
                TXG_WEBHOOKS_TOTAL.labels(outcome="duplicate").inc()
                return {"status": "duplicate"}
            await session.execute(
                text(
                    "INSERT INTO outbox (aggregate_id, topic, key, payload, headers)"
                    " VALUES (:aggregate_id, :topic, :key, CAST(:payload AS jsonb),"
                    " CAST(:headers AS jsonb))"
                ),
                {
                    "aggregate_id": account_id,
                    "topic": PAY_TOPIC,
                    "key": account_id,
                    "payload": json.dumps(payload_json),
                    "headers": json.dumps(headers),
                },
            )
            await session.commit()

        TXG_WEBHOOKS_TOTAL.labels(outcome="ok").inc()
        return {"status": "ok"}

    @app.post("/webhooks/psp:batch")
    async def psp_webhook_batch(request: Request) -> dict[str, int]:
        try:
            body = await request.body()
        except Exception:
            return {"ok": 0, "duplicate": 0, "error": 1}
        outcome = _verify_psp_signature(
            cfg.psp_webhook_secret, body, request.headers.get("X-PSP-Signature")
        )
        if outcome is not None:
            TXG_WEBHOOKS_TOTAL.labels(outcome=outcome).inc()
            raise HTTPException(status_code=401, detail=outcome)
        try:
            data = json.loads(body)
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=401, detail="bad_payload") from exc
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list) or not items:
            raise HTTPException(status_code=422, detail="items_required")

        ok = 0
        duplicate = 0
        rows_psp: list[dict[str, object]] = []
        rows_outbox: list[dict[str, object]] = []
        seen: set[str] = set()
        for raw in items:
            if not isinstance(raw, dict):
                continue
            event_type = str(raw.get("event_type", ""))
            provider_event_id = str(raw.get("provider_event_id", ""))
            if not provider_event_id or provider_event_id in seen:
                continue
            seen.add(provider_event_id)
            payload_data = {k: v for k, v in raw.items() if k != "event_type"}
            try:
                if event_type == "psp.charge_succeeded":
                    payload_model: (
                        PspChargeSucceeded | PspChargeFailed | PspRefundSucceeded | PspRefundFailed
                    ) = PspChargeSucceeded.model_validate(payload_data)
                elif event_type == "psp.charge_failed":
                    payload_model = PspChargeFailed.model_validate(payload_data)
                elif event_type == "psp.refund_succeeded":
                    payload_model = PspRefundSucceeded.model_validate(payload_data)
                elif event_type == "psp.refund_failed":
                    payload_model = PspRefundFailed.model_validate(payload_data)
                else:
                    continue
            except Exception:
                continue
            envelope = EventEnvelope(
                event_id=new_uuid7(),
                event_type=event_type,
                event_version=1,
                occurred_at=datetime.now(UTC),
                producer="psp-emulator",
                payload=payload_model,
            )
            headers: dict[str, str] = {}
            propagate.inject(headers)
            headers["event-type"] = event_type
            payload_json = envelope.model_dump(mode="json")
            rows_psp.append(
                {
                    "provider_event_id": provider_event_id,
                    "event_type": event_type,
                    "payload": json.dumps(payload_json),
                }
            )
            rows_outbox.append(
                {
                    "aggregate_id": payload_model.account_id,
                    "topic": PAY_TOPIC,
                    "key": payload_model.account_id,
                    "payload": json.dumps(payload_json),
                    "headers": json.dumps(headers),
                    "provider_event_id": provider_event_id,
                }
            )

        if not rows_psp:
            return {"ok": 0, "duplicate": 0}

        factory = get_session_factory()
        async with factory() as session:
            inserted_ids = (
                (
                    await session.execute(
                        text(
                            "INSERT INTO psp_events (provider_event_id, event_type, payload)"
                            " SELECT u.provider_event_id, u.event_type, u.payload::jsonb"
                            " FROM unnest("
                            "  CAST(:ids AS text[]), CAST(:types AS text[]),"
                            "  CAST(:payloads AS text[])"
                            " ) AS u(provider_event_id, event_type, payload)"
                            " ON CONFLICT (provider_event_id) DO NOTHING"
                            " RETURNING provider_event_id"
                        ),
                        {
                            "ids": [r["provider_event_id"] for r in rows_psp],
                            "types": [r["event_type"] for r in rows_psp],
                            "payloads": [r["payload"] for r in rows_psp],
                        },
                    )
                )
                .scalars()
                .all()
            )
            inserted = set(inserted_ids)
            duplicate = len(rows_psp) - len(inserted)
            out_rows = [r for r in rows_outbox if r["provider_event_id"] in inserted]
            if out_rows:
                await session.execute(
                    text(
                        "INSERT INTO outbox (aggregate_id, topic, key, payload, headers)"
                        " SELECT u.aggregate_id, u.topic, u.key, u.payload::jsonb, u.headers::jsonb"
                        " FROM unnest("
                        "  CAST(:aggregates AS text[]), CAST(:topics AS text[]),"
                        "  CAST(:keys AS text[]), CAST(:payloads AS text[]),"
                        "  CAST(:headers AS text[])"
                        " ) AS u(aggregate_id, topic, key, payload, headers)"
                    ),
                    {
                        "aggregates": [r["aggregate_id"] for r in out_rows],
                        "topics": [r["topic"] for r in out_rows],
                        "keys": [r["key"] for r in out_rows],
                        "payloads": [r["payload"] for r in out_rows],
                        "headers": [r["headers"] for r in out_rows],
                    },
                )
            await session.commit()
            ok = len(inserted)

        TXG_WEBHOOKS_TOTAL.labels(outcome="ok").inc(ok)
        if duplicate:
            TXG_WEBHOOKS_TOTAL.labels(outcome="duplicate").inc(duplicate)
        return {"ok": ok, "duplicate": duplicate}

    @app.post("/transactions/{transaction_id}/refunds", response_model=RefundResponse)
    async def create_refund(
        transaction_id: UUID,
        body: RefundRequestBody,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> RefundResponse:
        if not idempotency_key:
            raise HTTPException(status_code=422, detail="Idempotency-Key required")
        if body.amount <= 0:
            raise HTTPException(status_code=422, detail="amount must be > 0")

        factory = get_session_factory()
        async with factory() as session:
            existing = (
                (
                    await session.execute(
                        text(
                            "SELECT refund_id, amount, status FROM refunds"
                            " WHERE idempotency_key = :key"
                        ),
                        {"key": idempotency_key},
                    )
                )
                .mappings()
                .first()
            )
            if existing is not None:
                return RefundResponse(
                    refund_id=existing["refund_id"],
                    transaction_id=transaction_id,
                    amount=existing["amount"],
                )

            payment = (
                (
                    await session.execute(
                        text(
                            "SELECT account_id, status, captured, refunded FROM payments"
                            " WHERE transaction_id = :transaction_id"
                        ),
                        {"transaction_id": transaction_id},
                    )
                )
                .mappings()
                .first()
            )
            if payment is None:
                raise HTTPException(status_code=409, detail="payment_not_found")

            updated = await session.execute(
                text(
                    "UPDATE payments SET reserved = reserved + :amount, updated_at = now()"
                    " WHERE transaction_id = :transaction_id"
                    " AND status IN ('captured', 'partially_refunded')"
                    " AND captured - refunded - reserved >= :amount"
                    " RETURNING account_id"
                ),
                {"transaction_id": transaction_id, "amount": body.amount},
            )
            account_id = updated.scalar_one_or_none()
            if account_id is None:
                raise HTTPException(status_code=409, detail="refund_not_allowed")

            refund_id = new_uuid7()
            now = datetime.now(UTC)
            payload = RefundRequested(
                transaction_id=transaction_id,
                account_id=account_id,
                refund_id=refund_id,
                amount=body.amount,
                idempotency_key=idempotency_key,
                occurred_at=now,
            )
            envelope: EventEnvelope[RefundRequested] = EventEnvelope(
                event_id=new_uuid7(),
                event_type="refund.requested",
                event_version=1,
                occurred_at=now,
                producer=cfg.service_name,
                payload=payload,
            )
            headers: dict[str, str] = {}
            propagate.inject(headers)
            headers["event-type"] = "refund.requested"
            session.add(
                RefundRow(
                    refund_id=refund_id,
                    transaction_id=transaction_id,
                    amount=body.amount,
                    status="pending",
                    idempotency_key=idempotency_key,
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

        return RefundResponse(
            refund_id=refund_id,
            transaction_id=transaction_id,
            amount=body.amount,
        )

    FastAPIInstrumentor.instrument_app(app)
    return app


def build_default_app() -> FastAPI:
    return create_app()
