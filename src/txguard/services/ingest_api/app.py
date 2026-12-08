from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from fastapi import FastAPI
from fastapi.responses import Response
from opentelemetry import propagate
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.common.config import Settings, get_settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.ids import new_uuid7
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.models import OutboxRow, TransactionRow
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import Channel, TransactionCreated

log = get_logger(__name__)

TOPIC = "transactions.v1"
EVENT_TYPE = "transaction.created"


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

    FastAPIInstrumentor.instrument_app(app)
    return app


def build_default_app() -> FastAPI:
    return create_app()
