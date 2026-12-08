from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import FastAPI
from fastapi.responses import Response
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict

from txguard.common.config import Settings, get_settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging
from txguard.common.telemetry import setup_telemetry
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


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    producer = KafkaProducer(
        bootstrap_servers=cfg.kafka_bootstrap,
        client_id=cfg.service_name,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        _ = app
        setup_logging(cfg.service_name, cfg.log_level, cfg.otel_endpoint)
        setup_telemetry(cfg.service_name, cfg.otel_endpoint, cfg.trace_sample_ratio)
        await producer.start()
        log.info("ingest_api_started")
        yield
        await producer.stop()
        log.info("ingest_api_stopped")

    app = FastAPI(title="txguard ingest-api", lifespan=lifespan)
    app.state.producer = producer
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
        event_id = new_uuid7()
        envelope: EventEnvelope[TransactionCreated] = EventEnvelope(
            event_id=event_id,
            event_type=EVENT_TYPE,
            event_version=1,
            occurred_at=now,
            producer=cfg.service_name,
            payload=payload,
        )
        value: dict[str, Any] = envelope.model_dump(mode="json")
        await producer.send(
            TOPIC,
            key=payload.account_id,
            value=value,
            event_type=EVENT_TYPE,
        )
        log.info(
            "transaction_published",
            event_id=str(event_id),
            transaction_id=str(transaction_id),
            topic=TOPIC,
        )
        return TransactionResponse(event_id=event_id, transaction_id=transaction_id)

    FastAPIInstrumentor.instrument_app(app)
    return app


def build_default_app() -> FastAPI:
    return create_app()
