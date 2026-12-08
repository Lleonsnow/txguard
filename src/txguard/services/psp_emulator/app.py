from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from txguard.common.config import Settings, get_settings
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.services.psp_emulator.store import PspConfig, PspStore

log = get_logger(__name__)


class ChargeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    amount: Decimal


class RefundRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    account_id: str
    refund_id: UUID
    amount: Decimal


class PspRuntimeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fail_5xx_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    timeout_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    delay_ms: int | None = Field(default=None, ge=0)
    webhook_dup_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    webhook_reorder_delay_ms: int | None = Field(default=None, ge=0)
    webhook_loss_rate: float | None = Field(default=None, ge=0.0, le=1.0)


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    store = PspStore(
        PspConfig(
            fail_5xx_rate=cfg.psp_fail_5xx_rate,
            timeout_rate=cfg.psp_timeout_rate,
            delay_ms=cfg.psp_delay_ms,
            webhook_dup_rate=cfg.psp_webhook_dup_rate,
            webhook_reorder_delay_ms=cfg.psp_webhook_reorder_delay_ms,
            webhook_loss_rate=cfg.psp_webhook_loss_rate,
            webhook_url=cfg.psp_webhook_url,
            webhook_secret=cfg.psp_webhook_secret,
        )
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        _ = app
        setup_logging(cfg.service_name, cfg.log_level, cfg.otel_endpoint)
        setup_telemetry(cfg.service_name, cfg.otel_endpoint, cfg.trace_sample_ratio)
        log.info("psp_emulator_started")
        yield
        await store.http.aclose()
        shutdown_telemetry()
        shutdown_logging()

    app = FastAPI(title="txguard psp-emulator", lifespan=lifespan)
    app.state.settings = cfg
    app.state.store = store

    async def _pre_fault() -> None:
        if store.config.delay_ms > 0:
            await asyncio.sleep(store.config.delay_ms / 1000.0)
        if random.random() < store.config.fail_5xx_rate:
            raise HTTPException(status_code=503, detail="psp_unavailable")

    async def _post_timeout() -> None:
        if random.random() < store.config.timeout_rate:
            await asyncio.sleep(cfg.psp_http_timeout_s + 1.0)
            raise HTTPException(status_code=504, detail="psp_timeout")

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/config")
    async def update_config(body: PspRuntimeConfig) -> dict[str, float | int | str]:
        data = body.model_dump(exclude_none=True)
        for key, value in data.items():
            setattr(store.config, key, value)
        return {
            "fail_5xx_rate": store.config.fail_5xx_rate,
            "timeout_rate": store.config.timeout_rate,
            "delay_ms": store.config.delay_ms,
            "webhook_dup_rate": store.config.webhook_dup_rate,
            "webhook_reorder_delay_ms": store.config.webhook_reorder_delay_ms,
            "webhook_loss_rate": store.config.webhook_loss_rate,
        }

    @app.post("/charges")
    async def create_charge(
        body: ChargeRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> dict[str, str]:
        if not idempotency_key:
            raise HTTPException(status_code=422, detail="Idempotency-Key required")
        await _pre_fault()
        raw = body.model_dump(mode="json")
        try:
            record, created = await store.create_charge(
                idempotency_key=idempotency_key,
                transaction_id=body.transaction_id,
                account_id=body.account_id,
                amount=body.amount,
                body=raw,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if created:
            await store.schedule_webhook(
                "psp.charge_succeeded",
                {
                    "transaction_id": str(record.transaction_id),
                    "account_id": record.account_id,
                    "amount": str(record.amount),
                    "provider_event_id": record.provider_event_id,
                    "provider_charge_id": record.charge_id,
                    "occurred_at": record.created_at.isoformat(),
                },
            )
        await _post_timeout()
        return {
            "charge_id": record.charge_id,
            "status": record.status,
            "provider_event_id": record.provider_event_id,
        }

    @app.post("/refunds")
    async def create_refund(
        body: RefundRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> dict[str, str]:
        if not idempotency_key:
            raise HTTPException(status_code=422, detail="Idempotency-Key required")
        await _pre_fault()
        raw = body.model_dump(mode="json")
        try:
            record, created = await store.create_refund(
                idempotency_key=idempotency_key,
                transaction_id=body.transaction_id,
                account_id=body.account_id,
                refund_id=body.refund_id,
                amount=body.amount,
                body=raw,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if created:
            await store.schedule_webhook(
                "psp.refund_succeeded",
                {
                    "transaction_id": str(record.transaction_id),
                    "account_id": record.account_id,
                    "refund_id": record.refund_id,
                    "amount": str(record.amount),
                    "provider_event_id": record.provider_event_id,
                    "provider_refund_id": record.provider_refund_id,
                    "occurred_at": record.created_at.isoformat(),
                },
            )
        await _post_timeout()
        return {
            "refund_id": record.refund_id,
            "provider_refund_id": record.provider_refund_id,
            "status": record.status,
            "provider_event_id": record.provider_event_id,
        }

    @app.get("/charges/{charge_id}")
    async def get_charge(charge_id: str) -> dict[str, str]:
        record = store.charges_by_id.get(charge_id)
        if record is None:
            for item in store.charges_by_key.values():
                if str(item.transaction_id) == charge_id or item.charge_id == charge_id:
                    record = item
                    break
        if record is None:
            # lookup by transaction_id
            for item in store.charges_by_id.values():
                if str(item.transaction_id) == charge_id:
                    record = item
                    break
        if record is None:
            raise HTTPException(status_code=404, detail="charge_not_found")
        return {
            "charge_id": record.charge_id,
            "transaction_id": str(record.transaction_id),
            "account_id": record.account_id,
            "amount": str(record.amount),
            "status": record.status,
            "provider_event_id": record.provider_event_id,
            "occurred_at": record.created_at.isoformat(),
        }

    @app.get("/settlements")
    async def settlements(
        since: Annotated[datetime, Query()],
    ) -> dict[str, list[dict[str, str]]]:
        if since.tzinfo is None:
            since = since.replace(tzinfo=UTC)
        return {"items": store.settlements_since(since)}

    @app.post("/webhooks/replay/{charge_id}")
    async def replay_webhook(charge_id: str) -> dict[str, str]:
        record = store.charges_by_id.get(charge_id)
        if record is None:
            raise HTTPException(status_code=404, detail="charge_not_found")
        await store.schedule_webhook(
            "psp.charge_succeeded",
            {
                "transaction_id": str(record.transaction_id),
                "account_id": record.account_id,
                "amount": str(record.amount),
                "provider_event_id": record.provider_event_id,
                "provider_charge_id": record.charge_id,
                "occurred_at": record.created_at.isoformat(),
            },
        )
        return {"status": "scheduled"}

    return app


def build_default_app() -> FastAPI:
    return create_app()
