from __future__ import annotations

import asyncio
import json
import random
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from starlette.responses import JSONResponse

from txguard.common.config import Settings, get_settings
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.services.psp_emulator.store import PspConfig, PspStore

log = get_logger(__name__)

_CONFIG_KEY = "psp:runtime_config"


class PspRuntimeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fail_5xx_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    timeout_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    delay_ms: int | None = Field(default=None, ge=0)
    webhook_dup_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    webhook_reorder_delay_ms: int | None = Field(default=None, ge=0)
    webhook_loss_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    decline_rate: float | None = Field(default=None, ge=0.0, le=1.0)


def _parse_uuid(value: Any, field: str) -> UUID:
    try:
        return UUID(str(value))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=422, detail=f"invalid_{field}") from exc


def _parse_amount(value: Any) -> Decimal:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, TypeError) as exc:
        raise HTTPException(status_code=422, detail="invalid_amount") from exc
    if amount <= 0:
        raise HTTPException(status_code=422, detail="invalid_amount")
    return amount


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        setup_logging(cfg.service_name, cfg.log_level, cfg.otel_endpoint)
        setup_telemetry(cfg.service_name, cfg.otel_endpoint, cfg.trace_sample_ratio)
        redis = await init_redis(cfg)
        store = PspStore(
            PspConfig(
                fail_5xx_rate=cfg.psp_fail_5xx_rate,
                timeout_rate=cfg.psp_timeout_rate,
                delay_ms=cfg.psp_delay_ms,
                webhook_dup_rate=cfg.psp_webhook_dup_rate,
                webhook_reorder_delay_ms=cfg.psp_webhook_reorder_delay_ms,
                webhook_loss_rate=cfg.psp_webhook_loss_rate,
                decline_rate=cfg.psp_decline_rate,
                webhook_url=cfg.psp_webhook_url,
                webhook_secret=cfg.psp_webhook_secret,
            ),
            redis=redis,
        )
        raw = await redis.get(_CONFIG_KEY)
        if raw:
            for key, value in json.loads(raw).items():
                setattr(store.config, key, value)
        app.state.store = store

        async def _config_poller() -> None:
            while True:
                try:
                    raw_cfg = await redis.get(_CONFIG_KEY)
                    if raw_cfg:
                        for key, value in json.loads(raw_cfg).items():
                            setattr(store.config, key, value)
                except Exception as exc:
                    log.warning("psp_config_poll_failed", error=repr(exc))
                await asyncio.sleep(0.5)

        poller = asyncio.create_task(_config_poller())
        store.start_webhook_workers(32)
        log.info("psp_emulator_started")
        yield
        poller.cancel()
        await asyncio.gather(poller, return_exceptions=True)
        await store.stop_webhook_workers()
        await store.http.aclose()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()

    app = FastAPI(title="txguard psp-emulator", lifespan=lifespan)
    app.state.settings = cfg

    def _store() -> PspStore:
        store = app.state.store
        assert isinstance(store, PspStore)
        return store

    async def _pre_fault(store: PspStore) -> None:
        if store.config.delay_ms > 0:
            await asyncio.sleep(store.config.delay_ms / 1000.0)
        if random.random() < store.config.fail_5xx_rate:
            raise HTTPException(status_code=503, detail="psp_unavailable")

    async def _post_timeout(store: PspStore) -> None:
        if random.random() < store.config.timeout_rate:
            await asyncio.sleep(cfg.psp_http_timeout_s + 0.05)
            raise HTTPException(status_code=504, detail="psp_timeout")

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/config")
    async def update_config(body: PspRuntimeConfig) -> dict[str, float | int | str]:
        store = _store()
        data = body.model_dump(exclude_none=True)
        for key, value in data.items():
            setattr(store.config, key, value)
        current: dict[str, float | int | str] = {
            "fail_5xx_rate": store.config.fail_5xx_rate,
            "timeout_rate": store.config.timeout_rate,
            "delay_ms": store.config.delay_ms,
            "webhook_dup_rate": store.config.webhook_dup_rate,
            "webhook_reorder_delay_ms": store.config.webhook_reorder_delay_ms,
            "webhook_loss_rate": store.config.webhook_loss_rate,
            "decline_rate": store.config.decline_rate,
        }
        await store.redis.set(_CONFIG_KEY, json.dumps(current))
        return current

    @app.post("/charges")
    async def create_charge(request: Request) -> JSONResponse:
        store = _store()
        idempotency_key = request.headers.get("Idempotency-Key")
        if not idempotency_key:
            raise HTTPException(status_code=422, detail="Idempotency-Key required")
        await _pre_fault(store)
        try:
            raw = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=422, detail="invalid_json") from exc
        if not isinstance(raw, dict):
            raise HTTPException(status_code=422, detail="invalid_json")
        transaction_id = _parse_uuid(raw.get("transaction_id"), "transaction_id")
        account_id = str(raw.get("account_id", ""))
        if not account_id:
            raise HTTPException(status_code=422, detail="account_id_required")
        amount = _parse_amount(raw.get("amount"))
        body = {
            "transaction_id": str(transaction_id),
            "account_id": account_id,
            "amount": str(amount),
        }
        try:
            record, created = await store.create_charge(
                idempotency_key=idempotency_key,
                transaction_id=transaction_id,
                account_id=account_id,
                amount=amount,
                body=body,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if created:
            payload = {
                "transaction_id": str(record.transaction_id),
                "account_id": record.account_id,
                "amount": str(record.amount),
                "provider_event_id": record.provider_event_id,
                "provider_charge_id": record.charge_id,
                "occurred_at": record.created_at.isoformat(),
            }
            if record.status == "failed":
                payload["reason"] = "declined"
                await store.schedule_webhook("psp.charge_failed", payload)
            else:
                await store.schedule_webhook("psp.charge_succeeded", payload)
        await _post_timeout(store)
        return JSONResponse(
            {
                "charge_id": record.charge_id,
                "status": record.status,
                "provider_event_id": record.provider_event_id,
            }
        )

    @app.post("/refunds")
    async def create_refund(request: Request) -> JSONResponse:
        store = _store()
        idempotency_key = request.headers.get("Idempotency-Key")
        if not idempotency_key:
            raise HTTPException(status_code=422, detail="Idempotency-Key required")
        await _pre_fault(store)
        try:
            raw = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=422, detail="invalid_json") from exc
        if not isinstance(raw, dict):
            raise HTTPException(status_code=422, detail="invalid_json")
        transaction_id = _parse_uuid(raw.get("transaction_id"), "transaction_id")
        refund_id = _parse_uuid(raw.get("refund_id"), "refund_id")
        account_id = str(raw.get("account_id", ""))
        if not account_id:
            raise HTTPException(status_code=422, detail="account_id_required")
        amount = _parse_amount(raw.get("amount"))
        body = {
            "transaction_id": str(transaction_id),
            "account_id": account_id,
            "refund_id": str(refund_id),
            "amount": str(amount),
        }
        try:
            record, created = await store.create_refund(
                idempotency_key=idempotency_key,
                transaction_id=transaction_id,
                account_id=account_id,
                refund_id=refund_id,
                amount=amount,
                body=body,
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
        await _post_timeout(store)
        return JSONResponse(
            {
                "refund_id": record.refund_id,
                "provider_refund_id": record.provider_refund_id,
                "status": record.status,
                "provider_event_id": record.provider_event_id,
            }
        )

    @app.get("/charges/{charge_id}")
    async def get_charge(charge_id: str) -> dict[str, str]:
        record = await _store().get_charge(charge_id)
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

    @app.get("/refunds/{refund_id}")
    async def get_refund(refund_id: str) -> dict[str, str]:
        record = await _store().get_refund(refund_id)
        if record is None:
            raise HTTPException(status_code=404, detail="refund_not_found")
        return {
            "refund_id": record.refund_id,
            "provider_refund_id": record.provider_refund_id,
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
        return {"items": await _store().settlements_since(since)}

    @app.post("/webhooks/replay/{charge_id}")
    async def replay_webhook(charge_id: str) -> dict[str, str]:
        store = _store()
        record = await store.get_charge(charge_id)
        if record is None:
            raise HTTPException(status_code=404, detail="charge_not_found")
        event_type = "psp.charge_failed" if record.status == "failed" else "psp.charge_succeeded"
        payload: dict[str, str] = {
            "transaction_id": str(record.transaction_id),
            "account_id": record.account_id,
            "amount": str(record.amount),
            "provider_event_id": record.provider_event_id,
            "provider_charge_id": record.charge_id,
            "occurred_at": record.created_at.isoformat(),
        }
        if record.status == "failed":
            payload["reason"] = "declined"
        await store.schedule_webhook(event_type, payload)
        return {"status": "scheduled"}

    return app


def build_default_app() -> FastAPI:
    return create_app()
