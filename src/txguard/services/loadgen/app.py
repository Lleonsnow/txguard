from __future__ import annotations

import multiprocessing as mp
import os
import shutil
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest, multiprocess
from pydantic import BaseModel, ConfigDict, Field

from txguard.common.config import Settings, get_settings
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.services.loadgen.config_store import LoadgenConfig, read_config, write_config
from txguard.services.loadgen.worker import worker_main

log = get_logger(__name__)

_workers: list[mp.process.BaseProcess] = []
_stop_event: Any = None


class ConfigUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rps: float = Field(ge=1, le=100_000)
    fraud_rate: float = Field(ge=0.0, le=0.2)
    mode: str
    accounts: int | None = Field(default=None, ge=1, le=100_000)


def _settings_dict(settings: Settings) -> dict[str, Any]:
    return settings.model_dump()


def _ensure_multiproc_dir() -> Path:
    path = Path(os.environ.get("PROMETHEUS_MULTIPROC_DIR", "/tmp/txg_prom"))
    if path.exists():
        shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)
    os.environ["PROMETHEUS_MULTIPROC_DIR"] = str(path)
    return path


def _spawn_workers(settings: Settings) -> None:
    global _workers, _stop_event
    ctx = mp.get_context("spawn")
    _stop_event = ctx.Event()
    n = max(1, settings.loadgen_processes)
    payload = _settings_dict(settings)
    for i in range(n):
        proc = ctx.Process(
            target=worker_main,
            args=(i, n, payload, _stop_event),
            name=f"loadgen-worker-{i}",
            daemon=True,
        )
        proc.start()
        _workers.append(proc)
    log.info("loadgen_workers_started", count=n)


def _stop_workers() -> None:
    global _workers, _stop_event
    if _stop_event is not None:
        _stop_event.set()
    for proc in _workers:
        proc.join(timeout=5)
        if proc.is_alive():
            proc.terminate()
    _workers = []
    _stop_event = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    _ensure_multiproc_dir()
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    await init_redis(settings)
    defaults = LoadgenConfig(
        rps=settings.loadgen_rps,
        fraud_rate=settings.loadgen_fraud_rate,
        mode=settings.loadgen_mode,
        accounts=settings.loadgen_accounts,
    )
    existing = await read_config(get_redis(), defaults)
    await write_config(get_redis(), existing)
    _spawn_workers(settings)
    try:
        yield
    finally:
        _stop_workers()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def create_app() -> FastAPI:
    app = FastAPI(title="txguard-loadgen", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"]
    )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/config")
    async def get_config() -> dict[str, Any]:
        settings = get_settings()
        defaults = LoadgenConfig(
            rps=settings.loadgen_rps,
            fraud_rate=settings.loadgen_fraud_rate,
            mode=settings.loadgen_mode,
            accounts=settings.loadgen_accounts,
        )
        cfg = await read_config(get_redis(), defaults)
        return cfg.to_public()

    @app.post("/config")
    async def post_config(body: ConfigUpdate) -> dict[str, Any]:
        mode = body.mode.lower()
        if mode not in {"http", "kafka"}:
            raise HTTPException(status_code=400, detail="mode must be http or kafka")
        settings = get_settings()
        defaults = LoadgenConfig(
            rps=settings.loadgen_rps,
            fraud_rate=settings.loadgen_fraud_rate,
            mode=settings.loadgen_mode,
            accounts=settings.loadgen_accounts,
        )
        current = await read_config(get_redis(), defaults)
        cfg = LoadgenConfig(
            rps=body.rps,
            fraud_rate=body.fraud_rate,
            mode=mode,
            accounts=body.accounts if body.accounts is not None else current.accounts,
        )
        await write_config(get_redis(), cfg)
        log.info("loadgen_config_updated", **cfg.to_public())
        return cfg.to_public()

    @app.get("/metrics")
    async def metrics() -> Response:
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)  # type: ignore[no-untyped-call]
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    settings = Settings()
    uvicorn.run(
        create_app(),
        host="0.0.0.0",
        port=settings.loadgen_http_port,
        log_config=None,
    )
