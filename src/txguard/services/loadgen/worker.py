from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
from collections import deque
from datetime import UTC, datetime
from typing import Any

import httpx

from txguard.common.config import Settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_LOADGEN_SENT_TOTAL, TXG_LOADGEN_TARGET_RPS
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.domain.synthetic import SyntheticTransaction, build_account_maps, generate_one
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionCreated
from txguard.services.loadgen.config_store import (
    CONTROL_CHANNEL,
    LoadgenConfig,
    read_config,
)
from txguard.services.loadgen.token_bucket import TokenBucket

log = get_logger(__name__)

TOPIC = "transactions.v1"
EVENT_TYPE = "transaction.created"


def _tx_to_http_body(tx: TransactionCreated) -> dict[str, Any]:
    return {
        "transaction_id": str(tx.transaction_id),
        "account_id": tx.account_id,
        "merchant_id": tx.merchant_id,
        "mcc": tx.mcc,
        "amount": str(tx.amount),
        "currency": tx.currency,
        "country": tx.country,
        "device_id": tx.device_id,
        "ip": tx.ip,
        "channel": tx.channel.value if hasattr(tx.channel, "value") else str(tx.channel),
        "created_at": tx.created_at.isoformat(),
    }


async def run_worker(
    *,
    process_id: int,
    process_count: int,
    settings: Settings,
    stop_event: Any,
) -> None:
    os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", "/tmp/txg_prom")
    setup_logging(
        f"{settings.service_name}-w{process_id}",
        settings.log_level,
        settings.otel_endpoint,
    )
    setup_telemetry(
        f"{settings.service_name}-w{process_id}",
        settings.otel_endpoint,
        settings.trace_sample_ratio,
    )
    await init_redis(settings)
    redis = get_redis()

    defaults = LoadgenConfig(
        rps=settings.loadgen_rps,
        fraud_rate=settings.loadgen_fraud_rate,
        mode=settings.loadgen_mode,
        accounts=settings.loadgen_accounts,
    )
    cfg = await read_config(redis, defaults)
    per_process = cfg.rps / max(process_count, 1)
    bucket = TokenBucket(per_process)
    TXG_LOADGEN_TARGET_RPS.labels(mode=cfg.mode, process=str(process_id)).set(per_process)

    rng = random.Random(int(settings.loadgen_rps * 1000) + process_id)
    accounts, devices, countries = build_account_maps(cfg.accounts, rng)
    pending: deque[SyntheticTransaction] = deque()

    producer: KafkaProducer | None = None
    http: httpx.AsyncClient | None = None

    async def ensure_clients() -> None:
        nonlocal producer, http
        if cfg.mode == "kafka":
            if http is not None:
                await http.aclose()
                http = None
            if producer is None:
                producer = KafkaProducer(
                    bootstrap_servers=settings.kafka_bootstrap,
                    client_id=f"loadgen-{process_id}",
                    service_name=settings.service_name,
                )
                await producer.start()
        else:
            if producer is not None:
                await producer.stop()
                producer = None
            if http is None:
                http = httpx.AsyncClient(
                    base_url=settings.loadgen_ingest_url.rstrip("/"),
                    timeout=5.0,
                    limits=httpx.Limits(max_connections=64, max_keepalive_connections=64),
                )

    await ensure_clients()

    async def apply_cfg(new_cfg: LoadgenConfig) -> None:
        nonlocal cfg, accounts, devices, countries
        mode_changed = new_cfg.mode != cfg.mode
        accounts_changed = new_cfg.accounts != cfg.accounts
        if mode_changed:
            TXG_LOADGEN_TARGET_RPS.labels(mode=cfg.mode, process=str(process_id)).set(0)
        cfg = new_cfg
        rate = cfg.rps / max(process_count, 1)
        bucket.set_rate(rate)
        TXG_LOADGEN_TARGET_RPS.labels(mode=cfg.mode, process=str(process_id)).set(rate)
        if accounts_changed:
            accounts, devices, countries = build_account_maps(cfg.accounts, rng)
            pending.clear()
        if mode_changed:
            await ensure_clients()
        log.info("loadgen_config_applied", **cfg.to_public(), process=process_id, rate=rate)

    async def control_loop() -> None:
        backoff = 0.5
        while not stop_event.is_set():
            pubsub = redis.pubsub()
            try:
                await pubsub.subscribe(CONTROL_CHANNEL)
                refreshed = await read_config(redis, defaults)
                await apply_cfg(refreshed)
                backoff = 0.5
                while not stop_event.is_set():
                    msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg is None:
                        await asyncio.sleep(0.01)
                        continue
                    data = msg.get("data")
                    if not data:
                        continue
                    raw = json.loads(data) if isinstance(data, str) else data
                    await apply_cfg(LoadgenConfig.from_mapping(raw, cfg))
            except Exception as exc:
                log.warning("loadgen_pubsub_error", error=repr(exc), backoff_s=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 8.0)
            finally:
                with contextlib.suppress(Exception):
                    await pubsub.unsubscribe(CONTROL_CHANNEL)
                    await pubsub.aclose()

    async def send_one(row: SyntheticTransaction) -> None:
        tx = row.transaction
        if cfg.mode == "kafka":
            assert producer is not None
            envelope = EventEnvelope[TransactionCreated](
                event_id=new_uuid7(),
                event_type=EVENT_TYPE,
                event_version=1,
                occurred_at=datetime.now(UTC),
                producer=settings.service_name,
                payload=tx,
            )
            await producer.send(
                TOPIC,
                key=tx.account_id,
                value=envelope.model_dump(mode="json"),
                event_type=EVENT_TYPE,
            )
        else:
            assert http is not None
            resp = await http.post("/transactions", json=_tx_to_http_body(tx))
            resp.raise_for_status()
        TXG_LOADGEN_SENT_TOTAL.labels(mode=cfg.mode, process=str(process_id)).inc()

    async def generate_loop() -> None:
        while not stop_event.is_set():
            await bucket.acquire()
            if stop_event.is_set():
                break
            if not pending:
                now = datetime.now(UTC)
                pending.extend(
                    generate_one(
                        rng,
                        fraud_rate=cfg.fraud_rate,
                        accounts=accounts,
                        devices=devices,
                        countries=countries,
                        now=now,
                    )
                )
            row = pending.popleft()
            try:
                await send_one(row)
            except Exception as exc:
                log.warning("loadgen_send_failed", error=str(exc), mode=cfg.mode)
                await asyncio.sleep(0.05)

    control_task = asyncio.create_task(control_loop())
    senders = [asyncio.create_task(generate_loop()) for _ in range(settings.loadgen_concurrency)]
    log.info(
        "loadgen_worker_started",
        process=process_id,
        senders=len(senders),
        **cfg.to_public(),
    )
    try:
        while not stop_event.is_set():
            await asyncio.sleep(0.2)
    finally:
        for task in (control_task, *senders):
            task.cancel()
        await asyncio.gather(control_task, *senders, return_exceptions=True)
        if producer is not None:
            await producer.stop()
        if http is not None:
            await http.aclose()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def worker_main(
    process_id: int,
    process_count: int,
    settings_dict: dict[str, Any],
    stop_event: Any,
) -> None:
    settings = Settings(**settings_dict)
    asyncio.run(
        run_worker(
            process_id=process_id,
            process_count=process_count,
            settings=settings,
            stop_event=stop_event,
        )
    )
