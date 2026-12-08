from __future__ import annotations

import asyncio
import contextlib
import signal
import time
from datetime import UTC, datetime
from typing import Any

from opentelemetry.instrumentation.utils import suppress_instrumentation
from sqlalchemy import func, select

from txguard.common.config import Settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_OUTBOX_PENDING
from txguard.common.models import OutboxRow
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server

log = get_logger(__name__)

RELAY_LOCK_ID = 0x7867_7264
PENDING_REFRESH_S = 1.0


async def _pending_count() -> int:
    factory = get_session_factory()
    async with factory() as session:
        result = await session.scalar(
            select(func.count()).select_from(OutboxRow).where(OutboxRow.published_at.is_(None))
        )
        return int(result or 0)


async def _publish_batch(producer: KafkaProducer, limit: int) -> int:
    factory = get_session_factory()
    async with factory() as session:
        if not await session.scalar(select(func.pg_try_advisory_xact_lock(RELAY_LOCK_ID))):
            await session.commit()
            return 0
        stmt = (
            select(OutboxRow)
            .where(OutboxRow.published_at.is_(None))
            .order_by(OutboxRow.id)
            .limit(limit)
        )
        rows = list((await session.scalars(stmt)).all())
        if not rows:
            await session.commit()
            return 0

        messages: list[dict[str, Any]] = []
        for row in rows:
            headers = {str(k): str(v) for k, v in (row.headers or {}).items()}
            messages.append(
                {
                    "topic": row.topic,
                    "key": row.key,
                    "value": row.payload,
                    "event_type": headers.get("event-type", ""),
                    "headers": headers,
                }
            )
        await producer.send_many(messages)
        now = datetime.now(UTC)
        for row in rows:
            row.published_at = now
        await session.commit()
        return len(rows)


async def run(settings: Settings) -> None:
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    init_db(settings)

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=settings.service_name,
        service_name=settings.service_name,
    )
    await producer.start()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    log.info("outbox_relay_started", batch_size=settings.outbox_batch_size)

    pending_refreshed_at = 0.0
    try:
        while not stop.is_set():
            with suppress_instrumentation():
                if time.monotonic() - pending_refreshed_at >= PENDING_REFRESH_S:
                    TXG_OUTBOX_PENDING.set(await _pending_count())
                    pending_refreshed_at = time.monotonic()
                count = await _publish_batch(producer, settings.outbox_batch_size)
            if count == 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop.wait(),
                        timeout=settings.outbox_poll_interval_ms / 1000.0,
                    )
                continue
            log.debug("outbox_published", count=count)
    finally:
        await producer.stop()
        await close_db()
        shutdown_telemetry()
        shutdown_logging()
        log.info("outbox_relay_stopped")


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
