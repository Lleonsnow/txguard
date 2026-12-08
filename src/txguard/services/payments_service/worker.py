from __future__ import annotations

import asyncio
from decimal import Decimal
from uuid import UUID

import httpx
from aiokafka import ConsumerRecord
from pydantic import ValidationError
from sqlalchemy import text

from txguard.common.config import Settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.errors import InfrastructureError
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_PSP_REQUESTS_TOTAL
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import original_topic_from_retry, retry_topic
from txguard.events.envelope import EventEnvelope
from txguard.events.ledger import LedgerChargeRequested
from txguard.events.payments import PspRefundFailed, RefundRequested

log = get_logger(__name__)

LEDGER_TOPIC = "ledger.v1"
PAY_TOPIC = "payments.v1"
GROUP_ID = "payments-service"

_http: httpx.AsyncClient | None = None
_settings: Settings | None = None
_psp_sem: asyncio.Semaphore | None = None
_PSP_CONCURRENCY = 128


def _base_topic(topic: str) -> str:
    if topic.endswith(".retry.v1"):
        return original_topic_from_retry(topic)
    return topic


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _http is not None and _settings is not None
    try:
        raw = decode_json(record)
    except (PermanentError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    topic = _base_topic(record.topic)
    event_type = str(raw.get("event_type", ""))

    if event_type == "ledger.charge_requested" or (
        topic == LEDGER_TOPIC and event_type == "ledger.charge_requested"
    ):
        try:
            env = EventEnvelope[LedgerChargeRequested].model_validate(raw)
        except ValidationError as exc:
            raise PermanentError(str(exc)) from exc
        await _charge(env.payload.transaction_id, env.payload.account_id, env.payload.amount)
        return

    if event_type == "refund.requested":
        try:
            env_r = EventEnvelope[RefundRequested].model_validate(raw)
        except ValidationError as exc:
            raise PermanentError(str(exc)) from exc
        await _refund(env_r.payload)
        return

    if event_type == "psp.refund_failed":
        try:
            env_f = EventEnvelope[PspRefundFailed].model_validate(raw)
        except ValidationError as exc:
            raise PermanentError(str(exc)) from exc
        await _release_refund_reserve(env_f.payload.refund_id)
        return

    if topic == LEDGER_TOPIC:
        return
    if topic == PAY_TOPIC and event_type.startswith("psp.charge"):
        return
    if topic == PAY_TOPIC and event_type == "psp.refund_succeeded":
        return


async def _charge(transaction_id: UUID, account_id: str, amount: Decimal) -> None:
    assert _http is not None and _settings is not None and _psp_sem is not None
    try:
        async with _psp_sem:
            resp = await _http.post(
                f"{_settings.psp_base_url.rstrip('/')}/charges",
                json={
                    "transaction_id": str(transaction_id),
                    "account_id": account_id,
                    "amount": str(amount),
                },
                headers={"Idempotency-Key": str(transaction_id)},
            )
    except httpx.TimeoutException as exc:
        TXG_PSP_REQUESTS_TOTAL.labels(op="charge", outcome="timeout").inc()
        raise InfrastructureError("psp_timeout") from exc
    except httpx.HTTPError as exc:
        TXG_PSP_REQUESTS_TOTAL.labels(op="charge", outcome="error").inc()
        raise InfrastructureError("psp_unreachable") from exc

    if resp.status_code >= 500:
        TXG_PSP_REQUESTS_TOTAL.labels(op="charge", outcome="5xx").inc()
        raise InfrastructureError(f"psp_5xx:{resp.status_code}")
    if resp.status_code >= 400:
        TXG_PSP_REQUESTS_TOTAL.labels(op="charge", outcome="4xx").inc()
        raise PermanentError(f"psp_4xx:{resp.status_code}:{resp.text}")
    TXG_PSP_REQUESTS_TOTAL.labels(op="charge", outcome="ok").inc()
    log.debug("psp_charge_ok", transaction_id=str(transaction_id))


async def _refund(payload: RefundRequested) -> None:
    assert _http is not None and _settings is not None and _psp_sem is not None
    try:
        async with _psp_sem:
            resp = await _http.post(
                f"{_settings.psp_base_url.rstrip('/')}/refunds",
                json={
                    "transaction_id": str(payload.transaction_id),
                    "account_id": payload.account_id,
                    "refund_id": str(payload.refund_id),
                    "amount": str(payload.amount),
                },
                headers={"Idempotency-Key": payload.idempotency_key},
            )
    except httpx.TimeoutException as exc:
        TXG_PSP_REQUESTS_TOTAL.labels(op="refund", outcome="timeout").inc()
        raise InfrastructureError("psp_timeout") from exc
    except httpx.HTTPError as exc:
        TXG_PSP_REQUESTS_TOTAL.labels(op="refund", outcome="error").inc()
        raise InfrastructureError("psp_unreachable") from exc

    if resp.status_code >= 500:
        TXG_PSP_REQUESTS_TOTAL.labels(op="refund", outcome="5xx").inc()
        raise InfrastructureError(f"psp_5xx:{resp.status_code}")
    if resp.status_code >= 400:
        TXG_PSP_REQUESTS_TOTAL.labels(op="refund", outcome="4xx").inc()
        raise PermanentError(f"psp_4xx:{resp.status_code}:{resp.text}")
    TXG_PSP_REQUESTS_TOTAL.labels(op="refund", outcome="ok").inc()


async def _release_refund_reserve(refund_id: UUID) -> None:
    async with get_session_factory()() as session:
        await session.execute(
            text(
                "WITH moved AS ("
                "  UPDATE refunds SET status = 'failed'"
                "  WHERE refund_id = :refund_id AND status = 'pending'"
                "  RETURNING transaction_id, amount"
                ")"
                " UPDATE payments p SET reserved = p.reserved - moved.amount, updated_at = now()"
                " FROM moved WHERE p.transaction_id = moved.transaction_id"
            ),
            {"refund_id": refund_id},
        )
        await session.commit()


async def run(settings: Settings) -> None:
    global _http, _settings, _psp_sem
    _settings = settings
    _psp_sem = asyncio.Semaphore(_PSP_CONCURRENCY)
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    await init_redis(settings)
    init_db(settings)

    _http = httpx.AsyncClient(
        timeout=settings.psp_http_timeout_s,
        limits=httpx.Limits(
            max_connections=_PSP_CONCURRENCY,
            max_keepalive_connections=0,
        ),
    )
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=f"{settings.service_name}-producer",
        service_name=settings.service_name,
    )
    await producer.start()

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        topics=[
            LEDGER_TOPIC,
            retry_topic(LEDGER_TOPIC),
            PAY_TOPIC,
            retry_topic(PAY_TOPIC),
        ],
        client_id=settings.service_name,
        handler=handle_message,
        redis=get_redis(),
        producer=producer,
        service_name=settings.service_name,
        max_inflight=settings.max_inflight,
        idempotency_ttl_seconds=settings.idempotency_ttl_seconds,
        shutdown_timeout_s=settings.consumer_shutdown_timeout_s,
    )
    await consumer.start()
    consumer.install_signal_handlers()
    log.info("payments_service_started", metrics_port=settings.metrics_port)
    try:
        await consumer.run()
    finally:
        await producer.stop()
        await _http.aclose()
        await close_redis()
        await close_db()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
