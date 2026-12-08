from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
from datetime import UTC, datetime

from aiokafka import ConsumerRecord
from pydantic import ValidationError

from txguard.common.config import Settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import (
    TXG_DECISIONS_TOTAL,
    TXG_E2E_LATENCY_SECONDS,
    observe_with_trace,
)
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import retry_topic
from txguard.domain.decision import decide
from txguard.events.decision import Decision, DecisionMade
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionScored
from txguard.services.decision_service.stats import StatsAggregator, stats_publisher

log = get_logger(__name__)

IN_TOPIC = "transactions.scored.v1"
OUT_TOPIC = "decisions.v1"
GROUP_ID = "decision-service"
EVENT_TYPE = "decision.made"

_producer: KafkaProducer | None = None
_stats: StatsAggregator | None = None


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _producer is not None and _stats is not None
    try:
        raw = decode_json(record)
        envelope = EventEnvelope[TransactionScored].model_validate(raw)
    except (PermanentError, ValidationError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    scored = envelope.payload
    result = decide(scored.score, scored.rules_hit)
    now = datetime.now(UTC)
    created = scored.created_at
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    latency = max(0.0, (now - created).total_seconds())
    observe_with_trace(
        TXG_E2E_LATENCY_SECONDS,
        latency,
        decision=result.decision.value,
    )
    TXG_DECISIONS_TOTAL.labels(decision=result.decision.value).inc()
    await _stats.record(result.decision.value, latency)

    out = EventEnvelope[DecisionMade](
        event_id=new_uuid7(),
        event_type=EVENT_TYPE,
        event_version=1,
        occurred_at=now,
        producer="decision-service",
        payload=DecisionMade(
            transaction_id=scored.transaction_id,
            account_id=scored.account_id,
            amount=scored.amount,
            decision=result.decision,
            reasons=result.reasons,
            score=result.score,
            created_at=scored.created_at,
        ),
    )
    await _producer.send(
        OUT_TOPIC,
        key=scored.account_id,
        value=out.model_dump(mode="json"),
        event_type=EVENT_TYPE,
    )

    if result.decision in {Decision.REVIEW, Decision.DECLINE}:
        channel = f"alerts.{result.decision.value}"
        alert = {
            "transaction_id": str(scored.transaction_id),
            "account_id": scored.account_id,
            "amount": str(scored.amount),
            "score": result.score,
            "decision": result.decision.value,
            "reasons": result.reasons,
            "created_at": scored.created_at.isoformat(),
        }
        await get_redis().publish(channel, json.dumps(alert))

    emit = log.debug if result.decision == Decision.APPROVE else log.info
    emit(
        "decision_made",
        transaction_id=str(scored.transaction_id),
        decision=result.decision.value,
        score=result.score,
    )


async def run(settings: Settings) -> None:
    global _producer, _stats
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    await init_redis(settings)

    _stats = StatsAggregator()
    stop = asyncio.Event()
    instance = os.environ.get("HOSTNAME") or socket.gethostname()
    stats_task = asyncio.create_task(stats_publisher(get_redis(), _stats, stop, instance))

    _producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=f"{settings.service_name}-producer",
        service_name=settings.service_name,
    )
    await _producer.start()

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        topics=[IN_TOPIC, retry_topic(IN_TOPIC)],
        client_id=settings.service_name,
        handler=handle_message,
        redis=get_redis(),
        producer=_producer,
        service_name=settings.service_name,
        max_inflight=settings.max_inflight,
        idempotency_ttl_seconds=settings.idempotency_ttl_seconds,
        shutdown_timeout_s=settings.consumer_shutdown_timeout_s,
    )
    await consumer.start()
    consumer.install_signal_handlers()
    log.info("decision_service_started", metrics_port=settings.metrics_port)
    try:
        await consumer.run()
    finally:
        stop.set()
        stats_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stats_task
        await _producer.stop()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
