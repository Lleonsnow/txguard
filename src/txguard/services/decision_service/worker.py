from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from aiokafka import ConsumerRecord
from pydantic import ValidationError

from txguard.common.config import Settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_DECISIONS_TOTAL, TXG_E2E_LATENCY_SECONDS
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import retry_topic
from txguard.domain.decision import decide
from txguard.events.decision import Decision, DecisionMade
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionScored

log = get_logger(__name__)

IN_TOPIC = "transactions.scored.v1"
OUT_TOPIC = "decisions.v1"
GROUP_ID = "decision-service"
EVENT_TYPE = "decision.made"

_producer: KafkaProducer | None = None


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _producer is not None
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
    TXG_E2E_LATENCY_SECONDS.labels(decision=result.decision.value).observe(latency)
    TXG_DECISIONS_TOTAL.labels(decision=result.decision.value).inc()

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
    emit = log.debug if result.decision == Decision.APPROVE else log.info
    emit(
        "decision_made",
        transaction_id=str(scored.transaction_id),
        decision=result.decision.value,
        score=result.score,
    )


async def run(settings: Settings) -> None:
    global _producer
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    await init_redis(settings)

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
        await _producer.stop()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
