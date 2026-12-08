from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from aiokafka import ConsumerRecord
from pydantic import ValidationError

from txguard.common.config import Settings
from txguard.common.feature_windows import update_windows
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import retry_topic
from txguard.domain.features import compute_features
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionCreated, TransactionEnriched

log = get_logger(__name__)

TOPIC = "transactions.v1"
OUT_TOPIC = "transactions.enriched.v1"
GROUP_ID = "feature-worker"
EVENT_TYPE = "transaction.enriched"

_producer: KafkaProducer | None = None


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _producer is not None
    try:
        raw = decode_json(record)
        envelope = EventEnvelope[TransactionCreated].model_validate(raw)
    except (PermanentError, ValidationError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    tx = envelope.payload
    snapshot = await update_windows(get_redis(), tx)
    features = compute_features(tx, snapshot)
    out = EventEnvelope[TransactionEnriched](
        event_id=new_uuid7(),
        event_type=EVENT_TYPE,
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="feature-worker",
        payload=TransactionEnriched(transaction=tx, features=features),
    )
    await _producer.send(
        OUT_TOPIC,
        key=tx.account_id,
        value=out.model_dump(mode="json"),
        event_type=EVENT_TYPE,
    )
    log.debug(
        "transaction_enriched",
        event_id=str(envelope.event_id),
        transaction_id=str(tx.transaction_id),
        account_id=tx.account_id,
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
        topics=[TOPIC, retry_topic(TOPIC)],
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
    log.info("feature_worker_started", metrics_port=settings.metrics_port)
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
