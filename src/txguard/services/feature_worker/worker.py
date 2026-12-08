from __future__ import annotations

import asyncio

from aiokafka import ConsumerRecord
from pydantic import ValidationError

from txguard.common.config import Settings
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import retry_topic
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionCreated

log = get_logger(__name__)

TOPIC = "transactions.v1"
GROUP_ID = "feature-worker"


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    try:
        raw = decode_json(record)
        envelope = EventEnvelope[TransactionCreated].model_validate(raw)
    except (PermanentError, ValidationError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    log.info(
        "transaction_received",
        event_id=str(envelope.event_id),
        event_type=envelope.event_type,
        transaction_id=str(envelope.payload.transaction_id),
        account_id=envelope.payload.account_id,
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
    )


async def run(settings: Settings) -> None:
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    await init_redis(settings)

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=f"{settings.service_name}-producer",
        service_name=settings.service_name,
    )
    await producer.start()

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        topics=[TOPIC, retry_topic(TOPIC)],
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
    log.info("feature_worker_started", metrics_port=settings.metrics_port)
    try:
        await consumer.run()
    finally:
        await producer.stop()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
