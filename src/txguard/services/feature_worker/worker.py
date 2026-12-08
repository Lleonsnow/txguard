from __future__ import annotations

import asyncio

from aiokafka import ConsumerRecord

from txguard.common.config import Settings
from txguard.common.kafka.consumer import KafkaConsumer, decode_json
from txguard.common.logging import get_logger, setup_logging
from txguard.common.telemetry import setup_telemetry, start_metrics_server
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionCreated

log = get_logger(__name__)

TOPIC = "transactions.v1"
GROUP_ID = "feature-worker"


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    raw = decode_json(record)
    envelope = EventEnvelope[TransactionCreated].model_validate(raw)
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

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        topics=[TOPIC],
        client_id=settings.service_name,
        handler=handle_message,
    )
    await consumer.start()
    consumer.install_signal_handlers()
    log.info("feature_worker_started", metrics_port=settings.metrics_port)
    await consumer.run()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
