from __future__ import annotations

import json
from typing import Any

from aiokafka import AIOKafkaProducer
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from txguard.common.logging import get_logger

log = get_logger(__name__)
tracer = trace.get_tracer(__name__)


class KafkaProducer:
    def __init__(self, bootstrap_servers: str, client_id: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._client_id = client_id
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            client_id=self._client_id,
            acks="all",
            enable_idempotence=True,
            linger_ms=5,
            compression_type="lz4",
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        )
        await self._producer.start()
        log.info("kafka_producer_started", bootstrap=self._bootstrap_servers)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
            log.info("kafka_producer_stopped")

    async def send(
        self,
        topic: str,
        *,
        key: str,
        value: dict[str, Any],
        event_type: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        if self._producer is None:
            raise RuntimeError("producer not started")

        with tracer.start_as_current_span(
            f"publish {topic}",
            kind=SpanKind.PRODUCER,
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", topic)
            span.set_attribute("messaging.operation", "publish")
            span.set_attribute("messaging.kafka.message.key", key)

            carrier: dict[str, str] = {}
            propagate.inject(carrier)
            kafka_headers: list[tuple[str, bytes]] = [
                ("event-type", event_type.encode("utf-8")),
            ]
            for header_key, header_value in carrier.items():
                kafka_headers.append((header_key, header_value.encode("utf-8")))
            if headers:
                for header_key, header_value in headers.items():
                    kafka_headers.append((header_key, header_value.encode("utf-8")))

            try:
                await self._producer.send_and_wait(
                    topic,
                    value=value,
                    key=key,
                    headers=kafka_headers,
                )
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                raise
