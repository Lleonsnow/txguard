from __future__ import annotations

import json
from typing import Any

from aiokafka import AIOKafkaProducer
from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from txguard.common.logging import get_logger
from txguard.common.metrics import TXG_EVENTS_PRODUCED_TOTAL

log = get_logger(__name__)
tracer = trace.get_tracer(__name__)


def _serialize_value(value: Any) -> bytes:
    if isinstance(value, bytes):
        return value
    return json.dumps(value, default=str).encode("utf-8")


def _serialize_key(key: str | bytes | None) -> bytes | None:
    if key is None:
        return None
    if isinstance(key, bytes):
        return key
    return key.encode("utf-8")


class KafkaProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str,
        service_name: str | None = None,
        max_batch_size: int = 262_144,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._client_id = client_id
        self._service_name = service_name or client_id
        self._max_batch_size = max_batch_size
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            client_id=self._client_id,
            acks="all",
            enable_idempotence=True,
            linger_ms=5,
            max_batch_size=self._max_batch_size,
            compression_type="lz4",
            value_serializer=_serialize_value,
            key_serializer=_serialize_key,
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
        value: dict[str, Any] | bytes,
        event_type: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        await self.send_many(
            [
                {
                    "topic": topic,
                    "key": key,
                    "value": value,
                    "event_type": event_type,
                    "headers": headers or {},
                }
            ]
        )

    async def send_many(self, messages: list[dict[str, Any]]) -> None:
        if self._producer is None:
            raise RuntimeError("producer not started")

        pending: list[tuple[str, Any, Any]] = []
        for msg in messages:
            topic = str(msg["topic"])
            key = str(msg["key"])
            headers_in: dict[str, str] = dict(msg.get("headers") or {})
            event_type = str(msg.get("event_type") or headers_in.get("event-type", ""))
            value = msg["value"]

            parent_ctx = otel_context.get_current()
            if "traceparent" in headers_in:
                parent_ctx = propagate.extract(headers_in)

            span = tracer.start_span(
                f"publish {topic}",
                context=parent_ctx,
                kind=SpanKind.PRODUCER,
            )
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", topic)
            span.set_attribute("messaging.operation", "publish")
            span.set_attribute("messaging.kafka.message.key", key)

            token = otel_context.attach(trace.set_span_in_context(span, parent_ctx))
            try:
                carrier: dict[str, str] = {}
                propagate.inject(carrier)
                kafka_headers: list[tuple[str, bytes]] = []
                if event_type:
                    kafka_headers.append(("event-type", event_type.encode("utf-8")))
                for header_key, header_value in carrier.items():
                    kafka_headers.append((header_key, header_value.encode("utf-8")))
                for header_key, header_value in headers_in.items():
                    if header_key in {"traceparent", "tracestate", "event-type"}:
                        continue
                    kafka_headers.append((header_key, header_value.encode("utf-8")))

                fut = await self._producer.send(
                    topic,
                    value=value,
                    key=key,
                    headers=kafka_headers,
                )
                pending.append((topic, fut, span))
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                span.end()
                raise
            finally:
                otel_context.detach(token)

        for topic, fut, span in pending:
            try:
                await fut
                TXG_EVENTS_PRODUCED_TOTAL.labels(service=self._service_name, topic=topic).inc()
                span.end()
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                span.end()
                raise
