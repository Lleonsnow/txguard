from __future__ import annotations

import asyncio
import json
import signal
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from txguard.common.logging import get_logger

log = get_logger(__name__)
tracer = trace.get_tracer(__name__)

MessageHandler = Callable[[ConsumerRecord[bytes, bytes]], Awaitable[None]]


class KafkaConsumer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        client_id: str,
        handler: MessageHandler,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._topics = topics
        self._client_id = client_id
        self._handler = handler
        self._consumer: AIOKafkaConsumer | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            *self._topics,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self._group_id,
            client_id=self._client_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await self._consumer.start()
        log.info(
            "kafka_consumer_started",
            group=self._group_id,
            topics=self._topics,
            bootstrap=self._bootstrap_servers,
        )

    async def stop(self) -> None:
        self._stop.set()
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
            log.info("kafka_consumer_stopped", group=self._group_id)

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._stop.set)

    async def run(self) -> None:
        if self._consumer is None:
            raise RuntimeError("consumer not started")

        try:
            while not self._stop.is_set():
                batch = await self._consumer.getmany(timeout_ms=500, max_records=50)
                if not batch:
                    continue
                for _tp, records in batch.items():
                    for record in records:
                        await self._process_record(record)
                await self._consumer.commit()
        finally:
            await self.stop()

    async def _process_record(self, record: ConsumerRecord[bytes, bytes]) -> None:
        carrier: dict[str, str] = {}
        if record.headers:
            for key, value in record.headers:
                try:
                    carrier[key] = value.decode("utf-8")
                except UnicodeDecodeError:
                    continue

        ctx = propagate.extract(carrier)
        topic = record.topic
        with tracer.start_as_current_span(
            f"process {topic}",
            context=ctx,
            kind=SpanKind.CONSUMER,
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", topic)
            span.set_attribute("messaging.operation", "process")
            span.set_attribute("messaging.kafka.destination.partition", record.partition)
            span.set_attribute("messaging.kafka.message.offset", record.offset)
            if record.key is not None:
                span.set_attribute(
                    "messaging.kafka.message.key",
                    record.key.decode("utf-8", errors="replace"),
                )
            try:
                await self._handler(record)
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                raise


def decode_json(record: ConsumerRecord[bytes, bytes]) -> dict[str, Any]:
    if record.value is None:
        raise ValueError("empty kafka message value")
    raw: Any = json.loads(record.value.decode("utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("kafka message value must be a JSON object")
    return raw


def topic_partition(record: ConsumerRecord[bytes, bytes]) -> TopicPartition:
    return TopicPartition(record.topic, record.partition)
