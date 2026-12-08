from __future__ import annotations

import asyncio
import json
import signal
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, ConsumerRecord, TopicPartition
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode
from pydantic import ValidationError
from redis.asyncio import Redis

from txguard.common.errors import InfrastructureError, PermanentError, is_infrastructure_error
from txguard.common.idempotency import is_processed, mark_processed
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger
from txguard.common.metrics import (
    TXG_EVENT_PROCESSING_SECONDS,
    TXG_EVENTS_CONSUMED_TOTAL,
    TXG_INFLIGHT_TASKS,
    TXG_REBALANCES_TOTAL,
    observe_with_trace,
)
from txguard.common.topics import dlq_topic, original_topic_from_retry, retry_topic

log = get_logger(__name__)
tracer = trace.get_tracer(__name__)

MessageHandler = Callable[[ConsumerRecord[bytes, bytes]], Awaitable[None]]

IN_PROCESS_RETRIES = 3
MAX_ATTEMPT = 5
RETRY_BACKOFF_S = 1.0
COMMIT_INTERVAL_S = 1.0
INFRA_BACKOFF_S = 0.5
INFRA_BACKOFF_MAX_S = 8.0


class _RebalanceListener(ConsumerRebalanceListener):  # type: ignore[misc]
    def __init__(self, consumer: KafkaConsumer) -> None:
        self._consumer = consumer

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        await self._consumer.on_partitions_revoked(revoked)

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        await self._consumer.on_partitions_assigned(assigned)


class KafkaConsumer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        client_id: str,
        handler: MessageHandler,
        redis: Redis,
        producer: KafkaProducer,
        service_name: str,
        max_inflight: int = 64,
        idempotency_ttl_seconds: int = 86_400,
        shutdown_timeout_s: float = 25.0,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._topics = topics
        self._client_id = client_id
        self._handler = handler
        self._redis = redis
        self._producer = producer
        self._service_name = service_name
        self._max_inflight = max_inflight
        self._idempotency_ttl_seconds = idempotency_ttl_seconds
        self._shutdown_timeout_s = shutdown_timeout_s
        self._consumer: AIOKafkaConsumer | None = None
        self._stop = asyncio.Event()
        self._inflight_sem = asyncio.Semaphore(max_inflight)
        self._key_tails: dict[str, asyncio.Task[None]] = {}
        self._partition_tasks: dict[TopicPartition, set[asyncio.Task[None]]] = defaultdict(set)
        self._completed_offsets: dict[TopicPartition, set[int]] = defaultdict(set)
        self._commit_cursor: dict[TopicPartition, int] = {}
        self._commit_lock = asyncio.Lock()

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            *self._topics,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self._group_id,
            client_id=self._client_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        self._consumer.subscribe(self._topics, listener=_RebalanceListener(self))
        await self._consumer.start()
        log.info(
            "kafka_consumer_started",
            group=self._group_id,
            topics=self._topics,
            bootstrap=self._bootstrap_servers,
        )

    def stop(self) -> None:
        self._stop.set()

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._stop.set)

    async def run(self) -> None:
        if self._consumer is None:
            raise RuntimeError("consumer not started")

        last_commit = time.monotonic()
        try:
            while not self._stop.is_set():
                batch = await self._consumer.getmany(timeout_ms=500, max_records=500)
                for _tp, records in batch.items():
                    for record in records:
                        await self._schedule(record)
                if time.monotonic() - last_commit >= COMMIT_INTERVAL_S:
                    await self._commit_pending()
                    last_commit = time.monotonic()
            await self._drain(timeout=self._shutdown_timeout_s)
            await self._commit_pending()
        finally:
            if self._consumer is not None:
                await self._consumer.stop()
                self._consumer = None
                log.info("kafka_consumer_stopped", group=self._group_id)

    async def _schedule(self, record: ConsumerRecord[bytes, bytes]) -> None:
        await self._inflight_sem.acquire()
        TXG_INFLIGHT_TASKS.labels(service=self._service_name).inc()
        tp = TopicPartition(record.topic, record.partition)
        async with self._commit_lock:
            if tp not in self._commit_cursor:
                self._commit_cursor[tp] = record.offset
        key = record.key.decode("utf-8", errors="replace") if record.key else ""
        task = asyncio.create_task(self._run_after(self._key_tails.get(key), record))
        self._key_tails[key] = task
        self._partition_tasks[tp].add(task)

        def _done(t: asyncio.Task[None], partition: TopicPartition = tp) -> None:
            self._partition_tasks[partition].discard(t)
            if self._key_tails.get(key) is t:
                del self._key_tails[key]
            self._inflight_sem.release()
            TXG_INFLIGHT_TASKS.labels(service=self._service_name).dec()
            if not t.cancelled() and (exc := t.exception()) is not None:
                log.error("consumer_task_failed", topic=record.topic, error=repr(exc))

        task.add_done_callback(_done)

    async def _run_after(
        self,
        previous: asyncio.Task[None] | None,
        record: ConsumerRecord[bytes, bytes],
    ) -> None:
        if previous is not None:
            await asyncio.wait([previous])
        await self._process_record(record)

    async def _process_record(self, record: ConsumerRecord[bytes, bytes]) -> None:
        carrier = _headers_to_dict(record)
        if (not_before := carrier.get("x-not-before")) is not None:
            delay = float(not_before) - time.time()
            if delay > 0:
                await asyncio.sleep(delay)
        ctx = propagate.extract(carrier)
        topic = record.topic
        started = time.perf_counter()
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
            event_id = _extract_event_id(record)
            infra_backoff = INFRA_BACKOFF_S
            outcome = "infra"
            while not self._stop.is_set():
                try:
                    outcome = await self._attempt(record, carrier, event_id, span)
                    break
                except Exception as exc:
                    if not is_infrastructure_error(exc):
                        raise
                    TXG_EVENTS_CONSUMED_TOTAL.labels(
                        service=self._service_name, topic=topic, outcome="infra"
                    ).inc()
                    log.warning(
                        "consumer_infra_wait", topic=topic, error=repr(exc), backoff_s=infra_backoff
                    )
                    span.record_exception(exc)
                    await asyncio.sleep(infra_backoff)
                    infra_backoff = min(infra_backoff * 2, INFRA_BACKOFF_MAX_S)
            observe_with_trace(
                TXG_EVENT_PROCESSING_SECONDS,
                time.perf_counter() - started,
                service=self._service_name,
                topic=topic,
            )
            if outcome != "infra":
                TXG_EVENTS_CONSUMED_TOTAL.labels(
                    service=self._service_name,
                    topic=topic,
                    outcome=outcome,
                ).inc()

    async def _attempt(
        self,
        record: ConsumerRecord[bytes, bytes],
        carrier: dict[str, str],
        event_id: str | None,
        span: trace.Span,
    ) -> str:
        """One processing attempt; infrastructure errors propagate to the caller's wait loop."""
        if event_id is not None and await is_processed(self._redis, self._group_id, event_id):
            await self._mark_offset(record)
            return "duplicate"
        try:
            await self._handle_with_retries(record)
        except PermanentError as exc:
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            await self._send_dlq(record, carrier, str(exc))
            await self._mark_offset(record)
            return "dlq"
        except Exception as exc:
            if is_infrastructure_error(exc):
                raise
            log.warning("consumer_event_retry", topic=record.topic, error=repr(exc))
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            await self._send_retry_or_dlq(record, carrier, str(exc))
            await self._mark_offset(record)
            return "retry"
        if event_id is not None:
            await mark_processed(
                self._redis, self._group_id, event_id, self._idempotency_ttl_seconds
            )
        await self._mark_offset(record)
        return "ok"

    async def _handle_with_retries(self, record: ConsumerRecord[bytes, bytes]) -> None:
        delay = 0.05
        last_exc: Exception | None = None
        app_attempts = 0
        while True:
            try:
                await self._handler(record)
                return
            except (ValidationError, json.JSONDecodeError, PermanentError) as exc:
                raise PermanentError(str(exc)) from exc
            except Exception as exc:
                if is_infrastructure_error(exc):
                    raise
                last_exc = exc
                app_attempts += 1
                if app_attempts >= IN_PROCESS_RETRIES:
                    break
                await asyncio.sleep(delay)
                delay *= 2
        assert last_exc is not None
        raise last_exc

    async def _send_retry_or_dlq(
        self,
        record: ConsumerRecord[bytes, bytes],
        carrier: dict[str, str],
        error: str,
    ) -> None:
        attempt = int(carrier.get("x-attempt", "0")) + 1
        headers = dict(carrier)
        headers["x-attempt"] = str(attempt)
        headers["x-error"] = error[:500]
        headers["x-original-topic"] = headers.get(
            "x-original-topic",
            original_topic_from_retry(record.topic)
            if record.topic.endswith(".retry.v1")
            else record.topic,
        )
        key = record.key.decode("utf-8", errors="replace") if record.key else ""
        value = record.value if record.value is not None else b""
        event_type = headers.get("event-type", "")
        if attempt >= MAX_ATTEMPT:
            await self._producer.send(
                dlq_topic(headers["x-original-topic"]),
                key=key,
                value=value,
                event_type=event_type,
                headers=headers,
            )
        else:
            headers["x-not-before"] = str(time.time() + RETRY_BACKOFF_S * 2 ** (attempt - 1))
            dest = record.topic if record.topic.endswith(".retry.v1") else retry_topic(record.topic)
            await self._producer.send(
                dest,
                key=key,
                value=value,
                event_type=event_type,
                headers=headers,
            )

    async def _send_dlq(
        self,
        record: ConsumerRecord[bytes, bytes],
        carrier: dict[str, str],
        error: str,
    ) -> None:
        headers = dict(carrier)
        headers["x-error"] = error[:500]
        headers["x-original-topic"] = headers.get("x-original-topic", record.topic)
        key = record.key.decode("utf-8", errors="replace") if record.key else ""
        value = record.value if record.value is not None else b""
        await self._producer.send(
            dlq_topic(headers["x-original-topic"]),
            key=key,
            value=value,
            event_type=headers.get("event-type", ""),
            headers=headers,
        )

    async def _mark_offset(self, record: ConsumerRecord[bytes, bytes]) -> None:
        tp = TopicPartition(record.topic, record.partition)
        async with self._commit_lock:
            if tp in self._commit_cursor:
                self._completed_offsets[tp].add(record.offset)

    async def _commit_pending(self) -> None:
        if self._consumer is None:
            return
        async with self._commit_lock:
            to_commit: dict[TopicPartition, int] = {}
            for tp, done in list(self._completed_offsets.items()):
                cursor = self._commit_cursor.get(tp)
                if cursor is None:
                    continue
                while cursor in done:
                    done.remove(cursor)
                    cursor += 1
                if cursor != self._commit_cursor.get(tp):
                    self._commit_cursor[tp] = cursor
                    to_commit[tp] = cursor
                if not done:
                    self._completed_offsets.pop(tp, None)
            if to_commit:
                try:
                    await self._consumer.commit(to_commit)
                except Exception as exc:
                    log.warning("kafka_commit_failed", error=repr(exc))

    async def _drain(self, timeout: float) -> None:
        tasks = [t for ts in self._partition_tasks.values() for t in ts]
        if not tasks:
            return
        _done, pending = await asyncio.wait(tasks, timeout=timeout)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        TXG_REBALANCES_TOTAL.labels(service=self._service_name, group=self._group_id).inc()
        tasks = [t for tp in revoked for t in self._partition_tasks.get(tp, set())]
        if tasks:
            await asyncio.wait(tasks, timeout=self._shutdown_timeout_s)
        await self._commit_pending()
        async with self._commit_lock:
            for tp in revoked:
                self._partition_tasks.pop(tp, None)
                self._commit_cursor.pop(tp, None)
                self._completed_offsets.pop(tp, None)

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        log.info("partitions_assigned", group=self._group_id, count=len(assigned))


def decode_json(record: ConsumerRecord[bytes, bytes]) -> dict[str, Any]:
    if record.value is None:
        raise PermanentError("empty kafka message value")
    try:
        raw: Any = json.loads(record.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PermanentError(str(exc)) from exc
    if not isinstance(raw, dict):
        raise PermanentError("kafka message value must be a JSON object")
    return raw


def topic_partition(record: ConsumerRecord[bytes, bytes]) -> TopicPartition:
    return TopicPartition(record.topic, record.partition)


def _headers_to_dict(record: ConsumerRecord[bytes, bytes]) -> dict[str, str]:
    carrier: dict[str, str] = {}
    if record.headers:
        for key, value in record.headers:
            try:
                carrier[key] = value.decode("utf-8")
            except UnicodeDecodeError:
                continue
    return carrier


def _extract_event_id(record: ConsumerRecord[bytes, bytes]) -> str | None:
    if record.value is None:
        return None
    try:
        raw = json.loads(record.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if isinstance(raw, dict) and "event_id" in raw:
        return str(raw["event_id"])
    return None


__all__ = [
    "InfrastructureError",
    "KafkaConsumer",
    "PermanentError",
    "decode_json",
    "topic_partition",
]
