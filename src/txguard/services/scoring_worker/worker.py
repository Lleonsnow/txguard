from __future__ import annotations

import asyncio
import contextlib
import multiprocessing as mp
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from aiokafka import ConsumerRecord
from opentelemetry import trace
from opentelemetry.trace import Link, NonRecordingSpan, SpanContext
from pydantic import ValidationError
from threadpoolctl import threadpool_limits

from txguard.common.config import Settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import (
    TXG_PROCESS_POOL_INFLIGHT,
    TXG_SCORING_BATCH_SECONDS,
    TXG_SCORING_BATCH_SIZE,
    observe_with_trace,
)
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import (
    get_tracer,
    setup_telemetry,
    shutdown_telemetry,
    start_metrics_server,
)
from txguard.common.topics import retry_topic
from txguard.domain.features import feature_vector_to_array
from txguard.domain.rules import evaluate_rules
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import TransactionEnriched, TransactionScored
from txguard.ml import model as model_mod

log = get_logger(__name__)

IN_TOPIC = "transactions.enriched.v1"
OUT_TOPIC = "transactions.scored.v1"
GROUP_ID = "scoring-worker"
EVENT_TYPE = "transaction.scored"


@dataclass
class _BatchItem:
    envelope: EventEnvelope[TransactionEnriched]
    future: asyncio.Future[float]
    span_context: SpanContext


_producer: KafkaProducer | None = None
_queue: asyncio.Queue[_BatchItem] | None = None
_pool: ProcessPoolExecutor | None = None
_model_path: str = "models/model-latest.joblib"


def _pool_initializer(path: str) -> None:
    os.environ["OMP_NUM_THREADS"] = "1"
    model_mod.load_model(path)
    threadpool_limits(limits=1)


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _queue is not None and _producer is not None
    try:
        raw = decode_json(record)
        envelope = EventEnvelope[TransactionEnriched].model_validate(raw)
    except (PermanentError, ValidationError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[float] = loop.create_future()
    await _queue.put(
        _BatchItem(
            envelope=envelope,
            future=fut,
            span_context=trace.get_current_span().get_span_context(),
        )
    )
    score = await fut

    tx = envelope.payload.transaction
    rules = evaluate_rules(tx, envelope.payload.features)
    out = EventEnvelope[TransactionScored](
        event_id=new_uuid7(),
        event_type=EVENT_TYPE,
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="scoring-worker",
        payload=TransactionScored(
            transaction_id=tx.transaction_id,
            account_id=tx.account_id,
            amount=tx.amount,
            created_at=tx.created_at,
            score=score,
            model_version=model_mod.get_model_version(),
            rules_hit=rules,
            features=envelope.payload.features,
        ),
    )
    await _producer.send(
        OUT_TOPIC,
        key=tx.account_id,
        value=out.model_dump(mode="json"),
        event_type=EVENT_TYPE,
    )


async def _score(batch: list[_BatchItem], slots: asyncio.Semaphore) -> None:
    assert _pool is not None
    rows = [feature_vector_to_array(item.envelope.payload.features) for item in batch]
    TXG_SCORING_BATCH_SIZE.observe(len(batch))
    TXG_PROCESS_POOL_INFLIGHT.inc()
    loop = asyncio.get_running_loop()
    started = loop.time()
    tracer = get_tracer("txguard.scoring")
    sampled = [item.span_context for item in batch if item.span_context.trace_flags.sampled]
    parent = trace.set_span_in_context(
        NonRecordingSpan(sampled[0] if sampled else batch[0].span_context)
    )
    try:
        with tracer.start_as_current_span(
            "score_batch",
            context=parent,
            links=[Link(ctx) for ctx in sampled[1:]],
        ) as span:
            span.set_attribute("txg.batch_size", len(batch))
            try:
                scores = await loop.run_in_executor(_pool, model_mod.score_feature_rows, rows)
                for item, score in zip(batch, scores, strict=True):
                    if not item.future.done():
                        item.future.set_result(score)
            except Exception as exc:
                for item in batch:
                    if not item.future.done():
                        item.future.set_exception(exc)
            finally:
                observe_with_trace(TXG_SCORING_BATCH_SECONDS, loop.time() - started)
    finally:
        TXG_PROCESS_POOL_INFLIGHT.dec()
        slots.release()


async def _batch_loop(settings: Settings) -> None:
    assert _queue is not None and _pool is not None
    slots = asyncio.Semaphore(settings.scoring_processes)
    inflight: set[asyncio.Task[None]] = set()
    while True:
        first = await _queue.get()
        batch = [first]
        deadline = asyncio.get_running_loop().time() + settings.scoring_batch_ms / 1000.0
        while len(batch) < settings.scoring_batch_size:
            timeout = deadline - asyncio.get_running_loop().time()
            if timeout <= 0:
                break
            try:
                item = await asyncio.wait_for(_queue.get(), timeout=timeout)
                batch.append(item)
            except TimeoutError:
                break

        await slots.acquire()
        task = asyncio.create_task(_score(batch, slots))
        inflight.add(task)
        task.add_done_callback(inflight.discard)


async def run(settings: Settings) -> None:
    global _producer, _queue, _pool, _model_path
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)

    model_path = Path(settings.model_path)
    if not model_path.exists():
        raise FileNotFoundError(f"model not found: {model_path}. Run make train first.")
    _model_path = str(model_path)
    model_mod.load_model(_model_path)

    await init_redis(settings)
    _producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=f"{settings.service_name}-producer",
        service_name=settings.service_name,
    )
    await _producer.start()

    _queue = asyncio.Queue()
    _pool = ProcessPoolExecutor(
        max_workers=settings.scoring_processes,
        mp_context=mp.get_context("spawn"),
        initializer=_pool_initializer,
        initargs=(_model_path,),
    )
    batch_task = asyncio.create_task(_batch_loop(settings))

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
    log.info(
        "scoring_worker_started",
        model=_model_path,
        processes=settings.scoring_processes,
    )
    try:
        await consumer.run()
    finally:
        batch_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await batch_task
        _pool.shutdown(wait=False, cancel_futures=True)
        await _producer.stop()
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
