from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from aiokafka import ConsumerRecord
from opentelemetry import trace
from opentelemetry.trace import Link, NonRecordingSpan, SpanContext
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from txguard.common.config import Settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import (
    get_tracer,
    setup_telemetry,
    shutdown_telemetry,
    start_metrics_server,
)
from txguard.common.topics import original_topic_from_retry, retry_topic
from txguard.events.decision import Decision, DecisionMade
from txguard.events.envelope import EventEnvelope
from txguard.events.ledger import LedgerFundsCaptured, LedgerFundsHeld, LedgerFundsReleased
from txguard.events.transaction import TransactionCreated
from txguard.services.ledger_service.saga import apply_decision, apply_hold

log = get_logger(__name__)

TX_TOPIC = "transactions.v1"
DEC_TOPIC = "decisions.v1"
OUT_TOPIC = "ledger.v1"
GROUP_ID = "ledger-service"
BATCH_SIZE = 200
BATCH_MS = 10
CONCURRENT_BATCHES = 4


@dataclass
class _Result:
    held_balance: Decimal
    hold_created: bool
    kind: str | None
    balance_after: Decimal


@dataclass
class _Op:
    transaction_id: UUID
    account_id: str
    amount: Decimal
    decision: Decision | None
    future: asyncio.Future[_Result]
    span_context: SpanContext


_producer: KafkaProducer | None = None
_queue: asyncio.Queue[_Op] | None = None


def _base_topic(topic: str) -> str:
    if topic.endswith(".retry.v1"):
        return original_topic_from_retry(topic)
    return topic


async def handle_message(record: ConsumerRecord[bytes, bytes]) -> None:
    assert _producer is not None
    try:
        raw = decode_json(record)
    except (PermanentError, ValueError) as exc:
        raise PermanentError(str(exc)) from exc

    topic = _base_topic(record.topic)
    event_type = str(raw.get("event_type", ""))

    if topic == TX_TOPIC or event_type == "transaction.created":
        try:
            tx_env = EventEnvelope[TransactionCreated].model_validate(raw)
        except ValidationError as exc:
            raise PermanentError(str(exc)) from exc
        await _handle_transaction(tx_env.payload)
        return

    if topic == DEC_TOPIC or event_type == "decision.made":
        try:
            dec_env = EventEnvelope[DecisionMade].model_validate(raw)
        except ValidationError as exc:
            raise PermanentError(str(exc)) from exc
        await _handle_decision(dec_env.payload)
        return

    raise PermanentError(f"unexpected topic/event: {topic}/{event_type}")


async def _submit(
    transaction_id: UUID, account_id: str, amount: Decimal, decision: Decision | None
) -> _Result:
    assert _queue is not None
    fut: asyncio.Future[_Result] = asyncio.get_running_loop().create_future()
    await _queue.put(
        _Op(
            transaction_id=transaction_id,
            account_id=account_id,
            amount=amount,
            decision=decision,
            future=fut,
            span_context=trace.get_current_span().get_span_context(),
        )
    )
    return await fut


async def _apply(session: AsyncSession, op: _Op) -> _Result:
    held_balance, hold_created = await apply_hold(
        session, transaction_id=op.transaction_id, account_id=op.account_id, amount=op.amount
    )
    if op.decision is None:
        return _Result(held_balance, hold_created, None, held_balance)
    kind, balance_after = await apply_decision(
        session,
        transaction_id=op.transaction_id,
        account_id=op.account_id,
        amount=op.amount,
        decision=op.decision,
    )
    return _Result(held_balance, hold_created, kind, balance_after)


async def _apply_one(op: _Op) -> None:
    try:
        async with get_session_factory()() as session:
            result = await _apply(session, op)
            await session.commit()
    except Exception as exc:
        if not op.future.done():
            op.future.set_exception(exc)
        return
    if not op.future.done():
        op.future.set_result(result)


async def _apply_batch(batch: list[_Op], slots: asyncio.Semaphore) -> None:
    """One DB commit per batch; sorted by account to keep lock order across instances."""
    batch.sort(key=lambda op: (op.account_id, op.transaction_id))
    sampled = [op.span_context for op in batch if op.span_context.trace_flags.sampled]
    parent = trace.set_span_in_context(
        NonRecordingSpan(sampled[0] if sampled else batch[0].span_context)
    )
    try:
        with get_tracer("txguard.ledger").start_as_current_span(
            "ledger_batch", context=parent, links=[Link(ctx) for ctx in sampled[1:]]
        ) as span:
            span.set_attribute("txg.batch_size", len(batch))
            try:
                async with get_session_factory()() as session:
                    results = [await _apply(session, op) for op in batch]
                    await session.commit()
            except Exception as exc:
                log.warning("ledger_batch_failed", size=len(batch), error=repr(exc))
                for op in batch:
                    await _apply_one(op)
                return
            for op, result in zip(batch, results, strict=True):
                if not op.future.done():
                    op.future.set_result(result)
    finally:
        slots.release()


async def _batch_loop() -> None:
    assert _queue is not None
    loop = asyncio.get_running_loop()
    slots = asyncio.Semaphore(CONCURRENT_BATCHES)
    inflight: set[asyncio.Task[None]] = set()
    while True:
        batch = [await _queue.get()]
        deadline = loop.time() + BATCH_MS / 1000.0
        while len(batch) < BATCH_SIZE:
            timeout = deadline - loop.time()
            if timeout <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(_queue.get(), timeout=timeout))
            except TimeoutError:
                break
        await slots.acquire()
        task = asyncio.create_task(_apply_batch(batch, slots))
        inflight.add(task)
        task.add_done_callback(inflight.discard)


async def _handle_transaction(tx: TransactionCreated) -> None:
    result = await _submit(tx.transaction_id, tx.account_id, tx.amount, None)
    if result.hold_created:
        await _publish_held(
            LedgerFundsHeld(
                transaction_id=tx.transaction_id,
                account_id=tx.account_id,
                amount=tx.amount,
                balance_after=result.held_balance,
            )
        )


async def _publish_held(payload: LedgerFundsHeld) -> None:
    assert _producer is not None
    out = EventEnvelope[LedgerFundsHeld](
        event_id=new_uuid7(),
        event_type="ledger.funds_held",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=payload,
    )
    await _producer.send(
        OUT_TOPIC,
        key=payload.account_id,
        value=out.model_dump(mode="json"),
        event_type="ledger.funds_held",
    )
    log.debug(
        "ledger_funds_held",
        transaction_id=str(payload.transaction_id),
        account_id=payload.account_id,
        amount=str(payload.amount),
    )


async def _handle_decision(decision: DecisionMade) -> None:
    assert _producer is not None
    result = await _submit(
        decision.transaction_id, decision.account_id, decision.amount, decision.decision
    )
    kind, balance_after = result.kind, result.balance_after

    if result.hold_created:
        await _publish_held(
            LedgerFundsHeld(
                transaction_id=decision.transaction_id,
                account_id=decision.account_id,
                amount=decision.amount,
                balance_after=result.held_balance,
            )
        )

    if kind is None:
        log.debug(
            "ledger_hold_kept",
            transaction_id=str(decision.transaction_id),
            decision=decision.decision.value,
        )
        return

    if kind == "funds_captured":
        event_type = "ledger.funds_captured"
        out_payload: LedgerFundsCaptured | LedgerFundsReleased = LedgerFundsCaptured(
            transaction_id=decision.transaction_id,
            account_id=decision.account_id,
            amount=decision.amount,
            balance_after=balance_after,
        )
    else:
        event_type = "ledger.funds_released"
        out_payload = LedgerFundsReleased(
            transaction_id=decision.transaction_id,
            account_id=decision.account_id,
            amount=decision.amount,
            balance_after=balance_after,
        )

    out = EventEnvelope[LedgerFundsCaptured | LedgerFundsReleased](
        event_id=new_uuid7(),
        event_type=event_type,
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=out_payload,
    )
    await _producer.send(
        OUT_TOPIC,
        key=decision.account_id,
        value=out.model_dump(mode="json"),
        event_type=event_type,
    )
    log.debug(
        event_type.replace(".", "_"),
        transaction_id=str(decision.transaction_id),
        amount=str(decision.amount),
    )


async def run(settings: Settings) -> None:
    global _producer, _queue
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    start_metrics_server(settings.metrics_port)
    await init_redis(settings)
    init_db(settings)

    _producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=f"{settings.service_name}-producer",
        service_name=settings.service_name,
    )
    await _producer.start()
    _queue = asyncio.Queue()
    batch_task = asyncio.create_task(_batch_loop())

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        topics=[TX_TOPIC, retry_topic(TX_TOPIC), DEC_TOPIC, retry_topic(DEC_TOPIC)],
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
    log.info("ledger_service_started", metrics_port=settings.metrics_port)
    try:
        await consumer.run()
    finally:
        batch_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await batch_task
        await _producer.stop()
        await close_redis()
        await close_db()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
