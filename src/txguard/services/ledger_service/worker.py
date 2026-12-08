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
from txguard.events.ledger import (
    LedgerChargeRequested,
    LedgerFundsCaptured,
    LedgerFundsHeld,
    LedgerFundsRefunded,
    LedgerFundsReleased,
    LedgerLimitExceeded,
)
from txguard.events.payments import PspChargeFailed, PspChargeSucceeded, PspRefundSucceeded
from txguard.events.transaction import TransactionCreated
from txguard.services.ledger_service.saga import (
    apply_decision,
    apply_hold,
    apply_psp_charge_failed,
    apply_psp_charge_succeeded,
    apply_psp_refund_succeeded,
)

log = get_logger(__name__)

TX_TOPIC = "transactions.v1"
DEC_TOPIC = "decisions.v1"
PAY_TOPIC = "payments.v1"
OUT_TOPIC = "ledger.v1"
GROUP_ID = "ledger-service"
BATCH_SIZE = 200
BATCH_MS = 10
CONCURRENT_BATCHES = 4


@dataclass
class _Result:
    held_balance: Decimal
    hold_created: bool
    limit_exceeded: bool
    kind: str | None
    balance_after: Decimal
    refund_id: UUID | None = None


@dataclass
class _Op:
    transaction_id: UUID
    account_id: str
    amount: Decimal
    decision: Decision | None
    psp_event: str | None
    refund_id: UUID | None
    future: asyncio.Future[_Result]
    span_context: SpanContext


_producer: KafkaProducer | None = None
_queue: asyncio.Queue[_Op] | None = None
_settings: Settings | None = None


def _base_topic(topic: str) -> str:
    if topic.endswith(".retry.v1"):
        return original_topic_from_retry(topic)
    return topic


def _day_start(now: datetime) -> datetime:
    return datetime(now.year, now.month, now.day, tzinfo=UTC)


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

    if topic == PAY_TOPIC or event_type.startswith("psp."):
        await _handle_payment_event(raw, event_type)
        return

    raise PermanentError(f"unexpected topic/event: {topic}/{event_type}")


async def _handle_payment_event(raw: dict[str, object], event_type: str) -> None:
    try:
        if event_type == "psp.charge_succeeded":
            p_ok = EventEnvelope[PspChargeSucceeded].model_validate(raw).payload
            result = await _submit_psp(
                p_ok.transaction_id, p_ok.account_id, p_ok.amount, event_type, None
            )
            await _publish_settle_result(
                transaction_id=p_ok.transaction_id,
                account_id=p_ok.account_id,
                amount=p_ok.amount,
                result=result,
            )
            return
        if event_type == "psp.charge_failed":
            p_fail = EventEnvelope[PspChargeFailed].model_validate(raw).payload
            result = await _submit_psp(
                p_fail.transaction_id, p_fail.account_id, p_fail.amount, event_type, None
            )
            await _publish_settle_result(
                transaction_id=p_fail.transaction_id,
                account_id=p_fail.account_id,
                amount=p_fail.amount,
                result=result,
            )
            return
        if event_type == "psp.refund_succeeded":
            p_ref = EventEnvelope[PspRefundSucceeded].model_validate(raw).payload
            result = await _submit_psp(
                p_ref.transaction_id,
                p_ref.account_id,
                p_ref.amount,
                event_type,
                p_ref.refund_id,
            )
            await _publish_settle_result(
                transaction_id=p_ref.transaction_id,
                account_id=p_ref.account_id,
                amount=p_ref.amount,
                result=result,
            )
            return
    except ValidationError as exc:
        raise PermanentError(str(exc)) from exc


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
            psp_event=None,
            refund_id=None,
            future=fut,
            span_context=trace.get_current_span().get_span_context(),
        )
    )
    return await fut


async def _submit_psp(
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
    psp_event: str,
    refund_id: UUID | None,
) -> _Result:
    assert _queue is not None
    fut: asyncio.Future[_Result] = asyncio.get_running_loop().create_future()
    await _queue.put(
        _Op(
            transaction_id=transaction_id,
            account_id=account_id,
            amount=amount,
            decision=None,
            psp_event=psp_event,
            refund_id=refund_id,
            future=fut,
            span_context=trace.get_current_span().get_span_context(),
        )
    )
    return await fut


async def _apply(session: AsyncSession, op: _Op) -> _Result:
    assert _settings is not None
    if op.psp_event == "psp.charge_succeeded":
        kind, balance = await apply_psp_charge_succeeded(
            session,
            transaction_id=op.transaction_id,
            account_id=op.account_id,
            amount=op.amount,
        )
        return _Result(balance, False, False, kind, balance)
    if op.psp_event == "psp.charge_failed":
        kind, balance = await apply_psp_charge_failed(
            session,
            transaction_id=op.transaction_id,
            account_id=op.account_id,
            amount=op.amount,
        )
        return _Result(balance, False, False, kind, balance)
    if op.psp_event == "psp.refund_succeeded":
        assert op.refund_id is not None
        kind, balance = await apply_psp_refund_succeeded(
            session,
            transaction_id=op.transaction_id,
            account_id=op.account_id,
            refund_id=op.refund_id,
            amount=op.amount,
        )
        return _Result(balance, False, False, kind, balance, refund_id=op.refund_id)

    held_balance, hold_created, limit_exceeded = await apply_hold(
        session,
        transaction_id=op.transaction_id,
        account_id=op.account_id,
        amount=op.amount,
        default_per_tx=_settings.limit_per_tx,
        default_daily=_settings.limit_daily,
        day_start=_day_start(datetime.now(UTC)),
    )
    if op.decision is None:
        return _Result(held_balance, hold_created, limit_exceeded, None, held_balance)
    if limit_exceeded:
        return _Result(held_balance, False, True, None, held_balance)
    kind, balance_after = await apply_decision(
        session,
        transaction_id=op.transaction_id,
        account_id=op.account_id,
        amount=op.amount,
        decision=op.decision,
        psp_enabled=_settings.psp_enabled,
    )
    return _Result(held_balance, hold_created, False, kind, balance_after)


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


async def _publish_limit_exceeded(transaction_id: UUID, account_id: str, amount: Decimal) -> None:
    assert _producer is not None
    payload = LedgerLimitExceeded(
        transaction_id=transaction_id,
        account_id=account_id,
        amount=amount,
        reason="limit_exceeded",
    )
    out = EventEnvelope[LedgerLimitExceeded](
        event_id=new_uuid7(),
        event_type="ledger.limit_exceeded",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=payload,
    )
    await _producer.send(
        OUT_TOPIC,
        key=account_id,
        value=out.model_dump(mode="json"),
        event_type="ledger.limit_exceeded",
    )


async def _publish_charge_requested(transaction_id: UUID, account_id: str, amount: Decimal) -> None:
    assert _producer is not None
    payload = LedgerChargeRequested(
        transaction_id=transaction_id,
        account_id=account_id,
        amount=amount,
    )
    out = EventEnvelope[LedgerChargeRequested](
        event_id=new_uuid7(),
        event_type="ledger.charge_requested",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=payload,
    )
    await _producer.send(
        OUT_TOPIC,
        key=account_id,
        value=out.model_dump(mode="json"),
        event_type="ledger.charge_requested",
    )


async def _publish_settle_result(
    *,
    transaction_id: UUID,
    account_id: str,
    amount: Decimal,
    result: _Result,
) -> None:
    assert _producer is not None
    kind = result.kind
    if kind is None:
        return
    if kind == "charge_requested":
        await _publish_charge_requested(transaction_id, account_id, amount)
        return
    if kind == "funds_captured":
        event_type = "ledger.funds_captured"
        out_payload: LedgerFundsCaptured | LedgerFundsReleased | LedgerFundsRefunded = (
            LedgerFundsCaptured(
                transaction_id=transaction_id,
                account_id=account_id,
                amount=amount,
                balance_after=result.balance_after,
            )
        )
    elif kind == "funds_released":
        event_type = "ledger.funds_released"
        out_payload = LedgerFundsReleased(
            transaction_id=transaction_id,
            account_id=account_id,
            amount=amount,
            balance_after=result.balance_after,
        )
    elif kind == "funds_refunded":
        assert result.refund_id is not None
        event_type = "ledger.funds_refunded"
        out_payload = LedgerFundsRefunded(
            transaction_id=transaction_id,
            account_id=account_id,
            refund_id=result.refund_id,
            amount=amount,
            balance_after=result.balance_after,
        )
    else:
        return

    out = EventEnvelope[LedgerFundsCaptured | LedgerFundsReleased | LedgerFundsRefunded](
        event_id=new_uuid7(),
        event_type=event_type,
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=out_payload,
    )
    await _producer.send(
        OUT_TOPIC,
        key=account_id,
        value=out.model_dump(mode="json"),
        event_type=event_type,
    )


async def _handle_transaction(tx: TransactionCreated) -> None:
    result = await _submit(tx.transaction_id, tx.account_id, tx.amount, None)
    if result.limit_exceeded:
        await _publish_limit_exceeded(tx.transaction_id, tx.account_id, tx.amount)
        return
    if result.hold_created:
        await _publish_held(
            LedgerFundsHeld(
                transaction_id=tx.transaction_id,
                account_id=tx.account_id,
                amount=tx.amount,
                balance_after=result.held_balance,
            )
        )


async def _handle_decision(decision: DecisionMade) -> None:
    result = await _submit(
        decision.transaction_id, decision.account_id, decision.amount, decision.decision
    )
    if result.limit_exceeded:
        await _publish_limit_exceeded(decision.transaction_id, decision.account_id, decision.amount)
        return

    if result.hold_created:
        await _publish_held(
            LedgerFundsHeld(
                transaction_id=decision.transaction_id,
                account_id=decision.account_id,
                amount=decision.amount,
                balance_after=result.held_balance,
            )
        )

    if result.kind is None:
        log.debug(
            "ledger_hold_kept",
            transaction_id=str(decision.transaction_id),
            decision=decision.decision.value,
        )
        return

    await _publish_settle_result(
        transaction_id=decision.transaction_id,
        account_id=decision.account_id,
        amount=decision.amount,
        result=result,
    )


async def run(settings: Settings) -> None:
    global _producer, _queue, _settings
    _settings = settings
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
        topics=[
            TX_TOPIC,
            retry_topic(TX_TOPIC),
            DEC_TOPIC,
            retry_topic(DEC_TOPIC),
            PAY_TOPIC,
            retry_topic(PAY_TOPIC),
        ],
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
