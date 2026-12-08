from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from aiokafka import ConsumerRecord
from pydantic import ValidationError

from txguard.common.config import Settings
from txguard.common.db import close_db, get_session_factory, init_db
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError, decode_json
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry, start_metrics_server
from txguard.common.topics import original_topic_from_retry, retry_topic
from txguard.events.decision import DecisionMade
from txguard.events.envelope import EventEnvelope
from txguard.events.ledger import LedgerFundsCaptured, LedgerFundsHeld, LedgerFundsReleased
from txguard.events.transaction import TransactionCreated
from txguard.services.ledger_service.saga import HoldMissingError, apply_decision, apply_hold

log = get_logger(__name__)

TX_TOPIC = "transactions.v1"
DEC_TOPIC = "decisions.v1"
OUT_TOPIC = "ledger.v1"
GROUP_ID = "ledger-service"

_producer: KafkaProducer | None = None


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


async def _handle_transaction(tx: TransactionCreated) -> None:
    assert _producer is not None
    factory = get_session_factory()
    async with factory() as session:
        balance_after, created = await apply_hold(
            session,
            transaction_id=tx.transaction_id,
            account_id=tx.account_id,
            amount=tx.amount,
        )
        await session.commit()

    if not created:
        return

    out = EventEnvelope[LedgerFundsHeld](
        event_id=new_uuid7(),
        event_type="ledger.funds_held",
        event_version=1,
        occurred_at=datetime.now(UTC),
        producer="ledger-service",
        payload=LedgerFundsHeld(
            transaction_id=tx.transaction_id,
            account_id=tx.account_id,
            amount=tx.amount,
            balance_after=balance_after,
        ),
    )
    await _producer.send(
        OUT_TOPIC,
        key=tx.account_id,
        value=out.model_dump(mode="json"),
        event_type="ledger.funds_held",
    )
    log.debug(
        "ledger_funds_held",
        transaction_id=str(tx.transaction_id),
        account_id=tx.account_id,
        amount=str(tx.amount),
    )


async def _handle_decision(decision: DecisionMade) -> None:
    assert _producer is not None
    factory = get_session_factory()
    try:
        async with factory() as session:
            kind, balance_after = await apply_decision(
                session,
                transaction_id=decision.transaction_id,
                account_id=decision.account_id,
                amount=decision.amount,
                decision=decision.decision,
            )
            await session.commit()
    except HoldMissingError as exc:
        raise RuntimeError(str(exc)) from exc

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
    global _producer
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
        await _producer.stop()
        await close_redis()
        await close_db()
        shutdown_telemetry()
        shutdown_logging()


def main() -> None:
    settings = Settings()
    asyncio.run(run(settings))
