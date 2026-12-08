from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from txguard.common.config import Settings
from txguard.common.db import close_db, init_db
from txguard.common.ids import new_uuid7
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.models import OutboxRow, TransactionRow
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import Channel, TransactionCreated
from txguard.services.outbox_relay.relay import RELAY_LOCK_ID, _publish_batch


def _tx_and_outbox() -> tuple[TransactionRow, OutboxRow]:
    now = datetime.now(UTC)
    tid = new_uuid7()
    payload = TransactionCreated(
        transaction_id=tid,
        account_id="acc-outbox",
        merchant_id="m-1",
        mcc="5411",
        amount=Decimal("1.00"),
        currency="USD",
        country="US",
        device_id="d-1",
        ip="127.0.0.1",
        channel=Channel.ECOM,
        created_at=now,
    )
    envelope: EventEnvelope[TransactionCreated] = EventEnvelope(
        event_id=new_uuid7(),
        event_type="transaction.created",
        event_version=1,
        occurred_at=now,
        producer="test",
        payload=payload,
    )
    tx = TransactionRow(
        transaction_id=tid,
        account_id=payload.account_id,
        merchant_id=payload.merchant_id,
        mcc=payload.mcc,
        amount=payload.amount,
        currency=payload.currency,
        country=payload.country,
        device_id=payload.device_id,
        ip=payload.ip,
        channel=payload.channel.value,
        created_at=payload.created_at,
    )
    outbox = OutboxRow(
        aggregate_id=payload.account_id,
        topic="transactions.v1",
        key=payload.account_id,
        payload=envelope.model_dump(mode="json"),
        headers={"event-type": "transaction.created"},
    )
    return tx, outbox


@pytest.mark.asyncio
async def test_outbox_accumulates_then_publishes_after_relay(
    prepared_kafka: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_dsn: str,
) -> None:
    settings = Settings(
        service_name="outbox-relay-test",
        kafka_bootstrap=prepared_kafka,
        postgres_dsn=postgres_dsn,
        metrics_port=19101,
    )
    init_db(settings)

    tx, outbox = _tx_and_outbox()
    async with session_factory() as session:
        session.add(tx)
        session.add(outbox)
        await session.commit()

    async with session_factory() as session:
        pending = await session.scalar(
            select(func.count()).select_from(OutboxRow).where(OutboxRow.published_at.is_(None))
        )
        assert int(pending or 0) >= 1

    producer = KafkaProducer(prepared_kafka, "relay-test", service_name="outbox-relay-test")
    await producer.start()
    published = await _publish_batch(producer, limit=10)
    await producer.stop()
    assert published >= 1

    async with session_factory() as session:
        pending_after = await session.scalar(
            select(func.count()).select_from(OutboxRow).where(OutboxRow.published_at.is_(None))
        )
        assert int(pending_after or 0) == 0

    waiter = AIOKafkaConsumer(
        "transactions.v1",
        bootstrap_servers=prepared_kafka,
        group_id=f"outbox-wait-{uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    await waiter.start()
    found = False
    try:
        deadline = asyncio.get_event_loop().time() + 20
        while asyncio.get_event_loop().time() < deadline:
            batch = await waiter.getmany(timeout_ms=500, max_records=20)
            for records in batch.values():
                for record in records:
                    if record.value is None:
                        continue
                    raw: dict[str, Any] = json.loads(record.value.decode("utf-8"))
                    if raw.get("payload", {}).get("account_id") == "acc-outbox":
                        found = True
                        break
            if found:
                break
    finally:
        await waiter.stop()

    await close_db()
    assert found


@pytest.mark.asyncio
async def test_relay_waits_while_another_instance_holds_lock(
    prepared_kafka: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_dsn: str,
) -> None:
    init_db(Settings(postgres_dsn=postgres_dsn, kafka_bootstrap=prepared_kafka))
    tx, outbox = _tx_and_outbox()
    async with session_factory() as session:
        session.add(tx)
        session.add(outbox)
        await session.commit()

    producer = KafkaProducer(prepared_kafka, "relay-lock-test", service_name="test")
    await producer.start()
    try:
        async with session_factory() as other_instance:
            await other_instance.execute(select(func.pg_advisory_xact_lock(RELAY_LOCK_ID)))
            assert await _publish_batch(producer, limit=10) == 0
        assert await _publish_batch(producer, limit=10) == 1
    finally:
        await producer.stop()
        await close_db()
