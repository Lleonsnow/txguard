from __future__ import annotations

import asyncio
import contextlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from aiokafka.admin import AIOKafkaAdminClient
from redis.asyncio import Redis

from txguard.common.config import Settings
from txguard.common.ids import new_uuid7
from txguard.common.kafka.consumer import KafkaConsumer, PermanentError
from txguard.common.kafka.producer import KafkaProducer
from txguard.common.redis import close_redis, init_redis
from txguard.common.topics import dlq_topic
from txguard.events.envelope import EventEnvelope
from txguard.events.transaction import Channel, TransactionCreated


def _envelope(*, event_id: UUID, account_id: str = "acc-1") -> dict[str, Any]:
    now = datetime.now(UTC)
    payload = TransactionCreated(
        transaction_id=new_uuid7(),
        account_id=account_id,
        merchant_id="m-1",
        mcc="5411",
        amount=Decimal("10.00"),
        currency="USD",
        country="US",
        device_id="dev-1",
        ip="127.0.0.1",
        channel=Channel.ECOM,
        created_at=now,
    )
    env: EventEnvelope[TransactionCreated] = EventEnvelope(
        event_id=event_id,
        event_type="transaction.created",
        event_version=1,
        occurred_at=now,
        producer="test",
        payload=payload,
    )
    return env.model_dump(mode="json")


@pytest.mark.asyncio
async def test_duplicate_event_processed_once(
    prepared_kafka: str,
    redis_client: Redis,
) -> None:
    processed: list[str] = []

    async def handler(record: ConsumerRecord[bytes, bytes]) -> None:
        raw = json.loads(record.value.decode("utf-8"))  # type: ignore[union-attr]
        processed.append(str(raw["event_id"]))

    producer = KafkaProducer(prepared_kafka, "test-producer", service_name="test")
    await producer.start()
    consumer = KafkaConsumer(
        bootstrap_servers=prepared_kafka,
        group_id=f"dup-{uuid4().hex[:8]}",
        topics=["transactions.v1"],
        client_id="dup-consumer",
        handler=handler,
        redis=redis_client,
        producer=producer,
        service_name="test",
        max_inflight=8,
    )
    await consumer.start()
    run_task = asyncio.create_task(consumer.run())

    event_id = new_uuid7()
    body = _envelope(event_id=event_id)
    await producer.send(
        "transactions.v1", key="acc-1", value=body, event_type="transaction.created"
    )
    await producer.send(
        "transactions.v1", key="acc-1", value=body, event_type="transaction.created"
    )

    for _ in range(80):
        if processed:
            await asyncio.sleep(0.8)
            break
        await asyncio.sleep(0.1)

    consumer.stop()
    await asyncio.wait_for(run_task, timeout=15)
    await producer.stop()

    assert processed.count(str(event_id)) == 1


@pytest.mark.asyncio
async def test_poison_message_goes_to_dlq(
    prepared_kafka: str,
    redis_client: Redis,
) -> None:
    async def handler(record: ConsumerRecord[bytes, bytes]) -> None:
        raise PermanentError("poison")

    producer = KafkaProducer(prepared_kafka, "poison-producer", service_name="test")
    await producer.start()
    consumer = KafkaConsumer(
        bootstrap_servers=prepared_kafka,
        group_id=f"poison-{uuid4().hex[:8]}",
        topics=["transactions.v1"],
        client_id="poison-consumer",
        handler=handler,
        redis=redis_client,
        producer=producer,
        service_name="test",
    )
    await consumer.start()
    run_task = asyncio.create_task(consumer.run())

    await producer.send(
        "transactions.v1",
        key="acc-poison",
        value={"not": "valid-envelope"},
        event_type="transaction.created",
    )

    waiter = AIOKafkaConsumer(
        dlq_topic("transactions.v1"),
        bootstrap_servers=prepared_kafka,
        group_id=f"dlq-wait-{uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    await waiter.start()
    got = False
    try:
        deadline = asyncio.get_event_loop().time() + 25
        while asyncio.get_event_loop().time() < deadline:
            batch = await waiter.getmany(timeout_ms=500, max_records=10)
            if any(batch.values()):
                got = True
                break
    finally:
        await waiter.stop()

    consumer.stop()
    await asyncio.wait_for(run_task, timeout=15)
    await producer.stop()
    assert got


def _consumer(
    bootstrap: str,
    group: str,
    client_id: str,
    handler: Any,
    redis: Redis,
    producer: KafkaProducer,
) -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group,
        topics=["transactions.v1"],
        client_id=client_id,
        handler=handler,
        redis=redis,
        producer=producer,
        service_name="test",
    )


async def _hard_kill(run_task: asyncio.Task[None], consumer: KafkaConsumer) -> None:
    run_task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await run_task
    if consumer._consumer is not None:
        await consumer._consumer.stop()
        consumer._consumer = None


async def _run_until(consumer: KafkaConsumer, done: asyncio.Event, timeout: float) -> None:
    await consumer.start()
    run = asyncio.create_task(consumer.run())
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(done.wait(), timeout=timeout)
    await asyncio.sleep(0.5)
    consumer.stop()
    await asyncio.wait_for(run, timeout=15)


@pytest.mark.asyncio
async def test_kill_during_processing_redelivers(
    prepared_kafka: str,
    redis_client: Redis,
) -> None:
    effects: list[str] = []
    entered = asyncio.Event()
    redelivered = asyncio.Event()
    blocked: list[asyncio.Task[Any]] = []

    async def stuck_handler(record: ConsumerRecord[bytes, bytes]) -> None:
        task = asyncio.current_task()
        assert task is not None
        blocked.append(task)
        entered.set()
        await asyncio.sleep(3600)

    async def handler(record: ConsumerRecord[bytes, bytes]) -> None:
        raw = json.loads(record.value.decode("utf-8"))  # type: ignore[union-attr]
        effects.append(str(raw["event_id"]))
        redelivered.set()

    producer = KafkaProducer(prepared_kafka, "kill-producer", service_name="test")
    await producer.start()
    group = f"kill-mid-{uuid4().hex[:8]}"
    consumer1 = _consumer(prepared_kafka, group, "kill-1", stuck_handler, redis_client, producer)
    await consumer1.start()
    run1 = asyncio.create_task(consumer1.run())

    event_id = new_uuid7()
    await producer.send(
        "transactions.v1",
        key="acc-kill-mid",
        value=_envelope(event_id=event_id, account_id="acc-kill-mid"),
        event_type="transaction.created",
    )
    await asyncio.wait_for(entered.wait(), timeout=20)
    await _hard_kill(run1, consumer1)
    for task in blocked:
        task.cancel()

    consumer2 = _consumer(prepared_kafka, group, "kill-2", handler, redis_client, producer)
    await _run_until(consumer2, redelivered, timeout=20)
    await producer.stop()

    assert effects.count(str(event_id)) == 1


@pytest.mark.asyncio
async def test_kill_after_processing_before_commit_no_double_effect(
    prepared_kafka: str,
    redis_client: Redis,
) -> None:
    effects: list[str] = []
    processed = asyncio.Event()

    async def handler(record: ConsumerRecord[bytes, bytes]) -> None:
        raw = json.loads(record.value.decode("utf-8"))  # type: ignore[union-attr]
        effects.append(str(raw["event_id"]))
        processed.set()

    async def no_commit() -> None:
        return None

    producer = KafkaProducer(prepared_kafka, "kill2-producer", service_name="test")
    await producer.start()
    group = f"kill-post-{uuid4().hex[:8]}"
    consumer1 = _consumer(prepared_kafka, group, "kill-1", handler, redis_client, producer)
    consumer1._commit_pending = no_commit  # type: ignore[method-assign]
    await consumer1.start()
    run1 = asyncio.create_task(consumer1.run())

    event_id = new_uuid7()
    await producer.send(
        "transactions.v1",
        key="acc-kill-post",
        value=_envelope(event_id=event_id, account_id="acc-kill-post"),
        event_type="transaction.created",
    )
    await asyncio.wait_for(processed.wait(), timeout=20)
    await asyncio.sleep(0.3)
    await _hard_kill(run1, consumer1)

    consumer2 = _consumer(prepared_kafka, group, "kill-2", handler, redis_client, producer)
    await _run_until(consumer2, asyncio.Event(), timeout=5)
    await producer.stop()

    assert effects.count(str(event_id)) == 1


@pytest.mark.asyncio
async def test_offsets_committed_when_topic_goes_idle(
    prepared_kafka: str,
    redis_client: Redis,
) -> None:
    processed = asyncio.Event()

    async def slow_handler(record: ConsumerRecord[bytes, bytes]) -> None:
        await asyncio.sleep(1.0)
        processed.set()

    producer = KafkaProducer(prepared_kafka, "idle-producer", service_name="test")
    await producer.start()
    group = f"idle-{uuid4().hex[:8]}"
    consumer = _consumer(prepared_kafka, group, "idle-1", slow_handler, redis_client, producer)
    await consumer.start()
    run = asyncio.create_task(consumer.run())
    await producer.send(
        "transactions.v1",
        key="acc-idle",
        value=_envelope(event_id=new_uuid7(), account_id="acc-idle"),
        event_type="transaction.created",
    )
    await asyncio.wait_for(processed.wait(), timeout=20)
    await asyncio.sleep(1.5)

    admin = AIOKafkaAdminClient(bootstrap_servers=prepared_kafka)
    await admin.start()
    try:
        committed = await admin.list_consumer_group_offsets(group)
    finally:
        await admin.close()
    await _hard_kill(run, consumer)
    await producer.stop()

    assert any(meta.offset > 0 for meta in committed.values())


@pytest.mark.asyncio
async def test_redis_pool_waits_when_inflight_exceeds_connections(redis_url: str) -> None:
    redis = await init_redis(Settings(redis_url=redis_url, redis_max_connections=4))
    try:
        results = await asyncio.gather(*(redis.exists(f"k:{i}") for i in range(200)))
        assert results == [0] * 200
    finally:
        await close_redis()
