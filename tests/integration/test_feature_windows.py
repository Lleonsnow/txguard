from __future__ import annotations

import math
from dataclasses import asdict
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from txguard.common.feature_windows import update_windows
from txguard.domain.features import InMemoryWindows
from txguard.domain.synthetic import generate_dataset


@pytest.mark.asyncio
async def test_redis_windows_match_training_windows(redis_client: Redis) -> None:
    rows = sorted(
        generate_dataset(n=800, fraud_rate=0.2, seed=3),
        key=lambda r: r.transaction.created_at,
    )
    memory = InMemoryWindows()
    for row in rows:
        expected = asdict(memory.snapshot_and_update(row.transaction))
        actual = asdict(await update_windows(redis_client, row.transaction))
        for name, value in expected.items():
            if isinstance(value, float):
                assert math.isclose(actual[name], value, rel_tol=1e-6, abs_tol=1e-6), name
            else:
                assert actual[name] == value, (name, row.transaction.transaction_id)


@pytest.mark.asyncio
async def test_long_gaps_match_and_stay_within_24h(redis_client: Redis) -> None:
    base = generate_dataset(n=1, fraud_rate=0.0, seed=5)[0].transaction
    start = base.created_at
    memory = InMemoryWindows()
    gaps_h = [0.0, 0.5, 23.5, 25.0, 25.5, 50.0]
    seconds = []
    for i, gap in enumerate(gaps_h):
        tx = base.model_copy(
            update={
                "account_id": "acc-gaps",
                "transaction_id": uuid4(),
                "created_at": start + timedelta(hours=gap),
                "amount": Decimal(10 + i),
            }
        )
        expected = memory.snapshot_and_update(tx)
        actual = await update_windows(redis_client, tx)
        assert asdict(actual) == pytest.approx(asdict(expected)), gap
        seconds.append(actual.seconds_since_last_tx)

    assert seconds == [None, 1800.0, 23 * 3600.0, 1.5 * 3600, 1800.0, None]


@pytest.mark.asyncio
async def test_redelivery_returns_same_snapshot_and_does_not_double_count(
    redis_client: Redis,
) -> None:
    rows = sorted(
        generate_dataset(n=300, fraud_rate=0.2, seed=11),
        key=lambda r: r.transaction.created_at,
    )
    memory = InMemoryWindows()
    for row in rows:
        tx = row.transaction.model_copy(
            update={"account_id": f"replay-{row.transaction.account_id}"}
        )
        expected = asdict(memory.snapshot_and_update(tx))
        first = asdict(await update_windows(redis_client, tx))
        again = asdict(await update_windows(redis_client, tx))
        assert first == pytest.approx(expected), tx.transaction_id
        assert again == first, tx.transaction_id
