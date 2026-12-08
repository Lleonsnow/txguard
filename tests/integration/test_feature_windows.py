from __future__ import annotations

import math
from dataclasses import asdict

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
