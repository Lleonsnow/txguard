from __future__ import annotations

import asyncio
import random
from datetime import UTC, datetime

import pytest

from txguard.domain.synthetic import build_account_maps, generate_one
from txguard.services.decision_service.stats import StatsAggregator
from txguard.services.loadgen.config_store import LoadgenConfig
from txguard.services.loadgen.token_bucket import TokenBucket


@pytest.mark.asyncio
async def test_token_bucket_rate() -> None:
    bucket = TokenBucket(50)
    started = asyncio.get_running_loop().time()
    for _ in range(10):
        await bucket.acquire()
    elapsed = asyncio.get_running_loop().time() - started
    assert elapsed < 0.5


def test_loadgen_config_parse() -> None:
    cfg = LoadgenConfig.from_mapping(
        {"rps": "250", "fraud_rate": "0.1", "mode": "HTTP", "accounts": "50"}
    )
    assert cfg.rps == 250.0
    assert cfg.fraud_rate == 0.1
    assert cfg.mode == "http"
    assert cfg.accounts == 50


@pytest.mark.asyncio
async def test_stats_aggregator_flush() -> None:
    agg = StatsAggregator()
    await agg.record("approve", 0.01)
    await agg.record("review", 0.02)
    await agg.record("decline", 0.5)
    payload = await agg.flush()
    assert payload["approve_per_s"] == 1.0
    assert payload["review_per_s"] == 1.0
    assert payload["decline_per_s"] == 1.0
    assert float(payload["e2e_p99_ms"]) >= 500.0
    empty = await agg.flush()
    assert empty["approve_per_s"] == 0.0


def test_generate_one_uses_now() -> None:
    rng = random.Random(1)
    accounts, devices, countries = build_account_maps(10, rng)
    now = datetime.now(UTC)
    rows = generate_one(
        rng,
        fraud_rate=0.0,
        accounts=accounts,
        devices=devices,
        countries=countries,
        now=now,
    )
    assert len(rows) >= 1
    assert abs((rows[0].transaction.created_at - now).total_seconds()) < 2.0


def test_generate_one_fraud_rate_is_share_of_rows() -> None:
    rng = random.Random(5)
    accounts, devices, countries = build_account_maps(100, rng)
    now = datetime.now(UTC)
    rows = []
    while len(rows) < 20_000:
        rows += generate_one(
            rng, fraud_rate=0.1, accounts=accounts, devices=devices, countries=countries, now=now
        )
    share = sum(r.is_fraud for r in rows) / len(rows)
    assert 0.08 <= share <= 0.12
