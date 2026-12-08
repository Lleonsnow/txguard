from __future__ import annotations

import asyncio
import json
import math
from collections import deque
from datetime import UTC, datetime

from redis.asyncio import Redis

from txguard.common.logging import get_logger

log = get_logger(__name__)

STATS_CHANNEL = "stats.tick"


class StatsAggregator:
    def __init__(self) -> None:
        self._approve = 0
        self._review = 0
        self._decline = 0
        self._latencies: deque[float] = deque(maxlen=10_000)
        self._lock = asyncio.Lock()

    async def record(self, decision: str, latency_s: float) -> None:
        async with self._lock:
            if decision == "approve":
                self._approve += 1
            elif decision == "review":
                self._review += 1
            elif decision == "decline":
                self._decline += 1
            self._latencies.append(latency_s)

    async def flush(self) -> dict[str, float | str]:
        async with self._lock:
            approve = self._approve
            review = self._review
            decline = self._decline
            samples = list(self._latencies)
            self._approve = 0
            self._review = 0
            self._decline = 0
            self._latencies.clear()
        p99 = _percentile(samples, 0.99)
        return {
            "ts": datetime.now(UTC).isoformat(),
            "approve_per_s": float(approve),
            "review_per_s": float(review),
            "decline_per_s": float(decline),
            "e2e_p99_ms": p99 * 1000.0,
        }


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(q * len(ordered)) - 1))
    return ordered[idx]


async def stats_publisher(
    redis: Redis, agg: StatsAggregator, stop: asyncio.Event, instance: str
) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=1.0)
            break
        except TimeoutError:
            payload = await agg.flush()
            payload["instance"] = instance
            await redis.publish(STATS_CHANNEL, json.dumps(payload))
            log.debug("stats_tick_published", **payload)
