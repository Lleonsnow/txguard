"""Scoring strategies under concurrent load: throughput and event-loop lag."""

from __future__ import annotations

import asyncio
import multiprocessing as mp
import os
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

from threadpoolctl import threadpool_limits

from txguard.domain.features import InMemoryWindows, compute_features, feature_vector_to_array
from txguard.domain.synthetic import generate_dataset
from txguard.ml import model as model_mod

BATCH = 256
BATCHES = 200
WORKERS = min(4, os.cpu_count() or 2)
MODEL_PATH = Path("models/model-latest.joblib")


def _build_batch() -> list[list[float]]:
    rows = sorted(
        generate_dataset(n=BATCH * 2, fraud_rate=0.2, seed=1),
        key=lambda r: r.transaction.created_at,
    )[:BATCH]
    windows = InMemoryWindows()
    vectors = []
    for r in rows:
        snapshot = windows.snapshot_and_update(r.transaction)
        vectors.append(feature_vector_to_array(compute_features(r.transaction, snapshot)))
    return vectors


def _pool_init(path: str) -> None:
    os.environ["OMP_NUM_THREADS"] = "1"
    model_mod.load_model(path)
    threadpool_limits(limits=1)


async def _measure(name: str, work: Callable[[], Awaitable[None]]) -> None:
    max_lag = 0.0
    stop = asyncio.Event()

    async def heartbeat() -> None:
        nonlocal max_lag
        loop = asyncio.get_running_loop()
        while not stop.is_set():
            expected = loop.time() + 0.01
            await asyncio.sleep(0.01)
            max_lag = max(max_lag, loop.time() - expected)

    hb = asyncio.create_task(heartbeat())
    await asyncio.sleep(0.05)
    started = time.perf_counter()
    await work()
    elapsed = time.perf_counter() - started
    stop.set()
    await hb
    rows_per_s = BATCH * BATCHES / elapsed
    print(f"| {name} | {rows_per_s:,.0f} | {max_lag * 1000:.0f} |")


async def main() -> None:
    if not MODEL_PATH.exists():
        raise SystemExit("models/model-latest.joblib missing; run make train first")
    model_mod.load_model(MODEL_PATH)
    threadpool_limits(limits=1)
    batch = _build_batch()
    loop = asyncio.get_running_loop()

    async def inline() -> None:
        for _ in range(BATCHES):
            model_mod.score_feature_rows(batch)
            await asyncio.sleep(0)

    def submit(pool: Executor, n: int) -> list[asyncio.Future[list[float]]]:
        return [loop.run_in_executor(pool, model_mod.score_feature_rows, batch) for _ in range(n)]

    async def pooled(pool: Executor) -> None:
        await asyncio.gather(*submit(pool, BATCHES))

    print(f"batch={BATCH} batches={BATCHES} workers={WORKERS} cpu={os.cpu_count()}\n")
    print("| Strategy | rows/s | max event-loop lag, ms |")
    print("|---|---|---|")
    await _measure("inline in event loop", inline)

    with ThreadPoolExecutor(max_workers=WORKERS) as threads:
        await loop.run_in_executor(threads, model_mod.score_feature_rows, batch)
        await _measure(f"ThreadPoolExecutor({WORKERS})", lambda: pooled(threads))

    with ProcessPoolExecutor(
        max_workers=WORKERS,
        mp_context=mp.get_context("spawn"),
        initializer=_pool_init,
        initargs=(str(MODEL_PATH),),
    ) as procs:
        await asyncio.gather(*submit(procs, WORKERS * 2))
        await _measure(f"ProcessPoolExecutor({WORKERS})", lambda: pooled(procs))


if __name__ == "__main__":
    asyncio.run(main())
