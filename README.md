# txguard

Real-time antifraud payment monitoring (educational highload event-driven project).

See `docs/architecture.md` and `docs/roadmap.md`.

```bash
make train   # required before scoring-worker
make up
curl -XPOST localhost:8000/transactions -H 'content-type: application/json' -d '{...}'
```

## Scoring bench (`scripts/bench_scoring.py`)

200 batches of 256 rows submitted concurrently, OpenMP limited to 1 thread per process (16-core laptop):

| Strategy | rows/s | max event-loop lag, ms |
|---|---|---|
| inline in event loop | 117,492 | 9 |
| ThreadPoolExecutor(4) | 73,136 | 3 |
| ProcessPoolExecutor(4) | 435,637 | 3 |

Threads lose to inline because of the GIL; processes scale with cores. Without `OMP_NUM_THREADS=1`
set before sklearn loads, every pool process spins 16 OpenMP threads and the pool degrades to ~250 rows/s.
Re-run: `uv run python scripts/bench_scoring.py`.
