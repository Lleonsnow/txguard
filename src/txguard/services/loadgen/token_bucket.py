from __future__ import annotations

import asyncio
import time


class TokenBucket:
    def __init__(self, rate: float) -> None:
        self._rate = max(rate, 0.0)
        self._capacity = max(self._rate, 1.0)
        self._tokens = self._capacity
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()

    @property
    def rate(self) -> float:
        return self._rate

    def set_rate(self, rate: float) -> None:
        self._rate = max(rate, 0.0)
        self._capacity = max(self._rate, 1.0)
        self._tokens = min(self._tokens, self._capacity)
        self._updated = time.monotonic()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._updated
        self._updated = now
        if self._rate <= 0:
            self._tokens = 0.0
            return
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                self._refill()
                if self._rate <= 0:
                    wait = 0.05
                elif self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                else:
                    wait = max((1.0 - self._tokens) / self._rate, 0.001)
            await asyncio.sleep(wait)
