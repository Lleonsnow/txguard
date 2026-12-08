from __future__ import annotations

from opentelemetry.instrumentation.utils import suppress_instrumentation
from redis.asyncio import Redis


def idem_key(group: str, event_id: str) -> str:
    return f"idem:{group}:{event_id}"


async def is_processed(redis: Redis, group: str, event_id: str) -> bool:
    with suppress_instrumentation():
        return bool(await redis.exists(idem_key(group, event_id)))


async def mark_processed(redis: Redis, group: str, event_id: str, ttl_seconds: int) -> None:
    """Call only after the handler succeeded: a crash before this line means redelivery."""
    with suppress_instrumentation():
        await redis.set(idem_key(group, event_id), "1", ex=ttl_seconds)
