from __future__ import annotations

from redis.asyncio import Redis


def idem_key(group: str, event_id: str) -> str:
    return f"idem:{group}:{event_id}"


async def is_processed(redis: Redis, group: str, event_id: str) -> bool:
    return bool(await redis.exists(idem_key(group, event_id)))


async def mark_processed(redis: Redis, group: str, event_id: str, ttl_seconds: int) -> None:
    """Call only after the handler succeeded: a crash before this line means redelivery."""
    await redis.set(idem_key(group, event_id), "1", ex=ttl_seconds)
