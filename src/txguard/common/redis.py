from __future__ import annotations

from redis.asyncio import Redis

from txguard.common.config import Settings

_redis: Redis | None = None


async def init_redis(settings: Settings) -> Redis:
    global _redis
    _redis = Redis.from_url(settings.redis_url, decode_responses=True)
    await _redis.ping()
    return _redis


def get_redis() -> Redis:
    if _redis is None:
        raise RuntimeError("redis not initialized")
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
    _redis = None
