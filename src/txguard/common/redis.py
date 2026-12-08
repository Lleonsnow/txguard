from __future__ import annotations

from redis.asyncio import BlockingConnectionPool, Redis

from txguard.common.config import Settings

_redis: Redis | None = None


async def init_redis(settings: Settings) -> Redis:
    global _redis
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        decode_responses=True,
    )
    _redis = Redis.from_pool(pool)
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
