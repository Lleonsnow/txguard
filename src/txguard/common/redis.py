from __future__ import annotations

import asyncio

from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from txguard.common.config import Settings
from txguard.common.errors import InfrastructureError
from txguard.common.logging import get_logger

log = get_logger(__name__)

_redis: Redis | None = None


async def init_redis(settings: Settings) -> Redis:
    global _redis
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        decode_responses=True,
        socket_timeout=settings.redis_socket_timeout,
        socket_connect_timeout=settings.redis_socket_connect_timeout,
        health_check_interval=settings.redis_health_check_interval,
        retry_on_timeout=True,
    )
    _redis = Redis.from_pool(pool)
    delay = 0.2
    last_exc: Exception | None = None
    for _ in range(5):
        try:
            await _redis.ping()
            return _redis
        except (RedisConnectionError, RedisTimeoutError, OSError, ConnectionError) as exc:
            last_exc = exc
            log.warning("redis_ping_retry", error=repr(exc), backoff_s=delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 4.0)
    raise InfrastructureError(f"redis unavailable: {last_exc}") from last_exc


def get_redis() -> Redis:
    if _redis is None:
        raise RuntimeError("redis not initialized")
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
    _redis = None
