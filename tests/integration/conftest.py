from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer

from txguard.common.models import Base
from txguard.common.topics import dlq_topic, retry_topic

TOPICS = [
    ("transactions.v1", 3),
    ("transactions.retry.v1", 1),
    ("transactions.dlq.v1", 1),
]


@pytest.fixture(scope="session")
def kafka_bootstrap() -> Iterator[str]:
    with KafkaContainer() as kafka:
        bootstrap = kafka.get_bootstrap_server()

        async def _create() -> None:
            admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, client_id="test-admin")
            await admin.start()
            try:
                topics = [
                    NewTopic(name=name, num_partitions=parts, replication_factor=1)
                    for name, parts in TOPICS
                ]
                with contextlib.suppress(Exception):
                    await admin.create_topics(topics)
                for topic in topics:
                    with contextlib.suppress(Exception):
                        await admin.create_topics([topic])
            finally:
                await admin.close()

        asyncio.run(_create())
        yield bootstrap


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    with RedisContainer("redis:7-alpine") as redis:
        host = redis.get_container_host_ip()
        port = redis.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    with PostgresContainer("postgres:16-alpine") as pg:
        url = pg.get_connection_url()
        yield (
            url.replace("psycopg2", "asyncpg")
            .replace("postgresql+psycopg2://", "postgresql+asyncpg://")
            .replace("postgresql://", "postgresql+asyncpg://")
        )


@pytest_asyncio.fixture
async def prepared_kafka(kafka_bootstrap: str) -> str:
    return kafka_bootstrap


@pytest_asyncio.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(redis_url, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def db_engine(postgres_dsn: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(postgres_dsn, pool_pre_ping=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def session_factory(
    db_engine: AsyncEngine,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    yield async_sessionmaker(db_engine, expire_on_commit=False)


async def produce_raw(
    bootstrap: str,
    topic: str,
    *,
    key: str,
    value: bytes,
    headers: list[tuple[str, bytes]] | None = None,
) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    try:
        await producer.send_and_wait(topic, value=value, key=key.encode("utf-8"), headers=headers)
    finally:
        await producer.stop()


__all__ = [
    "dlq_topic",
    "produce_raw",
    "retry_topic",
]
