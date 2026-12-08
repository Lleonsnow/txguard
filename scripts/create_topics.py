"""Create Kafka topics defined in docs/architecture.md §3."""

from __future__ import annotations

import argparse
import asyncio
import sys

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

MS_DAY = 86_400_000
MS_WEEK = 7 * MS_DAY
MS_14D = 14 * MS_DAY

TOPICS: list[tuple[str, int, int]] = [
    ("transactions.v1", 12, MS_DAY),
    ("transactions.enriched.v1", 12, MS_DAY),
    ("transactions.scored.v1", 12, MS_DAY),
    ("decisions.v1", 12, MS_WEEK),
    ("ledger.v1", 6, MS_WEEK),
    ("payments.v1", 12, MS_WEEK),
]

BASE_NAMES = [
    "transactions",
    "transactions.enriched",
    "transactions.scored",
    "decisions",
    "ledger",
    "payments",
]


def all_topics() -> list[NewTopic]:
    topics: list[NewTopic] = []
    for name, partitions, retention_ms in TOPICS:
        topics.append(
            NewTopic(
                name=name,
                num_partitions=partitions,
                replication_factor=1,
                topic_configs={"retention.ms": str(retention_ms)},
            )
        )
    for base in BASE_NAMES:
        topics.append(
            NewTopic(
                name=f"{base}.retry.v1",
                num_partitions=3,
                replication_factor=1,
                topic_configs={"retention.ms": str(MS_DAY)},
            )
        )
        topics.append(
            NewTopic(
                name=f"{base}.dlq.v1",
                num_partitions=1,
                replication_factor=1,
                topic_configs={"retention.ms": str(MS_14D)},
            )
        )
    return topics


async def create(bootstrap: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, client_id="txguard-topics")
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        for topic in all_topics():
            if topic.name in existing:
                print(f"exists  {topic.name}", file=sys.stderr)
                continue
            try:
                await admin.create_topics([topic], validate_only=False)
                print(f"created {topic.name}", file=sys.stderr)
            except TopicAlreadyExistsError:
                print(f"exists  {topic.name}", file=sys.stderr)
        print(f"topics ensured at {bootstrap}", file=sys.stderr)
    finally:
        await admin.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap",
        default="localhost:29092",
        help="Kafka bootstrap servers (default: localhost:29092)",
    )
    args = parser.parse_args()
    asyncio.run(create(args.bootstrap))


if __name__ == "__main__":
    main()
