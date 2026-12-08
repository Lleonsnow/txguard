from __future__ import annotations


def topic_base(topic: str) -> str:
    if topic.endswith(".v1"):
        return topic[: -len(".v1")]
    return topic


def retry_topic(topic: str) -> str:
    return f"{topic_base(topic)}.retry.v1"


def dlq_topic(topic: str) -> str:
    return f"{topic_base(topic)}.dlq.v1"


def original_topic_from_retry(topic: str) -> str:
    if topic.endswith(".retry.v1"):
        return f"{topic[: -len('.retry.v1')]}.v1"
    return topic
