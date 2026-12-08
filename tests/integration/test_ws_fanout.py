from __future__ import annotations

import asyncio
import json

import pytest
from redis.asyncio import Redis

from txguard.services.ws_gateway.app import CLIENT_QUEUE_SIZE, Hub, pubsub_loop


@pytest.mark.asyncio
async def test_two_gateways_receive_alert(redis_url: str) -> None:
    pub = Redis.from_url(redis_url, decode_responses=True)
    sub_a = Redis.from_url(redis_url, decode_responses=True)
    sub_b = Redis.from_url(redis_url, decode_responses=True)
    hub_a = Hub("a")
    hub_b = Hub("b")
    queue_a = hub_a.add(object())  # type: ignore[arg-type]
    queue_b = hub_b.add(object())  # type: ignore[arg-type]

    stop = asyncio.Event()
    tasks = [
        asyncio.create_task(pubsub_loop(hub_a, stop, sub_a)),
        asyncio.create_task(pubsub_loop(hub_b, stop, sub_b)),
    ]
    await asyncio.sleep(0.3)
    alert = {"transaction_id": "t-1", "account_id": "acc-1", "decision": "decline", "score": 0.95}
    await pub.publish("alerts.decline", json.dumps(alert))

    try:
        received = [
            json.loads(await asyncio.wait_for(q.get(), timeout=3)) for q in (queue_a, queue_b)
        ]
    finally:
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        for client in (pub, sub_a, sub_b):
            await client.aclose()

    for msg in received:
        assert msg["channel"] == "alerts.decline"
        assert msg["data"]["decision"] == "decline"


def test_slow_client_does_not_block_others() -> None:
    hub = Hub("x")
    slow = hub.add(object())  # type: ignore[arg-type]
    fast = hub.add(object())  # type: ignore[arg-type]
    delivered = 0
    for i in range(CLIENT_QUEUE_SIZE + 10):
        hub.broadcast(json.dumps({"n": i}))
        fast.get_nowait()
        delivered += 1
    assert delivered == CLIENT_QUEUE_SIZE + 10
    assert slow.qsize() == CLIENT_QUEUE_SIZE
