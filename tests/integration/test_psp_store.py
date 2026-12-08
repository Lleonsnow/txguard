from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from redis.asyncio import Redis

from txguard.common.ids import new_uuid7
from txguard.services.psp_emulator.store import PspConfig, PspStore


@pytest.mark.asyncio
async def test_charge_is_stored_atomically_and_idempotent(redis_client: Redis) -> None:
    store = PspStore(PspConfig(), redis=redis_client)
    tx_id = new_uuid7()
    body = {"transaction_id": str(tx_id), "account_id": "acc", "amount": "5.00"}
    kwargs = {
        "idempotency_key": str(tx_id),
        "transaction_id": tx_id,
        "account_id": "acc",
        "amount": Decimal("5.00"),
        "body": body,
    }
    try:
        first, created = await store.create_charge(**kwargs)  # type: ignore[arg-type]
        again, created_again = await store.create_charge(**kwargs)  # type: ignore[arg-type]
        padded = {**kwargs, "amount": Decimal("5.0000"), "body": {**body, "amount": "5.0000"}}
        same, created_padded = await store.create_charge(**padded)  # type: ignore[arg-type]
        found = await store.get_charge(str(tx_id))
        settled = await store.settlements_since(datetime.now(UTC) - timedelta(minutes=1))
    finally:
        await store.http.aclose()

    assert created and not created_again and not created_padded
    assert same.charge_id == first.charge_id
    assert again.charge_id == first.charge_id
    assert found is not None and found.charge_id == first.charge_id
    assert [row["transaction_id"] for row in settled if row["kind"] == "charge"] == [str(tx_id)]
