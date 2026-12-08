from datetime import UTC, datetime
from decimal import Decimal

from txguard.common.ids import new_uuid7
from txguard.events.envelope import EventEnvelope
from txguard.events.features import FeatureVector
from txguard.events.transaction import Channel, TransactionCreated


def test_transaction_created_roundtrip() -> None:
    now = datetime.now(UTC)
    payload = TransactionCreated(
        transaction_id=new_uuid7(),
        account_id="acc-1",
        merchant_id="m-1",
        mcc="5411",
        amount=Decimal("12.50"),
        currency="USD",
        country="US",
        device_id="dev-1",
        ip="127.0.0.1",
        channel=Channel.ECOM,
        created_at=now,
    )
    envelope: EventEnvelope[TransactionCreated] = EventEnvelope(
        event_id=new_uuid7(),
        event_type="transaction.created",
        event_version=1,
        occurred_at=now,
        producer="ingest-api",
        payload=payload,
    )
    raw = envelope.model_dump(mode="json")
    assert raw["payload"]["amount"] == "12.50"
    restored = EventEnvelope[TransactionCreated].model_validate(raw)
    assert restored.payload.account_id == "acc-1"
    assert restored.payload.amount == Decimal("12.50")


def test_feature_vector_defaults() -> None:
    features = FeatureVector()
    assert features.tx_count_1m == 0
    assert features.channel == "ecom"


def test_ci_must_fail() -> None:
    import os
    assert False
