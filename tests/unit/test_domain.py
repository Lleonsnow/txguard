from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from txguard.common.ids import new_uuid7
from txguard.domain.decision import decide
from txguard.domain.features import InMemoryWindows, compute_features, feature_vector_to_array
from txguard.domain.rules import evaluate_rules, has_hard_rule
from txguard.domain.synthetic import FraudScenario, account_takeover_case
from txguard.events.decision import Decision
from txguard.events.features import FeatureVector
from txguard.events.transaction import Channel, TransactionCreated
from txguard.ml import model as model_mod
from txguard.ml.train import train


def _tx(**kwargs: object) -> TransactionCreated:
    base = {
        "transaction_id": new_uuid7(),
        "account_id": "acc-1",
        "merchant_id": "m-1",
        "mcc": "5411",
        "amount": Decimal("10.00"),
        "currency": "USD",
        "country": "US",
        "device_id": "dev-1",
        "ip": "127.0.0.1",
        "channel": Channel.ECOM,
        "created_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    }
    base.update(kwargs)
    return TransactionCreated.model_validate(base)


def test_features_velocity() -> None:
    windows = InMemoryWindows()
    t0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    for i in range(3):
        tx = _tx(
            created_at=t0.replace(minute=i),
            amount=Decimal("10.00"),
            transaction_id=new_uuid7(),
        )
        snap = windows.snapshot_and_update(tx)
        features = compute_features(tx, snap)
    assert features.tx_count_1h >= 2
    assert features.amount_sum_1h >= 20.0


def test_hard_rule_new_device_high_amount() -> None:
    tx = _tx(amount=Decimal("900.00"), device_id="new-dev", mcc="7995")
    windows = InMemoryWindows()
    # seed old device history
    old = _tx(device_id="old-dev", created_at=datetime(2025, 12, 1, 12, tzinfo=UTC))
    windows.snapshot_and_update(old)
    snap = windows.snapshot_and_update(tx)
    features = compute_features(tx, snap)
    hits = evaluate_rules(tx, features)
    assert has_hard_rule(hits)
    result = decide(0.1, hits)
    assert result.decision == Decision.DECLINE


def test_decision_thresholds() -> None:
    assert decide(0.95, []).decision == Decision.DECLINE
    assert decide(0.7, []).decision == Decision.REVIEW
    assert decide(0.2, []).decision == Decision.APPROVE
    assert decide(0.2, ["soft_amount_spike"]).decision == Decision.APPROVE
    assert decide(0.2, ["soft_amount_spike", "soft_night_high_amount"]).decision == Decision.REVIEW


def test_account_takeover_declines_or_reviews_with_real_model(tmp_path: Path) -> None:
    metrics = train(n=4000, models_dir=tmp_path)
    assert float(metrics["pr_auc"]) >= 0.8
    model_mod.load_model(tmp_path / "model-latest.joblib")

    model_caught = 0
    seeds = range(30)
    for seed in seeds:
        windows = InMemoryWindows()
        for row in account_takeover_case(seed):
            snapshot = windows.snapshot_and_update(row.transaction)
            features = compute_features(row.transaction, snapshot)
            if row.scenario != FraudScenario.ACCOUNT_TAKEOVER:
                continue
            score = model_mod.score_feature_rows([feature_vector_to_array(features)])[0]
            model_caught += score >= 0.6
            result = decide(score, evaluate_rules(row.transaction, features))
            assert result.decision in {Decision.DECLINE, Decision.REVIEW}, f"seed={seed}"
    assert model_caught >= 0.9 * len(seeds)


def test_zero_interval_is_not_treated_as_no_history() -> None:
    features = FeatureVector(seconds_since_last_tx=0.0)
    assert feature_vector_to_array(features)[7] == 0.0
    assert feature_vector_to_array(FeatureVector())[7] == -1.0
