from __future__ import annotations

from txguard.events.features import FeatureVector
from txguard.events.transaction import TransactionCreated

HARD_RULES = {"hard_new_device_high_amount", "hard_card_testing_burst"}


def evaluate_rules(tx: TransactionCreated, features: FeatureVector) -> list[str]:
    hits: list[str] = []
    amount = float(tx.amount)

    if features.is_new_device and amount >= 500:
        hits.append("hard_new_device_high_amount")

    if features.tx_count_1m >= 5 and amount <= 3.0:
        hits.append("hard_card_testing_burst")

    if features.is_night and amount >= 200:
        hits.append("soft_night_high_amount")

    if features.distinct_countries_24h >= 3:
        hits.append("soft_many_countries")

    if features.amount_ratio_to_avg >= 5.0 and amount >= 100:
        hits.append("soft_amount_spike")

    if features.mcc_risk >= 0.8 and amount >= 100:
        hits.append("soft_risky_mcc")

    return hits


def has_hard_rule(rules_hit: list[str]) -> bool:
    return any(r in HARD_RULES for r in rules_hit)


def soft_rule_count(rules_hit: list[str]) -> int:
    return sum(1 for r in rules_hit if r not in HARD_RULES)
