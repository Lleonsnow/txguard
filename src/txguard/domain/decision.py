from __future__ import annotations

from dataclasses import dataclass

from txguard.domain.rules import has_hard_rule, soft_rule_count
from txguard.events.decision import Decision

SOFT_RULES_TO_REVIEW = 2


@dataclass(frozen=True)
class DecisionResult:
    decision: Decision
    reasons: list[str]
    score: float


def decide(score: float, rules_hit: list[str]) -> DecisionResult:
    reasons = list(rules_hit)
    if has_hard_rule(rules_hit):
        reasons.append("hard_rule")
        return DecisionResult(Decision.DECLINE, reasons, score)
    if score >= 0.9:
        reasons.append("score_decline")
        return DecisionResult(Decision.DECLINE, reasons, score)
    if score >= 0.6:
        reasons.append("score_review")
        return DecisionResult(Decision.REVIEW, reasons, score)
    if soft_rule_count(rules_hit) >= SOFT_RULES_TO_REVIEW:
        reasons.append("soft_rules_review")
        return DecisionResult(Decision.REVIEW, reasons, score)
    reasons.append("score_approve")
    return DecisionResult(Decision.APPROVE, reasons, score)
