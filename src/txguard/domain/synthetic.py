from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from txguard.common.ids import new_uuid7
from txguard.events.transaction import Channel, TransactionCreated

NORMAL_MCC = ["5411", "5812", "5732", "5541", "5311"]
RISKY_MCC_LEGIT = ["6011", "5816", "7995"]
TRAVEL_COUNTRIES = ["ES", "IT", "TR", "AE", "TH"]
DEFAULT_NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


def _mcc(rng: random.Random, risky_share: float, risky_pool: list[str]) -> str:
    return rng.choice(risky_pool) if rng.random() < risky_share else rng.choice(NORMAL_MCC)


class FraudScenario(StrEnum):
    NONE = "none"
    CARD_TESTING = "card_testing"
    ACCOUNT_TAKEOVER = "account_takeover"
    NIGHT_BURST = "night_burst"


@dataclass(frozen=True)
class SyntheticTransaction:
    transaction: TransactionCreated
    is_fraud: bool
    scenario: FraudScenario


def _base_tx(
    *,
    account_id: str,
    amount: Decimal,
    country: str,
    device_id: str,
    created_at: datetime,
    mcc: str = "5411",
    channel: Channel = Channel.ECOM,
    merchant_id: str = "m-legit",
) -> TransactionCreated:
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    return TransactionCreated(
        transaction_id=new_uuid7(),
        account_id=account_id,
        merchant_id=merchant_id,
        mcc=mcc,
        amount=amount,
        currency="USD",
        country=country,
        device_id=device_id,
        ip="10.0.0.1",
        channel=channel,
        created_at=created_at,
    )


def generate_legit(
    rng: random.Random,
    account_id: str,
    device_id: str,
    country: str,
    now: datetime,
) -> SyntheticTransaction:
    roll = rng.random()
    if roll < 0.03:
        amount = Decimal(str(round(rng.uniform(300.0, 1500.0), 2)))
    elif roll < 0.10:
        amount = Decimal(str(round(rng.uniform(1.0, 4.0), 2)))
    else:
        amount = Decimal(str(round(min(rng.lognormvariate(3.4, 0.7), 400.0), 2)))
    hour = rng.choice([23, 0, 1, 2, 3, 4, 5]) if rng.random() < 0.10 else rng.randint(6, 22)
    created = now.replace(hour=hour, minute=rng.randint(0, 59), second=rng.randint(0, 59))
    if rng.random() < 0.03:
        country = rng.choice(TRAVEL_COUNTRIES)
    if rng.random() < 0.03:
        device_id = f"{device_id}-new-{rng.randint(1, 9)}"
    tx = _base_tx(
        account_id=account_id,
        amount=amount,
        country=country,
        device_id=device_id,
        created_at=created,
        mcc=_mcc(rng, 0.08, RISKY_MCC_LEGIT),
        channel=rng.choice([Channel.ECOM, Channel.CARD_PRESENT, Channel.CARD_PRESENT, Channel.P2P]),
    )
    return SyntheticTransaction(tx, False, FraudScenario.NONE)


def generate_shopping_spree(
    rng: random.Random,
    account_id: str,
    device_id: str,
    country: str,
    now: datetime,
) -> list[SyntheticTransaction]:
    first = generate_legit(rng, account_id, device_id, country, now)
    out = [first]
    base = first.transaction.created_at
    for i in range(1, rng.randint(3, 6)):
        nxt = generate_legit(rng, account_id, device_id, country, now)
        tx = nxt.transaction.model_copy(
            update={"created_at": base + timedelta(seconds=i * rng.randint(20, 120))}
        )
        out.append(SyntheticTransaction(tx, False, FraudScenario.NONE))
    return out


def generate_card_testing(
    rng: random.Random,
    account_id: str,
    device_id: str,
    now: datetime,
) -> list[SyntheticTransaction]:
    base = now.replace(hour=14, minute=0, second=0, microsecond=0)
    out: list[SyntheticTransaction] = []
    for i in range(rng.randint(6, 12)):
        created = base + timedelta(seconds=i * rng.randint(5, 60))
        tx = _base_tx(
            account_id=account_id,
            amount=Decimal(str(round(rng.uniform(0.5, 5.0), 2))),
            country="US",
            device_id=device_id,
            created_at=created,
            mcc=_mcc(rng, 0.5, ["6011", "5816"]),
            merchant_id="m-card-test",
        )
        out.append(SyntheticTransaction(tx, True, FraudScenario.CARD_TESTING))
    return out


def generate_account_takeover(
    rng: random.Random,
    account_id: str,
    known_device: str,
    known_country: str,
    now: datetime,
) -> list[SyntheticTransaction]:
    history: list[SyntheticTransaction] = []
    for i in range(5):
        created = now - timedelta(hours=rng.randint(2, 20), minutes=i)
        tx = _base_tx(
            account_id=account_id,
            amount=Decimal(str(round(rng.uniform(20, 80), 2))),
            country=known_country,
            device_id=known_device,
            created_at=created,
        )
        history.append(SyntheticTransaction(tx, False, FraudScenario.NONE))

    new_device = f"dev-ato-{rng.randint(1000, 9999)}"
    foreign = "NG" if known_country != "NG" else "RU"
    new_country = known_country if rng.random() < 0.3 else foreign
    created = now.replace(hour=rng.randint(0, 23), minute=15, second=0, microsecond=0)
    fraud_tx = _base_tx(
        account_id=account_id,
        amount=Decimal(str(round(rng.uniform(300, 2500), 2))),
        country=new_country,
        device_id=new_device,
        created_at=created,
        mcc=_mcc(rng, 0.5, ["7995", "5816"]),
        merchant_id="m-ato",
        channel=rng.choice([Channel.ECOM, Channel.ECOM, Channel.P2P]),
    )
    history.append(SyntheticTransaction(fraud_tx, True, FraudScenario.ACCOUNT_TAKEOVER))
    return history


def generate_night_burst(
    rng: random.Random,
    account_id: str,
    device_id: str,
    now: datetime,
) -> list[SyntheticTransaction]:
    base = now.replace(hour=2, minute=0, second=0, microsecond=0)
    out: list[SyntheticTransaction] = []
    for i in range(rng.randint(4, 8)):
        created = base + timedelta(minutes=i * 3)
        tx = _base_tx(
            account_id=account_id,
            amount=Decimal(str(round(rng.uniform(60, 400), 2))),
            country="US",
            device_id=device_id,
            created_at=created,
            mcc=_mcc(rng, 0.5, ["5816", "7995"]),
            merchant_id="m-night",
            channel=rng.choice([Channel.ECOM, Channel.CARD_PRESENT]),
        )
        out.append(SyntheticTransaction(tx, True, FraudScenario.NIGHT_BURST))
    return out


def generate_dataset(
    n: int = 5000,
    fraud_rate: float = 0.15,
    seed: int = 42,
    now: datetime = DEFAULT_NOW,
) -> list[SyntheticTransaction]:
    rng = random.Random(seed)
    accounts = [f"acc-{i:04d}" for i in range(80)]
    devices = {a: f"dev-{a}" for a in accounts}
    countries = {a: rng.choice(["US", "DE", "FR", "GB"]) for a in accounts}

    rows: list[SyntheticTransaction] = []
    fraud_target = max(1, int(n * fraud_rate))

    while sum(1 for r in rows if r.is_fraud) < fraud_target:
        scenario = rng.choice(
            [
                FraudScenario.CARD_TESTING,
                FraudScenario.ACCOUNT_TAKEOVER,
                FraudScenario.NIGHT_BURST,
            ]
        )
        account = rng.choice(accounts)
        offset = now - timedelta(hours=rng.randint(1, 48))
        if scenario == FraudScenario.CARD_TESTING:
            rows.extend(generate_card_testing(rng, account, devices[account], offset))
        elif scenario == FraudScenario.ACCOUNT_TAKEOVER:
            rows.extend(
                generate_account_takeover(
                    rng, account, devices[account], countries[account], offset
                )
            )
        else:
            rows.extend(generate_night_burst(rng, account, devices[account], offset))

    while len(rows) < n:
        account = rng.choice(accounts)
        when = now - timedelta(hours=rng.randint(0, 72))
        if rng.random() < 0.04:
            rows.extend(
                generate_shopping_spree(rng, account, devices[account], countries[account], when)
            )
        else:
            rows.append(generate_legit(rng, account, devices[account], countries[account], when))

    rng.shuffle(rows)
    return rows[:n]


def account_takeover_case(seed: int = 7, now: datetime = DEFAULT_NOW) -> list[SyntheticTransaction]:
    rng = random.Random(seed)
    return generate_account_takeover(rng, "acc-ato", "dev-acc-ato", "US", now)


def _stamp_now(rows: list[SyntheticTransaction], now: datetime) -> list[SyntheticTransaction]:
    """Rewrite created_at relative to real now while keeping intra-series gaps."""
    if not rows:
        return rows
    base = min(r.transaction.created_at for r in rows)
    out: list[SyntheticTransaction] = []
    for row in rows:
        delta = row.transaction.created_at - base
        stamped = row.transaction.model_copy(update={"created_at": now + delta})
        out.append(SyntheticTransaction(stamped, row.is_fraud, row.scenario))
    return out


STREAM_FRAUD_SERIES_MEAN = (9 + 1 + 6) / 3
STREAM_LEGIT_SERIES_MEAN = 0.96 * 1 + 0.04 * 4.5


def _series_probability(fraud_share: float) -> float:
    """Probability of starting a fraud series so that fraud_share of emitted rows are fraud."""
    legit = (1 - fraud_share) * STREAM_FRAUD_SERIES_MEAN
    fraud = fraud_share * STREAM_LEGIT_SERIES_MEAN
    return fraud / (fraud + legit) if fraud + legit > 0 else 0.0


def generate_one(
    rng: random.Random,
    *,
    fraud_rate: float,
    accounts: list[str],
    devices: dict[str, str],
    countries: dict[str, str],
    now: datetime,
) -> list[SyntheticTransaction]:
    """
    Produce one transaction or a short fraud series for streaming loadgen.
    Timestamps are anchored to ``now`` so e2e latency stays meaningful.
    """
    if not accounts:
        raise ValueError("accounts must be non-empty")
    account = rng.choice(accounts)
    device = devices[account]
    country = countries[account]

    if rng.random() < _series_probability(fraud_rate):
        scenario = rng.choice(
            [
                FraudScenario.CARD_TESTING,
                FraudScenario.ACCOUNT_TAKEOVER,
                FraudScenario.NIGHT_BURST,
            ]
        )
        if scenario == FraudScenario.CARD_TESTING:
            series = generate_card_testing(rng, account, device, now)
        elif scenario == FraudScenario.ACCOUNT_TAKEOVER:
            series = generate_account_takeover(rng, account, device, country, now)
            # only emit the fraud spike for streaming (history is for train windows)
            series = [r for r in series if r.is_fraud] or series[-1:]
        else:
            series = generate_night_burst(rng, account, device, now)
        return _stamp_now(series, now)

    if rng.random() < 0.04:
        return _stamp_now(generate_shopping_spree(rng, account, device, country, now), now)

    legit = generate_legit(rng, account, device, country, now)
    stamped = legit.transaction.model_copy(update={"created_at": now})
    return [SyntheticTransaction(stamped, False, FraudScenario.NONE)]


def build_account_maps(
    n_accounts: int,
    rng: random.Random,
) -> tuple[list[str], dict[str, str], dict[str, str]]:
    accounts = [f"lg-{i:06d}" for i in range(n_accounts)]
    devices = {a: f"dev-{a}" for a in accounts}
    countries = {a: rng.choice(["US", "DE", "FR", "GB"]) for a in accounts}
    return accounts, devices, countries
