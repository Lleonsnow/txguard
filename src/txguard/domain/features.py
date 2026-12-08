from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from txguard.events.features import FeatureVector
from txguard.events.transaction import TransactionCreated

RISKY_MCC = {"6011", "7995", "5967", "5816", "5122"}


@dataclass
class WindowSnapshot:
    tx_count_1m: int = 0
    tx_count_1h: int = 0
    amount_sum_1h: float = 0.0
    amount_sum_24h: float = 0.0
    tx_count_24h: int = 0
    distinct_countries_24h: int = 0
    distinct_devices_24h: int = 0
    seconds_since_last_tx: float | None = None
    is_new_device: bool = False


@dataclass
class InMemoryWindows:
    """In-memory feature windows used by training (mirrors Redis semantics)."""

    tx: dict[str, list[tuple[float, str, float]]] = field(default_factory=dict)
    countries: dict[str, list[tuple[float, str]]] = field(default_factory=dict)
    devices: dict[str, list[tuple[float, str]]] = field(default_factory=dict)
    buckets: dict[str, dict[int, tuple[int, float]]] = field(default_factory=dict)
    last_ts: dict[str, float] = field(default_factory=dict)

    def snapshot_and_update(self, tx: TransactionCreated) -> WindowSnapshot:
        account = tx.account_id
        ts = tx.created_at.timestamp()
        amount = float(tx.amount)
        tx_id = str(tx.transaction_id)
        hour = int(ts // 3600)

        txs = self.tx.setdefault(account, [])
        countries = self.countries.setdefault(account, [])
        devices = self.devices.setdefault(account, [])
        buckets = self.buckets.setdefault(account, {})

        cutoff_1m = ts - 60
        cutoff_1h = ts - 3600
        cutoff_24h = ts - 86400

        prior_1h = [e for e in txs if cutoff_1h <= e[0] < ts]
        seconds_since = None
        last = self.last_ts.get(account)
        if last is not None and 0 <= ts - last <= 86400:
            seconds_since = ts - last
        known_devices = {d for t, d in devices if t < ts}
        is_new = tx.device_id not in known_devices
        countries_24h = {c for t, c in countries if cutoff_24h <= t < ts}
        devices_24h = {d for t, d in devices if cutoff_24h <= t < ts}

        amount_sum_24h = 0.0
        tx_count_24h = 0
        for h in range(hour - 23, hour + 1):
            cnt, sm = buckets.get(h, (0, 0.0))
            tx_count_24h += cnt
            amount_sum_24h += sm

        snap = WindowSnapshot(
            tx_count_1m=sum(1 for t, _, _ in prior_1h if t >= cutoff_1m),
            tx_count_1h=len(prior_1h),
            amount_sum_1h=sum(a for _, _, a in prior_1h),
            amount_sum_24h=amount_sum_24h,
            tx_count_24h=tx_count_24h,
            distinct_countries_24h=len(countries_24h | {tx.country}),
            distinct_devices_24h=len(devices_24h | {tx.device_id}),
            seconds_since_last_tx=seconds_since,
            is_new_device=is_new,
        )

        txs.append((ts, f"{tx_id}:{amount}", amount))
        countries.append((ts, tx.country))
        devices.append((ts, tx.device_id))
        cnt, sm = buckets.get(hour, (0, 0.0))
        buckets[hour] = (cnt + 1, sm + amount)
        self.last_ts[account] = max(ts, self.last_ts.get(account, ts))
        for h in list(buckets):
            if h < hour - 24:
                del buckets[h]
        self.tx[account] = [(t, m, a) for t, m, a in txs if t >= cutoff_1h]
        self.countries[account] = [(t, c) for t, c in countries if t >= cutoff_24h]
        self.devices[account] = [(t, d) for t, d in devices if t >= ts - 30 * 86400]
        return snap


def mcc_risk(mcc: str) -> float:
    return 0.9 if mcc in RISKY_MCC else 0.1


def is_night(ts: datetime) -> bool:
    hour = ts.astimezone(UTC).hour
    return hour < 6 or hour >= 23


def compute_features(tx: TransactionCreated, window: WindowSnapshot) -> FeatureVector:
    avg_24h = window.amount_sum_24h / window.tx_count_24h if window.tx_count_24h > 0 else 0.0
    amount = float(tx.amount)
    ratio = (amount / avg_24h) if avg_24h > 0 else 1.0
    return FeatureVector(
        tx_count_1m=window.tx_count_1m,
        tx_count_1h=window.tx_count_1h,
        amount_sum_1h=window.amount_sum_1h,
        amount_avg_24h=avg_24h,
        amount_ratio_to_avg=ratio,
        distinct_countries_24h=window.distinct_countries_24h,
        distinct_devices_24h=window.distinct_devices_24h,
        seconds_since_last_tx=window.seconds_since_last_tx,
        is_new_device=window.is_new_device,
        is_night=is_night(tx.created_at),
        mcc_risk=mcc_risk(tx.mcc),
        channel=tx.channel.value if hasattr(tx.channel, "value") else str(tx.channel),
    )


def feature_vector_to_array(features: FeatureVector) -> list[float]:
    channel_map = {"card_present": 0.0, "ecom": 1.0, "p2p": 2.0}
    return [
        float(features.tx_count_1m),
        float(features.tx_count_1h),
        features.amount_sum_1h,
        features.amount_avg_24h,
        features.amount_ratio_to_avg,
        float(features.distinct_countries_24h),
        float(features.distinct_devices_24h),
        -1.0 if features.seconds_since_last_tx is None else features.seconds_since_last_tx,
        1.0 if features.is_new_device else 0.0,
        1.0 if features.is_night else 0.0,
        features.mcc_risk,
        channel_map.get(features.channel, 1.0),
    ]


def amount_as_float(value: Decimal | float | str) -> float:
    return float(value)
