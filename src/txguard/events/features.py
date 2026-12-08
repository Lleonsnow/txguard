from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class FeatureVector(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tx_count_1m: int = 0
    tx_count_1h: int = 0
    amount_sum_1h: float = 0.0
    amount_avg_24h: float = 0.0
    amount_ratio_to_avg: float = 0.0
    distinct_countries_24h: int = 0
    distinct_devices_24h: int = 0
    seconds_since_last_tx: float | None = None
    is_new_device: bool = False
    is_night: bool = False
    mcc_risk: float = Field(default=0.0, ge=0.0, le=1.0)
    channel: str = "ecom"
