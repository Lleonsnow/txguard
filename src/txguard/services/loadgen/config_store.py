from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

CONFIG_KEY = "loadgen:config"
CONTROL_CHANNEL = "loadgen.control"


@dataclass
class LoadgenConfig:
    rps: float = 100.0
    fraud_rate: float = 0.05
    mode: str = "kafka"
    accounts: int = 100_000

    def to_redis(self) -> dict[str, str]:
        return {
            "rps": str(self.rps),
            "fraud_rate": str(self.fraud_rate),
            "mode": self.mode,
            "accounts": str(self.accounts),
        }

    def to_public(self) -> dict[str, Any]:
        return {
            "rps": self.rps,
            "fraud_rate": self.fraud_rate,
            "mode": self.mode,
            "accounts": self.accounts,
        }

    @classmethod
    def from_mapping(
        cls, data: dict[str, Any], defaults: LoadgenConfig | None = None
    ) -> LoadgenConfig:
        base = defaults or LoadgenConfig()
        mode = str(data.get("mode", base.mode)).lower()
        if mode not in {"http", "kafka"}:
            mode = base.mode
        return cls(
            rps=float(data.get("rps", base.rps)),
            fraud_rate=float(data.get("fraud_rate", base.fraud_rate)),
            mode=mode,
            accounts=int(data.get("accounts", base.accounts)),
        )


async def read_config(redis: Redis, defaults: LoadgenConfig) -> LoadgenConfig:
    raw = await redis.hgetall(CONFIG_KEY)
    if not raw:
        return defaults
    decoded = {str(k): str(v) for k, v in raw.items()}
    return LoadgenConfig.from_mapping(decoded, defaults)


async def write_config(redis: Redis, cfg: LoadgenConfig) -> None:
    mapping = cfg.to_redis()
    await redis.hset(CONFIG_KEY, mapping=mapping)  # type: ignore[arg-type]
    await redis.publish(CONTROL_CHANNEL, json.dumps(cfg.to_public()))
