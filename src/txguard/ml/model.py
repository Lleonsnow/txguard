from __future__ import annotations

from pathlib import Path
from typing import Any

import joblib

_MODEL: Any = None
_MODEL_VERSION: str = "unknown"


def load_model(path: str | Path) -> None:
    global _MODEL, _MODEL_VERSION
    model_path = Path(path)
    payload = joblib.load(model_path)
    if isinstance(payload, dict):
        _MODEL = payload["model"]
        _MODEL_VERSION = str(payload.get("version", model_path.stem))
    else:
        _MODEL = payload
        _MODEL_VERSION = model_path.stem


def get_model_version() -> str:
    return _MODEL_VERSION


def score_feature_rows(rows: list[list[float]]) -> list[float]:
    if _MODEL is None:
        raise RuntimeError("model not loaded")
    return [float(s) for s in _MODEL.predict_proba(rows)[:, 1]]
