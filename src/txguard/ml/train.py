from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import joblib
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split

from txguard.domain.features import InMemoryWindows, compute_features, feature_vector_to_array
from txguard.domain.synthetic import generate_dataset


def train(
    *,
    n: int = 8000,
    fraud_rate: float = 0.18,
    seed: int = 42,
    models_dir: Path | None = None,
) -> dict[str, float | int | str]:
    models_dir = models_dir or Path("models")
    models_dir.mkdir(parents=True, exist_ok=True)

    dataset = generate_dataset(n=n, fraud_rate=fraud_rate, seed=seed)
    # process in time order for realistic windows
    dataset_sorted = sorted(dataset, key=lambda r: r.transaction.created_at)
    windows = InMemoryWindows()
    x_rows: list[list[float]] = []
    y_rows: list[int] = []
    for row in dataset_sorted:
        snap = windows.snapshot_and_update(row.transaction)
        features = compute_features(row.transaction, snap)
        x_rows.append(feature_vector_to_array(features))
        y_rows.append(1 if row.is_fraud else 0)

    x_train, x_test, y_train, y_test = train_test_split(
        x_rows,
        y_rows,
        test_size=0.25,
        random_state=seed,
        stratify=y_rows,
    )
    model = HistGradientBoostingClassifier(
        max_depth=6,
        learning_rate=0.08,
        max_iter=200,
        random_state=seed,
    )
    model.fit(x_train, y_train)
    proba = model.predict_proba(x_test)[:, 1]
    roc = float(roc_auc_score(y_test, proba))
    pr = float(average_precision_score(y_test, proba))

    version = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    model_path = models_dir / f"model-{version}.joblib"
    latest_path = models_dir / "model-latest.joblib"
    payload = {"model": model, "version": version}
    joblib.dump(payload, model_path)
    joblib.dump(payload, latest_path)
    metrics: dict[str, float | int | str] = {
        "roc_auc": roc,
        "pr_auc": pr,
        "version": version,
        "n": n,
    }
    (models_dir / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    return metrics


def main() -> None:
    from txguard.common.logging import get_logger, setup_logging

    setup_logging("train", "INFO")
    log = get_logger(__name__)
    metrics = train()
    log.info("train_complete", **metrics)


if __name__ == "__main__":
    main()
