"""Production training: fit both heads on ALL data, write artifacts (G4).

Backtest folds are for evaluation; the shipped models retrain on everything
available. Artifacts land in ``storage/models/`` (gitignored):
``forecast_a.joblib``, ``forecast_b.joblib``, ``metadata.json``.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from forecasting.dataset import build_drop_dataset, build_level_dataset, load_snapshots
from forecasting.model import (
    FEATURE_COLS,
    SEED,
    fit_drop_model,
    fit_level_model,
    save_model,
)


def train_models(
    con: Any,
    gold_url: str,
    out_dir: str,
    horizons: list[int],
) -> dict[str, Any]:
    """Fit A + B on all data; write artifacts + metadata. Returns metadata."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    level, _dropped = build_level_dataset(con, gold_url, horizons=horizons)
    model_a = fit_level_model(level)
    save_model(model_a, str(out / "forecast_a.joblib"))

    drop = build_drop_dataset(con, gold_url, drop_threshold=0.0)
    model_b = fit_drop_model(drop)
    save_model(model_b, str(out / "forecast_b.joblib"))

    train_end = load_snapshots(con, gold_url)["search_date"].max()
    meta = {
        "trained_at": datetime.now(UTC).isoformat(),
        "train_end": str(train_end),
        "horizons": horizons,
        "feature_cols": FEATURE_COLS,
        "seed": SEED,
        "level_rows": len(level),
        "drop_rows": len(drop),
        "serving_policy": {
            "h7": "naive (model did not beat naive at h=7 in backtest)",
            "h14": "model",
            "h30": "model",
        },
    }
    (out / "metadata.json").write_text(json.dumps(meta, indent=2))
    return meta
