"""Prediction path: latest-snapshot features + per-horizon forecasts.

Serving policy (backtest 2026-12-08): the level model beat naive at h=14/30
but not h=7 — h=7 is served by naive passthrough (today's price). Both paths
assemble features through ``forecasting.model.feature_matrix`` (parity rule).
"""

from datetime import date
from typing import Any

import pandas as pd

from forecasting.model import (
    load_model,
    predict_drop,
    predict_level,
)


def latest_snapshots(
    con: Any,
    gold_url: str,
    origin: str,
    destination: str,
) -> pd.DataFrame:
    """Feature-bearing snapshot rows at the newest search date per dep_date."""
    import forecasting.dataset as dataset

    snaps = dataset.load_snapshots(con, gold_url)
    route = snaps[(snaps["origin"] == origin) & (snaps["destination"] == destination)]
    if route.empty:
        return route
    idx = route.groupby("dep_date")["search_date"].transform("max")
    return route[route["search_date"] == idx]


def forecast_for_date(
    con: Any,
    gold_url: str,
    models_dir: str,
    origin: str,
    destination: str,
    dep_date: date,
) -> list[dict[str, Any]]:
    """Forecast rows for one route-date: naive at h=7, model at other horizons."""
    import json
    from pathlib import Path

    meta = json.loads((Path(models_dir) / "metadata.json").read_text())
    horizons = [h for h in meta["horizons"] if h != 7]

    snaps = latest_snapshots(con, gold_url, origin, destination)
    cell = snaps[snaps["dep_date"] == dep_date]
    if cell.empty:
        return []
    row = cell.iloc[-1:]

    model_a = load_model(f"{models_dir}/forecast_a.joblib")
    model_b = load_model(f"{models_dir}/forecast_b.joblib")
    b_row = row.copy()
    b_row["horizon"] = 0  # B trained on horizon-dummy 0 rows
    drop_p = float(predict_drop(model_b, b_row)[0])

    rows: list[dict[str, Any]] = []
    current = float(row["price_min"].iloc[0])
    rows.append(
        {
            "origin": origin,
            "destination": destination,
            "dep_date": dep_date.isoformat(),
            "search_date": str(row["search_date"].iloc[0]),
            "horizon": 7,
            "predicted_min_fare": current,
            "naive_min_fare": current,
            "drop_probability": round(drop_p, 4),
            "source": "naive",
        }
    )
    if horizons:
        X_raw = pd.concat(
            [row.assign(horizon=h) for h in horizons],
            ignore_index=True,
        )
        preds = predict_level(model_a, X_raw)
        for h, pred in zip(horizons, preds, strict=True):
            rows.append(
                {
                    "origin": origin,
                    "destination": destination,
                    "dep_date": dep_date.isoformat(),
                    "search_date": str(row["search_date"].iloc[0]),
                    "horizon": h,
                    "predicted_min_fare": round(float(pred), 2),
                    "naive_min_fare": current,
                    "drop_probability": round(drop_p, 4),
                    "source": "model",
                }
            )
    return rows
