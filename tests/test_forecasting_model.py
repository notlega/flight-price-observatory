"""Tests for forecasting/model.py — Head A regression."""

from datetime import date

import pandas as pd
import pytest


def _level_frame(rows: int = 60) -> pd.DataFrame:
    """Tiny level dataset with a learnable pattern + realistic nulls."""
    recs = []
    for i in range(rows):
        recs.append({
            "origin": "SIN",
            "destination": "KUL" if i % 2 == 0 else "BKK",
            "dep_date": date(2026, 12, 25),
            "search_date": date(2026, 11, 1) + pd.Timedelta(days=i),
            "lead_days": 60 - i,
            "horizon": 7,
            "price_min": 100.0 + i * 0.5,
            "min_fare_so_far": 100.0,
            "pct_above_floor": (i * 0.5) / 100.0,
            "slope_7d": 0.5 if i else None,
            "days_since_floor": i,
            "n_fares": 50,
            "n_offers": 80,
            "price_p25": 150.0,
            "price_p75": 300.0,
            "y_level": 100.0 + i * 0.6,
        })
    return pd.DataFrame(recs)


def test_feature_matrix_columns_and_encoding() -> None:
    """Matrix has base + derived calendar features; destination is categorical."""
    from forecasting.model import FEATURE_COLS, feature_matrix

    df = _level_frame()
    X = feature_matrix(df)
    assert list(X.columns) == FEATURE_COLS
    for col in ("dow", "month", "is_weekend_dep"):
        assert col in FEATURE_COLS
    assert X["destination"].dtype == "category"
    assert len(X) == len(df)


def test_fit_predict_deterministic_and_shaped() -> None:
    """Same data + seed -> identical predictions; output length matches."""
    from forecasting.model import fit_level_model, predict_level

    df = _level_frame()
    train, test = df.iloc[:40], df.iloc[40:]
    m1 = fit_level_model(train)
    m2 = fit_level_model(train)
    p1 = predict_level(m1, test)
    p2 = predict_level(m2, test)
    assert len(p1) == len(test)
    assert list(p1) == list(p2)


def test_save_load_roundtrip(tmp_path: pytest.TempPathFactory) -> None:
    """Loaded model reproduces the fitted model's predictions exactly."""
    from forecasting.model import fit_level_model, predict_level, save_model, load_model

    df = _level_frame()
    train, test = df.iloc[:40], df.iloc[40:]
    model = fit_level_model(train)
    path = tmp_path / "m.joblib"  # type: ignore[operator]
    save_model(model, str(path))
    loaded = load_model(str(path))
    assert list(predict_level(model, test)) == list(predict_level(loaded, test))
