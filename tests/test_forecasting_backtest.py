"""Tests for forecasting/backtest.py — walk-forward splits, metrics, baselines."""

from datetime import date, timedelta

import pandas as pd
import pytest


def _day_frame(days: int) -> pd.DataFrame:
    """One row per day: search_date + price_min = day number (1-based)."""
    start = date(2026, 12, 1)
    return pd.DataFrame(
        {
            "search_date": [start + timedelta(days=i) for i in range(days)],
            "price_min": [float(i + 1) for i in range(days)],
            "y_level": [float(i + 2) for i in range(days)],
            "y_drop": [i % 2 for i in range(days)],
        }
    )


def test_walk_forward_boundaries() -> None:
    """Train strictly < T; test = [T, T+step); folds walk T forward."""
    from forecasting.backtest import walk_forward

    df = _day_frame(10)
    folds = list(walk_forward(df, initial_train_days=4, step_days=2))
    assert len(folds) == 3  # T = 4, 6, 8; T=10 would have an empty test
    for train, test in folds:
        assert train["search_date"].max() < test["search_date"].min()
    first_train, first_test = folds[0]
    assert first_train["search_date"].min() == date(2026, 12, 1)
    assert first_train["search_date"].max() == date(2026, 12, 4)  # 4 rows, T = 12-05
    assert first_test["search_date"].min() == date(2026, 12, 5)
    assert first_test["search_date"].max() == date(2026, 12, 6)
    last_test = folds[-1][1]
    assert last_test["search_date"].max() == date(2026, 12, 10)


def test_walk_forward_covers_all() -> None:
    """Every row lands in exactly one test fold; train sets grow."""
    from forecasting.backtest import walk_forward

    df = _day_frame(10)
    folds = list(walk_forward(df, initial_train_days=4, step_days=2))
    test_rows = pd.concat([t for _, t in folds])
    assert len(test_rows) == 6  # days 4..9; day 10 rows (index 9) trail into last fold
    for i in range(len(folds) - 1):
        assert folds[i][0]["search_date"].max() <= folds[i + 1][0]["search_date"].max()


def test_walk_forward_respects_step() -> None:
    """No test fold spans more than step_days."""
    from forecasting.backtest import walk_forward

    df = _day_frame(10)
    for _, test in walk_forward(df, initial_train_days=4, step_days=2):
        span = (test["search_date"].max() - test["search_date"].min()).days + 1
        assert span <= 2


def test_level_metrics() -> None:
    """MAE and MAPE on hand-checked values."""
    from forecasting.backtest import level_metrics

    m = level_metrics(
        y_true=[100.0, 200.0, 200.0],
        y_pred=[110.0, 180.0, 200.0],
    )
    assert m["mae"] == pytest.approx(10.0)
    assert m["mape"] == pytest.approx((0.10 + 0.10 + 0.0) / 3, abs=1e-9)


def test_drop_confusion() -> None:
    """Confusion counts + precision/recall on hand-checked values."""
    from forecasting.backtest import drop_confusion

    m = drop_confusion(y_true=[1, 1, 0, 0], y_pred=[1, 0, 1, 0])
    assert m["tp"] == 1 and m["fp"] == 1 and m["tn"] == 1 and m["fn"] == 1
    assert m["precision"] == pytest.approx(0.5)
    assert m["recall"] == pytest.approx(0.5)


def test_naive_level_baseline() -> None:
    """Naive A: prediction = current price_min."""
    from forecasting.backtest import naive_level_predictions

    df = _day_frame(5)
    preds = naive_level_predictions(df)
    assert list(preds) == list(df["price_min"])


def test_naive_drop_baseline() -> None:
    """Naive B: always predict no-drop."""
    from forecasting.backtest import naive_drop_predictions

    df = _day_frame(5)
    assert list(naive_drop_predictions(df)) == [0, 0, 0, 0, 0]
