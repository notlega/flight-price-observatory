"""Walk-forward backtesting, metrics, and baselines for the ML heads.

Time-series discipline: folds split on ``search_date`` — train strictly before
T, test = [T, T+step). T walks forward by ``step_days`` from
``min_date + initial_train_days`` until the test window is empty. Trailing
rows shorter than one step join the last fold.
"""

from collections.abc import Iterator
from typing import Any

import pandas as pd


def walk_forward(
    df: pd.DataFrame,
    initial_train_days: int,
    step_days: int,
) -> Iterator[tuple[pd.DataFrame, pd.DataFrame]]:
    """Yield (train, test) frames.

    Contract: T = min_date + initial_train_days; train = search_date < T;
    test = [T, T + step); T walks forward by step_days; trailing rows shorter
    than one step join the final fold.
    """
    dates = pd.to_datetime(df["search_date"])
    min_date = dates.min()
    max_date = dates.max()
    t = min_date + pd.Timedelta(days=initial_train_days)
    while t <= max_date:
        t_end = t + pd.Timedelta(days=step_days)
        train = df[dates < t]
        test = df[(dates >= t) & (dates < t_end)]
        if test.empty:
            break
        yield train, test
        t = t_end


def level_metrics(y_true: Any, y_pred: Any) -> dict[str, float]:
    """MAE + MAPE (y_true > 0 assumed — fares are)."""

    true = [float(v) for v in y_true]
    pred = [float(v) for v in y_pred]
    n = len(true)
    mae = sum(abs(t - p) for t, p in zip(true, pred, strict=True)) / n
    mape = sum(abs(t - p) / t for t, p in zip(true, pred, strict=True)) / n
    return {"mae": mae, "mape": mape, "n": float(n)}


def drop_confusion(y_true: Any, y_pred: Any) -> dict[str, float]:
    """Confusion counts + precision/recall for the drop classifier."""
    pairs = [(int(t), int(p)) for t, p in zip(y_true, y_pred, strict=True)]
    tp = sum(1 for t, p in pairs if t == 1 and p == 1)
    fp = sum(1 for t, p in pairs if t == 0 and p == 1)
    tn = sum(1 for t, p in pairs if t == 0 and p == 0)
    fn = sum(1 for t, p in pairs if t == 1 and p == 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return {
        "tp": float(tp),
        "fp": float(fp),
        "tn": float(tn),
        "fn": float(fn),
        "precision": precision,
        "recall": recall,
        "n": float(len(pairs)),
    }


def naive_level_predictions(df: pd.DataFrame) -> pd.Series:
    """Baseline A: tomorrow's price = today's price."""
    return df["price_min"]


def naive_drop_predictions(df: pd.DataFrame) -> pd.Series:
    """Baseline B: never predict a drop."""
    return pd.Series(0, index=df.index, dtype="int64")
