"""Head A — fare-level regression (HistGradientBoosting) + feature pipeline.

Feature parity rule (plan G5): ``feature_matrix`` is the ONLY place features
are assembled; the dataset builder emits raw columns and the CLI predictor
calls this same function, so train/predict can never drift.
"""

from typing import Any

import joblib  # type: ignore[reportMissingTypeStubs]
import pandas as pd
from sklearn.ensemble import (  # type: ignore[reportMissingTypeStubs]
    HistGradientBoostingClassifier,
    HistGradientBoostingRegressor,
)

SEED = 42

FEATURE_COLS = [
    "lead_days",
    "horizon",
    "price_min",
    "min_fare_so_far",
    "pct_above_floor",
    "slope_7d",
    "days_since_floor",
    "n_fares",
    "n_offers",
    "price_p25",
    "price_p75",
    "dow",
    "month",
    "is_weekend_dep",
    "destination",
]

_CATEGORICAL = ["destination"]


def feature_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """Assemble model features from a level-dataset frame (parity point)."""
    out = pd.DataFrame(index=df.index)
    search = pd.to_datetime(df["search_date"])
    dep = pd.to_datetime(df["dep_date"])
    out["lead_days"] = df["lead_days"].astype(float)
    out["horizon"] = df["horizon"].astype(float)
    out["price_min"] = df["price_min"].astype(float)
    out["min_fare_so_far"] = df["min_fare_so_far"].astype(float)
    out["pct_above_floor"] = df["pct_above_floor"].astype(float)
    out["slope_7d"] = pd.to_numeric(df["slope_7d"], errors="coerce")
    out["days_since_floor"] = pd.to_numeric(df["days_since_floor"], errors="coerce")
    out["n_fares"] = pd.to_numeric(df["n_fares"], errors="coerce")
    out["n_offers"] = pd.to_numeric(df["n_offers"], errors="coerce")
    out["price_p25"] = df["price_p25"].astype(float)
    out["price_p75"] = df["price_p75"].astype(float)
    out["dow"] = search.dt.day_of_week.astype(float)
    out["month"] = search.dt.month.astype(float)
    out["is_weekend_dep"] = (dep.dt.day_of_week >= 5).astype(float)
    out["destination"] = df["destination"].astype("category")
    return out[FEATURE_COLS]


def fit_level_model(train: pd.DataFrame) -> Any:
    """Fit Head A: predict min fare at t+horizon from features at t."""
    X = feature_matrix(train)
    y = train["y_level"].astype(float)
    model = HistGradientBoostingRegressor(
        random_state=SEED,
        categorical_features="from_dtype",
    )
    model.fit(X, y)  # pyright: ignore[reportUnknownMemberType]
    return model


def predict_level(model: Any, df: pd.DataFrame) -> Any:
    """Predict min fares at horizon for frames with feature columns."""
    return model.predict(feature_matrix(df))


def fit_drop_model(train: pd.DataFrame) -> Any:
    """Fit Head B: will a price lower than today's appear after t?"""
    X = feature_matrix(train)
    y = train["y_drop"].astype(int)
    model = HistGradientBoostingClassifier(
        random_state=SEED,
        categorical_features="from_dtype",
    )
    model.fit(X, y)  # pyright: ignore[reportUnknownMemberType]
    return model


def predict_drop(model: Any, df: pd.DataFrame) -> Any:
    """Drop probabilities (P[cheaper price appears after t])."""
    return model.predict_proba(feature_matrix(df))[:, 1]


def save_model(model: Any, path: str) -> None:
    """Persist a fitted model (joblib)."""
    joblib.dump(model, path)  # pyright: ignore[reportUnknownMemberType]


def load_model(path: str) -> Any:
    """Load a fitted model (joblib)."""
    return joblib.load(path)  # pyright: ignore[reportUnknownMemberType]
