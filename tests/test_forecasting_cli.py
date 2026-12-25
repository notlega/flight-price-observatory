"""Tests for forecasting/train + predict — artifacts, CLI schema, parity."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

_FORWARD_COLS = (
    "origin VARCHAR, destination VARCHAR, dep_date DATE, search_date DATE, "
    "price_min DECIMAL(12,2), min_fare_so_far DECIMAL(12,2), n_fares BIGINT"
)
_PROFILE_COLS = (
    "origin VARCHAR, destination VARCHAR, dep_date DATE, search_date DATE, "
    "n_offers BIGINT, n_fares BIGINT, n_runs BIGINT, price_min DECIMAL(12,2), "
    "price_p25 DECIMAL(12,2), price_median DECIMAL(12,2), "
    "price_p75 DECIMAL(12,2), price_max DECIMAL(12,2)"
)


def _write(tmp_path: Path, table: str, columns_sql: str, rows: list[tuple]) -> None:
    table_dir = tmp_path / table
    table_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t ({columns_sql})")
    marks = ", ".join("?" * len(rows[0]))
    con.executemany(f"INSERT INTO t VALUES ({marks})", rows)
    con.execute(
        f"COPY t TO '{(table_dir / 'data.parquet').as_posix()}' "
        "(FORMAT PARQUET, COMPRESSION 'zstd')"
    )
    con.close()


def _fc(dep: str, search: str, price: str) -> tuple:
    return (
        "SIN",
        "KUL",
        date.fromisoformat(dep),
        date.fromisoformat(search),
        Decimal(price),
        Decimal(price),
        30,
    )


def _prof(dep: str, search: str, median: str) -> tuple:
    return (
        "SIN",
        "KUL",
        date.fromisoformat(dep),
        date.fromisoformat(search),
        100,
        50,
        1,
        Decimal("100.00"),
        Decimal("150.00"),
        Decimal(median),
        Decimal("300.00"),
        Decimal("800.00"),
    )


@pytest.fixture
def gold_root(tmp_path: Path) -> str:
    """Two curves: one matured (dep passed), one future dep — both predictable."""
    _write(
        tmp_path,
        "forward_curve",
        _FORWARD_COLS,
        [
            # matured curve, dep 12-06: gentle linear rise 100..122 over 12 days
            _fc("2026-12-06", "2026-11-25", "100.00"),
            _fc("2026-12-06", "2026-11-28", "103.00"),
            _fc("2026-12-06", "2026-12-01", "106.00"),
            _fc("2026-12-06", "2026-12-04", "109.00"),
            _fc("2026-12-06", "2026-12-06", "112.00"),
            # future curve, dep 2027-01-06: searched 11-25..12-06 (latest = 12-06)
            _fc("2027-01-06", "2026-11-25", "150.00"),
            _fc("2027-01-06", "2026-11-28", "152.00"),
            _fc("2027-01-06", "2026-12-01", "154.00"),
            _fc("2027-01-06", "2026-12-04", "156.00"),
            _fc("2027-01-06", "2026-12-06", "158.00"),
        ],
    )
    _write(
        tmp_path,
        "route_daily_profile",
        _PROFILE_COLS,
        [
            _prof("2026-12-06", "2026-11-25", "120.00"),
            _prof("2026-12-06", "2026-11-28", "123.00"),
            _prof("2026-12-06", "2026-12-01", "126.00"),
            _prof("2026-12-06", "2026-12-04", "129.00"),
            _prof("2026-12-06", "2026-12-06", "132.00"),
            _prof("2027-01-06", "2026-11-25", "180.00"),
            _prof("2027-01-06", "2026-11-28", "182.00"),
            _prof("2027-01-06", "2026-12-01", "184.00"),
            _prof("2027-01-06", "2026-12-04", "186.00"),
            _prof("2027-01-06", "2026-12-06", "188.00"),
        ],
    )
    return tmp_path.as_posix()


def test_train_writes_artifacts_and_metadata(gold_root: str, tmp_path: Path) -> None:
    """--train fits both heads on ALL data; artifacts + metadata.json written."""
    from forecasting.train import train_models

    con = duckdb.connect()
    out = tmp_path / "models"
    meta = train_models(con, gold_root, str(out), horizons=[7, 14])
    assert (out / "forecast_a.joblib").exists()
    assert (out / "forecast_b.joblib").exists()
    assert (out / "metadata.json").exists()
    assert meta["horizons"] == [7, 14]
    assert meta["train_end"] == "2026-12-06"
    assert meta["seed"] == 42
    assert "feature_cols" in meta and "destination" in meta["feature_cols"]


def test_predict_output_schema(gold_root: str, tmp_path: Path) -> None:
    """--predict returns per-horizon rows with the documented keys."""
    from forecasting.predict import forecast_for_date
    from forecasting.train import train_models

    con = duckdb.connect()
    out = tmp_path / "models"
    train_models(con, gold_root, str(out), horizons=[7, 14])

    rows = forecast_for_date(
        con,
        gold_root,
        str(out),
        "SIN",
        "KUL",
        date(2027, 1, 6),
    )
    assert rows, "no predictions for a live route-date"
    for r in rows:
        assert set(r) == {
            "origin",
            "destination",
            "dep_date",
            "search_date",
            "horizon",
            "predicted_min_fare",
            "naive_min_fare",
            "drop_probability",
            "source",
        }
        assert r["horizon"] in (7, 14)
        assert r["source"] in ("model", "naive")
    # serving policy: h=7 naive, h=14 model
    by_h = {r["horizon"]: r for r in rows}
    assert by_h[7]["source"] == "naive"
    assert by_h[14]["source"] == "model"


def test_predict_h7_naive_equals_current_price(gold_root: str, tmp_path: Path) -> None:
    """Naive h=7: predicted == current price_min (today's price)."""
    from forecasting.predict import forecast_for_date
    from forecasting.train import train_models

    con = duckdb.connect()
    out = tmp_path / "models"
    train_models(con, gold_root, str(out), horizons=[7])
    rows = forecast_for_date(
        con,
        gold_root,
        str(out),
        "SIN",
        "KUL",
        date(2027, 1, 6),
    )
    h7 = next(r for r in rows if r["horizon"] == 7)
    assert h7["predicted_min_fare"] == pytest.approx(158.0)  # latest price_min


def test_feature_parity_builder_vs_predictor(gold_root: str, tmp_path: Path) -> None:
    """G5: predictor-path features == builder-path features for the same t."""
    import pandas as pd

    from forecasting.dataset import load_snapshots
    from forecasting.model import feature_matrix
    from forecasting.predict import latest_snapshots
    from forecasting.train import train_models

    con = duckdb.connect()
    out = tmp_path / "models"
    train_models(con, gold_root, str(out), horizons=[7])

    latest = latest_snapshots(con, gold_root, "SIN", "KUL")
    full = load_snapshots(con, gold_root)
    for rec in latest.to_dict("records"):
        same_t = full[
            (full["dep_date"] == rec["dep_date"])
            & (full["search_date"] == rec["search_date"])
        ]
        assert len(same_t) == 1
        # both paths assign the horizon dummy before feature assembly
        a = feature_matrix(
            latest[latest["dep_date"] == rec["dep_date"]].assign(horizon=7),
        )
        b = feature_matrix(same_t.assign(horizon=7))
        a = a.reset_index(drop=True)
        b = b.reset_index(drop=True)
        pd.testing.assert_frame_equal(a, b)
