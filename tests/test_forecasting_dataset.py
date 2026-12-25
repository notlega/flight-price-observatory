"""Tests for forecasting/dataset.py — leak-free dual-target dataset."""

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


def _fc(
    destination: str,
    dep: str,
    search: str,
    price: str,
    floor: str,
) -> tuple:
    """One forward_curve row (origin always SIN)."""
    return (
        "SIN",
        destination,
        date.fromisoformat(dep),
        date.fromisoformat(search),
        Decimal(price),
        Decimal(floor),
        30,
    )


def _prof(
    destination: str,
    dep: str,
    search: str,
    median: str,
) -> tuple:
    """One route_daily_profile row (KPI columns fixed)."""
    return (
        "SIN",
        destination,
        date.fromisoformat(dep),
        date.fromisoformat(search),
        100,
        50,
        1,
        Decimal("100.00"),
        Decimal("200.00"),
        Decimal(median),
        Decimal("400.00"),
        Decimal("900.00"),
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


@pytest.fixture
def gold_root(tmp_path: Path) -> str:
    """One matured curve (KUL-short), one immatured (KUL), one immatured far (BKK)."""
    _write(
        tmp_path,
        "forward_curve",
        _FORWARD_COLS,
        [
            # KUL dep 12-25: curve 12-01..12-11 (floor drops at 12-04, rises after)
            _fc("KUL", "2026-12-25", "2026-12-01", "150.00", "150.00"),
            _fc("KUL", "2026-12-25", "2026-12-04", "120.00", "120.00"),
            _fc("KUL", "2026-12-25", "2026-12-08", "130.00", "120.00"),
            _fc("KUL", "2026-12-25", "2026-12-11", "140.00", "120.00"),
            # KUL-short dep 12-06: searched up to lead 0 -> matured
            _fc("KUL", "2026-12-06", "2026-12-01", "200.00", "200.00"),
            _fc("KUL", "2026-12-06", "2026-12-04", "180.00", "180.00"),
            _fc("KUL", "2026-12-06", "2026-12-06", "150.00", "150.00"),
            # BKK dep 2027-06-01: single far-future search -> immatured
            _fc("BKK", "2027-06-01", "2026-12-01", "300.00", "300.00"),
        ],
    )
    _write(
        tmp_path,
        "route_daily_profile",
        _PROFILE_COLS,
        [
            _prof("KUL", "2026-12-25", "2026-12-04", "300.00"),
            _prof("KUL", "2026-12-25", "2026-12-07", "280.00"),
            _prof("KUL", "2026-12-25", "2026-12-11", "310.00"),
            _prof("KUL", "2026-12-25", "2026-12-14", "320.00"),
            _prof("KUL", "2026-12-06", "2026-12-04", "250.00"),
            _prof("BKK", "2027-06-01", "2026-12-01", "350.00"),
        ],
    )
    return tmp_path.as_posix()


def test_snapshots_shape_and_features(gold_root: str) -> None:
    """Snapshot rows with lead, floor pct, slope, days-since-floor per G3."""
    from forecasting.dataset import load_snapshots

    con = duckdb.connect()
    snaps = load_snapshots(con, gold_root)
    kul = snaps[snaps["dep_date"] == date(2026, 12, 25)].set_index("search_date")

    assert len(snaps) == 8  # 4 + 3 + 1
    r1204 = kul.loc[date(2026, 12, 4)]
    assert r1204["lead_days"] == 21
    assert float(r1204["pct_above_floor"]) == 0.0
    assert float(r1204["slope_7d"]) == -10.0  # (120-150) / 3 days
    assert int(r1204["days_since_floor"]) == 0

    r1208 = kul.loc[date(2026, 12, 8)]
    assert float(r1208["pct_above_floor"]) == pytest.approx(10 / 120)
    assert int(r1208["days_since_floor"]) == 4
    assert float(r1208["slope_7d"]) == 2.5  # (130-120) / 4 days

    r1201 = kul.loc[date(2026, 12, 1)]
    assert r1201["lead_days"] == 24
    # NULL slope (no prior row): NaN fails its own equality check
    assert r1201["slope_7d"] != r1201["slope_7d"]


def test_level_labels_tolerance(gold_root: str) -> None:
    """A labels (min-fare): exact hit, near hit within ±3d, miss dropped.

    Forward rows KUL-25: 12-01=150, 12-04=120, 12-08=130, 12-11=140.
    The snapshot's own row is excluded as a label candidate.
    """
    from forecasting.dataset import build_level_dataset

    con = duckdb.connect()
    ds, _dropped = build_level_dataset(con, gold_root, horizons=[3, 10])
    kul3 = ds[(ds["dep_date"] == date(2026, 12, 25)) & (ds["horizon"] == 3)]
    by3 = kul3.set_index("search_date")["y_level"]

    # t=12-04 h=3 -> target 12-07: nearest non-self 12-08 (1d) -> 130
    assert by3[date(2026, 12, 4)] == 130.0
    # t=12-08 h=3 -> target 12-11: exact hit -> 140
    assert by3[date(2026, 12, 8)] == 140.0

    kul10 = ds[(ds["dep_date"] == date(2026, 12, 25)) & (ds["horizon"] == 10)]
    by10 = kul10.set_index("search_date")["y_level"]
    # t=12-04 h=10 -> target 12-14: nearest 12-11 (3d) -> 140
    assert by10[date(2026, 12, 4)] == 140.0
    # t=12-08 h=10 -> target 12-18: nearest 12-11 (7d) > 3 -> dropped
    assert date(2026, 12, 8) not in by10
    # t=12-11 h=3 -> target 12-14: nearest non-self 12-08 (6d) > 3 -> dropped
    assert date(2026, 12, 11) not in by3


def test_level_dataset_long_format_and_drops(gold_root: str) -> None:
    """One row per (t, horizon); dropped rows counted, not silent."""
    from forecasting.dataset import build_level_dataset

    con = duckdb.connect()
    ds, dropped = build_level_dataset(con, gold_root, horizons=[3, 10])
    assert set(ds["horizon"]) == {3, 10}
    assert dropped >= 1  # the 4d-away miss is counted
    assert (ds["y_level"] > 0).all()


def test_drop_labels_maturity(gold_root: str) -> None:
    """B labels: post-t min < current price, matured curves only.

    KUL-short (dep 12-06, matured): 12-01=200, 12-04=180, 12-06=150.
      t=12-01: post-t min 150 < 200 -> y=1
      t=12-04: post-t min 150 < 180 -> y=1
      t=12-06: no post-t rows -> dropped (unknowable), not y=0
    """
    from forecasting.dataset import build_drop_dataset

    con = duckdb.connect()
    ds = build_drop_dataset(con, gold_root, drop_threshold=0.0)
    # KUL dep 12-25: immatured -> absent
    assert (ds["dep_date"] == date(2026, 12, 25)).sum() == 0
    d6 = ds[ds["dep_date"] == date(2026, 12, 6)].set_index("search_date")["y_drop"]
    assert d6[date(2026, 12, 1)] == 1
    assert d6[date(2026, 12, 4)] == 1
    assert date(2026, 12, 6) not in d6  # no post-t observations -> unknowable
    # BKK: immatured -> absent
    assert (ds["destination"] == "BKK").sum() == 0


def test_drop_threshold_respected(gold_root: str) -> None:
    """threshold=0.5: only drops deeper than 50% count as y=1."""
    from forecasting.dataset import build_drop_dataset

    con = duckdb.connect()
    ds = build_drop_dataset(con, gold_root, drop_threshold=0.5)
    d6 = ds[ds["dep_date"] == date(2026, 12, 6)].set_index("search_date")["y_drop"]
    # t=12-01: 150 < 200*0.5=100? no -> 0; t=12-04: 150 < 180*0.5=90? no -> 0
    assert (d6 == 0).all()


def test_leakage_audit(gold_root: str) -> None:
    """Features recomputed from data truncated at t match the row at t."""
    from forecasting.dataset import load_snapshots

    con = duckdb.connect()
    full = load_snapshots(con, gold_root)
    t = date(2026, 12, 8)
    truncated = load_snapshots(con, gold_root, data_end=t)

    cols = [
        "origin",
        "destination",
        "dep_date",
        "price_min",
        "min_fare_so_far",
        "pct_above_floor",
        "slope_7d",
        "days_since_floor",
    ]
    base = full[full["search_date"] == t][cols].reset_index(drop=True)
    recut = truncated[truncated["search_date"] == t][cols].reset_index(drop=True)
    base["search_date"] = t
    recut["search_date"] = t
    import pandas as pd

    pd.testing.assert_frame_equal(base, recut)
