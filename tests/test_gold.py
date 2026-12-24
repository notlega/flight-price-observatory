"""Tests for collector/gold.py — gold base view over silver Parquet."""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

_VIEW_COLUMNS = (
    "origin",
    "destination",
    "dep_date",
    "return_date",
    "direction",
    "fare_type",
    "searched_at",
    "price",
    "currency",
    "duration_minutes",
    "stops",
    "airline",
    "booking_token",
    "run_ts",
    "lead_days",
    "itinerary_id",
    "era",
)


def _row(
    origin: str = "SIN",
    destination: str = "KUL",
    price: str | None = "100.00",
    price_present: bool = True,
    currency: str = "SGD",
    direction: str = "OUTBOUND",
    return_date: str | None = None,
    run_ts: str = "20260820_040000",
    itinerary_id: str = "A",
    dep_date: str = "2026-08-25",
    searched: str = "2026-08-20 04:00:00",
    airline: str = "SQ",
    stops: int = 0,
    lead_days: int = 5,
) -> tuple:
    """Build one silver-shaped row with explicit defaults."""
    return (
        origin,
        destination,
        dep_date,
        return_date,
        direction,
        searched,
        Decimal(price) if price is not None else None,
        price_present,
        currency,
        300,
        stops,
        airline,
        "tok",
        run_ts,
        lead_days,
        itinerary_id,
    )


@pytest.fixture
def silver_parquet(tmp_path: Path) -> str:
    """Write a small silver-shaped Parquet file covering every golden rule."""
    path = tmp_path / "silver.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # kept: priced SGD outbound one-way
        _row(),
        # exact (run_ts, itinerary_id) duplicate of row 1 → dedup guard drops
        _row(),
        # excluded: non-SGD currency
        _row(price="50.00", currency="USD", itinerary_id="C"),
        # excluded: unpriced offer
        _row(price=None, price_present=False, itinerary_id="D"),
        # kept: RETURN direction (X→SIN)
        _row(
            origin="KUL",
            destination="SIN",
            price="200.00",
            direction="RETURN",
            itinerary_id="E",
        ),
        # kept: ROUND_TRIP direction with return_date → fare_type round_trip
        _row(
            price="300.00",
            direction="ROUND_TRIP",
            return_date="2026-08-30",
            itinerary_id="F",
        ),
        # kept: backfill era (run_ts before scheduled start)
        _row(price="150.00", run_ts="20260712_000000", itinerary_id="G"),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _base_rows(source: str, columns: str = "*") -> list[tuple]:
    """Create the base view over a source glob and return its rows."""
    from collector.gold import base_view_sql

    con = duckdb.connect()
    con.execute(base_view_sql(source))
    return con.execute(f"SELECT {columns} FROM gold_base").fetchall()


def test_base_view_columns(silver_parquet: str) -> None:
    """View exposes exactly the base-view contract columns (no flight_type)."""
    from collector.gold import base_view_sql

    con = duckdb.connect()
    con.execute(base_view_sql(silver_parquet))
    cols = [r[0] for r in con.execute("DESCRIBE gold_base").fetchall()]
    assert tuple(cols) == _VIEW_COLUMNS


def test_base_view_excludes_unpriced(silver_parquet: str) -> None:
    """price_present=false rows never reach gold; every kept row has a price."""
    rows = _base_rows(silver_parquet, "price")
    assert rows and all(r[0] is not None for r in rows)
    assert len(rows) == 4  # 7 planted - USD row - unpriced row - dedup of A


def test_base_view_filters_currency(silver_parquet: str) -> None:
    """Only SGD fares survive the currency filter."""
    rows = _base_rows(silver_parquet, "currency")
    assert rows and all(r[0] == "SGD" for r in rows)


def test_base_view_dedups_run_itinerary(silver_parquet: str) -> None:
    """(run_ts, itinerary_id) is unique in the view — guard against dupes."""
    rows = _base_rows(silver_parquet, "run_ts, itinerary_id")
    pairs = [(r[0], r[1]) for r in rows]
    assert len(pairs) == len(set(pairs))


def test_base_view_derives_fare_type(silver_parquet: str) -> None:
    """fare_type comes from return_date, never flight_type."""
    rows = dict(_base_rows(silver_parquet, "itinerary_id, fare_type"))
    assert rows == {
        "A": "one_way",
        "E": "one_way",
        "F": "round_trip",
        "G": "one_way",
    }


def test_base_view_era_flag(silver_parquet: str) -> None:
    """Era is backfill before the scheduled start, scheduled after."""
    rows = dict(_base_rows(silver_parquet, "itinerary_id, era"))
    assert rows["G"] == "backfill"
    assert rows["A"] == "scheduled"


def test_base_view_keeps_direction_split(silver_parquet: str) -> None:
    """OUTBOUND and RETURN rows both survive; directions stay intact."""
    rows = dict(_base_rows(silver_parquet, "itinerary_id, direction"))
    assert rows["A"] == "OUTBOUND"
    assert rows["E"] == "RETURN"
    assert rows["F"] == "ROUND_TRIP"


# --- route_daily_profile (ADR-0007 deliverable 1) ---

from datetime import date  # noqa: E402


@pytest.fixture
def profile_parquet(tmp_path: Path) -> str:
    """Silver fixture with known values for exact profile assertions."""
    path = tmp_path / "profile.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # day 1 cell SIN->KUL 2026-08-25: two priced fares (100, 150) + noise
        _row(),
        _row(),  # duplicate (run_ts, itinerary_id) -> deduped
        _row(price="50.00", currency="USD", itinerary_id="C"),  # offer, not fare
        _row(price=None, price_present=False, itinerary_id="D"),  # offer, not fare
        _row(price="150.00", run_ts="20260712_000000", itinerary_id="G"),
        # RETURN + ROUND_TRIP directions must not enter the profile
        _row(
            origin="KUL",
            destination="SIN",
            price="200.00",
            direction="RETURN",
            itinerary_id="E",
        ),
        _row(
            price="300.00",
            direction="ROUND_TRIP",
            return_date="2026-08-30",
            itinerary_id="F",
        ),
        # day 2: separate search_date -> separate profile row
        _row(
            price="120.00",
            run_ts="20260821_040000",
            searched="2026-08-21 04:00:00",
            itinerary_id="H",
        ),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _profile_rows(source: str, columns: str = "*") -> list[tuple]:
    from collector.gold import base_view_sql, route_daily_profile_sql

    con = duckdb.connect()
    con.execute(base_view_sql(source))
    return con.execute(
        f"SELECT {columns} FROM ({route_daily_profile_sql(source)})"
    ).fetchall()


def test_route_daily_profile_exact_values(profile_parquet: str) -> None:
    """Day-1 cell: exact offer/fare/run counts and percentiles from known fares."""
    rows = _profile_rows(
        profile_parquet,
        columns="""origin, destination, dep_date,
        search_date, n_offers, n_fares, n_runs, price_min, price_p25,
        price_median, price_p75, price_max""",
    )
    day1 = [r for r in rows if r[3].isoformat() == "2026-08-20"]
    assert day1 == [
        (
            "SIN",
            "KUL",
            date(2026, 8, 25),
            date(2026, 8, 20),
            5,  # offers: A + dupA + USD C + unpriced D + G
            2,  # fares: A (100) + G (150)
            2,  # runs: 20260820 + 20260712
            Decimal("100.00"),
            Decimal("112.50"),
            Decimal("125.00"),
            Decimal("137.50"),
            Decimal("150.00"),
        )
    ]


def test_route_daily_profile_splits_by_search_date(profile_parquet: str) -> None:
    """Day 2 is its own cell with its own stats."""
    rows = _profile_rows(
        profile_parquet,
        columns="""origin, destination, dep_date,
        search_date, n_fares, price_median""",
    )
    day2 = [r for r in rows if r[3].isoformat() == "2026-08-21"]
    assert day2 == [
        (
            "SIN",
            "KUL",
            date(2026, 8, 25),
            date(2026, 8, 21),
            1,
            Decimal("120.00"),
        )
    ]


def test_route_daily_profile_excludes_return_and_roundtrip(
    profile_parquet: str,
) -> None:
    """Only OUTBOUND rows are profiled; no KUL->SIN or round-trip cells."""
    rows = _profile_rows(profile_parquet, columns="origin, destination")
    assert set(rows) == {("SIN", "KUL")}


# --- airline_share + stops_distribution (ADR-0007 deliverable 1, side tables) ---


@pytest.fixture
def share_parquet(tmp_path: Path) -> str:
    """Fixture with mixed airlines and stop counts for share assertions."""
    path = tmp_path / "share.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # day-1 cell SIN->KUL: 4 priced fares - SQ x3 (stops 0,0,1), AK x1 (stops 1)
        _row(itinerary_id="A"),
        _row(price="150.00", run_ts="20260712_000000", itinerary_id="G"),
        _row(price="120.00", airline="SQ", stops=1, itinerary_id="J"),
        _row(price="180.00", airline="AK", stops=1, itinerary_id="K"),
        # day-2 cell: single AK fare with 2 stops
        _row(
            price="120.00",
            airline="AK",
            stops=2,
            run_ts="20260821_040000",
            searched="2026-08-21 04:00:00",
            itinerary_id="H",
        ),
        # excluded directions with their own airlines - must not appear
        _row(
            origin="KUL",
            destination="SIN",
            price="200.00",
            direction="RETURN",
            airline="XX",
            itinerary_id="E",
        ),
        _row(
            price="300.00",
            direction="ROUND_TRIP",
            return_date="2026-08-30",
            airline="YY",
            stops=9,
            itinerary_id="F",
        ),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _side_rows(source: str, builder: str, columns: str) -> list[tuple]:
    from collector.gold import airline_share_sql, base_view_sql, stops_distribution_sql

    builders = {
        "airline_share_sql": airline_share_sql,
        "stops_distribution_sql": stops_distribution_sql,
    }
    con = duckdb.connect()
    con.execute(base_view_sql(source))
    sql = builders[builder]()
    return con.execute(f"SELECT {columns} FROM ({sql})").fetchall()


def test_airline_share_counts_and_shares(share_parquet: str) -> None:
    """Day-1: SQ 3/4 = 0.75, AK 1/4 = 0.25, OUTBOUND fares only."""
    rows = _side_rows(
        share_parquet, "airline_share_sql", "search_date, airline, n_flights, share"
    )
    day1 = sorted(r for r in rows if r[0].isoformat() == "2026-08-20")
    assert day1 == [
        (date(2026, 8, 20), "AK", 1, 0.25),
        (date(2026, 8, 20), "SQ", 3, 0.75),
    ]


def test_airline_share_single_airline_day(share_parquet: str) -> None:
    """Day-2: one AK fare -> share 1.0."""
    rows = _side_rows(
        share_parquet, "airline_share_sql", "search_date, airline, n_flights, share"
    )
    day2 = [r for r in rows if r[0].isoformat() == "2026-08-21"]
    assert day2 == [(date(2026, 8, 21), "AK", 1, 1.0)]


def test_stops_distribution(share_parquet: str) -> None:
    """Day-1: stops 0 and 1 at 0.5 each; day-2: stops 2 at 1.0."""
    rows = _side_rows(
        share_parquet, "stops_distribution_sql", "search_date, stops, n_flights, share"
    )
    day1 = sorted(r for r in rows if r[0].isoformat() == "2026-08-20")
    assert day1 == [
        (date(2026, 8, 20), 0, 2, 0.5),
        (date(2026, 8, 20), 1, 2, 0.5),
    ]
    day2 = [r for r in rows if r[0].isoformat() == "2026-08-21"]
    assert day2 == [(date(2026, 8, 21), 2, 1, 1.0)]


def test_side_tables_excluded_directions(share_parquet: str) -> None:
    """RETURN/ROUND_TRIP rows never leak into either side table."""
    checks = {
        "airline_share_sql": ("airline", {"XX", "YY"}),
        "stops_distribution_sql": ("stops", {9}),
    }
    for builder, (dim, forbidden) in checks.items():
        values = {r[0] for r in _side_rows(share_parquet, builder, dim)}
        assert not values & forbidden


# --- lead_time_curve (ADR-0007 deliverable 2) ---


@pytest.fixture
def lead_parquet(tmp_path: Path) -> str:
    """Fixture with four runs of distinct coverage families and prices."""
    path = tmp_path / "lead.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # R1 'full' (max lead 150): buckets 0, 1 (two fares), 21
        _row(price="100.00", run_ts="20260901_040000", lead_days=3, itinerary_id="A"),
        _row(price="200.00", run_ts="20260901_040000", lead_days=10, itinerary_id="B"),
        _row(price="250.00", run_ts="20260901_040000", lead_days=13, itinerary_id="B2"),
        _row(price="300.00", run_ts="20260901_040000", lead_days=150, itinerary_id="C"),
        # R1 round-trip fare, same lead band as B/B2 but split by fare_type
        _row(
            price="350.00",
            run_ts="20260901_040000",
            lead_days=10,
            direction="ROUND_TRIP",
            return_date="2026-09-11",
            itinerary_id="B3",
        ),
        # R2 'w90' (max lead 80)
        _row(price="400.00", run_ts="20260902_040000", lead_days=3, itinerary_id="D"),
        _row(price="410.00", run_ts="20260902_040000", lead_days=80, itinerary_id="D2"),
        # R3 'w60' (max lead 40)
        _row(price="500.00", run_ts="20260903_040000", lead_days=40, itinerary_id="E"),
        # R4 'w30' (max lead 3)
        _row(price="600.00", run_ts="20260904_040000", lead_days=3, itinerary_id="F"),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _lead_rows(source: str, columns: str = "*") -> list[tuple]:
    from collector.gold import base_view_sql, lead_time_curve_sql

    con = duckdb.connect()
    con.execute(base_view_sql(source))
    return con.execute(
        f"SELECT {columns} FROM ({lead_time_curve_sql(source)})"
    ).fetchall()


def test_lead_curve_families_derived_from_coverage(lead_parquet: str) -> None:
    """Each run lands in its coverage family; bucket-0 medians never pool."""
    rows = _lead_rows(
        lead_parquet, columns="family, fare_type, lead_bucket, price_median"
    )
    by_key = {(r[0], r[1], r[2]): r[3] for r in rows}
    assert by_key[("full", "one_way", 0)] == Decimal("100.00")
    assert by_key[("w90", "one_way", 0)] == Decimal("400.00")
    assert by_key[("w60", "one_way", 5)] == Decimal("500.00")
    assert by_key[("w30", "one_way", 0)] == Decimal("600.00")


def test_lead_curve_buckets_split_by_search_date_band(lead_parquet: str) -> None:
    """lead 3 -> bucket 0; leads 10+13 -> bucket 1 median 225; lead 150 -> bucket 21."""
    rows = _lead_rows(
        lead_parquet, columns="family, fare_type, lead_bucket, price_median"
    )
    by_key = {(r[0], r[1], r[2]): r[3] for r in rows}
    assert by_key[("full", "one_way", 1)] == Decimal("225.00")
    assert by_key[("full", "one_way", 21)] == Decimal("300.00")


def test_lead_curve_splits_fare_type(lead_parquet: str) -> None:
    """Round-trip fare sits in its own row: full/round_trip/bucket 1 -> 350."""
    rows = _lead_rows(
        lead_parquet, columns="family, fare_type, lead_bucket, price_median"
    )
    assert rows and ("full", "round_trip", 1) in {(r[0], r[1], r[2]) for r in rows}
    by_key = {(r[0], r[1], r[2]): r[3] for r in rows}
    assert by_key[("full", "round_trip", 1)] == Decimal("350.00")


def test_lead_curve_support_counts(lead_parquet: str) -> None:
    """n_fares and n_runs reflect contributing data per curve point."""
    rows = _lead_rows(
        lead_parquet, columns="family, fare_type, lead_bucket, n_fares, n_runs"
    )
    by_key = {(r[0], r[1], r[2]): (r[3], r[4]) for r in rows}
    assert by_key[("full", "one_way", 1)] == (2, 1)
    assert by_key[("full", "one_way", 0)] == (1, 1)


# --- forward_curve (ADR-0007 deliverable 3) ---


@pytest.fixture
def forward_parquet(tmp_path: Path) -> str:
    """Fixture with a 3-day fare path (drop then rise) and a second dep date."""
    path = tmp_path / "forward.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # cell SIN->KUL dep 2026-08-25: daily mins 150 -> 120 -> 180 (rises)
        _row(
            price="150.00",
            run_ts="20260820_040000",
            searched="2026-08-20 04:00:00",
            itinerary_id="A",
        ),
        _row(
            price="120.00",
            run_ts="20260821_040000",
            searched="2026-08-21 04:00:00",
            itinerary_id="B",
        ),
        _row(
            price="180.00",
            run_ts="20260822_040000",
            searched="2026-08-22 04:00:00",
            itinerary_id="C",
        ),
        # cell SIN->KUL dep 2026-08-30: independent running min
        _row(
            price="90.00",
            run_ts="20260820_040000",
            dep_date="2026-08-30",
            searched="2026-08-20 04:00:00",
            itinerary_id="D",
        ),
        _row(
            price="95.00",
            run_ts="20260821_040000",
            dep_date="2026-08-30",
            searched="2026-08-21 04:00:00",
            itinerary_id="E",
        ),
        # ROUND_TRIP must be excluded
        _row(
            price="300.00",
            run_ts="20260821_040000",
            searched="2026-08-21 04:00:00",
            direction="ROUND_TRIP",
            return_date="2026-08-31",
            itinerary_id="F",
        ),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _forward_rows(source: str, columns: str = "*") -> list[tuple]:
    from collector.gold import base_view_sql, forward_curve_sql

    con = duckdb.connect()
    con.execute(base_view_sql(source))
    return con.execute(f"SELECT {columns} FROM ({forward_curve_sql()})").fetchall()


def test_forward_curve_running_min(forward_parquet: str) -> None:
    """Daily mins 150/120/180 -> running min 150/120/120 (stays at floor)."""
    rows = _forward_rows(
        forward_parquet,
        columns="dep_date, search_date, price_min, min_fare_so_far, n_fares",
    )
    cell = sorted(r for r in rows if r[0].isoformat() == "2026-08-25")
    assert cell == [
        (date(2026, 8, 25), date(2026, 8, 20), Decimal("150.00"), Decimal("150.00"), 1),
        (date(2026, 8, 25), date(2026, 8, 21), Decimal("120.00"), Decimal("120.00"), 1),
        (date(2026, 8, 25), date(2026, 8, 22), Decimal("180.00"), Decimal("120.00"), 1),
    ]


def test_forward_curve_partitioned_by_dep_date(forward_parquet: str) -> None:
    """Second dep date runs its own curve: 90/95 -> running min 90/90."""
    rows = _forward_rows(
        forward_parquet,
        columns="dep_date, search_date, price_min, min_fare_so_far",
    )
    cell = sorted(r for r in rows if r[0].isoformat() == "2026-08-30")
    assert cell == [
        (date(2026, 8, 30), date(2026, 8, 20), Decimal("90.00"), Decimal("90.00")),
        (date(2026, 8, 30), date(2026, 8, 21), Decimal("95.00"), Decimal("90.00")),
    ]


def test_forward_curve_excludes_roundtrip(forward_parquet: str) -> None:
    """No round-trip fares in the curve."""
    rows = _forward_rows(forward_parquet, columns="origin, destination, dep_date")
    assert all(
        r[2].isoformat() == "2026-08-25" or r[2].isoformat() == "2026-08-30"
        for r in rows
    )
    assert len(rows) == 5  # 3 + 2 daily cells, round-trip dropped


# --- price_spike_warning (ADR-0007 deliverable 4) ---


@pytest.fixture
def spike_parquet(tmp_path: Path) -> str:
    """Fixture: one spiked cell, one stable cell, one no-baseline, one thin."""
    path = tmp_path / "spike.parquet"
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE t (
            origin VARCHAR, destination VARCHAR, dep_date DATE,
            return_date DATE, direction VARCHAR, searched_at TIMESTAMP,
            price DECIMAL(12, 2), price_present BOOLEAN, currency VARCHAR,
            duration_minutes INT, stops INT, airline VARCHAR,
            booking_token VARCHAR, run_ts VARCHAR, lead_days INT,
            itinerary_id VARCHAR
        )
        """
    )
    rows = [
        # A: dep Sat 2026-09-05 (week Mon 08-31). Baseline 3 fares [90,100,110]
        # -> median 100; eval-day fare 200 -> +100% -> flagged True.
        _row(
            price="90.00",
            run_ts="20260820_040000",
            dep_date="2026-09-01",
            searched="2026-08-20 04:00:00",
            itinerary_id="A0",
        ),
        _row(
            price="100.00",
            run_ts="20260820_040000",
            dep_date="2026-09-05",
            searched="2026-08-20 04:00:00",
            itinerary_id="A1",
        ),
        _row(
            price="110.00",
            run_ts="20260820_040000",
            dep_date="2026-09-05",
            searched="2026-08-20 04:00:00",
            itinerary_id="A2",
        ),
        _row(
            price="200.00",
            run_ts="20260822_040000",
            dep_date="2026-09-05",
            searched="2026-08-22 04:00:00",
            itinerary_id="A3",
        ),
        # B: dep Fri 2026-09-11 (week Mon 09-07, isolated from A's week).
        # Baseline [100,100] median 100; eval 102 -> +2% -> flagged False.
        _row(
            price="100.00",
            run_ts="20260820_040000",
            dep_date="2026-09-11",
            searched="2026-08-20 04:00:00",
            itinerary_id="B1",
        ),
        _row(
            price="100.00",
            run_ts="20260820_040000",
            dep_date="2026-09-11",
            searched="2026-08-20 04:00:00",
            itinerary_id="B2",
        ),
        _row(
            price="102.00",
            run_ts="20260822_040000",
            dep_date="2026-09-11",
            searched="2026-08-22 04:00:00",
            itinerary_id="B3",
        ),
        # C: dep 2026-09-18, eval day only -> no baseline -> flagged NULL.
        _row(
            price="150.00",
            run_ts="20260822_040000",
            dep_date="2026-09-18",
            searched="2026-08-22 04:00:00",
            itinerary_id="C1",
        ),
        # D: dep 2026-09-25, single baseline fare (thin) -> flagged NULL,
        # pct still reported.
        _row(
            price="99.00",
            run_ts="20260820_040000",
            dep_date="2026-09-24",
            searched="2026-08-20 04:00:00",
            itinerary_id="D1",
        ),
        _row(
            price="150.00",
            run_ts="20260822_040000",
            dep_date="2026-09-25",
            searched="2026-08-22 04:00:00",
            itinerary_id="D2",
        ),
    ]
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION 'zstd')")
    con.close()
    return path.as_posix()


def _spike_rows(source: str) -> list[tuple]:
    from collector.gold import base_view_sql, spike_warning_sql

    con = duckdb.connect()
    con.execute(base_view_sql(source))
    sql = spike_warning_sql(
        threshold_pct=25.0, min_current_fares=1, min_baseline_fares=2
    )
    return con.execute(f"SELECT * FROM ({sql})").fetchall()


def test_spike_flagged_when_above_threshold(spike_parquet: str) -> None:
    """Cell A: baseline median 100 vs current 200 -> +100% -> flagged True."""
    rows = [r for r in _spike_rows(spike_parquet) if r[2].isoformat() == "2026-09-05"]
    assert len(rows) == 1
    _, _, _, current, _, baseline, _, pct, flagged = rows[0]
    assert current == 200.0
    assert baseline == 100.0
    assert pct == 100.0
    assert flagged is True


def test_spike_not_flagged_when_stable(spike_parquet: str) -> None:
    """Cell B: +2% vs baseline -> flagged False."""
    rows = [r for r in _spike_rows(spike_parquet) if r[2].isoformat() == "2026-09-11"]
    assert rows[0][7] == 2.0
    assert rows[0][8] is False


def test_spike_null_baseline_no_flag(spike_parquet: str) -> None:
    """Cell C: no baseline fares -> baseline/pct/flag all NULL."""
    rows = [r for r in _spike_rows(spike_parquet) if r[2].isoformat() == "2026-09-18"]
    assert rows[0][5] is None
    assert rows[0][7] is None
    assert rows[0][8] is None


def test_spike_thin_baseline_suppressed(spike_parquet: str) -> None:
    """Cell D: 1 baseline fare < min_baseline_fares=2 -> pct reported, no flag."""
    rows = [r for r in _spike_rows(spike_parquet) if r[2].isoformat() == "2026-09-25"]
    assert rows[0][7] == 51.5
    assert rows[0][8] is None


def test_spike_eval_day_is_latest_search_date(spike_parquet: str) -> None:
    """Only the latest search date is evaluated: 4 cells, all from 08-22."""
    rows = _spike_rows(spike_parquet)
    assert len(rows) == 4
