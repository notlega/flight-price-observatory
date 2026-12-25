"""Tests for dashboard/data.py — query seam over gold Parquet."""

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

_PROFILE_COLS = (
    "origin VARCHAR, destination VARCHAR, dep_date DATE, search_date DATE, "
    "n_offers BIGINT, n_fares BIGINT, n_runs BIGINT, price_min DECIMAL(12,2), "
    "price_p25 DECIMAL(12,2), price_median DECIMAL(12,2), "
    "price_p75 DECIMAL(12,2), price_max DECIMAL(12,2)"
)


def _write_table(
    tmp_path: Path,
    table: str,
    columns_sql: str,
    rows: list[tuple],
) -> Path:
    """Write one gold-shaped table under tmp_path/<table>/ (gold root layout)."""
    table_dir = tmp_path / table
    table_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t ({columns_sql})")
    if rows:
        marks = ", ".join("?" * len(rows[0]))
        con.executemany(f"INSERT INTO t VALUES ({marks})", rows)
    con.execute(
        f"COPY t TO '{(table_dir / 'data.parquet').as_posix()}' "
        "(FORMAT PARQUET, COMPRESSION 'zstd')"
    )
    con.close()
    return tmp_path


def _profile_row(
    origin: str,
    destination: str,
    *,
    price_median: str = "597.00",
    dep_date: date | None = None,
    search_date: date | None = None,
) -> tuple:
    """One route_daily_profile row with realistic defaults."""
    return (
        origin,
        destination,
        dep_date or date(2026, 12, 25),
        search_date or date(2026, 12, 6),
        105,
        75,
        1,
        Decimal("114.00"),
        Decimal("300.00"),
        Decimal(price_median),
        Decimal("900.00"),
        Decimal("4300.00"),
    )


_LEAD_COLS = (
    "origin VARCHAR, destination VARCHAR, family VARCHAR, fare_type VARCHAR, "
    "lead_bucket INTEGER, n_fares BIGINT, n_runs BIGINT, price_median DECIMAL(12,2)"
)

_FORWARD_COLS = (
    "origin VARCHAR, destination VARCHAR, dep_date DATE, search_date DATE, "
    "price_min DECIMAL(12,2), min_fare_so_far DECIMAL(12,2), n_fares BIGINT"
)


def _forward_row(
    origin: str,
    destination: str,
    dep: date,
    search: date,
    price_min: str,
    floor: str,
    n_fares: int,
) -> tuple:
    """One forward_curve row."""
    return (
        origin,
        destination,
        dep,
        search,
        Decimal(price_min),
        Decimal(floor),
        n_fares,
    )


def _lead_row(
    origin: str,
    destination: str,
    family: str,
    fare_type: str,
    lead_bucket: int,
    n_fares: int,
    n_runs: int,
    price_median: str,
) -> tuple:
    """One lead_time_curve row."""
    return (
        origin,
        destination,
        family,
        fare_type,
        lead_bucket,
        n_fares,
        n_runs,
        Decimal(price_median),
    )


@pytest.fixture
def gold_root(tmp_path: Path) -> str:
    """Gold root: profile (TPE quirk) + lead_time_curve for selector tests."""
    _write_table(
        tmp_path,
        "route_daily_profile",
        _PROFILE_COLS,
        [
            _profile_row("SIN", "KUL"),
            _profile_row("SIN", "KUL", dep_date=date(2026, 12, 20)),
            _profile_row("SIN", "KUL", dep_date=date(2026, 12, 30)),
            _profile_row("SIN", "KUL", search_date=date(2026, 12, 5)),
            _profile_row("SIN", "TPE", price_median="582.50"),
            _profile_row("SIN", "Taiwan Taoyuan International Airport"),
        ],
    )
    _write_table(
        tmp_path,
        "forward_curve",
        _FORWARD_COLS,
        [
            _forward_row(
                "SIN",
                "KUL",
                date(2026, 12, 25),
                date(2026, 12, 4),
                "150.00",
                "150.00",
                2,
            ),
            _forward_row(
                "SIN",
                "KUL",
                date(2026, 12, 25),
                date(2026, 12, 5),
                "120.00",
                "120.00",
                3,
            ),
            _forward_row(
                "SIN",
                "KUL",
                date(2026, 12, 25),
                date(2026, 12, 6),
                "180.00",
                "120.00",
                1,
            ),
            _forward_row(
                "SIN",
                "TPE",
                date(2026, 12, 25),
                date(2026, 12, 6),
                "500.00",
                "500.00",
                9,
            ),
        ],
    )
    _write_table(
        tmp_path,
        "price_spike_warning",
        _SPIKE_COLS,
        [
            _spike_row("PEK", "2026-12-06", "2149.00", "760.00", 182.8, True),
            _spike_row("KUL", "2026-12-06", "1163.00", "444.00", 161.9, True),
            _spike_row("TPE", "2026-12-08", "1424.00", "582.50", 144.5, True),
            _spike_row("HND", "2026-12-10", "600.00", "590.00", 1.7, False),
        ],
    )
    _write_table(
        tmp_path,
        "lead_time_curve",
        _LEAD_COLS,
        [
            _lead_row("SIN", "KUL", "full", "one_way", 0, 28593, 56, "473.00"),
            _lead_row("SIN", "KUL", "full", "one_way", 4, 35084, 56, "394.00"),
            _lead_row("SIN", "KUL", "full", "one_way", 38, 30719, 55, "537.00"),
            _lead_row("SIN", "KUL", "full", "round_trip", 0, 500, 20, "800.00"),
            _lead_row("SIN", "KUL", "w30", "one_way", 0, 5000, 30, "450.00"),
            _lead_row("SIN", "TPE", "full", "one_way", 0, 10, 5, "999.00"),
        ],
    )
    return tmp_path.as_posix()


def test_make_connection_registers_r2_secret(tmp_path: Path) -> None:
    """make_connection parses .env and registers the R2 secret offline."""
    from dashboard.data import make_connection

    env = tmp_path / ".env"
    env.write_text(
        "R2_ACCOUNT_ID=acc123\n"
        "R2_ACCESS_KEY_ID=key123\n"
        "R2_SECRET_ACCESS_KEY=sec123\n"
        "R2_BUCKET=flights\n"
    )
    con = make_connection(env)
    secrets = con.execute("SELECT name, type FROM duckdb_secrets()").fetchall()
    assert ("r2", "s3") in secrets


def test_make_connection_missing_env_raises(tmp_path: Path) -> None:
    """Absent .env or missing R2 keys -> SystemExit with the key names."""
    from dashboard.data import make_connection

    env = tmp_path / ".env"
    env.write_text("R2_BUCKET=flights\n")
    with pytest.raises(SystemExit, match="R2_ACCOUNT_ID"):
        make_connection(env)


def test_list_routes_distinct_and_normalized(gold_root: str) -> None:
    """Distinct routes; name variants collapse to IATA (TPE quirk)."""
    from dashboard.data import list_routes

    con = duckdb.connect()
    routes = list_routes(con, gold_root)
    assert set(routes) == {("SIN", "KUL"), ("SIN", "TPE")}


def test_route_options(gold_root: str) -> None:
    """Fare types + families from lead table; dep range from profile."""
    from dashboard.data import route_options

    con = duckdb.connect()
    opts = route_options(con, gold_root, "SIN", "KUL")
    assert opts == {
        "fare_types": ["one_way", "round_trip"],
        "families": ["full", "w30"],
        "dep_min": date(2026, 12, 20),
        "dep_max": date(2026, 12, 30),
    }


def test_lead_curve_ordered_buckets(gold_root: str) -> None:
    """Curve rows for one (family, fare_type), ordered by bucket."""
    from dashboard.data import lead_curve

    con = duckdb.connect()
    curve = lead_curve(con, gold_root, "SIN", "KUL", "full", "one_way")
    assert curve == [
        (0, 28593, 56, Decimal("473.00")),
        (4, 35084, 56, Decimal("394.00")),
        (38, 30719, 55, Decimal("537.00")),
    ]
    assert curve == sorted(curve, key=lambda r: r[0])


def test_forward_curve_path(gold_root: str) -> None:
    """Fare path ordered by day; running floor survives the day-3 rise."""
    from dashboard.data import forward_curve

    con = duckdb.connect()
    path = forward_curve(con, gold_root, "SIN", "KUL", date(2026, 12, 25))
    assert path == [
        (date(2026, 12, 4), Decimal("150.00"), Decimal("150.00"), 2),
        (date(2026, 12, 5), Decimal("120.00"), Decimal("120.00"), 3),
        (date(2026, 12, 6), Decimal("180.00"), Decimal("120.00"), 1),
    ]


def test_profile_summary_latest_day(gold_root: str) -> None:
    """KPIs come from the newest search day for the cell."""
    from dashboard.data import profile_summary

    con = duckdb.connect()
    s = profile_summary(con, gold_root, "SIN", "KUL", date(2026, 12, 25))
    assert s == {
        "search_date": date(2026, 12, 6),
        "n_offers": 105,
        "n_fares": 75,
        "n_runs": 1,
        "price_min": Decimal("114.00"),
        "price_p25": Decimal("300.00"),
        "price_median": Decimal("597.00"),
        "price_p75": Decimal("900.00"),
        "price_max": Decimal("4300.00"),
    }


# --- spike_alerts (ADR-0007 deliverable 4 view data) ---

_SPIKE_COLS = (
    "origin VARCHAR, destination VARCHAR, dep_date DATE, current_median DECIMAL(12,2), "
    "current_n_fares BIGINT, baseline_median DECIMAL(12,2), baseline_n_fares BIGINT, "
    "pct_vs_baseline DOUBLE, flagged BOOLEAN"
)


def _spike_row(
    destination: str,
    dep: str,
    current: str,
    baseline: str,
    pct: float,
    flagged: bool,
) -> tuple:
    """One price_spike_warning row (origin always SIN)."""
    return (
        "SIN",
        destination,
        date.fromisoformat(dep),
        Decimal(current),
        30,
        Decimal(baseline),
        32508,
        pct,
        flagged,
    )


def test_spike_alerts_flagged_only(gold_root: str) -> None:
    """Flagged rows only, hottest first."""
    from dashboard.data import spike_alerts

    con = duckdb.connect()
    alerts = spike_alerts(con, gold_root, flagged_only=True)
    assert [r[1] for r in alerts] == ["PEK", "KUL", "TPE"]  # pct DESC
    assert all(r[8] is True for r in alerts)


def test_spike_alerts_min_pct(gold_root: str) -> None:
    """min_pct filters regardless of flag toggle."""
    from dashboard.data import spike_alerts

    con = duckdb.connect()
    alerts = spike_alerts(con, gold_root, flagged_only=False, min_pct=150.0)
    assert [r[1] for r in alerts] == ["PEK", "KUL"]


def test_spike_alerts_all_when_unfiltered(gold_root: str) -> None:
    """No filters -> every alert row, stable ones included."""
    from dashboard.data import spike_alerts

    con = duckdb.connect()
    assert len(spike_alerts(con, gold_root)) == 4


def test_spike_alerts_normalizes_leaked_names(tmp_path: Path) -> None:
    """Raw airport names leaking from silver (TPE quirk) normalize to IATA."""
    from dashboard.data import spike_alerts

    _write_table(
        tmp_path,
        "price_spike_warning",
        _SPIKE_COLS,
        [
            _spike_row(
                "Taiwan Taoyuan International Airport",
                "2026-12-08",
                "1424.00",
                "582.50",
                144.5,
                True,
            ),
            _spike_row("KUL", "2026-12-06", "1163.00", "444.00", 161.9, True),
        ],
    )
    con = duckdb.connect()
    alerts = spike_alerts(con, str(tmp_path))
    assert [r[1] for r in alerts] == ["KUL", "TPE"]  # hottest first, TPE normalized


def test_spike_alerts_ties_deterministic(tmp_path: Path) -> None:
    """Equal pct -> stable order: destination, then dep_date, both ascending."""
    from dashboard.data import spike_alerts

    _write_table(
        tmp_path,
        "price_spike_warning",
        _SPIKE_COLS,
        [
            _spike_row("BKI", "2026-12-10", "900.00", "500.00", 80.0, False),
            _spike_row("KUL", "2026-12-08", "900.00", "500.00", 80.0, False),
            _spike_row("BKI", "2026-12-08", "900.00", "500.00", 80.0, False),
        ],
    )
    con = duckdb.connect()
    alerts = spike_alerts(con, str(tmp_path))
    assert [(r[1], r[2]) for r in alerts] == [
        ("BKI", date(2026, 12, 8)),
        ("BKI", date(2026, 12, 10)),
        ("KUL", date(2026, 12, 8)),
    ]


def test_data_freshness(gold_root: str) -> None:
    """Freshness: latest search date + cell count for the display line."""
    from dashboard.data import data_freshness

    con = duckdb.connect()
    f = data_freshness(con, gold_root)
    assert f["latest"] == date(2026, 12, 6)
    assert f["n_cells"] == 6


def test_airport_names(gold_root: str) -> None:
    """Display labels: 'Name - CODE', TPE supplement included."""
    from dashboard.data import airport_names

    names = airport_names()
    assert names["KUL"] == "Kuala Lumpur International Airport - KUL"
    assert names["TPE"] == "Taiwan Taoyuan International Airport - TPE"


def test_profile_history_nearest_within_tolerance(gold_root: str) -> None:
    """Profile row ~7d before the latest search; None when beyond ±3d."""
    from dashboard.data import profile_history

    con = duckdb.connect()
    # KUL dep 12-25: searches at 12-06 and 12-05 in fixture.
    prev = profile_history(con, gold_root, "SIN", "KUL", date(2026, 12, 25), days=1)
    assert prev is not None
    assert prev["search_date"] == date(2026, 12, 5)

    far = profile_history(con, gold_root, "SIN", "KUL", date(2026, 12, 25), days=30)
    assert far is None


def test_gold_url_env_override(monkeypatch, tmp_path) -> None:
    """GOLD_URL env overrides the .env-derived s3 URL (fixture/local mode)."""
    from dashboard.data import gold_url

    monkeypatch.setenv("GOLD_URL", "/tmp/some/gold")
    assert gold_url(tmp_path / "missing.env") == "/tmp/some/gold"


def test_make_connection_local_mode_requires_gold_url(monkeypatch, tmp_path) -> None:
    """Missing .env + GOLD_URL set -> plain connection (fixture/local mode)."""
    from dashboard.data import make_connection

    monkeypatch.setenv("GOLD_URL", "/tmp/some/gold")
    con = make_connection(tmp_path / "missing.env")
    assert con.execute("SELECT 1").fetchone()[0] == 1


def test_make_connection_missing_env_fails_without_gold_url(
    monkeypatch,
    tmp_path,
) -> None:
    """Missing .env and no GOLD_URL -> SystemExit asking for credentials."""
    from dashboard.data import make_connection

    monkeypatch.delenv("GOLD_URL", raising=False)
    with pytest.raises(SystemExit, match=r"\.env"):
        make_connection(tmp_path / "missing.env")


def test_make_connection_escapes_quotes_in_values(tmp_path: Path) -> None:
    """A single quote in any R2 value cannot break the CREATE SECRET literal."""
    from dashboard.data import make_connection

    env = tmp_path / ".env"
    env.write_text(
        "R2_ACCOUNT_ID=acct'id\n"
        "R2_ACCESS_KEY_ID=key'id\n"
        "R2_SECRET_ACCESS_KEY=sec'ret\n"
        "R2_BUCKET=flights\n",
    )
    con = make_connection(env)
    secrets = con.execute("SELECT name, type FROM duckdb_secrets()").fetchall()
    assert ("r2", "s3") in secrets


# --- SpikeRow NamedTuple + extracted spike logic (PR #20 review) ---


def _alert_row(
    destination: str = "PEK",
    pct: float | None = 144.5,
    flagged: bool | None = True,
) -> Any:
    """One in-memory spike row for verdict/severity unit tests."""
    from dashboard.data import SpikeRow

    return SpikeRow(
        origin="SIN",
        destination=destination,
        dep_date=date(2026, 12, 8),
        current_median=Decimal("1424.00"),
        current_n_fares=30,
        baseline_median=Decimal("582.50"),
        baseline_n_fares=32508,
        pct_vs_baseline=pct,
        flagged=flagged,
    )


def test_spike_alerts_rows_are_named_tuples(gold_root: str) -> None:
    """spike_alerts returns SpikeRow rows with named field access."""
    from dashboard.data import SpikeRow, spike_alerts

    con = duckdb.connect()
    alerts = spike_alerts(con, gold_root, flagged_only=True)
    assert all(isinstance(r, SpikeRow) for r in alerts)
    assert alerts[0].destination == "PEK"  # pct DESC
    assert all(r.flagged is True for r in alerts)
    # positional reads still work (NamedTuple is a tuple)
    assert alerts[0][1] == "PEK"


def test_spike_verdict_unreachable() -> None:
    """Data failure -> 'unreachable' verdict regardless of alerts."""
    from dashboard.data import spike_verdict

    assert spike_verdict([], data_ok=False) == "unreachable"


def test_spike_verdict_clean() -> None:
    """Healthy data, nothing flagged -> 'clean'."""
    from dashboard.data import spike_verdict

    rows = [_alert_row(flagged=False, pct=10.0), _alert_row(pct=None, flagged=None)]
    assert spike_verdict(rows, data_ok=True) == "clean"


def test_spike_verdict_flagged_names_worst() -> None:
    """Flagged rows -> warning sentence naming the worst route and pct."""
    from dashboard.data import spike_verdict

    rows = [
        _alert_row(destination="PEK", pct=144.5),
        _alert_row(destination="KUL", pct=161.9),
        _alert_row(destination="DPS", flagged=False, pct=10.0),
    ]
    verdict = spike_verdict(rows, data_ok=True)
    assert verdict.startswith("⚠️")
    assert "KUL" in verdict  # worst, not first
    assert "+162%" in verdict


def test_spike_verdict_null_pct_never_selected_as_worst() -> None:
    """A flagged row with NULL pct is guarded to 0 — never crashes, never wins."""
    from dashboard.data import spike_verdict

    rows = [
        _alert_row(destination="XXX", pct=None),
        _alert_row(destination="KUL", pct=50.0),
    ]
    verdict = spike_verdict(rows, data_ok=True)
    assert "KUL" in verdict and "XXX" not in verdict


def test_spike_severity_five_branches() -> None:
    """Severity bands: no baseline, stable, extreme, high, elevated."""
    from dashboard.data import spike_severity

    assert spike_severity(None, True) == "⚪ no baseline"
    assert spike_severity(10.0, False) == "⚪ stable"
    assert spike_severity(120.0, True) == "🔴 extreme"
    assert spike_severity(75.0, True) == "🟠 high"
    assert spike_severity(25.0, True) == "🟡 elevated"


class _CountingCon:
    """Proxy counting execute() calls — cache tests assert zero re-queries."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.calls: list[str] = []

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(sql)
        return self._inner.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def test_route_options_two_queries(gold_root: str) -> None:
    """fare_type+family share one lead_time scan; dep range is the only other."""
    from dashboard.data import route_options

    con = _CountingCon(duckdb.connect())
    opts = route_options(con, gold_root, "SIN", "KUL")
    assert opts["fare_types"] == ["one_way", "round_trip"]
    assert len(con.calls) == 2


def test_seam_cache_second_call_never_requeries(gold_root: str) -> None:
    """Same (con, args) twice → the second call performs zero execute()s."""
    from dashboard.data import lead_curve, route_options

    con = _CountingCon(duckdb.connect())
    first = route_options(con, gold_root, "SIN", "KUL")
    after_first = len(con.calls)
    assert route_options(con, gold_root, "SIN", "KUL") == first
    assert len(con.calls) == after_first

    curve = lead_curve(con, gold_root, "SIN", "KUL", "full", "one_way")
    after_curve = len(con.calls)
    assert lead_curve(con, gold_root, "SIN", "KUL", "full", "one_way") == curve
    assert len(con.calls) == after_curve
