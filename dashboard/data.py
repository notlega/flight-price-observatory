"""Query seam for the dashboard: SQL functions over gold Parquet (ADR-0007).

Every function takes a ``con`` (DuckDB connection) and ``gold_url`` (glob to
the gold tables) so tests run against local fixtures while production reads
R2 via httpfs. No R2 URL is ever hardcoded inside SQL.
"""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, NamedTuple, cast

from collector.airports import AIRPORT_NAME_TO_IATA

_DEFAULT_ENV = Path(__file__).resolve().parent.parent / ".env"
_REQUIRED = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")

# Airport display names missing from the transform's map (silver-side fix
# pending — see PR flags). Kept here so the dashboard shows one route, not two.
_EXTRA_NAME_TO_IATA = {"Taiwan Taoyuan International Airport": "TPE"}


def airport_names() -> dict[str, str]:
    """IATA code -> "Name - CODE" display label (search by name, read code)."""
    rev = {code: name for name, code in AIRPORT_NAME_TO_IATA.items()}
    rev.update({code: name for name, code in _EXTRA_NAME_TO_IATA.items()})
    return {code: f"{name} - {code}" for code, name in rev.items()}

LeadCurveRow = tuple[int, int, int, Decimal]
ForwardRow = tuple[date, Decimal, Decimal, int]
class SpikeRow(NamedTuple):
    """One price_spike_warning row; named fields over positional reads."""

    origin: str
    destination: str
    dep_date: date
    current_median: Decimal
    current_n_fares: int
    baseline_median: Decimal | None
    baseline_n_fares: int | None
    pct_vs_baseline: float | None
    flagged: bool | None


def _sql_literal(value: str) -> str:
    """Escape a value for safe interpolation into a SQL string literal."""
    return value.replace("'", "''")


def _load_env(env_path: Path) -> dict[str, str]:
    """Parse .env-style KEY=VALUE lines."""
    env: dict[str, str] = {}
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                env[key.strip()] = value.strip()
    return env


def make_connection(env_path: Path = _DEFAULT_ENV) -> Any:
    """Open a DuckDB connection with the R2 secret registered from .env.

    Without an .env file, a plain connection is returned only when GOLD_URL
    is set — the tested fixture/local mode. Missing .env with no GOLD_URL is
    a hard error: the dashboard must never silently run unconfigured.
    A present-but-incomplete .env stays a hard error so a typo'd key can't
    silently lose R2 reads.
    """
    import os

    import duckdb

    env = _load_env(env_path)
    if not env:
        if os.environ.get("GOLD_URL"):
            return duckdb.connect()
        raise SystemExit(
            "error: no .env found — provide R2 credentials in .env "
            "(R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET), "
            "or set GOLD_URL for local fixture mode",
        )
    missing = [k for k in _REQUIRED if not env.get(k)]
    if missing:
        raise SystemExit(f"error: missing .env keys: {', '.join(missing)}")

    con = duckdb.connect()
    endpoint = f"{env['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
    con.execute(f"""
        CREATE SECRET r2 (
            TYPE S3,
            KEY_ID '{_sql_literal(env["R2_ACCESS_KEY_ID"])}',
            SECRET '{_sql_literal(env["R2_SECRET_ACCESS_KEY"])}',
            ENDPOINT '{_sql_literal(endpoint)}',
            URL_STYLE 'path',
            REGION 'auto'
        )
    """)
    return con


def gold_url(env_path: Path = _DEFAULT_ENV) -> str:
    """Gold glob URL: GOLD_URL env override, else s3://<bucket>/gold from .env."""
    import os

    override = os.environ.get("GOLD_URL")
    if override:
        return override
    bucket = _load_env(env_path).get("R2_BUCKET")
    if not bucket:
        raise SystemExit(
            "error: no .env with R2_BUCKET and no GOLD_URL set "
            "— cannot locate gold data",
        )
    return f"s3://{bucket}/gold"


def _norm_airport(code: str) -> str:
    """Airport display name -> IATA when known (TPE quirk on live data)."""
    return _EXTRA_NAME_TO_IATA.get(code, AIRPORT_NAME_TO_IATA.get(code, code))


def list_routes(con: Any, gold_url: str) -> list[tuple[str, str]]:
    """Distinct (origin, destination) routes, name variants normalized to IATA."""
    rows = con.execute(
        f"SELECT DISTINCT origin, destination FROM read_parquet("
        f"'{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')"
    ).fetchall()
    return sorted({(_norm_airport(o), _norm_airport(d)) for o, d in rows})


def route_options(
    con: Any, gold_url: str, origin: str, destination: str,
) -> dict[str, Any]:
    """Selectors for one route: fare types, families, dep-date range."""
    o, d = _sql_literal(origin), _sql_literal(destination)
    fare = con.execute(f"""
        SELECT DISTINCT fare_type FROM read_parquet(
            '{_sql_literal(gold_url)}/lead_time_curve/**/*.parquet')
        WHERE origin = '{o}' AND destination = '{d}'
        ORDER BY 1
    """).fetchall()
    fam = con.execute(f"""
        SELECT DISTINCT family FROM read_parquet(
            '{_sql_literal(gold_url)}/lead_time_curve/**/*.parquet')
        WHERE origin = '{o}' AND destination = '{d}'
        ORDER BY 1
    """).fetchall()
    dep = con.execute(f"""
        SELECT min(dep_date), max(dep_date) FROM read_parquet(
            '{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
        WHERE origin = '{o}' AND destination = '{d}'
    """).fetchone()
    return {
        "fare_types": [r[0] for r in fare],
        "families": [r[0] for r in fam],
        "dep_min": dep[0],
        "dep_max": dep[1],
    }


def lead_curve(
    con: Any, gold_url: str, origin: str, destination: str,
    family: str, fare_type: str,
) -> list[LeadCurveRow]:
    """Median fare by lead bucket for one route/family/fare_type, ordered."""
    rows = con.execute(f"""
        SELECT lead_bucket, n_fares, n_runs, price_median
        FROM read_parquet('{_sql_literal(gold_url)}/lead_time_curve/**/*.parquet')
        WHERE origin = '{_sql_literal(origin)}'
          AND destination = '{_sql_literal(destination)}'
          AND family = '{_sql_literal(family)}'
          AND fare_type = '{_sql_literal(fare_type)}'
        ORDER BY lead_bucket
    """).fetchall()
    return cast(list[LeadCurveRow], [tuple(r) for r in rows])


def forward_curve(
    con: Any, gold_url: str, origin: str, destination: str, dep_date: Any,
) -> list[ForwardRow]:
    """Daily min fare + running floor for one route-date, ordered by day."""
    rows = con.execute(f"""
        SELECT search_date, price_min, min_fare_so_far, n_fares
        FROM read_parquet('{_sql_literal(gold_url)}/forward_curve/**/*.parquet')
        WHERE origin = '{_sql_literal(origin)}'
          AND destination = '{_sql_literal(destination)}'
          AND dep_date = DATE '{dep_date.isoformat()}'
        ORDER BY search_date
    """).fetchall()
    return cast(list[ForwardRow], [tuple(r) for r in rows])


def profile_summary(
    con: Any, gold_url: str, origin: str, destination: str, dep_date: Any,
) -> dict[str, Any]:
    """Latest-search-day KPIs for one route-date cell."""
    row = con.execute(f"""
        SELECT search_date, n_offers, n_fares, n_runs,
               price_min, price_p25, price_median, price_p75, price_max
        FROM read_parquet('{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
        WHERE origin = '{_sql_literal(origin)}'
          AND destination = '{_sql_literal(destination)}'
          AND dep_date = DATE '{dep_date.isoformat()}'
        ORDER BY search_date DESC LIMIT 1
    """).fetchone()
    keys = ("search_date", "n_offers", "n_fares", "n_runs",
            "price_min", "price_p25", "price_median", "price_p75", "price_max")
    if row is None:
        return {}
    return cast("dict[str, Any]", dict(zip(keys, row, strict=True)))


def profile_history(
    con: Any, gold_url: str, origin: str, destination: str, dep_date: Any,
    days: int = 7,
) -> dict[str, Any] | None:
    """Profile row ~``days`` before the latest search (±3d tolerance), or None."""
    latest = con.execute(f"""
        SELECT max(search_date) FROM read_parquet(
            '{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
        WHERE origin = '{_sql_literal(origin)}'
          AND destination = '{_sql_literal(destination)}'
          AND dep_date = DATE '{dep_date.isoformat()}'
    """).fetchone()[0]
    if latest is None:
        return None
    target = latest - timedelta(days=days)
    row = con.execute(f"""
        SELECT search_date, n_offers, n_fares, n_runs,
               price_min, price_p25, price_median, price_p75, price_max
        FROM read_parquet(
            '{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
        WHERE origin = '{_sql_literal(origin)}'
          AND destination = '{_sql_literal(destination)}'
          AND dep_date = DATE '{dep_date.isoformat()}'
          AND abs(search_date - DATE '{target.isoformat()}') <= 3
        ORDER BY abs(search_date - DATE '{target.isoformat()}'), search_date
        LIMIT 1
    """).fetchone()
    keys = ("search_date", "n_offers", "n_fares", "n_runs",
            "price_min", "price_p25", "price_median", "price_p75", "price_max")
    return dict(zip(keys, row, strict=True)) if row else None


def data_freshness(con: Any, gold_url: str) -> dict[str, Any]:
    """Data freshness for the display line: latest search date + cell count."""
    row = con.execute(f"""
        SELECT max(search_date) AS latest, count(*) AS n_cells
        FROM read_parquet(
            '{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
    """).fetchone()
    return {"latest": row[0], "n_cells": row[1]}


def spike_alerts(
    con: Any, gold_url: str, flagged_only: bool = False, min_pct: float | None = None,
) -> list[SpikeRow]:
    """Spike alert rows, hottest first; optional flag/pct filters.
    """
    where = ["1=1"]
    if flagged_only:
        where.append("flagged IS TRUE")
    if min_pct is not None:
        where.append(f"pct_vs_baseline >= {float(min_pct)}")
    rows = con.execute(f"""
        SELECT origin, destination, dep_date, current_median, current_n_fares,
               baseline_median, baseline_n_fares, pct_vs_baseline, flagged
        FROM read_parquet('{_sql_literal(gold_url)}/price_spike_warning/**/*.parquet')
        WHERE {' AND '.join(where)}
        ORDER BY pct_vs_baseline DESC NULLS LAST, destination, dep_date
    """).fetchall()
    return [
        SpikeRow(
            _norm_airport(o), _norm_airport(d), dep, cur, n_cur, base, n_base, pct, fl,
        )
        for o, d, dep, cur, n_cur, base, n_base, pct, fl in rows
    ]


def spike_verdict(alerts: list[SpikeRow], data_ok: bool) -> str:
    """Summary verdict for the spike board: 'unreachable', 'clean', or a
    '⚠️ ...' sentence naming the worst flagged route. Pure logic — the view
    only picks the callout styling from the string."""
    if not data_ok:
        return "unreachable"
    flagged = [r for r in alerts if r.flagged is True]
    if not flagged:
        return "clean"
    worst = max(flagged, key=lambda r: r.pct_vs_baseline or 0)
    pct = worst.pct_vs_baseline or 0
    return (
        f"⚠️ {len(flagged)} trips flagged; worst: {worst.origin} → "
        f"{worst.destination} departing {worst.dep_date} at +{pct:.0f}% vs baseline"
    )


def spike_severity(pct: float | None, flagged: bool | None) -> str:
    """Severity label for one spike row's display column."""
    if pct is None:
        return "⚪ no baseline"
    if not flagged:
        return "⚪ stable"
    if pct >= 100:
        return "🔴 extreme"
    if pct >= 50:
        return "🟠 high"
    return "🟡 elevated"
