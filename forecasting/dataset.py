"""Leak-free dual-target dataset from gold Parquet (ADR-0007).

Snapshot features come from ``forward_curve`` rows (one per route/date/search
day) joined with ``route_daily_profile`` for offer-count and spread features.
Labels: A = median fare (profile) nearest to t+horizon within ±3 days;
B = 1 if the curve's final floor fell below the price at t (matured curves
only). Features at t use only data ≤ t — enforced by construction and by the
leakage-audit test in tests/test_forecasting_dataset.py.
"""

from datetime import date
from typing import Any, cast

import pandas as pd

TOLERANCE_DAYS = 3
SLOPE_MIN_GAP = 3  # days; G3 range [3, 10] (irregular ~4-day search cadence)
SLOPE_MAX_GAP = 10
MATURITY_MIN_LEAD = 7  # alternative maturity path; primary = dep_date passed


def _sql_literal(value: str) -> str:
    """Escape a value for safe interpolation into a SQL string literal."""
    return value.replace("'", "''")


def load_snapshots(
    con: Any, gold_url: str, data_end: date | None = None,
) -> pd.DataFrame:
    """One row per (route, dep_date, search_date) with window features.

    ``data_end`` truncates both source tables at search_date ≤ data_end — used
    by the leakage audit to prove features only see ≤ t data.
    """
    end_fwd = f"AND search_date <= DATE '{data_end.isoformat()}'" if data_end else ""
    end_prof = f"AND search_date <= DATE '{data_end.isoformat()}'" if data_end else ""
    rows = con.execute(f"""
        WITH fwd AS (
            SELECT origin, destination, dep_date, search_date,
                   price_min, min_fare_so_far, n_fares
            FROM read_parquet(
                '{_sql_literal(gold_url)}/forward_curve/**/*.parquet')
            WHERE TRUE {end_fwd}
        ),
        lagged AS (
            SELECT *,
                   lag(search_date) OVER w AS prev_date,
                   lag(price_min) OVER w AS prev_price,
                   min(search_date) OVER (
                       PARTITION BY origin, destination, dep_date, min_fare_so_far
                   ) AS floor_set_date,
                   dep_date - search_date AS lead_days
            FROM fwd
            WINDOW w AS (
                PARTITION BY origin, destination, dep_date ORDER BY search_date
            )
        ),
        profile AS (
            SELECT origin, destination, dep_date, search_date,
                   n_offers, price_p25, price_p75
            FROM read_parquet(
                '{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
            WHERE TRUE {end_prof}
        )
        SELECT
            l.origin,
            l.destination,
            l.dep_date,
            l.search_date,
            l.lead_days,
            l.price_min,
            l.min_fare_so_far,
            l.n_fares,
            CASE WHEN l.min_fare_so_far > 0
                 THEN (l.price_min - l.min_fare_so_far) / l.min_fare_so_far
                 ELSE NULL END AS pct_above_floor,
            CASE WHEN l.prev_date IS NOT NULL
                      AND l.search_date - l.prev_date BETWEEN {SLOPE_MIN_GAP}
                                                          AND {SLOPE_MAX_GAP}
                 THEN (l.price_min - l.prev_price)
                      / (l.search_date - l.prev_date)
                 ELSE NULL END AS slope_7d,
            l.search_date - l.floor_set_date AS days_since_floor,
            p.n_offers,
            p.price_p25,
            p.price_p75
        FROM lagged l
        LEFT JOIN profile p
            ON  l.origin = p.origin
            AND l.destination = p.destination
            AND l.dep_date = p.dep_date
            AND l.search_date = p.search_date
        ORDER BY l.destination, l.dep_date, l.search_date
    """).fetchall()
    cols = [
        "origin", "destination", "dep_date", "search_date", "lead_days",
        "price_min", "min_fare_so_far", "n_fares", "pct_above_floor",
        "slope_7d", "days_since_floor", "n_offers", "price_p25", "price_p75",
    ]
    return pd.DataFrame(rows, columns=cols)


def _level_labels(
    con: Any, gold_url: str, snaps: pd.DataFrame, horizons: list[int],
) -> tuple[pd.DataFrame, int]:
    """Attach y_level per (snapshot, horizon) via nearest-profile within ±3d."""
    prof_rows = con.execute(f"""
        SELECT origin, destination, dep_date, search_date, price_median
        FROM read_parquet('{_sql_literal(gold_url)}/route_daily_profile/**/*.parquet')
        ORDER BY destination, dep_date, search_date
    """).fetchall()

    rows: list[dict[str, Any]] = []
    dropped = 0
    prof_by_key: dict[tuple[str, str, date], list[tuple[date, Any]]] = {}
    for o, d, dep, s, med in prof_rows:
        prof_by_key.setdefault((o, d, dep), []).append((s, med))

    for rec in snaps.to_dict("records"):
        key = (rec["origin"], rec["destination"], rec["dep_date"])
        candidates = prof_by_key.get(key, [])
        for h in horizons:
            target = rec["search_date"] + pd.Timedelta(days=h)
            within = [
                (abs((d - target).days), d, m)
                for d, m in candidates
                if abs((d - target).days) <= TOLERANCE_DAYS and m is not None
            ]
            if not within:
                dropped += 1
                continue
            within.sort(key=lambda x: (x[0], x[1]))  # nearest, earliest on tie
            out = dict(rec)
            out["horizon"] = h
            out["y_level"] = within[0][2]
            rows.append(cast("dict[str, Any]", out))
    return pd.DataFrame(rows), dropped


def build_level_dataset(
    con: Any, gold_url: str, horizons: list[int],
) -> tuple[pd.DataFrame, int]:
    """Head-A dataset: features + median-fare label per (snapshot, horizon)."""
    snaps = load_snapshots(con, gold_url)
    return _level_labels(con, gold_url, snaps, horizons)


def build_drop_dataset(
    con: Any, gold_url: str, drop_threshold: float = 0.0,
) -> pd.DataFrame:
    """Head-B dataset: will the final floor fall below the price at t?"""
    snaps = load_snapshots(con, gold_url)
    floors = con.execute(f"""
        SELECT origin, destination, dep_date,
               min(min_fare_so_far) AS floor_final,
               min(dep_date - search_date) AS min_lead,
               max(search_date) AS last_search
        FROM read_parquet('{_sql_literal(gold_url)}/forward_curve/**/*.parquet')
        GROUP BY 1, 2, 3
    """).fetchall()
    data_end = max(r[5] for r in floors)  # r[5] = last_search per curve

    matured_floor: dict[tuple[str, str, date], float] = {}
    for o, d, dep, floor_final, min_lead, _last_search in floors:
        if dep <= data_end or min_lead <= MATURITY_MIN_LEAD:
            matured_floor[(o, d, dep)] = float(floor_final)

    snaps = snaps.copy()
    keys = cast(
        "list[tuple[str, str, date]]",
        list(zip(
            snaps["origin"], snaps["destination"], snaps["dep_date"], strict=True,
        )),
    )
    prices = [float(p) for p in snaps["price_min"].tolist()]
    snaps["y_drop"] = [
        1 if (
            k in matured_floor
            and matured_floor[k] < price * (1 - drop_threshold)
        )
        else 0
        for k, price in zip(keys, prices, strict=True)
    ]
    keep = [k in matured_floor for k in keys]
    return snaps[keep]
