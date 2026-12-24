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
    con: Any,
    gold_url: str,
    data_end: date | None = None,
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
        "origin",
        "destination",
        "dep_date",
        "search_date",
        "lead_days",
        "price_min",
        "min_fare_so_far",
        "n_fares",
        "pct_above_floor",
        "slope_7d",
        "days_since_floor",
        "n_offers",
        "price_p25",
        "price_p75",
    ]
    snaps = pd.DataFrame(rows, columns=cols)
    for col in (
        "price_min",
        "min_fare_so_far",
        "pct_above_floor",
        "price_p25",
        "price_p75",
    ):
        snaps[col] = snaps[col].astype(float)
    return snaps


def _level_labels(
    con: Any,
    gold_url: str,
    snaps: pd.DataFrame,
    horizons: list[int],
) -> tuple[pd.DataFrame, int]:
    """Attach y_level per (snapshot, horizon): min fare nearest t+h (±3d).

    Candidates come from the same curve's OTHER rows (the snapshot's own row
    is excluded — labelling with today's price would just copy the naive
    baseline into the target).
    """
    by_key: dict[tuple[str, str, date], list[tuple[date, float]]] = {}
    for rec in snaps.to_dict("records"):
        by_key.setdefault(
            (rec["origin"], rec["destination"], rec["dep_date"]),
            [],
        ).append((rec["search_date"], float(rec["price_min"])))

    rows: list[dict[str, Any]] = []
    dropped = 0
    for rec in snaps.to_dict("records"):
        t = rec["search_date"]
        key = (rec["origin"], rec["destination"], rec["dep_date"])
        candidates = [(d, p) for d, p in by_key[key] if d != t]
        for h in horizons:
            target = t + pd.Timedelta(days=h)
            within = [
                (abs((d - target).days), d, p)
                for d, p in candidates
                if abs((d - target).days) <= TOLERANCE_DAYS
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
    con: Any,
    gold_url: str,
    horizons: list[int],
) -> tuple[pd.DataFrame, int]:
    """Head-A dataset: features + median-fare label per (snapshot, horizon)."""
    snaps = load_snapshots(con, gold_url)
    return _level_labels(con, gold_url, snaps, horizons)


def build_drop_dataset(
    con: Any,
    gold_url: str,
    drop_threshold: float = 0.0,
) -> pd.DataFrame:
    """Head-B dataset: does a price lower than today's appear after t?

    Label = min(price_min over the curve's LATER searches) < price_min(t) —
    literally "waiting would have paid off". Rows without later observations
    are unknowable and dropped (counted upstream via dataset size). Curves
    count only when matured (dep passed or searched to near-departure).
    """
    snaps = (
        load_snapshots(con, gold_url)
        .sort_values(
            ["origin", "destination", "dep_date", "search_date"],
        )
        .reset_index(drop=True)
    )
    grp = snaps.groupby(["origin", "destination", "dep_date"], sort=False)
    snaps["future_min"] = grp["price_min"].transform(
        lambda s: s.iloc[::-1].cummin().iloc[::-1].shift(-1)
    )

    floors = con.execute(f"""
        SELECT origin, destination, dep_date,
               min(dep_date - search_date) AS min_lead,
               max(search_date) AS last_search
        FROM read_parquet('{_sql_literal(gold_url)}/forward_curve/**/*.parquet')
        GROUP BY 1, 2, 3
    """).fetchall()
    data_end = max(r[4] for r in floors)  # r[4] = last_search per curve

    matured: set[tuple[str, str, date]] = set()
    for o, d, dep, min_lead, _last in floors:
        if dep <= data_end or min_lead <= MATURITY_MIN_LEAD:
            matured.add((o, d, dep))

    snaps = snaps.copy()
    keys = cast(
        "list[tuple[str, str, date]]",
        list(
            zip(
                snaps["origin"],
                snaps["destination"],
                snaps["dep_date"],
                strict=True,
            )
        ),
    )
    prices = [float(p) for p in snaps["price_min"].tolist()]
    fmins = [None if pd.isna(f) else float(f) for f in snaps["future_min"].tolist()]

    ys: list[int] = []
    keep: list[bool] = []
    for k, price, fmin in zip(keys, prices, fmins, strict=True):
        if k not in matured or fmin is None:
            keep.append(False)
            ys.append(0)
            continue
        keep.append(True)
        ys.append(1 if fmin < price * (1 - drop_threshold) else 0)
    snaps["y_drop"] = ys
    snaps["horizon"] = 0  # dummy: B predicts at t, not t+h; kept for matrix parity
    return snaps[keep]
