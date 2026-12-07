"""Gold-tier base view SQL: silver Parquet → golden-rules view (ADR-0007).

Builds the ``gold_base`` view every gold table aggregates from. Applies the
ADR-0007 rules once — priced SGD fares only, within-run dedup guard, era
flag, and a ``fare_type`` derived from ``return_date`` (never ``flight_type``,
which is NULL for the whole backfill era).

Lives outside the CLI so the SQL can be shared with operational scripts.
"""


SCHEDULED_ERA_START = "20260818"


def _sql_literal(value: str) -> str:
    """Escape a value for safe interpolation into a SQL string literal."""
    return value.replace("'", "''")


def base_view_sql(source_glob: str) -> str:
    """Build the ``gold_base`` view definition over a silver Parquet glob.

    Rules (ADR-0007):

    - ``price_present = true`` only — unpriced offers never reach gold.
    - ``currency = 'SGD'`` only — proxy-locale currency leakage is excluded.
    - dedup guard on ``(run_ts, itinerary_id)`` — measured as a no-op on
      production data, kept as a contract guard.
    - ``fare_type`` derived from ``return_date IS NULL`` (one_way / round_trip).
    - ``era`` derived from ``run_ts`` (backfill / scheduled).
    """
    return f"""
        CREATE OR REPLACE VIEW gold_base AS
        SELECT
            origin,
            destination,
            dep_date,
            return_date,
            direction,
            CASE WHEN return_date IS NOT NULL THEN 'round_trip' ELSE 'one_way' END
                AS fare_type,
            searched_at,
            price,
            currency,
            duration_minutes,
            stops,
            airline,
            booking_token,
            run_ts,
            lead_days,
            itinerary_id,
            CASE WHEN run_ts < '{SCHEDULED_ERA_START}'
                 THEN 'backfill' ELSE 'scheduled' END
                AS era
        FROM read_parquet('{_sql_literal(source_glob)}')
        WHERE price_present
          AND currency = 'SGD'
        QUALIFY row_number() OVER (
            PARTITION BY run_ts, itinerary_id
            ORDER BY searched_at, booking_token
        ) = 1
    """


def route_daily_profile_sql(silver_glob: str) -> str:
    """Build the ``route_daily_profile`` table SQL (ADR-0007 deliverable 1).

    One row per ``(origin, destination, dep_date, search_date)`` over OUTBOUND
    offers. ``n_offers`` counts all offers from raw silver (priced or not, any
    currency); fare counts and price stats come from ``gold_base`` (priced SGD
    only, dedup-guarded). Cells with offers but no fares carry NULL price
    stats and ``n_fares = 0``. ``gold_base`` must already exist on the
    connection.
    """
    return f"""
        WITH offers AS (
            SELECT
                origin,
                destination,
                dep_date,
                searched_at::DATE AS search_date,
                count(*) AS n_offers
            FROM read_parquet('{_sql_literal(silver_glob)}')
            WHERE direction = 'OUTBOUND'
            GROUP BY 1, 2, 3, 4
        ),
        stats AS (
            SELECT
                origin,
                destination,
                dep_date,
                searched_at::DATE AS search_date,
                count(*) AS n_fares,
                count(DISTINCT run_ts) AS n_runs,
                MIN(price) AS price_min,
                ROUND(QUANTILE_CONT(price, 0.25), 2)::DECIMAL(12, 2) AS price_p25,
                ROUND(QUANTILE_CONT(price, 0.5), 2)::DECIMAL(12, 2) AS price_median,
                ROUND(QUANTILE_CONT(price, 0.75), 2)::DECIMAL(12, 2) AS price_p75,
                MAX(price) AS price_max
            FROM gold_base
            WHERE direction = 'OUTBOUND'
            GROUP BY 1, 2, 3, 4
        )
        SELECT
            o.origin,
            o.destination,
            o.dep_date,
            o.search_date,
            o.n_offers,
            COALESCE(s.n_fares, 0) AS n_fares,
            s.n_runs,
            s.price_min,
            s.price_p25,
            s.price_median,
            s.price_p75,
            s.price_max
        FROM offers o
        LEFT JOIN stats s
            ON  o.origin = s.origin
            AND o.destination = s.destination
            AND o.dep_date = s.dep_date
            AND o.search_date = s.search_date
    """


def _share_sql(dimension: str) -> str:
    """Build a per-cell composition table over one dimension (airline/stops).

    Counts are additive (ADR-0007: store full distributions, derive top-k at
    query time). Shares are per-(origin, destination, dep_date, search_date).
    ``gold_base`` must already exist on the connection.
    """
    return f"""
        WITH per_value AS (
            SELECT
                origin,
                destination,
                dep_date,
                searched_at::DATE AS search_date,
                {dimension},
                count(*) AS n_flights
            FROM gold_base
            WHERE direction = 'OUTBOUND'
            GROUP BY 1, 2, 3, 4, 5
        )
        SELECT
            *,
            ROUND(
                n_flights::DOUBLE
                / SUM(n_flights) OVER (
                    PARTITION BY origin, destination, dep_date, search_date
                ),
                4
            ) AS share
        FROM per_value
    """


def airline_share_sql() -> str:
    """Build the ``airline_share`` table SQL (ADR-0007 deliverable 1)."""
    return _share_sql("airline")


def stops_distribution_sql() -> str:
    """Build the ``stops_distribution`` table SQL (ADR-0007 deliverable 1)."""
    return _share_sql("stops")


def lead_time_curve_sql(silver_glob: str) -> str:
    """Build the ``lead_time_curve`` table SQL (ADR-0007 deliverable 2).

    Median fare by 7-day lead bucket per route, run family, and fare type —
    the "when to book" curve. Families are derived from each run's measured
    coverage (max lead), never pooled across coverage classes (ADR-0007
    rule 3). ``gold_base`` must already exist on the connection; the glob
    re-reads silver for per-run coverage.
    """
    return f"""
        WITH run_family AS (
            SELECT
                run_ts,
                CASE
                    WHEN max(lead_days) > 90 THEN 'full'
                    WHEN max(lead_days) > 60 THEN 'w90'
                    WHEN max(lead_days) > 30 THEN 'w60'
                    ELSE 'w30'
                END AS family
            FROM read_parquet('{_sql_literal(silver_glob)}')
            GROUP BY run_ts
        )
        SELECT
            origin,
            destination,
            family,
            fare_type,
            lead_days // 7 AS lead_bucket,
            count(*) AS n_fares,
            count(DISTINCT run_ts) AS n_runs,
            ROUND(QUANTILE_CONT(price, 0.5), 2)::DECIMAL(12, 2) AS price_median
        FROM gold_base
        JOIN run_family USING (run_ts)
        GROUP BY 1, 2, 3, 4, 5
    """


def forward_curve_sql() -> str:
    """Build the ``forward_curve`` table SQL (ADR-0007 deliverable 3).

    One row per ``(origin, destination, dep_date, search_date)``: the day's
    minimum fare and the running minimum across search days (cheapest-ever
    as of that date — the purchase-now signal). OUTBOUND only, matching the
    other gold tables; RETURN legs are a trivial extension if needed later.
    ``gold_base`` must already exist on the connection.
    """
    return """
        WITH daily AS (
            SELECT
                origin,
                destination,
                dep_date,
                searched_at::DATE AS search_date,
                MIN(price) AS price_min,
                count(*) AS n_fares
            FROM gold_base
            WHERE direction = 'OUTBOUND'
            GROUP BY 1, 2, 3, 4
        )
        SELECT
            *,
            MIN(price_min) OVER (
                PARTITION BY origin, destination, dep_date
                ORDER BY search_date
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS min_fare_so_far
        FROM daily
    """
