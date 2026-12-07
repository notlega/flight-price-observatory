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
