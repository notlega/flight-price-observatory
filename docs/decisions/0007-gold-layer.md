# ADR-0007: Gold layer design

## Status

Accepted

## Context

The gold tier (analytics over silver, read-only) is implemented per [docs/gold_layer.md](../gold_layer.md). Design must rest on measured data facts, not assumptions. Profiled at design time (2026-12-07): 3,853 files, 2.16 GB, **66.5M rows**, **145 runs** (2026-07-11 → 2026-12-05), 18 destinations (16-route catalog + one-off HKG backfill), 17 origins (SIN + 16 destinations).

Measured facts driving the design:

- **Null fares are 20.4%** (13.6M rows), not the ~10% the runbook assumed. Uniform across lead buckets (19–21% everywhere) — but **trending up over time**: Aug 16.8% → Dec 27.1%. Null-price rows carry full offer metadata (100% duration/stops, 82.6% airline): offers exist, fares were never quoted.
- **Currency leakage:** ~4.6K rows in 17 non-SGD currencies (proxy-locale leakage past the SGD request); 13.6M rows have NULL currency (the null-fare rows).
- **Within-run dedup is a no-op:** `distinct (run_ts, itinerary_id) == row count` exactly. Real repetition is cross-run: 35.5M unique `booking_token`s across 66.5M (token, run) slots (~1.9× each) — the longitudinal signal, not noise.
- **`flight_type` is NULL for 6.6M backfill rows** (schema-lean JSONL era); scheduled runs always populate it. Backfill also contains 2.65M correctly-labelled ROUND_TRIP rows.
- **Backfill lead coverage is deep-lead-heavy** (10.3M of 15.3M priced backfill rows at 91+ days) — usable for early lead curves.
- **Run density is uneven** (41 runs Aug with backfill overlap, ~28/month after, 6 permanent gap days) and **lead coverage differs by run family** (full = 0–270d; w30/w60/w90 = 0–30/0–60/0–90d).
- Runs crossing midnight leave `searched_at::date` ≠ run date (documented midnight caveat).

## Decision

1. **Single base view** applies the golden rules once:
   - `price_present = true` only;
   - `currency = 'SGD'` only;
   - dedup on `(run_ts, itinerary_id)` — evidence says no-op, kept as a contract guard;
   - direction split `OUTBOUND` / `RETURN` / `ROUND_TRIP` — never mixed in one metric.
2. **One-way/round-trip split uses `return_date IS NULL`, never `flight_type`** (NULL in 6.6M backfill rows).
3. **Lead-time analysis is per run family** (full vs w30/w60/w90); families are never pooled across differing coverage.
4. **Every gold cell carries support counts** (`n_offers`, `n_fares`, `n_runs`); cells below a minimum fare support are suppressed rather than reported.
5. **`lead_days` is trusted as materialized** — never recomputed from `searched_at` (midnight-caveat drift).
6. **HKG is excluded** from gold tables (single frozen backfill snapshot, outside the route catalog).
7. **Era flag (`era = backfill | scheduled` via `run_ts < '20260818'`)** accompanies trend-facing tables so the two measurement regimes are separable.
8. **Implementation shape:** SQL builders in `collector/gold.py` (mirrors `collector/silver.py`), `python -m cli gold` subcommand, output Parquet (zstd, partitioned `origin=X/destination=Y/`) under `gold/<table>/` in the R2 bucket, TDD with date-independent fixtures.
9. **Local dev data:** `scripts/sync_silver.py` (idempotent, parallel boto3 sync of `silver/` → `storage/silver_r2/`).

## Consequences

**Positive**

- Aggregates are correct by construction (currency, direction, era, dedup) instead of correct by convention.
- Support counts make thin cells visible — deep-lead and sparse-month conclusions stay honest.
- Cross-run fare repetition becomes a feature (forward curves), not a dedup hazard.

**Negative**

- ~20% of rows are excluded by the null-fare rule; offer-count metrics must not be read as price metrics.
- Rising null-fare share is a pipeline-side concern (owner: @notlega) that gold can only monitor, not fix.
- Per-family lead curves fragment the data; deep-lead cells outside full runs do not exist by design.

## Alternatives considered

- **DuckDB httpfs direct from R2** — chosen local sync for dev: no per-query network cost, offline iteration; httpfs remains an option for serverless contexts.
- **`flight_type` for the fare-type split** — rejected: NULL for the entire backfill era.
- **Pooling run families for lead curves** — rejected: low-lead buckets would carry ~4× the samples of deep-lead buckets, manufacturing an artificial U-curve.
- **Recomputing `lead_days` in gold** — rejected: cross-midnight runs make `searched_at::date` off-by-one vs task-build date.
