---
description: Gold layer implementation runbook — route daily profiles, lead-time curves, forward curves, and spike detection.
author: "@josephyqf"
---

# Gold Layer — Implementation Runbook

Owner: **[@josephyqf](https://github.com/josephyqf)** (consumes Silver, never writes bronze/silver). Gold tables + alert thresholds owned by [@josephyqf](https://github.com/josephyqf). Silver source contract owned by [@notlega](https://github.com/notlega) — breaking schema changes require ADR + notice to the gold owner.

Bronze + Silver are owned by the pipeline. Gold sits on top of Silver only.

## Status (2026-12-07)

Base view implemented (`collector/gold.py`, ADR-0007) with contract tests. Measured corrections to the rules below:

- Null fares are **20.4%** (not ~10%): uniform across lead buckets (19–21%), but trending up monthly (Aug 16.8% → Dec 27.1%) — pipeline-side watch item.
- Within-run dedup by `itinerary_id` is a **measured no-op** (`distinct (run_ts, itinerary_id) == row count`); kept as a contract guard only. Real repetition is cross-run by `booking_token` (~1.9× per fare) — expected, not deduped.
- Fare-type split uses `return_date IS NULL` — `flight_type` is NULL for 6.6M backfill rows.
- Currency: base view filters `currency = 'SGD'` (~4.6K foreign-currency rows leaked past the request).
- Dataset at design time: 66.5M rows, 145 runs (2026-07-11 → 2026-12-05), 18 destinations.

### Deliverable 1 — `route_daily_profile` (implemented 2026-12-07)

Built by `route_daily_profile_sql()` in `collector/gold.py`. One row per `(origin, destination, dep_date, search_date)` over OUTBOUND offers — the "7-day trailing window" from the original spec is a consumer-side roll over this daily table (see ADR-0007: percentiles are non-additive, so daily granularity is the stored artifact). `n_offers` counts all OUTBOUND offers from silver (any currency, priced or not); `n_fares`/price stats are priced-SGD-only; `n_runs` = distinct contributing runs. Real-data check: 186,788 cells, 111 search dates, 98.8% of cells carry ≥20 fares.

Side tables (implemented 2026-12-07): `airline_share` (2.82M rows) and `stops_distribution` (504K rows) via `_share_sql()` — full per-cell distributions, not just top-3 (counts are additive; top-k derives at query time per ADR-0007). Shares are 4dp doubles; `airline` may be NULL for priced fares (~15% of a cell) — presentation concern, not data loss.

### Deliverable 2 — `lead_time_curve` (implemented 2026-12-07)

Built by `lead_time_curve_sql()` in `collector/gold.py`. One row per `(origin, destination, family, fare_type, lead_bucket)` where `family` derives from each run's measured coverage (`max(lead_days)` per `run_ts`: >90 → full, >60 → w90, >30 → w60, else w30 — data-derived, not schedule-hardcoded) and `lead_bucket = lead_days // 7`. Median + `n_fares`/`n_runs` support. Real-data check: 3,506 curve rows (57 full / 32 w30 / 32 w60 / 24 w90 runs); SIN→KUL full-family one-way shows the textbook U-curve — median S$394 at 4–8 weeks lead vs S$473 at 0–6 days and S$537 at 266+ days.

## Data contract (Silver v2, read-only)

- Location: R2 bucket `flights`, prefix `silver/<RUN_TS>/origin=<IATA>/destination=<IATA>/*.parquet` (zstd). ~55 runs, ~740 MB, ~23.6M rows.
- Every file has `origin`, `destination`, `dep_date`, `return_date`, `flight_type`, `searched_at`, `price` (`DECIMAL(12,2)`), `price_present`, `currency`, `duration_minutes`, `stops`, `airline`, `booking_token`, `run_ts`, `lead_days`, `direction`, `itinerary_id`.
- Ingest patterns:
  - DuckDB `httpfs` with presigned URLs (S3 API), or
  - `aws s3 sync` (region `auto`, endpoint `https://<account>.r2.cloudflarestorage.com`), or
  - full rip to local Parquet then `read_parquet('**/*.parquet')` (partition columns materialized, `hive_partitioning` not required).

## Golden rules

1. **Price stats only where `price_present = true`** (null fares ≈10%). Averages over null prices are wrong.
2. **Split `direction`** — `OUTBOUND` (SIN→X) ≠ `RETURN` (X→SIN) fares; `ROUND_TRIP` rows carry the paired outbound+return fare (one row, `return_date` populated). Never mix directions in a "route price" metric.
3. **Dedup by `itinerary_id`** before min/max aggregates (same fare re-appears across `searched_at` ticks day of run). `itinerary_id` is MD5(searched_at, booking_token, flight_type) and is the outbound↔return pairing key.
4. **`lead_days`** = `dep_date − searched_at::date` (0..270). It is the advance-purchase dimension; bucket it.
5. Money stays `DECIMAL`; round to 2dp at output, never float.
6. Respect known gaps — see [Known Data Gaps](index.md#known-data-gaps). No 0818/0826/0831 data, ever.

### Deliverable 3 — `forward_curve` (implemented 2026-12-07)

Built by `forward_curve_sql()` in `collector/gold.py`. One row per `(origin, destination, dep_date, search_date)` with the day's `price_min`, the running `min_fare_so_far` (cheapest-ever as of that date — the purchase-now signal), and `n_fares` support. OUTBOUND only (matches all gold tables; RETURN legs are a trivial extension). Consumers derive slope/buy-now as `price_min / min_fare_so_far - 1`. Real-data check: 186,432 rows; SIN→PEK on 2026-12-06 sits +316% above its floor (S$1,240 vs S$298) — the signal fires.

## Deliverables (proposed gold tables, DuckDB)

Store under `gold/` in same R2 bucket, zstd, partitioned `origin=X/destination=Y/`.

### 1. `route_daily_profile`
Per `(origin, destination, dep_date)` over a 7-day trailing window:
- `n_offers`, `n_fares` (price_present), `min/p25/median/p75/max price`
- `airline_share` top-3, `stops_distribution`
- Builder: filter `direction = 'OUTBOUND'`, `price_present`, dedup `itinerary_id`; group by `(origin, destination, dep_date)`.

### 2. `lead_time_curve`
Per `(route, lead_days_bucket)` where bucket = 7-day bands over 0–270:
- median fare by lead band → *"when to book"* chart (U-curve: cheapest far out, rises near date).
- Split one-way vs round-trip.

### 3. `forward_curve`
Per `(route, dep_date)`: series of `min fare` over `searched_at` ascending → cheapest-ever price for a given travel date; slope/flatness = purchase-now signal.

### 4. `price_spike_warning`
Per `(route, dep_date)`: current median vs trailing-90-day rolling median (same week-of-departure); flag when > +X% (start X=25). Surface as alert table; suppress during festive known peaks initially.

### Deliverable 4 — `price_spike_warning` (implemented 2026-12-07)

Built by `spike_warning_sql()` in `collector/gold.py`. Evaluates the latest search date only: current median per OUTBOUND cell vs trailing-90-day baseline median of the same calendar week-of-departure (baseline excludes the eval day). Defaults: flag above +25%, `min_current_fares` 5, `min_baseline_fares` 20 — `flagged` is NULL (never FALSE) when unsupported or baseline-free. Real-data check (eval 2026-12-06, a w30 run): 422 cells, 123 flagged; top: SIN→PEK +183%, SIN→KUL +162%, TPE +145%. Known quirk: recent TPE-route rows carry unmapped airport names (`Taiwan Taoyuan International Airport` instead of `TPE`) — silver-side transform mapping gap, not gold's.

## Suggested first query (sanity)

```sql
SELECT origin, destination, dep_date,
       count(*)                      AS n_offers,
       count(*) FILTER (WHERE price_present) AS n_fares,
       median(price)                 AS price_median
FROM read_parquet('silver/**/*.parquet')
WHERE direction = 'OUTBOUND' AND price_present
  AND run_ts = (SELECT max(run_ts) FROM read_parquet('silver/**/*.parquet'))
GROUP BY 1, 2, 3
LIMIT 20;
```

## Notes / caveats
- Full-window ("full") runs cover 270d; windowed runs (w30/w60/w90) cover subsets — lead-time coverage per `run_ts` varies. Compare within same `run_ts` family for fair curves.
- One run/day; samples are sparse after 90d lead for daily windows.
- Reverse legs (`RETURN`) are legitimate X→SIN fares returned by the engine — keep them for X→SIN analytics, exclude from SIN→X route metrics.