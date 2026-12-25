---
description: Auto-collect, store, and analyse historical airfare data across 15 Asian routes from Singapore. Longitudinal dataset for trend analysis and ML.
author: "@notlega"
---

# Flight Price Observatory

Auto-collect, store, analyse historical airfare data. SIN -> 16 Asian destinations. Build longitudinal dataset for trend analysis + ML.

Unlike normal flight search (show current price), this snapshots prices over time -> spot patterns across booking windows, seasons, airlines, routes.

## Table of Contents

- [Objectives](#objectives)
- [System Architecture](#system-architecture)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Installation](#installation)
- [Running Locally](#running-locally)
- [Roadmap](#roadmap)
- [Ownership](#ownership)
- [Contributing](#contributing)
- [License](#license)

## Objectives

**Build historical airfare dataset.** Automated pipeline, periodic snapshots, growing dataset for long-term analysis.

**Scalable pipeline.** Modular ingestion + validation + storage. Modern data engineering.

**Cloud data lake.** Raw bundles in GitHub Releases (bronze), processed Parquet in Cloudflare R2 (silver). Immutable, queryable, versioned.

**Exploratory analysis.** Price trends, seasonal patterns, airline comparison, booking window behaviour.

**Predictive analytics.** Prep for ML: price forecasting, anomaly detection, booking recommendations.

**Extensible design.** Provider-agnostic. Add routes, providers, analytics without rewiring core.

## System Architecture

Six layers:

**Scheduler.** GitHub Actions cron, 4-day cycle at 05:30 SGT (see [ADR-0006](./decisions/0006-scheduling.md)). No manual intervention.

**Data collection.** Provider abstraction layer (`BaseProvider` interface). Currently: `GoogleFlightsProvider` — SIN to 16 Asian destinations across Southeast Asia (KUL, CGK, BKK, HKT, DPS, MNL, SGN, HAN), East Asia (NRT, KIX, HND, TPE), and China (PVG, PEK, PUS). Swap or add providers without touching pipeline.

**Routes.** `RouteCatalog` (`collector/routes.py`) defines 16 destinations out of SIN. Each date in the search window generates 32 one-way tasks (SIN->dest and dest->SIN) plus 3 round-trip tasks per SIN-origin route (return offsets 7, 14, 21 days) — 80 searches per route/date, 21,680 per full 271-day window.

> **Midnight caveat.** Runs crossing midnight keep only future dates after rollover: a run started 23:50 builds today's tasks, which become invalid at 00:00 and fail as `DATA` (no proxy blame); any rebuild after rollover skips past dates entirely. Past dates are unsearchable by definition — losing up to a day at the boundary is by design.

```mermaid
flowchart TD
    CLI["python -m cli search --start YYYY-MM-DD --max-days 30"]
    REG["ProviderRegistry"]
    PROV["GoogleFlightsProvider"]
    PIPE["BulkSearchPipeline"]

    CLI --> REG --> PROV --> PIPE

    PIPE --> ROT["ProxyRotator<br/>2-phase validate TCP|HTTP echo, weighted select"]
    PIPE --> RL["RateLimiter<br/>adaptive token bucket, halve on 429 burst, double on clean 60s"]
    PIPE --> SQL["SQLite aiosqlite<br/>upsert intermediary, track retries"]
    PIPE --> RETRY["Retry loop x3<br/>cumulative attempt budget (retries <= r x 3)"]
    SQL --> CONV["cli convert<br/>SQLite -> JSONL, DB retained"]

    CONV --> OUT["storage/raw/search_YYYYMMDD_HHMMSS.jsonl"]
    OUT --> GZ["gzip -> cycle GitHub Release (bronze)"]
    OUT --> TF["cli transform<br/>DuckDB -> Parquet silver"]
    TF --> R2["R2 (silver)"]
```

Details: [docs/architecture.md](./architecture.md), [docs/design.md](./design.md), [docs/data-model.md](./data-model.md).

**Validation + transformation.** Schema validation, type checking, dedup, normalisation, enrichment. Separate raw from processed.

**Data lake.** Bronze: one GitHub Release per cycle (`bronze-YYYYMMDD`, tag `cycle-YYYYMMDD`) carrying the gzipped JSONL bundle from each of the 4 runs. Silver: Parquet (partitioned by `origin=X/destination=Y`) uploaded to R2 under `silver/<RUN_TS>/`. Gold (aggregated analytics) later. Immutable raw tier enables reprocessing.

### Data Tiers

**Bronze (GitHub Releases).** Raw JSONL gzipped, one asset per daily run. Release naming: `bronze-YYYYMMDD` (display name), tag `cycle-YYYYMMDD` (cycle start date). 4-day cycle: day 0 = full window (270d), day 1 = w30, day 2 = w60, day 3 = w90 + publish. Draft releases accumulate assets across cycle days; published on day 3.

**Silver (Cloudflare R2).** Parquet files, Hive-partitioned: `silver/<RUN_TS>/origin=<IATA>/destination=<IATA>/*.parquet`, zstd compressed. Conformed schema (silver v2) — partition columns are materialized into the files (DuckDB `PARTITION_BY` strips them at write; the transform re-injects them):

| Column | Type | Notes |
|--------|------|-------|
| `origin`, `destination` | VARCHAR | IATA; present as file columns **and** partition dirs |
| `dep_date`, `return_date` | DATE | `return_date` NULL for one-way |
| `flight_type` | VARCHAR | `ONE_WAY` \| `ROUND_TRIP` |
| `searched_at` | TIMESTAMP | when the fare was queried |
| `price` | DECIMAL(12,2) | 2dp, local currency (SGD observed) |
| `price_present` | BOOLEAN | false when fare unavailable (≈20% of rows) |
| `currency` | VARCHAR | ISO 4217 |
| `duration_minutes` | INTEGER | |
| `stops` | INTEGER | |
| `airline` | VARCHAR | display name (IATA code lives inside `booking_token`) |
| `co2_emissions_g` | INTEGER | |
| `emissions_tag` | VARCHAR | lower / medium / higher |
| `booking_token` | VARCHAR | opaque fare token |
| `run_ts` | VARCHAR | `YYYYMMDD_HHMMSS` collection run id |
| `lead_days` | INTEGER | `dep_date − searched_at` (advance-purchase window) |
| `direction` | VARCHAR | `ROUND_TRIP` \| `OUTBOUND` (SIN→X) \| `RETURN` (X→SIN) \| `OTHER` |
| `itinerary_id` | VARCHAR | MD5(searched_at, booking_token, flight_type) — dedup/fare-pair key |

Querying: target the silver prefix directly; `origin`/`destination` are real columns, so `hive_partitioning` is not required (still harmless). Ingest via DuckDB `read_parquet('s3://.../**/*.parquet')` / `httpfs`, or `aws s3 sync`.

Totals: ~145 runs, ~3,850 files, ~2.1 GB, ~66M rows as of Dec 2026, growing every 4-day cycle (v2 re-projection from bronze recovered ~10% null-price rows that v1 backfill had dropped). 18 unique destinations: the 16-route catalog (SIN → KUL/CGK/BKK/HKT/DPS/MNL/SGN/HAN/NRT/KIX/HND/TPE/PVG/PEK/ICN/PUS) plus HKG, captured once by a backfill run outside the catalog.

**Backfill.** Historical local JSONL (Jul 11 — Aug 17, 43 files) uploaded to R2 silver + GitHub release `backfill-archive` (43 bronze gz assets). Covering pre-schedule data gap.

### Known Data Gaps

| Date | Bronze | Silver | Cause |
|------|--------|--------|-------|
| 2026-08-18 | — | — | First scheduled cycle day; Export step crashed (missing `storage/raw/`, step-order bug since fixed) |
| 2026-08-19 | ✅ | ✅ | Bronze always present; silver backfilled from bronze |
| 2026-08-26 | — | — | Aug 26 cron never ran |
| 2026-08-31 | — | — | Aug 31 cron delayed past midnight; cycle day shifted (date guard shipped) |
| 2026-09-02 | — | — | w90 collected but release-verify step failed early (since fixed); cache save failed before upload |
| 2026-09-03 | — | — | day0 (full) run failed; departure dates re-covered by cycle-20260907 |
| 2026-09-06 | — | — | day3 w90 upload hit immutable-release 422 (create-step published prematurely; fixed by draft-always + per-day cache key) — recoverable dates re-covered by cycle-20260907 |
| 2026-12-23 | ✅ | ✅ (recovered) | verify step false-failed on a draft release (releases-by-tag endpoint excludes drafts); w60 raw uploaded fine, silver re-published locally from the asset — fix: draft-proof verify with retry |

Missing days are permanent where noted: past booking-window dates are unsearchable, so a failed/lost run cannot be re-collected. 0818/0826/0831/0902 have neither bronze nor silver. Draft releases: `bronze-20260830` holds full (0830) + w60 (0901), but lost w30 (0831) + w90 (0902); `bronze-20260903` holds w30 (0904) + w60 (0905), but lost day0 full (0903) + w90 (0906) — re-covered by cycle-20260907.

**Known data quirks.** Silver-side issues flagged to the silver owner:

- ~~Recent TPE rows store the full airport name~~ — fixed 2026-12: mapping added to `collector/airports.py`, affected silver runs re-keyed from bronze, gold regenerated.
- Null-price share is climbing (Aug ~17% -> Dec ~27%): diagnosed as Google Flights returning unpriced one-way schedules for Vietnam Airlines, China Eastern, Garuda and Malindo — see [analysis/null-price-drift.md](./analysis/null-price-drift.md). Not a pipeline bug.
- A small share of rows carries non-SGD currencies (proxy-locale leakage) — filter on `currency` when analysing prices.

**Analytics.** DuckDB SQL queries against Parquet. Route comparisons, seasonal trends, booking window analysis. Gold layer — **implemented Dec 2026** (see [docs/gold_layer.md](./gold_layer.md) + [ADR-0007](./decisions/0007-gold-layer.md)): six tables — `route_daily_profile` (+ `airline_share`, `stops_distribution`), `lead_time_curve`, `forward_curve`, `price_spike_warning` — built by `cli gold`, published via `cli publish --tier gold` to `gold/<table>/` in the R2 bucket.

**Presentation.** Dashboard -- marimo + Plotly (route explorer + spike board). Decoupled from pipeline. Consumes processed datasets only.

## Technology Stack

| Component       | Technology        | Why                                         |
|-----------------|-------------------|---------------------------------------------|
| Language        | Python 3.14+      | One language, entire stack                  |
| HTTP            | curl_cffi         | TLS fingerprint spoofing, browser impersonation |
| Proxy fetch     | httpx             | Pull proxy lists from 15 high-yield sources |
| SQLite          | aiosqlite         | Async intermediary storage, upsert + retry  |
| Flights API     | fli               | Google Flights internal API wrapper         |
| Progress        | log lines         | Periodic %/rate/ETA progress in logs       |
| Scheduler       | GitHub Actions    | Cron, no infra                              |
| Package mgmt    | uv                | Fast, reproducible                          |
| Testing         | pytest + ruff + basedpyright + coverage | 359 tests, 97% cov |
| Storage         | Cloudflare R2     | S3-compatible, free 10 GB, pay after        |
| Query           | DuckDB            | SQL over Parquet, no server                 |
| ML              | scikit-learn      | Fare-level + floor-drop forecasting (hist-GB) |
| Viz             | marimo + Plotly   | Interactive dashboard (`marimo run dashboard/views/`) |

> **Note:** `fli` v0.9.0 has a parser bug ([#223](https://github.com/punitarani/fli/issues/223)) causing zero flights on routes with accented characters. Pinned to [PR #224 branch](https://github.com/punitarani/fli/pull/224). Monitor upstream for merge — switch back to PyPI release when available.

## Project Structure

```
flight-price-observatory/
+-- .github/
|   +-- workflows/          # ci.yml (lint + test), collect.yml (scheduled collection)
+-- cli/                    # CLI entry points (search, convert, transform, publish, gold)
+-- dashboard/              # marimo views over the gold tier (data seam + views/)
+-- forecasting/            # dual-target ML over gold (dataset, backtest, model, predict)
+-- collector/              # core package: providers, services, models
|   +-- providers/          #   one dir per flight data source (BaseProvider)
|   +-- services/           #   pipeline + rate limiter
|   +-- models/             #   domain objects
+-- storage/                # runtime data (gitignored outputs)
|   +-- raw/                #   final JSONL
|   +-- db/                 #   transient SQLite state
|   +-- logs/               #   run logs (gitignored)
|   +-- silver/             #   Parquet output of `cli transform`
|   +-- proxy_cache.json    #   proxy pool cache (gitignored)
+-- docs/                   # architecture, design, data model, ADRs
+-- tests/                  # mirrors collector/ module structure
|   +-- libs/               #   factories + fakes (shared test helpers)
+-- pyproject.toml
+-- README.md
```

### cli/

CLI commands. `__main__.py` dispatches via argparse subparsers. Add commands by adding module + registering subparser.

### collector/

Core collection logic. Provider-agnostic pipeline. New provider = new file under `providers/` implementing `BaseProvider`.

### storage/

`raw/` -- final JSONL output. `db/` -- SQLite search state (always kept; retries/`--continue` read it). `silver/` -- Parquet output of `cli transform`. `gold/` -- local output of `cli gold` (published to R2 `gold/<table>/`). Local silver sync cache lives in `silver_r2/`.

### dashboard/

Marimo views over the gold tier (read-only). `dashboard/data.py` is the pytest-covered query seam; `dashboard/views/` holds one notebook per view — currently the route explorer (lead-time curve, forward curve, KPIs) and the spike board (alerts vs 90-day baseline). Run `uv run marimo run dashboard/views/` and open http://localhost:2718. Add a view by adding a notebook file.

### forecasting/

Dual-target ML over the gold tier (ADR-style notes in the ML PR): Head A predicts the min fare at a horizon (naive at h=7, hist-GB model at h=14/30 — walk-forward backtested against the naive baseline); Head B (experimental) classifies whether a cheaper fare will appear after today. `uv run python -m cli forecast --train` writes artifacts to `storage/models/`; `--predict` serves route-date forecasts. The dashboard overlays both.

## Getting Started

### Prerequisites

- Python 3.14+
- Git
- uv

```
git clone https://github.com/notlega/flight-price-observatory.git
cd flight-price-observatory
uv sync
```

No env vars needed for local collection. R2 upload requires credentials when configured.

## Installation

```
uv sync
```

## Running Locally

```
# Search next 270 days
uv run python -m cli search

# Custom window
uv run python -m cli search --start 2026-07-11 --max-days 90

# Currency + rate/concurrency tuning
uv run python -m cli search --currency USD --rate 5 --workers 10

# Verbose debug (global flag, before or after subcommand)
uv run python -m cli -v search
uv run python -m cli search --verbose

# Convert existing SQLite state to JSONL (DB is always kept)
uv run python -m cli convert

# Convert a specific state file
uv run python -m cli convert storage/db/search_state.db --output /tmp/out.jsonl

# Transform raw JSONL to Parquet (silver), Hive-partitioned by route
uv run python -m cli transform --input storage/raw/search_20260817_040546.jsonl

# Build gold analytics tables from local silver Parquet (sync via scripts/sync_silver.py)
uv run python -m cli gold

# Publish silver to Cloudflare R2 (env: R2_ACCOUNT_ID, R2_ACCESS_KEY_ID,
# R2_SECRET_ACCESS_KEY, R2_BUCKET)
uv run python -m cli publish

# Publish gold tier to R2
uv run python -m cli publish --tier gold

# Run the dashboard (marimo gallery: route explorer + spike board)
uv run marimo run dashboard/views/

# Train forecast models (writes storage/models/ artifacts)
uv run python -m cli forecast --train

# Predict a route-date (naive at h=7, model at h=14/30, drop probability)
uv run python -m cli forecast --predict --origin SIN --destination KUL --dep-date 2027-01-06

# Run tests + lint
uv run pytest
uv run lint
```

`search` flags:

| Flag        | Default | Description          |
|-------------|---------|----------------------|
| `--start`   | today   | Start date (YYYY-MM-DD) |
| `--max-days`| 270     | Days ahead from start |
| `--currency`| SGD     | Currency code for pricing |
| `--rate`    | 200     | Requests per second  |
| `--workers` | 50     | Max concurrent searches |
| `--continue`| False   | Retry only failed tasks from the existing DB (`--start`/`--max-days` ignored) |
| `-v`        | False   | Debug logging (global, also after subcommand) |

`convert` flags:

| Flag        | Default | Description          |
|-------------|---------|----------------------|
| `db` (positional) | `storage/db/search_state.db` | SQLite state file |
| `--output`  | auto    | Output JSONL path (`storage/raw/search_YYYYMMDD_HHMMSS.jsonl`) |

`transform` flags:

| Flag        | Default | Description          |
|-------------|---------|----------------------|
| `--input`   | latest `storage/raw/search_*.jsonl` | Raw JSONL path |
| `--output`  | `storage/silver/<timestamp>` | Parquet output directory |

`publish` flags:

| Flag        | Default | Description          |
|-------------|---------|----------------------|
| `--tier`    | `silver` | Tier to upload: `silver` or `gold` (sets input default and key prefix) |
| `--input`   | per-tier | Parquet directory to upload (`storage/silver` / `storage/gold`) |

`gold` flags:

| Flag        | Default | Description          |
|-------------|---------|----------------------|
| `--input`   | `storage/silver_r2` | Local silver Parquet directory (sync via `scripts/sync_silver.py`) |
| `--output`  | `storage/gold` | Output directory for gold tables |

## Roadmap

- [x] Provider abstraction layer ([@notlega](https://github.com/notlega))
- [x] Automated data collection with proxy rotation ([@notlega](https://github.com/notlega))
- [x] SQLite intermediary + retry loop ([@notlega](https://github.com/notlega))
- [x] Google Flights provider (15 SIN<->Asia routes) ([@notlega](https://github.com/notlega))
- [x] Adaptive collection schedule (4-day cycle: full 0-270d, then 0-30d/0-60d/0-90d — see ADR-0006) ([@notlega](https://github.com/notlega))
- [x] Bronze bundles in GitHub Releases (gzip) + R2 upload of silver Parquet ([@notlega](https://github.com/notlega))
- [x] Bronze->silver Parquet transformation (DuckDB) ([@notlega](https://github.com/notlega))
- [x] Gold layer: DuckDB analytical tables — route profiles, lead curves, forward curves, spike alerts ([@josephyqf](https://github.com/josephyqf))
- [x] Interactive dashboard — marimo gallery (route explorer, spike board) ([@josephyqf](https://github.com/josephyqf))
- [x] Price forecasting ML models — fare-level regression (h=14/30 beat naive by 6–15% in walk-forward backtest) + floor-drop classifier; v1, 5 months of history ([@josephyqf](https://github.com/josephyqf))
- [ ] Additional providers ([@notlega](https://github.com/notlega))

## Ownership

| Component | Owner | Notes |
|-----------|-------|-------|
| Bronze pipeline — collector, provider, workflow/cron, releases | [@notlega](https://github.com/notlega) | ADRs 0003–0006 |
| Silver — transform schema, R2, backfill/reprocess | [@notlega](https://github.com/notlega) | silver v2 contract |
| Gold layer — route profiles, lead curves, forward curve, spike warnings | [@josephyqf](https://github.com/josephyqf) | [runbook](./gold_layer.md) |
| Dashboard + forecasting/ML | [@josephyqf](https://github.com/josephyqf) | roadmap open items |
| Docs / ADRs | shared | touch → update |

Gold consumes Silver read-only (never writes bronze/silver). Silver schema changes are a [@notlega](https://github.com/notlega) decision and require an ADR; notify the gold owner on breaking changes.

## Contributing

1. Open issue proposing change
2. Discuss architecture changes before code
3. Feature branch from main
4. `uv run pytest` pass before PR
5. Match code style (ruff)
6. ADR in `docs/decisions/` for major decisions

## License

See `LICENSE` file. Contributors agree to same terms.
