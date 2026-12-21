# gha-lakehouse: an open-source ecosystem lakehouse on Databricks

[![ci](https://github.com/serdev43-ai/gha-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/serdev43-ai/gha-lakehouse/actions/workflows/ci.yml)

GitHub public event history from [GH Archive](https://www.gharchive.org/) is ingested into a medallion lakehouse on **Databricks Free Edition** (Unity Catalog, Delta Lake, Auto Loader, Lakeflow). There it becomes a star schema that answers concrete questions about open-source projects. Everything runs at **$0**.

> **Status:** Phases 1–6 are done locally, Phase 7 (bundle + CD) is written and validated offline, and Phase 8 (layout benchmark, run log, failure drills) is measured locally. Done so far: ingestion, bronze, silver, gold (star schema, marts for Q1–Q7, CDF-incremental build) and data quality (contracts, reconciliations, gating), on delta-spark and real hours. The Databricks parts are waiting for a workspace. Numbers marked **X** are not measured yet. Every number in this README comes from a command in this repo.

## Who uses this data and why

**Consumer:** the "OSS Program Office" of a mid-size software company, meaning the Head of Open Source and a developer-relations analyst. They decide which open-source dependencies to sponsor, which projects are risky to depend on, and which ecosystems are rising.

| # | Question | Gold table |
|---|---|---|
| Q1 | Which repositories are trending right now? Star velocity is stars in the last 7 days vs the previous 7, with a minimum-volume filter. | `mart_trending_repos` |
| Q2 | What is the daily activity of a given repo? Pushes, PRs, issues, stars, forks and unique contributors. | `fct_repo_daily_activity` |
| Q3 | How fast do projects merge pull requests? Median and p90 per repo and per language. | `mart_pr_time_to_merge` |
| Q4 | Do contributors stay? Monthly retention cohorts. | `mart_contributor_cohorts` |
| Q5 | Which languages and ecosystems are growing? | `mart_language_trends` |
| Q6 | Which popular repos have a dangerous bus factor? | `mart_bus_factor` |
| Q7 | How much of the activity is bots? | `mart_bot_share` |

## What the data looks like (measured)

GH Archive changed a lot in 2025–2026 ([docs/sizing.md](docs/sizing.md)):
- **Oct 2025: payload trimming.** Hour files shrank from ~90 MB to ~37 MB, but the event count stayed in the same range. `PushEvent` lost its commit list, and `PullRequestEvent` lost `merged_at`/`created_at`/author. A new `merged` action appeared.
- **Autumn 2026: incomplete feed.** November 2026 hours have ~4.5k events and no `PushEvent` at all.

So the analytical window is **2025-12-01 → 2026-03-01** (complete feed, one stable schema), with a deterministic **5 % repo-hash sample**. That is ~14 M events out of ~320 M ([ADR-0002](docs/adr/0002-sampling-strategy.md)).

## Architecture

```mermaid
flowchart TD
    A["GH Archive hourly files<br/>data.gharchive.org/YYYY-MM-DD-H.json.gz"] -->|"downloader: retries, gzip check,<br/>sha256, repo-hash sample, manifest"| B["UC Volume<br/>landing/gharchive/raw + _manifest"]
    B -->|"Auto Loader (cloudFiles)<br/>_rescued_data"| C["bronze.gha_events<br/>1 row per raw line, append-only"]
    C -->|"typed parsing, MERGE dedup,<br/>bot rules, CDF on"| D["silver.*<br/>events_core + per-type tables, actors, repo_names"]
    D -->|"Change Data Feed -> affected keys -> MERGE"| E["gold.*<br/>dims (SCD2 repo), facts, marts Q1-Q7"]
    E --> F["Databricks AI/BI dashboard"]
    E --> G["Static React site (GitHub Pages)"]
    E --> H["ops.* (ingest runs, DQ results, benchmarks)"]
    I["GitHub Actions<br/>CI, bundle deploy dev/prod, hourly ingest, backfill"] -.-> B
    I -.->|"databricks bundle deploy / run"| J["Lakeflow Jobs + pipeline<br/>(Asset Bundles)"]
    J -.-> C & D & E
```

Where ingestion runs (inside Databricks or in GitHub Actions) is decided from a real probe. See [ADR-0001](docs/adr/0001-ingestion-location.md), which is in progress.

## Project status

| Phase | Scope | Status |
|---|---|---|
| 1 | Scaffolding, CI, Docker dev image, Free Edition probes | done: tests green in Docker and in GitHub Actions; the probe waits for a workspace |
| 2 | Ingestion: downloader, sampling, manifest, Volume upload, backfill | code + tests + real local run done; Volume upload waits for a workspace |
| 3 | Unity Catalog layout and bronze (Auto Loader) | local twin done (file source, same schema); Auto Loader + UC wait for a workspace |
| 4 | Silver: typed tables, MERGE dedup, bots, CDF | done locally: 3 real hours, idempotent rerun proven, 98 % coverage ([data model](docs/data-model.md)) |
| 5 | Gold star schema, CDF incremental build | done locally: incremental = full on 4 real hours (0 differing rows in 13 tables), language enrichment pending ([ADR-0005](docs/adr/0005-gold-modeling.md)) |
| 6 | Data quality: contracts, checks, gating | done locally: 68 checks across 3 layers pass on 4 real hours; a duplicate stops the chain ([data quality](docs/data-quality.md), [runbook](docs/runbook.md)); Lakeflow expectations wait for ADR-0003 |
| 7 | Asset Bundles (dev/prod) and GitHub Actions CD | written: bundle with 3 jobs + schemas/volumes, deploy workflow, ADR-0007/0008; validated offline against the CLI schema. Deploy and runs wait for a workspace |
| 8 | Benchmarks, observability, failure drills | done locally: layout benchmark on 7.06 M real events → liquid `CLUSTER BY (event_date)` for `silver.events_core` ([benchmarks](docs/benchmarks.md), [ADR-0006](docs/adr/0006-table-layout.md)); `ops.job_runs`, `ops.v_freshness`, failure issues ([observability](docs/observability.md)); 5 drills with real output, bad deploy recovered in 124 s ([runbook](docs/runbook.md)). Warehouse numbers wait for a workspace |
| 9 | AI/BI dashboard, static site, final docs | not started |

## How to run

You only need Docker:

```bash
make up          # build the dev image (Python 3.12 + Java 17 + uv) and start the container
make lint typecheck test
make down
```

Without Docker you can use local `uv` (Spark tests need Java 17 and are skipped without it):

```bash
make setup
make test-unit
```

Ingest real hours locally (no Databricks needed, writes to `data/landing/`):

```bash
uv run gha ingest range --start 2026-01-14-14 --end 2026-01-14-17 --sample-pct 5   # done=3
uv run gha ingest range --start 2026-01-14-14 --end 2026-01-14-17 --sample-pct 5   # skipped=3 (idempotent)
uv run gha ingest status --start 2026-01-14 --end 2026-01-15
```

Run bronze and silver on what you ingested (needs Java 17, so run it in the dev container):

```bash
make up
docker compose exec dev uv run gha local bronze    # landing -> bronze.gha_events
docker compose exec dev uv run gha local silver    # bronze -> silver.* (MERGE, CDF)
docker compose exec dev uv run gha local gold      # silver -> gold dims, facts, marts (CDF incremental)
docker compose exec dev uv run gha local dq        # checks -> ops.dq_results, exit 1 on a blocking failure
docker compose exec dev uv run gha local pipeline  # bronze -> dq -> silver -> dq -> gold -> dq
docker compose exec dev uv run gha local counts
```

The Databricks steps need a Free Edition workspace and a PAT in `.env`. See `.env.example`.

```bash
make bundle-check                  # offline: bundle YAML vs `databricks bundle schema`, DAG vs code
make deploy-dev                    # gha ensure-catalog --name gha_dev, then databricks bundle deploy -t dev
make run-daily-dev                 # bundle run gha_daily -t dev
make run-backfill START=2025-12-01 END=2025-12-08
```

Benchmarks and drills (Phase 8):

```bash
make benchmark-local FILE_MB=16     # layout benchmark on data/bench/lake -> docs/benchmarks/*.md|svg
make benchmark WAREHOUSE_ID=<id> DATASET='2026-01-13..14 100%'   # the same on the SQL warehouse
make drills                         # 5 failure drills on a throwaway lake (data/drill)
docker compose exec dev uv run gha local runs        # ops.job_runs
docker compose exec dev uv run gha local freshness   # ops.v_freshness
```

CI/CD: `.github/workflows/deploy.yml` deploys `dev` on every push to `main`, and `prod` on a `v*` tag or a manual run, after the `prod` Environment's reviewer approves (ADR-0007). It stays off until the repo variable `DEPLOY_ENABLED=true` is set.

## Tech choices

| Tool | Why |
|---|---|
| Databricks Free Edition | A real lakehouse platform (UC, Delta, Auto Loader, Lakeflow, AI/BI) at $0 |
| PySpark 4.3.0 + delta-spark 4.5.0 | Local tests of the same transforms. delta-spark 4.5.0 pins `pyspark<=4.3.0` |
| uv | Fast, reproducible installs with a lockfile |
| httpx + tenacity | Streaming downloads with explicit retry, backoff and jitter |
| orjson | Fast line filtering on multi-GB JSON-lines input |
| structlog | JSON logs that can be grepped by run_id |
| pydantic-settings | Typed config. No hardcoded catalog names |
| databricks-sdk | Volume uploads and SQL Statement Execution from Python |
| typer | A small `gha` CLI |
| ruff, mypy (strict), pytest, pre-commit | The same quality gate locally and in CI |
| git-cliff | CHANGELOG generated from conventional commits |
