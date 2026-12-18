# gha-lakehouse: an open-source ecosystem lakehouse on Databricks

GitHub public event history from [GH Archive](https://www.gharchive.org/) is ingested into a medallion lakehouse on **Databricks Free Edition** (Unity Catalog, Delta Lake, Auto Loader, Lakeflow). There it becomes a star schema that answers concrete questions about open-source projects. Everything runs at **$0**.

> **Status:** Phase 1 of 9 (scaffolding, CI, platform probes). Numbers marked **X** are not measured yet. Every number in this README comes from a command in this repo.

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
| 1 | Scaffolding, CI, Docker dev image, Free Edition probes | in progress |
| 2 | Ingestion: downloader, sampling, manifest, Volume upload, backfill | not started |
| 3 | Unity Catalog layout and bronze (Auto Loader) | not started |
| 4 | Silver: typed tables, MERGE dedup, bots, CDF | not started |
| 5 | Gold star schema, CDF incremental build | not started |
| 6 | Data quality: contracts, checks, gating | not started |
| 7 | Asset Bundles (dev/prod) and GitHub Actions CD | not started |
| 8 | Benchmarks, observability, failure drills | not started |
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

The Databricks steps need a Free Edition workspace and a PAT in `.env`. See `.env.example`.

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
