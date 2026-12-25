# gha-lakehouse: an open-source ecosystem lakehouse on Databricks

[![ci](https://github.com/serdev43-ai/gha-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/serdev43-ai/gha-lakehouse/actions/workflows/ci.yml)

**[Live site](https://serdev43-ai.github.io/gha-lakehouse/)** · [Databricks dashboard](docs/dashboard.md) · [Data model](docs/data-model.md) · [Runbook](docs/runbook.md)

A medallion lakehouse that turns the public GitHub event history ([GH Archive](https://www.gharchive.org/)) into a star schema answering seven questions about open-source projects. It is built for **Databricks Free Edition** (Unity Catalog, Delta Lake, Auto Loader, Lakeflow Jobs, Asset Bundles), runs locally in Docker with the same transforms, and costs **$0**.

> **Where it stands.** The pipeline runs on **Databricks Free Edition** (`dev`): one full week of GitHub, 12–18 January 2026, at a 5 % sample. That is 1 098 991 events, the same number in bronze, silver and gold, with all 61 blocking checks passed. The run that added 163 of the 168 hours took 9 min 22 s. The 90-day backfill, `prod` and the warehouse benchmark are still open: see [Definition of done](#definition-of-done).

![Databricks dashboard: one repository, day by day](docs/img/dashboard-repo.png)

The daily job, with a quality gate after every layer:

![Lakeflow job run: eight tasks, all succeeded](docs/img/job-run.png)

## Who uses this data and why

**Consumer:** the open-source program office of a mid-size software company, meaning the Head of Open Source and a developer-relations analyst. They decide which dependencies to sponsor, which projects are risky to depend on, and which ecosystems are rising.

| # | Question | Gold table | Site page |
|---|---|---|---|
| Q1 | Which repos are trending? Stars in the last 7 days vs the 7 before, with a minimum volume | `mart_trending_repos` | [Trending](https://serdev43-ai.github.io/gha-lakehouse/#/trending) |
| Q2 | What is the daily activity of a repo? | `fct_repo_daily_activity` | dashboard only |
| Q3 | How fast do projects merge pull requests? | `mart_pr_time_to_merge` | [Time to merge](https://serdev43-ai.github.io/gha-lakehouse/#/merge-time) |
| Q4 | Do contributors stay? | `mart_contributor_cohorts` | dashboard only |
| Q5 | Which languages are growing? | `mart_language_trends` | [Languages](https://serdev43-ai.github.io/gha-lakehouse/#/languages) |
| Q6 | Which repos have a dangerous bus factor? | `mart_bus_factor` | [Bus factor](https://serdev43-ai.github.io/gha-lakehouse/#/bus-factor) |
| Q7 | How much of the activity is bots? | `mart_bot_share` | Trending, top row |

The Databricks dashboard has a page for every question ([Trending](docs/img/dashboard-trending.png), [Repo drill-down](docs/img/dashboard-repo.png)). The [static site](https://serdev43-ai.github.io/gha-lakehouse/) is a separate export and currently shows two complete real days, 2026-01-13 and 14: all public repos, 7 060 285 events, 31.7 % of them made by bots ([overview.json](site/public/data/overview.json)). Two days are too short for Q1, Q4 and any weekly trend, and the pages say so.

## Architecture

```mermaid
flowchart TD
    A["GH Archive hourly files<br/>data.gharchive.org/YYYY-MM-DD-H.json.gz"] -->|"downloader: retries, gzip check,<br/>sha256, repo-hash sample, manifest"| B["UC Volume<br/>landing/gharchive/raw + _manifest"]
    B -->|"Auto Loader (cloudFiles)<br/>_rescued_data"| C["bronze.gha_events<br/>1 row per raw line, append-only"]
    C -->|"typed parsing, MERGE dedup,<br/>bot rules, CDF on"| D["silver.*<br/>events_core + per-type tables, actors, repo_names"]
    D -->|"Change Data Feed -> affected keys"| E["gold.*<br/>dims (SCD2 repo), facts, marts Q1-Q7"]
    E --> F["AI/BI dashboard<br/>OSS Ecosystem Pulse"]
    E -->|"small JSON files"| G["Static React site<br/>(GitHub Pages)"]
    I["GitHub Actions<br/>CI, bundle deploy dev/prod, ingest, backfill, pages"] -.-> B
    I -.->|"databricks bundle deploy / run"| J["Lakeflow Jobs<br/>(Asset Bundle)"]
    J -.-> C & D & E
    J -.-> H["ops.*<br/>run log, DQ results, freshness, benchmarks"]
```

| Databricks feature | Used for | Why |
|---|---|---|
| Unity Catalog, Volumes | one catalog per target, landing files, checkpoints, [lineage](docs/img/lineage.png) | dev/prod isolation without separate workspaces ([ADR-0007](docs/adr/0007-deployment-and-auth.md)) |
| Auto Loader | landing → bronze | picks up only new files; unknown fields go to `_rescued_data` |
| Delta MERGE, Change Data Feed | silver dedup, incremental gold | reruns change nothing; gold recomputes only the affected days |
| Time travel, RESTORE | recovery from bad writes | measured in the [failure drills](docs/runbook.md#failure-drills-phase-8) |
| Liquid clustering | `silver.events_core` by `event_date` | chosen from a benchmark ([ADR-0006](docs/adr/0006-table-layout.md)) |
| Lakeflow Jobs, Asset Bundles | daily DAG, backfill, maintenance, dashboard | everything in git, two targets ([ADR-0008](docs/adr/0008-orchestration.md)) |
| AI/BI dashboard | seven pages, one per question group and data quality | generated from [`sql/dashboard/`](sql/dashboard/) ([docs](docs/dashboard.md)) |

Ingestion runs outside Databricks (GitHub Actions, or the same command locally). A probe showed that serverless can reach GH Archive, but downloading there would spend the daily compute quota and depend on an unpublished allowlist ([ADR-0001](docs/adr/0001-ingestion-location.md)).

## Data model

```mermaid
erDiagram
    dim_repo ||--o{ fct_repo_daily_activity : repo_id
    dim_repo ||--o{ fct_pull_request : repo_id
    dim_repo ||--o{ fct_contributor_monthly : repo_id
    dim_actor ||--o{ fct_contributor_monthly : actor_id
    dim_actor ||--o{ fct_pull_request : author_id
    dim_date ||--o{ fct_repo_daily_activity : event_date
```

| Table | Grain |
|---|---|
| `bronze.gha_events` | one raw line of a landing file |
| `silver.events_core` | one unique event |
| `gold.dim_repo` | one version of a repo name (SCD2 on rename) |
| `gold.fct_repo_daily_activity` | repo × day |
| `gold.fct_pull_request` | pull request |
| `gold.fct_contributor_monthly` | person × repo × month, bots excluded |

Every table, column and metric definition: [docs/data-model.md](docs/data-model.md).

## How to run

You need Docker. No Databricks account is needed for the demo:

```bash
make up          # dev image: Python 3.12, Java 17, uv, Databricks CLI
make test
make local-demo  # 4 real hours -> bronze -> silver -> gold with data-quality gates
```

The site, with the data committed in the repo (Node 22.12 or newer):

```bash
cd site && npm ci && npm run dev
```

With a Free Edition workspace, sign in once with `databricks auth login` inside the container (`make sh`), or put a token in `.env` (see [.env.example](.env.example)). Then:

```bash
make deploy-dev                                        # catalog, schemas, volumes, jobs, dashboard
make run-backfill START=2025-12-01 END=2025-12-08
```

`make help` lists the rest, including benchmarks, drills and the site export. CD is described in [ADR-0007](docs/adr/0007-deployment-and-auth.md). The workflows that need secrets or Pages stay off until the matching repo variable is set: `DEPLOY_ENABLED`, `INGEST_HOURLY_ENABLED`, `PAGES_ENABLED`, `SITE_EXPORT_ENABLED`.

## Sizing and sampling

- One hour of the feed is 37.7 MB compressed on average. The 90-day window 2025-12-01 → 2026-03-01 is about 81.5 GB and 320 M events.
- A deterministic 5 % sample by repo hash cuts that to about 3.35 GB and 14 M events. A sampled repo keeps all its events, so numbers per repo stay exact.
- The window ends in March 2026 on purpose: since autumn 2026 the feed is incomplete (no `PushEvent` at all in the November hours measured).

Measurements and formulas: [docs/sizing.md](docs/sizing.md), [ADR-0002](docs/adr/0002-sampling-strategy.md). Platform limits, documented and tried: [docs/free-edition-limits.md](docs/free-edition-limits.md).

## Data quality

- YAML contracts check schema, nulls, keys, accepted values and freshness. Reconciliations compare every layer with the one before it. On 4 real hours, 67 of 68 checks passed and one was skipped for lack of history.
- A failed `error` check stops the chain before the next layer. Results go to `ops.dq_results` and to the dashboard.
- Rows that break hard rules are quarantined with a reason, never dropped.

Details and measured runs: [docs/data-quality.md](docs/data-quality.md).

## Performance

Layout of `silver.events_core`, 7.06 M real events, local Spark, 16 MB target files. File counts are exact; durations were noisy on this machine.

| Layout | Files | Read for one of two days | Read for one repo |
|---|---:|---:|---:|
| hourly appends | 192 | 96 | 192 |
| OPTIMIZE | 20 | 20 | 20 |
| partition by date + Z-ORDER by repo | 20 | 10 | 2 |
| liquid by date and repo | 19 | 18 | 1 |
| **liquid by date (chosen)** | 19 | 10 | 19 |

Gold reads silver by date, so date skipping wins. Method, timings and the warehouse part that is still open: [docs/benchmarks.md](docs/benchmarks.md).

Incremental gold matches a full rebuild exactly: 0 differing rows in 13 tables, checked on 4 real hours and again after two failure drills.

## Reliability

Five failure drills with real output, repeatable with `make drills`:

| Drill | Caught by | Outcome |
|---|---|---|
| Bad deploy doubles the stars | gold reconciliation | RESTORE and rerun, **124 s** from detection to verified |
| An hour is missing | gap report | loaded later, a rerun is a no-op |
| The feed changes its schema | contract on silver | harmless drift absorbed, harmful drift stops the chain |
| Backfill stops halfway | gap report | the same command resumes, 0 duplicates |
| Someone runs DELETE on silver | core vs typed tables check | time travel and RESTORE, 0 differing rows |

The last drill found a real bug in the incremental build. The story, the transcripts and the backfill procedure are in the [runbook](docs/runbook.md). Run log, freshness and alerts: [docs/observability.md](docs/observability.md).

## Cost

Everything used here is free: Databricks Free Edition, GitHub Actions and Pages for a public repo, and GH Archive. On a paid workspace the SQL warehouse, job compute and storage would cost money. To estimate it, read the DBUs per product from `system.billing.usage` ([query](sql/observability/compute_usage_daily.sql)) and multiply by the current [list price](https://www.databricks.com/product/pricing). Free Edition is for non-commercial use only.

What would change with the full feed instead of a sample: [docs/scale-100x.md](docs/scale-100x.md). The same design on Azure, Fabric and AWS: [docs/cloud-mapping.md](docs/cloud-mapping.md).

## Limitations

- **Languages (Q5) are mostly unknown.** GitHub trimmed the feed in October 2025, and only 0.53 % of human activity in the two exported days has a language. The answer needs enrichment from the GitHub API, which is future work.
- **Merge times (Q3) look shorter than they are.** A pull request opened before the window has no measured time. In two days that is 71.2 % of the merged ones.
- **Bot detection is a set of rules.** While building the bus-factor page, 21 of its top 100 repos turned out to be led by unmarked automation accounts, so rules v2 were added ([details](docs/data-model.md#silver)). Some accounts will still be missed.
- **Bus factor (Q6)** counts who pushed or opened the merged pull request. Commit authors are no longer in the feed.
- **Cohorts (Q4)** start with the window, so the first cohort includes people who were already active.
- **A sample hides repos.** With 5 %, a given popular repo is probably absent.

## Definition of done

Done and checked locally or in CI:

- [x] Lint, strict types and tests, in Docker and in CI
- [x] Resumable downloader: retries, integrity checks, manifest, quarantine
- [x] Sizing measured, sampling strategy decided
- [x] Bronze, silver and gold on real hours; idempotent reruns; incremental equals full
- [x] Data contracts, reconciliations and gating
- [x] Layout benchmark on local Spark
- [x] Run log, freshness, five failure drills, runbook
- [x] Asset Bundle with dev and prod, validated offline against the CLI schema
- [x] Dashboard definition in the bundle; every query tested on a local gold layer
- [x] Static site with Playwright, accessibility and phone-width tests, [live on GitHub Pages](https://serdev43-ai.github.io/gha-lakehouse/)

Done in the `dev` workspace:

- [x] Direct-download probe and ADR-0001; most Free Edition limits tried ([list](docs/free-edition-limits.md))
- [x] Deploy to `dev`; Auto Loader and `gha_daily` ran, and a rerun added no rows
- [x] One full week (168 hours) loaded and processed
- [x] Dashboard with daily trends and a working repo filter; screenshots and lineage

Open:

- [ ] Deploy to `prod`, and CD from GitHub Actions
- [ ] Backfill of the 90-day window
- [ ] Lakeflow pipelines vs jobs compared in practice
- [ ] Benchmark on the SQL warehouse
- [ ] Demo GIF
- [ ] Site data refreshed daily from Databricks
- [ ] v1.0.0 release

## More

- **Decisions:** [0001 ingestion location](docs/adr/0001-ingestion-location.md) · [0002 sampling](docs/adr/0002-sampling-strategy.md) · [0003 bronze runtime](docs/adr/0003-bronze-pipeline-vs-job.md) · [0004 silver](docs/adr/0004-silver-modeling.md) · [0005 gold](docs/adr/0005-gold-modeling.md) · [0006 table layout](docs/adr/0006-table-layout.md) · [0007 deployment](docs/adr/0007-deployment-and-auth.md) · [0008 orchestration](docs/adr/0008-orchestration.md)
- **Changes:** [CHANGELOG.md](CHANGELOG.md)
- **License:** [MIT](LICENSE)
