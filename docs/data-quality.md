# Data quality

Code: [`src/gha_lakehouse/quality/`](../src/gha_lakehouse/quality/). It consists of:
- `checks.py`: check functions;
- `contract.py` + `contracts/*.yml`: data contracts;
- `runner.py`: layers, results, gating.

It is a small, dependency-free framework (PySpark + PyYAML), so the same code runs in local tests and in a Databricks job task. Results are stored in `ops.dq_results`, and a failed `error` check stops the chain ([runbook](runbook.md)).

## Contracts

There is one YAML file per table:
- `bronze.gha_events`;
- `silver.events_core` and `silver.pull_request_events`;
- `gold.fct_repo_daily_activity` and `gold.fct_pull_request`.

A contract has columns with Spark types, nullability, accepted values (with their own severity), primary key, freshness SLA, owner and grain. From a contract the runner derives:
- `schema_matches_contract` (error): missing, unexpected or retyped columns. If it fails, the other column checks of that table are skipped, because they would only add noise.
- `not_null:<col>` (error) for every non-nullable column.
- `accepted_values:<col>`: severity per column. For example, `events_core.event_type` is `warn`, because the event-type allowlist is a sampling choice (ADR-0002), not a hard rule.
- `unique:<pk>` (error).
- `freshness:<expr>` (warn): `max(expr)` must be within N hours of the reference time. The reference is `now` in production and the window end for a backfill (`--reference`).

## Layer checks (besides contracts)

| Layer | Check | Severity | What it proves |
|---|---|---|---|
| bronze | `reconcile:bronze_rows_vs_manifest_lines_out` | error | every landed hour is in bronze exactly once (rows per `_source_hour` = manifest `lines_out`) |
| bronze | `rate_below:rescued_data` | warn | ≤ 0.1 % of rows have Auto Loader `_rescued_data` (schema drift signal) |
| bronze | `anomaly:hourly_rows` | warn | rows per hour of the latest day vs the 7 days before: \|x − median\| ≤ 4 · 1.4826 · MAD; missing hours are flagged. Skipped with < 24 baseline hours |
| silver | `reconcile:bronze_distinct_ids_vs_silver_plus_quarantine` | error | per event type: distinct castable bronze ids = silver ids + quarantined ids (nothing silently dropped) |
| silver | `reconcile:core_vs_typed_tables` | error | per event type: rows in `events_core` = rows in the typed table |
| gold | `unique:repo_sk`, `unique:repo_id` (current) on `dim_repo` | error | SCD2 integrity |
| gold | `referential:repo_id->dim_repo` on both facts | error | no orphan fact keys |
| gold | `reconcile:gold_stars_vs_silver_watch_started` | error | stars per (repo, day) = silver `WatchEvent started` |
| gold | `reconcile:gold_events_vs_silver_events_core` | error | events per (repo, day) = silver events |

**Quarantine instead of drop:**
- Silver rows with an uncastable id, no repo id, or `created_at` outside [2011-02-12, now + 1 h] go to `silver.quarantine_events` with `_quarantine_reason`.
- The silver reconciliation counts them, so a quarantined row is accounted for, not lost.

## Results and gating

`ops.dq_results` is an append-only log with one row per check per run: `run_id, layer, table, check, severity, status (pass|fail|skip), observed, threshold, details, ts`. The runner writes the results first, then raises `DQGateError` if any `error` check failed.

| How you run it | What a blocking failure does |
|---|---|
| `gha local dq` | exits with code 1 |
| `gha local pipeline` | stops the bronze → dq → silver → dq → gold → dq chain |
| Lakeflow Job (Phase 7) | fails the task, so its dependants do not run |

Dashboard queries for the DQ page ([dashboard](dashboard.md)), each tested against real tables in `test_dq_dashboard_queries_run`:
- [`dq_pass_rate_daily.sql`](../sql/dashboard/dq_pass_rate_daily.sql);
- [`dq_failing_checks.sql`](../sql/dashboard/dq_failing_checks.sql);
- [`dq_rescued_rate_hourly.sql`](../sql/dashboard/dq_rescued_rate_hourly.sql);
- [`dq_missing_hours.sql`](../sql/dashboard/dq_missing_hours.sql).

## Measured (local lake, 4 real hours, 2026-12-20)

`gha local pipeline --reference 2026-01-14T18:00:00` in the dev container:

| Layer | Checks | Passed | Failed | Skipped | Duration |
|---|---:|---:|---:|---:|---:|
| bronze | 12 | 11 | 0 | 1 (anomaly: 4 h of history < 24 h baseline) | 9.2 s |
| silver | 26 | 26 | 0 | 0 | 10.3 s |
| gold | 30 | 30 | 0 | 0 | 4.8 s |

Lakeflow pipeline expectations and the event-log view (`ops.pipeline_dq`) depend on ADR-0003 (pipeline vs job for bronze), which needs the workspace. Status: **X**.
