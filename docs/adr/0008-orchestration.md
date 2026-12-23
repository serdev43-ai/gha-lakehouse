# ADR-0008: Orchestration: Lakeflow Jobs triggered by GitHub Actions, DQ tasks as gates

- **Status:** accepted. `gha_daily` ran in the `dev` workspace on 2026-12-23; triggers are still to verify.
- **Date:** 2026-12-20, updated 2026-12-23

## Context

Data arrives as hour files that GitHub Actions uploads to a Volume (ADR-0001). The Databricks side must run bronze → silver → gold with quality gates. Limits: Free Edition has a daily compute quota and at most 5 concurrent job tasks per account.

## Decisions

1. **Lakeflow Jobs**, defined in the bundle (`resources/jobs/`):
   - `gha_daily`: `ingest_check → bronze → dq_bronze → silver → dq_silver → gold → dq_gold`, and `ops_views` after `gold`, because the freshness view reads all three layers.
   - `gha_backfill`: the same chain for a `[start, end)` parameter pair, with a full gold rebuild and DQ freshness measured against `end`. `ingest_check --fail-on-gaps` stops it before any compute if hours are missing.
   - `gha_maintenance`: weekly `OPTIMIZE`, `VACUUM RETAIN 168 HOURS` and `ANALYZE`. The 168 hours keep the 7-day RESTORE window of the [runbook](../runbook.md), and `maintenance_statements` refuses anything shorter.
2. **Gates:**
   - Each `dq_*` task raises on a failed `error` check, so the task fails and Lakeflow does not start its dependants.
   - DQ tasks have `max_retries: 0`: bad data does not get better on retry.
   - Compute tasks have 2 retries, 2 minutes apart, plus timeouts.
3. **Job settings:**
   - `max_concurrent_runs: 1` with queueing on: hourly triggers never overlap, and they queue instead of being dropped.
   - Failure emails go to `var.alert_email`.
   - Every task is `availableNow` or batch, never an always-on stream (daily quota).
4. **Trigger:**
   - `ingest-hourly.yml` runs `databricks bundle run gha_daily -t prod --no-wait` after it uploads.
   - The daily schedule (03:30 UTC) is a safety net.
   - A file-arrival trigger on the landing Volume would remove the GitHub → Databricks call, but Free Edition support is not documented. **Verify**; if it works, it replaces the explicit trigger.
5. **No per-day `for_each_task` for backfills.** Auto Loader takes every new file in one `availableNow` run, and silver and gold are incremental, so fanning out per day would only add task overhead. It would also eat into the 5-concurrent-task limit.

## Why not Airflow here

Airflow would be one more always-on service to host and pay for, while the budget is $0. Lakeflow Jobs come with the platform and already provide:
- retries, timeouts, queueing and notifications;
- run history and lineage next to the data.

The ingestion that runs outside Databricks is a scheduled GitHub Actions workflow, which is enough for an hourly cron.

The same DAG in Airflow (for a stack that already runs Airflow):

```python
with DAG("gha_daily", schedule="20 * * * *", catchup=False, max_active_runs=1) as dag:
    ingest = PythonOperator(task_id="ingest", python_callable=ingest_recent_hours)
    daily = DatabricksRunNowOperator(task_id="gha_daily", job_name="gha_daily_prod")
    ingest >> daily
```

Airflow triggers the bundle-deployed job, and the gates stay inside it. The other option is one `DatabricksSubmitRunOperator` per layer, which duplicates retry and DQ wiring that the job already has.

## Consequences

- One place shows a failed hour: the job run, with the failing DQ check in `ops.dq_results` (runbook).
- The GitHub Actions trigger needs a Databricks token in the `prod` environment (ADR-0007).
- Behaviours to verify on Free Edition:
  - queueing;
  - `{{job.parameters.*}}` substitution in wheel parameters (`{{job.run_id}}` works);
  - a file-arrival trigger.

  Results go to [free-edition-limits.md](../free-edition-limits.md).
