# Observability (Phase 8)

All of it costs $0: Delta tables in the `ops` schema, job email notifications, and GitHub issues.

## Run log: `ops.job_runs`

Every job task (`gha-task ...`) and every step of `gha local pipeline` runs inside `ops.run_log.tracked_task`.
- **Grain:** run_id × task.
- **Columns:** status, start, end, duration, error.
- **`rows_written` / `bytes_written`** are summed from the Delta commit metrics of the commits the task made. For a MERGE these are the inserted + updated rows, not the rewritten ones. Nothing is recounted over the data.

A failure to write the log never hides the task's own result.

```text
$ gha local runs --lake data/drill/lake --last 8      # after `make drills`: the end of Drill 3
2026-12-21 09:30:26 drill-1797845384 dq_silver    failed        4.2s rows=26 bytes=14803 commits=1 DQGateError: 1 blocking data-quality check(s) failed: silver.pull_request_events:not_null:pr_number
2026-12-21 09:30:18 drill-1797845384 silver       succeeded     5.5s rows=1009 bytes=1322397 commits=11
2026-12-21 09:30:15 drill-1797845384 dq_bronze    succeeded     1.4s rows=12 bytes=13642 commits=1
2026-12-21 09:30:13 drill-1797845384 bronze       succeeded     0.3s rows=300 bytes=91540 commits=1
2026-12-21 09:30:08 drill-1797845384 dq_silver    succeeded     4.6s rows=26 bytes=14785 commits=1
2026-12-21 09:29:58 drill-1797845384 silver       succeeded     7.4s rows=817 bytes=1322745 commits=11
2026-12-21 09:29:54 drill-1797845384 dq_bronze    succeeded     1.8s rows=12 bytes=13634 commits=1
2026-12-21 09:29:49 drill-1797845384 bronze       succeeded     1.5s rows=300 bytes=91593 commits=1
```

## Freshness: `ops.v_freshness`

For each layer the view shows:
- the newest event time;
- the newest load (`_ingested_at`, or the last successful task in `ops.job_runs`);
- the lag of each against now, and `is_stale` against an SLA. The default is 26 h: hourly ingest plus the daily 03:30 UTC job.

The view is created by the `ops_views` task of `gha_daily` (`ops.run_log.freshness_sql`); locally run `gha local freshness`. Missing hours are in `ops.ingest_gaps` (written by `ingest_check`) and shown by [`sql/dashboard/dq_missing_hours.sql`](../sql/dashboard/dq_missing_hours.sql).

```text
$ gha local freshness --lake data/drill/lake
layer=bronze  max_event_time=2026-01-14 23:02:10  last_loaded_at=2026-12-21 09:30:13.843000  last_success=2026-12-21 09:30:14.116694  event_lag_hours=8170.5  load_lag_hours=0.0  sla_hours=26  is_stale=False
layer=silver  max_event_time=2026-01-14 23:02:10  last_loaded_at=2026-12-21 09:30:13.843000  last_success=2026-12-21 09:30:24.723690  event_lag_hours=8170.5  load_lag_hours=0.0  sla_hours=26  is_stale=False
layer=gold  max_event_time=2026-01-14 00:00:00  last_loaded_at=None  last_success=2026-12-21 09:29:27.597764  event_lag_hours=8193.5  load_lag_hours=0.0  sla_hours=26  is_stale=False
```

Here `bytes` is what the commits wrote: a silver MERGE rewrites whole files, so it writes far more bytes than its rows. On the drill lake the event lag is large because its data is from January 2026. Gold has no `last_loaded_at`: gold tables do not carry `_ingested_at`, so its load time is the last successful gold task. In prod the window is replayed by the backfill and the hourly feed is recent. Load lag is the column the SLA is checked on.

## Compute usage

- [`sql/observability/compute_usage_daily.sql`](../sql/observability/compute_usage_daily.sql): DBUs per day and product from `system.billing.usage`.
- [`sql/observability/job_runs_timeline.sql`](../sql/observability/job_runs_timeline.sql): run durations from `system.lakeflow.job_run_timeline`.
- [`sql/observability/job_runs_daily.sql`](../sql/observability/job_runs_daily.sql): the project's own view of the same, from `ops.job_runs`.

Free Edition publishes no numeric daily quota ([free-edition-limits.md](free-edition-limits.md)), so these show the trend and the days compute stopped, not a percentage of the quota. Whether the system tables are readable on Free Edition is still to be verified there.

## Alerting

| Signal | Channel | Where |
|---|---|---|
| A Lakeflow job task fails (including a blocking DQ gate) | email to `var.alert_email` | `email_notifications.on_failure` in every job |
| A GitHub Actions workflow fails (ingest, backfill, deploy) | a GitHub issue, label `pipeline-failure`, with the run link and the failing steps. A repeat failure comments on the open issue instead of opening a new one | [`.github/workflows/failure-issue.yml`](../.github/workflows/failure-issue.yml), called by an `alert` job |
| Data is stale | `ops.v_freshness.is_stale` | a Databricks SQL alert on it if Free Edition has SQL alerts (to verify) |

The issue workflow has not fired yet. Its first real use is the first failed scheduled run.

## Logs

Every process logs JSON lines through structlog: `run_id`, `hour`, `file`, `bytes`, `rows`, `duration_s` and the event name. On Databricks the task output holds them; in GitHub Actions the ingestion summary also goes to `$GITHUB_STEP_SUMMARY`. To follow one run:

```text
# all lines of one run, from a saved log or `databricks jobs get-run-output --run-id <task run id>`
jq -c 'select(.run_id == "<run_id>")' ingest.log
# what each hour did
jq -r 'select(.event == "ingest.done") | [.hour, .rows, .bytes, .duration_s] | @tsv' ingest.log
```
