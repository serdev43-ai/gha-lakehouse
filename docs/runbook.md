# Runbook

Operational procedures. Each drill shows the commands and the real output from the run that is recorded here. Databricks versions of the drills (job run URLs) are **X**: they are added once the workspace exists (Phase 7/8).

## A blocking data-quality check failed

**Symptom:**
- The DQ task of a layer fails with `DQGateError: N blocking data-quality check(s) failed: <table>:<check>, ...`.
- The tasks after it do not run.
- Locally, `gha local pipeline` and `gha local dq` exit with code 1.

**What to do:**
1. See what failed:
   - `sql/dashboard/dq_failing_checks.sql` lists the latest run of each layer;
   - or query `ops.dq_results` directly: `WHERE run_id = '<run_id>' AND status = 'fail'`.

   `details` carries up to 3 sample keys.
2. Find the change that caused it: `DESCRIBE HISTORY <table>`. Each version names its operation, and the job run id is in `userMetadata` on Databricks.
3. Fix the data:
   - a bad write: `RESTORE TABLE <table> TO VERSION AS OF <last good version>`;
   - a bad upstream batch: fix it and rerun the layer. Writes are MERGE / replaceWhere, so reruns are idempotent.
4. Rerun the failed layer and the rest of the chain. Gold reads silver changes from its own checkpoint (`ops.cdf_checkpoints`), so a blocked gold run simply catches up.

### DQ drill A: duplicate in silver stops gold (local, 2026-12-20)

Lake: the 4 real hours from [data-model.md](data-model.md#gold). One existing `events_core` row was appended again to simulate a bad manual write:

```text
$ python scripts/dq_drill.py inject   # INSERT INTO delta.`.../silver/events_core` SELECT ... LIMIT 1
injected 1 duplicate row into silver.events_core (good version 2)

$ gha local pipeline --reference 2026-01-14T18:00:00
bronze: ok
dq bronze: ok
silver: ok
{"layer": "silver", "table": "silver.events_core", "check": "unique:event_id", "severity": "error", "observed": 1.0, "details": "e.g. (5807095626,)", "event": "dq.fail", ...}
{"layer": "silver", "table": "silver.events_core", "check": "reconcile:core_vs_typed_tables", "severity": "error", "observed": 1.0, "details": "e.g. (keys, left, right) [('IssueCommentEvent', 996, 995)]", "event": "dq.fail", ...}
dq silver: FAILED (2 blocking data-quality check(s) failed: silver.events_core:unique:event_id, silver.events_core:reconcile:core_vs_typed_tables); not run: gold, dq gold
pipeline exit code: 1
```

Two independent checks caught it:
- the primary-key check;
- the reconciliation between `events_core` and the typed per-event table (996 vs 995 `IssueCommentEvent` rows).

Gold was not built from the bad data. Recovery:

```text
$ python scripts/dq_drill.py restore  # RESTORE TABLE delta.`.../silver/events_core` TO VERSION AS OF 2
restored silver.events_core to version 2

$ gha local pipeline --reference 2026-01-14T18:00:00
bronze: ok
dq bronze: ok
silver: ok
dq silver: ok
gold: ok
dq gold: ok
pipeline exit code: 0
```

After the restore:
- DQ: bronze 11 of 12 checks passed and 1 was skipped (the anomaly check has no 24-hour baseline yet); silver 26 of 26 passed; gold 30 of 30 passed.
- Gold caught up incrementally in 22.2 s, reading the CDF across the INSERT and the RESTORE.

### DQ drill B: duplicate in a gold fact (local, 2026-12-20)

```text
$ python scripts/dq_drill.py inject gold/fct_pull_request
injected 1 duplicate row into gold/fct_pull_request (good version 1)

$ gha local dq --layer gold --reference 2026-01-14T18:00:00
{"layer": "gold", "checks": 30, "passed": 29, "failed": 1, "skipped": 0, "blocking": 1, "event": "dq.layer", ...}
BLOCKING gold.fct_pull_request unique:repo_id,pr_number observed=1.0 e.g. (8514, 56611)
dq gold exit code: 1

$ python scripts/dq_drill.py restore gold/fct_pull_request
restored gold/fct_pull_request to version 1
$ gha local dq --layer gold --reference 2026-01-14T18:00:00
dq gold exit code: 0
```

The same scenario is an automated test: `test_runner_blocks_on_duplicate_in_gold_fact` in `tests/integration/test_quality.py`.

[`scripts/dq_drill.py`](../scripts/dq_drill.py) only runs the two SQL statements shown in the comments (the drill above was run with an identical throwaway copy). On Databricks, run the same statements in a SQL editor against the dev catalog.

## Backfill a new range

1. **Size it first.**
   - `gha ingest probe-sizes --start <d> --end <d>` gives the bytes to download per hour ([sizing.md](sizing.md)).
   - Compute is the binding limit on Free Edition (daily quota, no published number). Backfill in chunks of a few days and check `sql/observability/compute_usage_daily.sql` after the first chunk.
2. **Ingest:**
   - run `backfill.yml` (GitHub Actions, one matrix leg per day, at most 120 days); or
   - run `make backfill START= END=` locally with `GHA_LANDING=volume`.
   - The manifest makes it resumable: a done hour with the same `sample_pct` / `filter_version` is skipped, so a rerun downloads only what is missing (Drill 4).
3. **Process:** `make run-backfill START= END=` runs the `gha_backfill` job:
   - `ingest_check --fail-on-gaps` stops the job before any compute if hours are missing;
   - bronze and silver run `availableNow` over the new files only;
   - gold does a full rebuild (`--mode full`);
   - DQ runs with freshness measured against `end`.
4. **Verify:**
   - `dq_*` tasks green;
   - `gha-task gold-check --catalog <c> --start --end`: 0 differing rows between gold and a side-by-side rebuild;
   - `ops.job_runs` rows for the run.
5. **If compute stops mid-way** (quota), start the same job again the next day. Bronze and silver continue from their checkpoints, and every write is a MERGE on the event id or a replaceWhere (Drill 4).

## Reprocess a range after a parsing fix

Bronze keeps every raw line, so silver can always be rebuilt from it. The command is:

```text
gha-task reprocess --catalog <c> --start <hour or date> --end <hour or date>    # job / Databricks
gha local reprocess --start 2026-01-14-15 --end 2026-01-14-16                   # local lake
```

It deletes the silver rows of those source hours, then runs the normal batch code over the bronze slice (`silver.job.reprocess_hours`):
- events_core and quarantine are deleted by `_source_hour`;
- the typed tables are deleted by the event ids of those hours.

Then run gold. Its CDF read sees the delete and the insert and recomputes the affected dates.

**Delete + insert by source hour, not a MERGE update of changed event ids, because:**
- A parsing fix can change any column. A MERGE update would need its own condition over every column to avoid rewriting unchanged rows. Delete + insert by hour is the same code path as normal ingestion, so it cannot drift from it.
- It also fixes rows that should no longer exist, for example a row a bug wrongly kept out of quarantine. An update of matching ids would keep them.
- It is idempotent: running it twice gives the same tables (`test_reprocess_hours_rebuilds_silver_slice_from_bronze`).

**The cost:**
- The whole slice is rewritten.
- Between the delete commit and the insert commit a reader sees the hours missing.

So run it outside the daily job, and run gold after it.

## VACUUM and time-travel retention

| Setting | Value | Why |
|---|---|---|
| `VACUUM ... RETAIN` | 168 h (`gha_maintenance`, weekly) | RESTORE and `VERSION AS OF` work for 7 days. `maintenance_statements` refuses less |
| Gold CDF checkpoints | versions in `ops.cdf_checkpoints` | if VACUUM removed the files of an unread silver version, `read_changes` raises `ChangesUnavailableError` and gold falls back to a full rebuild |
| Storage cost | not measured on Free Edition (no storage bill) | a longer retention keeps more old files. Raise it only together with the drill window |

Longer retention means more recovery options (Drills 1 and 5) and more storage. Shorter retention means a bad write found after the window can only be fixed by recomputing from bronze, or from landing if bronze is affected too.

## What we lose if ...

| Lost | Impact | Recovery |
|---|---|---|
| A landing hour file | nothing downstream, as long as bronze has it | re-download with `gha ingest hour <key> --force` (GH Archive keeps history) |
| Bronze table | silver/gold keep working, but nothing can be reprocessed | rebuild bronze from landing: drop the table and its checkpoint, rerun bronze (Auto Loader lists every file again) |
| Silver table | gold cannot be updated | `reprocess` all hours from bronze, then gold full |
| Gold table | dashboard down | `gha-task gold --mode full` (Databricks time: X, TODO; local, 3 hours of silver: 46.2 s, [data-model.md](data-model.md#gold)) |
| `ops.cdf_checkpoints` | gold does not know what it has seen | next run does a full rebuild (no checkpoints, same as first run) |
| Streaming checkpoints | bronze/silver would re-read everything | bronze: duplicates in bronze (append-only), so deduplicate or rebuild bronze. Silver: harmless, every write is a MERGE on event_id |
| GitHub secrets / PAT | CI deploy and the hourly ingest stop | new PAT ([ADR-0007](adr/0007-deployment-and-auth.md)) |
| The whole workspace | everything on Databricks | the repo has everything else: `make deploy-dev`, `backfill.yml`, `gha_backfill` |

## Failure drills (Phase 8)

`make drills` (= `scripts/failure_drill.py` with every drill, in this order) runs on a throwaway local lake in `data/drill`:
- **Data:** the real hours 2026-01-14 14..23 at 5 %.
- **Code:** the same task functions and DQ gates as the job, wrapped in `tracked_task`, so every step also lands in `ops.job_runs`.

The Databricks version is [`notebooks/90_failure_drill.py`](../notebooks/90_failure_drill.py) (refuses `gha_prod`). It has not run yet: it needs the workspace.

Last full run: 2026-12-21 09:22–09:30 UTC. Every drill exited 0, and the transcripts below are the unedited output.

| Drill | What breaks | What catches it | Recovery | Result |
|---|---|---|---|---|
| 1 bad deploy | gold code doubles `stars` | DQ gold reconcile `gold_stars_vs_silver_watch_started` (448 rows), the job stops | history + `ops.job_runs` → RESTORE 13 gold tables + `ops.cdf_checkpoints` → fixed rerun | equivalence with a full rebuild: 0 differing rows. **Time to recover (detection → verified): 124 s** |
| 2 missing hour | hour 16 not published / 404 | gap report (`ops.ingest_gaps`) | `gha ingest hour`, next run picks up only that file | silver +7 045, gold incremental, rerun is a no-op |
| 3 schema drift | new top-level field; `payload.number` becomes a string (3a), and `pull_request.number` too (3b) | 3a: nothing to catch, absorbed by `coalesce`; 3b: DQ silver `not_null:pr_number` (14) | 3b: fix the parser, then [reprocess](#reprocess-a-range-after-a-parsing-fix) the hour | 3a passes, 3b blocks gold |
| 4 quota mid-backfill | silver stops after 2 micro-batches | gap report shows the hours not started | start the same backfill again | 2 hours skipped, 2 ingested, 0 duplicates; manifest lines = bronze rows for each hour |
| 5 accidental DELETE | `DELETE FROM silver.watch_events` (1 355 rows) | DQ silver `core_vs_typed_tables`: events_core has 1 355 WatchEvent, the table 0 | time travel → RESTORE → gold incremental reads the DELETE and the RESTORE from CDF | equivalence with a full rebuild: 0 differing rows |

What the drills changed in the code:
- **Drill 5, first run:** after the RESTORE, gold incremental kept stale stars. It read only inserts of `events_core` from the change feed, so the DELETE/RESTORE on a typed table never reached gold.
  - Fix: affected dates now come from every change type of `events_core` and of the typed tables the facts read ([ADR-0005](adr/0005-gold-modeling.md)).
  - Regression test: `test_delete_and_restore_on_a_typed_table_reach_gold`.
  - Since then the silver gate also stops the chain before gold.
- **Drill 4:** a replayed micro-batch keeps the file list its offset recorded, so `maxFilesPerTrigger` does not shrink it. To re-plan, delete the uncommitted `offsets/<n>` and `.<n>.crc`.
- **Drill 3a:** local Spark has no `_rescued_data` for a new top-level field, and Auto Loader on Databricks does. The Databricks notebook checks it there.

<details><summary>Drill 2: missing hour</summary>

```text
# drill missing-hour at 2026-12-21 09:23 UTC

== Drill 2: hour 16 is expected but missing (404 upstream / not yet published)
gap report: {"2026-01-14-16": "not_started"}
counts: bronze.gha_events=12997, silver.events_core=12997, silver.watch_events=358, gold.fct_repo_daily_activity=6352, gold stars=358

== the hour is ingested later
$ gha ingest hour 2026-01-14-16 --sample-pct 5 --target local
  {"event": "ingest.done", "hour": "2026-01-14-16", "rows": 7045}
  {"event": "ingest.summary", "done": 1}
  {"run_id": "e0ff1c337a77", "hours": 1, "done": 1}
gap report: "none"

== bronze picks up only the new file
bronze: succeeded in 1.0s, rows_written=7045, commits=1

== silver MERGE inserts only the new events
silver: succeeded in 8.8s, rows_written=20537, commits=12
silver.events_core v2 MERGE: numTargetRowsInserted=7045, numTargetRowsUpdated=0, numTargetRowsDeleted=0, numOutputRows=7045

== gold incremental recomputes only the affected date
gold: succeeded in 14.4s, rows_written=37308, commits=14
gold path: incremental
counts: bronze.gha_events=20042, silver.events_core=20042, silver.watch_events=522, gold.fct_repo_daily_activity=8821, gold stars=522

== rerun of the whole chain is a no-op
silver: succeeded in 0.0s, rows_written=0, commits=0
gold: succeeded in 0.7s, rows_written=0, commits=0
gold path: noop
# drill missing-hour took 47 s
```
</details>

<details><summary>Drill 1: bad deploy</summary>

```text
# drill bad-deploy at 2026-12-21 09:24 UTC

== Drill 1: new hour 17 lands, then a bad deploy runs gold
bronze: succeeded in 1.6s, rows_written=6273, commits=1
silver: succeeded in 9.2s, rows_written=18824, commits=12
gold: succeeded in 15.2s, rows_written=44910, commits=14
gold path: incremental
counts: bronze.gha_events=26315, silver.events_core=26315, silver.watch_events=704, gold.fct_repo_daily_activity=10859, gold stars=1408

== DQ on gold catches it
dq_gold: failed in 34.7s, rows_written=30, commits=1, error=DQGateError: 1 blocking data-quality check(s) failed: gold.fct_repo_daily_activity:reconcile:gold_stars_vs_silver_watch_started
  BLOCKING gold.fct_repo_daily_activity reconcile:gold_stars_vs_silver_watch_started observed=448.0 e.g. (keys, left, right) [(8514, datetime.date(2026, 1, 14), 2, 1), (156018, datetime.date(2026, 1, 14), 2, 1), (206424, datetime.date(2026, 1, 14), 2, 1)]
dq gold passed: False

== recover 1: history of the fact and the last good version
  v2 09:24:38 WRITE {'mode': 'Overwrite', 'partitionBy': '[]', 'predicate': "event_date IN (DATE'2026-01-14')"}
  v1 09:23:55 WRITE {'mode': 'Overwrite', 'partitionBy': '[]', 'predicate': "event_date IN (DATE'2026-01-14')"}
  v0 09:23:14 WRITE {'mode': 'Overwrite', 'partitionBy': '[]'}
bad gold run in ops.job_runs: run_id=drill-1797845050 started_at=09:24:31
last good version of gold.fct_repo_daily_activity: 1

== recover 2: compare with time travel
rows with different stars: 364 (now 1184, good 522)

== recover 3: RESTORE every gold table and the CDF checkpoint written by the bad run
  RESTORE gold.dim_actor TO VERSION AS OF 2
  RESTORE gold.dim_date TO VERSION AS OF 1
  RESTORE gold.dim_event_type TO VERSION AS OF 1
  RESTORE gold.dim_repo TO VERSION AS OF 1
  RESTORE gold.fct_contributor_monthly TO VERSION AS OF 1
  RESTORE gold.fct_pull_request TO VERSION AS OF 1
  RESTORE gold.fct_repo_daily_activity TO VERSION AS OF 1
  RESTORE gold.mart_bot_share TO VERSION AS OF 1
  RESTORE gold.mart_bus_factor TO VERSION AS OF 1
  RESTORE gold.mart_contributor_cohorts TO VERSION AS OF 1
  RESTORE gold.mart_language_trends TO VERSION AS OF 1
  RESTORE gold.mart_pr_time_to_merge TO VERSION AS OF 1
  RESTORE gold.mart_trending_repos TO VERSION AS OF 1
  RESTORE ops.cdf_checkpoints TO VERSION AS OF 2
ops.cdf_checkpoints now: actors=2, events_core=2, fork_events=2, issues_events=2, pull_request_events=2, release_events=2, repo_names=2, watch_events=2

== recover 4: fix the code, rerun gold, verify
gold: succeeded in 19.2s, rows_written=44868, commits=14
gold path: incremental
dq_gold: succeeded in 4.8s, rows_written=30, commits=1
dq gold passed: True
equivalence vs full rebuild: 13 tables, differing rows = 0 
time to recover (detection -> verified): 124 s
counts: bronze.gha_events=26315, silver.events_core=26315, silver.watch_events=704, gold.fct_repo_daily_activity=10859, gold stars=704
# drill bad-deploy took 199 s
```
</details>

<details><summary>Drill 4: quota mid-backfill</summary>

```text
# drill resume at 2026-12-21 09:27 UTC

== Drill 4, day 1: backfill of hours 19-22 stops after two hours (quota)
$ gha ingest range --start 2026-01-14-19 --end 2026-01-14-21 --sample-pct 5 --target local
  {"event": "ingest.done", "hour": "2026-01-14-19", "rows": 6959}
  {"event": "ingest.done", "hour": "2026-01-14-20", "rows": 6808}
  {"event": "ingest.summary", "done": 2}
  {"run_id": "6d48c0419f25", "hours": 2, "done": 2}
bronze: succeeded in 2.2s, rows_written=13767, commits=1
silver stopped from outside after 2 committed micro-batch(es) (quota exhausted)
gap report: {"2026-01-14-21": "not_started", "2026-01-14-22": "not_started"}
silver.events_core rows=33123 distinct event_id=33123 duplicates=0

== Drill 4, day 2: the same backfill is started again
$ gha ingest range --start 2026-01-14-19 --end 2026-01-14-23 --sample-pct 5 --target local
  {"event": "ingest.skip", "hour": "2026-01-14-19"}
  {"event": "ingest.skip", "hour": "2026-01-14-20"}
  {"event": "ingest.done", "hour": "2026-01-14-22", "rows": 6701}
  {"event": "ingest.done", "hour": "2026-01-14-21", "rows": 6933}
  {"event": "ingest.summary", "done": 2, "skipped": 2}
  {"run_id": "5c6703041372", "hours": 4, "skipped": 2, "done": 2}
gap report: "none"
bronze: succeeded in 0.4s, rows_written=13634, commits=1
silver: succeeded in 13.8s, rows_written=54595, commits=24
gold: succeeded in 15.2s, rows_written=77600, commits=14
gold path: incremental
silver.events_core rows=53716 distinct event_id=53716 duplicates=0
manifest lines_out vs bronze rows: 19: 6959/6959, 20: 6808/6808, 21: 6933/6933, 22: 6701/6701
dq_silver: succeeded in 3.8s, rows_written=26, commits=1
  warn silver.events_core accepted_values:event_type observed=3098.0 unexpected ['GollumEvent', 'CommitCommentEvent', 'PublicEvent', 'DeleteEvent', 'PullRequestReviewCommentEvent']
dq silver passed: True
# drill resume took 75 s
```
</details>

<details><summary>Drill 5: accidental DELETE</summary>

```text
# drill accidental-delete at 2026-12-21 09:28 UTC

== Drill 5: someone runs DELETE on silver.watch_events; the next daily run starts
silver.watch_events v7 DELETE: numDeletedRows=1355
silver: succeeded in 0.2s, rows_written=0, commits=0
dq_silver: failed in 6.4s, rows_written=26, commits=1, error=DQGateError: 1 blocking data-quality check(s) failed: silver.events_core:reconcile:core_vs_typed_tables
  BLOCKING silver.events_core reconcile:core_vs_typed_tables observed=1.0 e.g. (keys, left, right) [('WatchEvent', 1355, 0)]
dq silver passed: False -> gold does not run

== detect with time travel and restore
rows lost since version 6: 1355
silver.watch_events v8 RESTORE: {'removedFilesSize': '0', 'tableSizeAfterRestore': '60813', 'numRemovedFiles': '0', 'restoredFilesSize': '60813', 'numOfFilesAfterRestore': '14', 'numRestoredFiles': '14'}
dq_silver: succeeded in 3.7s, rows_written=26, commits=1
  warn silver.events_core accepted_values:event_type observed=3098.0 unexpected ['GollumEvent', 'CommitCommentEvent', 'PublicEvent', 'DeleteEvent', 'PullRequestReviewCommentEvent']
dq silver passed: True

== the CDF consumer reads across the DELETE and the RESTORE
gold: succeeded in 13.4s, rows_written=67164, commits=12
gold path: incremental
counts: bronze.gha_events=53716, silver.events_core=53716, silver.watch_events=1355, gold.fct_repo_daily_activity=17397, gold stars=1355
equivalence vs full rebuild: 13 tables, differing rows = 0 
# drill accidental-delete took 59 s
```
</details>

<details><summary>Drill 3: schema drift</summary>

```text
# drill schema-drift at 2026-12-21 09:29 UTC

== Drill 3a: new top-level field, payload.number changes type
wrote 2026-01-14-18.json.gz: 300 events, a new top-level field, 14 PullRequestEvent with payload.number as a string
bronze: succeeded in 1.5s, rows_written=300, commits=1
bronze rows for 2026-01-14-18: 300, column drill_new_field: False, _rescued_data non-null: 0
dq_bronze: succeeded in 1.8s, rows_written=12, commits=1
dq bronze passed: True
silver: succeeded in 7.4s, rows_written=817, commits=11
silver.pull_request_events for 2026-01-14-18: 14, pr_number NULL: 0
dq_silver: succeeded in 4.6s, rows_written=26, commits=1
  warn silver.events_core accepted_values:event_type observed=3098.0 unexpected ['GollumEvent', 'CommitCommentEvent', 'PublicEvent', 'DeleteEvent', 'PullRequestReviewCommentEvent']
dq silver passed: True -> the drift was absorbed

== Drill 3b: the same, and pull_request.number changes type too
wrote 2026-01-14-23.json.gz: 300 events, a new top-level field, 14 PullRequestEvent with payload.number and payload.pull_request.number as a string
bronze: succeeded in 0.3s, rows_written=300, commits=1
bronze rows for 2026-01-14-23: 300, column drill_new_field: False, _rescued_data non-null: 0
dq_bronze: succeeded in 1.4s, rows_written=12, commits=1
dq bronze passed: True
silver: succeeded in 5.5s, rows_written=1009, commits=11
silver.pull_request_events for 2026-01-14-23: 14, pr_number NULL: 14
dq_silver: failed in 4.2s, rows_written=26, commits=1, error=DQGateError: 1 blocking data-quality check(s) failed: silver.pull_request_events:not_null:pr_number
  BLOCKING silver.pull_request_events not_null:pr_number observed=14.0 
dq silver passed: False -> the chain stops here, gold does not run
# drill schema-drift took 47 s
```
</details>
