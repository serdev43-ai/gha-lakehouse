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

### Drill 1: duplicate in silver stops gold (local, 2026-12-20)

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

### Drill 2: duplicate in a gold fact (local, 2026-12-20)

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
