# ADR-0006: Table layout: liquid clustering on event_date for silver.events_core, compaction elsewhere

- **Status:** accepted on local evidence. To be re-checked with the SQL warehouse run ([benchmarks.md](../benchmarks.md#sql-warehouse-free-edition-2x-small)).
- **Date:** 2026-12-21

## Context

The spec asks for partitioning + Z-ORDER vs liquid clustering, measured on the full-fidelity days ([ADR-0002](0002-sampling-strategy.md)). Each layout was measured on its own copy of `silver.events_core`: 2026-01-13..14 at 100 %, 7 060 285 events, run with `gha local benchmark` ([benchmarks.md](../benchmarks.md)).

What reads the big table matters more than the dashboard queries:
- The gold incremental build reads `silver.events_core` by `event_date`: the dates touched by new or changed silver rows ([ADR-0005](0005-gold-modeling.md)). So does the backfill check.
- Per-repo questions (Q2 daily activity, the dashboard tile) are answered from `gold.fct_repo_daily_activity`, not from silver.
- Marts are full refreshes, which are full scans whatever the layout.

## Evidence (local Spark, run `77439b66e9a6`, 16 MB target files)

Files read are deterministic. Durations on this machine are noisy (the Docker VM was swapping), so the decision rests on the file counts.

| Variant | Files | `q_range` (one of two days): files read / pruned | `q_point` (one repo): files read / pruned |
|---|---:|---|---|
| baseline (hourly appends) | 192 | 96 / 96 | 192 / 0 |
| OPTIMIZE only | 20 | 20 / 0 | 20 / 0 |
| PARTITIONED BY date + ZORDER (repo_id) | 20 | 10 / 10 | 2 / 18 |
| CLUSTER BY (event_date, repo_id) | 19 | 18 / 1 | 1 / 18 |
| CLUSTER BY (event_date) | 19 | 10 / 9 | 19 / 0 |

At Delta's default 1 GB target (run `59fb4527abf2`), OPTIMIZE and liquid clustering each leave a single file of about 330 MB, so nothing can be pruned. The Z-ORDER copy has one file per date partition, and `q_range` skips 1 of its 2 files. Compaction alone takes 192 files to 1: median `q_point` 712.6 → 226.5 ms in that run.

## Decision

1. **`silver.events_core`: liquid clustering `CLUSTER BY (event_date)`**, applied by `ops.table_layout.apply_clustering`:
   - the `ops_views` task of `gha_daily` and the weekly `gha_maintenance` run `ALTER TABLE ... CLUSTER BY (event_date)` when the table differs from the policy;
   - the following `OPTIMIZE` reclusters.

   Why:
   - Date pruning is the same as with date partitioning (9 of 19 files skipped for one of two days vs 10 of 20).
   - At the 5 % sample a day is small. The 4 local hours of `events_core` are 1.05 MB of Parquet, so date partitions would be tiny files forever. Liquid has no partition granularity to get wrong, and the key can change without a rewrite.
   - Two keys `(event_date, repo_id)` diluted date pruning (1 of 19 files skipped). The per-repo access that key would help goes to gold anyway.
2. **No clustering for the other tables.** They are compacted by the weekly `OPTIMIZE`.
   - The typed silver tables, gold facts, dims and marts are small at the 5 % sample. On the local lake `gold.fct_repo_daily_activity` is 268 KB and `silver.watch_events` 29 KB of Parquet for 4 hours.
   - Their queries either filter by key on a table that fits in a few files, or scan it all.
   - Compaction is the measured big win for small files.
3. **No partitioning anywhere.** Partitioning and liquid clustering are exclusive, and no table here is large enough to need both.
4. Verified on delta-spark 4.5.0 (`test_clustering_policy_survives_merge_and_replace_where`): `ALTER TABLE ... CLUSTER BY` on an existing MERGE-created table keeps its clustering columns through later MERGEs, replaceWhere overwrites and OPTIMIZE.

## Consequences

- New hourly rows arrive unclustered until the weekly OPTIMIZE. That is acceptable: the newest dates are also the ones gold reads, and they are few files.
- If the sample rate goes to 100 % or the window grows, re-run the benchmark (`make benchmark-local`, `make benchmark`).
  - Adding `repo_id` as a second key is the first candidate if per-repo reads of silver appear.
  - Clustering `gold.fct_repo_daily_activity` by `(repo_id, event_date)` is the next one.
- Open on Databricks ([free-edition-limits.md](../free-edition-limits.md)):
  - whether predictive optimization or automatic liquid clustering runs on Free Edition;
  - the SQL warehouse numbers (bytes and files from the query history).
