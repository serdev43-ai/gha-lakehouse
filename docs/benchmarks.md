# Benchmarks: table layout for events (Phase 8)

Question: which physical layout should the big event tables use? Candidates are partitioning + Z-ORDER and liquid clustering. Every number on this page comes from a run of `ops/benchmark.py`, which writes one row per measured query run to `ops.benchmark_results` and generates the tables and charts in [docs/benchmarks/](benchmarks/). Nothing here is typed by hand.

## Method

- **Dataset:** the full-fidelity days from [ADR-0002](adr/0002-sampling-strategy.md): 100 % sample, every event type, loaded through the normal bronze → silver → gold code into a separate lake. `silver.events_core` is the table under test. `gold.dim_repo` and `gold.fct_pull_request` are join partners.
- **Variants:** four copies of the table. Liquid clustering and partitioning / Z-ORDER cannot coexist on one table, hence the copies.

  | Variant | How it is built |
  |---|---|
  | `baseline` | the files as hourly ingestion writes them. Locally: one append per source hour. On Databricks: `DEEP CLONE` of the real silver table |
  | `optimize` | baseline + `OPTIMIZE` (compaction only) |
  | `zorder` | `PARTITIONED BY (event_date)` + `OPTIMIZE ZORDER BY (repo_id)` |
  | `liquid` | `CLUSTER BY (event_date, repo_id)` + `OPTIMIZE` |

  Every copy has `delta.autoOptimize.optimizeWrite/autoCompact = false`, so nothing rewrites its files between the build and the queries. Predictive optimization is a row in [free-edition-limits.md](free-edition-limits.md): it is to be checked with `DESCRIBE HISTORY` on the copies after the warehouse run.
- **Queries** ([sql/benchmarks/](../sql/benchmarks/)). Parameters are picked from the data by fixed rules and stored with every result row.

  | Query | What it does | Parameter |
  |---|---|---|
  | `q_point` | one repo's daily activity | the busiest repo |
  | `q_range` | top 100 repos by stars in a date range | the first day |
  | `q_agg` | language share per week | full scan + join to `dim_repo` |
  | `q_pr` | median / p90 time to merge | the org with the most timed merges |
- **Runs:** per variant and query, 1 warm-up and then 5 measured runs. The tables report the median and the p90 (nearest rank).
- **Two executors:**
  - **local Spark** (`gha local benchmark`): delta-spark 4.5.0, `local[2]`, in the dev container.
    - Duration is wall-clock around `collect()`.
    - Files and bytes read are the `numFiles` / `filesSize` metrics of the file scans in the executed plan.
    - Files pruned = files in the copy − files its scan read; for Delta this is the count after partition pruning and data skipping.
  - **SQL warehouse** (`gha benchmark`): Statement Execution API.
    - Duration, bytes, files read and files pruned come from the query history API.
    - Each statement carries a unique comment, and a run served from the result cache (`result_from_cache`) is excluded.
- **File size:** Delta's default target file size is 1 GB. One day of `events_core` is 166 MB, so at the default every compacted variant is a single file and no layout can skip anything. That is a real finding for small tables. To see how the layouts behave once a table spans many files (the full window, or 100 % sampling), the benchmark is also run with a scaled-down target file size (`--target-file-mb 16`). The file counts in the result tables show which case is which.

## Results

### Local Spark

Machine: the dev container (`local[2]`, 1 GB driver heap) on a laptop whose Docker VM was short of memory. Other containers held most of its 7.8 GB, and swap was full.
- **Durations** are therefore noisy. Some p90 values are single stalls: Z-ORDER `q_agg` has a p90 of 18 305.9 ms against a median of 1 549.1 ms.
- **File and byte counts** do not depend on the machine.

The tables below are copied unchanged from the generated files ([local-spark.md](benchmarks/local-spark.md), [local-spark-16mb.md](benchmarks/local-spark-16mb.md)).

**Delta default target file size (1 GB):**

Run `59fb4527abf2`, backend `local-spark`, dataset 2026-01-13..14, 100 %, 7.06 M events, Delta default file size, measured 2026-12-21 08:27 UTC. Parameters: `{"org_id": "106696112", "range_end": "2026-01-13", "range_start": "2026-01-13", "repo_id": "1108982410"}`.

| variant | files | size MB | query | runs | median ms | p90 ms | files read | MB read | files pruned |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|
| baseline | 192 | 311.9 | q_point | 5 | 712.6 | 756.4 | 192 | 311.9 | 0 |
| baseline | 192 | 311.9 | q_range | 5 | 259.1 | 295.8 | 96 | 155.8 | 96 |
| baseline | 192 | 311.9 | q_agg | 5 | 1 937.4 | 2 012.5 | 196 | 387.8 | 0 |
| baseline | 192 | 311.9 | q_pr | 5 | 484.5 | 685.5 | 196 | 321.4 | 0 |
| optimize | 1 | 331.1 | q_point | 5 | 226.5 | 270.0 | 1 | 331.1 | 0 |
| optimize | 1 | 331.1 | q_range | 5 | 188.7 | 210.2 | 1 | 331.1 | 0 |
| optimize | 1 | 331.1 | q_agg | 5 | 1 620.9 | 1 761.5 | 5 | 406.9 | 0 |
| optimize | 1 | 331.1 | q_pr | 5 | 323.6 | 481.9 | 5 | 340.6 | 0 |
| zorder | 2 | 342.3 | q_point | 5 | 219.9 | 356.6 | 2 | 342.3 | 0 |
| zorder | 2 | 342.3 | q_range | 5 | 162.4 | 178.1 | 1 | 170.8 | 1 |
| zorder | 2 | 342.3 | q_agg | 5 | 1 726.8 | 78 842.8 | 6 | 418.2 | 0 |
| zorder | 2 | 342.3 | q_pr | 5 | 265.5 | 285.4 | 6 | 351.8 | 0 |
| liquid | 1 | 335.0 | q_point | 5 | 241.2 | 337.8 | 1 | 335.0 | 0 |
| liquid | 1 | 335.0 | q_range | 5 | 139.4 | 156.6 | 1 | 335.0 | 0 |
| liquid | 1 | 335.0 | q_agg | 5 | 1 859.5 | 1 982.9 | 5 | 410.8 | 0 |
| liquid | 1 | 335.0 | q_pr | 5 | 311.1 | 320.2 | 5 | 344.5 | 0 |

![median duration per query and layout, default file size](benchmarks/local-spark.svg)

**16 MB target files** (stands in for a table that spans many files). `liquid_date` is an extra variant: `CLUSTER BY (event_date)` only.

Run `77439b66e9a6`, backend `local-spark`, dataset 2026-01-13..14, 100 %, 7.06 M events, 16 MB target files, measured 2026-12-21 09:20 UTC. Parameters: `{"org_id": "106696112", "range_end": "2026-01-13", "range_start": "2026-01-13", "repo_id": "1108982410"}`.

| variant | files | size MB | query | runs | median ms | p90 ms | files read | MB read | files pruned |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|
| baseline | 192 | 311.9 | q_point | 5 | 703.9 | 732.3 | 192 | 311.9 | 0 |
| baseline | 192 | 311.9 | q_range | 5 | 270.3 | 281.1 | 96 | 155.8 | 96 |
| baseline | 192 | 311.9 | q_agg | 5 | 1 957.3 | 2 043.7 | 196 | 387.8 | 0 |
| baseline | 192 | 311.9 | q_pr | 5 | 562.0 | 1 917.9 | 196 | 321.4 | 0 |
| optimize | 20 | 322.9 | q_point | 5 | 1 112.3 | 1 487.7 | 20 | 322.9 | 0 |
| optimize | 20 | 322.9 | q_range | 5 | 198.3 | 226.6 | 20 | 322.9 | 0 |
| optimize | 20 | 322.9 | q_agg | 5 | 1 662.0 | 1 689.2 | 24 | 398.8 | 0 |
| optimize | 20 | 322.9 | q_pr | 5 | 289.3 | 320.9 | 24 | 332.4 | 0 |
| zorder | 20 | 270.9 | q_point | 5 | 126.8 | 156.1 | 2 | 29.9 | 18 |
| zorder | 20 | 270.9 | q_range | 5 | 134.6 | 176.2 | 10 | 135.7 | 10 |
| zorder | 20 | 270.9 | q_agg | 5 | 1 549.1 | 18 305.9 | 24 | 346.8 | 0 |
| zorder | 20 | 270.9 | q_pr | 5 | 208.7 | 266.6 | 24 | 280.4 | 0 |
| liquid | 19 | 265.2 | q_point | 5 | 126.1 | 151.1 | 1 | 12.9 | 18 |
| liquid | 19 | 265.2 | q_range | 5 | 187.9 | 213.6 | 18 | 247.2 | 1 |
| liquid | 19 | 265.2 | q_agg | 5 | 1 585.2 | 3 263.8 | 23 | 341.0 | 0 |
| liquid | 19 | 265.2 | q_pr | 5 | 177.7 | 207.6 | 23 | 274.7 | 0 |
| liquid_date | 19 | 362.2 | q_point | 5 | 274.4 | 355.2 | 19 | 362.2 | 0 |
| liquid_date | 19 | 362.2 | q_range | 5 | 146.4 | 187.7 | 10 | 188.1 | 9 |
| liquid_date | 19 | 362.2 | q_agg | 5 | 1 634.5 | 1 762.5 | 23 | 438.0 | 0 |
| liquid_date | 19 | 362.2 | q_pr | 5 | 281.6 | 304.8 | 23 | 371.7 | 0 |

![median duration per query and layout, 16 MB files](benchmarks/local-spark-16mb.svg)

**What the numbers say:**
- **Compaction is the biggest single win for small files.** At the default size, 192 hourly files become 1, and the median of `q_point` drops from 712.6 to 226.5 ms.
- **Once a table spans many files, the clustering key decides what gets skipped:**
  - Z-ORDER on `repo_id` and liquid on `(event_date, repo_id)` read 2 and 1 of about 20 files for one repo (29.9 and 12.9 MB instead of about 300 MB).
  - Date partitioning and liquid on `event_date` alone skip about half the files for one of two days.
  - Liquid on two keys skips 1 of 19 for the same day predicate. With only two distinct dates, the second key spreads each date across most files.
- **No layout helps `q_agg` (full scan) or `q_pr` (filter on `org_id`, which is not a key).** Their differences come from file sizes and compression: the copies sorted by `repo_id` are smaller (Z-ORDER 270.9 MB, liquid 265.2 MB) than the others (311.9–362.2 MB).
- **The hourly baseline already skips by date** (`q_range` reads 96 of 192 files). The hours are written in order, so the per-file min/max stats of `event_date` do not overlap. This lasts only until something rewrites the files without sorting.

### SQL warehouse (Free Edition, 2X-Small)

X: needs the workspace.

```text
make benchmark WAREHOUSE_ID=<id> DATASET='2026-01-13..14 100%'
make benchmark WAREHOUSE_ID=<id> DATASET='2026-01-13..14 100%' FILE_MB=16
```

## Decision

See [ADR-0006](adr/0006-table-layout.md).
