# Sizing

Every number below comes from a command in this repo. The raw outputs are in [`measurements/`](measurements/). Anything not measured yet is marked **X** (TODO).

Measured on 2026-12-18 against `https://data.gharchive.org`.

## 1. GH Archive volume changed a lot in 2025–2026

`gha ingest size-series --start 2025-01-01 --end 2026-12-18 --every-days 7` reads the compressed size of hour 15 UTC once a week ([tsv](measurements/size-series-2025-2026-h15-weekly.tsv)):

| Period | Hour 15 UTC, MB (gz) | What it is |
|---|---|---|
| 2025-01 → 2025-05-21 | 132–154 | full payloads |
| 2025-05-28 → 2025-10-08 | 87–106 | step down |
| 2025-10-15 → 2026-02 | 25–45 (mostly 34–40) | **payload trimming** (bytes per event drop, event count does not) |
| 2026-03 → 2026-07 | 16–38, sliding down | |
| 2026-08 → 2026-12 | 1–28, mostly 3–12 | **incomplete feed** (see below) |

`gha ingest measure-files <hours>` downloads whole hours and counts lines and event types ([json](measurements/measure-files-window.json), [json](measurements/measure-files.json)):

| Hour | gz MB | raw MB | raw/gz | Events | Bytes/event | PushEvent | WatchEvent |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2024-09-16-23 | 97.2 | 712.8 | 7.33 | 172 563 | 4 131 | 104 517 | 5 530 |
| 2025-07-16-15 | 90.7 | 684.9 | 7.55 | 163 230 | 4 196 | 97 143 | 5 429 |
| **2026-01-14-15** | **36.7** | **194.3** | **5.29** | **145 914** | **1 332** | 102 440 | 2 939 |
| 2026-09-05-12 | 74.2 | 368.6 | 4.97 | 77 906 | 4 732 | 7 303 | 5 463 |
| 2026-10-21-0 | 11.5 | 52.5 | 4.55 | 50 039 | 1 049 | 38 701 | 200 |
| 2026-11-18-15 | 4.2 | 21.1 | 5.00 | 4 500 | 4 686 | **0** | 232 |

Takeaways:
- **The late-2025 drop is payload trimming, not lost events.** Between July 2025 and January 2026 the event count stays in the same range (163k vs 146k per hour) while bytes per event fall from ~4.2 KB to ~1.3 KB. `gha ingest payload-keys` shows what disappeared ([before](measurements/payload-keys-2025-07-16-15.json), [after](measurements/payload-keys-2026-01-14-15.json)):
  - `PushEvent` lost `commits`, `size` and `distinct_size`.
  - `PullRequestEvent.payload.pull_request` shrank from ~50 keys (incl. `merged_at`, `created_at`, `user`, `additions`) to `base, head, id, number, url`.
  - At the same time, new PR actions appeared: `merged`, `labeled`, `assigned`, ...
- **From autumn 2026 the feed is incomplete.** November 2026 hours have ~4.5k events and **no PushEvent or CreateEvent at all**. Activity metrics from these months would be wrong, not just smaller.
- Some `ForkEvent` lines have an empty `repo: {}`. Ingestion quarantines them (2–5 per hour in the 3 hours below) instead of dropping them silently.

## 2. Chosen window: 2025-12-01 → 2026-03-01 (90 days)

This is the most recent 3-month window where the feed is complete and the schema is stable (post-trimming only). See [ADR-0002](adr/0002-sampling-strategy.md).

`gha ingest probe-sizes --start 2025-12-01 --end 2026-03-01 --sample-hours 48` ([json](measurements/head-sizes-2025-12-to-2026-02.json)):

| Statistic (48 random hours) | MB (gz) |
|---|---:|
| mean | 37.72 |
| median | 38.17 |
| p95 | 43.09 |
| min / max | 30.99 / 46.77 |

No hour in the sample was missing upstream.

## 3. Real ingestion of 3 hours

```text
$ GHA_EVENT_TYPES=PushEvent,PullRequestEvent,IssuesEvent,WatchEvent,ForkEvent,IssueCommentEvent,ReleaseEvent,CreateEvent \
  gha ingest range --start 2026-01-14-14 --end 2026-01-14-17 --sample-pct 5
{"run_id": "808368b97dfe", "hours": 3, "done": 3}
$ gha ingest range --start 2026-01-14-14 --end 2026-01-14-17 --sample-pct 5      # rerun
{"run_id": "2bcf8cee23a8", "hours": 3, "skipped": 3}
$ gha ingest status --start 2026-01-14 --end 2026-01-15
done=3 missing_upstream=0 failed=0 not_started=21 total=24
```

| Hour | lines_in | lines_out | kept | malformed | src MB | out MB | wall s (download + filter, laptop) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2026-01-14-14 | 150 922 | 6 720 | 4.45 % | 4 | 38.16 | 1.57 | 5 |
| 2026-01-14-15 | 145 914 | 6 277 | 4.30 % | 2 | 36.71 | 1.41 | 2 |
| 2026-01-14-16 | 147 103 | 6 432 | 4.37 % | 5 | 39.59 | 1.68 | 4 |
| **mean** | **147 980** | **6 476** | **4.38 %** | | **38.15** | **1.55** | |

The hours ran concurrently (concurrency 4). Wall time is from the manifest's `started_at`/`finished_at`, rounded to whole seconds.

The kept share (4.38 %) is lower than 5 % because the type allowlist drops a share of events. In the fully measured hour 2026-01-14-15, the 8 allowed types are 135 069 of 145 914 events (92.6 %), and 5 % × 92.6 % = 4.63 %. The remaining difference is the repo-hash sample landing slightly under 5 % for these particular repositories.

Each hour file is published about 5 minutes after the hour ends. `Last-Modified` for hour H is H+1:05 UTC. So the hourly workflow runs at minute 20 and ingests the last 3 completed hours.

## 4. Window math

Notation: H = hours in window, S = mean gz MB/hour, r = raw/gz ratio, E = events/hour, k = kept share.

| Quantity | Formula | Value |
|---|---|---:|
| Hours | H = 90 × 24 | 2 160 |
| Download (full feed, gz) | H × S = 2 160 × 37.72 MB | **81.5 GB** |
| Uncompressed (full) | H × S × r = 81.5 GB × 5.29 | 431 GB |
| Events (full) | H × E = 2 160 × 147 980 | 320 M |
| Landed in Volume, 5 % + allowlist (gz) | H × 1.55 MB | **3.35 GB** |
| Events in bronze, 5 % + allowlist | H × 6 476 | **14.0 M** |
| Same at 10 % | ×2 | 6.7 GB / 28 M |
| Full-fidelity benchmark days, 100 %, 2 days | 48 × 37.72 MB, 48 × 147 980 | 1.8 GB / 7.1 M |

Ingestion always downloads the full hour (81.5 GB for the window) and samples locally, so the sample % affects storage and Databricks compute, not download volume.

## 5. What fits in Free Edition: TODO

| Measure | Method | Value |
|---|---|---|
| `gha_daily`, first full run (2026-12-23; 5 hours in silver and gold, 1 new hour in bronze) | job run: wall time, execution time per task | 445 s wall; bronze 42 s, silver 116 s, gold 98 s, three DQ tasks 117 s |
| Ingest of 163 hours, 24.0 M source events -> 1 064 134 sampled rows, 250 MB (2026-12-23, laptop -> Volume, 4 parallel) | `gha ingest range`, wall time | 429 s, 0 failed hours |
| `gha_daily` on that week (163 new hours) | job run: wall time, execution time per task | 562 s wall; bronze 53 s, silver 147 s, gold 129 s, three DQ tasks 138 s |
| Compute to bronze + silver 1 hour (5 %) | `system.billing.usage` (readable, but empty an hour after the first run) | **X** |
| Daily quota | not published. Observe when compute stops | **X** |
| Max hours/day we can process | quota / per-hour cost | **X** |
| Volume storage limit | not published | **X** |

Until these are measured, the default stays **5 %** (14 M events). It will be raised to 10 % only if the measured per-hour compute allows backfilling the window in a few days.
