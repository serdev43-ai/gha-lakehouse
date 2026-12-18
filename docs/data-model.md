# Data model

Layers: landing files → **bronze** (raw lines) → **silver** (typed, deduplicated, CDF on) → **gold** (star schema, Phase 5). This page covers bronze and silver. Numbers come from `gha local counts` on the local lake (see "Measured").

## Bronze

### `bronze.gha_events`
- **Grain:** one row per raw JSON line in a landing file. There is no dedup, and the table is append-only.
- **Writer:**
  - Databricks: Auto Loader with schema hints `id STRING, payload STRING, created_at STRING` and `rescuedDataColumn=_rescued_data`.
  - Local: Spark JSON file source with the same explicit schema. `_rescued_data` is always NULL locally.

| Column | Type | Meaning |
|---|---|---|
| id | STRING | GitHub event id as text (cast in silver) |
| type | STRING | e.g. `PushEvent` |
| actor | STRUCT<id BIGINT, login, display_login> | who did it |
| repo | STRUCT<id BIGINT, name> | `owner/repo` at event time |
| org | STRUCT<id BIGINT, login> | optional |
| payload | STRING | **raw JSON text**. Its shape depends on type and era |
| public | BOOLEAN | |
| created_at | STRING | ISO-8601 UTC, cast in silver |
| _rescued_data | STRING | Auto Loader: fields that did not fit the schema |
| _source_file, _file_modification_time | STRING, TIMESTAMP | from the file `_metadata` column |
| _source_hour | STRING | `YYYY-MM-DD-H`, parsed from the file name |
| _ingested_at | TIMESTAMP | when the row was appended |

## Silver

All silver tables have `delta.enableChangeDataFeed = true` and are written by MERGE. A replayed batch inserts 0 rows and commits no new version: this is proven by `tests/integration/test_bronze_silver.py`.

| Table | Grain / key | Notes |
|---|---|---|
| `events_core` | `event_id` (BIGINT) | all event types. Columns: event_type, created_at (TIMESTAMP UTC), event_date, actor_id/login, repo_id/name, org_id, is_bot + bot_reason (login rules), _source_hour, _ingested_at |
| `push_events` | `event_id` | push_id, ref, head_sha, before_sha. size/distinct_size/commit_count exist **pre-trim only**. `payload_shape` = full / trimmed |
| `pull_request_events` | `event_id` | action, pr_number, pr_id, base/head ref. merged, merged_at, pr_created_at, pr_closed_at, author_id, additions/deletions/changed_files, base_repo_language exist **pre-trim only**. `payload_shape` |
| `issues_events` | `event_id` | action, issue_number/id, state, author_id, issue_created_at/closed_at |
| `watch_events` | `event_id` | action (`started` = a star, GitHub's legacy naming) |
| `fork_events` | `event_id` | forkee_id, forkee_full_name, forkee_language |
| `issue_comment_events` | `event_id` | action, issue_number/id, comment_id, is_pull_request |
| `release_events` | `event_id` | action, release_id, tag_name, prerelease, draft |
| `create_events` | `event_id` | ref_type, ref, master_branch |
| `actors` | `actor_id` | latest login, first_seen, last_seen, **sticky** is_bot, bot_reason (rule id) |
| `repo_names` | `(repo_id, repo_name)` | first_seen / last_seen. More than one name per repo_id means a rename. Feeds SCD2 `dim_repo` |
| `quarantine_events` | `(payload_sha256, _source_hour)` | rows failing hard rules, with `_quarantine_reason`: event_id_not_castable, missing_repo_id, created_at_not_parsable / too_old / in_future |

Every per-type table also carries `created_at`, `event_date`, `repo_id` and `actor_id`, so marts need no join back to `events_core`.

**Dedup:**
- Within a batch, `row_number()` over `event_id` keeps the latest `_ingested_at`.
- Across batches, the MERGE `WHEN NOT MATCHED INSERT` on `event_id` does the job.
- Events are immutable, so event tables never UPDATE.

**Bots (rules v1, `silver/bots.py`):**
- `suffix_bot`: the login ends with `[bot]`.
- `known_list`: the login is in [`seeds/known_bots.csv`](../src/gha_lakehouse/silver/seeds/known_bots.csv).
- `rate_hourly`: more than 500 events by one actor in one hour.
- `fanout_daily`: more than 100 distinct repos by one actor in one day.

The behaviour rules are evaluated per micro-batch (≤ 24 hour files), so a day split across batches can under-count `fanout_daily`. The thresholds are configurable and have not been tuned on data yet. All human metrics in gold exclude `actors.is_bot`.

## Schema drift log

| When | Type | What changed | Evidence |
|---|---|---|---|
| Oct 2025 (between the 2025-10-08 and 2025-10-15 samples) | PullRequestEvent | `payload.pull_request` went from ~50 keys to `{base, head, id, number, url}`: `merged_at`, `created_at`, `closed_at`, `user`, `additions`, ... are gone. New actions appeared: `merged`, `labeled`, `unlabeled`, `assigned` | [payload-keys 2025-07-16-15](measurements/payload-keys-2025-07-16-15.json) vs [2026-01-14-15](measurements/payload-keys-2026-01-14-15.json), size series |
| Oct 2025 | PushEvent | `commits`, `size` and `distinct_size` are gone | same |
| Oct 2025 | CreateEvent / DeleteEvent | new field `full_ref` (not used) | fixtures |
| Oct 2025 | ForkEvent | new field `action` (not used) | fixtures |
| ≥ 2026-01 | ForkEvent | some lines have `repo: {}` (no repo id), so ingestion quarantines them | `_quarantine/` in landing, 2–5 per hour |
| Autumn 2026 | all | the feed is incomplete (Nov 2026: ~4.5k events/hour, no PushEvent) | [sizing](sizing.md) |

Silver parses both shapes with one schema per type (the union of fields). `payload_shape` records which era a row came from, so a metric can be restricted to the rows that support it.

## Measured (local lake, 3 real hours, 5 % sample + type allowlist)

Hours 2026-01-14-14 … 2026-01-14-16. Commands: `gha ingest range ... --sample-pct 5`, `gha local bronze`, `gha local silver`, `gha local counts`. Measured on 2026-12-18.

| Table | Rows |
|---|---:|
| bronze.gha_events | 19 429 (= sum of `lines_out` in the 3 manifests: 6 720 + 6 277 + 6 432) |
| silver.events_core | 19 429 (duplicate ids in these hours: 0) |
| silver.push_events | 13 992 (all `trimmed`) |
| silver.create_events | 1 774 |
| silver.pull_request_events | 1 552 (all `trimmed`; actions: opened 577, merged 465, labeled 349, closed 87, assigned 54, unlabeled 15, reopened 5) |
| silver.issue_comment_events | 701 |
| silver.issues_events | 692 |
| silver.watch_events | 522 (all `started`) |
| silver.fork_events | 109 (`forkee_language` set on 4) |
| silver.release_events | 87 |
| silver.actors | 8 011 (bots: 139 `suffix_bot`, 2 `known_list`) |
| silver.repo_names | 8 772 pairs for 8 762 repos (10 repos seen under two names) |
| silver.quarantine_events | 0 |

Reruns: `gha local bronze` appended 0 rows, and `gha local silver` found no new micro-batch (checkpoint). The databricks numbers for the 90-day window are **X** (Phase 3/4 on Free Edition).
