# ADR-0005: Gold star schema, metric definitions and CDF-incremental builds

- **Status:** accepted for local. Language enrichment and the Databricks run are pending.
- **Date:** 2026-12-19

## Context

Gold answers Q1–Q7 (see the [README](../../README.md#who-uses-this-data-and-why)). Silver is append-mostly: events are immutable, but `actors.is_bot` can flip to true later, because the behaviour rules fire on later batches. The October 2025 payload trimming (ADR-0004) removed PR timestamps and the PR base-repo language.

Free Edition compute is quota-limited, so a gold run must not rescan the whole window when one hour arrives.

## Decisions

### Model
- **Dimensions:**
  - `dim_date` and `dim_event_type`.
  - `dim_actor`: SCD1, MERGE on `actor_id`.
  - `dim_repo`: SCD2, with a new version on each rename. `repo_sk = xxhash64(repo_id, valid_from)`.
- **Facts:**
  - `fct_repo_daily_activity`: repo × day.
  - `fct_pull_request`: an accumulating snapshot per PR.
  - `fct_contributor_monthly`: actor × repo × month, humans only.
- Facts join `dim_repo` on `repo_id` (with `is_current`, or `event_date` between `valid_from` and `valid_to` for the historical name). Facts carry no `repo_sk`: `valid_from` comes from the earliest observed event, so a late-arriving older event can move it, and a stored surrogate key in a fact would go stale. `dim_repo` is small, so it is rebuilt whole on every run.

### Definitions (all in `gold/facts.py`)
- **Star:** `WatchEvent` with `action = 'started'`.
- **Merged PR:** `action = 'merged'` (post-trim), or `closed` with `payload.pull_request.merged = true` (pre-trim).
- **Time to merge:** merged time minus opened time.
  - Opened time is the observed `opened` event, or the pre-trim payload `created_at`.
  - A PR whose opening is not observed inside the window is **left-censored** and gets no time to merge. It would otherwise be undercounted.
- **Contribution** (cohorts, bus factor):
  - cohorts count a push, a PR opened or an issue opened by a human;
  - the bus factor counts pushes by the pusher plus merged PRs by their author.
- **Bot:** `silver.actors.is_bot`, which is sticky and includes the behaviour rules, OR the event's login rule. Human metrics exclude bots.
- **Trending (Q1):**
  - stars in `[d-6, d]` versus `[d-13, d-7]`;
  - a z-score against the 28 days before the week;
  - only for days with 34 days of loaded history. The calendar is cut to the days that have data (`observed_dates`): the configured window starts earlier than a short load, and the first `dev` run reported growth from zero because of it (2026-12-23). Bus factor uses the same calendar;
  - only for repos with at least `trending_min_stars_7d` stars (default 20).
  - The baseline assumes the window is fully ingested: an un-ingested day counts as zero stars.
- **Bus factor (Q6):** the smallest number of humans covering ≥ 50 % of contributions in the trailing 90 days. Repos with fewer than 10 contributions are omitted. It is computed for Sundays and the last day of the window.

### Incremental builds (`gold/job.py`, `gold/cdf.py`)
- `ops.cdf_checkpoints` stores, per silver table, the last version reflected in gold. It is advanced only after every gold write succeeded.
- Affected keys come from the change feed:
  - event dates of every change (insert, delete, update) in `events_core` and in the typed tables the facts read (PR, issues, watch, release). Until Phase 8 only inserted `events_core` rows counted, so a DELETE or RESTORE confined to one typed table did not reach gold. Failure Drill 5 found this ([runbook](../runbook.md));
  - every date with events of actors whose `is_bot` flipped (`update_postimage`);
  - `(repo_id, pr_number)` of changed PR events (any change type).
- Facts are recomputed **from silver** for those keys, never by adding change rows to existing totals. That keeps reruns idempotent and makes a bot flip correct.
  - Daily and monthly facts: `replaceWhere` on the affected dates or months.
  - `fct_pull_request`: MERGE.
- Marts are small aggregates over facts and are rebuilt fully every run.
- If the change feed for the checkpointed range cannot be read (for example after VACUUM), the run falls back to a full rebuild. If no silver table has a new version, the run is a no-op.
- Proof:
  - `test_incremental_equals_full_rebuild` covers a bot flip and old dates;
  - a run on 4 real hours is in [data-model.md](../data-model.md#gold).

## Consequences

- **Q5 cannot be answered from GH Archive alone after October 2025.** On the 4 measured hours, 10 806 of 10 810 repos have no language (only `forkee.language` is left).
  - Next step: enrich the top-N repos per period through the GitHub REST API (`GET /repos/{owner}/{repo}`, ETag, rate-limit headers, needs `GITHUB_TOKEN`). `dims.repo_language` already ranks a `github_api` source first.
  - Until then, Q5 shows mostly `unknown` and must say so.
- Q3 on post-trim data relies on observing both the `opened` and the `merged` event inside the window, so short windows censor most PRs. On the 4 measured hours, 870 of 1 692 PRs were censored.
- Recomputing affected dates from silver costs a scan of those dates rather than of only the change rows. This is cheap with date-clustered silver tables and is what makes the result exact.
