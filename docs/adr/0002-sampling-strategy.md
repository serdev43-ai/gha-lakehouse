# ADR-0002: Backfill window and sampling strategy

- **Status:** accepted. The sample % is provisional until Free Edition compute is measured.
- **Date:** 2026-12-18
- **Evidence:** [docs/sizing.md](../sizing.md) and [docs/measurements/](../measurements/)

## Context

- The full GH Archive feed for 3 months is ~81.5 GB compressed, ~431 GB raw and ~320 M events ([sizing §4](../sizing.md#4-window-math)). Free Edition has an unpublished daily compute quota and unknown storage limits.
- Measurements also show that the feed is **not uniform over time**:
  - Payloads were trimmed in October 2025. PRs lost `merged_at`/`created_at`/`user`, and pushes lost `commits`/`size`.
  - From autumn 2026 the feed is incomplete. November 2026 hours have ~4.5k events and no PushEvent at all.
- So "the last 3 months" is the wrong default: it would produce wrong activity metrics, not just smaller ones.

## Options

| Option | Per-repo metrics (Q1, Q2, Q3, Q6) | Global shares (Q5, Q7) | Size | Notes |
|---|---|---|---|---|
| (a) Full data, short window (e.g. 1 week) | exact | exact | 6.3 GB gz/week | Too short for cohorts (Q4) and 28-day trending baselines (Q1) |
| (b) Every k-th hour | biased: misses bursts | unbiased in expectation | /k | Breaks daily activity and time-to-merge pairs (opened and merged land in different hours) |
| (c) **Deterministic repo-hash sample** | **exact for sampled repos** | unbiased in expectation, scale ×100/p | ×p/100 | A repo is always in or always out, so PR open→merge pairs stay together |
| (d) Event-type allowlist | exact for kept types | exact for kept types | −7.4 % measured | Drops types no mart uses |
| (e) (c) + (d) | as (c) | as (c) | 4.38 % kept measured | |

## Decision

1. **Window: 2025-12-01 → 2026-03-01 (90 days, 2 160 hours).** It is the most recent 3-month window with a complete feed (~146–151k events/hour measured) and one stable post-trimming schema. A pre-trimming hour (2025-07-16-15) is kept as schema-drift evidence for Phase 3/4, and the silver schemas must parse both shapes.
2. **Repo-hash sample**, 5 % by default (provisional):
   - The rule: `int(sha1(str(repo.id))[:15], 16) % 100 < sample_pct`.
   - It is reproducible in Spark SQL as `conv(substr(sha1(cast(repo_id as string)),1,15),16,10) % 100`.
   - The 5 % default gives ~3.35 GB landed and ~14 M events for the window. We revisit it after measuring compute per hour on Databricks ([sizing §5](../sizing.md#5-what-fits-in-free-edition-todo)).
3. **Type allowlist** (`GHA_EVENT_TYPES`): PushEvent, PullRequestEvent, IssuesEvent, WatchEvent, ForkEvent, IssueCommentEvent, ReleaseEvent, CreateEvent. These are exactly the types silver models. In the measured hour they are 92.6 % of events.
4. **Full-fidelity benchmark days:** 2026-01-13 and 2026-01-14 at 100 % with no allowlist. That is ~1.8 GB gz and ~7.1 M events, and they are used only for the Phase 8 benchmark.
5. **Sampling happens at ingestion.** We drop lines and never modify them. `sample_pct`, `event_types` and `filter_version` are stored in every manifest marker and will be carried into bronze metadata. Changing any of them re-ingests the hour, because the manifest skip rule compares them.

## Consequences and bias

- **Per-repo marts** (trending Q1, daily activity Q2, time-to-merge Q3, bus factor Q6, bot share per repo Q7) are exact for the sampled repos. The dashboard must say that only a 5 % sample of repositories is shown, so a specific popular repo may be absent.
- **Global language share (Q5) and global bot share (Q7)** are unbiased in expectation. Counts are scaled by 100/p, and the scale factor is stored, never hidden.
- **Cohorts (Q4)** are per (actor, repo) pair inside sampled repos. Actors active in several repos are seen only through their sampled repos. This is documented as a limitation.
- **Post-trimming schema:**
  - **Q3 time-to-merge** uses event timestamps: the `opened` event time and the `merged`-action event time (the PR's own `created_at`/`merged_at` fields are gone). PRs opened before 2025-12-01 are left-censored and excluded from Q3.
  - **Bus factor (Q6)** uses pusher and PR author (the actor of the `opened` event). Commit authors are gone from PushEvent.
- **Window left-truncation:** cohorts starting in December 2025 include contributors whose first contribution was earlier. This is documented in the data model.
- **Download cost:** ingestion downloads the full 81.5 GB to filter it. That cost is borne by free GitHub Actions runners, hour by hour with cleanup, not by Databricks compute.
