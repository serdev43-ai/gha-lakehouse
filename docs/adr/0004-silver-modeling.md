# ADR-0004: Bronze raw payload, silver per-type tables and the payload-trimming drift

- **Status:** accepted for local. The Auto Loader behaviour is still to be verified on Free Edition.
- **Date:** 2026-12-18

## Context

GH Archive lines share a stable top level (`id`, `type`, `actor`, `repo`, `org`, `public`, `created_at`), but `payload` is polymorphic. Its shape depends on the event type, and it changed in October 2025: GitHub trimmed `PullRequestEvent` and `PushEvent`. The measured evidence is in [data-model.md](../data-model.md#schema-drift-log) and [sizing.md](../sizing.md).

If schema inference ran over the payload, the result would be one giant struct whose type changes whenever a new key appears. That would break the stream or silently move data into `_rescued_data`.

## Decisions

1. **Bronze keeps `payload` as raw JSON text.**
   - On Databricks this comes from `cloudFiles.schemaHints = "id STRING, payload STRING, created_at STRING"`.
   - Locally it comes from an explicit schema with `payload STRING`. Spark's JSON source returns the raw text of an object when the field is declared as a string; this is verified by `test_bronze_rows_and_metadata`.
   - New *top-level* fields go to `_rescued_data` on Databricks (`schemaEvolutionMode=rescue`). This is TODO: verify on Free Edition in Phase 3.
2. **Silver has one table per event type**, each with an explicit, all-nullable payload schema that is the union of the pre- and post-trimming fields (`silver/event_schemas.py`). Missing fields become NULL, and a batch never fails because of payload shape.
3. **`payload_shape` column** (`full` / `trimmed`) on the two trimmed types, so gold can restrict a metric to the era that supports it instead of mixing NULLs into averages.
4. **Keys and surrogate ids:**
   - Silver uses natural GitHub ids: `event_id` BIGINT, `actor_id`, `repo_id`. They are stable, unique and already integers.
   - The only surrogate key is `dim_repo.repo_sk` in gold (SCD2), computed as `xxhash64(repo_id, valid_from)`. This is decided for Phase 5.
5. **Time-to-merge after trimming** uses event times: the `opened` event `created_at` and the `merged`-action event `created_at`. PR `created_at`/`merged_at` fields only exist pre-trim. PRs whose `opened` event is before the window are left-censored and excluded.
6. **Quarantine instead of drop:**
   - Ingestion keeps unparsable lines and lines with no integer `repo.id` (real case: `ForkEvent` with `repo: {}`) in `_quarantine/`.
   - Silver keeps rows with an uncastable id, a missing repo or an impossible timestamp in `silver.quarantine_events`, with the reason.

## Consequences

- Q3 and Q6 work on post-trim data, but with different definitions than they would have had pre-trim. Both are documented in ADR-0002 and data-model.md.
- Language for Q5 cannot come from PR payloads after trimming (`base.repo.language` is gone). Sources: `forkee.language` (sparse: 4 of 109 forks in the measured hours) and the optional GitHub REST enrichment of the top-N repos (Phase 5).
- A future payload change will show up as new NULLs in typed columns, not as failures. That is why the Phase 6 checks must include null-rate checks on the key typed columns.
