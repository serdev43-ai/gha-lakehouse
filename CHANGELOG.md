## [unreleased]

### 🚀 Features

- *(ingest)* Resilient gh archive downloader with retries and integrity checks
- *(ingest)* Deterministic repo-hash sampling and manifest-based idempotency
- *(ingest)* Sizing and payload-drift measurement commands
- *(bronze)* Auto loader reader with a local file-source twin and ingestion metadata
- *(silver)* Rule-based bot detection and repo rename tracking
- *(silver)* Typed per-event-type parsing with versioned payload schemas
- *(silver)* Idempotent merge-based dedup and change data feed
- *(gold)* Dimensions with scd2 repo and activity, pull request and contributor facts
- *(gold)* Marts for trending repos, time to merge, cohorts, languages, bus factor and bot share
- *(gold)* Cdf-incremental gold build with checkpoints and full-rebuild fallback
- *(dq)* Data contracts and check framework with severity gating
- *(dq)* Dq dashboard queries and failure drill script
- *(bundle)* Asset bundle with dev and prod targets, jobs, schemas and volumes
- *(ops)* Run log, freshness view, reprocess and failure drills
- *(dashboard)* Ai/bi dashboard as bundle resource
- *(site)* Public static site of gold aggregates on github pages
- *(dashboard)* Show most starred repos before the velocity baseline exists

### 🐛 Bug Fixes

- *(gold)* Recompute dates of every silver change, typed tables included
- *(silver)* Bot rules v2 for automation accounts without [bot]
- *(site)* Commit the data snapshot, ignore only the top-level data folder
- *(make)* Run bundle commands through the dev container
- *(jobs)* Make the wheel tasks run on serverless
- *(dashboard)* Use table spec version 2
- *(gold)* Count only loaded days as history

### 📚 Documentation

- Project spec and working rules
- Free edition limits from docs and probe notebook (adr 0001 pending probe run)
- Commands and verified facts in working rules
- Sizing math and adr 0002 sampling strategy
- Data model, schema drift log and adr 0004 silver modeling
- Ci badge and phase 1 status
- Gold data model, adr 0005 and phase 5 status
- Data quality, runbook drills and phase 6 status
- *(adr)* 0007 deployment and auth, 0008 orchestration choices
- Failure drills, observability and phase 8 status
- Final readme, dashboard, scale and cloud mapping
- Regenerate changelog
- Record the first dev deploy and the platform limits found
- Regenerate changelog
- Record the full-week dev run with screenshots
- Regenerate changelog
- Link the live site

### ⚡ Performance

- Layout benchmark and liquid clustering for silver.events_core

### 🧪 Testing

- Local spark+delta session fixture and smoke test
- No-op merge commits no delta version (verified in docker)
- Anonymised gh archive fixtures from pre- and post-trimming hours
- *(silver)* Parsing, dedup, merge idempotency and bot rules
- *(gold)* Hand-computed metrics and incremental equals full rebuild
- *(dq)* Check pass/fail cases, gating and dashboard queries
- *(bundle)* Offline schema validation, job dag vs code and task helpers
- Give the shared Spark session 2 GB and keep less query history

### ⚙️ Miscellaneous Tasks

- Scaffold repo, uv, docker dev image, makefile
- Lint, typecheck and test workflow
- Hourly ingestion and resumable backfill workflows
- Pin setup-uv to an existing release (no v10 major tag)
- Surface failed tests as annotations
- Deploy bundle to dev on main and to prod with approval
- Build and test the site, check internal links
