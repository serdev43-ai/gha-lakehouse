# At 100x: the full feed

This project keeps 5 % of repos over 90 days, about 14 M events. This page is a design note about the full feed over years. The volumes come from [sizing.md](sizing.md); nothing here has been built or measured.

| | Now | Full feed |
|---|---:|---:|
| Events per day | about 0.16 M | about 3.5 M |
| Compressed input per 90 days | 3.35 GB landed | 81.5 GB |
| Raw JSON per 90 days | about 19 GB | 431 GB |
| Raw JSON per year | | about 1.7 TB |

The newer, trimmed payloads are the small case. Hours from early 2025 are three to four times larger, so a history of several years is a multi-terabyte table.

## What would change

**Landing.** Files would go straight to object storage (S3 or ADLS) as an external location, not through the Files API into a Volume. The downloader already works per hour and is idempotent, so the hours can be spread over many workers.

**Bronze.** Auto Loader would use file notifications instead of listing directories. The payload stays a string: it survived the October 2025 schema change without a rewrite. It is also the largest column, so older bronze would move to cheaper storage or expire once silver is verified.

**Silver.** The MERGE on `event_id` becomes the bottleneck, because it has to find matches in a large table. Duplicates arrive close in time, so the match condition would also require the same `event_date`, and only a few days of files would be read. Micro-batches need a size limit; a full-day batch already ran out of memory on the local machine.

**Table layout.** Clustering by `event_date` was chosen for a small table where gold reads whole days. With per-repo reads, `(event_date, repo_id)` becomes the first candidate, and `fct_repo_daily_activity` by `(repo_id, event_date)` the second. Rerun the benchmark before deciding ([ADR-0006](adr/0006-table-layout.md)).

**Gold.** Facts are already incremental. Marts are full refreshes, which stops being cheap. Trending needs only the last 35 days and bus factor the last 90, so both can read a bounded window. Cohorts need state per person: the first month of activity in its own table.

**Compute.** Serverless jobs are fine while runs are short. A steady, heavy MERGE is where a job cluster with spot workers should be priced against it.

**Fresher data.** The GitHub Events API gives events within minutes, but it is rate limited and returns only recent events. It could feed the same silver tables, with GH Archive as the complete source that corrects them later.

**Cost control.** Budgets and alerts on `system.billing.usage`, a tag on every job, warehouse auto-stop, and VACUUM with a retention that matches the restore window in the [runbook](runbook.md#vacuum-and-time-travel-retention).

**Governance.** Grants to groups instead of one owner, a service principal for deployments, and logins masked outside the engineering group. Logins are personal data, and at this scale they cover most active GitHub users.
