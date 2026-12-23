# ADR-0001: Where GH Archive ingestion runs

- **Status:** accepted, after `make probe` on the real Free Edition workspace
- **Date:** proposed 2026-12-18, accepted 2026-12-23

## Context

GH Archive publishes one gzip JSON-lines file per hour at `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`. The bronze layer reads files from a Unity Catalog Volume with Auto Loader. Something has to move the hourly files into that Volume.

The Free Edition docs say outbound internet from serverless compute is "restricted to a limited set of trusted domains", but they do not publish the list ([limits](../free-edition-limits.md)). The docs also say that exceeding the daily compute quota shuts compute down for the rest of the day.

## Options

| | (A) Download inside Databricks | (B) GitHub Actions -> Volume via SDK | (C) Local machine -> Volume via SDK |
|---|---|---|---|
| Works on Free Edition? | Yes with plain HTTP from Python, no with `spark.read` on an https URL (probe below) | Yes. Only the Files API over HTTPS | Yes |
| Spends the daily compute quota | Yes: network I/O + gzip + filtering run on serverless | No | No |
| Scheduling | Lakeflow Jobs | Actions cron + `workflow_dispatch` backfill matrix | Manual |
| Reproducible by a reviewer | Needs a workspace | Fork + secrets | Clone + `.env` |
| Risk | The allowlist can change without notice | Runner disk and time limits (handled hour by hour), public-repo minutes are free | Laptop has to be on |

## Probe evidence

Report: [`docs/probes/probe-2026-12-23T075900Z.json`](../probes/probe-2026-12-23T075900Z.json), one serverless notebook run of 43.5 s.

| Check | Result |
|---|---|
| `requests_head` on `data.gharchive.org/2024-01-01-15.json.gz` | 200, `Content-Length` 83,156,149 (0.42 s) |
| `requests_get_1mb` | 200, 1 MiB read (0.57 s) |
| `curl_head` | HTTP/2 200 |
| `spark_read_url` | Fails: `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM`, `HttpsFileSystem hasn't implemented listStatus` |
| `pypi_simple`, `pip_download` | OK |
| `github_api` | 200 |

So GH Archive is reachable from serverless on this workspace today. The probe read 1 MiB, not a whole hour, so it says nothing about sustained throughput or the compute cost of option (A).

## Decision

**(B)**: GitHub Actions downloads, filters and uploads to the Volume. **(C)** is the same code run locally (`gha ingest ... --target volume`). (A) is technically possible, but (B) stays for three reasons:
- it keeps ingestion I/O off the compute quota;
- it does not depend on an undocumented egress allowlist;
- the downloader can be unit-tested and run identically outside Databricks.

## Consequences

- Path (C) was used for the first dev load on 2026-12-23: 4 hours (2026-01-14, 14-17 UTC) at a 5 % sample. Path (B) still has to run with real credentials.
- Ingestion needs workspace credentials outside Databricks (ADR-0007).
- (A) remains a fallback if Actions becomes unavailable. It would have to download with Python and write to the Volume, because Spark cannot read the URL.
