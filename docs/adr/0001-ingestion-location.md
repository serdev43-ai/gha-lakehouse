# ADR-0001: Where GH Archive ingestion runs

- **Status:** proposed. This ADR is decided only after `make probe` has run on the real Free Edition workspace.
- **Date:** 2026-12-18

## Context

GH Archive publishes one gzip JSON-lines file per hour at `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`. The bronze layer reads files from a Unity Catalog Volume with Auto Loader. Something has to move the hourly files into that Volume.

The Free Edition docs say outbound internet from serverless compute is "restricted to a limited set of trusted domains", but they do not publish the list ([limits](../free-edition-limits.md)). The docs also say that exceeding the daily compute quota shuts compute down for the rest of the day.

## Options

| | (A) Download inside Databricks | (B) GitHub Actions -> Volume via SDK | (C) Local machine -> Volume via SDK |
|---|---|---|---|
| Works on Free Edition? | Depends on the egress allowlist. **To be probed** | Yes. Only the Files API over HTTPS | Yes |
| Spends the daily compute quota | Yes: network I/O + gzip + filtering run on serverless | No | No |
| Scheduling | Lakeflow Jobs | Actions cron + `workflow_dispatch` backfill matrix | Manual |
| Reproducible by a reviewer | Needs a workspace | Fork + secrets | Clone + `.env` |
| Risk | The allowlist can change without notice | Runner disk and time limits (handled hour by hour), public-repo minutes are free | Laptop has to be on |

## Probe evidence

TODO: paste the relevant parts of `docs/probes/probe-<timestamp>.json` here, covering `requests_head`, `requests_get_1mb`, `curl_head`, `spark_read_url`, `pypi_simple`, `pip_download` and `github_api`.

## Decision

TODO after the probe. Default expectation from the spec: **(B)**, with (C) as the same code path run locally (`gha ingest ...`). Even if (A) works, (B) stays the documented fallback for three reasons:
- it keeps ingestion I/O off the compute quota;
- it does not depend on an undocumented egress allowlist;
- the downloader can then be unit-tested and run identically outside Databricks.

## Consequences

TODO.
