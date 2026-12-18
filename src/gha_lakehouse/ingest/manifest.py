"""Per-hour manifest markers: the source of truth for what was ingested.

One JSON marker per hour under `_manifest/<hour>.json` in the landing root (the Volume in prod).
An hour is skipped iff a `done` marker with the same sample_pct and filter_version exists, so
re-running a range is a no-op and a crashed backfill resumes where it stopped. `--force` re-ingests.

`missing_upstream` (HTTP 404) is re-checked until a check happens at least MISSING_RECHECK after the
hour, because GH Archive sometimes publishes late; after that the hour is a real upstream gap.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import BaseModel, Field

from gha_lakehouse.ingest.hours import parse_hour_key

Status = Literal["done", "missing_upstream", "failed"]
MISSING_RECHECK = timedelta(hours=48)


class Marker(BaseModel):
    hour: str
    status: Status
    attempts: int = 0
    run_id: str
    sample_pct: int
    filter_version: str
    event_types: list[str] | None = None
    http_status: int | None = None
    etag: str | None = None
    last_modified: str | None = None
    src_bytes: int | None = None
    src_sha256: str | None = None
    out_bytes: int | None = None
    out_sha256: str | None = None
    lines_in: int | None = None
    lines_out: int | None = None
    malformed: int | None = None
    quarantine_bytes: int | None = None
    error: str | None = None
    started_at: datetime
    finished_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    def to_json(self) -> str:
        return self.model_dump_json(indent=2) + "\n"


def should_skip(
    marker: Marker | None,
    *,
    sample_pct: int,
    filter_version: str,
    force: bool,
) -> bool:
    """Decide whether an hour needs (re-)ingestion."""
    if force or marker is None:
        return False
    if marker.status == "done":
        return marker.sample_pct == sample_pct and marker.filter_version == filter_version
    if marker.status == "missing_upstream":
        # Final only if the last check already happened after the re-check window had passed.
        return marker.finished_at - parse_hour_key(marker.hour) >= MISSING_RECHECK
    return False  # failed -> retry
