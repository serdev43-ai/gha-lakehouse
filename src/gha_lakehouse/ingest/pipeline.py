"""Ingest a set of hours: manifest check -> download -> filter -> upload -> marker.

Ordering is write-then-mark: the `done` marker is written only after the data file was uploaded and
its size verified. A crash between upload and marker leaves no marker, so the next run redoes the
hour, and the overwrite makes that harmless.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import httpx
import structlog

from gha_lakehouse.ingest.downloader import DownloadResult, download_hour, make_client
from gha_lakehouse.ingest.hours import manifest_rel_path, quarantine_rel_path, raw_rel_path
from gha_lakehouse.ingest.manifest import Marker, should_skip
from gha_lakehouse.ingest.sampling import FILTER_VERSION, filter_hour_file
from gha_lakehouse.ingest.uploader import Sink

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class IngestOptions:
    sample_pct: int = 100
    event_types: Collection[str] | None = None
    force: bool = False
    concurrency: int = 4
    max_attempts: int = 5
    user_agent: str = "gha-lakehouse/0.1 (portfolio data pipeline)"


@dataclass
class IngestSummary:
    run_id: str
    outcomes: Counter[str] = field(default_factory=Counter)
    markers: list[Marker] = field(default_factory=list)

    def to_markdown(self) -> str:
        rows = [
            "| hour | status | lines_in | lines_out | malformed | out MB |",
            "|---|---|---:|---:|---:|---:|",
        ]
        for m in sorted(self.markers, key=lambda m: m.hour):
            mb = f"{m.out_bytes / 1e6:.1f}" if m.out_bytes is not None else ""
            rows.append(
                f"| {m.hour} | {m.status} | {m.lines_in or ''} | {m.lines_out or ''} "
                f"| {m.malformed or ''} | {mb} |"
            )
        counts = ", ".join(f"{k}={v}" for k, v in sorted(self.outcomes.items()))
        return f"### Ingest run `{self.run_id}`\n\n{counts}\n\n" + "\n".join(rows) + "\n"


def read_marker(sink: Sink, hour: str) -> Marker | None:
    text = sink.read_text(manifest_rel_path(hour))
    return Marker.model_validate_json(text) if text else None


async def ingest_one(
    client: httpx.AsyncClient,
    sink: Sink,
    hour: str,
    opts: IngestOptions,
    run_id: str,
    workdir: Path,
) -> tuple[str, Marker | None]:
    """Returns (outcome, marker). outcome: skipped | done | missing_upstream | failed."""
    existing = read_marker(sink, hour)
    if should_skip(
        existing, sample_pct=opts.sample_pct, filter_version=FILTER_VERSION, force=opts.force
    ):
        log.info("ingest.skip", hour=hour, status=existing.status if existing else None)
        return "skipped", None

    started = datetime.now(UTC)
    t0 = time.monotonic()
    base = {
        "hour": hour,
        "run_id": run_id,
        "sample_pct": opts.sample_pct,
        "filter_version": FILTER_VERSION,
        "event_types": sorted(opts.event_types) if opts.event_types else None,
        "started_at": started,
    }
    src = workdir / f"{hour}.src.json.gz"
    dst = workdir / f"{hour}.json.gz"
    quarantine = workdir / f"{hour}.quarantine.jsonl.gz"
    try:
        dl: DownloadResult = await download_hour(client, hour, src, max_attempts=opts.max_attempts)
        if dl.status == "missing_upstream":
            marker = Marker(
                status="missing_upstream", attempts=dl.attempts, http_status=404, **base
            )
            await asyncio.to_thread(sink.write_text, manifest_rel_path(hour), marker.to_json())
            log.warning("ingest.missing_upstream", hour=hour)
            return "missing_upstream", marker

        stats = await asyncio.to_thread(
            filter_hour_file,
            src,
            dst,
            quarantine,
            sample_pct=opts.sample_pct,
            event_types=opts.event_types,
        )
        await asyncio.to_thread(sink.put_file, dst, raw_rel_path(hour))
        if stats.malformed:
            await asyncio.to_thread(sink.put_file, quarantine, quarantine_rel_path(hour))
        marker = Marker(
            status="done",
            attempts=dl.attempts,
            http_status=dl.http_status,
            etag=dl.etag,
            last_modified=dl.last_modified,
            src_bytes=dl.size,
            src_sha256=dl.sha256,
            out_bytes=stats.out_bytes,
            out_sha256=stats.out_sha256,
            lines_in=stats.lines_in,
            lines_out=stats.lines_out,
            malformed=stats.malformed,
            quarantine_bytes=stats.quarantine_bytes,
            **base,
        )
        # Write-then-mark: only now does the hour count as ingested.
        await asyncio.to_thread(sink.write_text, manifest_rel_path(hour), marker.to_json())
        log.info(
            "ingest.done",
            hour=hour,
            file=raw_rel_path(hour),
            bytes=stats.out_bytes,
            rows=stats.lines_out,
            lines_in=stats.lines_in,
            malformed=stats.malformed,
            duration_s=round(time.monotonic() - t0, 2),
        )
        return "done", marker
    except Exception as exc:  # one bad hour must not stop the others
        log.error("ingest.failed", hour=hour, error=f"{type(exc).__name__}: {exc}")
        marker = Marker(status="failed", error=f"{type(exc).__name__}: {exc}"[:500], **base)
        # A failed marker never hides data: `failed` is always retried.
        try:
            await asyncio.to_thread(sink.write_text, manifest_rel_path(hour), marker.to_json())
        except Exception as mark_exc:
            log.error("ingest.mark_failed", hour=hour, error=str(mark_exc))
        return "failed", marker
    finally:
        for p in (src, dst, quarantine):  # runners have little disk: clean up per hour
            p.unlink(missing_ok=True)


async def ingest_hours_async(
    hours: Sequence[str],
    sink: Sink,
    opts: IngestOptions,
    run_id: str,
    client: httpx.AsyncClient | None = None,
) -> IngestSummary:
    summary = IngestSummary(run_id=run_id)
    sem = asyncio.Semaphore(opts.concurrency)
    own_client = client is None
    http = client or make_client(opts.user_agent)
    try:
        with tempfile.TemporaryDirectory(prefix="gha-ingest-") as tmp:
            workdir = Path(tmp)

            async def bounded(hour: str) -> tuple[str, Marker | None]:
                async with sem:
                    return await ingest_one(http, sink, hour, opts, run_id, workdir)

            for outcome, marker in await asyncio.gather(*(bounded(h) for h in hours)):
                summary.outcomes[outcome] += 1
                if marker is not None:
                    summary.markers.append(marker)
    finally:
        if own_client:
            await http.aclose()
    log.info("ingest.summary", **dict(summary.outcomes))
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as fh:
            fh.write(summary.to_markdown())
    return summary


def ingest_hours(
    hours: Sequence[str], sink: Sink, opts: IngestOptions, run_id: str
) -> IngestSummary:
    return asyncio.run(ingest_hours_async(hours, sink, opts, run_id))


def status_table(sink: Sink, hours: Sequence[str]) -> dict[str, str]:
    """hour -> done | missing_upstream | failed | not_started (one listing)."""
    present = set(sink.list_dir("_manifest"))
    result: dict[str, str] = {}
    for hour in hours:
        if f"{hour}.json" not in present:
            result[hour] = "not_started"
            continue
        marker = read_marker(sink, hour)
        result[hour] = marker.status if marker else "not_started"
    return result
