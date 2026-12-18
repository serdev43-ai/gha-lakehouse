"""End-to-end ingestion into a LocalSink: idempotency, force, missing hours, write-then-mark."""

from __future__ import annotations

import asyncio
import gzip
from pathlib import Path

import httpx
import pytest
import respx

from gha_lakehouse.ingest.hours import manifest_rel_path, raw_rel_path
from gha_lakehouse.ingest.pipeline import (
    IngestOptions,
    IngestSummary,
    ingest_hours_async,
    read_marker,
    status_table,
)
from gha_lakehouse.ingest.uploader import LocalSink, Sink
from tests.unit.helpers import event, gz_lines

pytestmark = pytest.mark.unit
HOURS = ["2024-01-01-0", "2024-01-01-1", "2024-01-01-2"]


def url(hour: str) -> str:
    return f"https://data.gharchive.org/{hour}.json.gz"


def mock_archive(missing: set[str] = frozenset()) -> None:  # type: ignore[assignment]
    for i, hour in enumerate(HOURS):
        if hour in missing:
            respx.get(url(hour)).mock(return_value=httpx.Response(404))
        else:
            body = gz_lines([event(i * 100 + j, j) for j in range(40)] + [b"{broken"])
            respx.get(url(hour)).mock(return_value=httpx.Response(200, content=body))


def ingest(sink: Sink, **kw: object) -> IngestSummary:
    opts = IngestOptions(sample_pct=50, max_attempts=1, **kw)  # type: ignore[arg-type]
    return asyncio.run(ingest_hours_async(HOURS, sink, opts, run_id="test"))


@respx.mock
def test_ingest_then_rerun_is_noop(tmp_path: Path) -> None:
    mock_archive()
    sink = LocalSink(tmp_path)
    first = ingest(sink)
    assert first.outcomes == {"done": 3}
    m = read_marker(sink, HOURS[0])
    assert m is not None and m.lines_in == 41 and m.malformed == 1 and m.sample_pct == 50
    kept = gzip.decompress((tmp_path / raw_rel_path(HOURS[0])).read_bytes()).splitlines()
    assert len(kept) == m.lines_out
    assert (tmp_path / "_quarantine/date=2024-01-01/2024-01-01-0.jsonl.gz").exists()

    second = ingest(sink)
    assert second.outcomes == {"skipped": 3}
    assert status_table(sink, HOURS) == dict.fromkeys(HOURS, "done")


@respx.mock
def test_force_and_changed_sample_reingest(tmp_path: Path) -> None:
    mock_archive()
    sink = LocalSink(tmp_path)
    ingest(sink)
    assert ingest(sink, force=True).outcomes == {"done": 3}
    opts = IngestOptions(sample_pct=20, max_attempts=1)
    assert asyncio.run(ingest_hours_async(HOURS, sink, opts, "t")).outcomes == {"done": 3}


@respx.mock
def test_missing_hour_does_not_crash(tmp_path: Path) -> None:
    mock_archive(missing={HOURS[1]})
    sink = LocalSink(tmp_path)
    assert ingest(sink).outcomes == {"done": 2, "missing_upstream": 1}
    assert status_table(sink, [*HOURS, "2024-01-01-3"]) == {
        HOURS[0]: "done",
        HOURS[1]: "missing_upstream",
        HOURS[2]: "done",
        "2024-01-01-3": "not_started",
    }


class FailingUploadSink(LocalSink):
    def put_file(self, local: Path, rel_path: str) -> int:
        raise OSError("upload failed")


@respx.mock
def test_upload_failure_writes_no_done_marker(tmp_path: Path) -> None:
    mock_archive()
    sink = FailingUploadSink(tmp_path)
    assert ingest(sink).outcomes == {"failed": 3}
    marker = read_marker(sink, HOURS[0])
    assert (
        marker is not None and marker.status == "failed" and "upload failed" in (marker.error or "")
    )
    assert not (tmp_path / raw_rel_path(HOURS[0])).exists()
    # The next run retries failed hours.
    assert ingest(LocalSink(tmp_path)).outcomes == {"done": 3}


@respx.mock
def test_step_summary_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mock_archive()
    summary_file = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))
    ingest(LocalSink(tmp_path / "landing"))
    text = summary_file.read_text()
    assert "done=3" in text and "| 2024-01-01-0 | done |" in text


def test_manifest_path_layout() -> None:
    assert manifest_rel_path("2024-01-01-0") == "_manifest/2024-01-01-0.json"
