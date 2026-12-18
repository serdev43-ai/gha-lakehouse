"""Manifest skip / force logic."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from gha_lakehouse.ingest.manifest import Marker, should_skip

pytestmark = pytest.mark.unit
T0 = datetime(2025, 10, 1, 5, tzinfo=UTC)


def marker(status: str, *, pct: int = 10, version: str = "v1", checked: datetime = T0) -> Marker:
    return Marker(
        hour="2025-10-01-5",
        status=status,
        run_id="r",
        sample_pct=pct,  # type: ignore[arg-type]
        filter_version=version,
        started_at=checked,
        finished_at=checked,
    )


def skip(m: Marker | None, *, pct: int = 10, force: bool = False) -> bool:
    return should_skip(m, sample_pct=pct, filter_version="v1", force=force)


def test_no_marker_runs() -> None:
    assert not skip(None)


def test_done_same_settings_skips_force_reruns() -> None:
    assert skip(marker("done"))
    assert not skip(marker("done"), force=True)


def test_done_with_other_sample_or_version_reruns() -> None:
    assert not skip(marker("done"), pct=20)
    assert not skip(marker("done", version="v0"))


def test_failed_always_retries() -> None:
    assert not skip(marker("failed"))


def test_missing_upstream_rechecked_until_48h_after_hour() -> None:
    assert not skip(marker("missing_upstream", checked=T0 + timedelta(hours=2)))
    assert skip(marker("missing_upstream", checked=T0 + timedelta(hours=49)))


def test_marker_roundtrip() -> None:
    m = marker("done")
    assert Marker.model_validate_json(m.to_json()) == m
