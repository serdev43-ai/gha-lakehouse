"""Hour key generation and parsing (UTC, no zero padding)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from gha_lakehouse.ingest import hours as h

pytestmark = pytest.mark.unit


def test_hour_key_not_zero_padded() -> None:
    assert h.hour_key(datetime(2024, 1, 1, 5, 30, tzinfo=UTC)) == "2024-01-01-5"
    assert h.hour_key(datetime(2024, 1, 1, 23, tzinfo=UTC)) == "2024-01-01-23"


def test_hour_key_converts_to_utc() -> None:
    kyiv = timezone(timedelta(hours=2))
    assert h.hour_key(datetime(2024, 1, 1, 1, tzinfo=kyiv)) == "2023-12-31-23"


@pytest.mark.parametrize("bad", ["2024-01-01-05", "2024-01-01-24", "2024-1-1-5", "2024-01-01"])
def test_parse_rejects_bad_keys(bad: str) -> None:
    with pytest.raises(ValueError):
        h.parse_hour_key(bad)


def test_day_range_is_24_hours_half_open() -> None:
    hours = h.hours_between("2025-10-01", "2025-10-02")
    assert len(hours) == 24
    assert hours[0] == "2025-10-01-0" and hours[-1] == "2025-10-01-23"


def test_range_across_dst_change_has_no_gaps() -> None:
    # Europe switched clocks on 2025-03-30 and 2025-10-26; UTC hours are unaffected.
    assert len(h.hours_between("2025-03-29", "2025-04-01")) == 72
    assert len(h.hours_between("2025-10-25", "2025-10-28")) == 72


def test_range_with_hour_bounds_and_leap_day() -> None:
    assert h.hours_between("2024-02-28-22", "2024-03-01-1") == [
        "2024-02-28-22",
        "2024-02-28-23",
        *[f"2024-02-29-{i}" for i in range(24)],
        "2024-03-01-0",
    ]


def test_last_completed_hours() -> None:
    now = datetime(2025, 10, 1, 12, 20, tzinfo=UTC)
    assert h.last_completed_hours(now, 3) == ["2025-10-01-8", "2025-10-01-9", "2025-10-01-10"]


def test_paths() -> None:
    assert h.url_for("2024-01-01-15") == "https://data.gharchive.org/2024-01-01-15.json.gz"
    assert h.raw_rel_path("2024-01-01-5") == "raw/date=2024-01-01/2024-01-01-5.json.gz"
    assert h.manifest_rel_path("2024-01-01-5") == "_manifest/2024-01-01-5.json"
