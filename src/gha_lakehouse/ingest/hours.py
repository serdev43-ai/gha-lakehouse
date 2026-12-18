"""GH Archive hour keys.

GH Archive names files `YYYY-MM-DD-H.json.gz` with H in 0..23 and **no zero padding**
(`2024-01-01-5`, not `2024-01-01-05`). Everything here is UTC, so there are no DST gaps or repeats.
Ranges are half-open: `[start, end)`.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

BASE_URL = "https://data.gharchive.org"
_KEY_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-(\d{1,2})$")
ONE_HOUR = timedelta(hours=1)


def hour_key(ts: datetime) -> str:
    """UTC datetime -> `YYYY-MM-DD-H`. Naive datetimes are treated as UTC."""
    ts = ts.astimezone(UTC) if ts.tzinfo else ts.replace(tzinfo=UTC)
    return f"{ts:%Y-%m-%d}-{ts.hour}"


def parse_hour_key(key: str) -> datetime:
    """`YYYY-MM-DD-H` -> aware UTC datetime at the start of that hour. Rejects zero-padded hours."""
    m = _KEY_RE.match(key)
    if not m:
        raise ValueError(f"not an hour key: {key!r}")
    y, mo, d, h = m.groups()
    if len(h) == 2 and h.startswith("0"):
        raise ValueError(f"hour must not be zero-padded: {key!r}")
    hour = int(h)
    if hour > 23:
        raise ValueError(f"hour out of range: {key!r}")
    return datetime(int(y), int(mo), int(d), hour, tzinfo=UTC)


def parse_bound(value: str) -> datetime:
    """Accept `YYYY-MM-DD` (midnight UTC) or an hour key."""
    if _KEY_RE.match(value):
        return parse_hour_key(value)
    return datetime.combine(date.fromisoformat(value), datetime.min.time(), tzinfo=UTC)


def hour_range(start: datetime, end: datetime) -> Iterator[str]:
    """Hour keys in `[start, end)`; both bounds are truncated to the hour."""
    cur = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    stop = end.astimezone(UTC)
    while cur < stop:
        yield hour_key(cur)
        cur += ONE_HOUR


def hours_between(start: str, end: str) -> list[str]:
    """CLI helper: `--start 2025-10-01 --end 2025-10-02` -> the 24 hours of 2025-10-01."""
    return list(hour_range(parse_bound(start), parse_bound(end)))


def last_completed_hours(now: datetime, n: int, *, delay: timedelta = ONE_HOUR) -> list[str]:
    """The `n` most recent hours that ended at least `delay` before `now` (oldest first)."""
    newest_end = (now.astimezone(UTC) - delay).replace(minute=0, second=0, microsecond=0)
    return list(hour_range(newest_end - n * ONE_HOUR, newest_end))


def url_for(key: str) -> str:
    parse_hour_key(key)  # validate
    return f"{BASE_URL}/{key}.json.gz"


def hour_date(key: str) -> str:
    return f"{parse_hour_key(key):%Y-%m-%d}"


def raw_rel_path(key: str) -> str:
    """Path of the filtered hour file relative to the landing root."""
    return f"raw/date={hour_date(key)}/{key}.json.gz"


def quarantine_rel_path(key: str) -> str:
    return f"_quarantine/date={hour_date(key)}/{key}.jsonl.gz"


def manifest_rel_path(key: str) -> str:
    return f"_manifest/{key}.json"
