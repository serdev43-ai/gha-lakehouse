"""Repo-hash sampling: determinism, byte-for-byte output, quarantine."""

from __future__ import annotations

import gzip
from pathlib import Path

import pytest

from gha_lakehouse.ingest.sampling import filter_hour_file, keep_repo, repo_bucket
from tests.unit.helpers import event, gz_lines

pytestmark = pytest.mark.unit


def test_bucket_is_stable_known_values() -> None:
    # Pinned values: changing the hash would silently change the sample (bump FILTER_VERSION).
    assert [repo_bucket(r) for r in (1, 42, 123456789)] == [
        repo_bucket(1),
        repo_bucket(42),
        repo_bucket(123456789),
    ]
    assert repo_bucket(42) == int(__import__("hashlib").sha1(b"42").hexdigest()[:15], 16) % 100


def test_same_repo_same_decision_across_calls() -> None:
    decisions = {r: keep_repo(r, 10) for r in range(5000)}
    assert decisions == {r: keep_repo(r, 10) for r in range(5000)}


def test_sample_share_is_close_to_pct() -> None:
    kept = sum(keep_repo(r, 10) for r in range(20000))
    assert 1700 < kept < 2300


def test_sample_100_keeps_everything_and_bounds() -> None:
    assert all(keep_repo(r, 100) for r in range(1000))
    with pytest.raises(ValueError):
        keep_repo(1, 0)


def test_filter_keeps_lines_byte_for_byte_and_quarantines(tmp_path: Path) -> None:
    good = [event(i, repo_id=i) for i in range(200)]
    bad = [b"{not json", b'{"id": "1", "repo": {"name": "x"}}']
    src = tmp_path / "src.json.gz"
    src.write_bytes(gz_lines(good[:100] + bad + good[100:]))

    stats = filter_hour_file(src, tmp_path / "out.gz", tmp_path / "q.gz", sample_pct=30)

    out_lines = gzip.decompress((tmp_path / "out.gz").read_bytes()).splitlines()
    expected = [line for i, line in enumerate(good) if keep_repo(i, 30)]
    assert out_lines == expected
    assert stats.lines_in == 202 and stats.lines_out == len(expected) and stats.malformed == 2
    assert gzip.decompress((tmp_path / "q.gz").read_bytes()).splitlines() == bad


def test_filter_output_is_reproducible(tmp_path: Path) -> None:
    src = tmp_path / "src.json.gz"
    src.write_bytes(gz_lines([event(i, i) for i in range(50)]))
    a = filter_hour_file(src, tmp_path / "a.gz", tmp_path / "qa.gz", sample_pct=50)
    b = filter_hour_file(src, tmp_path / "b.gz", tmp_path / "qb.gz", sample_pct=50)
    assert a.out_sha256 == b.out_sha256
    assert not (tmp_path / "qa.gz").exists()  # no malformed lines -> no quarantine file


def test_event_type_allowlist(tmp_path: Path) -> None:
    src = tmp_path / "src.json.gz"
    src.write_bytes(gz_lines([event(1, 1, "PushEvent"), event(2, 2, "WatchEvent")]))
    stats = filter_hour_file(
        src, tmp_path / "o.gz", tmp_path / "q.gz", sample_pct=100, event_types={"WatchEvent"}
    )
    assert (stats.lines_in, stats.lines_out) == (2, 1)
