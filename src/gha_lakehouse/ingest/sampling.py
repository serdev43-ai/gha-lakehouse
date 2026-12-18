"""Deterministic repo-hash sampling of GH Archive lines.

Decision rule (ADR-0002): keep an event iff
    int(sha1(str(repo.id)).hexdigest()[:15], 16) % 100 < sample_pct
optionally restricted to an event-type allowlist. The same repo is always kept or always dropped,
on every run and for every hour, so per-repo metrics stay exact for sampled repos.
The rule is reproducible in Spark SQL:
    conv(substr(sha1(cast(repo_id AS STRING)), 1, 15), 16, 10) % 100 < sample_pct
(15 hex digits fit in a signed BIGINT, so `conv` cannot overflow.)

Kept lines are written byte-for-byte (we drop lines, never modify them). Lines that are not valid
JSON or have no integer repo.id go to a quarantine file and are counted, never silently dropped.
"""

from __future__ import annotations

import gzip
import hashlib
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path

import orjson

# Bump when the filter semantics change: the manifest stores it, and a different version re-ingests.
FILTER_VERSION = "v1"
_CHUNK_LINES = 4096


def repo_bucket(repo_id: int) -> int:
    """Stable bucket 0..99 for a repository id."""
    digest = hashlib.sha1(str(repo_id).encode(), usedforsecurity=False).hexdigest()
    return int(digest[:15], 16) % 100


def keep_repo(repo_id: int, sample_pct: int) -> bool:
    if not 1 <= sample_pct <= 100:
        raise ValueError(f"sample_pct must be in 1..100, got {sample_pct}")
    return sample_pct == 100 or repo_bucket(repo_id) < sample_pct


@dataclass(frozen=True)
class FilterStats:
    lines_in: int
    lines_out: int
    malformed: int
    out_bytes: int
    out_sha256: str
    quarantine_bytes: int


class _HashingWriter:
    """File-like sink that hashes and counts the compressed bytes it writes."""

    def __init__(self, path: Path) -> None:
        self._f = path.open("wb")
        self.sha = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        self.sha.update(data)
        self.size += len(data)
        return self._f.write(data)

    def flush(self) -> None:
        self._f.flush()

    def close(self) -> None:
        self._f.close()


def _gzip_writer(sink: _HashingWriter) -> gzip.GzipFile:
    # mtime=0 and no filename make the output byte-identical across runs (reproducible sha256).
    return gzip.GzipFile(filename="", mode="wb", fileobj=sink, mtime=0, compresslevel=6)


def classify_line(line: bytes, sample_pct: int, event_types: Collection[str] | None) -> bool | None:
    """True = keep, False = drop by sample/type, None = malformed (quarantine)."""
    try:
        obj = orjson.loads(line)
        repo_id = obj["repo"]["id"]
        if not isinstance(repo_id, int) or isinstance(repo_id, bool):
            return None
        event_type = obj.get("type")
    except (orjson.JSONDecodeError, KeyError, TypeError):
        return None
    if event_types is not None and event_type not in event_types:
        return False
    return keep_repo(repo_id, sample_pct)


def filter_hour_file(
    src: Path,
    dst: Path,
    quarantine: Path,
    *,
    sample_pct: int,
    event_types: Collection[str] | None = None,
) -> FilterStats:
    """Stream-filter one gzip JSON-lines hour file. Reads to the end (gzip check)."""
    lines_in = lines_out = malformed = 0
    out = _HashingWriter(dst)
    q_sink = _HashingWriter(quarantine)
    try:
        with gzip.open(src, "rb") as fin, _gzip_writer(out) as gout, _gzip_writer(q_sink) as gq:
            for raw in fin:
                line = raw.rstrip(b"\r\n")
                if not line:
                    continue
                lines_in += 1
                decision = classify_line(line, sample_pct, event_types)
                if decision is None:
                    malformed += 1
                    gq.write(line + b"\n")
                elif decision:
                    lines_out += 1
                    gout.write(line + b"\n")
    finally:
        out.close()
        q_sink.close()
    if malformed == 0:
        quarantine.unlink(missing_ok=True)
    return FilterStats(
        lines_in=lines_in,
        lines_out=lines_out,
        malformed=malformed,
        out_bytes=out.size,
        out_sha256=out.sha.hexdigest(),
        quarantine_bytes=q_sink.size if malformed else 0,
    )
