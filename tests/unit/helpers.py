"""Synthetic, anonymised GH Archive-shaped lines for tests (no real logins)."""

from __future__ import annotations

import gzip
import io

import orjson


def event(event_id: int, repo_id: int, event_type: str = "WatchEvent") -> bytes:
    return orjson.dumps(
        {
            "id": str(event_id),
            "type": event_type,
            "actor": {"id": 1000 + event_id, "login": f"user-{event_id}"},
            "repo": {"id": repo_id, "name": f"org-{repo_id}/repo-{repo_id}"},
            "payload": {"action": "started"},
            "public": True,
            "created_at": "2024-01-01T15:00:00Z",
        }
    )


def gz_lines(lines: list[bytes]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as fh:
        for line in lines:
            fh.write(line + b"\n")
    return buf.getvalue()
