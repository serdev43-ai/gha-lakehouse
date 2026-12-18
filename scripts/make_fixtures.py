"""Build tiny, anonymised test fixtures from real GH Archive hours.

    uv run python scripts/make_fixtures.py 2026-01-14-15 \
        tests/fixtures/post_trim_2026-01-14-15.jsonl
    uv run python scripts/make_fixtures.py 2025-07-16-15 \
        tests/fixtures/pre_trim_2025-07-16-15.jsonl

Keeps the real *shape* of each event type (keys, nesting, types) and real structural values
(event type, action, timestamps, numbers, refs), but replaces every identifier that points at a
person or a repository: ids, logins, names, urls, emails, avatars, free text (titles, bodies,
commit messages). Bot logins ending in `[bot]` keep their suffix so bot rules can be tested.
Synthetic ids are hashes of the originals: stable across runs and files (no accidental collisions).
"""

from __future__ import annotations

import gzip
import hashlib
import sys
from collections import Counter
from typing import Any

import httpx
import orjson

TYPES_PER_FILE = {
    "PushEvent": 6,
    "PullRequestEvent": 10,
    "IssuesEvent": 5,
    "WatchEvent": 5,
    "ForkEvent": 4,
    "IssueCommentEvent": 3,
    "ReleaseEvent": 2,
    "CreateEvent": 3,
    "DeleteEvent": 1,
}
TEXT_KEYS = {
    "title",
    "body",
    "message",
    "description",
    "name",
    "full_name",
    "label",
    "email",
    "profile_name",
    "client_id",
    "slug",
}
ID_KEYS = {"id", "push_id", "repository_id", "number", "node_id"}


class Anonymiser:
    # Hash-based ids: stable across runs and files, so two fixtures never collide by accident.
    @staticmethod
    def _h(kind: str, key: Any, base: int) -> int:
        digest = hashlib.sha1(f"{kind}:{key!r}".encode(), usedforsecurity=False).hexdigest()
        return base + int(digest[:8], 16) % 9_000_000

    def actor(self, key: Any) -> int:
        return self._h("actor", key, 1_000_000)

    def repo(self, key: Any) -> int:
        return self._h("repo", key, 50_000_000)

    def generic(self, key: Any) -> int:
        return self._h("id", key, 900_000_000)

    def login(self, login: str) -> str:
        if login.endswith("[bot]"):
            return login  # bot app names are not personal data; needed for bot rules
        return f"user-{self.actor(('login', login))}"

    def walk(self, obj: Any, parent: str = "") -> Any:
        if isinstance(obj, dict):
            out: dict[str, Any] = {}
            for k, v in obj.items():
                if k in ("login", "display_login") and isinstance(v, str):
                    out[k] = self.login(v)
                elif k in ("avatar_url", "gravatar_id", "html_url", "url") or k.endswith("_url"):
                    out[k] = "" if v else v
                elif k in ID_KEYS and isinstance(v, int | str) and not isinstance(v, bool):
                    out[k] = v if k == "number" else self.generic((parent, k, v))
                elif k in TEXT_KEYS and isinstance(v, str):
                    out[k] = f"<{k}>"
                elif k in ("sha", "head", "before", "merge_commit_sha") and isinstance(v, str):
                    out[k] = f"{self.generic(('sha', v)):040x}"
                elif k in ("ref", "full_ref", "master_branch") and isinstance(v, str):
                    out[k] = (
                        v
                        if v in ("main", "master") or v.startswith("refs/heads/main")
                        else ("refs/heads/feature" if v.startswith("refs/") else "feature")
                    )
                elif k in ("href", "homepage") or k.endswith(("_html", "_text")):
                    out[k] = f"<{k}>" if v else v
                elif k == "topics" and isinstance(v, list):
                    out[k] = []
                elif isinstance(v, str) and ("http" in v or "github" in v or "@" in v):
                    out[k] = "<redacted>"
                else:
                    out[k] = self.walk(v, k)
            return out
        if isinstance(obj, list):
            return [self.walk(v, parent) for v in obj]
        return obj

    def event(self, e: dict[str, Any]) -> dict[str, Any]:
        e = dict(e)
        actor = e.get("actor") or {}
        repo = e.get("repo") or {}
        e["id"] = str(self.generic(("event", e["id"])))
        if actor:
            login = actor.get("login", "")
            aid = self.actor(("login", login)) if not login.endswith("[bot]") else actor.get("id")
            e["actor"] = {
                "id": aid,
                "login": self.login(login),
                "display_login": self.login(actor.get("display_login", login)),
                "gravatar_id": "",
                "url": "",
                "avatar_url": "",
            }
        if repo:
            rid = self.repo(repo.get("id"))
            e["repo"] = {"id": rid, "name": f"org-{rid}/repo-{rid}", "url": ""}
        if "org" in e and e["org"]:
            oid = self.generic(("org", e["org"].get("id")))
            e["org"] = {
                "id": oid,
                "login": f"org-{oid}",
                "gravatar_id": "",
                "url": "",
                "avatar_url": "",
            }
        e["payload"] = self.walk(e.get("payload") or {})
        return e


def main(hour: str, out_path: str) -> None:
    want = Counter(TYPES_PER_FILE)
    pr_actions = Counter({"pr:opened": 3, "pr:closed": 3, "pr:merged": 2, "pr:other": 2})
    picked: list[bytes] = []
    anon = Anonymiser()
    url = f"https://data.gharchive.org/{hour}.json.gz"
    headers = {"User-Agent": "gha-lakehouse/0.1 (portfolio data pipeline; fixtures)"}
    with httpx.stream("GET", url, headers=headers, timeout=60) as resp:
        resp.raise_for_status()
        decomp = gzip.GzipFile(fileobj=_Reader(resp.iter_bytes(1 << 16)))  # type: ignore[arg-type]
        for raw in decomp:
            event = orjson.loads(raw)
            etype = event.get("type")
            if want.get(etype, 0) <= 0:
                if sum(want.values()) == 0:
                    break
                continue
            if etype == "PullRequestEvent":
                # Cover the open/close/merge shapes, not just whatever comes first.
                action = (event.get("payload") or {}).get("action")
                key = f"pr:{action}" if action in ("opened", "closed", "merged") else "pr:other"
                if pr_actions[key] <= 0:
                    continue
                pr_actions[key] -= 1
            want[etype] -= 1
            picked.append(orjson.dumps(anon.event(event)))
    # Deliberate edge case: the same event twice (GH Archive has duplicate ids across files).
    if picked:
        picked.append(picked[0])
    with open(out_path, "wb") as fh:
        for line in picked:
            fh.write(line + b"\n")
    print(f"wrote {len(picked)} lines to {out_path}", file=sys.stderr)


class _Reader:
    def __init__(self, chunks: Any) -> None:
        self._chunks = chunks
        self._buf = b""

    def read(self, size: int = -1) -> bytes:
        while size < 0 or len(self._buf) < size:
            try:
                self._buf += next(self._chunks)
            except StopIteration:
                break
        data, self._buf = (self._buf, b"") if size < 0 else (self._buf[:size], self._buf[size:])
        return data


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
