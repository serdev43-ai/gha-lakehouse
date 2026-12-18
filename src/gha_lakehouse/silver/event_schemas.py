"""Explicit payload schemas per event type, the union of pre- and post-trimming shapes.

Evidence: docs/measurements/payload-keys-*.json and tests/fixtures/{pre,post}_trim_*.jsonl.
Since the October 2025 trimming, `PullRequestEvent.payload.pull_request` holds only
{base, head, id, number, url} and `PushEvent` has no `commits`/`size`/`distinct_size`.
Every field is nullable: a field missing in one era parses to NULL and never fails the batch.
Issues, comments, releases, forks and creates kept their shape in the measured hours.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

SILVER_EVENT_TYPES = {
    "PushEvent": "push_events",
    "PullRequestEvent": "pull_request_events",
    "IssuesEvent": "issues_events",
    "WatchEvent": "watch_events",
    "ForkEvent": "fork_events",
    "IssueCommentEvent": "issue_comment_events",
    "ReleaseEvent": "release_events",
    "CreateEvent": "create_events",
}


def payload_schema(event_type: str) -> StructType:
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    def s(*fields: StructField) -> StructType:
        return StructType(list(fields))

    def f(name: str, dtype: object) -> StructField:
        return StructField(name, dtype, True)  # type: ignore[arg-type]

    user = s(f("id", LongType()), f("login", StringType()))
    schemas: dict[str, StructType] = {
        "PushEvent": s(
            f("push_id", LongType()),
            f("ref", StringType()),
            f("head", StringType()),
            f("before", StringType()),
            f("size", LongType()),  # pre-trim only
            f("distinct_size", LongType()),  # pre-trim only
            f("commits", ArrayType(s(f("sha", StringType())))),  # pre-trim only
        ),
        "PullRequestEvent": s(
            f("action", StringType()),
            f("number", LongType()),
            f(
                "pull_request",
                s(
                    f("id", LongType()),
                    f("number", LongType()),
                    f("state", StringType()),  # pre-trim only (and the rest below)
                    f("created_at", StringType()),
                    f("closed_at", StringType()),
                    f("merged_at", StringType()),
                    f("merged", BooleanType()),
                    f("draft", BooleanType()),
                    f("user", user),
                    f("additions", LongType()),
                    f("deletions", LongType()),
                    f("changed_files", LongType()),
                    f(
                        "base",
                        s(
                            f("ref", StringType()),
                            f("repo", s(f("id", LongType()), f("language", StringType()))),
                        ),
                    ),
                    f("head", s(f("ref", StringType()))),
                ),
            ),
        ),
        "IssuesEvent": s(
            f("action", StringType()),
            f(
                "issue",
                s(
                    f("id", LongType()),
                    f("number", LongType()),
                    f("state", StringType()),
                    f("created_at", StringType()),
                    f("closed_at", StringType()),
                    f("user", user),
                ),
            ),
        ),
        "WatchEvent": s(f("action", StringType())),
        "ForkEvent": s(
            f(
                "forkee",
                s(f("id", LongType()), f("full_name", StringType()), f("language", StringType())),
            ),
        ),
        "IssueCommentEvent": s(
            f("action", StringType()),
            f(
                "issue",
                s(
                    f("id", LongType()),
                    f("number", LongType()),
                    f("pull_request", s(f("url", StringType()))),
                ),
            ),
            f("comment", s(f("id", LongType()))),
        ),
        "ReleaseEvent": s(
            f("action", StringType()),
            f(
                "release",
                s(
                    f("id", LongType()),
                    f("tag_name", StringType()),
                    f("prerelease", BooleanType()),
                    f("draft", BooleanType()),
                ),
            ),
        ),
        "CreateEvent": s(
            f("ref_type", StringType()),
            f("ref", StringType()),
            f("master_branch", StringType()),
        ),
    }
    return schemas[event_type]
