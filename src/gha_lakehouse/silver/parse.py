"""Pure transforms: bronze rows -> silver.events_core and typed per-event-type rows.

All functions are DataFrame -> DataFrame with no I/O: they run the same locally and on Databricks.
Parsing never fails a batch: bad ids/timestamps become NULL (`try_cast`, `try_to_timestamp`), and
rows without a usable event_id or repo_id are returned by `split_invalid` for quarantine.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from gha_lakehouse.silver.bots import login_bot_reason
from gha_lakehouse.silver.event_schemas import payload_schema

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

CORE_COLUMNS = [
    "event_id",
    "event_type",
    "created_at",
    "event_date",
    "actor_id",
    "actor_login",
    "repo_id",
    "repo_name",
    "org_id",
    "is_bot",
    "bot_reason",
    "_source_hour",
    "_ingested_at",
]
# Carried into every per-type table so marts do not need a join back to events_core.
KEY_COLUMNS = ["event_id", "created_at", "event_date", "repo_id", "actor_id"]


def _ts(col: Column) -> Column:
    from pyspark.sql import functions as F

    # GH Archive timestamps are ISO-8601 UTC with a Z suffix.
    return F.try_to_timestamp(col, F.lit("yyyy-MM-dd'T'HH:mm:ssX"))


def to_events_core(bronze: DataFrame) -> DataFrame:
    """Typed core columns, one row per bronze row (dedup happens separately)."""
    from pyspark.sql import functions as F

    created = _ts(F.col("created_at"))
    reason = login_bot_reason(F.col("actor.login"))
    return bronze.select(
        F.col("id").try_cast("bigint").alias("event_id"),
        F.col("type").alias("event_type"),
        created.alias("created_at"),
        F.to_date(created).alias("event_date"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"),
        reason.isNotNull().alias("is_bot"),
        reason.alias("bot_reason"),
        "_source_hour",
        "_ingested_at",
        F.col("payload").alias("_payload"),
    )


def split_invalid(core: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid, invalid_with_reason). Valid rows have event_id, repo_id and a parsable created_at."""
    from pyspark.sql import functions as F

    reason = (
        F.when(F.col("event_id").isNull(), "event_id_not_castable")
        .when(F.col("repo_id").isNull(), "missing_repo_id")
        .when(F.col("created_at").isNull(), "created_at_not_parsable")
        .when(F.col("created_at") < F.lit("2011-02-12").cast("timestamp"), "created_at_too_old")
        .when(
            F.col("created_at") > F.current_timestamp() + F.expr("INTERVAL 1 HOUR"),
            "created_at_in_future",
        )
    )
    flagged = core.withColumn("_quarantine_reason", reason)
    valid = flagged.where(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason")
    invalid = flagged.where(F.col("_quarantine_reason").isNotNull())
    return valid, invalid


def parse_payload(core: DataFrame, event_type: str) -> DataFrame:
    """Typed columns for one event type. `core` must still carry `_payload` (raw JSON)."""
    from pyspark.sql import functions as F

    p = F.from_json(F.col("_payload"), payload_schema(event_type)).alias("p")
    rows = core.where(F.col("event_type") == event_type).select(*KEY_COLUMNS, p)
    pc = F.col

    if event_type == "PullRequestEvent":
        pr = "p.pull_request"
        return rows.select(
            *KEY_COLUMNS,
            pc("p.action").alias("action"),
            F.coalesce(pc("p.number"), pc(f"{pr}.number")).alias("pr_number"),
            pc(f"{pr}.id").alias("pr_id"),
            pc(f"{pr}.merged").alias("merged"),
            _ts(pc(f"{pr}.merged_at")).alias("merged_at"),
            _ts(pc(f"{pr}.created_at")).alias("pr_created_at"),
            _ts(pc(f"{pr}.closed_at")).alias("pr_closed_at"),
            pc(f"{pr}.user.id").alias("author_id"),
            pc(f"{pr}.base.ref").alias("base_ref"),
            pc(f"{pr}.head.ref").alias("head_ref"),
            pc(f"{pr}.base.repo.language").alias("base_repo_language"),
            pc(f"{pr}.additions").alias("additions"),
            pc(f"{pr}.deletions").alias("deletions"),
            pc(f"{pr}.changed_files").alias("changed_files"),
            F.when(pc(f"{pr}.created_at").isNotNull(), "full")
            .otherwise("trimmed")
            .alias("payload_shape"),
        )
    if event_type == "PushEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.push_id").alias("push_id"),
            pc("p.ref").alias("ref"),
            pc("p.head").alias("head_sha"),
            pc("p.before").alias("before_sha"),
            pc("p.size").alias("size"),
            pc("p.distinct_size").alias("distinct_size"),
            F.when(pc("p.commits").isNotNull(), F.size("p.commits")).alias("commit_count"),
            F.when(pc("p.commits").isNotNull(), "full").otherwise("trimmed").alias("payload_shape"),
        )
    if event_type == "IssuesEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.action").alias("action"),
            pc("p.issue.number").alias("issue_number"),
            pc("p.issue.id").alias("issue_id"),
            pc("p.issue.state").alias("state"),
            pc("p.issue.user.id").alias("author_id"),
            _ts(pc("p.issue.created_at")).alias("issue_created_at"),
            _ts(pc("p.issue.closed_at")).alias("issue_closed_at"),
        )
    if event_type == "WatchEvent":
        # GitHub's legacy naming: WatchEvent with action "started" is a star.
        return rows.select(*KEY_COLUMNS, pc("p.action").alias("action"))
    if event_type == "ForkEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.forkee.id").alias("forkee_id"),
            pc("p.forkee.full_name").alias("forkee_full_name"),
            pc("p.forkee.language").alias("forkee_language"),
        )
    if event_type == "IssueCommentEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.action").alias("action"),
            pc("p.issue.number").alias("issue_number"),
            pc("p.issue.id").alias("issue_id"),
            pc("p.comment.id").alias("comment_id"),
            pc("p.issue.pull_request").isNotNull().alias("is_pull_request"),
        )
    if event_type == "ReleaseEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.action").alias("action"),
            pc("p.release.id").alias("release_id"),
            pc("p.release.tag_name").alias("tag_name"),
            pc("p.release.prerelease").alias("prerelease"),
            pc("p.release.draft").alias("draft"),
        )
    if event_type == "CreateEvent":
        return rows.select(
            *KEY_COLUMNS,
            pc("p.ref_type").alias("ref_type"),
            pc("p.ref").alias("ref"),
            pc("p.master_branch").alias("master_branch"),
        )
    raise ValueError(f"no silver table for {event_type}")
