"""Gold facts (pure DataFrame -> DataFrame). Definitions are documented in docs/data-model.md.

Metric definitions:
- star = WatchEvent with action 'started' (GitHub's legacy naming).
- PR merged = action 'merged' (post-trim payloads) OR action 'closed' with merged = true (pre-trim).
- issue opened/closed = IssuesEvent action 'opened' / 'closed'; release = ReleaseEvent 'published'.
- contribution (cohorts, contributor facts) = push, PR opened or issue opened by a human.
- bot = silver.actors.is_bot (sticky, includes behaviour rules) OR the event-level login rule.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

ACTIVITY_COLUMNS = [
    "pushes",
    "prs_opened",
    "prs_merged",
    "issues_opened",
    "issues_closed",
    "stars",
    "forks",
    "releases",
]


def _merged_flag() -> Column:
    from pyspark.sql import functions as F

    return (F.col("action") == "merged") | (
        (F.col("action") == "closed") & F.coalesce(F.col("merged"), F.lit(False))
    )


def activity_events(
    core: DataFrame,
    prs: DataFrame,
    issues: DataFrame,
    watch: DataFrame,
    releases: DataFrame,
    actors: DataFrame,
) -> DataFrame:
    """One row per event with boolean activity flags and the resolved bot flag."""
    from pyspark.sql import functions as F

    actions = (
        prs.select("event_id", "action", "merged")
        .unionByName(
            issues.select("event_id", "action", F.lit(None).cast("boolean").alias("merged"))
        )
        .unionByName(
            watch.select("event_id", "action", F.lit(None).cast("boolean").alias("merged"))
        )
        .unionByName(
            releases.select("event_id", "action", F.lit(None).cast("boolean").alias("merged"))
        )
    )
    t = F.col("event_type")
    a = F.col("action")
    return (
        core.select(
            "event_id",
            "event_type",
            "event_date",
            "repo_id",
            "actor_id",
            F.col("is_bot").alias("login_bot"),
        )
        .join(actions, "event_id", "left")
        .join(actors.select("actor_id", F.col("is_bot").alias("actor_bot")), "actor_id", "left")
        .select(
            "event_id",
            "event_date",
            "repo_id",
            "actor_id",
            "event_type",
            (F.coalesce("actor_bot", F.lit(False)) | F.col("login_bot")).alias("is_bot"),
            (t == "PushEvent").alias("is_push"),
            ((t == "PullRequestEvent") & (a == "opened")).alias("is_pr_opened"),
            ((t == "PullRequestEvent") & _merged_flag()).alias("is_pr_merged"),
            ((t == "IssuesEvent") & (a == "opened")).alias("is_issue_opened"),
            ((t == "IssuesEvent") & (a == "closed")).alias("is_issue_closed"),
            ((t == "WatchEvent") & (a == "started")).alias("is_star"),
            (t == "ForkEvent").alias("is_fork"),
            ((t == "ReleaseEvent") & (a == "published")).alias("is_release"),
        )
    )


def fct_repo_daily_activity(activity: DataFrame) -> DataFrame:
    """Grain: repo_id x event_date."""
    from pyspark.sql import functions as F

    def n(flag: str) -> Column:
        return F.sum(F.col(flag).cast("int")).cast("bigint")

    return activity.groupBy("repo_id", "event_date").agg(
        n("is_push").alias("pushes"),
        n("is_pr_opened").alias("prs_opened"),
        n("is_pr_merged").alias("prs_merged"),
        n("is_issue_opened").alias("issues_opened"),
        n("is_issue_closed").alias("issues_closed"),
        n("is_star").alias("stars"),
        n("is_fork").alias("forks"),
        n("is_release").alias("releases"),
        F.count("*").alias("events"),
        F.sum((~F.col("is_bot")).cast("int")).cast("bigint").alias("human_events"),
        F.sum(F.col("is_bot").cast("int")).cast("bigint").alias("bot_events"),
        F.countDistinct(F.when(~F.col("is_bot"), F.col("actor_id"))).alias("unique_human_actors"),
    )


def fct_pull_request(prs: DataFrame, window_start: str) -> DataFrame:
    """Grain: one row per PR (repo_id, pr_number). Accumulating snapshot over all its events.

    opened_at is the time of the observed 'opened' event (or the pre-trim payload created_at).
    A PR whose opening is not observed in the window is left-censored and gets no time-to-merge.
    """
    from pyspark.sql import functions as F

    merged = _merged_flag()
    g = prs.groupBy("repo_id", "pr_number").agg(
        F.min(F.when(F.col("action") == "opened", F.col("created_at"))).alias("opened_event_at"),
        F.min("pr_created_at").alias("payload_created_at"),
        F.min(F.when(merged, F.coalesce("merged_at", "created_at"))).alias("merged_at"),
        F.max(F.when(F.col("action") == "closed", F.col("created_at"))).alias("closed_at"),
        F.min_by(F.col("actor_id"), F.when(F.col("action") == "opened", F.col("created_at"))).alias(
            "opener_id"
        ),
        F.max("author_id").alias("payload_author_id"),
        F.max("pr_id").alias("pr_id"),
        F.count("*").alias("pr_events"),
    )
    opened_at = F.coalesce("opened_event_at", "payload_created_at")
    censored = opened_at.isNull() | (opened_at < F.lit(window_start).cast("timestamp"))
    ttm = (F.unix_timestamp("merged_at") - F.unix_timestamp(opened_at)) / 3600.0
    return g.select(
        "repo_id",
        "pr_number",
        "pr_id",
        opened_at.alias("opened_at"),
        "merged_at",
        "closed_at",
        F.col("merged_at").isNotNull().alias("is_merged"),
        F.coalesce("payload_author_id", "opener_id").alias("author_id"),
        censored.alias("is_left_censored"),
        F.when(~censored & F.col("merged_at").isNotNull() & (ttm >= 0), F.round(ttm, 3)).alias(
            "time_to_merge_hours"
        ),
        "pr_events",
    )


def fct_contributor_monthly(activity: DataFrame) -> DataFrame:
    """Grain: actor_id x repo_id x month (humans only, contributions only)."""
    from pyspark.sql import functions as F

    contrib = activity.where(
        ~F.col("is_bot") & (F.col("is_push") | F.col("is_pr_opened") | F.col("is_issue_opened"))
    )
    return contrib.groupBy(
        "actor_id", "repo_id", F.date_trunc("month", "event_date").cast("date").alias("month")
    ).agg(
        F.sum(F.col("is_push").cast("int")).cast("bigint").alias("pushes"),
        F.sum(F.col("is_pr_opened").cast("int")).cast("bigint").alias("prs_opened"),
        F.sum(F.col("is_issue_opened").cast("int")).cast("bigint").alias("issues_opened"),
        F.count("*").alias("contributions"),
        F.countDistinct("event_date").alias("active_days"),
    )
