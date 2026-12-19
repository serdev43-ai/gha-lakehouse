"""Gold dimensions (pure DataFrame -> DataFrame).

- dim_date: generated calendar for the window.
- dim_event_type: static list of event types with the silver table that types them.
- dim_actor: SCD1 copy of silver.actors (latest login, sticky bot flag).
- dim_repo: SCD2 over repo names. A repo gets a new version when its name changes. Surrogate key
  repo_sk = xxhash64(repo_id, valid_from) is deterministic, so a rebuild yields the same keys.
  primary_language is a type-1 attribute on every version (see ADR-0005 for its sources).
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

from gha_lakehouse.silver.event_schemas import SILVER_EVENT_TYPES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

FAR_FUTURE = "9999-12-31 00:00:00"


def dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    """One row per day in [start, end)."""
    from pyspark.sql import functions as F

    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start}', date_sub(DATE'{end}', 1), INTERVAL 1 DAY)) AS d"
    )
    return days.select(
        F.date_format("d", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("d").alias("date"),
        F.year("d").alias("year"),
        F.month("d").alias("month"),
        F.date_trunc("month", "d").cast("date").alias("month_start"),
        F.date_trunc("week", "d").cast("date").alias("week_start"),  # ISO week, Monday
        F.dayofweek("d").alias("day_of_week"),
        F.dayofweek("d").isin(1, 7).alias("is_weekend"),
    )


def dim_event_type(spark: SparkSession) -> DataFrame:
    rows = [(t, SILVER_EVENT_TYPES.get(t)) for t in sorted(SILVER_EVENT_TYPES)]
    return spark.createDataFrame(rows, "event_type STRING, silver_table STRING")


def dim_actor(actors: DataFrame) -> DataFrame:
    return actors.select("actor_id", "login", "is_bot", "bot_reason", "first_seen", "last_seen")


def repo_language(
    fork_events: DataFrame, pull_request_events: DataFrame, repo_metadata: DataFrame | None
) -> DataFrame:
    """(repo_id, primary_language, language_source) from the best available source.

    Priority: GitHub REST enrichment > most frequent forkee.language > most frequent pre-trim
    PR base.repo.language. Repos with none of these get 'unknown' downstream.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    def mode(df: DataFrame, col: str, source: str, rank: int) -> DataFrame:
        counted = df.where(F.col(col).isNotNull()).groupBy("repo_id", col).count()
        w = Window.partitionBy("repo_id").orderBy(F.col("count").desc(), F.col(col))
        return (
            counted.withColumn("rn", F.row_number().over(w))
            .where("rn = 1")
            .select(
                "repo_id",
                F.col(col).alias("primary_language"),
                F.lit(source).alias("language_source"),
                F.lit(rank).alias("prio"),
            )
        )

    parts = [
        mode(fork_events, "forkee_language", "fork_payload", 2),
        mode(pull_request_events, "base_repo_language", "pr_payload", 3),
    ]
    if repo_metadata is not None:
        parts.append(
            repo_metadata.where(F.col("language").isNotNull()).select(
                "repo_id",
                F.col("language").alias("primary_language"),
                F.lit("github_api").alias("language_source"),
                F.lit(1).alias("prio"),
            )
        )
    allp = parts[0]
    for p in parts[1:]:
        allp = allp.unionByName(p)
    w = Window.partitionBy("repo_id").orderBy("prio")
    return allp.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn", "prio")


def dim_repo(repo_names: DataFrame, languages: DataFrame) -> DataFrame:
    """SCD2: one row per (repo_id, name version). valid_to is exclusive; current row is open."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("repo_id").orderBy("first_seen", "repo_name")
    versions = repo_names.select(
        "repo_id",
        "repo_name",
        F.col("first_seen").alias("valid_from"),
        F.lead("first_seen").over(w).alias("next_from"),
    )
    return versions.join(languages, "repo_id", "left").select(
        F.xxhash64("repo_id", "valid_from").alias("repo_sk"),
        "repo_id",
        "repo_name",
        F.split("repo_name", "/").getItem(0).alias("owner"),
        F.coalesce("primary_language", F.lit("unknown")).alias("primary_language"),
        F.coalesce("language_source", F.lit("none")).alias("language_source"),
        "valid_from",
        F.coalesce("next_from", F.lit(FAR_FUTURE).cast("timestamp")).alias("valid_to"),
        F.col("next_from").isNull().alias("is_current"),
    )
