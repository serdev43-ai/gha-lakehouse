"""Change Data Feed helpers: table versions, checkpoints and affected keys.

ops.cdf_checkpoints(source_table, last_version, updated_at) stores, per silver source, the last
version whose changes are reflected in gold. A gold run reads changes in
(last_version, version_at_start] and advances the checkpoint only after every gold write succeeded.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class ChangesUnavailableError(RuntimeError):
    """The checkpointed version is no longer readable (vacuumed / too old): rebuild fully."""


def table_exists(spark: SparkSession, target: str) -> bool:
    from delta.tables import DeltaTable

    if "/" in target:
        return bool(DeltaTable.isDeltaTable(spark, target))
    return bool(spark.catalog.tableExists(target))


def read_table(spark: SparkSession, target: str) -> DataFrame:
    r = spark.read.format("delta")
    return r.load(target) if "/" in target else r.table(target)


def current_version(spark: SparkSession, target: str) -> int:
    from delta.tables import DeltaTable

    t = DeltaTable.forPath(spark, target) if "/" in target else DeltaTable.forName(spark, target)
    row = t.history(1).select("version").first()
    if row is None:
        raise RuntimeError(f"no history for {target}")
    return int(row[0])


def read_changes(spark: SparkSession, target: str, after: int, upto: int) -> DataFrame:
    """Rows changed in versions (after, upto]. Raises ChangesUnavailableError if not readable.

    An empty range (the table did not change) returns an empty frame with the CDF columns, because
    Delta rejects a startingVersion past the latest version.
    """
    from pyspark.sql import functions as F

    if after >= upto:
        return (
            read_table(spark, target)
            .limit(0)
            .withColumn("_change_type", F.lit(None).cast("string"))
            .withColumn("_commit_version", F.lit(None).cast("bigint"))
            .withColumn("_commit_timestamp", F.lit(None).cast("timestamp"))
        )
    r = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", after + 1)
        .option("endingVersion", upto)
    )
    try:
        df = r.load(target) if "/" in target else r.table(target)
        df.limit(1).collect()  # force resolution now, so a vacuumed range fails here
    except Exception as exc:
        raise ChangesUnavailableError(f"{target} ({after}, {upto}]: {exc}") from exc
    return df


@dataclass
class Checkpoints:
    versions: dict[str, int] = field(default_factory=dict)

    @classmethod
    def load(cls, spark: SparkSession, layout: Layout) -> Checkpoints:
        target = layout.table("ops", "cdf_checkpoints")
        if not table_exists(spark, target):
            return cls()
        rows = read_table(spark, target).collect()
        return cls({r.source_table: int(r.last_version) for r in rows})

    def save(self, spark: SparkSession, layout: Layout) -> None:
        from gha_lakehouse.silver.merge import merge_into

        now = datetime.now(UTC)
        df = spark.createDataFrame(
            [(k, v, now) for k, v in sorted(self.versions.items())],
            "source_table STRING, last_version BIGINT, updated_at TIMESTAMP",
        )
        merge_into(
            spark,
            layout.table("ops", "cdf_checkpoints"),
            df,
            ["source_table"],
            update_set={"last_version": "s.last_version", "updated_at": "s.updated_at"},
            update_condition="s.last_version <> t.last_version",
            comment="Last silver version reflected in gold, per source table.",
        )


@dataclass(frozen=True)
class AffectedKeys:
    dates: frozenset[date]
    months: frozenset[date]
    pr_keys: DataFrame | None  # (repo_id, pr_number)

    @property
    def empty(self) -> bool:
        return not self.dates


def affected_keys(
    core_changes: DataFrame,
    pr_changes: DataFrame,
    actor_changes: DataFrame,
    core: DataFrame,
    typed_changes: Sequence[DataFrame] = (),
) -> AffectedKeys:
    """Dates/months touched by any change, plus dates of actors whose bot flag flipped.

    Every change type counts (insert, delete, update pre/post image): a DELETE or a RESTORE on
    silver must be recomputed as much as new events. `typed_changes` are the changes of the typed
    tables the facts read (watch/issues/release/PR events): a change confined to one of them,
    e.g. a manual DELETE on silver.watch_events, still recomputes its dates (failure Drill 5).
    """
    from pyspark.sql import functions as F

    changed = core_changes.select("event_date")
    for t in typed_changes:
        changed = changed.unionByName(t.select("event_date"))
    flipped = actor_changes.where("_change_type = 'update_postimage' AND is_bot").select("actor_id")
    flipped_dates = core.join(flipped, "actor_id").select("event_date")
    dates = {r[0] for r in changed.unionByName(flipped_dates).distinct().collect() if r[0]}
    months = {d.replace(day=1) for d in dates}
    prs = pr_changes.select("repo_id", F.col("pr_number")).where("pr_number IS NOT NULL").distinct()
    return AffectedKeys(frozenset(dates), frozenset(months), prs)
