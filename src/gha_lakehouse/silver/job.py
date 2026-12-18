"""Silver job: stream bronze with availableNow + foreachBatch, MERGE every silver table.

Replaying a micro-batch is harmless: event tables are insert-only MERGEs on event_id, and actors /
repo_names update only when a value actually changes.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import structlog

from gha_lakehouse.ops.layout import Layout
from gha_lakehouse.silver.bots import BehaviourThresholds, behaviour_bot_reasons
from gha_lakehouse.silver.dedup import dedup_events
from gha_lakehouse.silver.event_schemas import SILVER_EVENT_TYPES
from gha_lakehouse.silver.merge import merge_into
from gha_lakehouse.silver.parse import parse_payload, split_invalid, to_events_core
from gha_lakehouse.silver.repo_names import (
    ACTORS_CONDITION,
    ACTORS_UPDATE,
    REPO_NAMES_CONDITION,
    REPO_NAMES_UPDATE,
    actors_batch,
    repo_names_batch,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = structlog.get_logger(__name__)


def process_silver_batch(
    spark: SparkSession,
    bronze_batch: DataFrame,
    layout: Layout,
    batch_id: int,
    thresholds: BehaviourThresholds | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    thresholds = thresholds or BehaviourThresholds()
    core = to_events_core(bronze_batch)
    valid, invalid = split_invalid(core)
    events = dedup_events(valid)

    merge_into(
        spark,
        layout.table("silver", "events_core"),
        events.drop("_payload"),
        ["event_id"],
        comment="One row per unique GitHub event id (all types). Grain: event_id.",
    )
    for event_type, table in SILVER_EVENT_TYPES.items():
        merge_into(
            spark,
            layout.table("silver", table),
            parse_payload(events, event_type),
            ["event_id"],
            comment=f"Typed {event_type} rows. Grain: event_id.",
        )

    quarantine = invalid.select(
        F.sha2(F.coalesce(F.col("_payload"), F.lit("")), 256).alias("payload_sha256"),
        "_source_hour",
        "_quarantine_reason",
        F.col("event_id"),
        F.col("event_type"),
        F.col("_payload").alias("payload"),
        "_ingested_at",
    ).dropDuplicates(["payload_sha256", "_source_hour"])
    merge_into(
        spark,
        layout.table("silver", "quarantine_events"),
        quarantine,
        ["payload_sha256", "_source_hour"],
        comment="Bronze rows that failed hard silver rules, with the reason (never dropped).",
    )

    behaviour = behaviour_bot_reasons(events, thresholds)
    merge_into(
        spark,
        layout.table("silver", "actors"),
        actors_batch(events, behaviour),
        ["actor_id"],
        update_set=ACTORS_UPDATE,
        update_condition=ACTORS_CONDITION,
        comment="One row per actor_id: latest login, first/last seen, sticky bot flag + rule id.",
    )
    merge_into(
        spark,
        layout.table("silver", "repo_names"),
        repo_names_batch(events),
        ["repo_id", "repo_name"],
        update_set=REPO_NAMES_UPDATE,
        update_condition=REPO_NAMES_CONDITION,
        comment="Every (repo_id, repo_name) seen, with first/last seen. Feeds SCD2 dim_repo.",
    )

    stats = {
        "batch_id": batch_id,
        "rows_in": bronze_batch.count(),
        "rows_valid_unique": events.count(),
        "rows_quarantined": invalid.count(),
        "duration_s": round(time.monotonic() - t0, 2),
        "processed_at": datetime.now(UTC),
    }
    writer = spark.createDataFrame([stats]).write.format("delta").mode("append")
    target = layout.table("ops", "silver_batches")
    if layout.lake_root:
        writer.save(target)
    else:
        writer.saveAsTable(target)
    log.info("silver.batch", **{k: v for k, v in stats.items() if k != "processed_at"})
    return stats


def _batch_fn(spark: SparkSession, layout: Layout) -> Callable[[DataFrame, int], None]:
    def fn(df: DataFrame, batch_id: int) -> None:
        process_silver_batch(spark, df, layout, batch_id)

    return fn


def run_silver(spark: SparkSession, layout: Layout) -> None:
    """Process all new bronze rows, then stop (availableNow)."""
    bronze = layout.table("bronze", "gha_events")
    reader = spark.readStream.format("delta")
    stream = reader.load(bronze) if layout.lake_root else reader.table(bronze)
    query = (
        stream.writeStream.foreachBatch(_batch_fn(spark, layout))
        .option("checkpointLocation", layout.checkpoint("silver"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
