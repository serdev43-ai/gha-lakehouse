"""Within-batch dedup by event_id (GH Archive has duplicate event ids across files)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def dedup_events(df: DataFrame, key: str = "event_id") -> DataFrame:
    """Keep one row per key: the latest ingested, ties broken by source hour (deterministic)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy(key).orderBy(
        F.col("_ingested_at").desc_nulls_last(), F.col("_source_hour").desc_nulls_last()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
