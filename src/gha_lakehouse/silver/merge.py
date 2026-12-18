"""Generic Delta MERGE for every silver table (Delta Python API: same code locally and remotely).

A target is either a Unity Catalog table name (`catalog.schema.table`) or a filesystem path (local
lake, tests). Missing targets are created from the source schema with Change Data Feed enabled.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from delta.tables import DeltaTable
    from pyspark.sql import DataFrame, SparkSession

DEFAULT_PROPERTIES = {"delta.enableChangeDataFeed": "true"}


def is_path(target: str) -> bool:
    """Table names never contain a slash; paths (local, /Volumes, cloud URIs) always do."""
    return "/" in target


def ensure_table(
    spark: SparkSession,
    target: str,
    source: DataFrame,
    *,
    properties: Mapping[str, str] = DEFAULT_PROPERTIES,
    comment: str | None = None,
) -> DeltaTable:
    from delta.tables import DeltaTable

    builder = DeltaTable.createIfNotExists(spark).addColumns(source.schema)
    builder = builder.location(target) if is_path(target) else builder.tableName(target)
    for k, v in properties.items():
        builder = builder.property(k, v)
    if comment:
        builder = builder.comment(comment)
    return builder.execute()


def merge_into(
    spark: SparkSession,
    target: str,
    source: DataFrame,
    keys: Sequence[str],
    *,
    update_set: Mapping[str, str] | None = None,
    update_condition: str | None = None,
    comment: str | None = None,
) -> None:
    """INSERT rows with new keys; optionally UPDATE matched rows (only when the condition holds).

    Events are immutable, so silver event tables pass no `update_set`: a replayed batch is a no-op.
    """
    from pyspark.sql import functions as F

    table = ensure_table(spark, target, source, comment=comment)
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    if update_set:
        # Observed with delta-spark 4.5.0: a MERGE whose WHEN MATCHED condition is false for every
        # row still rewrites the touched files and commits a version. Keep only rows that are new or
        # would change, so a replayed batch is a true no-op (no new version, no rewritten files).
        new_or_changed = f"t.`{keys[0]}` IS NULL OR ({update_condition or 'true'})"
        source = (
            source.alias("s")
            .join(table.toDF().alias("t"), F.expr(on), "left")
            .where(new_or_changed)
            .select("s.*")
        )
    m = table.alias("t").merge(source.alias("s"), on)
    if update_set:
        m = m.whenMatchedUpdate(condition=update_condition, set=dict(update_set))
    m.whenNotMatchedInsertAll().execute()
