"""Physical layout policy decided by the Phase 8 benchmark (ADR-0006, docs/benchmarks.md).

Only silver.events_core is clustered: it is the one table that grows with the window, and the gold
incremental build reads it by event_date. The other tables are small at the 5 % sample, so they
get compaction only (weekly OPTIMIZE in `gha_maintenance`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

CLUSTERING: dict[tuple[str, str], tuple[str, ...]] = {
    ("silver", "events_core"): ("event_date",),
}


def _ref(target: str) -> str:
    return f"delta.`{target}`" if "/" in target else target


def clustering_columns(spark: SparkSession, target: str) -> list[str]:
    row = spark.sql(f"DESCRIBE DETAIL {_ref(target)}").first()
    if row is None:
        return []
    cols = row.asDict().get("clusteringColumns")
    return list(cols or [])


def apply_clustering(spark: SparkSession, layout: Layout) -> list[str]:
    """ALTER TABLE ... CLUSTER BY where the policy and the table differ. Idempotent.

    Existing files are reclustered by the next OPTIMIZE; tables that do not exist yet are skipped
    (the policy is applied again by the next ops-views / maintenance task).
    """
    from gha_lakehouse.gold.cdf import table_exists

    applied = []
    for (schema, name), cols in CLUSTERING.items():
        target = layout.table(schema, name)
        if not table_exists(spark, target) or clustering_columns(spark, target) == list(cols):
            continue
        stmt = f"ALTER TABLE {_ref(target)} CLUSTER BY ({', '.join(cols)})"
        spark.sql(stmt)
        applied.append(stmt)
    return applied
