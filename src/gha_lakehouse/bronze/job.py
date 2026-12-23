"""Bronze job entrypoints (thin I/O around bronze.autoloader)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import structlog

from gha_lakehouse.bronze.autoloader import (
    read_autoloader_stream,
    read_local_stream,
    write_bronze_available_now,
)
from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = structlog.get_logger(__name__)


def run_bronze(spark: SparkSession, layout: Layout, raw_dir: str) -> None:
    """Append all new landing files to bronze.gha_events, then stop (availableNow)."""
    target = layout.table("bronze", "gha_events")
    if layout.lake_root:
        stream = read_local_stream(spark, raw_dir)
        query = write_bronze_available_now(
            stream, checkpoint=layout.checkpoint("bronze"), path=target
        )
    else:
        stream = read_autoloader_stream(spark, raw_dir, layout.checkpoint("bronze_schema"))
        query = write_bronze_available_now(
            stream, checkpoint=layout.checkpoint("bronze"), table=target
        )
    query.awaitTermination()
    progress = query.recentProgress
    # numInputRows can be None on serverless (seen on 2026-12-23)
    rows = sum(int(p.get("numInputRows") or 0) for p in progress or [])
    log.info("bronze.done", target=target, rows=rows, batches=len(progress or []))
