"""Smoke test: the local Spark + Delta setup can write, read, MERGE and time travel."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.integration


def test_delta_write_read_merge_time_travel(spark: SparkSession, tmp_path: Path) -> None:
    from chispa import assert_df_equality
    from delta.tables import DeltaTable

    path = str(tmp_path / "events")
    first = spark.createDataFrame(
        [(1, "PushEvent"), (2, "WatchEvent")], "event_id BIGINT, type STRING"
    )
    first.write.format("delta").save(path)

    # Replayed event 2 + new event 3: insert-only MERGE must add exactly one row.
    batch = spark.createDataFrame(
        [(2, "WatchEvent"), (3, "ForkEvent")], "event_id BIGINT, type STRING"
    )
    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(batch.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    # Running the same MERGE again is a no-op (idempotency). Observed with delta-spark 4.5.0:
    # a MERGE that changes no rows commits no new table version at all.
    (
        target.alias("t")
        .merge(batch.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )

    expected = spark.createDataFrame(
        [(1, "PushEvent"), (2, "WatchEvent"), (3, "ForkEvent")], "event_id BIGINT, type STRING"
    )
    actual = spark.read.format("delta").load(path)
    assert_df_equality(actual, expected, ignore_row_order=True)

    assert spark.read.format("delta").option("versionAsOf", 0).load(path).count() == 2
    history = target.history().select("version", "operation").orderBy("version").collect()
    assert [r.operation for r in history] == ["WRITE", "MERGE"]
