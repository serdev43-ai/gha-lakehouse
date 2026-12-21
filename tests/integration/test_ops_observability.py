"""ops.job_runs logging and the freshness view on a local Delta lake."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from gha_lakehouse.ops.layout import Layout
from gha_lakehouse.ops.run_log import freshness_sql, tracked_task
from tests.integration.test_quality import full_lake  # noqa: F401  (fixture)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.integration


def _runs(spark: SparkSession, layout: Layout) -> list[dict[str, object]]:
    df = spark.read.format("delta").load(layout.table("ops", "job_runs"))
    return [r.asDict() for r in df.orderBy("started_at").collect()]


def test_tracked_task_logs_rows_from_commits(spark: SparkSession, tmp_path: Path) -> None:
    from delta.tables import DeltaTable

    layout = Layout.local(str(tmp_path / "lake"))
    target = layout.table("silver", "t")
    spark.range(3).write.format("delta").save(target)  # exists before the task

    with tracked_task(spark, layout, "silver", "run-1", ("silver",)):
        updates = spark.createDataFrame([(1, "x"), (7, "y")], "id BIGINT, v STRING")
        (
            DeltaTable.forPath(spark, target)
            .alias("t")
            .merge(updates.select("id").alias("s"), "t.id = s.id")
            .whenNotMatchedInsertAll()
            .execute()
        )
        spark.range(5).write.format("delta").save(layout.table("silver", "new_table"))

    with pytest.raises(ZeroDivisionError), tracked_task(spark, layout, "gold", "run-1", ("gold",)):
        _ = 1 / 0

    ok, failed = _runs(spark, layout)
    assert (ok["task"], ok["status"], ok["error"]) == ("silver", "succeeded", None)
    # MERGE inserted 1 row (id 7); the new table was written with 5 rows.
    assert (ok["rows_written"], ok["commits"], ok["tables_changed"]) == (6, 2, 2)
    assert failed["status"] == "failed" and "ZeroDivisionError" in str(failed["error"])
    assert failed["rows_written"] == 0


def test_freshness_view_on_fixture_lake(
    spark: SparkSession,
    full_lake: tuple[Layout, Path],  # noqa: F811
) -> None:
    layout, _ = full_lake
    with tracked_task(spark, layout, "gold", "run-2", ("gold",)):
        pass
    rows = {r["layer"]: r for r in spark.sql(freshness_sql(layout, 26)).collect()}
    assert set(rows) == {"bronze", "silver", "gold"}
    assert rows["silver"]["max_event_time"] is not None
    assert rows["gold"]["last_success"] is not None and rows["gold"]["is_stale"] is False
    # Fixture events are from 2025/2026 and bronze has no successful task row: stale by load time?
    # bronze falls back to _ingested_at (just now), so it is fresh as well.
    assert rows["bronze"]["is_stale"] is False
    assert rows["silver"]["event_lag_hours"] > 24


def test_reprocess_hours_rebuilds_silver_slice_from_bronze(
    spark: SparkSession,
    full_lake: tuple[Layout, Path],  # noqa: F811
) -> None:
    from gha_lakehouse.silver.job import reprocess_hours

    layout, _ = full_lake
    hour = "2026-01-14-15"

    def snapshot(name: str) -> list[tuple[object, ...]]:
        df = spark.read.format("delta").load(layout.table("silver", name))
        return sorted(tuple(r) for r in df.drop("_ingested_at").collect())

    tables = ("events_core", "watch_events", "pull_request_events", "push_events")
    before = {t: snapshot(t) for t in tables}
    # A 'parser bug' corrupted the typed rows of that hour.
    ids = (
        spark.read.format("delta")
        .load(layout.table("silver", "events_core"))
        .where(f"_source_hour = '{hour}'")
        .select("event_id")
    )
    watch = layout.table("silver", "watch_events")
    spark.sql(
        f"UPDATE delta.`{watch}` SET action = 'corrupted' "
        f"WHERE event_id IN ({','.join(str(r[0]) for r in ids.collect())})"
    )
    assert snapshot("watch_events") != before["watch_events"]

    stats = reprocess_hours(spark, layout, [hour])
    assert stats["rows_in"] > 0
    assert {t: snapshot(t) for t in tables} == before  # rebuilt exactly, no duplicates
    reprocess_hours(spark, layout, [hour])  # idempotent
    assert {t: snapshot(t) for t in tables} == before


def test_clustering_policy_survives_merge_and_replace_where(
    spark: SparkSession, tmp_path: Path
) -> None:
    from gha_lakehouse.gold.job import _write
    from gha_lakehouse.ops.table_layout import apply_clustering, clustering_columns
    from gha_lakehouse.silver.merge import merge_into

    layout = Layout.local(str(tmp_path / "lake"))
    core = layout.table("silver", "events_core")
    rows = spark.createDataFrame(
        [(1, "2026-01-13", 10), (2, "2026-01-14", 20)], "event_id BIGINT, d STRING, repo_id BIGINT"
    ).selectExpr("event_id", "CAST(d AS DATE) AS event_date", "repo_id")
    merge_into(spark, core, rows, ["event_id"])  # creates the table, unclustered

    assert apply_clustering(spark, layout) == [
        f"ALTER TABLE delta.`{core}` CLUSTER BY (event_date)"
    ]
    assert clustering_columns(spark, core) == ["event_date"]
    assert apply_clustering(spark, layout) == []  # idempotent

    more = rows.selectExpr("event_id + 10 AS event_id", "event_date", "repo_id")
    merge_into(spark, core, more, ["event_id"])
    _write(more.limit(1), core, replace_where="event_date = DATE'2026-01-13'")
    spark.sql(f"OPTIMIZE delta.`{core}`")
    assert clustering_columns(spark, core) == ["event_date"]
    assert spark.read.format("delta").load(core).count() == 3
