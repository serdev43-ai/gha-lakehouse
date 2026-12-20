"""Data-quality checks on Spark: a pass and a fail case per check type, contracts, gating."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

import orjson
import pytest

from gha_lakehouse.ops.layout import Layout
from gha_lakehouse.quality import checks
from gha_lakehouse.quality.contract import contract_checks, load_contract, schema_diff

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.integration
T = "t"


@pytest.fixture()
def people(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            (1, "a", "red", datetime(2026, 1, 14, 10)),
            (2, "b", "blue", datetime(2026, 1, 14, 12)),
            (3, None, "green", datetime(2026, 1, 14, 11)),
        ],
        "id BIGINT, name STRING, colour STRING, ts TIMESTAMP",
    )


def test_not_null(people: DataFrame) -> None:
    assert checks.not_null(people, T, "id").status == "pass"
    r = checks.not_null(people, T, "name")
    assert (r.status, r.observed, r.blocking) == ("fail", 1.0, True)


def test_unique(people: DataFrame) -> None:
    assert checks.unique(people, T, ["id"]).status == "pass"
    r = checks.unique(people.unionByName(people.limit(1)), T, ["id"])
    assert (r.status, r.observed) == ("fail", 1.0) and "(1,)" in r.details


def test_accepted_values(people: DataFrame) -> None:
    assert checks.accepted_values(people, T, "colour", ["red", "blue", "green"]).status == "pass"
    r = checks.accepted_values(people, T, "colour", ["red", "blue"], severity="warn")
    assert (r.status, r.observed, r.blocking) == ("fail", 1.0, False) and "green" in r.details


def test_row_count_between(people: DataFrame) -> None:
    assert checks.row_count_between(people, T, 1, 3).status == "pass"
    assert checks.row_count_between(people, T, 4).status == "fail"
    assert checks.row_count_between(people, T, 0, 2).status == "fail"


def test_freshness(people: DataFrame) -> None:
    ref = datetime(2026, 1, 14, 14)
    ok = checks.freshness(people, T, "ts", ref, max_age_hours=3)
    assert (ok.status, ok.observed) == ("pass", 2.0)
    stale = checks.freshness(people, T, "ts", ref, max_age_hours=1)
    assert stale.status == "fail" and not stale.blocking  # warn by default
    empty = checks.freshness(people.limit(0), T, "ts", ref, max_age_hours=1)
    assert (empty.status, empty.details) == ("fail", "no rows")


def test_referential(spark: SparkSession, people: DataFrame) -> None:
    parent = spark.createDataFrame([(1,), (2,), (3,)], "id BIGINT")
    assert checks.referential(people, T, parent, "dim", ["id"]).status == "pass"
    r = checks.referential(people, T, parent.where("id < 3"), "dim", ["id"])
    assert (r.status, r.observed) == ("fail", 1.0)


def test_reconcile(spark: SparkSession) -> None:
    left = spark.createDataFrame([("h1", 10), ("h2", 5)], "hour STRING, rows BIGINT")
    assert checks.reconcile(left, left, T, "x", ["hour"], "rows").status == "pass"
    right = spark.createDataFrame([("h1", 10), ("h3", 1)], "hour STRING, rows BIGINT")
    r = checks.reconcile(left, right, T, "x", ["hour"], "rows")
    assert (r.status, r.observed) == ("fail", 2.0)  # h2 missing on the right, h3 on the left


def test_rate_below(people: DataFrame) -> None:
    assert checks.rate_below(people, T, "nameless", "name IS NULL", 0.5).status == "pass"
    r = checks.rate_below(people, T, "nameless", "name IS NULL", 0.1)
    assert (r.status, r.observed) == ("fail", round(1 / 3, 6))


def test_contract_schema_diff_and_checks(spark: SparkSession) -> None:
    c = load_contract("gold.fct_pull_request")
    good = spark.createDataFrame(
        [(1, 7, 70, None, None, None, False, None, True, None, 1)],
        "repo_id BIGINT, pr_number BIGINT, pr_id BIGINT, opened_at TIMESTAMP,"
        " merged_at TIMESTAMP, closed_at TIMESTAMP, is_merged BOOLEAN, author_id BIGINT,"
        " is_left_censored BOOLEAN, time_to_merge_hours DOUBLE, pr_events BIGINT",
    )
    results = contract_checks(good, c, datetime(2026, 1, 15))
    assert results and all(r.status == "pass" for r in results)
    bad = good.drop("pr_events").withColumn("pr_id", good["pr_id"].cast("string"))
    assert schema_diff(bad, c) == ["missing pr_events bigint", "type pr_id: string != bigint"]
    only = contract_checks(bad, c, datetime(2026, 1, 15))
    assert [r.check for r in only] == ["schema_matches_contract"] and only[0].blocking


# --- runner on a real (fixture) lake --------------------------------------------------------


@pytest.fixture()
def full_lake(spark: SparkSession, tmp_path: Path) -> tuple[Layout, Path]:
    from gha_lakehouse.bronze.job import run_bronze
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.gold.marts import MartConfig
    from gha_lakehouse.silver.job import process_silver_batch
    from tests.integration.test_bronze_silver import POST, PRE, land

    landing = tmp_path / "landing"
    for hour, src in (("2026-01-14-15", POST), ("2025-07-16-15", PRE)):
        land(landing / "raw", hour, src)
        marker = {"hour": hour, "status": "done", "lines_out": len(src.read_bytes().splitlines())}
        (landing / "_manifest").mkdir(parents=True, exist_ok=True)
        (landing / "_manifest" / f"{hour}.json").write_bytes(orjson.dumps(marker))
    layout = Layout.local(str(tmp_path / "lake"))
    run_bronze(spark, layout, str(landing / "raw"))
    bronze = spark.read.format("delta").load(layout.table("bronze", "gha_events"))
    process_silver_batch(spark, bronze, layout, batch_id=0)
    run_gold(spark, layout, MartConfig("2025-07-01", "2026-02-01"), mode="full")
    return layout, landing


def test_runner_passes_on_clean_lake_and_stores_results(
    spark: SparkSession, full_lake: tuple[Layout, Path]
) -> None:
    from gha_lakehouse.quality.runner import LAYERS, DQContext, run_layer

    layout, landing = full_lake
    ctx = DQContext(layout, datetime(2026, 1, 14, 17), str(landing), run_id="r1")
    for layer in LAYERS:
        results = run_layer(spark, layer, ctx)
        assert not [r for r in results if r.blocking], layer
    stored = spark.read.format("delta").load(layout.table("ops", "dq_results"))
    assert {r.layer for r in stored.select("layer").distinct().collect()} == set(LAYERS)
    checks_run = {r.check for r in stored.collect()}
    assert {
        "reconcile:bronze_rows_vs_manifest_lines_out",
        "reconcile:bronze_distinct_ids_vs_silver_plus_quarantine",
        "reconcile:gold_stars_vs_silver_watch_started",
        "referential:repo_id->dim_repo",
        "anomaly:hourly_rows",
    } <= checks_run


def test_runner_blocks_on_duplicate_in_gold_fact(
    spark: SparkSession, full_lake: tuple[Layout, Path]
) -> None:
    from gha_lakehouse.quality.runner import DQContext, DQGateError, run_layer

    layout, landing = full_lake
    target = layout.table("gold", "fct_pull_request")
    spark.sql(f"INSERT INTO delta.`{target}` SELECT * FROM delta.`{target}` LIMIT 1")
    ctx = DQContext(layout, datetime(2026, 1, 14, 17), str(landing), run_id="r2")
    with pytest.raises(DQGateError) as err:
        run_layer(spark, "gold", ctx)
    assert [f"{r.table}:{r.check}" for r in err.value.failed] == [
        "gold.fct_pull_request:unique:repo_id,pr_number"
    ]
    stored = spark.read.format("delta").load(layout.table("ops", "dq_results"))
    assert stored.where("run_id = 'r2' AND status = 'fail'").count() == 1  # written before raising


def test_runner_detects_bronze_manifest_mismatch(
    spark: SparkSession, full_lake: tuple[Layout, Path]
) -> None:
    from gha_lakehouse.quality.runner import DQContext, DQGateError, run_layer

    layout, landing = full_lake
    marker = landing / "_manifest" / "2026-01-14-15.json"
    data = orjson.loads(marker.read_bytes())
    marker.write_bytes(orjson.dumps({**data, "lines_out": data["lines_out"] + 1}))
    with pytest.raises(DQGateError) as err:
        run_layer(spark, "bronze", DQContext(layout, datetime(2026, 1, 14, 17), str(landing)))
    assert err.value.failed[0].check == "reconcile:bronze_rows_vs_manifest_lines_out"


SQL_DASHBOARD = Path(__file__).parents[2] / "sql" / "dashboard"


def test_dq_dashboard_queries_run(spark: SparkSession, full_lake: tuple[Layout, Path]) -> None:
    """The DQ page SQL runs against the real tables (registered under their schema names)."""
    from gha_lakehouse.quality.runner import LAYERS, DQContext, run_layer

    layout, landing = full_lake
    ctx = DQContext(layout, datetime(2026, 1, 14, 17), str(landing), run_id="r3")
    for layer in LAYERS:
        run_layer(spark, layer, ctx)
    for schema, name in (("ops", "dq_results"), ("bronze", "gha_events")):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
        spark.sql(f"DROP TABLE IF EXISTS {schema}.{name}")
        spark.sql(
            f"CREATE TABLE {schema}.{name} USING delta LOCATION '{layout.table(schema, name)}'"
        )
    try:

        def q(name: str) -> list[tuple[object, ...]]:
            return [tuple(r) for r in spark.sql((SQL_DASHBOARD / name).read_text()).collect()]

        daily = q("dq_pass_rate_daily.sql")
        assert {r[1] for r in daily} == set(LAYERS) and all(r[6] == 0 for r in daily)
        failing = q("dq_failing_checks.sql")
        # only warnings: the unfiltered fixtures contain DeleteEvent, and Jan 14 0..14 is missing
        assert {(r[2], r[3]) for r in failing} == {
            ("anomaly:hourly_rows", "warn"),
            ("accepted_values:event_type", "warn"),
        }
        assert [r[0] for r in q("dq_rescued_rate_hourly.sql")] == ["2025-07-16-15", "2026-01-14-15"]
        missing = q("dq_missing_hours.sql")
        span = (datetime(2026, 1, 14, 15) - datetime(2025, 7, 16, 15)).days * 24 + 1
        assert len(missing) == span - 2 and missing[0][0] == "2025-07-16-16"
    finally:
        for schema, name in (("ops", "dq_results"), ("bronze", "gha_events")):
            spark.sql(f"DROP TABLE IF EXISTS {schema}.{name}")  # external: data stays
