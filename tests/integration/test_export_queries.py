"""Every dashboard dataset and export query runs on a real local gold layer."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from gha_lakehouse.export import export_static as ex
from gha_lakehouse.export.dashboard import build_dashboard, load_datasets
from gha_lakehouse.ops.run_log import freshness_sql, tracked_task
from tests.integration.test_quality import full_lake  # noqa: F401  (fixture)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from gha_lakehouse.ops.layout import Layout

pytestmark = pytest.mark.integration
SQL = Path(__file__).parents[2] / "sql"


def test_dashboard_and_export_queries_run(
    spark: SparkSession,
    full_lake: tuple[Layout, Path],  # noqa: F811
) -> None:
    from gha_lakehouse.quality.runner import DQContext, run_layer

    layout, landing = full_lake
    with tracked_task(spark, layout, "gold", "r1", ("gold",)):  # creates ops.job_runs
        pass
    run_layer(spark, "gold", DQContext(layout, datetime(2026, 1, 14, 17), str(landing), "r1"))

    # Every column a widget reads must come out of its dataset.
    datasets = load_datasets(SQL / "dashboard")
    view = f"({freshness_sql(layout)})"  # ops.v_freshness exists only in Unity Catalog
    columns = {
        name: set(spark.sql(ex.localize(sql.replace("ops.v_freshness", view), layout)).columns)
        for name, sql in datasets.items()
    }
    for page in build_dashboard(datasets)["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                for field in q["query"]["fields"]:
                    used = set(re.findall(r"`(\w+)`", field["expression"]))
                    used -= {"associative_filter_predicate_group"}
                    dataset = q["query"]["datasetName"]
                    assert used <= columns[dataset], f"{page['displayName']}: {field}"

    files = ex.build_files(
        ex.spark_runner(spark, layout),
        ex.load_queries(SQL / "export"),
        source="local-spark",
        generated_at=datetime.now(UTC),
    )
    meta = files["overview"]["meta"]
    assert (meta["data_as_of"], meta["days_observed"]) == ("2026-01-14", 2)
    daily = files["overview"]["daily"]
    fact = spark.read.format("delta").load(layout.table("gold", "fct_repo_daily_activity"))
    assert sum(d["events"] for d in daily) == fact.agg({"events": "sum"}).first()[0]
    prs = files["pr_time_to_merge"]
    assert sum(b["merged_prs"] for b in prs["distribution"]) == (
        prs["censoring"]["merged_prs"] - prs["censoring"]["censored_prs"]
    )
