"""ops.job_runs helpers that need no Spark: commit metric totals and the ops view SQL."""

from __future__ import annotations

from gha_lakehouse.ops.layout import Layout
from gha_lakehouse.ops.run_log import commit_totals, freshness_sql, ops_view_statements


def test_commit_totals_per_operation() -> None:
    totals = commit_totals(
        {
            "bronze": [{"numOutputRows": "10", "numOutputBytes": "1000"}],  # STREAMING UPDATE
            "silver": [
                # MERGE: numOutputRows also counts copied rows, so it must not be used
                {
                    "numOutputRows": "500",
                    "numTargetRowsInserted": "4",
                    "numTargetRowsUpdated": "1",
                    "numTargetBytesAdded": "300",
                },
                {"numAddedBytes": "50", "numRemovedFiles": "3"},  # OPTIMIZE
            ],
            "gold": [],
        }
    )
    assert (totals.tables_changed, totals.commits, totals.rows, totals.bytes) == (2, 3, 15, 1350)


def test_freshness_sql_references_layers_and_sla() -> None:
    sql = freshness_sql(Layout(catalog="gha_dev"), sla_hours=30)
    for table in (
        "gha_dev.bronze.gha_events",
        "gha_dev.silver.events_core",
        "gha_dev.gold.fct_repo_daily_activity",
        "gha_dev.ops.job_runs",
    ):
        assert table in sql
    assert "> 30" in sql
    local = freshness_sql(Layout.local("/lake"))
    assert "delta.`/lake/silver/events_core`" in local


def test_ops_view_statements() -> None:
    create_runs, view = ops_view_statements("gha_prod")
    assert create_runs.startswith("CREATE TABLE IF NOT EXISTS gha_prod.ops.job_runs (")
    assert view.startswith("CREATE OR REPLACE VIEW gha_prod.ops.v_freshness COMMENT")


def test_list_tables_asks_for_tables_only_and_skips_the_log_itself() -> None:
    """A view such as ops.v_freshness has no Delta history; reading it broke the run log."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from gha_lakehouse.ops.run_log import list_tables

    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(table_name=t) for t in ("dq_results", "job_runs")
    ]
    layout = Layout(catalog="gha_dev")
    assert list_tables(spark, layout, "ops") == ["gha_dev.ops.dq_results"]
    assert "table_type IN ('MANAGED', 'EXTERNAL')" in spark.sql.call_args.args[0]
    assert len(list_tables(spark, layout, "ops", frozenset())) == 2
