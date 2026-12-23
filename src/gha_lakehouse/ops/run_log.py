"""ops.job_runs: one row per task run, plus the ops views (freshness) built on it (Phase 8).

`tracked_task` wraps a task body. It notes the Delta version of every table in the task's schemas
before the body runs and afterwards sums the operation metrics of the commits made since then:
rows and bytes written come from Delta's own commit log, not from extra counts over the data.
A failure to write the log never masks the task's own result.
"""

from __future__ import annotations

import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import structlog

from gha_lakehouse.ops.layout import Layout, sql_str

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

JOB_RUNS_DDL = (
    "run_id STRING, task STRING, status STRING, started_at TIMESTAMP, ended_at TIMESTAMP, "
    "duration_s DOUBLE, tables_changed INT, commits INT, rows_written BIGINT, "
    "bytes_written BIGINT, error STRING"
)
JOB_RUNS_COMMENT = (
    "One row per pipeline task run (Phase 8). Grain: run_id x task. rows/bytes_written are summed "
    "from the Delta commit metrics of the task's tables (MERGE: inserted + updated rows)."
)
NOT_TRACKED = frozenset({"job_runs"})  # the log itself


@dataclass(frozen=True)
class CommitTotals:
    tables_changed: int
    commits: int
    rows: int
    bytes: int


def _int(m: Mapping[str, str], key: str) -> int:
    v = m.get(key)
    return int(v) if v not in (None, "") else 0


def commit_totals(per_table: Mapping[str, Sequence[Mapping[str, str]]]) -> CommitTotals:
    """Sum Delta `operationMetrics` of new commits, per table -> totals.

    MERGE reports numOutputRows for every rewritten row (copied ones too), so its written rows are
    numTargetRowsInserted + numTargetRowsUpdated. Bytes: numOutputBytes (WRITE, STREAMING UPDATE),
    numTargetBytesAdded (MERGE) or numAddedBytes (OPTIMIZE, RESTORE), the first present.
    """
    commits = rows = size = changed = 0
    for metrics in per_table.values():
        if metrics:
            changed += 1
        for m in metrics:
            commits += 1
            if "numTargetRowsInserted" in m:
                rows += _int(m, "numTargetRowsInserted") + _int(m, "numTargetRowsUpdated")
            else:
                rows += _int(m, "numOutputRows")
            for key in ("numOutputBytes", "numTargetBytesAdded", "numAddedBytes"):
                if key in m:
                    size += _int(m, key)
                    break
    return CommitTotals(changed, commits, rows, size)


def list_tables(
    spark: SparkSession, layout: Layout, schema: str, skip: frozenset[str] = NOT_TRACKED
) -> list[str]:
    """Delta tables of a schema, without views and without the names in `skip`."""
    if layout.lake_root:
        root = Path(layout.lake_root) / schema
        if not root.is_dir():
            return []
        return [
            layout.table(schema, p.name)
            for p in sorted(root.iterdir())
            if (p / "_delta_log").is_dir() and p.name not in skip
        ]
    # Not SHOW TABLES: it lists views too, and a view (ops.v_freshness) has no Delta history. Not
    # SHOW VIEWS: Databricks refuses it for a schema outside the current catalog.
    rows = spark.sql(
        f"SELECT table_name FROM {layout.catalog}.information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_type IN ('MANAGED', 'EXTERNAL') "
        "ORDER BY table_name"
    ).collect()
    return [layout.table(schema, r.table_name) for r in rows if r.table_name not in skip]


def _versions(spark: SparkSession, tables: Sequence[str]) -> dict[str, int]:
    from gha_lakehouse.gold.cdf import current_version

    out = {}
    for t in tables:
        try:
            out[t] = current_version(spark, t)
        except Exception:  # a view or a table being created: nothing to compare against
            continue
    return out


def _new_commit_metrics(spark: SparkSession, table: str, after: int) -> list[dict[str, str]]:
    from delta.tables import DeltaTable

    t = DeltaTable.forPath(spark, table) if "/" in table else DeltaTable.forName(spark, table)
    rows = t.history(200).where(f"version > {int(after)}").select("operationMetrics").collect()
    return [dict(r[0] or {}) for r in rows]


def job_runs_table(layout: Layout) -> str:
    return layout.table("ops", "job_runs")


def write_job_run(spark: SparkSession, layout: Layout, row: tuple[object, ...]) -> None:
    from gha_lakehouse.gold.cdf import table_exists

    target = job_runs_table(layout)
    df = spark.createDataFrame([row], JOB_RUNS_DDL)
    if "/" in target:
        df.write.format("delta").mode("append").save(target)
        return
    if not table_exists(spark, target):
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {target} ({JOB_RUNS_DDL}) "
            f"COMMENT {sql_str(JOB_RUNS_COMMENT)}"
        )
    df.write.mode("append").saveAsTable(target)


@contextmanager
def tracked_task(
    spark: SparkSession, layout: Layout, task: str, run_id: str, schemas: Sequence[str]
) -> Iterator[None]:
    log = structlog.get_logger("job_run")
    before = _versions(spark, [t for s in schemas for t in list_tables(spark, layout, s)])
    started = datetime.now(UTC).replace(tzinfo=None)
    t0 = time.perf_counter()
    status, error = "succeeded", None
    try:
        yield
    except BaseException as exc:
        if getattr(exc, "exit_code", 1) != 0:  # typer.Exit(0) is a normal end
            status, error = "failed", f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        duration = round(time.perf_counter() - t0, 2)
        try:
            after = [t for s in schemas for t in list_tables(spark, layout, s)]
            per_table = {t: _new_commit_metrics(spark, t, before.get(t, -1)) for t in after}
            tot = commit_totals(per_table)
            ended = datetime.now(UTC).replace(tzinfo=None)
            write_job_run(
                spark,
                layout,
                (
                    run_id,
                    task,
                    status,
                    started,
                    ended,
                    duration,
                    tot.tables_changed,
                    tot.commits,
                    tot.rows,
                    tot.bytes,
                    error,
                ),
            )
            log.info(
                "job_run",
                task=task,
                status=status,
                duration_s=duration,
                rows=tot.rows,
                bytes=tot.bytes,
                commits=tot.commits,
            )
        except Exception as exc:  # never hide the task's own outcome
            log.warning("job_run.log_failed", task=task, error=str(exc))


# Schemas whose tables each task writes (the commit metrics are read from these).
TASK_SCHEMAS: dict[str, tuple[str, ...]] = {
    "ingest-check": ("ops",),
    "bronze": ("bronze",),
    "silver": ("silver", "ops"),
    "gold": ("gold", "ops"),
    "dq": ("ops",),
    "maintenance": ("bronze", "silver", "gold", "ops"),
}


def freshness_sql(layout: Layout, sla_hours: int = 26) -> str:
    """SELECT behind ops.v_freshness: newest event and newest load per layer vs now and the SLA.

    On the local lake tables are referenced by path (delta.`path`).
    The default SLA covers the hourly ingest plus the daily 03:30 UTC job with slack.
    """

    def t(schema: str, name: str) -> str:
        name_or_path = layout.table(schema, name)
        return f"delta.`{name_or_path}`" if layout.lake_root else name_or_path

    return f"""
WITH data AS (
  SELECT 'bronze' AS layer, CAST(max(created_at) AS TIMESTAMP) AS max_event_time,
         max(_ingested_at) AS last_loaded_at
  FROM {t("bronze", "gha_events")}
  UNION ALL
  SELECT 'silver', max(created_at), max(_ingested_at) FROM {t("silver", "events_core")}
  UNION ALL
  SELECT 'gold', CAST(max(event_date) AS TIMESTAMP), CAST(NULL AS TIMESTAMP)
  FROM {t("gold", "fct_repo_daily_activity")}
),
runs AS (
  SELECT task AS layer, max(ended_at) AS last_success
  FROM {t("ops", "job_runs")} WHERE status = 'succeeded' GROUP BY task
)
SELECT d.layer, d.max_event_time, d.last_loaded_at, r.last_success,
       round((unix_timestamp(current_timestamp()) - unix_timestamp(d.max_event_time)) / 3600, 1)
         AS event_lag_hours,
       round((unix_timestamp(current_timestamp())
              - unix_timestamp(coalesce(r.last_success, d.last_loaded_at))) / 3600, 1)
         AS load_lag_hours,
       {int(sla_hours)} AS sla_hours,
       coalesce((unix_timestamp(current_timestamp())
                 - unix_timestamp(coalesce(r.last_success, d.last_loaded_at))) / 3600
                > {int(sla_hours)}, true) AS is_stale
FROM data d LEFT JOIN runs r ON r.layer = d.layer
"""


def ops_view_statements(catalog: str, sla_hours: int = 26) -> list[str]:
    layout = Layout(catalog=catalog)
    return [
        f"CREATE TABLE IF NOT EXISTS {job_runs_table(layout)} ({JOB_RUNS_DDL}) "
        f"COMMENT {sql_str(JOB_RUNS_COMMENT)}",
        f"CREATE OR REPLACE VIEW {catalog}.ops.v_freshness "
        f"COMMENT 'Newest event and newest successful load per layer vs a {int(sla_hours)} h SLA' "
        f"AS {freshness_sql(layout, sla_hours)}",
    ]
