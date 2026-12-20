"""`gha-task`: thin entrypoints for Lakeflow Job tasks (python_wheel_task in the asset bundle).

Every task takes the Unity Catalog catalog from a bundle variable and runs on the serverless
Spark session it is given. Landing and checkpoints live in Volumes of that catalog:
  /Volumes/<catalog>/landing/gharchive     (raw/, _manifest/, _quarantine/)
  /Volumes/<catalog>/ops/checkpoints       (streaming checkpoints, Auto Loader schema)
Locally, `gha local ...` runs the same transforms against a path-based lake.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated

import typer

from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

app = typer.Typer(help="Lakeflow Job task entrypoints.", no_args_is_help=True)

Catalog = Annotated[str, typer.Option(help="Unity Catalog catalog (bundle var.catalog)")]
RunId = Annotated[str, typer.Option(help="Job run id ({{job.run_id}}) for logs and results")]
Start = Annotated[str, typer.Option(help="Window start, inclusive (YYYY-MM-DD)")]
End = Annotated[str, typer.Option(help="Window end, exclusive (YYYY-MM-DD)")]


def landing_root(catalog: str) -> str:
    return f"/Volumes/{catalog}/landing/gharchive"


def layout_for(catalog: str) -> Layout:
    return Layout(catalog=catalog, checkpoint_root=f"/Volumes/{catalog}/ops/checkpoints")


def _session(run_id: str) -> SparkSession:
    from pyspark.sql import SparkSession

    from gha_lakehouse.ops.logging import bind_run, configure_logging

    configure_logging()
    bind_run(run_id or None)
    return SparkSession.builder.getOrCreate()


def parse_reference(value: str) -> datetime:
    """'now' or an ISO time; returned as naive UTC (Spark returns naive UTC timestamps)."""
    if value == "now":
        return datetime.now(UTC).replace(tzinfo=None)
    ts = datetime.fromisoformat(value)
    return ts.astimezone(UTC).replace(tzinfo=None) if ts.tzinfo else ts


def expected_hours(now: datetime, lookback_hours: int, delay: timedelta) -> list[str]:
    from gha_lakehouse.ingest.hours import last_completed_hours

    return last_completed_hours(now, lookback_hours, delay=delay)


@app.command("ingest-check")
def ingest_check(
    catalog: Catalog,
    run_id: RunId = "",
    lookback_hours: Annotated[int, typer.Option(help="Recent hours that must be landed")] = 24,
    start: Annotated[str | None, typer.Option(help="Backfill: check [start, end) instead")] = None,
    end: Annotated[str | None, typer.Option()] = None,
    fail_on_gaps: Annotated[
        bool, typer.Option(help="Fail the task when hours are missing")
    ] = False,
) -> None:
    """Check the manifests for the expected hours and write a gap report to ops.ingest_gaps."""
    from gha_lakehouse.ingest.hours import hours_between
    from gha_lakehouse.ingest.pipeline import status_table
    from gha_lakehouse.ingest.uploader import LocalSink

    spark = _session(run_id)
    hours = (
        hours_between(start, end)
        if start and end
        else expected_hours(datetime.now(UTC), lookback_hours, timedelta(minutes=15))
    )
    status = status_table(LocalSink(Path(landing_root(catalog))), hours)  # /Volumes is a FUSE path
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [(run_id, h, s, now) for h, s in status.items() if s != "done"]
    if rows:
        df = spark.createDataFrame(
            rows, "run_id STRING, hour STRING, status STRING, checked_at TIMESTAMP"
        )
        df.write.mode("append").saveAsTable(layout_for(catalog).table("ops", "ingest_gaps"))
    typer.echo(f"{len(hours) - len(rows)} of {len(hours)} expected hours landed")
    if rows and fail_on_gaps:
        raise typer.Exit(1)


@app.command()
def bronze(catalog: Catalog, run_id: RunId = "") -> None:
    """Auto Loader (availableNow): landing raw/ -> bronze.gha_events."""
    from gha_lakehouse.bronze.job import run_bronze

    run_bronze(_session(run_id), layout_for(catalog), f"{landing_root(catalog)}/raw")


@app.command()
def silver(catalog: Catalog, run_id: RunId = "") -> None:
    """bronze.gha_events -> silver.* (foreachBatch MERGE, availableNow)."""
    from gha_lakehouse.silver.job import run_silver

    run_silver(_session(run_id), layout_for(catalog))


@app.command()
def gold(
    catalog: Catalog,
    start: Start,
    end: End,
    run_id: RunId = "",
    mode: Annotated[str, typer.Option(help="incremental (CDF) or full")] = "incremental",
    sample_pct: Annotated[int, typer.Option(help="Sample the data was ingested with")] = 5,
) -> None:
    """silver.* -> gold dims, facts, marts."""
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.gold.marts import MartConfig

    cfg = MartConfig(start, end, sample_pct=sample_pct)
    typer.echo(run_gold(_session(run_id), layout_for(catalog), cfg, mode=mode))


@app.command()
def dq(
    catalog: Catalog,
    layer: Annotated[str, typer.Option(help="bronze | silver | gold")],
    run_id: RunId = "",
    reference: Annotated[str, typer.Option(help="'now' (prod) or the window end")] = "now",
) -> None:
    """Data-quality checks of one layer; a blocking failure fails the task (gates downstream)."""
    from gha_lakehouse.quality.runner import LAYERS, DQContext, run_layer

    if layer not in LAYERS:
        raise typer.BadParameter(f"layer must be one of {LAYERS}")
    ctx = DQContext(layout_for(catalog), parse_reference(reference), landing_root(catalog), run_id)
    run_layer(_session(run_id), layer, ctx)  # raises DQGateError on a blocking failure


MAINTAINED_SCHEMAS = ("bronze", "silver", "gold", "ops")


def maintenance_statements(tables: list[str], retain_hours: int) -> list[str]:
    """OPTIMIZE, VACUUM and ANALYZE per table. retain_hours bounds time travel (runbook: >= 168)."""
    if retain_hours < 168:
        raise ValueError("retention below 7 days would break the runbook's RESTORE window")
    out: list[str] = []
    for t in tables:
        out += [
            f"OPTIMIZE {t}",
            f"VACUUM {t} RETAIN {retain_hours} HOURS",
            f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR ALL COLUMNS",
        ]
    return out


@app.command()
def maintenance(
    catalog: Catalog,
    run_id: RunId = "",
    retain_hours: Annotated[int, typer.Option(help="VACUUM retention (>= 168)")] = 168,
) -> None:
    """Weekly OPTIMIZE / VACUUM / ANALYZE of every Delta table in the lakehouse schemas."""
    import structlog

    spark = _session(run_id)
    log = structlog.get_logger(__name__)
    tables = [
        f"{catalog}.{schema}.{r.tableName}"
        for schema in MAINTAINED_SCHEMAS
        for r in spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
        if not r.isTemporary
    ]
    for stmt in maintenance_statements(tables, retain_hours):
        spark.sql(stmt)
        log.info("maintenance.done", statement=stmt)
