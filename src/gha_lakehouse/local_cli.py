"""`gha local ...`: run bronze/silver on the local lake with delta-spark (needs Java 17: Docker)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Annotated

import typer

app = typer.Typer(help="Local mini-lakehouse (delta-spark).", no_args_is_help=True)

Landing = Annotated[str, typer.Option(help="Landing root written by `gha ingest`")]
Lake = Annotated[str, typer.Option(help="Local lake root (Delta tables by path)")]


def _setup(lake: str):  # type: ignore[no-untyped-def]
    spark, layout, _ = _setup_run(lake)
    return spark, layout


def _setup_run(lake: str):  # type: ignore[no-untyped-def]
    from pathlib import Path

    from gha_lakehouse.ops.layout import Layout
    from gha_lakehouse.ops.logging import bind_run, configure_logging
    from gha_lakehouse.ops.spark import local_spark

    configure_logging()
    run_id = bind_run()
    root = str(Path(lake).resolve())
    return local_spark(warehouse=f"{root}/_warehouse"), Layout.local(root), run_id


def _reference(value: str) -> datetime:
    if value == "now":
        return datetime.now(UTC).replace(tzinfo=None)
    return datetime.fromisoformat(value).replace(tzinfo=None)


Reference = Annotated[
    str, typer.Option(help="Freshness reference: 'now' (prod) or an ISO time, e.g. the window end")
]


@app.command()
def bronze(landing: Landing = "data/landing", lake: Lake = "data/lake") -> None:
    """landing raw/ -> bronze.gha_events."""
    from pathlib import Path

    from gha_lakehouse.bronze.job import run_bronze

    spark, layout = _setup(lake)
    run_bronze(spark, layout, str(Path(landing).resolve() / "raw"))


@app.command()
def silver(lake: Lake = "data/lake") -> None:
    """bronze.gha_events -> silver.* (MERGE)."""
    from gha_lakehouse.silver.job import run_silver

    spark, layout = _setup(lake)
    run_silver(spark, layout)


@app.command()
def gold(
    lake: Lake = "data/lake",
    mode: Annotated[str, typer.Option(help="incremental (CDF) or full")] = "incremental",
    start: Annotated[str, typer.Option(help="Window start, inclusive")] = "2025-12-01",
    end: Annotated[str, typer.Option(help="Window end, exclusive")] = "2026-03-01",
    sample_pct: Annotated[int, typer.Option(help="Sample the data was ingested with")] = 5,
) -> None:
    """silver.* -> gold dims, facts and marts."""
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.gold.marts import MartConfig

    spark, layout = _setup(lake)
    path = run_gold(spark, layout, MartConfig(start, end, sample_pct=sample_pct), mode=mode)
    typer.echo(f"gold: {path}")


@app.command()
def dq(
    layer: Annotated[str, typer.Option(help="bronze | silver | gold | all")] = "all",
    lake: Lake = "data/lake",
    landing: Landing = "data/landing",
    reference: Reference = "now",
) -> None:
    """Run data-quality checks, store them in ops.dq_results; exit 1 on a blocking failure."""
    from pathlib import Path

    from gha_lakehouse.quality.runner import LAYERS, DQContext, DQGateError, run_layer

    spark, layout, run_id = _setup_run(lake)
    ctx = DQContext(layout, _reference(reference), str(Path(landing).resolve()), run_id)
    layers = LAYERS if layer == "all" else (layer,)
    try:
        for name in layers:
            for r in run_layer(spark, name, ctx):  # type: ignore[arg-type]
                typer.echo(f"{r.status:5} {r.severity:5} {r.table} {r.check} observed={r.observed}")
    except DQGateError as exc:
        for r in exc.failed:
            typer.echo(f"BLOCKING {r.table} {r.check} observed={r.observed} {r.details}", err=True)
        raise typer.Exit(1) from exc


@app.command()
def pipeline(
    landing: Landing = "data/landing",
    lake: Lake = "data/lake",
    reference: Reference = "now",
    start: Annotated[str, typer.Option(help="Window start, inclusive")] = "2025-12-01",
    end: Annotated[str, typer.Option(help="Window end, exclusive")] = "2026-03-01",
    sample_pct: Annotated[int, typer.Option(help="Sample the data was ingested with")] = 5,
) -> None:
    """bronze -> dq -> silver -> dq -> gold -> dq; a blocking dq failure stops the chain."""
    from pathlib import Path

    from gha_lakehouse.bronze.job import run_bronze
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.gold.marts import MartConfig
    from gha_lakehouse.quality.runner import DQContext, DQGateError, run_layer
    from gha_lakehouse.silver.job import run_silver

    spark, layout, run_id = _setup_run(lake)
    land = Path(landing).resolve()
    ctx = DQContext(layout, _reference(reference), str(land), run_id)
    steps: list[tuple[str, Callable[[], object]]] = [
        ("bronze", lambda: run_bronze(spark, layout, str(land / "raw"))),
        ("dq bronze", lambda: run_layer(spark, "bronze", ctx)),
        ("silver", lambda: run_silver(spark, layout)),
        ("dq silver", lambda: run_layer(spark, "silver", ctx)),
        ("gold", lambda: run_gold(spark, layout, MartConfig(start, end, sample_pct=sample_pct))),
        ("dq gold", lambda: run_layer(spark, "gold", ctx)),
    ]
    for i, (name, step) in enumerate(steps):
        try:
            step()
        except DQGateError as exc:
            skipped = ", ".join(n for n, _ in steps[i + 1 :]) or "nothing"
            typer.echo(f"{name}: FAILED ({exc}); not run: {skipped}", err=True)
            raise typer.Exit(1) from exc
        typer.echo(f"{name}: ok")


@app.command()
def counts(lake: Lake = "data/lake") -> None:
    """Row counts of every local table."""
    from pathlib import Path

    spark, _ = _setup(lake)
    for schema_dir in sorted(Path(lake).iterdir()):
        if schema_dir.name.startswith("_") or not schema_dir.is_dir():
            continue
        for table in sorted(schema_dir.iterdir()):
            n = spark.read.format("delta").load(str(table.resolve())).count()
            typer.echo(f"{schema_dir.name}.{table.name}\t{n}")
