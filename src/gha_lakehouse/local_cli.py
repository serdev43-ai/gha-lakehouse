"""`gha local ...`: run bronze/silver on the local lake with delta-spark (needs Java 17: Docker)."""

from __future__ import annotations

from typing import Annotated

import typer

app = typer.Typer(help="Local mini-lakehouse (delta-spark).", no_args_is_help=True)

Landing = Annotated[str, typer.Option(help="Landing root written by `gha ingest`")]
Lake = Annotated[str, typer.Option(help="Local lake root (Delta tables by path)")]


def _setup(lake: str):  # type: ignore[no-untyped-def]
    from pathlib import Path

    from gha_lakehouse.ops.layout import Layout
    from gha_lakehouse.ops.logging import bind_run, configure_logging
    from gha_lakehouse.ops.spark import local_spark

    configure_logging()
    bind_run()
    root = str(Path(lake).resolve())
    return local_spark(warehouse=f"{root}/_warehouse"), Layout.local(root)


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
