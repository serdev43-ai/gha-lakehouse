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
def silver(
    lake: Lake = "data/lake",
    max_files_per_trigger: Annotated[
        int | None, typer.Option(help="Bound one micro-batch (bronze files)")
    ] = None,
) -> None:
    """bronze.gha_events -> silver.* (MERGE)."""
    from gha_lakehouse.silver.job import run_silver

    spark, layout = _setup(lake)
    run_silver(spark, layout, max_files_per_trigger)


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
    from gha_lakehouse.ops.run_log import TASK_SCHEMAS, tracked_task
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
        task = name.replace(" ", "_")
        schemas = TASK_SCHEMAS["dq" if task.startswith("dq_") else task]
        try:
            with tracked_task(spark, layout, task, run_id, schemas):
                step()
        except DQGateError as exc:
            skipped = ", ".join(n for n, _ in steps[i + 1 :]) or "nothing"
            typer.echo(f"{name}: FAILED ({exc}); not run: {skipped}", err=True)
            raise typer.Exit(1) from exc
        typer.echo(f"{name}: ok")


@app.command()
def benchmark(
    lake: Lake = "data/bench/lake",
    runs: Annotated[
        int, typer.Option(help="Measured runs per query and variant; 0 = build only")
    ] = 5,
    warmup: Annotated[int, typer.Option(help="Unmeasured warm-up runs")] = 1,
    dataset: Annotated[str, typer.Option(help="Label of the data in the lake")] = "local",
    sql_dir: Annotated[str, typer.Option(help="Benchmark queries")] = "sql/benchmarks",
    out_dir: Annotated[str, typer.Option(help="Generated report + chart")] = "docs/benchmarks",
    build: Annotated[bool, typer.Option(help="(Re)build the variant copies first")] = True,
    target_file_mb: Annotated[
        int | None, typer.Option(help="OPTIMIZE target file size; default: Delta's 1 GB")
    ] = None,
    variants: Annotated[
        str, typer.Option(help="Comma-separated subset of baseline,optimize,zorder,liquid")
    ] = "baseline,optimize,zorder,liquid",
) -> None:
    """Layout benchmark on the local lake -> <lake>/ops/benchmark_results + report and chart."""
    from gha_lakehouse.ops import benchmark as bm

    spark, layout = _setup(lake)
    tables = bm.BenchTables(
        source=layout.table("silver", "events_core"),
        dim_repo=layout.table("gold", "dim_repo"),
        pr=layout.table("gold", "fct_pull_request"),
        variant_target=lambda v: layout.table("ops", f"bench_events_{v}"),
    )
    ex = bm.SparkExecutor(spark)
    rows = bm.run_benchmark(
        ex,
        tables,
        bm.load_queries(sql_dir),
        dataset=dataset,
        runs=runs,
        warmup=warmup,
        build=build,
        target_file_mb=target_file_mb,
        variants=[v.strip() for v in variants.split(",") if v.strip()],
        log=typer.echo,
    )
    if not rows:
        typer.echo("built only (--runs 0): nothing measured")
        return
    bm.write_results_spark(spark, rows, layout.table("ops", "benchmark_results"))
    md, svg = bm.write_report(
        rows,
        out_dir,
        "local-spark" + (f"-{target_file_mb}mb" if target_file_mb else ""),
        f"Layout benchmark, local Spark ({dataset})",
    )
    typer.echo(md.read_text())
    typer.echo(f"wrote {md} and {svg}")


@app.command()
def freshness(
    lake: Lake = "data/lake",
    sla_hours: Annotated[int, typer.Option(help="Freshness SLA per layer, hours")] = 26,
) -> None:
    """ops.v_freshness on the local lake: newest event and load per layer vs the SLA."""
    from gha_lakehouse.ops.run_log import freshness_sql

    spark, layout = _setup(lake)
    for r in spark.sql(freshness_sql(layout, sla_hours)).collect():
        typer.echo("  ".join(f"{k}={v}" for k, v in r.asDict().items()))


@app.command()
def runs(lake: Lake = "data/lake", last: int = 20) -> None:
    """Latest rows of ops.job_runs on the local lake."""
    spark, layout = _setup(lake)
    df = spark.read.format("delta").load(layout.table("ops", "job_runs"))
    for r in df.orderBy(df["started_at"].desc()).limit(last).collect():
        typer.echo(
            f"{r.started_at:%Y-%m-%d %H:%M:%S} {r.run_id} {r.task:12} {r.status:9} "
            f"{r.duration_s:7.1f}s rows={r.rows_written} bytes={r.bytes_written} "
            f"commits={r.commits} {r.error or ''}"
        )


@app.command()
def reprocess(
    lake: Lake = "data/lake",
    start: Annotated[str, typer.Option(help="First hour key or date (inclusive)")] = "",
    end: Annotated[str, typer.Option(help="Last hour key or date (exclusive)")] = "",
) -> None:
    """Rebuild silver for [start, end) from bronze (delete + insert by source hour)."""
    from gha_lakehouse.ingest.hours import hours_between
    from gha_lakehouse.silver.job import reprocess_hours

    spark, layout = _setup(lake)
    stats = reprocess_hours(spark, layout, hours_between(start, end))
    typer.echo(f"reprocessed {stats['rows_in']} bronze rows -> {stats['rows_valid_unique']} events")


@app.command("gold-check")
def gold_check(
    lake: Lake = "data/lake",
    start: Annotated[str, typer.Option(help="Window start, inclusive")] = "2025-12-01",
    end: Annotated[str, typer.Option(help="Window end, exclusive")] = "2026-03-01",
    sample_pct: Annotated[int, typer.Option(help="Sample the data was ingested with")] = 5,
) -> None:
    """Equivalence: rebuild gold from scratch side by side and diff every table (exit 1 if any)."""
    from gha_lakehouse.gold.job import compare_with_full
    from gha_lakehouse.gold.marts import MartConfig

    spark, layout = _setup(lake)
    diffs = compare_with_full(spark, layout, MartConfig(start, end, sample_pct=sample_pct))
    for name, (only_live, only_rebuilt) in diffs.items():
        typer.echo(f"{name:28} only_in_gold={only_live} only_in_rebuild={only_rebuilt}")
    bad = sum(a + b for a, b in diffs.values())
    typer.echo(f"differing rows: {bad}")
    if bad:
        raise typer.Exit(1)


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


@app.command("export-static")
def export_static(
    lake: Lake = "data/lake",
    sql_dir: Annotated[str, typer.Option(help="Export queries")] = "sql/export",
    out_dir: Annotated[str, typer.Option(help="Where the JSON files go")] = "site/public/data",
) -> None:
    """Gold aggregates of the local lake -> JSON for the static site."""
    from gha_lakehouse.export import export_static as ex

    spark, layout = _setup(lake)
    files = ex.build_files(
        ex.spark_runner(spark, layout),
        ex.load_queries(sql_dir),
        source="local-spark",
        generated_at=datetime.now(UTC),
    )
    for path in ex.write_files(files, out_dir):
        typer.echo(f"{path} {path.stat().st_size} bytes")


@app.command("reclassify-bots")
def reclassify_bots(lake: Lake = "data/lake") -> None:
    """Apply the current bot login rules to already loaded actors; run gold afterwards."""
    from gha_lakehouse.silver.job import reclassify_actors

    spark, layout = _setup(lake)
    typer.echo(f"actors newly flagged as bots: {reclassify_actors(spark, layout)}")
