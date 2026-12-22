"""`gha` command line. Subcommands are added per phase (ingest in Phase 2)."""

from __future__ import annotations

import json

import typer

from gha_lakehouse import __version__
from gha_lakehouse.ingest.cli import app as ingest_app
from gha_lakehouse.local_cli import app as local_app

app = typer.Typer(
    help="gha-lakehouse: GH Archive -> Databricks medallion lakehouse.", no_args_is_help=True
)


app.add_typer(ingest_app, name="ingest")
app.add_typer(local_app, name="local")


@app.callback()
def main() -> None:
    """Root callback so subcommand groups can be attached in later phases."""


@app.command()
def version() -> None:
    """Print the package version."""
    typer.echo(__version__)


@app.command()
def config() -> None:
    """Show effective settings (secrets masked)."""
    from gha_lakehouse.ops.config import get_settings

    settings = get_settings()
    for key, value in settings.model_dump().items():
        typer.echo(f"{key}={value}")


@app.command("ensure-catalog")
def ensure_catalog_cmd(
    name: str = typer.Option(..., help="Catalog of the bundle target, e.g. gha_dev"),
) -> None:
    """Create the Unity Catalog catalog if it does not exist (run before bundle deploy)."""
    from databricks.sdk import WorkspaceClient

    from gha_lakehouse.ops.catalog import ensure_catalog

    created = ensure_catalog(WorkspaceClient(), name)
    typer.echo(f"catalog {name}: {'created' if created else 'exists'}")


@app.command()
def probe(out_dir: str = "docs/probes") -> None:
    """Run the Free Edition direct-download probe on serverless and save its JSON report."""
    from pathlib import Path

    from gha_lakehouse.ops.logging import bind_run, configure_logging
    from gha_lakehouse.ops.probe import run_probe

    configure_logging()
    bind_run()
    report = run_probe(Path(out_dir))
    typer.echo(json.dumps(report, indent=2, default=str))


@app.command()
def benchmark(
    warehouse_id: str = typer.Option(..., help="SQL warehouse id (Free Edition: the 2X-Small)"),
    catalog: str = typer.Option("gha_dev", help="Catalog with silver/gold/ops schemas"),
    runs: int = typer.Option(5, help="Measured runs per query and variant; 0 = build only"),
    warmup: int = typer.Option(1, help="Unmeasured warm-up runs"),
    dataset: str = typer.Option(..., help="Label of the data, e.g. '2026-01-13..14 100%'"),
    sql_dir: str = typer.Option("sql/benchmarks"),
    out_dir: str = typer.Option("docs/benchmarks"),
    build: bool = typer.Option(True, help="(Re)build the variant copies first"),
    target_file_mb: int | None = typer.Option(None, help="delta.targetFileSize of the copies"),
    variants: str = typer.Option(
        "baseline,optimize,zorder,liquid", help="Comma-separated subset of the variants"
    ),
) -> None:
    """Layout benchmark on the SQL warehouse -> ops.benchmark_results + report and chart."""
    from databricks.sdk import WorkspaceClient

    from gha_lakehouse.ops import benchmark as bm
    from gha_lakehouse.ops.logging import bind_run, configure_logging

    configure_logging()
    bind_run()
    ex = bm.WarehouseExecutor(WorkspaceClient(), warehouse_id)
    tables = bm.BenchTables(
        source=f"{catalog}.silver.events_core",
        dim_repo=f"{catalog}.gold.dim_repo",
        pr=f"{catalog}.gold.fct_pull_request",
        variant_target=lambda v: f"{catalog}.ops.bench_events_{v}",
    )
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
    results = f"{catalog}.ops.benchmark_results"
    ex.execute(bm.results_create_sql(results))
    ex.execute(bm.results_insert_sql(rows, results))
    md, svg = bm.write_report(
        rows,
        out_dir,
        "sql-warehouse" + (f"-{target_file_mb}mb" if target_file_mb else ""),
        f"Layout benchmark, SQL warehouse ({dataset})",
    )
    typer.echo(md.read_text())
    typer.echo(f"wrote {md} and {svg}")


@app.command("build-dashboard")
def build_dashboard(
    sql_dir: str = typer.Option("sql/dashboard", help="One .sql file per dataset"),
    out: str = typer.Option("resources/dashboards/oss_ecosystem.lvdash.json", help="Output file"),
    check: bool = typer.Option(False, help="Fail if the file is out of date; write nothing"),
) -> None:
    """Generate the AI/BI dashboard JSON from sql/dashboard/*.sql."""
    from pathlib import Path

    from gha_lakehouse.export.dashboard import render

    text, path = render(sql_dir), Path(out)
    if check:
        if not path.exists() or path.read_text() != text:
            typer.echo(f"{out} is out of date: run `gha build-dashboard`", err=True)
            raise typer.Exit(1)
        return
    path.write_text(text)
    typer.echo(f"wrote {out}")


@app.command("export-static")
def export_static(
    warehouse_id: str = typer.Option(..., help="SQL warehouse id"),
    catalog: str = typer.Option("gha_prod", help="Catalog with the gold schema"),
    sql_dir: str = typer.Option("sql/export", help="Export queries"),
    out_dir: str = typer.Option("site/public/data", help="Where the JSON files go"),
) -> None:
    """Gold aggregates -> JSON for the static site, through the SQL warehouse."""
    from datetime import UTC, datetime

    from databricks.sdk import WorkspaceClient

    from gha_lakehouse.export import export_static as ex

    files = ex.build_files(
        ex.warehouse_runner(WorkspaceClient(), warehouse_id, catalog),
        ex.load_queries(sql_dir),
        source="databricks",
        generated_at=datetime.now(UTC),
    )
    for path in ex.write_files(files, out_dir):
        typer.echo(f"{path} {path.stat().st_size} bytes")
