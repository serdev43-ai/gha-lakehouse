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
