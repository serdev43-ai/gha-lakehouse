"""`gha ingest ...`: hour, range, recent, status, gaps, probe-sizes, measure-files."""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer

from gha_lakehouse.ingest.hours import hours_between, last_completed_hours, parse_hour_key
from gha_lakehouse.ingest.uploader import LocalSink, Sink, VolumeSink

app = typer.Typer(help="GH Archive ingestion into the landing zone.", no_args_is_help=True)

SamplePct = Annotated[int | None, typer.Option(help="1..100; default GHA_SAMPLE_RATE")]
Force = Annotated[bool, typer.Option("--force", help="Re-ingest hours that are already done")]
Target = Annotated[str | None, typer.Option(help="local | volume; default GHA_LANDING")]


def _sink(target: str | None) -> Sink:
    from gha_lakehouse.ops.config import get_settings

    s = get_settings()
    chosen = target or s.gha_landing
    if chosen == "volume":
        return VolumeSink(s.volume_root())
    if chosen == "local":
        return LocalSink(Path(s.gha_local_landing_dir))
    raise typer.BadParameter(f"unknown target {chosen!r}")


def _run(hours: list[str], sample_pct: int | None, force: bool, target: str | None) -> None:
    from gha_lakehouse.ingest.pipeline import IngestOptions, ingest_hours
    from gha_lakehouse.ops.config import get_settings
    from gha_lakehouse.ops.logging import bind_run, configure_logging

    configure_logging()
    s = get_settings()
    sink = _sink(target)
    run_id = bind_run(target=sink.root)
    opts = IngestOptions(
        sample_pct=sample_pct or s.gha_sample_rate,
        event_types=s.event_type_list(),
        force=force,
        concurrency=s.gha_ingest_concurrency,
        user_agent=s.user_agent,
    )
    summary = ingest_hours(hours, sink, opts, run_id)
    typer.echo(json.dumps({"run_id": run_id, "hours": len(hours), **dict(summary.outcomes)}))
    if summary.outcomes.get("failed"):
        raise typer.Exit(code=1)


@app.command()
def hour(
    key: Annotated[str, typer.Argument(help="Hour key, e.g. 2025-10-01-5")],
    sample_pct: SamplePct = None,
    force: Force = False,
    target: Target = None,
) -> None:
    """Ingest one hour."""
    parse_hour_key(key)
    _run([key], sample_pct, force, target)


@app.command("range")
def range_(
    start: Annotated[str, typer.Option(help="YYYY-MM-DD or hour key (inclusive)")],
    end: Annotated[str, typer.Option(help="YYYY-MM-DD or hour key (exclusive)")],
    sample_pct: SamplePct = None,
    force: Force = False,
    target: Target = None,
) -> None:
    """Ingest all hours in [start, end)."""
    _run(hours_between(start, end), sample_pct, force, target)


@app.command()
def recent(
    n: Annotated[int, typer.Option(help="How many completed hours to (re)check")] = 3,
    delay_minutes: Annotated[int, typer.Option(help="Publication delay to wait for")] = 15,
    sample_pct: SamplePct = None,
    target: Target = None,
) -> None:
    """Ingest the last N completed hours (used by the hourly workflow; late-data tolerant)."""
    from datetime import timedelta

    hours = last_completed_hours(datetime.now(UTC), n, delay=timedelta(minutes=delay_minutes))
    _run(hours, sample_pct, False, target)


@app.command()
def status(
    start: Annotated[str, typer.Option()],
    end: Annotated[str, typer.Option()],
    target: Target = None,
    show_hours: Annotated[bool, typer.Option(help="Print every hour, not only totals")] = False,
) -> None:
    """Table of done / missing_upstream / failed / not_started for [start, end)."""
    from gha_lakehouse.ingest.pipeline import status_table

    table = status_table(_sink(target), hours_between(start, end))
    if show_hours:
        for h, st in table.items():
            typer.echo(f"{h:<16} {st}")
    counts = Counter(table.values())
    typer.echo(" ".join(f"{k}={counts.get(k, 0)}" for k in _STATUSES) + f" total={len(table)}")


_STATUSES = ("done", "missing_upstream", "failed", "not_started")


@app.command()
def gaps(
    start: Annotated[str, typer.Option()],
    end: Annotated[str, typer.Option()],
    target: Target = None,
) -> None:
    """List hours in [start, end) that are not done (exit 1 if any)."""
    from gha_lakehouse.ingest.pipeline import status_table

    missing = {
        h: s
        for h, s in status_table(_sink(target), hours_between(start, end)).items()
        if s != "done"
    }
    for h, st in missing.items():
        typer.echo(f"{h}\t{st}")
    if missing:
        raise typer.Exit(code=1)


@app.command("probe-sizes")
def probe_sizes(
    start: Annotated[str, typer.Option()],
    end: Annotated[str, typer.Option()],
    sample_hours: Annotated[int, typer.Option()] = 48,
    seed: Annotated[int, typer.Option()] = 42,
) -> None:
    """HEAD a random sample of hours and print Content-Length statistics (MB)."""
    from gha_lakehouse.ingest.sizing import run_head_sizes
    from gha_lakehouse.ops.config import get_settings

    res = run_head_sizes(hours_between(start, end), sample_hours, seed, get_settings().user_agent)
    typer.echo(
        json.dumps(
            {"stats_mb": res.stats_mb(), "missing": res.missing, "sizes": res.sizes}, indent=2
        )
    )


@app.command("measure-files")
def measure_files(hours: Annotated[list[str], typer.Argument(help="Hour keys")]) -> None:
    """Download hours once and print compressed/uncompressed bytes, lines and events per type."""
    from dataclasses import asdict

    from gha_lakehouse.ingest.sizing import run_measure_files
    from gha_lakehouse.ops.config import get_settings

    for h in hours:
        parse_hour_key(h)
    res = run_measure_files(hours, get_settings().user_agent)
    typer.echo(json.dumps([asdict(r) for r in res], indent=2))


@app.command("size-series")
def size_series(
    start: Annotated[str, typer.Option(help="YYYY-MM-DD (inclusive)")],
    end: Annotated[str, typer.Option(help="YYYY-MM-DD (exclusive)")],
    hour_of_day: Annotated[int, typer.Option(help="UTC hour sampled each day")] = 15,
    every_days: Annotated[int, typer.Option()] = 1,
) -> None:
    """HEAD one fixed hour per day and print `hour MB` lines (completeness over time)."""
    from gha_lakehouse.ingest.sizing import run_size_series
    from gha_lakehouse.ops.config import get_settings

    picked = [h for h in hours_between(start, end) if h.endswith(f"-{hour_of_day}")][::every_days]
    for h, size in run_size_series(picked, get_settings().user_agent).items():
        typer.echo(f"{h}\t{'missing' if size is None else f'{size / 1e6:.1f}'}")


@app.command("payload-keys")
def payload_keys_cmd(
    hour: Annotated[str, typer.Argument(help="Hour key")],
    per_type: Annotated[int, typer.Option()] = 300,
) -> None:
    """Count payload keys per event type in one hour (schema-drift evidence)."""
    from gha_lakehouse.ingest.sizing import payload_keys
    from gha_lakehouse.ops.config import get_settings

    parse_hour_key(hour)
    types = ("PullRequestEvent", "PushEvent", "IssuesEvent", "WatchEvent", "ForkEvent")
    typer.echo(json.dumps(payload_keys(hour, get_settings().user_agent, types, per_type), indent=2))
