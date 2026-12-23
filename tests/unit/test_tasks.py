"""Databricks task entrypoints: pure helpers and the catalog bootstrap (no workspace)."""

from __future__ import annotations

from datetime import datetime, timedelta
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound

from gha_lakehouse.ops.catalog import ensure_catalog
from gha_lakehouse.tasks import (
    expected_hours,
    landing_root,
    layout_for,
    maintenance_statements,
    parse_reference,
)

pytestmark = pytest.mark.unit


def test_layout_and_volume_paths_follow_the_catalog() -> None:
    layout = layout_for("gha_prod")
    assert layout.table("silver", "events_core") == "gha_prod.silver.events_core"
    assert layout.checkpoint("bronze") == "/Volumes/gha_prod/ops/checkpoints/bronze"
    assert landing_root("gha_dev") == "/Volumes/gha_dev/landing/gharchive"


def test_parse_reference_is_naive_utc() -> None:
    assert parse_reference("2026-03-01") == datetime(2026, 3, 1)
    assert parse_reference("2026-03-01T02:00:00+02:00") == datetime(2026, 3, 1)
    from datetime import UTC

    now = parse_reference("now")
    utc_now = datetime.now(UTC).replace(tzinfo=None)
    assert now.tzinfo is None and abs(utc_now - now) < timedelta(minutes=1)


def test_expected_hours_respect_publication_delay() -> None:
    from datetime import UTC

    # an hour counts once it ended + delay: at 17:10, hour 16 (ended 17:00, published ~17:05) is not
    # yet safe with a 15-minute margin, hour 15 is
    now = datetime(2026, 1, 14, 17, 10, tzinfo=UTC)
    assert expected_hours(now, 3, timedelta(minutes=15)) == [
        "2026-01-14-13",
        "2026-01-14-14",
        "2026-01-14-15",
    ]


def test_maintenance_keeps_the_restore_window() -> None:
    stmts = maintenance_statements(["c.silver.events_core"], 168)
    assert stmts == [
        "OPTIMIZE c.silver.events_core",
        "VACUUM c.silver.events_core RETAIN 168 HOURS",
        "ANALYZE TABLE c.silver.events_core COMPUTE STATISTICS FOR ALL COLUMNS",
    ]
    with pytest.raises(ValueError, match="RESTORE"):
        maintenance_statements(["t"], 24)


def test_ensure_catalog_is_idempotent() -> None:
    w = MagicMock()
    assert ensure_catalog(w, "gha_dev") is False
    w.catalogs.create.assert_not_called()
    w.catalogs.get.side_effect = NotFound("no such catalog")
    assert ensure_catalog(w, "gha_dev") is True
    w.catalogs.create.assert_called_once()
    assert w.catalogs.create.call_args.kwargs["name"] == "gha_dev"


def test_main_returns_normally_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """A Databricks wheel task counts even SystemExit(0) as a failure."""
    from gha_lakehouse import tasks

    monkeypatch.setattr("sys.argv", ["gha-task", "--help"])
    tasks.main()


def test_main_fails_the_task_on_a_non_zero_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    import typer

    from gha_lakehouse import tasks

    failing = typer.Typer()

    @failing.command()
    def boom() -> None:
        raise typer.Exit(1)

    monkeypatch.setattr(tasks, "app", failing)
    monkeypatch.setattr("sys.argv", ["gha-task"])
    with pytest.raises(SystemExit) as exc:
        tasks.main()
    assert exc.value.code == 1


def test_sql_comments_are_escaped() -> None:
    from gha_lakehouse.ops.layout import sql_str
    from gha_lakehouse.ops.run_log import ops_view_statements

    assert sql_str(r"task's \ x") == r"'task\'s \\ x'"
    assert r"of the task\'s tables" in ops_view_statements("gha_dev")[0]


def test_silver_batch_function_holds_no_spark_session() -> None:
    """Spark Connect pickles the foreachBatch function; a captured session cannot be pickled."""
    from gha_lakehouse.silver.job import _batch_fn

    fn = _batch_fn(layout_for("gha_dev"))
    assert fn.__code__.co_freevars == ("layout",)
