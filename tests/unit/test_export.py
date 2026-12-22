"""Static export and the generated dashboard: pure parts, no Spark and no workspace."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from gha_lakehouse.export import export_static as ex
from gha_lakehouse.export.dashboard import GRID_COLUMNS, build_dashboard, load_datasets, render
from gha_lakehouse.ops.layout import Layout

pytestmark = pytest.mark.unit
ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 1, 15, 3, 0, tzinfo=UTC)
META = {"window_start": "2026-01-13", "data_as_of": "2026-01-14", "sample_pct": 5}


def fake_runner(rows: dict[str, list[dict[str, Any]]]) -> ex.Runner:
    return lambda sql: rows.get(sql, [{"n": 1}])


QUERIES = {n: n for n in ex.load_queries(ROOT / "sql" / "export")}


def test_every_file_carries_the_meta_block() -> None:
    files = ex.build_files(
        fake_runner({"meta": [META]}), QUERIES, source="local-spark", generated_at=NOW
    )
    assert set(files) == set(ex.FILES)
    for body in files.values():
        assert body["meta"] == {
            **META,
            "source": "local-spark",
            "generated_at": "2026-01-15T03:00:00+00:00",
        }
    assert files["languages"]["coverage"] == {"n": 1}  # single row, not a list


def test_per_person_columns_and_empty_gold_are_refused() -> None:
    leak = fake_runner({"meta": [META], "bus_factor_watchlist": [{"repo_name": "a/b", "Login": 1}]})
    with pytest.raises(ValueError, match="per-person"):
        ex.build_files(leak, QUERIES, source="x", generated_at=NOW)
    empty = fake_runner({"meta": [{"data_as_of": None}]})
    with pytest.raises(ValueError, match="empty"):
        ex.build_files(empty, QUERIES, source="x", generated_at=NOW)


def test_too_big_file_writes_nothing(tmp_path: Path) -> None:
    files = {"a": {"ok": 1}, "b": {"rows": ["x" * ex.MAX_FILE_BYTES]}}
    with pytest.raises(ValueError, match="limit"):
        ex.write_files(files, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_localize_for_lake_and_catalog() -> None:
    sql = "SELECT gold.x FROM gold.a AS a\nJOIN ops.b ON 1 = 1"
    assert ex.localize(sql, Layout.local("/lake")) == (
        "SELECT gold.x FROM delta.`/lake/gold/a` AS a\nJOIN delta.`/lake/ops/b` ON 1 = 1"
    )
    assert "FROM gha_dev.gold.a AS a\nJOIN gha_dev.ops.b" in ex.localize(
        sql, Layout(catalog="gha_dev")
    )


def test_values_are_json_types() -> None:
    assert ex.json_value(date(2026, 1, 14)) == "2026-01-14"
    assert ex.json_value(Decimal("0.25")) == 0.25
    cases = [("7", "LONG", 7), ("0.5", "DECIMAL", 0.5), ("true", "BOOLEAN", True)]
    assert [ex.cast_value(raw, t) for raw, t, _ in cases] == [want for *_, want in cases]
    assert ex.cast_value(None, "LONG") is None and ex.cast_value("a/b", "STRING") == "a/b"


def test_warehouse_runner_types_rows_from_the_manifest(monkeypatch: pytest.MonkeyPatch) -> None:
    from gha_lakehouse.ops import benchmark

    seen: list[str] = []

    def col(name: str, typ: str) -> SimpleNamespace:
        return SimpleNamespace(name=name, type_name=SimpleNamespace(value=typ))

    def run(_: object, sql: str) -> SimpleNamespace:
        seen.append(sql)
        schema = SimpleNamespace(columns=[col("repo_name", "STRING"), col("stars", "LONG")])
        return SimpleNamespace(
            manifest=SimpleNamespace(schema=schema, total_chunk_count=1),
            result=SimpleNamespace(data_array=[["a/b", "3"]]),
        )

    monkeypatch.setattr(benchmark.WarehouseExecutor, "run", run)
    runner = ex.warehouse_runner(object(), "wh", "gha_prod")  # type: ignore[arg-type]
    assert runner("SELECT * FROM gold.t") == [{"repo_name": "a/b", "stars": 3}]
    assert seen == ["SELECT * FROM gha_prod.gold.t"]


def test_committed_snapshot_is_complete_and_public() -> None:
    data = ROOT / "site" / "public" / "data"
    assert {p.stem for p in data.glob("*.json")} == set(ex.FILES)
    for path in data.glob("*.json"):
        assert path.stat().st_size < ex.MAX_FILE_BYTES
        body = json.loads(path.read_text())
        assert {"data_as_of", "sample_pct", "source", "generated_at"} <= set(body["meta"])
        for part in body.values():
            rows = part if isinstance(part, list) else [part]
            assert not ex.FORBIDDEN_COLUMNS & {k for r in rows for k in r}


def test_dashboard_file_is_up_to_date() -> None:
    committed = ROOT / "resources" / "dashboards" / "oss_ecosystem.lvdash.json"
    assert committed.read_text() == render(ROOT / "sql" / "dashboard"), "run `gha build-dashboard`"


def test_dashboard_layout_is_consistent() -> None:
    datasets = load_datasets(ROOT / "sql" / "dashboard")
    dash = build_dashboard(datasets)
    names, used = [], set()
    for page in dash["pages"]:
        cells: set[tuple[int, int]] = set()
        for item in page["layout"]:
            pos, widget = item["position"], item["widget"]
            names.append(widget["name"])
            assert pos["x"] + pos["width"] <= GRID_COLUMNS
            box = {
                (x, y)
                for x in range(pos["x"], pos["x"] + pos["width"])
                for y in range(pos["y"], pos["y"] + pos["height"])
            }
            assert not box & cells, f"{page['displayName']}: overlapping widgets"
            cells |= box
            used |= {q["query"]["datasetName"] for q in widget.get("queries", [])}
    assert len(names) == len(set(names))
    assert used == set(datasets)  # no unknown dataset, none unused
