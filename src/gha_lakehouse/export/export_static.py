"""Gold aggregates -> small JSON files for the static site (site/public/data/*.json).

The queries are in sql/export/. They run on the SQL warehouse (`gha export-static`, used by
pages.yml) or on a local lake (`gha local export-static`) through the same code. Every file carries
`meta`: the window, the data date, the sample percent and where the numbers were computed.
Only repo names and aggregates leave the lakehouse: no logins and no per-person rows.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any

from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

Row = dict[str, Any]
Runner = Callable[[str], list[Row]]

MAX_FILE_BYTES = 1_000_000

# output file -> {key in the file: query in sql/export}. meta.sql is added to all of them.
FILES: dict[str, dict[str, str]] = {
    "overview": {"daily": "overview_daily"},
    "trending": {"velocity": "trending_repos", "top_starred": "trending_top_starred"},
    "languages": {"weekly": "language_weekly", "coverage": "language_coverage"},
    "pr_time_to_merge": {
        "weekly": "pr_weekly",
        "distribution": "pr_distribution",
        "censoring": "pr_censoring",
        "repos": "pr_repos",
    },
    "bus_factor": {"distribution": "bus_factor_distribution", "watchlist": "bus_factor_watchlist"},
}
SINGLE_ROW = frozenset({"language_coverage", "pr_censoring"})

# A column with one of these names would mean per-person data in a public file.
FORBIDDEN_COLUMNS = frozenset({"login", "actor_id", "actor_login", "author_id", "email", "owner"})


def load_queries(sql_dir: str | Path) -> dict[str, str]:
    names = {"meta", *(q for parts in FILES.values() for q in parts.values())}
    return {n: (Path(sql_dir) / f"{n}.sql").read_text() for n in sorted(names)}


def localize(sql: str, layout: Layout) -> str:
    """<schema>.<table> after FROM/JOIN -> delta.`path` (local lake) or a full three-part name."""

    def ref(m: re.Match[str]) -> str:
        target = layout.table(m[2], m[3])
        return f"{m[1]} delta.`{target}`" if layout.lake_root else f"{m[1]} {target}"

    return re.sub(r"\b(FROM|JOIN)\s+(bronze|silver|gold|ops)\.(\w+)", ref, sql)


def json_value(v: Any) -> Any:
    if isinstance(v, datetime | date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def cast_value(raw: str | None, type_name: str) -> Any:
    """Statement Execution API results are strings; the manifest gives the SQL type."""
    if raw is None:
        return None
    t = type_name.upper()
    if t in ("BYTE", "SHORT", "INT", "LONG"):
        return int(raw)
    if t in ("FLOAT", "DOUBLE", "DECIMAL"):
        return float(raw)
    if t == "BOOLEAN":
        return raw.lower() == "true"
    return raw


def spark_runner(spark: SparkSession, layout: Layout) -> Runner:
    def run(sql: str) -> list[Row]:
        rows = spark.sql(localize(sql, layout)).collect()
        return [{k: json_value(v) for k, v in r.asDict().items()} for r in rows]

    return run


def warehouse_runner(w: WorkspaceClient, warehouse_id: str, catalog: str) -> Runner:
    from gha_lakehouse.ops.benchmark import WarehouseExecutor

    ex = WarehouseExecutor(w, warehouse_id)

    def run(sql: str) -> list[Row]:
        resp = ex.run(localize(sql, Layout(catalog=catalog)))
        cols = resp.manifest.schema.columns
        if resp.manifest.total_chunk_count and resp.manifest.total_chunk_count > 1:
            raise RuntimeError("export query returned more than one chunk: lower its LIMIT")
        data = (resp.result.data_array if resp.result else None) or []
        return [
            {c.name: cast_value(v, c.type_name.value) for c, v in zip(cols, r, strict=True)}
            for r in data
        ]

    return run


def build_files(
    run: Runner, queries: Mapping[str, str], *, source: str, generated_at: datetime
) -> dict[str, dict[str, Any]]:
    meta_rows = run(queries["meta"])
    if len(meta_rows) != 1 or meta_rows[0]["data_as_of"] is None:
        raise ValueError("gold.fct_repo_daily_activity is empty: nothing to export")
    meta = {
        **meta_rows[0],
        "source": source,
        "generated_at": generated_at.astimezone(UTC).isoformat(timespec="seconds"),
    }
    out: dict[str, dict[str, Any]] = {}
    for name, parts in FILES.items():
        body: dict[str, Any] = {"meta": meta}
        for key, query in parts.items():
            rows = run(queries[query])
            _check_columns(query, rows)
            body[key] = rows[0] if query in SINGLE_ROW else rows
        out[name] = body
    return out


def _check_columns(query: str, rows: Sequence[Row]) -> None:
    bad = FORBIDDEN_COLUMNS & {c.lower() for r in rows[:1] for c in r}
    if bad:
        raise ValueError(f"{query}: per-person columns must not be exported: {sorted(bad)}")


def write_files(files: Mapping[str, Mapping[str, Any]], out_dir: str | Path) -> list[Path]:
    """Check every file first, then write: a failed export never leaves a half-updated folder."""
    encoded = {
        name: (json.dumps(body, ensure_ascii=False, indent=1, allow_nan=False) + "\n").encode()
        for name, body in files.items()
    }
    for name, data in encoded.items():
        if len(data) > MAX_FILE_BYTES:
            raise ValueError(f"{name}.json is {len(data)} bytes, limit {MAX_FILE_BYTES}")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, data in encoded.items():
        path = out / f"{name}.json"
        path.write_bytes(data)
        paths.append(path)
    return paths
