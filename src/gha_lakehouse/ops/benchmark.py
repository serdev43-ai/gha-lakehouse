"""Layout benchmark: baseline vs OPTIMIZE vs partition + Z-ORDER vs liquid clustering (Phase 8).

The same four queries (sql/benchmarks/*.sql) run against four copies of silver.events_core:
  baseline  files as the pipeline wrote them (DEEP CLONE on Databricks, a file copy locally)
  optimize  baseline + OPTIMIZE (compaction only)
  zorder    PARTITIONED BY (event_date) + OPTIMIZE ZORDER BY (repo_id)
  liquid    CLUSTER BY (event_date, repo_id) + OPTIMIZE
Liquid clustering and partitioning/Z-ORDER cannot coexist on one table, hence the copies.

Two executors share one runner: `SparkExecutor` (local delta-spark; duration and scan metrics
from the executed plan) and `WarehouseExecutor` (Databricks SQL warehouse through the Statement
Execution API; metrics from the query history API). Every run is a row in ops.benchmark_results;
the report and the chart are generated from those rows only.
"""

from __future__ import annotations

import json
import math
import re
import shutil
import statistics
import time
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

VARIANTS: tuple[str, ...] = ("baseline", "optimize", "zorder", "liquid", "liquid_date")
# liquid_date (CLUSTER BY (event_date) only) is an extra variant, not in the spec's four: it tests
# the key the gold incremental build filters silver on (ADR-0006).
DEFAULT_VARIANTS: tuple[str, ...] = VARIANTS[:4]
QUERIES: tuple[str, ...] = ("q_point", "q_range", "q_agg", "q_pr")
NO_AUTO_OPTIMIZE = (
    "ALTER TABLE {t} SET TBLPROPERTIES ("
    "'delta.autoOptimize.optimizeWrite' = 'false', 'delta.autoOptimize.autoCompact' = 'false')"
)

RESULTS_DDL = (
    "run_id STRING, backend STRING, dataset STRING, variant STRING, query STRING, run_no INT, "
    "duration_ms DOUBLE, rows BIGINT, read_bytes BIGINT, read_files BIGINT, pruned_files BIGINT, "
    "from_cache BOOLEAN, table_files BIGINT, table_bytes BIGINT, params STRING, "
    "measured_at TIMESTAMP"
)


@dataclass(frozen=True)
class Measurement:
    duration_ms: float
    rows: int
    read_bytes: int | None = None
    read_files: int | None = None
    pruned_files: int | None = None
    from_cache: bool | None = None
    focus_files: int | None = None  # files read from the variant table itself (local executor)


@dataclass(frozen=True)
class TableDetail:
    num_files: int
    size_bytes: int


@dataclass(frozen=True)
class BenchParams:
    repo_id: int
    org_id: int
    range_start: date
    range_end: date

    def as_format_args(self) -> dict[str, str]:
        # Typed fields only, so formatting them into SQL cannot inject anything.
        return {
            "repo_id": str(int(self.repo_id)),
            "org_id": str(int(self.org_id)),
            "range_start": self.range_start.isoformat(),
            "range_end": self.range_end.isoformat(),
        }


@dataclass(frozen=True)
class ResultRow:
    run_id: str
    backend: str
    dataset: str
    variant: str
    query: str
    run_no: int
    duration_ms: float
    rows: int
    read_bytes: int | None
    read_files: int | None
    pruned_files: int | None
    from_cache: bool | None
    table_files: int
    table_bytes: int
    params: str
    measured_at: datetime = field(default_factory=lambda: datetime.now(UTC).replace(tzinfo=None))


class Executor(Protocol):
    backend: str

    def ref(self, table: str) -> str:
        """SQL reference for a table name/path."""
        ...

    def execute(self, sql: str) -> None: ...

    def scalar(self, sql: str) -> Any: ...

    def measure(self, sql: str, focus: str) -> Measurement:
        """Run once and measure; `focus` is the variant table whose file pruning is reported."""
        ...

    def detail(self, table: str) -> TableDetail: ...

    def build_variant(
        self, source: str, target: str, variant: str, target_file_mb: int | None
    ) -> None: ...


# ---------------------------------------------------------------- pure helpers


def load_queries(sql_dir: str | Path = "sql/benchmarks") -> dict[str, str]:
    root = Path(sql_dir)
    out = {q: (root / f"{q}.sql").read_text() for q in QUERIES}
    for name, text in out.items():
        unknown = set(re.findall(r"\{(\w+)\}", text)) - {
            "events",
            "dim_repo",
            "pr",
            "repo_id",
            "org_id",
            "range_start",
            "range_end",
        }
        if unknown:
            raise ValueError(f"{name}.sql has unknown placeholders {sorted(unknown)}")
    return out


def render_query(template: str, *, events: str, dim_repo: str, pr: str, params: BenchParams) -> str:
    return template.format(events=events, dim_repo=dim_repo, pr=pr, **params.as_format_args())


def variant_statements(
    source: str, target: str, variant: str, *, clone: bool, target_file_mb: int | None = None
) -> list[str]:
    """SQL that builds one variant. With clone=False the caller writes the baseline files.

    target_file_mb sets `delta.targetFileSize` (Databricks), which OPTIMIZE / clustering honour.
    """
    if variant not in VARIANTS:
        raise ValueError(f"unknown variant {variant!r}")
    props = NO_AUTO_OPTIMIZE.format(t=target)
    if target_file_mb:
        props = props[:-1] + f", 'delta.targetFileSize' = '{int(target_file_mb)}mb')"
    copy = [f"CREATE OR REPLACE TABLE {target} DEEP CLONE {source}"] if clone else []
    if variant == "baseline":
        return [*copy, props]
    if variant == "optimize":
        return [*copy, props, f"OPTIMIZE {target}"]
    if variant == "zorder":
        return [
            f"CREATE OR REPLACE TABLE {target} USING DELTA PARTITIONED BY (event_date) "
            f"AS SELECT * FROM {source}",
            props,
            f"OPTIMIZE {target} ZORDER BY (repo_id)",
        ]
    keys = "event_date" if variant == "liquid_date" else "event_date, repo_id"
    return [
        f"CREATE OR REPLACE TABLE {target} USING DELTA CLUSTER BY ({keys}) "
        f"AS SELECT * FROM {source}",
        props,
        f"OPTIMIZE {target}",
    ]


PARAM_SQL = {
    "repo_id": (
        "SELECT repo_id FROM {events} GROUP BY repo_id ORDER BY count(*) DESC, repo_id LIMIT 1"
    ),
    "org_id": (
        "SELECT e.org_id FROM {pr} p JOIN (SELECT DISTINCT repo_id, org_id FROM {events} "
        "WHERE org_id IS NOT NULL) e ON e.repo_id = p.repo_id "
        "WHERE p.is_merged AND p.time_to_merge_hours IS NOT NULL "
        "GROUP BY e.org_id ORDER BY count(*) DESC, e.org_id LIMIT 1"
    ),
    "range_start": "SELECT min(event_date) FROM {events}",
}


def pick_params(ex: Executor, events: str, pr: str) -> BenchParams:
    """Deterministic parameters from the data: busiest repo, org with most timed merges, day 1."""
    repo_id = ex.scalar(PARAM_SQL["repo_id"].format(events=events))
    org_id = ex.scalar(PARAM_SQL["org_id"].format(events=events, pr=pr))
    first = ex.scalar(PARAM_SQL["range_start"].format(events=events))
    if repo_id is None or first is None:
        raise ValueError("benchmark source table is empty")
    day = first if isinstance(first, date) else date.fromisoformat(str(first)[:10])
    return BenchParams(int(repo_id), int(org_id) if org_id is not None else -1, day, day)


def p90(values: Sequence[float]) -> float:
    """Nearest-rank 90th percentile."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(0.9 * len(ordered)) - 1)]


def _median_int(values: Iterable[int | None]) -> int | None:
    vals = [v for v in values if v is not None]
    return int(statistics.median(vals)) if vals else None


@dataclass(frozen=True)
class SummaryRow:
    variant: str
    query: str
    runs: int
    median_ms: float
    p90_ms: float
    read_bytes: int | None
    read_files: int | None
    pruned_files: int | None
    table_files: int
    table_bytes: int


def summarize(rows: Sequence[ResultRow]) -> list[SummaryRow]:
    """Median / p90 per (variant, query) of one run; cached results are excluded."""
    groups: dict[tuple[str, str], list[ResultRow]] = {}
    for r in rows:
        if r.from_cache:
            continue
        groups.setdefault((r.variant, r.query), []).append(r)
    out = []
    for v in VARIANTS:
        for q in QUERIES:
            g = groups.get((v, q))
            if not g:
                continue
            ms = [r.duration_ms for r in g]
            out.append(
                SummaryRow(
                    v,
                    q,
                    len(g),
                    round(statistics.median(ms), 1),
                    round(p90(ms), 1),
                    _median_int(r.read_bytes for r in g),
                    _median_int(r.read_files for r in g),
                    _median_int(r.pruned_files for r in g),
                    g[0].table_files,
                    g[0].table_bytes,
                )
            )
    return out


def _fmt(v: int | float | None) -> str:
    if v is None:
        return "n/a"
    return f"{v:,.0f}".replace(",", " ") if isinstance(v, int) else f"{v:,.1f}".replace(",", " ")


def render_markdown(summary: Sequence[SummaryRow]) -> str:
    head = (
        "| variant | files | size MB | query | runs | median ms | p90 ms | files read "
        "| MB read | files pruned |\n|---|---:|---:|---|---:|---:|---:|---:|---:|---:|\n"
    )
    lines = []
    for s in summary:
        mb_read = None if s.read_bytes is None else s.read_bytes / 1e6
        lines.append(
            f"| {s.variant} | {_fmt(s.table_files)} | {_fmt(s.table_bytes / 1e6)} | {s.query} "
            f"| {s.runs} | {_fmt(s.median_ms)} | {_fmt(s.p90_ms)} | {_fmt(s.read_files)} "
            f"| {_fmt(mb_read)} | {_fmt(s.pruned_files)} |"
        )
    return head + "\n".join(lines) + "\n"


# Categorical colours, one per variant, distinguishable for common colour-vision deficiencies.
VARIANT_COLORS = {
    "baseline": "#8c8c8c",
    "optimize": "#4e79a7",
    "zorder": "#f28e2b",
    "liquid": "#59a14f",
    "liquid_date": "#b07aa1",
}


def render_svg(summary: Sequence[SummaryRow], title: str) -> str:
    """Grouped bars of median duration: one group per query, one bar per layout variant."""
    queries = [q for q in QUERIES if any(s.query == q for s in summary)]
    variants = [v for v in VARIANTS if any(s.variant == v for s in summary)]
    by = {(s.query, s.variant): s for s in summary}
    width, height, left, right, top, bottom = 760, 380, 64, 16, 56, 56
    plot_w, plot_h = width - left - right, height - top - bottom
    vmax = max((s.median_ms for s in summary), default=1.0) or 1.0
    step = 10.0 ** math.floor(math.log10(vmax))
    ymax: float = math.ceil(vmax / step) * step
    group_w = plot_w / max(1, len(queries))
    bar_w = group_w * 0.8 / max(1, len(variants))

    def y(v: float) -> float:
        return top + plot_h - plot_h * v / ymax

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        f'font-family="system-ui, sans-serif" font-size="12" role="img">',
        f"<title>{title}</title>",
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="{left}" y="22" font-size="14" font-weight="600" fill="#222">{title}</text>',
    ]
    for i in range(6):
        tick = ymax * i / 5
        out.append(
            f'<line x1="{left}" x2="{width - right}" y1="{y(tick):.1f}" y2="{y(tick):.1f}" '
            f'stroke="#e5e5e5"/>'
            f'<text x="{left - 6}" y="{y(tick) + 4:.1f}" text-anchor="end" fill="#555">'
            f"{tick:,.0f}</text>"
        )
    out.append(
        f'<text x="14" y="{top + plot_h / 2:.0f}" transform="rotate(-90 14 {top + plot_h / 2:.0f})"'
        f' text-anchor="middle" fill="#555">median duration, ms</text>'
    )
    for gi, q in enumerate(queries):
        gx = left + gi * group_w + group_w * 0.1
        for vi, v in enumerate(variants):
            s = by.get((q, v))
            if s is None:
                continue
            x = gx + vi * bar_w
            out.append(
                f'<rect x="{x:.1f}" y="{y(s.median_ms):.1f}" width="{bar_w - 2:.1f}" '
                f'height="{top + plot_h - y(s.median_ms):.1f}" fill="{VARIANT_COLORS[v]}">'
                f"<title>{v} {q}: median {s.median_ms:,.0f} ms, p90 {s.p90_ms:,.0f} ms</title>"
                f"</rect>"
            )
        out.append(
            f'<text x="{left + gi * group_w + group_w / 2:.1f}" y="{top + plot_h + 18}" '
            f'text-anchor="middle" fill="#222">{q}</text>'
        )
    lx = left
    for v in variants:
        out.append(
            f'<rect x="{lx}" y="{height - 22}" width="12" height="12" fill="{VARIANT_COLORS[v]}"/>'
            f'<text x="{lx + 16}" y="{height - 12}" fill="#222">{v}</text>'
        )
        lx += 110
    out.append("</svg>")
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------- runner


@dataclass(frozen=True)
class BenchTables:
    source: str  # silver.events_core
    dim_repo: str
    pr: str  # gold.fct_pull_request
    variant_target: Callable[[str], str]  # variant -> table name/path of its copy


def run_benchmark(
    ex: Executor,
    tables: BenchTables,
    queries: dict[str, str],
    *,
    dataset: str,
    runs: int = 5,
    warmup: int = 1,
    variants: Sequence[str] = DEFAULT_VARIANTS,
    build: bool = True,
    target_file_mb: int | None = None,
    log: Callable[[str], None] = print,
) -> list[ResultRow]:
    run_id = uuid.uuid4().hex[:12]
    params = pick_params(ex, ex.ref(tables.source), ex.ref(tables.pr))
    params_json = json.dumps(params.as_format_args(), sort_keys=True)
    log(f"benchmark {run_id} params {params_json}")
    rows: list[ResultRow] = []
    for v in variants:
        target = tables.variant_target(v)
        if build:
            t0 = time.perf_counter()
            ex.build_variant(tables.source, target, v, target_file_mb)
            log(f"built {v} in {time.perf_counter() - t0:.1f}s")
        det = ex.detail(target)
        log(f"{v}: {det.num_files} files, {det.size_bytes / 1e6:.1f} MB")
        if not runs:  # build only
            continue
        for q in QUERIES:
            sql = render_query(
                queries[q],
                events=ex.ref(target),
                dim_repo=ex.ref(tables.dim_repo),
                pr=ex.ref(tables.pr),
                params=params,
            )
            for _ in range(warmup):
                ex.measure(sql, target)
            for n in range(1, runs + 1):
                m = ex.measure(sql, target)
                pruned = m.pruned_files
                if pruned is None and m.focus_files is not None:
                    pruned = det.num_files - m.focus_files
                rows.append(
                    ResultRow(
                        run_id,
                        ex.backend,
                        dataset,
                        v,
                        q,
                        n,
                        m.duration_ms,
                        m.rows,
                        m.read_bytes,
                        m.read_files,
                        pruned,
                        m.from_cache,
                        det.num_files,
                        det.size_bytes,
                        params_json,
                    )
                )
            if runs:
                last = rows[-1]
                log(f"{v} {q}: last {last.duration_ms:.0f} ms, files read {last.read_files}")
    return rows


# ---------------------------------------------------------------- local executor


def _scan_metrics(jplan: Any, focus: str) -> tuple[int, int, int]:
    """Sum `numFiles` / `filesSize` of every file scan in an executed (adaptive) plan.

    Returns (files, bytes, files of scans rooted at `focus`). For Delta the scan's numFiles
    counts the files left after partition pruning and data skipping.
    """
    files = size = focus_files = 0
    stack = [jplan]
    while stack:
        p = stack.pop()
        cls = p.getClass().getSimpleName()
        if cls == "AdaptiveSparkPlanExec":
            stack.append(p.executedPlan())
            continue
        if cls.endswith("QueryStageExec"):
            stack.append(p.plan())
            continue
        if cls in ("ReusedExchangeExec", "ReusedSubqueryExec"):
            stack.append(p.child())
            continue
        if cls == "FileSourceScanExec":
            m = p.metrics()
            n_opt, b_opt = m.get("numFiles"), m.get("filesSize")
            n = int(n_opt.get().value()) if n_opt.isDefined() else 0
            files += n
            size += int(b_opt.get().value()) if b_opt.isDefined() else 0
            roots = p.relation().location().rootPaths()
            paths = {roots.apply(k).toUri().getPath().rstrip("/") for k in range(roots.size())}
            if focus in paths:
                focus_files += n
        children = p.children()
        stack.extend(children.apply(i) for i in range(children.size()))
        subqueries = p.subqueries()
        stack.extend(subqueries.apply(i) for i in range(subqueries.size()))
    return files, size, focus_files


class SparkExecutor:
    """Local delta-spark. Tables are Delta paths; durations are wall-clock around collect()."""

    backend = "local-spark"

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def ref(self, table: str) -> str:
        return f"delta.`{Path(table).resolve()}`"

    def execute(self, sql: str) -> None:
        self.spark.sql(sql).collect()

    def scalar(self, sql: str) -> Any:
        row = self.spark.sql(sql).first()
        return None if row is None else row[0]

    def measure(self, sql: str, focus: str) -> Measurement:
        t0 = time.perf_counter()
        df = self.spark.sql(sql)
        rows = df.collect()
        ms = (time.perf_counter() - t0) * 1000
        plan = df._jdf.queryExecution().executedPlan()
        files, size, focus_files = _scan_metrics(plan, str(Path(focus).resolve()))
        return Measurement(round(ms, 1), len(rows), size, files, None, None, focus_files)

    def detail(self, table: str) -> TableDetail:
        d = self.spark.sql(f"DESCRIBE DETAIL {self.ref(table)}").first()
        assert d is not None
        return TableDetail(int(d["numFiles"]), int(d["sizeInBytes"]))

    def _hourly_appends(self, source: str, target: str) -> None:
        """Baseline layout: one append per source hour, as hourly ingestion writes it."""
        src = self.spark.read.format("delta").load(source)
        hours = sorted(r[0] for r in src.select("_source_hour").distinct().collect())
        for h in hours:
            src.where(src["_source_hour"] == h).write.format("delta").mode("append").save(target)

    def build_variant(
        self, source: str, target: str, variant: str, target_file_mb: int | None
    ) -> None:
        # OSS Delta has no DEEP CLONE and rejects delta.targetFileSize; OPTIMIZE's output size is
        # the session setting spark.databricks.delta.optimize.maxFileSize instead.
        key = "spark.databricks.delta.optimize.maxFileSize"
        previous = self.spark.conf.get(key, None)
        if target_file_mb:
            self.spark.conf.set(key, str(int(target_file_mb) * 1024 * 1024))
        try:
            shutil.rmtree(target, ignore_errors=True)
            if variant in ("baseline", "optimize"):
                self._hourly_appends(source, target)
            for stmt in variant_statements(
                self.ref(source), self.ref(target), variant, clone=False
            ):
                self.execute(stmt.replace("CREATE OR REPLACE TABLE", "CREATE TABLE"))
        finally:
            if previous is None:
                self.spark.conf.unset(key)
            else:
                self.spark.conf.set(key, previous)


# ---------------------------------------------------------------- Databricks SQL warehouse


class WarehouseExecutor:
    """Databricks SQL warehouse via the Statement Execution API.

    The result cache is defeated with a unique comment per statement and checked afterwards:
    query history reports result_from_cache, and such runs are excluded from the summary.
    """

    backend = "sql-warehouse"

    def __init__(self, w: WorkspaceClient, warehouse_id: str, history_wait_s: float = 60.0) -> None:
        self.w = w
        self.warehouse_id = warehouse_id
        self.history_wait_s = history_wait_s

    def ref(self, table: str) -> str:
        return table

    def run(self, sql: str) -> Any:
        """Execute and wait; raise when the statement does not succeed."""
        from databricks.sdk.service.sql import StatementState

        resp = self.w.statement_execution.execute_statement(
            statement=sql, warehouse_id=self.warehouse_id, wait_timeout="50s"
        )
        while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(1)
            assert resp.statement_id
            resp = self.w.statement_execution.get_statement(resp.statement_id)
        state = resp.status.state if resp.status else None
        if state != StatementState.SUCCEEDED:
            err = resp.status.error if resp.status else None
            raise RuntimeError(f"statement {state}: {err}")
        return resp

    def execute(self, sql: str) -> None:
        self.run(sql)

    def scalar(self, sql: str) -> Any:
        resp = self.run(sql)
        data = resp.result.data_array if resp.result else None
        return data[0][0] if data else None

    def _history(self, statement_id: str) -> Any:
        from databricks.sdk.service.sql import QueryFilter

        deadline = time.monotonic() + self.history_wait_s
        while True:
            res = self.w.query_history.list(
                filter_by=QueryFilter(statement_ids=[statement_id]), include_metrics=True
            )
            for q in res.res or []:
                if q.metrics is not None and q.metrics.total_time_ms is not None:
                    return q
            if time.monotonic() > deadline:
                raise TimeoutError(f"no query history for {statement_id}")
            time.sleep(2)

    def measure(self, sql: str, focus: str) -> Measurement:
        resp = self.run(f"/* bench {uuid.uuid4().hex} */ {sql}")
        manifest = resp.manifest
        rows = int(manifest.total_row_count or 0) if manifest else 0
        m = self._history(resp.statement_id).metrics
        return Measurement(
            float(m.total_time_ms),
            rows,
            m.read_bytes,
            m.read_files_count,
            m.pruned_files_count,
            m.result_from_cache,
        )

    def detail(self, table: str) -> TableDetail:
        resp = self.run(f"DESCRIBE DETAIL {table}")
        cols = [c.name for c in resp.manifest.schema.columns]
        row = resp.result.data_array[0]
        return TableDetail(int(row[cols.index("numFiles")]), int(row[cols.index("sizeInBytes")]))

    def build_variant(
        self, source: str, target: str, variant: str, target_file_mb: int | None
    ) -> None:
        for stmt in variant_statements(
            source, target, variant, clone=True, target_file_mb=target_file_mb
        ):
            self.execute(stmt)


def write_results_spark(spark: SparkSession, rows: Sequence[ResultRow], table: str) -> None:
    df = spark.createDataFrame([tuple(asdict(r).values()) for r in rows], RESULTS_DDL)
    if "/" in table:
        df.write.format("delta").mode("append").save(table)
    else:
        df.write.mode("append").saveAsTable(table)


def results_insert_sql(rows: Sequence[ResultRow], table: str) -> str:
    """One INSERT ... VALUES for the warehouse backend (all values are typed, strings quoted)."""

    def lit(v: object) -> str:
        if v is None:
            return "NULL"
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, int | float):
            return repr(v)
        if isinstance(v, datetime):
            return f"TIMESTAMP'{v.isoformat(sep=' ')}'"
        return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"

    values = ",\n".join("(" + ", ".join(lit(x) for x in asdict(r).values()) + ")" for r in rows)
    return f"INSERT INTO {table} VALUES\n{values}"


def results_create_sql(table: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {table} ({RESULTS_DDL}) "
        "COMMENT 'Layout benchmark: one row per measured query run (Phase 8). "
        "Grain: run_id x variant x query x run_no.'"
    )


def write_report(
    rows: Sequence[ResultRow], out_dir: str | Path, name: str, title: str
) -> tuple[Path, Path]:
    """Markdown table + SVG chart generated from the measured rows (never edited by hand)."""
    summary = summarize(rows)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    first = rows[0]
    md = out / f"{name}.md"
    md.write_text(
        f"<!-- generated by gha_lakehouse.ops.benchmark from run {first.run_id}; do not edit -->\n"
        f"Run `{first.run_id}`, backend `{first.backend}`, dataset {first.dataset}, "
        f"measured {first.measured_at:%Y-%m-%d %H:%M} UTC. Parameters: `{first.params}`.\n\n"
        + render_markdown(summary)
    )
    svg = out / f"{name}.svg"
    svg.write_text(render_svg(summary, title))
    return md, svg
