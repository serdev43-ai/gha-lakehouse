"""Run the data-quality checks of one layer, store the results, gate downstream work.

Results go to ops.dq_results (append-only log, one row per check per run). Any failed check with
severity `error` raises DQGateError after the results are written, so the job task fails and
the tasks that depend on it do not run. `warn` failures are recorded and logged only.
"""

from __future__ import annotations

import re
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Literal

import structlog

from gha_lakehouse.gold.cdf import read_table, table_exists
from gha_lakehouse.ops.layout import Layout
from gha_lakehouse.quality import checks
from gha_lakehouse.quality.checks import CheckResult
from gha_lakehouse.quality.contract import contract_checks, load_contract

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = structlog.get_logger(__name__)
Layer = Literal["bronze", "silver", "gold"]
LAYERS: tuple[Layer, ...] = ("bronze", "silver", "gold")
RESULTS_SCHEMA = (
    "run_id STRING, layer STRING, `table` STRING, `check` STRING, severity STRING, status STRING,"
    " observed DOUBLE, threshold STRING, details STRING, ts TIMESTAMP"
)
MAX_RESCUED_RATE = 0.001
_HOUR = re.compile(r"^(\d{4}-\d{2}-\d{2})-(\d{1,2})$")


class DQGateError(RuntimeError):
    def __init__(self, failed: list[CheckResult]) -> None:
        names = ", ".join(f"{r.table}:{r.check}" for r in failed)
        super().__init__(f"{len(failed)} blocking data-quality check(s) failed: {names}")
        self.failed = failed


@dataclass(frozen=True)
class DQContext:
    layout: Layout
    reference: datetime  # naive UTC: now in prod, the window end for backfills
    landing_root: str | None = None  # where _manifest/ lives (local dir or the Volume)
    run_id: str = ""


def _t(spark: SparkSession, ctx: DQContext, schema: str, name: str) -> DataFrame:
    return read_table(spark, ctx.layout.table(schema, name))


def _contract(spark: SparkSession, ctx: DQContext, table: str) -> list[CheckResult]:
    c = load_contract(table)
    target = ctx.layout.table(c.schema_name, c.name)
    if not table_exists(spark, target):
        return [CheckResult(table, "table_exists", "error", "fail", 0.0, "exists", target)]
    return contract_checks(read_table(spark, target), c, ctx.reference)


def parse_source_hour(value: str) -> datetime | None:
    m = _HOUR.match(value or "")
    if not m:
        return None
    return datetime.fromisoformat(m.group(1)) + timedelta(hours=int(m.group(2)))


def hours_to_evaluate(counts: dict[datetime, int]) -> list[datetime]:
    """Hours of the latest day present, from midnight (or the first ingested hour, if later) to
    the latest hour. A dev lake that starts mid-day is not flagged for the hours before it."""
    if not counts:
        return []
    first, last = min(counts), max(counts)
    start = max(first, last.replace(hour=0))
    return [start + timedelta(hours=i) for i in range(int((last - start).seconds / 3600) + 1)]


def bronze_checks(spark: SparkSession, ctx: DQContext) -> list[CheckResult]:
    from pyspark.sql import functions as F

    out = _contract(spark, ctx, "bronze.gha_events")
    if out[0].status == "fail":
        return out
    bronze = _t(spark, ctx, "bronze", "gha_events")
    out.append(
        checks.rate_below(
            bronze,
            "bronze.gha_events",
            "rescued_data",
            "_rescued_data IS NOT NULL",
            MAX_RESCUED_RATE,
        )
    )
    per_hour = bronze.groupBy(F.col("_source_hour").alias("hour")).agg(F.count("*").alias("rows"))
    if ctx.landing_root:
        manifests = (
            spark.read.option("multiLine", "true")
            # glob the files: a root path whose last segment starts with "_" makes Spark log
            # "All paths were ignored" (it filters such names as hidden), even though it reads
            .json(f"{ctx.landing_root.rstrip('/')}/_manifest/*.json")
            .where("status = 'done'")
            .select("hour", F.col("lines_out").cast("bigint").alias("rows"))
        )
        out.append(
            checks.reconcile(
                per_hour,
                manifests,
                "bronze.gha_events",
                "bronze_rows_vs_manifest_lines_out",
                ["hour"],
                "rows",
            )
        )
    counts: Counter[datetime] = Counter()
    for r in per_hour.collect():
        h = parse_source_hour(r.hour)
        if h:
            counts[h] += int(r.rows)
    out.append(
        checks.hourly_anomalies(dict(counts), "bronze.gha_events", hours_to_evaluate(dict(counts)))
    )
    return out


def silver_checks(spark: SparkSession, ctx: DQContext) -> list[CheckResult]:
    from pyspark.sql import functions as F

    out = _contract(spark, ctx, "silver.events_core")
    out += _contract(spark, ctx, "silver.pull_request_events")
    if any(r.check == "table_exists" for r in out):
        return out
    bronze = _t(spark, ctx, "bronze", "gha_events")
    core = _t(spark, ctx, "silver", "events_core")
    quarantine_target = ctx.layout.table("silver", "quarantine_events")
    ids = core.select("event_id", "event_type")
    if table_exists(spark, quarantine_target):
        q = read_table(spark, quarantine_target).where("event_id IS NOT NULL")
        ids = ids.unionByName(q.select("event_id", "event_type"))
    silver_ids = ids.distinct().groupBy("event_type").agg(F.count("*").alias("n"))
    bronze_ids = (
        bronze.select(
            F.col("id").try_cast("bigint").alias("event_id"), F.col("type").alias("event_type")
        )
        .where("event_id IS NOT NULL")
        .distinct()
        .groupBy("event_type")
        .agg(F.count("*").alias("n"))
    )
    out.append(
        checks.reconcile(
            bronze_ids,
            silver_ids,
            "silver.events_core",
            "bronze_distinct_ids_vs_silver_plus_quarantine",
            ["event_type"],
            "n",
        )
    )

    from gha_lakehouse.silver.event_schemas import SILVER_EVENT_TYPES

    typed = None
    for etype, name in SILVER_EVENT_TYPES.items():
        target = ctx.layout.table("silver", name)
        if not table_exists(spark, target):
            continue
        part = (
            read_table(spark, target)
            .agg(F.count("*").alias("n"))
            .select(F.lit(etype).alias("event_type"), "n")
        )
        typed = part if typed is None else typed.unionByName(part)
    if typed is not None:
        core_n = (
            core.where(F.col("event_type").isin(list(SILVER_EVENT_TYPES)))
            .groupBy("event_type")
            .agg(F.count("*").alias("n"))
        )
        out.append(
            checks.reconcile(
                core_n, typed, "silver.events_core", "core_vs_typed_tables", ["event_type"], "n"
            )
        )
    return out


def gold_checks(spark: SparkSession, ctx: DQContext) -> list[CheckResult]:
    from pyspark.sql import functions as F

    out = _contract(spark, ctx, "gold.fct_repo_daily_activity")
    out += _contract(spark, ctx, "gold.fct_pull_request")
    if any(r.check == "table_exists" for r in out):
        return out
    daily = _t(spark, ctx, "gold", "fct_repo_daily_activity")
    prs = _t(spark, ctx, "gold", "fct_pull_request")
    repo = _t(spark, ctx, "gold", "dim_repo")
    out.append(checks.unique(repo, "gold.dim_repo", ["repo_sk"]))
    out.append(checks.unique(repo.where("is_current"), "gold.dim_repo", ["repo_id"]))
    out.append(
        checks.referential(daily, "gold.fct_repo_daily_activity", repo, "dim_repo", ["repo_id"])
    )
    out.append(checks.referential(prs, "gold.fct_pull_request", repo, "dim_repo", ["repo_id"]))

    watch = _t(spark, ctx, "silver", "watch_events").where("action = 'started'")
    stars = watch.groupBy("repo_id", "event_date").agg(F.count("*").alias("stars"))
    out.append(
        checks.reconcile(
            daily.where("stars > 0"),
            stars,
            "gold.fct_repo_daily_activity",
            "gold_stars_vs_silver_watch_started",
            ["repo_id", "event_date"],
            "stars",
        )
    )
    core = _t(spark, ctx, "silver", "events_core")
    events = core.groupBy("repo_id", "event_date").agg(F.count("*").alias("events"))
    out.append(
        checks.reconcile(
            daily,
            events,
            "gold.fct_repo_daily_activity",
            "gold_events_vs_silver_events_core",
            ["repo_id", "event_date"],
            "events",
        )
    )
    return out


LAYER_CHECKS = {"bronze": bronze_checks, "silver": silver_checks, "gold": gold_checks}


def write_results(
    spark: SparkSession, layout: Layout, layer: str, results: list[CheckResult], run_id: str
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        (
            run_id,
            layer,
            r.table,
            r.check,
            r.severity,
            r.status,
            r.observed,
            r.threshold,
            r.details[:2000],
            now,
        )
        for r in results
    ]
    df = spark.createDataFrame(rows, RESULTS_SCHEMA)
    target = layout.table("ops", "dq_results")
    w = df.write.format("delta").mode("append")
    if "/" in target:
        w.save(target)
    else:
        w.saveAsTable(target)


def run_layer(
    spark: SparkSession, layer: Layer, ctx: DQContext, *, gate: bool = True
) -> list[CheckResult]:
    """Run, store and (by default) gate the checks of one layer."""
    t0 = time.monotonic()
    results = LAYER_CHECKS[layer](spark, ctx)
    write_results(spark, ctx.layout, layer, results, ctx.run_id)
    for r in results:
        if r.status == "fail":
            log.warning(
                "dq.fail",
                layer=layer,
                table=r.table,
                check=r.check,
                severity=r.severity,
                observed=r.observed,
                threshold=r.threshold,
                details=r.details,
            )
    blocking = [r for r in results if r.blocking]
    log.info(
        "dq.layer",
        layer=layer,
        checks=len(results),
        passed=sum(r.status == "pass" for r in results),
        failed=sum(r.status == "fail" for r in results),
        skipped=sum(r.status == "skip" for r in results),
        blocking=len(blocking),
        duration_s=round(time.monotonic() - t0, 2),
    )
    if gate and blocking:
        raise DQGateError(blocking)
    return results
