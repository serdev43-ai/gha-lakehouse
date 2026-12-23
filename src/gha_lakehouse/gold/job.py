"""Gold job: build dims, facts and marts from silver, fully or incrementally (CDF).

Incremental mode recomputes only affected keys *from silver* (never from the change rows alone,
which would double count):
- fct_repo_daily_activity: affected event_dates -> overwrite with replaceWhere on those dates.
- fct_contributor_monthly: affected months -> replaceWhere on those months.
- fct_pull_request: affected (repo_id, pr_number) -> MERGE (accumulating snapshot).
- dims: small, MERGE from silver every run (dim_repo SCD2 keys are deterministic).
- marts: full refresh from the gold facts.
Full mode does the same from scratch; both must produce identical tables
(tests/integration/test_gold.py; `compare_with_full`, run by `gha local gold-check`).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Literal

import structlog

from gha_lakehouse.gold import dims, facts, marts
from gha_lakehouse.gold.cdf import (
    AffectedKeys,
    ChangesUnavailableError,
    Checkpoints,
    affected_keys,
    current_version,
    read_changes,
    read_table,
    table_exists,
)
from gha_lakehouse.gold.marts import MartConfig
from gha_lakehouse.ops.layout import Layout, sql_str
from gha_lakehouse.silver.merge import merge_into

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = structlog.get_logger(__name__)

SILVER_SOURCES = (
    "events_core",
    "pull_request_events",
    "issues_events",
    "watch_events",
    "release_events",
    "fork_events",
    "actors",
    "repo_names",
)
FACTS = ("fct_repo_daily_activity", "fct_contributor_monthly", "fct_pull_request")


@dataclass(frozen=True)
class GoldTarget:
    layout: Layout
    schema: str = "gold"

    def t(self, name: str) -> str:
        return self.layout.table(self.schema, name)


TABLE_DOCS = {
    "dim_date": "Calendar of the analysis window. Grain: date.",
    "dim_event_type": "GitHub event types modelled in silver. Grain: event_type.",
    "dim_actor": "SCD1 actor dimension with the sticky bot flag. Grain: actor_id.",
    "dim_repo": "SCD2 repo dimension, new version on rename. Grain: repo_sk (repo_id, valid_from).",
    "fct_repo_daily_activity": "Q2 activity counts per repo and day. Grain: repo_id x event_date.",
    "fct_pull_request": "Accumulating PR snapshot. Grain: repo_id x pr_number.",
    "fct_contributor_monthly": "Human contributions. Grain: actor_id x repo_id x month.",
    "mart_trending_repos": "Q1 star velocity 7d vs previous 7d. Grain: repo_id x as_of_date.",
    "mart_pr_time_to_merge": "Q3 median/p90 hours to merge. Grain: scope x repo/language x week.",
    "mart_language_trends": "Q5 weekly share of human events. Grain: language x week.",
    "mart_bot_share": "Q7 share of bot events. Grain: scope x repo_id x week.",
    "mart_contributor_cohorts": "Q4 monthly retention. Grain: scope x repo x cohort x k.",
    "mart_bus_factor": "Q6 humans covering 50 % of 90d work. Grain: repo_id x as_of_date.",
}


def _write(df: DataFrame, target: str, *, replace_where: str | None = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "false")
    if replace_where:
        w = w.option("replaceWhere", replace_where)
    if "/" in target:
        w.save(target)
        return
    w.saveAsTable(target)
    doc = TABLE_DOCS.get(target.rsplit(".", 1)[-1])
    if doc:
        df.sparkSession.sql(f"COMMENT ON TABLE {target} IS {sql_str(doc)}")


def _in_list(col: str, values: frozenset[date]) -> str:
    return f"{col} IN ({', '.join(f"DATE'{v}'" for v in sorted(values))})"


def _silver(spark: SparkSession, layout: Layout) -> dict[str, DataFrame]:
    return {n: read_table(spark, layout.table("silver", n)) for n in SILVER_SOURCES}


def _activity(s: dict[str, DataFrame], core: DataFrame) -> DataFrame:
    return facts.activity_events(
        core,
        s["pull_request_events"],
        s["issues_events"],
        s["watch_events"],
        s["release_events"],
        s["actors"],
    )


def _build_dims(
    spark: SparkSession, s: dict[str, DataFrame], out: GoldTarget, cfg: MartConfig
) -> None:
    start, end = date.fromisoformat(cfg.window_start), date.fromisoformat(cfg.window_end)
    _write(dims.dim_date(spark, start, end), out.t("dim_date"))
    _write(dims.dim_event_type(spark), out.t("dim_event_type"))
    merge_into(
        spark,
        out.t("dim_actor"),
        dims.dim_actor(s["actors"]),
        ["actor_id"],
        update_set={
            c: f"s.{c}" for c in ("login", "is_bot", "bot_reason", "first_seen", "last_seen")
        },
        update_condition=(
            "NOT (t.login <=> s.login AND t.is_bot <=> s.is_bot AND t.bot_reason <=> s.bot_reason"
            " AND t.first_seen <=> s.first_seen AND t.last_seen <=> s.last_seen)"
        ),
        comment="SCD1 actor dimension. Grain: actor_id.",
    )
    # dim_repo is rebuilt whole: a late event can move a version's valid_from and with it repo_sk,
    # which a MERGE on repo_sk would leave behind as a stale row.
    langs = dims.repo_language(s["fork_events"], s["pull_request_events"], None)
    _write(dims.dim_repo(s["repo_names"], langs), out.t("dim_repo"))


def _build_marts(
    spark: SparkSession, s: dict[str, DataFrame], out: GoldTarget, cfg: MartConfig
) -> None:
    daily = read_table(spark, out.t("fct_repo_daily_activity"))
    prs = read_table(spark, out.t("fct_pull_request"))
    contrib = read_table(spark, out.t("fct_contributor_monthly"))
    repos = read_table(spark, out.t("dim_repo"))
    dates = marts.observed_dates(read_table(spark, out.t("dim_date")), daily)
    activity = _activity(s, s["events_core"])
    _write(marts.mart_trending_repos(daily, dates, cfg), out.t("mart_trending_repos"))
    _write(marts.mart_pr_time_to_merge(prs, repos), out.t("mart_pr_time_to_merge"))
    _write(marts.mart_language_trends(daily, repos, cfg), out.t("mart_language_trends"))
    _write(marts.mart_bot_share(daily, cfg), out.t("mart_bot_share"))
    _write(marts.mart_contributor_cohorts(contrib, cfg), out.t("mart_contributor_cohorts"))
    _write(marts.mart_bus_factor(activity, prs, dates, cfg), out.t("mart_bus_factor"))


def build_full(
    spark: SparkSession, layout: Layout, cfg: MartConfig, out: GoldTarget | None = None
) -> None:
    out = out or GoldTarget(layout)
    s = _silver(spark, layout)
    versions = {n: current_version(spark, layout.table("silver", n)) for n in SILVER_SOURCES}
    _build_dims(spark, s, out, cfg)
    activity = _activity(s, s["events_core"])
    _write(facts.fct_repo_daily_activity(activity), out.t("fct_repo_daily_activity"))
    _write(facts.fct_contributor_monthly(activity), out.t("fct_contributor_monthly"))
    _write(
        facts.fct_pull_request(s["pull_request_events"], cfg.window_start),
        out.t("fct_pull_request"),
    )
    _build_marts(spark, s, out, cfg)
    if out.schema == "gold":  # a side-by-side rebuild (equivalence check) must not move them
        Checkpoints(versions).save(spark, out.layout)


def build_incremental(
    spark: SparkSession, layout: Layout, cfg: MartConfig
) -> Literal["full", "incremental", "noop"]:
    """Returns which path ran. Falls back to a full rebuild when changes are not readable."""
    out = GoldTarget(layout)
    cps = Checkpoints.load(spark, layout)
    if not cps.versions or not all(table_exists(spark, out.t(f)) for f in FACTS):
        build_full(spark, layout, cfg)
        return "full"
    now = {n: current_version(spark, layout.table("silver", n)) for n in SILVER_SOURCES}
    if all(now[n] == cps.versions.get(n) for n in SILVER_SOURCES):
        return "noop"
    s = _silver(spark, layout)
    try:

        def ch(name: str) -> DataFrame:
            return read_changes(
                spark, layout.table("silver", name), cps.versions.get(name, -1), now[name]
            )

        keys: AffectedKeys = affected_keys(
            ch("events_core"),
            ch("pull_request_events"),
            ch("actors"),
            s["events_core"],
            [
                ch(n)
                for n in ("pull_request_events", "issues_events", "watch_events", "release_events")
            ],
        )
    except ChangesUnavailableError as exc:
        log.warning("gold.cdf_unavailable_full_rebuild", error=str(exc))
        build_full(spark, layout, cfg)
        return "full"

    _build_dims(spark, s, out, cfg)
    if not keys.empty:
        from pyspark.sql import functions as F

        core_d = s["events_core"].where(F.col("event_date").isin(sorted(keys.dates)))
        _write(
            facts.fct_repo_daily_activity(_activity(s, core_d)),
            out.t("fct_repo_daily_activity"),
            replace_where=_in_list("event_date", keys.dates),
        )
        core_m = s["events_core"].where(
            F.date_trunc("month", "event_date").cast("date").isin(sorted(keys.months))
        )
        _write(
            facts.fct_contributor_monthly(_activity(s, core_m)),
            out.t("fct_contributor_monthly"),
            replace_where=_in_list("month", keys.months),
        )
    if keys.pr_keys is not None:
        prs = s["pull_request_events"].join(keys.pr_keys, ["repo_id", "pr_number"], "left_semi")
        cols = [
            "pr_id",
            "opened_at",
            "merged_at",
            "closed_at",
            "is_merged",
            "author_id",
            "is_left_censored",
            "time_to_merge_hours",
            "pr_events",
        ]
        merge_into(
            spark,
            out.t("fct_pull_request"),
            facts.fct_pull_request(prs, cfg.window_start),
            ["repo_id", "pr_number"],
            update_set={c: f"s.{c}" for c in cols},
            update_condition=" OR ".join(f"NOT (t.{c} <=> s.{c})" for c in cols),
        )
    _build_marts(spark, s, out, cfg)
    Checkpoints(now).save(spark, layout)
    log.info("gold.incremental", dates=len(keys.dates), months=len(keys.months))
    return "incremental"


def run_gold(
    spark: SparkSession, layout: Layout, cfg: MartConfig, mode: str = "incremental"
) -> str:
    t0 = time.monotonic()
    if mode == "full":
        build_full(spark, layout, cfg)
        path = "full"
    else:
        path = build_incremental(spark, layout, cfg)
    log.info("gold.done", path=path, duration_s=round(time.monotonic() - t0, 2))
    return path


def compare_with_full(
    spark: SparkSession, layout: Layout, cfg: MartConfig, schema: str = "gold_check"
) -> dict[str, tuple[int, int]]:
    """Rebuild gold from scratch into `schema` and diff it with the live gold, table by table.

    Returns {table: (rows only in live gold, rows only in the rebuild)}; all zeros = equivalent.
    Used after an incremental run, a RESTORE or a backfill (docs/runbook.md).
    """
    from gha_lakehouse.gold.cdf import read_table

    build_full(spark, layout, cfg, GoldTarget(layout, schema=schema))
    out: dict[str, tuple[int, int]] = {}
    for name in TABLE_DOCS:
        live = read_table(spark, layout.table("gold", name))
        rebuilt = read_table(spark, layout.table(schema, name))
        out[name] = (live.exceptAll(rebuilt).count(), rebuilt.exceptAll(live).count())
    return out
