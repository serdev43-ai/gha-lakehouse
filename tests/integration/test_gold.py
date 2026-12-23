"""Gold: hand-computed metric expectations, CDF incremental == full rebuild, real fixtures.

The silver tables here are written by hand (two batches) so every expected number can be checked
with pencil and paper; the comments next to each assertion show the arithmetic.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from gha_lakehouse.gold.marts import MartConfig
from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.integration

CORE = (
    "event_id BIGINT, event_type STRING, created_at TIMESTAMP, event_date DATE, repo_id BIGINT,"
    " actor_id BIGINT, is_bot BOOLEAN"
)
KEY = "event_id BIGINT, created_at TIMESTAMP, event_date DATE, repo_id BIGINT, actor_id BIGINT"
SCHEMAS = {
    "events_core": CORE,
    "pull_request_events": KEY + ", action STRING, pr_number BIGINT, pr_id BIGINT,"
    " merged BOOLEAN, merged_at TIMESTAMP, pr_created_at TIMESTAMP, author_id BIGINT,"
    " base_repo_language STRING",
    "issues_events": KEY + ", action STRING",
    "watch_events": KEY + ", action STRING",
    "release_events": KEY + ", action STRING",
    "fork_events": KEY + ", forkee_language STRING",
    "actors": "actor_id BIGINT, login STRING, is_bot BOOLEAN, bot_reason STRING,"
    " first_seen TIMESTAMP, last_seen TIMESTAMP",
    "repo_names": "repo_id BIGINT, repo_name STRING, first_seen TIMESTAMP, last_seen TIMESTAMP",
}
TABLE_OF = {
    "PullRequestEvent": "pull_request_events",
    "IssuesEvent": "issues_events",
    "WatchEvent": "watch_events",
    "ReleaseEvent": "release_events",
    "ForkEvent": "fork_events",
}
CFG = MartConfig(
    "2026-01-01", "2026-03-01", trending_min_stars_7d=1, bus_factor_min_contributions=5
)
ACME, BETA = 10, 20
ALICE, BOB, CAROL, DAVE, CI_BOT = 1, 2, 3, 7, 99


@dataclass
class Batch:
    rows: dict[str, list[tuple[Any, ...]]] = field(default_factory=dict)
    next_id: int = 1

    def ev(self, etype: str, repo: int, actor: int, ts: datetime, *extra: Any) -> None:
        eid = self.next_id
        self.next_id += 1
        self.rows.setdefault("events_core", []).append(
            (eid, etype, ts, ts.date(), repo, actor, actor == CI_BOT)
        )
        if etype in TABLE_OF:
            self.rows.setdefault(TABLE_OF[etype], []).append(
                (eid, ts, ts.date(), repo, actor, *extra)
            )

    def pr(self, repo: int, actor: int, ts: datetime, action: str, number: int, **kw: Any) -> None:
        self.ev(
            "PullRequestEvent",
            repo,
            actor,
            ts,
            action,
            number,
            1000 + number,
            kw.get("merged"),
            kw.get("merged_at"),
            kw.get("pr_created_at"),
            kw.get("author_id"),
            None,
        )


def d(day: str, hour: int = 12) -> datetime:
    return datetime.fromisoformat(f"2026-{day}T{hour:02d}:00:00")


def actors_rows(dave_is_bot: bool) -> list[tuple[Any, ...]]:
    t0, t1 = d("01-01"), d("02-28")
    return [
        (ALICE, "alice", False, None, t0, t1),
        (BOB, "bob", False, None, t0, t1),
        (CAROL, "carol", False, None, t0, t1),
        (DAVE, "dave", dave_is_bot, "rate_hourly" if dave_is_bot else None, t0, t1),
        (CI_BOT, "ci[bot]", True, "suffix_bot", t0, t1),
    ]


def batch_one() -> Batch:
    b = Batch()
    for _ in range(3):
        b.ev("PushEvent", ACME, ALICE, d("01-05"))
    b.ev("PushEvent", ACME, BOB, d("01-05"))
    b.ev("PushEvent", ACME, CI_BOT, d("01-05"))
    b.ev("PushEvent", ACME, CI_BOT, d("01-05"))
    b.ev("PushEvent", ACME, DAVE, d("01-05"))
    b.pr(ACME, BOB, d("01-05", 10), "opened", 1)  # post-trim: opened + merged events
    b.pr(ACME, ALICE, d("01-06", 12), "merged", 1)  # -> 26 h
    b.pr(
        ACME,
        ALICE,
        d("01-07", 10),
        "closed",
        2,
        merged=True,  # pre-trim shape
        merged_at=d("01-07", 9),
        pr_created_at=d("01-06", 10),
        author_id=CAROL,
    )  # -> 23 h
    b.pr(ACME, ALICE, d("01-08"), "merged", 3)  # opening not observed: left-censored
    b.ev("IssuesEvent", BETA, CAROL, d("01-10"), "opened")
    b.ev("IssuesEvent", BETA, CAROL, d("01-11"), "closed")
    b.ev("ForkEvent", BETA, ALICE, d("01-12"), "Rust")
    b.ev("ReleaseEvent", BETA, BOB, d("01-15"), "published")
    b.ev("PushEvent", ACME, ALICE, d("01-25"))  # under the new name
    for i in range(31):  # one star a day in January
        b.ev("WatchEvent", BETA, 5000 + i, datetime(2026, 1, 1, 8) + timedelta(days=i), "started")
    b.rows["actors"] = actors_rows(dave_is_bot=False)
    b.rows["repo_names"] = [
        (ACME, "acme/app", d("01-05", 10), d("01-08")),
        (ACME, "acme/app2", d("01-25"), d("01-25")),
        (BETA, "beta/lib", d("01-01", 8), d("01-31", 8)),
    ]
    return b


def batch_two() -> Batch:
    b = Batch(next_id=1000)
    b.ev("PushEvent", ACME, ALICE, d("02-02"))
    b.ev("PushEvent", ACME, CAROL, d("02-02"))
    b.ev("PushEvent", ACME, DAVE, d("02-03"))
    b.pr(BETA, CAROL, d("02-01"), "opened", 4)
    b.pr(BETA, BOB, d("02-03"), "merged", 4)  # -> 48 h
    for i in range(28):  # one star a day in February, plus 5 more on Feb 15
        b.ev("WatchEvent", BETA, 6000 + i, datetime(2026, 2, 1, 8) + timedelta(days=i), "started")
    for i in range(5):
        b.ev("WatchEvent", BETA, 7000 + i, d("02-15"), "started")
    b.rows["actors"] = actors_rows(dave_is_bot=True)  # behaviour rule fired later: sticky flip
    b.rows["repo_names"] = [
        (ACME, "acme/app2", d("01-25"), d("02-03")),
        (BETA, "beta/lib", d("01-01", 8), d("02-28", 8)),
    ]
    return b


def write_silver(spark: SparkSession, layout: Layout, batch: Batch) -> None:
    from gha_lakehouse.silver.merge import merge_into

    for name, schema in SCHEMAS.items():
        df = spark.createDataFrame(batch.rows.get(name, []), schema)
        target = layout.table("silver", name)
        if name == "actors":
            merge_into(
                spark,
                target,
                df,
                ["actor_id"],
                update_set={"is_bot": "s.is_bot", "bot_reason": "s.bot_reason"},
                update_condition="NOT (t.is_bot <=> s.is_bot)",
            )
        elif name == "repo_names":
            merge_into(
                spark,
                target,
                df,
                ["repo_id", "repo_name"],
                update_set={"last_seen": "s.last_seen"},
                update_condition="s.last_seen > t.last_seen",
            )
        else:
            merge_into(spark, target, df, ["event_id"])


def gold(spark: SparkSession, layout: Layout, name: str, schema: str = "gold") -> DataFrame:
    return spark.read.format("delta").load(layout.table(schema, name))


def one(df: DataFrame, where: str) -> Any:
    rows = df.where(where).collect()
    assert len(rows) == 1, (where, rows)
    return rows[0]


@pytest.fixture()
def layout(tmp_path: Path) -> Layout:
    return Layout.local(str(tmp_path / "lake"))


def test_metrics_match_hand_computed(spark: SparkSession, layout: Layout) -> None:
    from gha_lakehouse.gold.job import run_gold

    write_silver(spark, layout, batch_one())
    write_silver(spark, layout, batch_two())
    assert run_gold(spark, layout, CFG, mode="full") == "full"

    daily = gold(spark, layout, "fct_repo_daily_activity")
    r = one(daily, f"repo_id = {ACME} AND event_date = DATE'2026-01-05'")
    # 3 alice + 1 bob + 2 ci[bot] + 1 dave pushes, plus bob's PR opened
    assert (r.pushes, r.prs_opened, r.events) == (7, 1, 8)
    # dave is a bot by the end of batch two, so his January push counts as a bot event
    assert (r.bot_events, r.human_events, r.unique_human_actors) == (3, 5, 2)
    assert one(daily, f"repo_id = {ACME} AND event_date = DATE'2026-01-07'").prs_merged == 1
    assert one(daily, f"repo_id = {BETA} AND event_date = DATE'2026-02-15'").stars == 6
    beta = (
        daily.where(f"repo_id = {BETA}")
        .agg({"issues_opened": "sum", "issues_closed": "sum", "forks": "sum", "releases": "sum"})
        .first()
    )
    assert beta is not None and tuple(beta) == (1, 1, 1, 1)

    prs = {(p.repo_id, p.pr_number): p for p in gold(spark, layout, "fct_pull_request").collect()}
    assert prs[(ACME, 1)].time_to_merge_hours == 26.0  # Jan 5 10:00 -> Jan 6 12:00
    assert prs[(ACME, 2)].time_to_merge_hours == 23.0  # pre-trim payload: Jan 6 10:00 -> Jan 7 9:00
    assert prs[(ACME, 2)].author_id == CAROL
    assert prs[(ACME, 3)].is_left_censored and prs[(ACME, 3)].time_to_merge_hours is None
    assert prs[(BETA, 4)].time_to_merge_hours == 48.0

    repo = gold(spark, layout, "dim_repo")
    versions = repo.where(f"repo_id = {ACME}").orderBy("valid_from").collect()
    assert [v.repo_name for v in versions] == ["acme/app", "acme/app2"]
    assert versions[0].valid_to == d("01-25") and not versions[0].is_current
    assert versions[1].is_current and versions[0].repo_sk != versions[1].repo_sk
    beta_dim = one(repo, f"repo_id = {BETA}")
    assert (beta_dim.primary_language, beta_dim.language_source) == ("Rust", "fork_payload")

    trend = one(
        gold(spark, layout, "mart_trending_repos"),
        f"repo_id = {BETA} AND as_of_date = DATE'2026-02-20'",
    )
    # Feb 14..20 = 7 + 5 extra; Feb 7..13 = 7
    assert (trend.stars_7d, trend.stars_prev_7d, trend.velocity) == (12, 7, 5)
    assert gold(spark, layout, "mart_trending_repos").agg({"as_of_date": "min"}).first()[0] == date(
        2026, 2, 4
    )  # first day with 34 days of history (Jan 1 + 34)

    bus = one(
        gold(spark, layout, "mart_bus_factor"),
        f"repo_id = {ACME} AND as_of_date = DATE'2026-02-28'",
    )
    # human pushes: alice 5, bob 1, carol 1 (dave is a bot); merged PR authors: bob #1, carol #2
    # -> alice 5, bob 2, carol 2 = 9; alice alone covers >= 4.5
    assert (bus.contributions, bus.human_contributors, bus.bus_factor) == (9, 3, 1)
    assert bus.top_contributor_share == round(5 / 9, 4)

    cohorts = gold(spark, layout, "mart_contributor_cohorts").where("scope = 'global'")
    jan = one(cohorts, "cohort_month = DATE'2026-01-01' AND months_since_first = 1")
    # January contributors: alice, bob, carol (dave is a bot); in February alice and carol again
    assert (jan.cohort_size, jan.retained, jan.rate) == (3, 2, 0.6667)

    shares = gold(spark, layout, "mart_language_trends").groupBy("week").sum("share").collect()
    assert all(abs(s[1] - 1.0) < 1e-5 for s in shares)
    bot = (
        gold(spark, layout, "mart_bot_share")
        .where("scope = 'global'")
        .agg({"bot_events": "sum"})
        .first()
    )
    assert bot is not None and bot[0] == 4  # 2 ci[bot] pushes + dave's pushes on Jan 5 and Feb 3
    ttm = gold(spark, layout, "mart_pr_time_to_merge").where("scope = 'repo'")
    assert one(ttm, f"repo_id = {ACME} AND week = DATE'2026-01-05'").n_merged == 2


def test_short_load_inside_a_long_window(spark: SparkSession) -> None:
    """Three loaded days in a two-month window: no baseline, and no dates after the last event."""
    from gha_lakehouse.gold.marts import mart_trending_repos, observed_dates

    first = date(2026, 1, 1)
    dates = spark.createDataFrame([(first + timedelta(days=i),) for i in range(59)], "date DATE")
    loaded = [date(2026, 2, 10) + timedelta(days=i) for i in range(3)]
    daily = spark.createDataFrame(
        [(BETA, day, 30) for day in loaded], "repo_id BIGINT, event_date DATE, stars BIGINT"
    )
    seen = observed_dates(dates, daily)
    assert sorted(r.date for r in seen.collect()) == loaded
    assert mart_trending_repos(daily, seen, CFG).count() == 0
    # the uncut calendar reports "growth" from zero, on days with no data as well
    assert mart_trending_repos(daily, dates, CFG).count() > 0


GOLD_TABLES = (
    "dim_date",
    "dim_event_type",
    "dim_actor",
    "dim_repo",
    "fct_repo_daily_activity",
    "fct_pull_request",
    "fct_contributor_monthly",
    "mart_trending_repos",
    "mart_pr_time_to_merge",
    "mart_language_trends",
    "mart_bot_share",
    "mart_contributor_cohorts",
    "mart_bus_factor",
)


def test_incremental_equals_full_rebuild(spark: SparkSession, layout: Layout) -> None:
    from gha_lakehouse.gold.job import GoldTarget, build_full, run_gold

    write_silver(spark, layout, batch_one())
    assert run_gold(spark, layout, CFG) == "full"  # no checkpoints yet
    early = one(
        gold(spark, layout, "fct_repo_daily_activity"),
        f"repo_id = {ACME} AND event_date = DATE'2026-01-05'",
    )
    assert (early.bot_events, early.unique_human_actors) == (2, 3)  # dave still human

    write_silver(spark, layout, batch_two())
    assert run_gold(spark, layout, CFG) == "incremental"
    late = one(
        gold(spark, layout, "fct_repo_daily_activity"),
        f"repo_id = {ACME} AND event_date = DATE'2026-01-05'",
    )
    assert (late.bot_events, late.unique_human_actors) == (3, 2)  # flip recomputed an old date

    build_full(spark, layout, CFG, GoldTarget(layout, schema="gold_full"))
    for name in GOLD_TABLES:
        inc, full = gold(spark, layout, name), gold(spark, layout, name, "gold_full")
        assert inc.exceptAll(full).count() == 0, name
        assert full.exceptAll(inc).count() == 0, name

    assert run_gold(spark, layout, CFG) == "noop"  # nothing changed in silver


def test_new_bot_rule_reaches_gold_without_reprocessing(
    spark: SparkSession, layout: Layout
) -> None:
    """Actors loaded under older rules are flagged in place; incremental gold follows the flip."""
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.silver.job import reclassify_actors

    write_silver(spark, layout, batch_one())
    run_gold(spark, layout, CFG)
    bots = "sum(bot_events)"
    before = gold(spark, layout, "fct_repo_daily_activity").selectExpr(bots).first()[0]
    assert reclassify_actors(spark, layout) == 0  # nothing to change: no commit, gold is a no-op
    assert run_gold(spark, layout, CFG) == "noop"

    actors = f"delta.`{layout.table('silver', 'actors')}`"
    human = spark.sql(f"SELECT actor_id FROM {actors} WHERE NOT is_bot LIMIT 1").first()[0]
    spark.sql(f"UPDATE {actors} SET login = 'acme-ci' WHERE actor_id = {human}")
    assert reclassify_actors(spark, layout) == 1
    assert run_gold(spark, layout, CFG) == "incremental"
    after = gold(spark, layout, "fct_repo_daily_activity").selectExpr(bots).first()[0]
    assert after > before


def test_unreadable_changes_fall_back_to_full(
    spark: SparkSession, layout: Layout, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gha_lakehouse.gold import job
    from gha_lakehouse.gold.cdf import ChangesUnavailableError

    write_silver(spark, layout, batch_one())
    job.run_gold(spark, layout, CFG)
    write_silver(spark, layout, batch_two())

    def boom(*_: object) -> None:
        raise ChangesUnavailableError("vacuumed")

    monkeypatch.setattr(job, "read_changes", boom)
    assert job.run_gold(spark, layout, CFG) == "full"
    r = one(
        gold(spark, layout, "fct_repo_daily_activity"),
        f"repo_id = {ACME} AND event_date = DATE'2026-01-05'",
    )
    assert r.bot_events == 3


def test_delete_and_restore_on_a_typed_table_reach_gold(
    spark: SparkSession, layout: Layout
) -> None:
    """A change confined to silver.watch_events (no events_core change) is recomputed too."""
    from gha_lakehouse.gold.job import GoldTarget, build_full, run_gold

    write_silver(spark, layout, batch_one())
    run_gold(spark, layout, CFG)
    watch = f"delta.`{layout.table('silver', 'watch_events')}`"
    stars_before = gold(spark, layout, "fct_repo_daily_activity").agg({"stars": "sum"}).first()[0]
    assert stars_before > 0
    version = spark.sql(f"DESCRIBE HISTORY {watch} LIMIT 1").first().version

    spark.sql(f"DELETE FROM {watch}")
    assert run_gold(spark, layout, CFG) == "incremental"
    stars = gold(spark, layout, "fct_repo_daily_activity").agg({"stars": "sum"}).first()[0]
    assert stars == 0

    spark.sql(f"RESTORE TABLE {watch} TO VERSION AS OF {version}")
    assert run_gold(spark, layout, CFG) == "incremental"
    build_full(spark, layout, CFG, GoldTarget(layout, schema="gold_full"))
    for name in GOLD_TABLES:
        inc, full = gold(spark, layout, name), gold(spark, layout, name, "gold_full")
        assert inc.exceptAll(full).count() == 0, name
        assert full.exceptAll(inc).count() == 0, name


def test_gold_on_real_fixture_hours(spark: SparkSession, tmp_path: Path) -> None:
    """End to end on the anonymised real hours: totals in gold reconcile with silver."""
    from gha_lakehouse.bronze.job import run_bronze
    from gha_lakehouse.gold.job import run_gold
    from gha_lakehouse.silver.job import process_silver_batch
    from tests.integration.test_bronze_silver import POST, PRE, land

    raw = tmp_path / "landing" / "raw"
    land(raw, "2026-01-14-15", POST)
    land(raw, "2025-07-16-15", PRE)
    lay = Layout.local(str(tmp_path / "lake"))
    run_bronze(spark, lay, str(raw))
    bronze = spark.read.format("delta").load(lay.table("bronze", "gha_events"))
    process_silver_batch(spark, bronze, lay, batch_id=0)
    run_gold(spark, lay, MartConfig("2025-07-01", "2026-02-01"), mode="full")

    core = spark.read.format("delta").load(lay.table("silver", "events_core"))
    daily = gold(spark, lay, "fct_repo_daily_activity")
    total = daily.agg({"events": "sum"}).first()
    assert total is not None and total[0] == core.count()
    prs = spark.read.format("delta").load(lay.table("silver", "pull_request_events"))
    assert gold(spark, lay, "fct_pull_request").count() == (
        prs.select("repo_id", "pr_number").distinct().count()
    )
    assert gold(spark, lay, "dim_date").count() == 215  # 2025-07-01 .. 2026-01-31
