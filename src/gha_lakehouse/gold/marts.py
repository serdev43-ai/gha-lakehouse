"""Gold marts for Q1-Q7 (pure DataFrame -> DataFrame, full refresh from gold facts).

Marts are small aggregates over facts, so they are recomputed on every gold run; the incremental
work happens at the fact level (gold/cdf.py).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, GroupedData


@dataclass(frozen=True)
class MartConfig:
    window_start: str  # YYYY-MM-DD, inclusive
    window_end: str  # YYYY-MM-DD, exclusive
    sample_pct: int = 100
    trending_min_stars_7d: int = 20
    bus_factor_window_days: int = 90
    bus_factor_min_contributions: int = 10
    cohort_top_repos: int = 20


def _day_num(col: str) -> Column:
    from pyspark.sql import functions as F

    return F.datediff(F.col(col), F.to_date(F.lit("1970-01-01")))


def observed_dates(dates: DataFrame, daily: DataFrame) -> DataFrame:
    """The calendar cut to [first, last] day that has data.

    The configured window can start before the first loaded day and end after the last one. Marts
    with an as_of_date must not count those days as history or report on days nobody has seen.
    """
    from pyspark.sql import functions as F

    seen = daily.agg(F.min("event_date").alias("lo"), F.max("event_date").alias("hi"))
    return (
        dates.crossJoin(F.broadcast(seen))
        .where((F.col("date") >= F.col("lo")) & (F.col("date") <= F.col("hi")))
        .drop("lo", "hi")
    )


def mart_trending_repos(daily: DataFrame, dates: DataFrame, cfg: MartConfig) -> DataFrame:
    """Grain: repo_id x as_of_date. Q1.

    stars_7d = stars in [d-6, d]; stars_prev_7d = [d-13, d-7]; velocity = difference;
    growth = (stars_7d + 1) / (stars_prev_7d + 1); z-score of the last 7-day mean against the
    mean/std of daily stars over the 28 days before that week ([d-34, d-7]).
    Only as_of_dates with 34 days of history are emitted (no partial baselines); `dates` must be
    cut with observed_dates() first.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # a repo below the threshold over the whole window can never reach it in 7 days
    starred = (
        daily.groupBy("repo_id")
        .agg(F.sum("stars").alias("total"))
        .where(F.col("total") >= cfg.trending_min_stars_7d)
        .select("repo_id")
    )
    grid = starred.crossJoin(dates.select(F.col("date").alias("event_date")))
    s = (
        grid.join(daily.select("repo_id", "event_date", "stars"), ["repo_id", "event_date"], "left")
        .fillna(0, ["stars"])
        .withColumn("dn", _day_num("event_date"))
    )
    w = Window.partitionBy("repo_id").orderBy("dn")
    s = s.select(
        "repo_id",
        F.col("event_date").alias("as_of_date"),
        F.sum("stars").over(w.rangeBetween(-6, 0)).alias("stars_7d"),
        F.sum("stars").over(w.rangeBetween(-13, -7)).alias("stars_prev_7d"),
        F.avg("stars").over(w.rangeBetween(-34, -7)).alias("base_mean"),
        F.stddev_pop("stars").over(w.rangeBetween(-34, -7)).alias("base_std"),
        F.min("dn").over(Window.partitionBy("repo_id")).alias("first_dn"),
        F.col("dn"),
    ).where(F.col("dn") - F.col("first_dn") >= 34)
    scored = s.where(F.col("stars_7d") >= cfg.trending_min_stars_7d).select(
        "repo_id",
        "as_of_date",
        F.col("stars_7d").cast("bigint").alias("stars_7d"),
        F.col("stars_prev_7d").cast("bigint").alias("stars_prev_7d"),
        (F.col("stars_7d") - F.col("stars_prev_7d")).cast("bigint").alias("velocity"),
        F.round((F.col("stars_7d") + 1) / (F.col("stars_prev_7d") + 1), 4).alias("growth_ratio"),
        F.round(
            F.when(
                F.col("base_std") > 0,
                (F.col("stars_7d") / 7 - F.col("base_mean")) / F.col("base_std"),
            ),
            4,
        ).alias("z_score"),
    )
    rank_w = Window.partitionBy("as_of_date").orderBy(F.col("velocity").desc(), "repo_id")
    return scored.withColumn("rank", F.row_number().over(rank_w))


def mart_pr_time_to_merge(prs: DataFrame, repos: DataFrame) -> DataFrame:
    """Grain: scope ('repo' | 'language') x key x week. Q3. Excludes left-censored PRs."""
    from pyspark.sql import functions as F

    merged = prs.where("is_merged AND NOT is_left_censored AND time_to_merge_hours IS NOT NULL")
    merged = merged.join(
        repos.where("is_current").select("repo_id", "primary_language"), "repo_id", "left"
    ).withColumn("week", F.date_trunc("week", "merged_at").cast("date"))

    def agg(df: GroupedData) -> DataFrame:
        return df.agg(
            F.count("*").alias("n_merged"),
            F.percentile_approx("time_to_merge_hours", 0.5, 10000).alias("median_hours"),
            F.percentile_approx("time_to_merge_hours", 0.9, 10000).alias("p90_hours"),
        )

    by_repo = agg(merged.groupBy("repo_id", "week")).select(
        F.lit("repo").alias("scope"),
        "repo_id",
        F.lit(None).cast("string").alias("language"),
        "week",
        "n_merged",
        "median_hours",
        "p90_hours",
    )
    by_lang = agg(
        merged.withColumn("language", F.coalesce("primary_language", F.lit("unknown"))).groupBy(
            "language", "week"
        )
    ).select(
        F.lit("language").alias("scope"),
        F.lit(None).cast("bigint").alias("repo_id"),
        "language",
        "week",
        "n_merged",
        "median_hours",
        "p90_hours",
    )
    return by_repo.unionByName(by_lang)


def mart_language_trends(daily: DataFrame, repos: DataFrame, cfg: MartConfig) -> DataFrame:
    """Grain: language x week. Q5. Human events; scaled totals undo the repo-hash sample."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    weekly = (
        daily.join(
            repos.where("is_current").select("repo_id", "primary_language"), "repo_id", "left"
        )
        .withColumn("language", F.coalesce("primary_language", F.lit("unknown")))
        .withColumn("week", F.date_trunc("week", "event_date").cast("date"))
        .groupBy("language", "week")
        .agg(F.sum("human_events").alias("events"), F.countDistinct("repo_id").alias("repos"))
    )
    total = Window.partitionBy("week")
    prev = Window.partitionBy("language").orderBy("week")
    share = F.col("events") / F.sum("events").over(total)
    return weekly.select(
        "language",
        "week",
        "events",
        (F.col("events") * F.lit(100.0 / cfg.sample_pct)).cast("bigint").alias("events_scaled"),
        "repos",
        F.round(share, 6).alias("share"),
        F.round(share - F.lag(share).over(prev), 6).alias("share_wow_change"),
        F.lit(cfg.sample_pct).alias("sample_pct"),
    )


def mart_bot_share(daily: DataFrame, cfg: MartConfig) -> DataFrame:
    """Grain: scope ('repo' | 'global') x repo_id x week. Q7."""
    from pyspark.sql import functions as F

    wk = daily.withColumn("week", F.date_trunc("week", "event_date").cast("date"))
    cols = [F.sum("events").alias("events"), F.sum("bot_events").alias("bot_events")]
    per_repo = wk.groupBy("repo_id", "week").agg(*cols).withColumn("scope", F.lit("repo"))
    glob = (
        wk.groupBy("week")
        .agg(*cols)
        .withColumn("repo_id", F.lit(None).cast("bigint"))
        .withColumn("scope", F.lit("global"))
    )
    return per_repo.unionByName(glob).select(
        "scope",
        "repo_id",
        "week",
        "events",
        "bot_events",
        F.round(F.col("bot_events") / F.col("events"), 6).alias("bot_share"),
        F.lit(cfg.sample_pct).alias("sample_pct"),
    )


def mart_contributor_cohorts(contrib: DataFrame, cfg: MartConfig) -> DataFrame:
    """Grain: scope ('global' | 'repo') x repo_id x cohort_month x months_since_first. Q4.

    Cohort = first month an actor contributed (globally, or to that repo) inside the window;
    retained in month k = any contribution in cohort_month + k. Left-truncated by the window start.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    def cohorts(df: DataFrame, keys: list[str]) -> DataFrame:
        w = Window.partitionBy(*keys, "actor_id")
        active = df.select(*keys, "actor_id", "month").distinct()
        active = active.withColumn("cohort_month", F.min("month").over(w)).withColumn(
            "k", F.months_between("month", "cohort_month").cast("int")
        )
        sizes = (
            active.where("k = 0")
            .groupBy(*keys, "cohort_month")
            .agg(F.countDistinct("actor_id").alias("cohort_size"))
        )
        retained = active.groupBy(*keys, "cohort_month", "k").agg(
            F.countDistinct("actor_id").alias("retained")
        )
        return retained.join(sizes, [*keys, "cohort_month"]).select(
            *keys,
            "cohort_month",
            F.col("k").alias("months_since_first"),
            "retained",
            "cohort_size",
            F.round(F.col("retained") / F.col("cohort_size"), 4).alias("rate"),
        )

    glob = cohorts(contrib, []).select(
        F.lit("global").alias("scope"), F.lit(None).cast("bigint").alias("repo_id"), "*"
    )
    top = (
        contrib.groupBy("repo_id")
        .agg(F.countDistinct("actor_id").alias("n"))
        .orderBy(F.col("n").desc(), "repo_id")
        .limit(cfg.cohort_top_repos)
        .select("repo_id")
    )
    per_repo = cohorts(contrib.join(top, "repo_id"), ["repo_id"]).select(
        F.lit("repo").alias("scope"), "*"
    )
    return glob.unionByName(per_repo)


def mart_bus_factor(
    activity: DataFrame, prs: DataFrame, dates: DataFrame, cfg: MartConfig
) -> DataFrame:
    """Grain: repo_id x as_of_date (week ends + last day with data). Q6.

    Contributions in the trailing window = pushes by the pusher + merged PRs by their author
    (humans only). bus_factor = smallest number of humans covering >= 50 % of them; only repos
    with >= bus_factor_min_contributions in the window.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pushes = activity.where("is_push AND NOT is_bot").select(
        "repo_id", "actor_id", F.col("event_date").alias("d")
    )
    bots = activity.where("is_bot").select(F.col("actor_id").alias("author_id")).distinct()
    merged = (
        prs.where("is_merged AND author_id IS NOT NULL")
        .join(bots, "author_id", "left_anti")
        .select("repo_id", F.col("author_id").alias("actor_id"), F.to_date("merged_at").alias("d"))
    )
    contribs = pushes.unionByName(merged)

    last = dates.agg(F.max("date").alias("last"))
    as_of = (
        dates.crossJoin(last)
        .where((F.dayofweek("date") == 1) | (F.col("date") == F.col("last")))
        .select(F.col("date").alias("as_of_date"))
    )
    span = cfg.bus_factor_window_days
    joined = contribs.crossJoin(as_of).where(
        (F.col("d") <= F.col("as_of_date")) & (F.col("d") > F.date_sub("as_of_date", span))
    )
    per_actor = joined.groupBy("repo_id", "as_of_date", "actor_id").agg(F.count("*").alias("c"))
    tot = Window.partitionBy("repo_id", "as_of_date")
    ordw = tot.orderBy(F.col("c").desc(), "actor_id").rowsBetween(Window.unboundedPreceding, 0)
    ranked = per_actor.select(
        "repo_id",
        "as_of_date",
        "c",
        F.sum("c").over(tot).alias("total"),
        F.sum("c").over(ordw).alias("cum"),
        F.row_number().over(tot.orderBy(F.col("c").desc(), "actor_id")).alias("k"),
        F.count("*").over(tot).alias("humans"),
    ).where(F.col("total") >= cfg.bus_factor_min_contributions)
    return ranked.groupBy("repo_id", "as_of_date").agg(
        F.min(F.when(F.col("cum") >= F.col("total") * 0.5, F.col("k"))).alias("bus_factor"),
        F.round(F.max(F.col("c") / F.col("total")), 4).alias("top_contributor_share"),
        F.first("total").alias("contributions"),
        F.first("humans").alias("human_contributors"),
    )
