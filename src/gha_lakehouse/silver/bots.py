"""Versioned, rule-based bot detection. Each rule is a small pure function and is tested on its own.

Rules (BOT_RULES_VERSION = "v1"):
- `suffix_bot`: login ends with "[bot]" (GitHub Apps).
- `known_list`: login is in seeds/known_bots.csv (bots that run as ordinary user accounts).
- `rate_hourly`: an actor with more than `max_events_per_hour` events in any hour.
- `fanout_daily`: an actor active in more than `max_repos_per_day` repositories in one day.
The behaviour thresholds are configurable and documented in docs/data-model.md; a human false
positive (for example a busy release manager) is possible and is the reason `bot_reason` is stored.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from functools import lru_cache
from importlib import resources
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

BOT_RULES_VERSION = "v1"


@dataclass(frozen=True)
class BehaviourThresholds:
    max_events_per_hour: int = 500
    max_repos_per_day: int = 100


@lru_cache(maxsize=1)
def known_bot_logins() -> frozenset[str]:
    text = resources.files("gha_lakehouse.silver").joinpath("seeds/known_bots.csv").read_text()
    rows = csv.DictReader(line for line in text.splitlines() if not line.startswith("#"))
    return frozenset(r["login"].strip().lower() for r in rows if r["login"].strip())


def suffix_rule(login: str | None) -> bool:
    return bool(login) and login.lower().endswith("[bot]")  # type: ignore[union-attr]


def known_list_rule(login: str | None) -> bool:
    return bool(login) and login.lower() in known_bot_logins()  # type: ignore[union-attr]


def classify_login(login: str | None) -> tuple[bool, str | None]:
    """Python twin of `login_bot_reason` (used in tests and small tools)."""
    if suffix_rule(login):
        return True, "suffix_bot"
    if known_list_rule(login):
        return True, "known_list"
    return False, None


def login_bot_reason(login: Column) -> Column:
    """Spark expression: rule id for login-based rules, or NULL for no match."""
    from pyspark.sql import functions as F

    lower = F.lower(login)
    known = sorted(known_bot_logins())
    return (
        F.when(lower.endswith("[bot]"), F.lit("suffix_bot"))
        .when(lower.isin(known), F.lit("known_list"))
        .otherwise(F.lit(None).cast("string"))
    )


def behaviour_bot_reasons(events: DataFrame, t: BehaviourThresholds) -> DataFrame:
    """(actor_id, bot_reason) for actors over a behaviour threshold in `events` (events_core)."""
    from pyspark.sql import functions as F

    hourly = (
        events.groupBy("actor_id", F.date_trunc("hour", "created_at").alias("h"))
        .count()
        .where(F.col("count") > t.max_events_per_hour)
        .select("actor_id", F.lit("rate_hourly").alias("bot_reason"))
    )
    daily = (
        events.groupBy("actor_id", "event_date")
        .agg(F.countDistinct("repo_id").alias("repos"))
        .where(F.col("repos") > t.max_repos_per_day)
        .select("actor_id", F.lit("fanout_daily").alias("bot_reason"))
    )
    return (
        hourly.unionByName(daily).groupBy("actor_id").agg(F.min("bot_reason").alias("bot_reason"))
    )
