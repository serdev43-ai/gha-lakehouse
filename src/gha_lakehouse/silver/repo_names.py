"""silver.repo_names and silver.actors: small dimensions maintained by MERGE.

Both updates are conditional (only when something changes), so replaying a batch updates 0 rows.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def repo_names_batch(core: DataFrame) -> DataFrame:
    """Grain (repo_id, repo_name): first_seen / last_seen within the batch."""
    from pyspark.sql import functions as F

    return core.groupBy("repo_id", "repo_name").agg(
        F.min("created_at").alias("first_seen"), F.max("created_at").alias("last_seen")
    )


REPO_NAMES_UPDATE = {
    "first_seen": "least(t.first_seen, s.first_seen)",
    "last_seen": "greatest(t.last_seen, s.last_seen)",
}
REPO_NAMES_CONDITION = "s.first_seen < t.first_seen OR s.last_seen > t.last_seen"


def actors_batch(core: DataFrame, behaviour: DataFrame) -> DataFrame:
    """Grain actor_id: latest login, first/last seen, sticky bot flag and the rule that fired.

    `behaviour` is (actor_id, bot_reason) from bots.behaviour_bot_reasons on the same batch.
    """
    from pyspark.sql import functions as F

    per_actor = core.groupBy("actor_id").agg(
        F.max_by("actor_login", "created_at").alias("login"),
        F.min("created_at").alias("first_seen"),
        F.max("created_at").alias("last_seen"),
        F.min("bot_reason").alias("login_reason"),
    )
    return per_actor.join(
        behaviour.withColumnRenamed("bot_reason", "behaviour_reason"), "actor_id", "left"
    ).select(
        "actor_id",
        "login",
        "first_seen",
        "last_seen",
        F.coalesce("login_reason", "behaviour_reason").isNotNull().alias("is_bot"),
        F.coalesce("login_reason", "behaviour_reason").alias("bot_reason"),
    )


ACTORS_UPDATE = {
    "login": "CASE WHEN s.last_seen >= t.last_seen THEN s.login ELSE t.login END",
    "first_seen": "least(t.first_seen, s.first_seen)",
    "last_seen": "greatest(t.last_seen, s.last_seen)",
    "is_bot": "t.is_bot OR s.is_bot",
    "bot_reason": "coalesce(t.bot_reason, s.bot_reason)",
}
ACTORS_CONDITION = (
    "s.first_seen < t.first_seen OR s.last_seen > t.last_seen OR (s.is_bot AND NOT t.is_bot)"
)
