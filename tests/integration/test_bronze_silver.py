"""Bronze (local file source) and silver (parse, dedup, MERGE, bots, renames) on fixtures."""

from __future__ import annotations

import gzip
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import orjson
import pytest

from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.integration
FIXTURES = Path(__file__).parent.parent / "fixtures"
POST = FIXTURES / "post_trim_2026-01-14-15.jsonl"
PRE = FIXTURES / "pre_trim_2025-07-16-15.jsonl"


def land(raw: Path, hour: str, src: Path, extra: list[bytes] | None = None) -> None:
    day = hour.rsplit("-", 1)[0]
    target = raw / f"date={day}" / f"{hour}.json.gz"
    target.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(target, "wb") as fh:
        fh.write(src.read_bytes())
        for line in extra or []:
            fh.write(line + b"\n")


@pytest.fixture()
def lake(spark: SparkSession, tmp_path: Path) -> tuple[Layout, Path]:
    from gha_lakehouse.bronze.job import run_bronze

    raw = tmp_path / "landing" / "raw"
    land(raw, "2026-01-14-15", POST)
    land(raw, "2025-07-16-15", PRE)
    layout = Layout.local(str(tmp_path / "lake"))
    run_bronze(spark, layout, str(raw))
    return layout, raw


def read(spark: SparkSession, layout: Layout, schema: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(layout.table(schema, name))


def test_auto_loader_structs_are_cut_to_the_contract(spark: SparkSession) -> None:
    """Auto Loader infers avatar_url/url/... in alphabetical order; bronze keeps the contract."""
    from gha_lakehouse.bronze.autoloader import conform_structs, read_schema

    inferred = (
        "id string, type string, "
        "actor struct<avatar_url:string,display_login:string,id:bigint,login:string>, "
        "repo struct<id:bigint,name:string,url:string>, "
        "org struct<avatar_url:string,id:bigint,login:string>, "
        "payload string, public boolean, created_at string"
    )
    row = ("1", "WatchEvent", ("a", "d", 7, "l"), (9, "o/r", "u"), None, "{}", True, "t")
    out = conform_structs(spark.createDataFrame([row], inferred))
    assert out.dtypes == spark.createDataFrame([], read_schema()).dtypes
    got = out.first()
    assert got is not None
    assert (got.actor.id, got.actor.login, got.repo.name, got.org) == (7, "l", "o/r", None)


def test_bronze_rows_and_metadata(spark: SparkSession, lake: tuple[Layout, Path]) -> None:
    layout, _ = lake
    bronze = read(spark, layout, "bronze", "gha_events")
    lines = len(POST.read_bytes().splitlines()) + len(PRE.read_bytes().splitlines())
    assert bronze.count() == lines
    hours = {r._source_hour for r in bronze.select("_source_hour").distinct().collect()}
    assert hours == {"2026-01-14-15", "2025-07-16-15"}
    sample = bronze.where("type = 'PullRequestEvent'").select("payload").first()
    assert sample is not None and orjson.loads(sample.payload)["pull_request"]  # raw JSON text kept


def test_bronze_rerun_appends_nothing(spark: SparkSession, lake: tuple[Layout, Path]) -> None:
    from gha_lakehouse.bronze.job import run_bronze

    layout, raw = lake
    before = read(spark, layout, "bronze", "gha_events").count()
    run_bronze(spark, layout, str(raw))
    assert read(spark, layout, "bronze", "gha_events").count() == before


def run_silver_once(spark: SparkSession, layout: Layout) -> None:
    from gha_lakehouse.silver.job import process_silver_batch

    process_silver_batch(spark, read(spark, layout, "bronze", "gha_events"), layout, batch_id=0)


def test_silver_parse_dedup_and_idempotency(spark: SparkSession, lake: tuple[Layout, Path]) -> None:
    layout, _ = lake
    run_silver_once(spark, layout)
    bronze = read(spark, layout, "bronze", "gha_events")
    core = read(spark, layout, "silver", "events_core")
    # Each fixture repeats its first event once: dedup keeps one row per id.
    assert core.count() == bronze.select("id").distinct().count() == bronze.count() - 2

    prs = read(spark, layout, "silver", "pull_request_events")
    shapes = {
        (r.payload_shape, r.has_created)
        for r in prs.selectExpr("payload_shape", "pr_created_at IS NOT NULL AS has_created")
        .distinct()
        .collect()
    }
    assert shapes == {("full", True), ("trimmed", False)}
    assert prs.where("action = 'merged'").count() == 2  # only the post-trim era has this action
    pushes = read(spark, layout, "silver", "push_events")
    assert pushes.where("payload_shape = 'full' AND commit_count IS NOT NULL").count() > 0
    assert pushes.where("payload_shape = 'trimmed' AND commit_count IS NULL").count() > 0

    versions = {
        t: spark.sql(f"DESCRIBE HISTORY delta.`{layout.table('silver', t)}`").count()
        for t in ("events_core", "pull_request_events", "actors", "repo_names")
    }
    run_silver_once(spark, layout)  # replay the same batch
    assert read(spark, layout, "silver", "events_core").count() == core.count()
    for t, n in versions.items():
        # No-op MERGEs (no inserts, no updates) commit no new version (delta-spark 4.5.0).
        assert spark.sql(f"DESCRIBE HISTORY delta.`{layout.table('silver', t)}`").count() == n, t


def test_bots_and_cdf(spark: SparkSession, lake: tuple[Layout, Path]) -> None:
    layout, _ = lake
    run_silver_once(spark, layout)
    actors = read(spark, layout, "silver", "actors")
    bots = {r.login for r in actors.where("is_bot").collect()}
    assert "dependabot[bot]" in bots
    assert actors.where("NOT is_bot AND login LIKE '%[bot]'").count() == 0
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .load(layout.table("silver", "events_core"))
    )
    assert changes.where("_change_type = 'insert'").count() == (
        read(spark, layout, "silver", "events_core").count()
    )


def test_quarantine_and_rename(spark: SparkSession, tmp_path: Path) -> None:
    from gha_lakehouse.bronze.job import run_bronze

    raw = tmp_path / "landing" / "raw"
    base = {
        "type": "WatchEvent",
        "actor": {"id": 1, "login": "user-1"},
        "payload": {"action": "started"},
        "public": True,
        "created_at": "2026-01-14T15:00:00Z",
    }
    lines = [
        orjson.dumps({**base, "id": "1", "repo": {"id": 7, "name": "org-7/old"}}),
        orjson.dumps(
            {
                **base,
                "id": "2",
                "repo": {"id": 7, "name": "org-7/new"},
                "created_at": "2026-01-14T15:30:00Z",
            }
        ),
        orjson.dumps({**base, "id": "not-a-number", "repo": {"id": 8, "name": "org-8/x"}}),
    ]
    empty = tmp_path / "empty.jsonl"
    empty.write_bytes(b"")
    land(raw, "2026-01-14-15", empty, lines)
    layout = Layout.local(str(tmp_path / "lake"))
    run_bronze(spark, layout, str(raw))
    run_silver_once(spark, layout)
    names = read(spark, layout, "silver", "repo_names").where("repo_id = 7").count()
    assert names == 2
    q = read(spark, layout, "silver", "quarantine_events").collect()
    assert [r._quarantine_reason for r in q] == ["event_id_not_castable"]


def teardown_module() -> None:
    shutil.rmtree("spark-warehouse", ignore_errors=True)


def test_streaming_silver_job_end_to_end(spark: SparkSession, lake: tuple[Layout, Path]) -> None:
    from gha_lakehouse.silver.job import run_silver

    layout, _ = lake
    run_silver(spark, layout)
    batches = read(spark, layout, "ops", "silver_batches")
    assert batches.count() == 1
    core_n = read(spark, layout, "silver", "events_core").count()
    assert core_n == read(spark, layout, "bronze", "gha_events").select("id").distinct().count()
    run_silver(spark, layout)  # checkpoint: nothing new -> no batch
    assert read(spark, layout, "ops", "silver_batches").count() == 1
