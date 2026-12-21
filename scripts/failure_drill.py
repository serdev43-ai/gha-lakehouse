"""Phase 8 failure drills on a throwaway local lake (data/drill). Outputs go to docs/runbook.md.

Run in the dev container, in this order (each drill builds on the state the previous one left):
  uv run python scripts/failure_drill.py setup              # hours 14-15 of 2026-01-14 landed
  uv run python scripts/failure_drill.py missing-hour       # Drill 2: hour 16 late, then ingested
  uv run python scripts/failure_drill.py bad-deploy         # Drill 1: stars doubled, RESTORE
  uv run python scripts/failure_drill.py resume             # Drill 4: backfill killed, resumed
  uv run python scripts/failure_drill.py accidental-delete  # Drill 5: DELETE on silver, RESTORE
  uv run python scripts/failure_drill.py schema-drift       # Drill 3: crafted hour with drift
(schema-drift runs last: it leaves the lake blocked by DQ on purpose.)

Source data: the 4 real hours in data/landing (2026-01-14-14..17, 5 % sample). Drill 2 and 4
download hours from GH Archive with `gha ingest` (same sample, deterministic).
"""

from __future__ import annotations

import gzip
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from gha_lakehouse.gold.marts import MartConfig
from gha_lakehouse.ops.layout import Layout

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ROOT = Path("data/drill").resolve()
LANDING = ROOT / "landing"
LAKE = ROOT / "lake"
SOURCE = Path("data/landing").resolve()
CFG = MartConfig("2025-12-01", "2026-03-01", sample_pct=5)
REFERENCE = datetime(2026, 1, 14, 23, 0)
ENV = {**os.environ, "GHA_LOCAL_LANDING_DIR": str(LANDING), "GHA_SAMPLE_RATE": "5"}


def say(msg: str = "") -> None:
    print(msg, flush=True)


def step(title: str) -> None:
    say(f"\n== {title}")


_SPARK: SparkSession | None = None


def spark() -> SparkSession:
    global _SPARK  # noqa: PLW0603 (one session per drill process)
    if _SPARK is None:
        from gha_lakehouse.ops.logging import configure_logging
        from gha_lakehouse.ops.spark import local_spark

        configure_logging("WARNING")  # the drill prints its own summary lines

        _SPARK = local_spark(warehouse=str(LAKE / "_warehouse"))
        _SPARK.sparkContext.setLogLevel("ERROR")
    return _SPARK


def layout() -> Layout:
    return Layout.local(str(LAKE))


def ref(schema: str, name: str) -> str:
    return f"delta.`{layout().table(schema, name)}`"


def table(schema: str, name: str) -> DataFrame:
    return spark().read.format("delta").load(layout().table(schema, name))


def sh(*args: str) -> str:
    """Run a CLI command, echo it and its output (stderr JSON logs filtered to the summary)."""
    say("$ " + " ".join(args))
    res = subprocess.run(args, env=ENV, capture_output=True, text=True, check=False)
    out = res.stdout.strip()
    for line in res.stderr.splitlines():
        if '"ingest.done"' in line or '"ingest.summary"' in line or '"ingest.skip' in line:
            d = json.loads(line)
            keep = ("event", "hour", "rows", "done", "skipped", "reason")
            say("  " + json.dumps({k: d[k] for k in keep if k in d}))
    if out:
        say("  " + out.replace("\n", "\n  "))
    if res.returncode:
        say(f"  (exit {res.returncode})")
    return out


def land_copy(hour: str) -> None:
    """The hour 'arrives': copy its sampled file and manifest from data/landing."""
    day = hour[:10]
    for rel in (f"raw/date={day}/{hour}.json.gz", f"_manifest/{hour}.json"):
        dst = LANDING / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(SOURCE / rel, dst)


def gaps(hours: list[str]) -> dict[str, str]:
    from gha_lakehouse.ingest.pipeline import status_table
    from gha_lakehouse.ingest.uploader import LocalSink

    status = status_table(LocalSink(LANDING), hours)
    say("gap report: " + json.dumps({h: s for h, s in status.items() if s != "done"} or "none"))
    return status


def counts() -> None:
    rows = {
        "bronze.gha_events": table("bronze", "gha_events").count(),
        "silver.events_core": table("silver", "events_core").count(),
        "silver.watch_events": table("silver", "watch_events").count(),
        "gold.fct_repo_daily_activity": table("gold", "fct_repo_daily_activity").count(),
    }
    stars = table("gold", "fct_repo_daily_activity").agg({"stars": "sum"}).first()
    say("counts: " + ", ".join(f"{k}={v}" for k, v in rows.items()) + f", gold stars={stars[0]}")


RUN_ID = f"drill-{int(time.time())}"


def run(task: str, fn: Callable[[], Any]) -> Any:
    """Run a layer the way a job task does (logged to ops.job_runs) and print its log row."""
    from gha_lakehouse.ops.run_log import TASK_SCHEMAS, tracked_task

    base = "dq" if task.startswith("dq_") else task
    try:
        with tracked_task(spark(), layout(), task, RUN_ID, TASK_SCHEMAS[base]):
            result = fn()
    finally:
        r = table("ops", "job_runs").orderBy("started_at", ascending=False).first()
        say(
            f"{task}: {r.status} in {r.duration_s:.1f}s, rows_written={r.rows_written}, "
            f"commits={r.commits}" + (f", error={r.error[:160]}" if r.error else "")
        )
    return result


def bronze() -> None:
    from gha_lakehouse.bronze.job import run_bronze

    run("bronze", lambda: run_bronze(spark(), layout(), str(LANDING / "raw")))


def silver(max_files: int | None = None) -> None:
    from gha_lakehouse.silver.job import run_silver

    run("silver", lambda: run_silver(spark(), layout(), max_files))


def gold(mode: str = "incremental") -> str:
    from gha_lakehouse.gold.job import run_gold

    path: str = run("gold", lambda: run_gold(spark(), layout(), CFG, mode=mode))
    say(f"gold path: {path}")
    return path


def dq(layer: str) -> bool:
    from gha_lakehouse.quality.runner import DQContext, DQGateError, run_layer

    ctx = DQContext(layout(), REFERENCE, str(LANDING), RUN_ID)
    try:
        results = run(f"dq_{layer}", lambda: run_layer(spark(), layer, ctx))
    except DQGateError as exc:
        for r in exc.failed:
            say(f"  BLOCKING {r.table} {r.check} observed={r.observed} {r.details}")
        return False
    for r in results:
        if r.status == "fail":
            say(f"  warn {r.table} {r.check} observed={r.observed} {r.details}")
    return True


def last_merge_metrics(schema: str, name: str) -> None:
    h = spark().sql(f"DESCRIBE HISTORY {ref(schema, name)} LIMIT 1").first()
    m = h.operationMetrics
    keys = (
        "numTargetRowsInserted",
        "numTargetRowsUpdated",
        "numTargetRowsDeleted",
        "numDeletedRows",
        "numOutputRows",
    )
    say(
        f"{schema}.{name} v{h.version} {h.operation}: "
        + ", ".join(f"{k}={m[k]}" for k in keys if k in m)
    )


def equivalence() -> int:
    from gha_lakehouse.gold.job import compare_with_full

    diffs = compare_with_full(spark(), layout(), CFG)
    bad = {k: v for k, v in diffs.items() if v != (0, 0)}
    total = sum(a + b for a, b in diffs.values())
    say(f"equivalence vs full rebuild: {len(diffs)} tables, differing rows = {total} {bad or ''}")
    return total


def uniqueness() -> None:
    core = table("silver", "events_core")
    n, d = core.count(), core.select("event_id").distinct().count()
    say(f"silver.events_core rows={n} distinct event_id={d} duplicates={n - d}")


# ------------------------------------------------------------------ drills


def setup() -> None:
    shutil.rmtree(ROOT, ignore_errors=True)
    for h in ("2026-01-14-14", "2026-01-14-15"):
        land_copy(h)
    step("initial load: hours 14-15")
    bronze()
    silver()
    gold()
    counts()


def missing_hour() -> None:
    hours = ["2026-01-14-14", "2026-01-14-15", "2026-01-14-16"]
    step("Drill 2: hour 16 is expected but missing (404 upstream / not yet published)")
    gaps(hours)
    counts()
    step("the hour is ingested later")
    sh("gha", "ingest", "hour", "2026-01-14-16", "--sample-pct", "5", "--target", "local")
    gaps(hours)
    step("bronze picks up only the new file")
    bronze()
    step("silver MERGE inserts only the new events")
    silver()
    last_merge_metrics("silver", "events_core")
    step("gold incremental recomputes only the affected date")
    gold()
    counts()
    step("rerun of the whole chain is a no-op")
    silver()
    gold()


def bad_deploy() -> None:
    from pyspark.sql import functions as F

    from gha_lakehouse.gold import facts

    step("Drill 1: new hour 17 lands, then a bad deploy runs gold")
    land_copy("2026-01-14-17")
    bronze()
    silver()
    good_fact = facts.fct_repo_daily_activity

    def buggy(activity: DataFrame) -> DataFrame:  # the 'deployed' bug: stars double-counted
        return good_fact(activity).withColumn("stars", F.col("stars") * 2)

    facts.fct_repo_daily_activity = buggy  # type: ignore[assignment]
    bad_start = datetime.now(UTC).replace(tzinfo=None)
    gold()
    counts()
    step("DQ on gold catches it")
    ok = dq("gold")
    t_detect = time.monotonic()
    say(f"dq gold passed: {ok}")

    step("recover 1: history of the fact and the last good version")
    fct = ref("gold", "fct_repo_daily_activity")
    for h in spark().sql(f"DESCRIBE HISTORY {fct} LIMIT 4").collect():
        say(f"  v{h.version} {h.timestamp:%H:%M:%S} {h.operation} {h.operationParameters}")
    bad = table("ops", "job_runs").where("task = 'gold'").orderBy("started_at").collect()[-1]
    say(f"bad gold run in ops.job_runs: run_id={bad.run_id} started_at={bad.started_at:%H:%M:%S}")

    def last_good(schema: str, name: str) -> int | None:
        rows = spark().sql(f"DESCRIBE HISTORY {ref(schema, name)}").collect()
        before = [r.version for r in rows if r.timestamp < bad_start]
        changed = any(r.timestamp >= bad_start for r in rows)
        return max(before) if changed and before else None

    good = last_good("gold", "fct_repo_daily_activity")
    say(f"last good version of gold.fct_repo_daily_activity: {good}")
    step("recover 2: compare with time travel")
    diff = (
        spark()
        .sql(
            f"SELECT count(*) AS repo_days, sum(c.stars) AS stars_now, sum(o.stars) AS stars_good "
            f"FROM {fct} c JOIN {fct} VERSION AS OF {good} o USING (repo_id, event_date) "
            f"WHERE c.stars <> o.stars"
        )
        .first()
    )
    say(
        f"rows with different stars: {diff.repo_days} "
        f"(now {diff.stars_now}, good {diff.stars_good})"
    )

    step("recover 3: RESTORE every gold table and the CDF checkpoint written by the bad run")
    targets = [("gold", p.name) for p in sorted((LAKE / "gold").iterdir())] + [
        ("ops", "cdf_checkpoints")
    ]
    for schema, name in targets:
        v = last_good(schema, name)
        if v is not None:
            spark().sql(f"RESTORE TABLE {ref(schema, name)} TO VERSION AS OF {v}")
            say(f"  RESTORE {schema}.{name} TO VERSION AS OF {v}")
    cp = table("ops", "cdf_checkpoints").collect()
    say("ops.cdf_checkpoints now: " + ", ".join(f"{r.source_table}={r.last_version}" for r in cp))

    step("recover 4: fix the code, rerun gold, verify")
    facts.fct_repo_daily_activity = good_fact  # type: ignore[assignment]
    gold()
    ok = dq("gold")
    say(f"dq gold passed: {ok}")
    total = equivalence()
    say(f"time to recover (detection -> verified): {time.monotonic() - t_detect:.0f} s")
    counts()
    if total or not ok:
        raise SystemExit(1)


def _craft_hour(hour: str, id_prefix: str, both_numbers: bool) -> None:
    """Copy 300 events of hour 17 into a new hour file with drift; new ids avoid collisions."""
    src = LANDING / "raw/date=2026-01-14/2026-01-14-17.json.gz"
    dst = LANDING / f"raw/date={hour[:10]}/{hour}.json.gz"
    lines, changed = [], 0
    with gzip.open(src, "rt") as f:
        for raw in f:
            e = json.loads(raw)
            e["id"] = id_prefix + e["id"]
            e["created_at"] = e["created_at"].replace("T17:", f"T{hour[-2:]}:")
            e["drill_new_field"] = {"added_by": "schema drift drill"}
            if e["type"] == "PullRequestEvent":
                p = e["payload"]
                p["number"] = f"#{p['number']}"  # BIGINT -> STRING
                if both_numbers:
                    p["pull_request"]["number"] = f"#{p['pull_request']['number']}"
                changed += 1
            lines.append(json.dumps(e))
            if len(lines) == 300:
                break
    with gzip.open(dst, "wt") as f:
        f.write("\n".join(lines) + "\n")
    marker = {"hour": hour, "status": "done", "lines_out": len(lines), "sample_pct": 5}
    (LANDING / "_manifest" / f"{hour}.json").write_text(json.dumps(marker))
    what = "payload.number and payload.pull_request.number" if both_numbers else "payload.number"
    say(
        f"wrote {dst.name}: {len(lines)} events, a new top-level field, {changed} PullRequestEvent "
        f"with {what} as a string"
    )


def _drift_round(hour: str) -> None:
    bronze()
    b = table("bronze", "gha_events").where(f"_source_hour = '{hour}'")
    say(
        f"bronze rows for {hour}: {b.count()}, column drill_new_field: "
        f"{'drill_new_field' in b.columns}, _rescued_data non-null: "
        f"{b.where('_rescued_data IS NOT NULL').count()}"
    )
    ok = dq("bronze")
    say(f"dq bronze passed: {ok}")
    silver()
    ids = table("silver", "events_core").where(f"_source_hour = '{hour}'").select("event_id")
    pr = table("silver", "pull_request_events").join(ids, "event_id", "left_semi")
    say(
        f"silver.pull_request_events for {hour}: {pr.count()}, pr_number NULL: "
        f"{pr.where('pr_number IS NULL').count()}"
    )
    ok = dq("silver")
    outcome = "the drift was absorbed" if ok else "the chain stops here, gold does not run"
    say(f"dq silver passed: {ok} -> {outcome}")


def schema_drift() -> None:
    step("Drill 3a: new top-level field, payload.number changes type")
    _craft_hour("2026-01-14-18", "9", both_numbers=False)
    _drift_round("2026-01-14-18")
    step("Drill 3b: the same, and pull_request.number changes type too")
    _craft_hour("2026-01-14-23", "8", both_numbers=True)
    _drift_round("2026-01-14-23")


def _stop_after_first_batch() -> None:
    """Silver in batches of one bronze file, stopped as soon as one batch has committed.

    Stands in for compute being shut down mid-run (quota): the stream is stopped from outside,
    the next run must resume from the checkpoint without losing or duplicating events.
    """
    from gha_lakehouse.silver.job import _batch_fn

    commits = LAKE / "_checkpoints" / "silver" / "commits"
    before = len(list(commits.iterdir())) if commits.exists() else 0
    q = (
        spark()
        .readStream.format("delta")
        .option("maxFilesPerTrigger", 1)
        .load(layout().table("bronze", "gha_events"))
        .writeStream.foreachBatch(_batch_fn(spark(), layout()))
        .option("checkpointLocation", layout().checkpoint("silver"))
        .trigger(availableNow=True)
        .start()
    )
    while q.isActive and len(list(commits.iterdir())) <= before:
        time.sleep(0.2)
    q.stop()
    done = len(list(commits.iterdir())) - before
    say(f"silver stopped from outside after {done} committed micro-batch(es) (quota exhausted)")


def resume() -> None:
    hours = [f"2026-01-14-{h}" for h in (19, 20, 21, 22)]
    step("Drill 4, day 1: backfill of hours 19-22 stops after two hours (quota)")
    sh(
        "gha",
        "ingest",
        "range",
        "--start",
        hours[0],
        "--end",
        "2026-01-14-21",
        "--sample-pct",
        "5",
        "--target",
        "local",
    )
    bronze()
    _stop_after_first_batch()
    gaps(hours)
    uniqueness()
    step("Drill 4, day 2: the same backfill is started again")
    sh(
        "gha",
        "ingest",
        "range",
        "--start",
        hours[0],
        "--end",
        "2026-01-14-23",
        "--sample-pct",
        "5",
        "--target",
        "local",
    )
    gaps(hours)
    bronze()
    silver()
    gold()
    uniqueness()
    lines = {
        h: json.loads((LANDING / "_manifest" / f"{h}.json").read_text())["lines_out"] for h in hours
    }
    per_hour = {
        r["_source_hour"]: r["count"]
        for r in table("bronze", "gha_events").groupBy("_source_hour").count().collect()
    }
    say(
        "manifest lines_out vs bronze rows: "
        + ", ".join(f"{h[-2:]}: {lines[h]}/{per_hour.get(h)}" for h in hours)
    )
    ok = dq("silver")
    say(f"dq silver passed: {ok}")


def accidental_delete() -> None:
    step("Drill 5: someone runs DELETE on silver.watch_events; the next daily run starts")
    w = ref("silver", "watch_events")
    before = spark().sql(f"DESCRIBE HISTORY {w} LIMIT 1").first().version
    spark().sql(f"DELETE FROM {w} WHERE event_date = DATE'2026-01-14'")
    last_merge_metrics("silver", "watch_events")
    silver()
    ok = dq("silver")
    say(f"dq silver passed: {ok}" + ("" if ok else " -> gold does not run"))
    step("detect with time travel and restore")
    lost = (
        spark()
        .sql(
            f"SELECT (SELECT count(*) FROM {w} VERSION AS OF {before}) - (SELECT count(*) FROM {w})"
        )
        .first()[0]
    )
    say(f"rows lost since version {before}: {lost}")
    spark().sql(f"RESTORE TABLE {w} TO VERSION AS OF {before}")
    h = spark().sql(f"DESCRIBE HISTORY {w} LIMIT 1").first()
    say(f"silver.watch_events v{h.version} {h.operation}: {dict(h.operationMetrics)}")
    ok = dq("silver")
    say(f"dq silver passed: {ok}")
    step("the CDF consumer reads across the DELETE and the RESTORE")
    gold()
    counts()
    total = equivalence()
    if total:
        step("incremental gold differs: full rebuild")
        gold("full")
        equivalence()


DRILLS = {
    "setup": setup,
    "missing-hour": missing_hour,
    "bad-deploy": bad_deploy,
    "schema-drift": schema_drift,
    "resume": resume,
    "accidental-delete": accidental_delete,
}


@contextmanager
def _timed(name: str) -> Iterator[None]:
    t0 = time.monotonic()
    say(f"# drill {name} at {datetime.now(UTC):%Y-%m-%d %H:%M} UTC")
    yield
    say(f"# drill {name} took {time.monotonic() - t0:.0f} s")


if __name__ == "__main__":
    name = sys.argv[1] if len(sys.argv) > 1 else ""
    if name not in DRILLS:
        raise SystemExit(f"usage: failure_drill.py {{{'|'.join(DRILLS)}}}")
    with _timed(name):
        DRILLS[name]()
