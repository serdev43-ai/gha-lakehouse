# Databricks notebook source
# MAGIC %md
# MAGIC # Failure drills on Databricks (Phase 8)
# MAGIC
# MAGIC The same drills as `scripts/failure_drill.py`, which runs them on the local lake (its real
# MAGIC output is in `docs/runbook.md`). Here every step is a statement against Unity Catalog, to be
# MAGIC run cell by cell on the **dev** target. Nothing in this notebook runs on its own: each drill
# MAGIC starts with a deliberate fault and you decide when to recover.
# MAGIC
# MAGIC `spark`, `dbutils` and `display` are notebook globals. Widgets: `catalog` (default `gha_dev`), `bad_run_start` (UTC time the bad gold run started,
# MAGIC from `ops.job_runs`), `table` (for Drill 5).

# COMMAND ----------

dbutils.widgets.text("catalog", "gha_dev")
dbutils.widgets.text("bad_run_start", "")
dbutils.widgets.text("table", "silver.watch_events")
catalog = dbutils.widgets.get("catalog")
assert catalog != "gha_prod", "drills run on dev only"
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drill 1: a bad deploy corrupts gold
# MAGIC 1. Deploy the deliberate bug to dev (a branch where `fct_repo_daily_activity` doubles
# MAGIC    `stars`), run `gha_daily_dev`. `dq_gold` fails on `gold_stars_vs_silver_watch_started`.
# MAGIC 2. Find the bad run and the last good version of every gold table, restore, fix, rerun.

# COMMAND ----------

display(spark.sql("""
  SELECT run_id, task, status, started_at, ended_at, rows_written, error
  FROM ops.job_runs WHERE task IN ('gold', 'dq_gold') ORDER BY started_at DESC LIMIT 6
"""))

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY gold.fct_repo_daily_activity LIMIT 5"))

# COMMAND ----------

bad_start = dbutils.widgets.get("bad_run_start")
assert bad_start, "set bad_run_start from ops.job_runs.started_at of the bad gold run"


def last_good(table: str) -> int | None:
    """Newest version committed before the bad run, if the bad run changed the table."""
    h = spark.sql(f"DESCRIBE HISTORY {table}")
    changed = h.where(f"timestamp >= TIMESTAMP'{bad_start}'").count() > 0
    before = h.where(f"timestamp < TIMESTAMP'{bad_start}'").agg({"version": "max"}).first()[0]
    return before if changed else None


good = last_good("gold.fct_repo_daily_activity")
display(spark.sql(f"""
  SELECT count(*) AS repo_days, sum(c.stars) AS stars_now, sum(o.stars) AS stars_good
  FROM gold.fct_repo_daily_activity c
  JOIN gold.fct_repo_daily_activity VERSION AS OF {good} o USING (repo_id, event_date)
  WHERE c.stars <> o.stars
"""))

# COMMAND ----------

# Restore every gold table the bad run changed, and the CDF checkpoint it advanced.
tables = [
    f"gold.{r.tableName}"
    for r in spark.sql("SHOW TABLES IN gold").collect()
    if not r.isTemporary
] + ["ops.cdf_checkpoints"]
for t in tables:
    v = last_good(t)
    if v is not None:
        spark.sql(f"RESTORE TABLE {t} TO VERSION AS OF {v}")
        print(f"RESTORE TABLE {t} TO VERSION AS OF {v}")
display(spark.table("ops.cdf_checkpoints"))

# COMMAND ----------

# MAGIC %md
# MAGIC Then: revert the bug, `make deploy-dev`, run `gha_daily_dev` (gold re-reads the silver changes
# MAGIC since the restored checkpoint), and run the equivalence check
# MAGIC `gha-task gold-check --catalog gha_dev --start ... --end ...` (0 differing rows). Record the
# MAGIC time from the failed `dq_gold` to the passing check in the runbook.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drill 2: a missing or late hour
# MAGIC Delete one hour's file and manifest marker in the dev Volume (or wait for an upstream 404),
# MAGIC run `ingest_check`, then `gha ingest hour <key> --target volume` and `gha_daily_dev`.

# COMMAND ----------

display(spark.sql(
    "SELECT hour, status, max(checked_at) AS last_checked FROM ops.ingest_gaps "
    "GROUP BY hour, status ORDER BY hour DESC LIMIT 48"
))

# COMMAND ----------

display(spark.sql("""
  SELECT version, timestamp, operation,
         operationMetrics.numTargetRowsInserted AS inserted,
         operationMetrics.numTargetRowsUpdated AS updated
  FROM (DESCRIBE HISTORY silver.events_core) ORDER BY version DESC LIMIT 5
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drill 3: schema drift
# MAGIC Upload a crafted hour file (a new top-level field, `payload.number` as a string) to the dev
# MAGIC Volume and run `gha_daily_dev`. Auto Loader runs with `schemaEvolutionMode = rescue`, so the
# MAGIC stream keeps going and the new field lands in `_rescued_data`.

# COMMAND ----------

display(spark.sql("""
  SELECT _source_hour, count(*) AS rows, count_if(_rescued_data IS NOT NULL) AS rescued,
         round(count_if(_rescued_data IS NOT NULL) / count(*), 4) AS rescued_rate
  FROM bronze.gha_events GROUP BY _source_hour ORDER BY _source_hour DESC LIMIT 6
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drill 4: quota exhausted mid-backfill
# MAGIC Start `gha_backfill_dev` for a range, cancel the run while silver is running (this is what a
# MAGIC quota stop does), start it again for the same range the next day. Then:

# COMMAND ----------

display(spark.sql("""
  SELECT count(*) AS rows, count(DISTINCT event_id) AS distinct_ids,
         count(*) - count(DISTINCT event_id) AS duplicates
  FROM silver.events_core
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drill 5: accidental DELETE on silver

# COMMAND ----------

target = dbutils.widgets.get("table")
before = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first().version
spark.sql(f"DELETE FROM {target} WHERE event_date = (SELECT max(event_date) FROM {target})")
lost = spark.sql(
    f"SELECT (SELECT count(*) FROM {target} VERSION AS OF {before}) - (SELECT count(*) FROM {target})"
).first()[0]
print(f"rows deleted since version {before}: {lost}")

# COMMAND ----------

spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {before}")
display(spark.sql(f"DESCRIBE HISTORY {target} LIMIT 3"))

# COMMAND ----------

# MAGIC %md
# MAGIC After the restore run `gha_daily_dev` and the equivalence check. If gold differs, run
# MAGIC `gha_backfill_dev` (full gold rebuild): see the runbook for why.
