"""Bronze: landing hour files -> append-only `bronze.gha_events` (one row per raw JSON line).

Top-level GH Archive fields are typed; `payload` stays the raw JSON text, because its shape
depends on the event type and on the year (October 2025 payload trimming). Typing happens in silver.

- On Databricks the reader is Auto Loader (`cloudFiles`) with schema hints and `_rescued_data`.
- Locally (tests, `make local-demo`) it is Spark's plain JSON file source with the same explicit
  schema. `_rescued_data` is then always NULL: rescue is an Auto Loader feature.
  Everything after the reader (`with_ingest_metadata`) is shared and unit-tested.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery
    from pyspark.sql.types import StructType

# Hints for Auto Loader: keep ids/timestamps as text in bronze and the polymorphic payload raw.
SCHEMA_HINTS = "id STRING, payload STRING, created_at STRING"
HOUR_FROM_PATH = r"(\d{4}-\d{2}-\d{2}-\d{1,2})\.json\.gz$"

BRONZE_COLUMNS = [
    "id",
    "type",
    "actor",
    "repo",
    "org",
    "payload",
    "public",
    "created_at",
    "_rescued_data",
    "_source_file",
    "_file_modification_time",
    "_source_hour",
    "_ingested_at",
]


def read_schema() -> StructType:
    """Explicit top-level schema; a field declared STRING keeps its raw JSON text."""
    from pyspark.sql.types import (
        BooleanType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    actor = StructType(
        [
            StructField("id", LongType()),
            StructField("login", StringType()),
            StructField("display_login", StringType()),
        ]
    )
    repo = StructType([StructField("id", LongType()), StructField("name", StringType())])
    org = StructType([StructField("id", LongType()), StructField("login", StringType())])
    return StructType(
        [
            StructField("id", StringType()),
            StructField("type", StringType()),
            StructField("actor", actor),
            StructField("repo", repo),
            StructField("org", org),
            StructField("payload", StringType()),
            StructField("public", BooleanType()),
            StructField("created_at", StringType()),
        ]
    )


def with_ingest_metadata(df: DataFrame) -> DataFrame:
    """Pure: add lineage columns from the file `_metadata` column and select bronze columns."""
    from pyspark.sql import functions as F

    if "_rescued_data" not in df.columns:
        df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
    return df.select(
        *[c for c in BRONZE_COLUMNS[:9]],
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modification_time"),
        F.regexp_extract(F.col("_metadata.file_path"), HOUR_FROM_PATH, 1).alias("_source_hour"),
        F.current_timestamp().alias("_ingested_at"),
    )


def read_local_stream(spark: SparkSession, raw_dir: str) -> DataFrame:
    """Local twin of Auto Loader: streaming JSON source over landing raw/ (gzip is transparent)."""
    return (
        spark.readStream.format("json")
        .schema(read_schema())
        .option("recursiveFileLookup", "true")  # raw/date=... is not a partition column here
        .option("pathGlobFilter", "*.json.gz")
        .option("maxFilesPerTrigger", 24)
        .load(raw_dir)
        .select("*", "_metadata")
    )


def read_autoloader_stream(spark: SparkSession, raw_dir: str, schema_location: str) -> DataFrame:
    """Databricks Auto Loader reader (Phase 3, verified on Free Edition before use)."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", SCHEMA_HINTS)
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", "*.json.gz")
        .load(raw_dir)
        .select("*", "_metadata")
    )


def write_bronze_available_now(
    df: DataFrame, *, checkpoint: str, table: str | None = None, path: str | None = None
) -> StreamingQuery:
    """Append everything new, then stop (never an always-on stream: protects the daily quota)."""
    writer = (
        with_ingest_metadata(df)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
    )
    if table:
        return writer.toTable(table)
    if path:
        return writer.start(path)
    raise ValueError("give table or path")
