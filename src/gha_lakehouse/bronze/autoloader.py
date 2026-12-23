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

# Hints for Auto Loader: keep ids/timestamps as text in bronze and the polymorphic payload raw, and
# make sure every contracted field exists even when the sampled files lack it (e.g. no org event).
SCHEMA_HINTS = (
    "id STRING, type STRING, payload STRING, public BOOLEAN, created_at STRING, "
    "actor.id BIGINT, actor.login STRING, actor.display_login STRING, "
    "repo.id BIGINT, repo.name STRING, org.id BIGINT, org.login STRING"
)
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


def conform_structs(df: DataFrame) -> DataFrame:
    """Pure: cut actor/repo/org to the fields of `read_schema`, in its order.

    Auto Loader infers every nested field (avatar_url, gravatar_id, url). Struct hints would push
    those into `_rescued_data` on every row, so they are inferred and dropped here instead.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    for f in read_schema().fields:
        if isinstance(f.dataType, StructType):
            fields = [F.col(f.name)[n.name].cast(n.dataType).alias(n.name) for n in f.dataType]
            df = df.withColumn(f.name, F.when(F.col(f.name).isNotNull(), F.struct(*fields)))
    return df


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
    """Databricks Auto Loader reader (verified on Free Edition, 2026-12-23)."""
    stream = (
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
    return conform_structs(stream)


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
