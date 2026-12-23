"""Shared fixtures. The Spark session is local, Delta-enabled and reused for the whole run."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def _java_available() -> bool:
    # macOS ships a /usr/bin/java stub that fails without a JDK, so `which` is not enough.
    if shutil.which("java") is None:
        return False
    try:
        return (
            subprocess.run(
                ["java", "-version"], check=False, capture_output=True, timeout=20
            ).returncode
            == 0
        )
    except (OSError, subprocess.TimeoutExpired):
        return False


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    skip_live = pytest.mark.skip(reason="set RUN_LIVE=1 to hit real endpoints")
    skip_java = pytest.mark.skip(reason="Java 17 not available; run `make up && make test`")
    java = None
    for item in items:
        if "live" in item.keywords and os.environ.get("RUN_LIVE") != "1":
            item.add_marker(skip_live)
        if "integration" in item.keywords:
            java = _java_available() if java is None else java
            if not java:
                item.add_marker(skip_java)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse: Path = tmp_path_factory.mktemp("spark-warehouse")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("gha-lakehouse-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.ui.enabled", "false")
        # One JVM serves the whole suite: 1g ran out of memory, and the finished queries and
        # stages Spark keeps for its UI (even when it is disabled) only add to the heap.
        # A short Docker VM: GHA_SPARK_DRIVER_MEMORY=1g and one pytest run per file.
        .config("spark.driver.memory", os.environ.get("GHA_SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.ui.retainedExecutions", "5")
        .config("spark.ui.retainedJobs", "20")
        .config("spark.ui.retainedStages", "20")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()
