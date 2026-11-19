"""Spark session factory. One place for every Spark setting, so experiments stay comparable."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from common.config import load_settings


def get_spark(
    app_name: str = "dq-observability",
    cores: int | None = None,
    driver_memory: str | None = None,
    shuffle_partitions: int | None = None,
) -> SparkSession:
    """Create (or reuse) a local-mode Spark session.

    Resolution order for each resource: function argument > environment variable > settings.yml.
    """
    cfg = load_settings()["spark"]
    cores = cores or int(os.getenv("SPARK_LOCAL_CORES", cfg["local_cores"]))
    driver_memory = driver_memory or os.getenv("SPARK_DRIVER_MEMORY", cfg["driver_memory"])
    shuffle_partitions = shuffle_partitions or cfg["shuffle_partitions"]

    spark = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        # Use UTC everywhere so timestamp handling does not depend on the machine.
        .config("spark.sql.session.timeZone", "UTC")
        # Spark 4 enables ANSI mode by default, which makes an invalid cast raise an error.
        # We want an invalid cast to return NULL so conformity rules can count it.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
