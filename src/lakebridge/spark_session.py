"""The Spark session used by every job (local mode, with Delta Lake and the PostgreSQL driver)."""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

from .config import AppConfig

JDBC_JAR = os.environ.get("LB_JDBC_JAR", "/opt/spark-extra/postgresql.jar")
IVY_DIR = os.environ.get("LB_IVY_DIR", "/opt/ivy")

# "parquet" exists only as a test hook, for machines that cannot download the Delta jars.
FORMAT = os.environ.get("LB_LAKE_FORMAT", "delta")


def get_spark(cfg: AppConfig, app_name: str = "lakebridge") -> SparkSession:
    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", cfg.spark.driver_memory)
        .config("spark.sql.shuffle.partitions", str(cfg.spark.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.ivy", IVY_DIR)
    )
    if Path(JDBC_JAR).exists():
        builder = builder.config("spark.jars", JDBC_JAR).config("spark.driver.extraClassPath", JDBC_JAR)
    if FORMAT == "delta":
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
