"""Runs once while the image is built: starts Spark with Delta Lake so the jars are cached."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[1]")
    .appName("warm-up")
    .config("spark.jars.ivy", os.environ.get("LB_IVY_DIR", "/opt/ivy"))
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.ui.enabled", "false")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.range(3).write.format("delta").mode("overwrite").save("/tmp/warm_up_table")
print("Delta warm-up OK, rows:", spark.read.format("delta").load("/tmp/warm_up_table").count())
spark.stop()
