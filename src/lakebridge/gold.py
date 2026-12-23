"""Gold layer: business tables defined as SQL in config/gold/*.yaml, built from silver tables."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import runner
from .bronze import _write, table_exists
from .config import AppConfig, GoldSpec
from .spark_session import FORMAT


def build_gold(spark: SparkSession, cfg: AppConfig, spec: GoldSpec, batch_id: str) -> dict:
    # Each silver table the SQL needs becomes a view with the table's name
    views = []
    try:
        for table in spec.depends_on:
            path = cfg.lake.path("silver", table)
            if not table_exists(spark, path):
                raise RuntimeError(f"the silver table for {table} does not exist (run silver first)")
            spark.read.format(FORMAT).load(path).createOrReplaceTempView(table)
            views.append(table)

        result = (spark.sql(spec.sql)
                  .withColumn("_gold_batch_id", F.lit(batch_id))
                  .withColumn("_gold_processed_at", F.current_timestamp()))
        rows = result.count()
        path = cfg.lake.path("gold", spec.name)
        _write(result, path, "overwrite", [])
    finally:
        for view in views:
            spark.catalog.dropTempView(view)

    on_disk = spark.read.format(FORMAT).load(path).count()
    if on_disk != rows:
        raise RuntimeError(f"write check failed: expected {rows:,} rows, found {on_disk:,}")
    return {"rows_read": rows, "rows_written": rows}


def run_gold(cfg: AppConfig, gold_specs: dict[str, GoldSpec], only: list[str] | None = None,
             batch_id: str | None = None, spark: SparkSession | None = None) -> list[dict]:
    unknown = [t for t in (only or []) if t not in gold_specs]
    if unknown:
        raise ValueError(f"unknown gold table(s): {', '.join(unknown)}. Known: {', '.join(gold_specs)}")
    jobs = {name: "sql" for name in (only or gold_specs)}
    return runner.run_layer(cfg, "gold", jobs,
                            lambda sp, conn, name, batch: build_gold(sp, cfg, gold_specs[name], batch),
                            batch_id, spark)
