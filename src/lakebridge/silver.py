"""Silver layer: cleaned, deduplicated data. Rows that break a rule go to quarantine instead of being lost.

For every table, silver is rebuilt from the whole bronze table:
    1. keep the latest version of each key (dedupe_by, newest order_by wins)
    2. trim text columns (silver.trim_strings)
    3. check every rule (silver.rules); rows that fail at least one are quarantined with the rule names
Nothing is dropped silently:  bronze rows = silver rows + quarantined rows + duplicates removed.
"""
from __future__ import annotations

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from . import runner
from .bronze import AUDIT_COLUMNS, _write, table_exists
from .config import AppConfig, TableSpec
from .spark_session import FORMAT


def dedupe_latest(df: DataFrame, keys: list[str], order_by: str) -> DataFrame:
    """Keep one row per key: the one with the newest order_by value (ties broken deterministically)."""
    ordering = [F.col(order_by).desc()]
    for tie_breaker in ("_batch_id", "_row_hash"):
        if tie_breaker in df.columns and tie_breaker != order_by:
            ordering.append(F.col(tie_breaker).desc())
    window = Window.partitionBy(*keys).orderBy(*ordering)
    return df.withColumn("_rn", F.row_number().over(window)).where(F.col("_rn") == 1).drop("_rn")


def trim_text(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType) and field.name not in AUDIT_COLUMNS:
            df = df.withColumn(field.name, F.trim(F.col(field.name)))
    return df


def apply_rules(df: DataFrame, rules) -> DataFrame:
    """Add _failed_rules: the names of the rules a row breaks (empty list = row is fine).
    A rule that evaluates to NULL counts as broken."""
    if not rules:
        return df.withColumn("_failed_rules", F.array().cast("array<string>"))
    checks = [
        F.when(F.coalesce(F.expr(rule.expression), F.lit(False)), F.lit(None).cast("string"))
        .otherwise(F.lit(rule.name))
        for rule in rules
    ]
    return df.withColumn("_failed_rules", F.array_compact(F.array(*checks)))


def transform(bronze: DataFrame, spec: TableSpec) -> DataFrame:
    """Bronze rows, deduplicated, trimmed and checked (with a _failed_rules column). Lazy: nothing runs yet."""
    silver = spec.silver
    missing = [c for c in [*silver.dedupe_by, silver.order_by] if c not in bronze.columns]
    if missing:
        raise RuntimeError(f"silver spec for {spec.table} uses columns missing from bronze: {', '.join(missing)}")
    deduped = dedupe_latest(bronze, silver.dedupe_by, silver.order_by)
    cleaned = trim_text(deduped) if silver.trim_strings else deduped
    return apply_rules(cleaned, silver.rules)


def build_silver(spark: SparkSession, cfg: AppConfig, spec: TableSpec, batch_id: str) -> dict:
    bronze_path = cfg.lake.path("bronze", spec.table)
    if not table_exists(spark, bronze_path):
        raise RuntimeError(f"the bronze table for {spec.table} does not exist (run bronze first)")
    bronze = spark.read.format(FORMAT).load(bronze_path)
    bronze_rows = bronze.count()

    checked = (transform(bronze, spec).withColumn("_silver_batch_id", F.lit(batch_id))
               .withColumn("_silver_processed_at", F.current_timestamp()))
    checked.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        total_after_dedupe = checked.count()
        rejected = checked.where(F.size("_failed_rules") > 0)
        valid = checked.where(F.size("_failed_rules") == 0).drop("_failed_rules")
        rejected_rows = rejected.count()
        valid_rows = total_after_dedupe - rejected_rows
        duplicates = bronze_rows - total_after_dedupe

        _write(valid, cfg.lake.path("silver", spec.table), "overwrite", spec.load.partition_by)
        _write(rejected, cfg.lake.path("quarantine", spec.table), "overwrite", [])
    finally:
        checked.unpersist()

    # Verify what actually landed in the lake
    on_disk_valid = spark.read.format(FORMAT).load(cfg.lake.path("silver", spec.table)).count()
    on_disk_rejected = spark.read.format(FORMAT).load(cfg.lake.path("quarantine", spec.table)).count()
    if (on_disk_valid, on_disk_rejected) != (valid_rows, rejected_rows):
        raise RuntimeError(f"write check failed: expected {valid_rows:,} silver and {rejected_rows:,} "
                           f"quarantined rows, found {on_disk_valid:,} and {on_disk_rejected:,}")
    if bronze_rows != on_disk_valid + on_disk_rejected + duplicates:
        raise RuntimeError("row accounting failed: bronze rows do not equal silver + quarantine + duplicates")
    return {"rows_read": bronze_rows, "rows_written": valid_rows,
            "rows_quarantined": rejected_rows, "rows_deduplicated": duplicates}


def describe(info: dict) -> str:
    return (f"{info['rows_written']:,} silver, {info['rows_quarantined']:,} quarantined, "
            f"{info['rows_deduplicated']:,} duplicates removed")


def run_silver(cfg: AppConfig, specs: dict[str, TableSpec], only: list[str] | None = None,
               batch_id: str | None = None, spark: SparkSession | None = None) -> list[dict]:
    unknown = [t for t in (only or []) if t not in specs]
    if unknown:
        raise ValueError(f"unknown table(s): {', '.join(unknown)}. Known: {', '.join(specs)}")
    jobs = {name: "rebuild" for name in (only or specs)}
    return runner.run_layer(cfg, "silver", jobs,
                            lambda sp, conn, name, batch: build_silver(sp, cfg, specs[name], batch),
                            batch_id, spark, describe)


def quarantine_report(spark: SparkSession, cfg: AppConfig, table: str, limit: int = 5):
    """(rule name, rows) pairs, and a small sample of the quarantined rows."""
    path = cfg.lake.path("quarantine", table)
    if not table_exists(spark, path):
        raise RuntimeError(f"there is no quarantine table for {table} (run silver first)")
    df = spark.read.format(FORMAT).load(path)
    counts = (df.select(F.explode("_failed_rules").alias("rule")).groupBy("rule").count()
              .orderBy(F.desc("count"), "rule").collect())
    return [(r["rule"], r["count"]) for r in counts], df.limit(limit)
