"""Bronze layer: copy each source table into the lake exactly as it is, plus audit columns.

Every bronze row gets four extra columns:
    _row_hash       SHA-256 of all source values (used later to compare source and target)
    _ingested_at    when the row was loaded
    _batch_id       which run loaded it
    _source_table   where it came from
"""
from __future__ import annotations

import re
import time
import uuid
from datetime import datetime, timezone

from psycopg import sql
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import ops
from .config import AppConfig, TableSpec
from .db import connect, jdbc_url, settings
from .spark_session import FORMAT, get_spark

AUDIT_COLUMNS = ["_row_hash", "_ingested_at", "_batch_id", "_source_table"]
HASH_SEPARATOR = "||"
NULL_TOKEN = "<NULL>"

INTEGER_TYPES = {"smallint", "integer", "bigint"}
NUMBER_TYPES = INTEGER_TYPES | {"numeric", "real", "double precision"}
TIME_TYPES = {"date": "DATE", "timestamp without time zone": "TIMESTAMP",
              "timestamp with time zone": "TIMESTAMPTZ"}
NUMBER_RE = re.compile(r"^-?\d+(\.\d+)?$")
TIME_RE = re.compile(r"^[0-9][0-9T:\-\. +Z]*$")


# ---------- Small helpers ----------
def new_batch_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def sql_literal(value: str, data_type: str) -> str:
    """Turn a stored watermark into a safe SQL literal for a column of the given type."""
    if data_type in NUMBER_TYPES:
        if not NUMBER_RE.match(value):
            raise ValueError(f"'{value}' is not a valid number for a {data_type} watermark")
        return value
    if data_type in TIME_TYPES:
        if not TIME_RE.match(value):
            raise ValueError(f"'{value}' is not a valid value for a {data_type} watermark")
        return f"{TIME_TYPES[data_type]} '{value}'"
    raise ValueError(f"watermark columns of type {data_type} are not supported")


def row_hash_column(columns: list[str]):
    """SHA-256 over the given columns. Bronze stores it, and reconciliation recomputes it with this same function."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit(NULL_TOKEN)) for c in columns]
    return F.sha2(F.concat_ws(HASH_SEPARATOR, *parts), 256)


def add_audit_columns(df: DataFrame, source_columns: list[str], batch_id: str, source_table: str) -> DataFrame:
    return (
        df.withColumn("_row_hash", row_hash_column(source_columns))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_table", F.lit(source_table))
    )


def _scalar(conn, query: str):
    return conn.execute(query).fetchone()[0]


def _source_columns(conn, schema: str, table: str) -> dict[str, str]:
    rows = conn.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, table),
    ).fetchall()
    return dict(rows)


def table_exists(spark: SparkSession, path: str) -> bool:
    """Does a lake table exist at this path? Asks the file system directly (works for local folders and S3),
    which avoids the noisy errors Spark logs when you try to read a table that is not there."""
    marker = f"{path.rstrip('/')}/_delta_log" if FORMAT == "delta" else path
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(marker)
    return hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(hadoop_path)


def _write(df: DataFrame, path: str, mode: str, partition_by: list[str]) -> None:
    writer = df.write.format(FORMAT).mode(mode)
    if mode == "overwrite" and FORMAT == "delta":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def count_batch(spark: SparkSession, path: str, batch_id: str) -> int:
    return spark.read.format(FORMAT).load(path).where(F.col("_batch_id") == batch_id).count()


def _read_source(spark: SparkSession, cfg: AppConfig, query: str, partition_options: dict) -> DataFrame:
    s = settings(cfg)
    reader = (
        spark.read.format("jdbc")
        .option("url", jdbc_url(cfg))
        .option("driver", "org.postgresql.Driver")
        .option("user", s["user"])
        .option("password", s["password"])
        .option("dbtable", f"({query}) AS src")
        .option("fetchsize", str(cfg.spark.jdbc_fetch_size))
    )
    for key, value in partition_options.items():
        reader = reader.option(key, value)
    return reader.load()


def jdbc_partitioning(conn, cfg: AppConfig, spec: TableSpec, columns: dict[str, str],
                      where: str, expected: int) -> dict:
    """Spark options to read a big table in parallel, split on the first key column when it is a whole number."""
    full_name = f"{spec.source.db_schema}.{spec.source.table}"
    key = spec.source.primary_key[0]
    if (columns.get(key) in INTEGER_TYPES and cfg.spark.jdbc_partitions > 1
            and expected >= cfg.spark.jdbc_partition_min_rows):
        low, high = conn.execute(f"SELECT min({key}), max({key}) FROM {full_name}{where}").fetchone()
        if low is not None and high > low:
            return {"partitionColumn": key, "lowerBound": str(low), "upperBound": str(high),
                    "numPartitions": str(cfg.spark.jdbc_partitions)}
    return {}


# ---------- One table ----------
def ingest_table(spark: SparkSession, cfg: AppConfig, spec: TableSpec, batch_id: str, conn,
                 last_watermark: str | None = None, full_refresh: bool = False) -> dict:
    """Load one table into bronze. Returns the numbers to record in the run log."""
    src = spec.source
    full_name = f"{src.db_schema}.{src.table}"
    path = cfg.lake.path("bronze", spec.table)

    columns = _source_columns(conn, src.db_schema, src.table)
    if not columns:
        raise RuntimeError(f"{full_name} does not exist in the source database")

    incremental = spec.load.mode == "incremental"
    use_watermark = incremental and not full_refresh
    if use_watermark and last_watermark is not None and not table_exists(spark, path):
        print(f"  note: the bronze table for {spec.table} is missing, so it will be rebuilt in full")
        last_watermark = None
    if not use_watermark:
        last_watermark = None
    keep_history = spec.load.keep_history and not full_refresh
    write_mode = "append" if (last_watermark is not None or keep_history) else "overwrite"

    # Which rows belong to this batch? For incremental loads: newer than the last watermark,
    # and no newer than the maximum seen right now (so the count and the read agree).
    where = ""
    new_watermark = None
    if incremental:
        wm_col = spec.load.watermark_column
        if wm_col not in columns:
            raise RuntimeError(f"watermark column {wm_col} is not in {full_name}")
        new_watermark = _scalar(conn, f"SELECT max({wm_col})::text FROM {full_name}")
        clauses = []
        if last_watermark is not None:
            clauses.append(f"{wm_col} > {sql_literal(last_watermark, columns[wm_col])}")
        if new_watermark is not None:
            clauses.append(f"{wm_col} <= {sql_literal(new_watermark, columns[wm_col])}")
        if clauses:
            where = " WHERE " + " AND ".join(clauses)

    expected = _scalar(conn, f"SELECT count(*) FROM {full_name}{where}")
    watermark = new_watermark if new_watermark is not None else last_watermark
    if expected == 0 and write_mode == "append":
        return {"rows_read": 0, "rows_written": 0, "watermark": watermark}

    options = jdbc_partitioning(conn, cfg, spec, columns, where, expected)
    df = _read_source(spark, cfg, f"SELECT * FROM {full_name}{where}", options)
    df = add_audit_columns(df, list(columns), batch_id, full_name)
    _write(df, path, write_mode, spec.load.partition_by)

    written = count_batch(spark, path, batch_id)
    if written != expected:
        raise RuntimeError(f"row count mismatch: the source returned {expected:,} rows "
                           f"but {written:,} were written to bronze")
    return {"rows_read": expected, "rows_written": written, "watermark": watermark}


# ---------- All tables ----------
def run_bronze(cfg: AppConfig, specs: dict[str, TableSpec], only: list[str] | None = None,
               batch_id: str | None = None, full_refresh: bool = False,
               spark: SparkSession | None = None) -> list[dict]:
    unknown = [t for t in (only or []) if t not in specs]
    if unknown:
        raise ValueError(f"unknown table(s): {', '.join(unknown)}. Known: {', '.join(specs)}")
    selected = {name: specs[name] for name in (only or specs)}
    batch_id = batch_id or new_batch_id()

    conn = connect(cfg)
    ops.ensure_schema(conn)
    own_session = spark is None          # only stop a session that this function created
    spark = spark or get_spark(cfg, "lakebridge-bronze")
    print(f"Bronze batch {batch_id}: {len(selected)} table(s), lake format {FORMAT}")

    results = []
    try:
        for name, spec in selected.items():
            run_id = ops.start_run(conn, batch_id, name, "bronze", spec.load.mode)
            started = time.time()
            try:
                last = ops.last_watermark(conn, name, "bronze") if spec.load.mode == "incremental" else None
                info = ingest_table(spark, cfg, spec, batch_id, conn, last, full_refresh)
                ops.finish_run(conn, run_id, "success", info["rows_read"], info["rows_written"], info["watermark"])
                status, error = "success", None
            except Exception as exc:  # one failing table must not stop the others
                info = {"rows_read": None, "rows_written": None}
                error = str(exc).strip().splitlines()[0][:500] if str(exc).strip() else type(exc).__name__
                ops.finish_run(conn, run_id, "failed", error=error)
                status = "failed"
            seconds = time.time() - started
            results.append({"table": name, "mode": spec.load.mode, "status": status, "seconds": seconds,
                            "rows": info["rows_written"], "error": error})
            tail = f"{info['rows_written']:,} rows" if status == "success" else f"FAILED: {error}"
            print(f"  {name:<10} {tail} ({seconds:.1f}s)")
    finally:
        if own_session:
            spark.stop()
        conn.close()
    return results
