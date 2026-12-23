"""Shared loop for the silver and gold layers: run each job, log it, keep going after a failure."""
from __future__ import annotations

import time
from typing import Callable

from pyspark.sql import SparkSession

from . import ops
from .bronze import new_batch_id
from .config import AppConfig
from .db import connect
from .spark_session import FORMAT, get_spark


def run_layer(cfg: AppConfig, layer: str, jobs: dict[str, str], work: Callable, batch_id: str | None = None,
              spark: SparkSession | None = None, describe: Callable[[dict], str] | None = None) -> list[dict]:
    """jobs maps a table name to its load mode (only used for the log).
    work(spark, conn, name, batch_id) returns a dict with rows_read, rows_written and optional extras."""
    batch_id = batch_id or new_batch_id()
    conn = connect(cfg)
    ops.ensure_schema(conn)
    own_session = spark is None          # only stop a session that this function created
    spark = spark or get_spark(cfg, f"lakebridge-{layer}")
    print(f"{layer.capitalize()} batch {batch_id}: {len(jobs)} table(s), lake format {FORMAT}")

    results = []
    try:
        for name, mode in jobs.items():
            run_id = ops.start_run(conn, batch_id, name, layer, mode)
            started = time.time()
            info: dict = {}
            try:
                info = work(spark, conn, name, batch_id)
                ops.finish_run(conn, run_id, "success", info.get("rows_read"), info.get("rows_written"),
                               rows_quarantined=info.get("rows_quarantined"),
                               rows_deduplicated=info.get("rows_deduplicated"))
                status, error = "success", None
            except Exception as exc:  # one failing table must not stop the others
                text = str(exc).strip()
                error = text.splitlines()[0][:500] if text else type(exc).__name__
                ops.finish_run(conn, run_id, "failed", error=error)
                status = "failed"
            seconds = time.time() - started
            results.append({"table": name, "mode": mode, "status": status, "seconds": seconds,
                            "error": error, "info": info})
            tail = (describe(info) if describe else f"{info.get('rows_written', 0):,} rows") \
                if status == "success" else f"FAILED: {error}"
            print(f"  {name:<24} {tail} ({seconds:.1f}s)")
    finally:
        if own_session:
            spark.stop()
        conn.close()
    return results
