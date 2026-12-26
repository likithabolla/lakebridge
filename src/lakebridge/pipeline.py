"""The whole pipeline in one go: bronze, then silver, then gold. One Spark session is shared."""
from __future__ import annotations

from pyspark.sql import SparkSession

from .bronze import new_batch_id, run_bronze
from .config import AppConfig, GoldSpec, TableSpec
from .gold import run_gold
from .silver import run_silver
from .spark_session import get_spark


def run_pipeline(cfg: AppConfig, specs: dict[str, TableSpec], gold_specs: dict[str, GoldSpec],
                 only: list[str] | None = None, full_refresh: bool = False,
                 spark: SparkSession | None = None) -> dict:
    """Silver runs only for tables whose bronze load worked, gold only when all its inputs are ready."""
    batch_id = new_batch_id()
    own_session = spark is None
    spark = spark or get_spark(cfg, "lakebridge-pipeline")
    try:
        bronze = run_bronze(cfg, specs, only, batch_id, full_refresh, spark)
        loaded = [r["table"] for r in bronze if r["status"] == "success"]

        silver = run_silver(cfg, specs, loaded, batch_id, spark) if loaded else []
        ready = {r["table"] for r in silver if r["status"] == "success"}

        buildable = [name for name, g in gold_specs.items() if set(g.depends_on) <= ready]
        skipped = [name for name in gold_specs if name not in buildable]
        for name in skipped:
            print(f"  gold {name}: skipped (not every silver table it needs was built in this run)")
        gold = run_gold(cfg, gold_specs, buildable, batch_id, spark) if buildable else []
    finally:
        if own_session:
            spark.stop()
    failed = [r for layer in (bronze, silver, gold) for r in layer if r["status"] != "success"]
    return {"batch_id": batch_id, "bronze": bronze, "silver": silver, "gold": gold,
            "skipped_gold": skipped, "failed": failed}
