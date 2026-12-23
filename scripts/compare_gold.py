"""Prove the gold tables are right: run each gold SQL directly on the source warehouse and compare.

    python scripts/compare_gold.py

The source must be clean (python scripts/dirty_data.py status), because silver leaves bad rows out.
"""
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from lakebridge.bronze import table_exists  # noqa: E402
from lakebridge.config import load_app_config, load_gold_specs, load_table_specs  # noqa: E402
from lakebridge.db import connect  # noqa: E402
from lakebridge.spark_session import FORMAT, get_spark  # noqa: E402


def normalise(value):
    if isinstance(value, (Decimal, float)):
        return round(float(value), 2)
    return int(value) if isinstance(value, int) else value


def main() -> int:
    cfg = load_app_config()
    gold = load_gold_specs(tables=load_table_specs())
    conn = connect(cfg)
    injected = conn.execute("SELECT to_regclass('ops.dirty_backup')").fetchone()[0]
    if injected and conn.execute("SELECT count(*) FROM ops.dirty_backup").fetchone()[0]:
        print("Dirty data is injected, so the comparison would not match. Run: scripts/dirty_data.py restore")
        return 1
    conn.execute("SET search_path TO tpch")

    spark = get_spark(cfg, "lakebridge-compare-gold")
    ok = True
    try:
        print(f"{'gold table':<26} {'warehouse rows':>15} {'lakehouse rows':>15}  result")
        for name, spec in gold.items():
            path = cfg.lake.path("gold", name)
            if not table_exists(spark, path):
                print(f"{name:<26} {'-':>15} {'-':>15}  MISSING (run gold first)")
                ok = False
                continue
            warehouse = {tuple(normalise(v) for v in row) for row in conn.execute(spec.sql).fetchall()}
            lake = spark.read.format(FORMAT).load(path).drop("_gold_batch_id", "_gold_processed_at")
            lakehouse = {tuple(normalise(v) for v in row) for row in lake.collect()}
            same = warehouse == lakehouse
            ok = ok and same
            print(f"{name:<26} {len(warehouse):>15,} {len(lakehouse):>15,}  {'IDENTICAL' if same else 'DIFFERENT'}")
    finally:
        spark.stop()
    print("\nAll gold tables match the source warehouse." if ok else "\nThe gold tables do not match.")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
