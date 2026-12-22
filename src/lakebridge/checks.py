"""Step-by-step health check of the Spark, lake and database stack: python -m lakebridge spark-check"""
from __future__ import annotations

import subprocess
import tempfile
import time

from .config import load_app_config
from .db import jdbc_url, settings
from .spark_session import FORMAT, get_spark


def _step(label: str, action):
    started = time.time()
    try:
        detail = action()
        print(f"  [ OK ]  {label:<26} {detail or ''}  ({time.time() - started:.1f}s)")
        return True
    except Exception as exc:  # report the first line only, the full trace is rarely useful here
        text = str(exc).strip()
        first = text.splitlines()[0] if text else type(exc).__name__
        print(f"  [FAIL]  {label:<26} {first[:220]}")
        return False


def run_checks() -> int:
    state: dict = {}
    print("Checking the processing stack...")

    def java():
        result = subprocess.run(["java", "-version"], capture_output=True, text=True, check=True)
        return (result.stderr or result.stdout).splitlines()[0]

    def config():
        state["cfg"] = load_app_config()
        return f"project '{state['cfg'].project}'"

    def spark_start():
        state["spark"] = get_spark(state["cfg"], "lakebridge-check")
        return f"Spark {state['spark'].version}"

    def lake_roundtrip():
        spark = state["spark"]
        with tempfile.TemporaryDirectory() as tmp:
            spark.range(5).write.format(FORMAT).mode("overwrite").save(f"{tmp}/t")
            count = spark.read.format(FORMAT).load(f"{tmp}/t").count()
        if count != 5:
            raise RuntimeError(f"wrote 5 rows but read {count}")
        return f"wrote and read 5 rows as {FORMAT}"

    def jdbc():
        cfg, spark = state["cfg"], state["spark"]
        s = settings(cfg)
        df = (spark.read.format("jdbc").option("url", jdbc_url(cfg)).option("driver", "org.postgresql.Driver")
              .option("user", s["user"]).option("password", s["password"])
              .option("dbtable", "(SELECT count(*) AS n FROM information_schema.tables) AS t").load())
        return f"read from {s['host']}:{s['port']} ({df.first()['n']} tables visible)"

    ok = _step("Java", java)
    ok = ok and _step("Configuration", config)
    ok = ok and _step("Spark session", spark_start)
    ok = ok and _step("Lake write and read", lake_roundtrip)
    ok = ok and _step("PostgreSQL over JDBC", jdbc)
    if "spark" in state:
        state["spark"].stop()
    print("\nThe stack is ready." if ok else "\nA step failed. Fix the first [FAIL] line and run this again.")
    return 0 if ok else 1
