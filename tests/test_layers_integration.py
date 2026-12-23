"""Silver and gold against the real source warehouse. They write to a temporary lake folder."""
import shutil
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakebridge import ops
from lakebridge.bronze import ingest_table, new_batch_id
from lakebridge.config import GoldSpec, TableSpec, load_gold_specs, load_table_specs
from lakebridge.db import connect
from lakebridge.gold import build_gold
from lakebridge.silver import build_silver
from lakebridge.spark_session import FORMAT

pytestmark = [pytest.mark.integration, pytest.mark.spark]


@pytest.fixture
def conn(cfg):
    connection = connect(cfg)
    yield connection
    connection.close()


def scratch_spec(table):
    return TableSpec.model_validate({
        "table": table,
        "source": {"schema": "tpch", "table": table, "primary_key": ["id"]},
        "load": {"mode": "full", "keep_history": True},
        "schedule": "@daily",
        "silver": {"dedupe_by": ["id"], "rules": [
            {"name": "name_not_blank", "expression": "trim(name) <> ''"},
            {"name": "amount_not_negative", "expression": "amount >= 0"}]},
    })


@pytest.fixture
def scratch(conn, cfg):
    name = "zz_itest_silver"
    for layer in ("bronze", "silver", "quarantine"):
        shutil.rmtree(cfg.lake.path(layer, name), ignore_errors=True)
    conn.execute(f"DROP TABLE IF EXISTS tpch.{name}")
    conn.execute(f"CREATE TABLE tpch.{name} (id BIGINT PRIMARY KEY, name TEXT, amount NUMERIC(10,2))")
    conn.execute(f"INSERT INTO tpch.{name} VALUES (1, 'ok', 10), (2, '  padded  ', 20), (3, '', 30), (4, 'neg', -5)")
    yield name
    conn.execute(f"DROP TABLE IF EXISTS tpch.{name}")


def read(spark, cfg, layer, table):
    return spark.read.format(FORMAT).load(cfg.lake.path(layer, table))


# ---------- Bronze history ----------
def test_keep_history_appends_snapshots_until_a_full_refresh(spark, cfg, conn, scratch):
    spec = scratch_spec(scratch)
    ingest_table(spark, cfg, spec, "h1", conn)
    ingest_table(spark, cfg, spec, "h2", conn)
    assert read(spark, cfg, "bronze", scratch).count() == 8
    ingest_table(spark, cfg, spec, "h3", conn, full_refresh=True)
    assert read(spark, cfg, "bronze", scratch).count() == 4


# ---------- Silver ----------
def test_silver_dedupes_trims_and_quarantines(spark, cfg, conn, scratch):
    spec = scratch_spec(scratch)
    ingest_table(spark, cfg, spec, "s1", conn)
    ingest_table(spark, cfg, spec, "s2", conn)            # a second snapshot: every key now exists twice

    info = build_silver(spark, cfg, spec, "silver-1")
    assert info == {"rows_read": 8, "rows_written": 2, "rows_quarantined": 2, "rows_deduplicated": 4}

    silver = {r["id"]: r["name"] for r in read(spark, cfg, "silver", scratch).collect()}
    assert silver == {1: "ok", 2: "padded"}               # trimmed
    assert "_failed_rules" not in read(spark, cfg, "silver", scratch).columns

    quarantined = {r["id"]: sorted(r["_failed_rules"]) for r in read(spark, cfg, "quarantine", scratch).collect()}
    assert quarantined == {3: ["name_not_blank"], 4: ["amount_not_negative"]}


def test_silver_heals_when_the_source_is_fixed(spark, cfg, conn, scratch):
    spec = scratch_spec(scratch)
    ingest_table(spark, cfg, spec, "f1", conn)
    assert build_silver(spark, cfg, spec, "silver-a")["rows_quarantined"] == 2

    conn.execute(f"UPDATE tpch.{scratch} SET amount = 5 WHERE id = 4")
    ingest_table(spark, cfg, spec, "f2", conn)            # history: the old bad version is still in bronze
    info = build_silver(spark, cfg, spec, "silver-b")
    assert info["rows_quarantined"] == 1                  # the newest version of id 4 is valid now
    assert info["rows_deduplicated"] == 4
    assert 4 in {r["id"] for r in read(spark, cfg, "silver", scratch).collect()}


def test_silver_needs_bronze_first(spark, cfg):
    spec = scratch_spec("zz_never_loaded")
    with pytest.raises(RuntimeError, match="bronze table"):
        build_silver(spark, cfg, spec, "x")


# ---------- Gold ----------
def test_gold_needs_silver_first(spark, cfg):
    gold = GoldSpec.model_validate({"name": "demo", "depends_on": ["zz_never_loaded"], "sql": "SELECT 1 AS x"})
    with pytest.raises(RuntimeError, match="silver table"):
        build_gold(spark, cfg, gold, "x")


def normalise(value):
    if isinstance(value, (Decimal, float)):
        return round(float(value), 2)
    return int(value) if isinstance(value, int) else value


@pytest.mark.parametrize("gold_name", ["customer_segment_summary", "monthly_orders"])
def test_gold_equals_the_same_query_on_the_warehouse(spark, cfg, conn, gold_name):
    """The lakehouse result must be identical to running the SQL directly on the source."""
    try:
        injected = conn.execute("SELECT count(*) FROM ops.dirty_backup").fetchone()[0]
    except Exception:
        injected = 0
    if injected:
        pytest.skip("dirty data is injected; run: python scripts/dirty_data.py restore")

    specs, gold = load_table_specs(), load_gold_specs()[gold_name]
    for table in gold.depends_on:
        ingest_table(spark, cfg, specs[table], new_batch_id(), conn, full_refresh=True)
        build_silver(spark, cfg, specs[table], new_batch_id())
    build_gold(spark, cfg, gold, new_batch_id())

    conn.execute("SET search_path TO tpch")
    warehouse = {tuple(normalise(v) for v in row) for row in conn.execute(gold.sql).fetchall()}
    lake = read(spark, cfg, "gold", gold_name).drop("_gold_batch_id", "_gold_processed_at")
    lakehouse = {tuple(normalise(v) for v in row) for row in lake.collect()}
    assert warehouse and warehouse == lakehouse
