"""Bronze tests against the real source warehouse. They write to a temporary lake folder."""
import shutil

import pytest

from lakebridge import ops
from lakebridge.bronze import AUDIT_COLUMNS, count_batch, ingest_table, new_batch_id, run_bronze
from lakebridge.config import TableSpec, load_table_specs
from lakebridge.db import connect
from lakebridge.spark_session import FORMAT

pytestmark = [pytest.mark.integration, pytest.mark.spark]


@pytest.fixture
def conn(cfg):
    connection = connect(cfg)
    yield connection
    connection.close()


def scratch_spec(table, mode="full"):
    load = {"mode": "incremental", "watermark_column": "id"} if mode == "incremental" else {"mode": "full"}
    return TableSpec.model_validate({
        "table": table,
        "source": {"schema": "tpch", "table": table, "primary_key": ["id"]},
        "load": load,
        "schedule": "@daily",
        "silver": {"dedupe_by": ["id"]},
    })


@pytest.fixture
def scratch_table(conn):
    name = "zz_itest_scratch"
    conn.execute(f"DROP TABLE IF EXISTS tpch.{name}")
    conn.execute(f"CREATE TABLE tpch.{name} (id BIGINT PRIMARY KEY, label TEXT, amount NUMERIC(10,2))")
    yield name
    conn.execute(f"DROP TABLE IF EXISTS tpch.{name}")


def add_rows(conn, table, first, last):
    conn.execute(f"INSERT INTO tpch.{table} SELECT g, 'row ' || g, g * 1.5 FROM generate_series(%s::bigint, %s::bigint) g",
                 (first, last))


# ---------- Real tables ----------
@pytest.mark.parametrize("table", ["region", "nation"])
def test_full_load_matches_the_source(spark, cfg, conn, table):
    spec = load_table_specs()[table]
    batch = new_batch_id()
    info = ingest_table(spark, cfg, spec, batch, conn)

    source_rows = conn.execute(f"SELECT count(*) FROM tpch.{table}").fetchone()[0]
    assert info["rows_read"] == info["rows_written"] == source_rows

    bronze = spark.read.format(FORMAT).load(cfg.lake.path("bronze", table))
    source_columns = [r[0] for r in conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema='tpch' AND table_name=%s "
        "ORDER BY ordinal_position", (table,)).fetchall()]
    assert bronze.columns == source_columns + AUDIT_COLUMNS
    assert bronze.select("_batch_id").distinct().collect()[0][0] == batch


def test_full_load_replaces_instead_of_duplicating(spark, cfg, conn):
    spec = load_table_specs()["region"]
    ingest_table(spark, cfg, spec, new_batch_id(), conn)
    second = new_batch_id()
    ingest_table(spark, cfg, spec, second, conn)
    assert count_batch(spark, cfg.lake.path("bronze", "region"), second) == 5


# ---------- Incremental loading, on a scratch table so real data is untouched ----------
def test_incremental_loads_only_new_rows(spark, cfg, conn, scratch_table):
    spec = scratch_spec(scratch_table, "incremental")
    path = cfg.lake.path("bronze", scratch_table)

    add_rows(conn, scratch_table, 1, 5)
    first = ingest_table(spark, cfg, spec, "b1", conn, last_watermark=None)
    assert (first["rows_written"], first["watermark"]) == (5, "5")

    add_rows(conn, scratch_table, 6, 8)
    second = ingest_table(spark, cfg, spec, "b2", conn, last_watermark=first["watermark"])
    assert (second["rows_written"], second["watermark"]) == (3, "8")
    assert count_batch(spark, path, "b1") == 5 and count_batch(spark, path, "b2") == 3

    third = ingest_table(spark, cfg, spec, "b3", conn, last_watermark=second["watermark"])
    assert third["rows_written"] == 0 and third["watermark"] == "8"

    refreshed = ingest_table(spark, cfg, spec, "b4", conn, last_watermark="8", full_refresh=True)
    assert refreshed["rows_written"] == 8
    assert count_batch(spark, path, "b4") == 8 and count_batch(spark, path, "b1") == 0


def test_missing_bronze_table_triggers_a_full_rebuild(spark, cfg, conn, scratch_table):
    spec = scratch_spec(scratch_table, "incremental")
    shutil.rmtree(cfg.lake.path("bronze", scratch_table), ignore_errors=True)   # an earlier test made one
    add_rows(conn, scratch_table, 1, 4)
    # the run log says rows up to 4 were loaded, but there is no bronze table
    info = ingest_table(spark, cfg, spec, "rebuild", conn, last_watermark="4")
    assert info["rows_written"] == 4


# ---------- Run log and failure handling ----------
def test_one_failing_table_does_not_stop_the_others(spark, cfg, conn):
    specs = {"region": load_table_specs()["region"], "zz_missing_table": scratch_spec("zz_missing_table")}
    batch = "itest-" + new_batch_id()
    try:
        results = run_bronze(cfg, specs, batch_id=batch, spark=spark)
        by_table = {r["table"]: r for r in results}
        assert by_table["region"]["status"] == "success"
        assert by_table["zz_missing_table"]["status"] == "failed"
        assert "does not exist" in by_table["zz_missing_table"]["error"]

        logged = {row[2]: row[5] for row in ops.recent_runs(conn, 50) if row[1] == batch}
        assert logged == {"region": "success", "zz_missing_table": "failed"}
    finally:
        conn.execute("DELETE FROM ops.ingestion_runs WHERE batch_id = %s", (batch,))
