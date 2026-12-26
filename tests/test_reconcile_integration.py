"""Reconciliation against the real source warehouse. Every test damages something on purpose
and checks that the right check notices. They write to a temporary lake and a scratch table."""
import shutil

import pytest

from lakebridge import corrupt, ops
from lakebridge.bronze import ingest_table
from lakebridge.config import TableSpec, load_table_specs
from lakebridge.db import connect
from lakebridge.reconcile import new_recon_id, reconcile_table, run_reconciliation
from lakebridge.silver import build_silver

pytestmark = [pytest.mark.integration, pytest.mark.spark]

TABLE = "zz_itest_recon"


@pytest.fixture
def conn(cfg):
    connection = connect(cfg)
    yield connection
    connection.close()


@pytest.fixture
def spec():
    return TableSpec.model_validate({
        "table": TABLE,
        "source": {"schema": "tpch", "table": TABLE, "primary_key": ["id"]},
        "schedule": "@daily",
        "silver": {"dedupe_by": ["id"], "rules": [
            {"name": "name_not_blank", "expression": "trim(name) <> ''"},
            {"name": "amount_not_negative", "expression": "amount >= 0"}]},
        "reconcile": {"checksum_columns": ["amount"]},
    })


@pytest.fixture
def loaded(spark, cfg, conn, spec):
    """A scratch table in the source, loaded into bronze and silver. Rows 3 and 4 get quarantined."""
    for layer in ("bronze", "silver", "quarantine"):
        shutil.rmtree(cfg.lake.path(layer, TABLE), ignore_errors=True)
    conn.execute(f"DROP TABLE IF EXISTS tpch.{TABLE}")
    conn.execute(f"CREATE TABLE tpch.{TABLE} (id BIGINT PRIMARY KEY, name TEXT, amount NUMERIC(10,2))")
    conn.execute(f"INSERT INTO tpch.{TABLE} VALUES (1, 'ok', 10), (2, '  padded  ', 20), (3, '', 30), "
                 "(4, 'neg', -5), (5, 'fine', 50)")
    ingest_table(spark, cfg, spec, "recon-test", conn, full_refresh=True)
    build_silver(spark, cfg, spec, "recon-test-silver")
    yield
    conn.execute(f"DROP TABLE IF EXISTS tpch.{TABLE}")


def run(spark, cfg, conn, spec, layer):
    return {(c.check_type, c.check_name): c for c in reconcile_table(spark, cfg, conn, spec, layer)}


def path(cfg, layer):
    return cfg.lake.path(layer, TABLE)


def statuses(results):
    return {key: check.status for key, check in results.items()}


# ---------- Healthy ----------
@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_a_healthy_table_passes_every_check(spark, cfg, conn, spec, loaded, layer):
    results = run(spark, cfg, conn, spec, layer)
    assert set(results) == {("row_count", "rows"), ("schema", "columns"), ("checksum", "amount"),
                            ("row_values", "rows")}
    assert set(statuses(results).values()) == {"pass"}


def test_quarantined_rows_are_accounted_for(spark, cfg, conn, spec, loaded):
    count = run(spark, cfg, conn, spec, "silver")[("row_count", "rows")]
    assert (count.source_value, count.target_value) == ("5", "5")
    assert count.details["target_parts"] == {"silver": 3, "quarantine": 2}


# ---------- Damage to the lake ----------
def test_lost_rows_are_found(spark, cfg, conn, spec, loaded):
    corrupt.delete_rows(spark, path(cfg, "silver"), ["id"], 1)          # removes id 1 (amount 10)
    results = run(spark, cfg, conn, spec, "silver")
    assert results[("row_count", "rows")].status == "fail"
    assert results[("row_count", "rows")].difference == "-1"
    assert results[("checksum", "amount")].status == "fail"
    assert results[("checksum", "amount")].difference == "-10.00"
    values = results[("row_values", "rows")].details
    assert values["missing_in_target"] == 1 and values["examples"]["missing_in_target"] == [{"id": 1}]


def test_a_changed_number_is_found_by_the_sum_and_the_row_check(spark, cfg, conn, spec, loaded):
    corrupt.alter_values(spark, path(cfg, "bronze"), ["id"], "amount", 1, amount=5)
    results = run(spark, cfg, conn, spec, "bronze")
    assert results[("row_count", "rows")].status == "pass"
    assert results[("checksum", "amount")].difference == "5.00"
    assert results[("row_values", "rows")].details["different_values"] == 1


def test_a_changed_text_value_is_only_found_by_the_row_check(spark, cfg, conn, spec, loaded):
    corrupt.alter_values(spark, path(cfg, "silver"), ["id"], "name", 1)
    results = run(spark, cfg, conn, spec, "silver")
    assert results[("checksum", "amount")].status == "pass"             # sums cannot see text
    assert results[("row_values", "rows")].status == "fail"
    assert results[("row_values", "rows")].details["different_values"] == 1


def test_duplicated_rows_are_found(spark, cfg, conn, spec, loaded):
    corrupt.duplicate_rows(spark, path(cfg, "bronze"), ["id"], 1)
    results = run(spark, cfg, conn, spec, "bronze")
    assert results[("row_count", "rows")].difference == "1"
    assert results[("row_values", "rows")].details["duplicate_keys_in_target"] == 1


def test_a_dropped_column_is_schema_drift(spark, cfg, conn, spec, loaded):
    corrupt.drop_column(spark, path(cfg, "silver"), "name")
    results = run(spark, cfg, conn, spec, "silver")
    assert results[("schema", "columns")].details["missing"] == ["name"]
    assert "missing columns name" in results[("row_values", "rows")].details["message"]


# ---------- Changes in the source after the load ----------
def test_a_value_changed_in_the_source_after_loading_is_found(spark, cfg, conn, spec, loaded):
    conn.execute(f"UPDATE tpch.{TABLE} SET amount = amount + 100 WHERE id = 5")
    results = run(spark, cfg, conn, spec, "bronze")
    assert results[("checksum", "amount")].difference == "-100.00"
    assert results[("row_values", "rows")].details["different_values"] == 1


def test_new_source_rows_that_were_never_loaded_are_found(spark, cfg, conn, spec, loaded):
    conn.execute(f"INSERT INTO tpch.{TABLE} VALUES (6, 'late', 1), (7, 'later', 2)")
    results = run(spark, cfg, conn, spec, "bronze")
    assert results[("row_count", "rows")].difference == "-2"
    assert results[("row_values", "rows")].details["missing_in_target"] == 2


# ---------- Missing tables and stored results ----------
def test_a_missing_lake_table_is_an_error_not_a_crash(spark, cfg, conn, spec):
    for layer in ("bronze", "silver", "quarantine"):
        shutil.rmtree(cfg.lake.path(layer, TABLE), ignore_errors=True)
    conn.execute(f"DROP TABLE IF EXISTS tpch.{TABLE}")
    conn.execute(f"CREATE TABLE tpch.{TABLE} (id BIGINT PRIMARY KEY, name TEXT, amount NUMERIC(10,2))")
    try:
        checks = reconcile_table(spark, cfg, conn, spec, "bronze")
    finally:
        conn.execute(f"DROP TABLE IF EXISTS tpch.{TABLE}")
    assert len(checks) == 1
    assert (checks[0].check_type, checks[0].status) == ("availability", "error")
    assert "does not exist" in checks[0].details["message"]


def test_results_are_stored_for_later_alerts(spark, cfg, conn, spec, loaded):
    corrupt.delete_rows(spark, path(cfg, "silver"), ["id"], 1)
    recon_id = "itest-" + new_recon_id()
    try:
        result = run_reconciliation(cfg, {TABLE: spec}, recon_id=recon_id, spark=spark)
        assert result["failed"] > 0 and result["total"] == len(result["checks"]) == 8

        run_row = conn.execute("SELECT status, tables_checked, checks_total, checks_failed "
                               "FROM ops.reconciliation_runs WHERE recon_id = %s", (recon_id,)).fetchone()
        assert run_row == ("failed", 1, 8, result["failed"])
        stored = ops.reconciliation_checks(conn, recon_id, only_problems=True)
        assert {(row[1], row[2]) for row in stored} >= {("silver", "row_count"), ("silver", "row_values")}
        assert all(row[0] == TABLE for row in stored)
    finally:
        conn.execute("DELETE FROM ops.reconciliation_results WHERE recon_id = %s", (recon_id,))
        conn.execute("DELETE FROM ops.reconciliation_runs WHERE recon_id = %s", (recon_id,))


@pytest.mark.parametrize("table", ["region", "nation"])
def test_real_reference_tables_reconcile(spark, cfg, conn, table):
    real = load_table_specs()[table]
    ingest_table(spark, cfg, real, "real-" + table, conn, full_refresh=True)
    build_silver(spark, cfg, real, "real-silver-" + table)
    for layer in ("bronze", "silver"):
        assert all(c.status == "pass" for c in reconcile_table(spark, cfg, conn, real, layer))
