"""Tests that start Spark (slower). No database needed."""
from decimal import Decimal

import pytest

from lakebridge.bronze import AUDIT_COLUMNS, add_audit_columns
from lakebridge.spark_session import FORMAT

pytestmark = pytest.mark.spark


def make_frame(spark, rows):
    return spark.createDataFrame(rows, "id INT, name STRING, amount DECIMAL(10,2)")


def test_audit_columns_are_added(spark):
    df = make_frame(spark, [(1, "a", Decimal("1.50")), (2, None, Decimal("2.00"))])
    out = add_audit_columns(df, ["id", "name", "amount"], "batch-1", "tpch.demo")
    assert out.columns == ["id", "name", "amount"] + AUDIT_COLUMNS
    row = out.first()
    assert row["_batch_id"] == "batch-1"
    assert row["_source_table"] == "tpch.demo"
    assert row["_ingested_at"] is not None
    assert len(row["_row_hash"]) == 64


def test_row_hash_is_stable_and_sensitive(spark):
    cols = ["id", "name", "amount"]
    base = add_audit_columns(make_frame(spark, [(1, "a", Decimal("1.50"))]), cols, "b", "t").first()["_row_hash"]
    same = add_audit_columns(make_frame(spark, [(1, "a", Decimal("1.50"))]), cols, "other-batch", "t").first()["_row_hash"]
    changed = add_audit_columns(make_frame(spark, [(1, "a", Decimal("1.51"))]), cols, "b", "t").first()["_row_hash"]
    assert base == same          # the batch id is not part of the hash
    assert base != changed       # any changed value changes the hash


def test_null_and_empty_string_hash_differently(spark):
    cols = ["id", "name", "amount"]
    with_null = add_audit_columns(make_frame(spark, [(1, None, Decimal("1.00"))]), cols, "b", "t").first()["_row_hash"]
    with_empty = add_audit_columns(make_frame(spark, [(1, "", Decimal("1.00"))]), cols, "b", "t").first()["_row_hash"]
    assert with_null != with_empty


def test_lake_write_and_read_roundtrip(spark, tmp_path):
    path = str(tmp_path / "table")
    spark.range(10).write.format(FORMAT).mode("overwrite").save(path)
    assert spark.read.format(FORMAT).load(path).count() == 10
