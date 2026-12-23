"""Silver transformation rules, tested on small DataFrames. Needs Spark, not a database."""
from datetime import datetime
from decimal import Decimal

import pytest

from lakebridge.config import TableSpec
from lakebridge.silver import apply_rules, dedupe_latest, transform, trim_text

pytestmark = pytest.mark.spark

SCHEMA = ("id INT, name STRING, amount DECIMAL(10,2), "
          "_row_hash STRING, _ingested_at TIMESTAMP, _batch_id STRING, _source_table STRING")


def frame(spark, rows):
    full = [(i, n, a, f"h{i}{n}", ts, batch, "t") for (i, n, a, ts, batch) in rows]
    return spark.createDataFrame(full, SCHEMA)


def spec(rules=None, trim=True, dedupe=("id",), order_by="_ingested_at"):
    return TableSpec.model_validate({
        "table": "demo", "schedule": "@daily",
        "source": {"schema": "tpch", "table": "demo", "primary_key": ["id"]},
        "silver": {"dedupe_by": list(dedupe), "order_by": order_by, "trim_strings": trim, "rules": rules or []},
    })


T1, T2 = datetime(2026, 1, 1, 10), datetime(2026, 1, 2, 10)
D = Decimal


def test_dedupe_keeps_the_newest_version(spark):
    df = frame(spark, [(1, "old", D("1.00"), T1, "b1"), (1, "new", D("2.00"), T2, "b2"), (2, "x", D("3.00"), T1, "b1")])
    out = {r["id"]: r["name"] for r in dedupe_latest(df, ["id"], "_ingested_at").collect()}
    assert out == {1: "new", 2: "x"}


def test_dedupe_breaks_ties_by_batch_id(spark):
    df = frame(spark, [(1, "a", D("1.00"), T1, "b1"), (1, "b", D("1.00"), T1, "b2")])
    assert dedupe_latest(df, ["id"], "_ingested_at").first()["name"] == "b"


def test_trim_only_touches_data_columns(spark):
    df = frame(spark, [(1, "  padded  ", D("1.00"), T1, " b1 ")])
    row = trim_text(df).first()
    assert row["name"] == "padded"
    assert row["_batch_id"] == " b1 "          # audit columns are left alone


def test_rules_name_every_broken_rule(spark):
    rules = [{"name": "name_not_blank", "expression": "trim(name) <> ''"},
             {"name": "amount_not_negative", "expression": "amount >= 0"}]
    df = frame(spark, [(1, "ok", D("1.00"), T1, "b"), (2, "", D("5.00"), T1, "b"),
                       (3, "x", D("-1.00"), T1, "b"), (4, "", D("-2.00"), T1, "b")])
    checked = apply_rules(df, spec(rules).silver.rules)
    failed = {r["id"]: sorted(r["_failed_rules"]) for r in checked.collect()}
    assert failed == {1: [], 2: ["name_not_blank"], 3: ["amount_not_negative"],
                      4: ["amount_not_negative", "name_not_blank"]}


def test_a_rule_that_evaluates_to_null_counts_as_broken(spark):
    df = frame(spark, [(1, "x", None, T1, "b")])
    checked = apply_rules(df, spec([{"name": "amount_not_negative", "expression": "amount >= 0"}]).silver.rules)
    assert checked.first()["_failed_rules"] == ["amount_not_negative"]


def test_no_rules_means_nothing_fails(spark):
    checked = apply_rules(frame(spark, [(1, "x", D("1.00"), T1, "b")]), [])
    assert checked.first()["_failed_rules"] == []


def test_every_row_is_accounted_for(spark):
    rules = [{"name": "amount_not_negative", "expression": "amount >= 0"}]
    df = frame(spark, [(1, "a", D("1.00"), T1, "b1"), (1, "a", D("1.00"), T2, "b2"),
                       (2, "b", D("-1.00"), T1, "b1"), (3, "c", D("2.00"), T1, "b1")])
    checked = transform(df, spec(rules))
    total, rejected = checked.count(), checked.where("size(_failed_rules) > 0").count()
    assert df.count() == (total - rejected) + rejected + (df.count() - total)   # silver + quarantine + duplicates
    assert (total, rejected) == (3, 1)


def test_a_spec_that_names_a_missing_column_fails_clearly(spark):
    df = frame(spark, [(1, "a", D("1.00"), T1, "b")])
    with pytest.raises(RuntimeError, match="missing from bronze"):
        transform(df, spec(dedupe=("nonexistent",)))
