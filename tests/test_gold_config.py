"""Tests for the gold table specifications. No database or Spark needed."""
import textwrap

import pytest

from lakebridge.config import ConfigError, load_gold_specs, load_table_specs

GOLD = """
name: demo
description: a demo
depends_on: [orders]
sql: SELECT count(*) AS n FROM orders
"""


def write(directory, name, text):
    (directory / name).write_text(textwrap.dedent(text), encoding="utf-8")


def problems(tmp_path, text, name="demo.yaml", tables=None):
    write(tmp_path, name, text)
    with pytest.raises(ConfigError) as excinfo:
        load_gold_specs(tmp_path, tables)
    return " | ".join(excinfo.value.problems)


def test_real_gold_specs_load_and_depend_on_real_tables():
    tables = load_table_specs()
    gold = load_gold_specs(tables=tables)
    assert set(gold) == {"revenue_by_nation_year", "customer_segment_summary",
                         "supplier_performance", "monthly_orders"}
    for spec in gold.values():
        assert set(spec.depends_on) <= set(tables)
        assert "SELECT" in spec.sql.upper()


def test_a_missing_gold_folder_means_no_gold_tables(tmp_path):
    assert load_gold_specs(tmp_path / "nope") == {}


def test_valid_gold_spec(tmp_path):
    write(tmp_path, "demo.yaml", GOLD)
    assert load_gold_specs(tmp_path)["demo"].depends_on == ["orders"]


def test_unknown_dependency_is_reported(tmp_path):
    tables = load_table_specs()
    assert "'ghost' is not a table" in problems(tmp_path, GOLD.replace("[orders]", "[ghost]"), tables=tables)


def test_empty_sql_is_rejected(tmp_path):
    assert "sql" in problems(tmp_path, GOLD.replace("sql: SELECT count(*) AS n FROM orders", "sql: ''"))


def test_dependencies_are_required(tmp_path):
    assert "depends_on" in problems(tmp_path, GOLD.replace("[orders]", "[]"))


def test_file_name_must_match_name(tmp_path):
    assert "must be named demo.yaml" in problems(tmp_path, GOLD, name="other.yaml")


def test_bad_table_name_is_rejected(tmp_path):
    assert "valid name" in problems(tmp_path, GOLD.replace("[orders]", "['bad name']"))
