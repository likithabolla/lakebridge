"""Tests for the metadata loader. They need no database."""
import textwrap

import pytest

from lakebridge.config import ConfigError, load_app_config, load_table_specs

EXPECTED_TABLES = {"region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"}

VALID = """
table: orders
source:
  schema: tpch
  table: orders
  primary_key: [o_orderkey]
schedule: "0 2 * * *"
silver:
  dedupe_by: [o_orderkey]
"""


def write(directory, name, text):
    (directory / name).write_text(textwrap.dedent(text), encoding="utf-8")


def problems_for(tmp_path, text, name="orders.yaml"):
    write(tmp_path, name, text)
    with pytest.raises(ConfigError) as excinfo:
        load_table_specs(tmp_path)
    return " | ".join(excinfo.value.problems)


# ---------- The real configuration ----------
def test_real_specs_load():
    specs = load_table_specs()
    assert set(specs) == EXPECTED_TABLES


def test_every_real_spec_is_complete():
    for name, spec in load_table_specs().items():
        assert spec.source.primary_key, name
        assert spec.silver.dedupe_by, name
        assert spec.reconcile.checksum_columns, name
        assert spec.silver.rules, name


def test_app_config_loads():
    cfg = load_app_config()
    assert cfg.source.database == "warehouse"
    assert cfg.lake.path("silver", "orders") == "/lake/silver/orders"


# ---------- Error handling ----------
def test_valid_minimal_spec(tmp_path):
    write(tmp_path, "orders.yaml", VALID)
    spec = load_table_specs(tmp_path)["orders"]
    assert spec.load.mode == "full"
    assert spec.silver.order_by == "_ingested_at"


def test_incremental_needs_watermark(tmp_path):
    text = VALID + "load:\n  mode: incremental\n"
    assert "watermark_column" in problems_for(tmp_path, text)


def test_bad_cron_is_rejected(tmp_path):
    text = VALID.replace('"0 2 * * *"', '"every night"')
    assert "cron" in problems_for(tmp_path, text)


def test_empty_primary_key_is_rejected(tmp_path):
    text = VALID.replace("[o_orderkey]\nschedule", "[]\nschedule")
    assert "primary_key" in problems_for(tmp_path, text)


def test_unknown_key_is_rejected(tmp_path):
    assert "scheduel" in problems_for(tmp_path, VALID + "scheduel: typo\n")


def test_file_name_must_match_table(tmp_path):
    assert "must be named orders.yaml" in problems_for(tmp_path, VALID, name="order.yaml")


def test_duplicate_rule_names_are_rejected(tmp_path):
    text = VALID + "  rules:\n    - {name: r, expression: 'a > 0'}\n    - {name: r, expression: 'b > 0'}\n"
    assert "same name" in problems_for(tmp_path, text)


def test_broken_yaml_is_reported(tmp_path):
    assert "not valid YAML" in problems_for(tmp_path, "table: [unclosed\n")


def test_all_problems_are_reported_together(tmp_path):
    write(tmp_path, "a.yaml", VALID.replace("orders", "a").replace('"0 2 * * *"', '"nope"'))
    write(tmp_path, "b.yaml", VALID.replace("orders", "b").replace("[o_orderkey]\nschedule", "[]\nschedule"))
    with pytest.raises(ConfigError) as excinfo:
        load_table_specs(tmp_path)
    assert len(excinfo.value.problems) >= 2


def test_empty_directory(tmp_path):
    with pytest.raises(ConfigError):
        load_table_specs(tmp_path)


# ---------- Milestone 3: keep_history ----------
def test_keep_history_needs_full_mode(tmp_path):
    text = VALID + "load:\n  mode: incremental\n  watermark_column: o_orderkey\n  keep_history: true\n"
    assert "keep_history" in problems_for(tmp_path, text)


def test_keep_history_is_allowed_on_full_loads(tmp_path):
    write(tmp_path, "orders.yaml", VALID + "load:\n  mode: full\n  keep_history: true\n")
    assert load_table_specs(tmp_path)["orders"].load.keep_history is True
