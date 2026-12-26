"""Pure-logic tests for reconciliation. No Spark and no database."""
from decimal import Decimal

import pytest

from lakebridge.reconcile import (Check, compare_numbers, compare_schema, describe_problem, expected_spark_type,
                                  format_matrix, to_decimal)


# ---------- numbers ----------
@pytest.mark.parametrize("value,expected", [(None, Decimal(0)), (5, Decimal(5)), (Decimal("1.50"), Decimal("1.50")),
                                            (0.1, Decimal("0.1"))])
def test_to_decimal(value, expected):
    assert to_decimal(value) == expected


def test_exact_match_passes():
    ok, difference = compare_numbers(Decimal("100.50"), Decimal("100.50"), 0)
    assert ok and difference == 0


def test_any_difference_fails_with_zero_tolerance():
    ok, difference = compare_numbers(Decimal("100.00"), Decimal("100.01"), 0)
    assert not ok and difference == Decimal("0.01")


def test_tolerance_allows_small_differences_in_both_directions():
    assert compare_numbers(100, 100.4, 0.5)[0]
    assert compare_numbers(100, 99.6, 0.5)[0]
    assert not compare_numbers(100, 100.6, 0.5)[0]


def test_an_empty_table_sums_to_zero():
    assert compare_numbers(None, Decimal(0), 0)[0]


# ---------- types ----------
@pytest.mark.parametrize("pg_type,precision,scale,expected", [
    ("integer", 32, 0, "int"), ("bigint", 64, 0, "bigint"), ("numeric", 15, 2, "decimal(15,2)"),
    ("character varying", None, None, "string"), ("date", None, None, "date"), ("boolean", None, None, "boolean"),
    ("numeric", None, None, "decimal(38,18)"), ("jsonb", None, None, None),
])
def test_expected_spark_types(pg_type, precision, scale, expected):
    assert expected_spark_type(pg_type, precision, scale) == expected


# ---------- schema ----------
SOURCE = [("id", "bigint", "bigint"), ("name", "string", "character varying"), ("amount", "decimal(10,2)", "numeric")]


def test_identical_schemas():
    result = compare_schema(SOURCE, [("id", "bigint"), ("name", "string"), ("amount", "decimal(10,2)")])
    assert result == {"missing": [], "extra": [], "mismatched": [], "same_order": True}


def test_missing_extra_and_changed_columns():
    result = compare_schema(SOURCE, [("id", "int"), ("amount", "decimal(10,2)"), ("surprise", "string")])
    assert result["missing"] == ["name"]
    assert result["extra"] == ["surprise"]
    assert result["mismatched"] == [{"column": "id", "expected": "bigint", "found": "int", "source_type": "bigint"}]


def test_column_order_is_reported_but_is_not_a_difference_in_content():
    result = compare_schema(SOURCE, [("amount", "decimal(10,2)"), ("id", "bigint"), ("name", "string")])
    assert result["same_order"] is False
    assert not (result["missing"] or result["extra"] or result["mismatched"])


def test_unknown_source_types_are_not_flagged():
    result = compare_schema([("data", None, "jsonb")], [("data", "string")])
    assert result["mismatched"] == []


# ---------- wording of problems ----------
def check(kind, **kwargs):
    defaults = dict(table="supplier", layer="silver", check_type=kind, check_name="x", status="fail")
    return Check(**{**defaults, **kwargs})


def test_row_count_problem_text():
    text = describe_problem(check("row_count", source_value="100", target_value="95", difference="-5",
                                  details={"target_parts": {"silver": 90, "quarantine": 5}}))[0]
    assert "100 rows" in text and "95" in text and "-5" in text and "quarantine 5" in text


def test_checksum_problem_text():
    text = describe_problem(check("checksum", check_name="s_acctbal", source_value="10.00", target_value="12.50",
                                  difference="2.50", tolerance=0.0))[0]
    assert "s_acctbal" in text and "+2.50" in text


def test_row_value_problem_text_names_an_example():
    lines = describe_problem(check("row_values", details={
        "compared_source_rows": 100, "missing_in_target": 3, "extra_in_target": 0, "different_values": 1,
        "duplicate_keys_in_target": 0, "examples": {"missing_in_target": [{"id": 7}]}}))
    joined = "\n".join(lines)
    assert "3 missing in the lake" in joined and "{'id': 7}" in joined and "1 present in both" in joined


def test_schema_problem_text():
    text = "\n".join(describe_problem(check("schema", details={
        "missing": ["a"], "extra": ["b"], "mismatched": [{"column": "c", "expected": "int", "found": "string",
                                                           "source_type": "integer"}]})))
    assert "missing in the lake: a" in text and "unexpected columns in the lake: b" in text and "c:" in text


def test_missing_table_text():
    assert "does not exist" in describe_problem(check("availability", status="error",
                                                      details={"message": "the silver table does not exist"}))[0]


# ---------- summary matrix ----------
def passing(kind, name="x"):
    return Check("t", "bronze", kind, name, "pass")


def test_matrix_summarises_each_layer():
    checks = [passing("row_count"), passing("schema"), passing("checksum", "a"),
              Check("t", "bronze", "checksum", "b", "fail"), passing("row_values")]
    text = format_matrix({"tables": ["t"], "layers": ["bronze"], "checks": checks})
    row = text.splitlines()[1]
    assert "1/2" in row and row.rstrip().endswith("FAIL")


def test_matrix_shows_errors_and_unconfigured_checks():
    checks = [Check("t", "bronze", "availability", "target_table", "error")]
    row = format_matrix({"tables": ["t"], "layers": ["bronze"], "checks": checks}).splitlines()[1]
    assert row.rstrip().endswith("ERROR")
