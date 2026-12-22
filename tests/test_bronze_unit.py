"""Small tests for bronze helpers. No Spark session and no database needed."""
import re

import pytest

from lakebridge.bronze import AUDIT_COLUMNS, new_batch_id, sql_literal


def test_batch_ids_look_right_and_differ():
    first, second = new_batch_id(), new_batch_id()
    assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{6}", first)
    assert first != second


@pytest.mark.parametrize("value,data_type,expected", [
    ("15000", "bigint", "15000"),
    ("-3", "integer", "-3"),
    ("12.50", "numeric", "12.50"),
    ("1996-01-02", "date", "DATE '1996-01-02'"),
    ("2026-12-21 10:30:00", "timestamp without time zone", "TIMESTAMP '2026-12-21 10:30:00'"),
    ("2026-12-21 10:30:00+00", "timestamp with time zone", "TIMESTAMPTZ '2026-12-21 10:30:00+00'"),
])
def test_watermark_literals(value, data_type, expected):
    assert sql_literal(value, data_type) == expected


@pytest.mark.parametrize("value,data_type", [
    ("1; DROP TABLE orders", "bigint"),
    ("abc", "integer"),
    ("1996-01-02'; --", "date"),
    ("x", "text"),
])
def test_unsafe_or_unsupported_watermarks_are_rejected(value, data_type):
    with pytest.raises(ValueError):
        sql_literal(value, data_type)


def test_audit_columns_are_prefixed_so_they_cannot_clash_with_source_columns():
    assert AUDIT_COLUMNS == ["_row_hash", "_ingested_at", "_batch_id", "_source_table"]
