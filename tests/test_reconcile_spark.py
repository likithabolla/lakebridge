"""The row-by-row comparison, tested on small DataFrames. Needs Spark, not a database."""
import pytest

from lakebridge.reconcile import row_value_diff

pytestmark = pytest.mark.spark


def frame(spark, rows):
    return spark.createDataFrame(rows, "id INT, row_hash STRING")


def test_identical_frames_have_no_differences(spark):
    rows = [(1, "a"), (2, "b"), (3, "c")]
    diff = row_value_diff(frame(spark, rows), frame(spark, rows), ["id"])
    assert (diff["missing_in_target"], diff["extra_in_target"], diff["different_values"],
            diff["duplicate_keys_in_target"]) == (0, 0, 0, 0)


def test_missing_extra_and_changed_rows(spark):
    source = frame(spark, [(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    target = frame(spark, [(1, "a"), (2, "CHANGED"), (4, "d"), (9, "z")])
    diff = row_value_diff(source, target, ["id"])
    assert diff["missing_in_target"] == 1 and diff["examples"]["missing_in_target"] == [{"id": 3}]
    assert diff["extra_in_target"] == 1 and diff["examples"]["extra_in_target"] == [{"id": 9}]
    assert diff["different_values"] == 1 and diff["examples"]["different_values"] == [{"id": 2}]


def test_duplicate_keys_in_the_target_are_counted(spark):
    source = frame(spark, [(1, "a"), (2, "b")])
    target = frame(spark, [(1, "a"), (2, "b"), (2, "b")])
    assert row_value_diff(source, target, ["id"])["duplicate_keys_in_target"] == 1


def test_composite_keys(spark):
    schema = "a INT, b INT, row_hash STRING"
    source = spark.createDataFrame([(1, 1, "x"), (1, 2, "y")], schema)
    target = spark.createDataFrame([(1, 1, "x"), (1, 2, "DIFFERENT")], schema)
    diff = row_value_diff(source, target, ["a", "b"])
    assert diff["different_values"] == 1 and diff["examples"]["different_values"] == [{"a": 1, "b": 2}]


def test_examples_are_limited(spark):
    source = frame(spark, [(i, "a") for i in range(50)])
    target = frame(spark, [])
    diff = row_value_diff(source, target, ["id"], samples=3)
    assert diff["missing_in_target"] == 50 and len(diff["examples"]["missing_in_target"]) == 3
