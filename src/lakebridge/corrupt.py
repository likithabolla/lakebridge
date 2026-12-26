"""Deliberately damage a lake table, to show that reconciliation notices. For demos and tests only."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, StringType

from .bronze import _write
from .spark_session import FORMAT


def _rewrite(spark: SparkSession, path: str, build) -> None:
    """Replace a table with a changed copy of itself. Goes through a temporary folder, because a table
    cannot safely be overwritten while it is still being read."""
    out = build(spark.read.format(FORMAT).load(path))
    temp = path.rstrip("/") + "__rewrite"
    _write(out, temp, "overwrite", [])
    _write(spark.read.format(FORMAT).load(temp), path, "overwrite", [])
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(temp)
    hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(hadoop_path, True)


def _numbered(df: DataFrame, keys: list[str]) -> DataFrame:
    return df.withColumn("_rn", F.row_number().over(Window.orderBy(*keys)))


def delete_rows(spark: SparkSession, path: str, keys: list[str], count: int) -> None:
    """Remove the first `count` rows (ordered by key)."""
    _rewrite(spark, path, lambda df: _numbered(df, keys).where(F.col("_rn") > count).drop("_rn"))


def alter_values(spark: SparkSession, path: str, keys: list[str], column: str, count: int,
                 amount: float = 1) -> None:
    """Change one column in the first `count` rows: add `amount` to numbers, append '!' to text."""
    def build(df: DataFrame) -> DataFrame:
        dtype = df.schema[column].dataType
        if isinstance(dtype, NumericType):
            changed = (F.col(column) + F.lit(amount)).cast(dtype)
        elif isinstance(dtype, StringType):
            changed = F.concat(F.col(column), F.lit("!"))
        else:
            raise ValueError(f"cannot alter a column of type {dtype.simpleString()}")
        return (_numbered(df, keys)
                .withColumn(column, F.when(F.col("_rn") <= count, changed).otherwise(F.col(column)))
                .drop("_rn"))
    _rewrite(spark, path, build)


def duplicate_rows(spark: SparkSession, path: str, keys: list[str], count: int) -> None:
    """Add a second copy of the first `count` rows."""
    def build(df: DataFrame) -> DataFrame:
        copies = _numbered(df, keys).where(F.col("_rn") <= count).drop("_rn")
        return df.unionByName(copies)
    _rewrite(spark, path, build)


def drop_column(spark: SparkSession, path: str, column: str) -> None:
    """Remove a column (schema drift)."""
    _rewrite(spark, path, lambda df: df.drop(column))
