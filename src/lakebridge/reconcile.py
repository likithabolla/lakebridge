"""Reconciliation: prove that the lake holds exactly what the source warehouse holds.

Every table is checked in two layers, with four kinds of check:

    bronze  must equal the source exactly
    silver  plus quarantine must equal the source (silver only trims spaces and sets bad rows aside)

    row_count   number of rows
    schema      column names and data types
    checksum    the sum of each numeric column listed in reconcile.checksum_columns
    row_values  every row, key by key: nothing missing, nothing extra, nothing changed

The row check recomputes a hash from the real column values on both sides. It does not trust the
_row_hash that bronze stored, so damage done to the data after loading is caught too.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import ops
from .bronze import AUDIT_COLUMNS, _read_source, jdbc_partitioning, row_hash_column, table_exists
from .config import AppConfig, TableSpec
from .db import connect
from .silver import trim_text
from .spark_session import FORMAT, get_spark

LAYERS = ("bronze", "silver")
IGNORED_COLUMNS = set(AUDIT_COLUMNS) | {"_silver_batch_id", "_silver_processed_at", "_failed_rules"}

SIMPLE_TYPES = {
    "integer": "int", "bigint": "bigint", "smallint": "smallint", "real": "float", "double precision": "double",
    "boolean": "boolean", "date": "date", "character varying": "string", "character": "string", "text": "string",
    "timestamp without time zone": "timestamp", "timestamp with time zone": "timestamp",
}


@dataclass
class Check:
    table: str
    layer: str
    check_type: str          # row_count | schema | checksum | row_values | availability | execution
    check_name: str
    status: str              # pass | fail | error
    source_value: str | None = None
    target_value: str | None = None
    difference: str | None = None
    tolerance: float | None = None
    details: dict = field(default_factory=dict)


class TargetMissing(Exception):
    """The lake table that should hold the data does not exist."""


# ---------- Small pure helpers (unit tested without Spark) ----------
def to_decimal(value) -> Decimal:
    if value is None:
        return Decimal(0)
    return value if isinstance(value, Decimal) else Decimal(str(value))


def compare_numbers(source, target, tolerance: float) -> tuple[bool, Decimal]:
    """(within tolerance?, target - source)"""
    difference = to_decimal(target) - to_decimal(source)
    return abs(difference) <= to_decimal(tolerance), difference


def expected_spark_type(data_type: str, precision: int | None, scale: int | None) -> str | None:
    """The Spark type a PostgreSQL column should have after a JDBC read (None if we do not know)."""
    if data_type == "numeric":
        return f"decimal({precision},{scale})" if precision is not None else "decimal(38,18)"
    return SIMPLE_TYPES.get(data_type)


def compare_schema(source: list[tuple[str, str | None, str]], target: list[tuple[str, str]]) -> dict:
    """source: (column, expected Spark type, PostgreSQL type); target: (column, Spark type)."""
    found = dict(target)
    source_names = [name for name, _, _ in source]
    missing = [n for n in source_names if n not in found]
    extra = [n for n, _ in target if n not in source_names]
    mismatched = [{"column": n, "expected": expected, "found": found[n], "source_type": pg}
                  for n, expected, pg in source if n in found and expected is not None and found[n] != expected]
    same_order = [n for n, _ in target if n in source_names] == [n for n in source_names if n in found]
    return {"missing": missing, "extra": extra, "mismatched": mismatched, "same_order": same_order}


def row_value_diff(source: DataFrame, target: DataFrame, keys: list[str], samples: int = 5) -> dict:
    """Compare two frames that each hold the key columns and a 'row_hash' column."""
    s = source.select(*keys, F.col("row_hash").alias("src_hash"))
    t = target.select(*keys, F.col("row_hash").alias("tgt_hash"))
    duplicate_keys = t.groupBy(*keys).count().where(F.col("count") > 1).count()

    kind = (F.when(F.col("tgt_hash").isNull(), "missing_in_target")
            .when(F.col("src_hash").isNull(), "extra_in_target")
            .when(F.col("src_hash") != F.col("tgt_hash"), "different_values"))
    problems = s.join(t, on=keys, how="full_outer").withColumn("kind", kind).where(F.col("kind").isNotNull())
    problems.persist()
    try:
        counts = {row["kind"]: row["n"] for row in problems.groupBy("kind").agg(F.count("*").alias("n")).collect()}
        examples = {
            name: [{k: row[k] for k in keys} for row in problems.where(F.col("kind") == name).select(*keys).limit(samples).collect()]
            for name in counts
        }
    finally:
        problems.unpersist()
    return {"missing_in_target": counts.get("missing_in_target", 0),
            "extra_in_target": counts.get("extra_in_target", 0),
            "different_values": counts.get("different_values", 0),
            "duplicate_keys_in_target": duplicate_keys, "examples": examples}


# ---------- Reading the two sides ----------
def source_column_info(conn, schema: str, table: str) -> list[tuple[str, str | None, str]]:
    rows = conn.execute(
        "SELECT column_name, data_type, numeric_precision, numeric_scale FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", (schema, table)).fetchall()
    return [(name, expected_spark_type(dtype, precision, scale), dtype) for name, dtype, precision, scale in rows]


def source_profile(conn, spec: TableSpec, sum_columns: list[str]) -> tuple[int, dict]:
    expressions = ["count(*)"] + [f"sum({c})" for c in sum_columns]
    row = conn.execute(f"SELECT {', '.join(expressions)} FROM {spec.source.db_schema}.{spec.source.table}").fetchone()
    return int(row[0]), {c: to_decimal(v) for c, v in zip(sum_columns, row[1:])}


def profile_frame(df: DataFrame, sum_columns: list[str]) -> tuple[int, dict]:
    aggregates = [F.count(F.lit(1)).alias("_n")] + [F.sum(F.col(c)).alias(c) for c in sum_columns]
    row = df.agg(*aggregates).first()
    return int(row["_n"]), {c: to_decimal(row[c]) for c in sum_columns}


@dataclass
class Target:
    parts: dict[str, DataFrame]                 # name -> frame ({'bronze': ...} or {'silver': ..., 'quarantine': ...})
    table_schema: list[tuple[str, str]]         # columns of the main lake table
    columns: list[str]                          # data columns present in every part


def load_target(spark: SparkSession, cfg: AppConfig, spec: TableSpec, layer: str, wanted: list[str]) -> Target:
    main_path = cfg.lake.path(layer, spec.table)
    if not table_exists(spark, main_path):
        raise TargetMissing(f"the {layer} table for {spec.table} does not exist (run the pipeline first)")
    main = spark.read.format(FORMAT).load(main_path)
    table_schema = [(f.name, f.dataType.simpleString()) for f in main.schema.fields]

    if layer == "bronze":
        if spec.load.keep_history:   # every run appended a snapshot: the latest one is what mirrors the source
            latest = main.agg(F.max_by("_batch_id", "_ingested_at")).first()[0]
            main = main.where(F.col("_batch_id") == latest)
        parts = {"bronze": main}
    else:
        parts = {"silver": main}
        quarantine_path = cfg.lake.path("quarantine", spec.table)
        if not table_exists(spark, quarantine_path):
            raise TargetMissing(f"the quarantine table for {spec.table} does not exist (run silver again)")
        parts["quarantine"] = spark.read.format(FORMAT).load(quarantine_path)

    columns = [c for c in wanted if all(c in frame.columns for frame in parts.values())]
    return Target({name: frame.select(*columns) for name, frame in parts.items()}, table_schema, columns)


# ---------- The checks for one table and layer ----------
def reconcile_table(spark: SparkSession, cfg: AppConfig, conn, spec: TableSpec, layer: str,
                    row_values: bool = True) -> list[Check]:
    rec, name = spec.reconcile, spec.table
    schema_info = source_column_info(conn, spec.source.db_schema, spec.source.table)
    if not schema_info:
        return [Check(name, layer, "availability", "source_table", "error",
                      details={"message": f"{spec.source.db_schema}.{spec.source.table} does not exist in the source"})]
    source_columns = [c for c, _, _ in schema_info]

    try:
        target = load_target(spark, cfg, spec, layer, source_columns)
    except TargetMissing as exc:
        return [Check(name, layer, "availability", "target_table", "error", details={"message": str(exc)})]

    checks: list[Check] = []
    sum_columns = list(rec.checksum_columns)
    present_sums = [c for c in sum_columns if c in target.columns]
    source_count, source_sums = source_profile(conn, spec, sum_columns)

    profiles = {part: profile_frame(frame, present_sums) for part, frame in target.parts.items()}
    target_count = sum(n for n, _ in profiles.values())
    target_sums = {c: sum((sums[c] for _, sums in profiles.values()), Decimal(0)) for c in present_sums}
    part_counts = {part: n for part, (n, _) in profiles.items()}

    if rec.count:
        difference = target_count - source_count
        checks.append(Check(name, layer, "row_count", "rows", "pass" if difference == 0 else "fail",
                            f"{source_count}", f"{target_count}", f"{difference}",
                            details={"target_parts": part_counts}))

    if rec.schema_parity:
        lake_columns = [(n, t) for n, t in target.table_schema if n not in IGNORED_COLUMNS]
        compared = compare_schema(schema_info, lake_columns)
        problem = compared["missing"] or compared["extra"] or compared["mismatched"]
        checks.append(Check(name, layer, "schema", "columns", "fail" if problem else "pass",
                            f"{len(source_columns)} columns", f"{len(lake_columns)} columns", details=compared))

    for column in sum_columns:
        if column not in target.columns:
            checks.append(Check(name, layer, "checksum", column, "fail", str(source_sums[column]), None, None,
                                rec.tolerance, {"message": f"column {column} is missing in the {layer} table"}))
            continue
        ok, difference = compare_numbers(source_sums[column], target_sums[column], rec.tolerance)
        checks.append(Check(name, layer, "checksum", column, "pass" if ok else "fail", str(source_sums[column]),
                            str(target_sums[column]), str(difference), rec.tolerance))

    if rec.row_values and row_values:
        checks.append(_row_values_check(spark, cfg, conn, spec, layer, target, schema_info, source_count))
    return checks


def _row_values_check(spark, cfg, conn, spec, layer, target: Target, schema_info, source_count: int) -> Check:
    keys = spec.source.primary_key
    source_columns = [c for c, _, _ in schema_info]
    missing_columns = [c for c in source_columns if c not in target.columns]
    if missing_columns:
        return Check(spec.table, layer, "row_values", "rows", "fail",
                     details={"message": f"cannot compare rows: the {layer} table is missing columns "
                                         f"{', '.join(missing_columns)}"})

    full_name = f"{spec.source.db_schema}.{spec.source.table}"
    options = jdbc_partitioning(conn, cfg, spec, {c: pg_type for c, _, pg_type in schema_info}, "", source_count)
    source_frame = _read_source(spark, cfg, f"SELECT * FROM {full_name}", options)
    if layer == "silver" and spec.silver.trim_strings:
        source_frame = trim_text(source_frame)       # silver trims text, so the source is trimmed the same way
    source_frame = source_frame.select(*keys, row_hash_column(source_columns).alias("row_hash"))

    target_frame = None
    for frame in target.parts.values():
        part = frame.select(*keys, row_hash_column(source_columns).alias("row_hash"))
        target_frame = part if target_frame is None else target_frame.unionByName(part)

    diff = row_value_diff(source_frame, target_frame, keys)
    problems = diff["missing_in_target"] + diff["extra_in_target"] + diff["different_values"] + diff["duplicate_keys_in_target"]
    diff["compared_source_rows"] = source_count
    return Check(spec.table, layer, "row_values", "rows", "pass" if problems == 0 else "fail",
                 f"{source_count} rows", f"{problems} problem(s)", None, None, diff)


# ---------- A whole run ----------
def new_recon_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def run_reconciliation(cfg: AppConfig, specs: dict[str, TableSpec], only: list[str] | None = None,
                       layers: tuple[str, ...] = LAYERS, row_values: bool = True,
                       recon_id: str | None = None, spark: SparkSession | None = None) -> dict:
    unknown = [t for t in (only or []) if t not in specs]
    if unknown:
        raise ValueError(f"unknown table(s): {', '.join(unknown)}. Known: {', '.join(specs)}")
    bad_layers = [x for x in layers if x not in LAYERS]
    if bad_layers:
        raise ValueError(f"unknown layer(s): {', '.join(bad_layers)}. Known: {', '.join(LAYERS)}")
    selected = {name: specs[name] for name in (only or specs)}
    recon_id = recon_id or new_recon_id()

    conn = connect(cfg)
    ops.ensure_schema(conn)
    ops.start_reconciliation(conn, recon_id)
    own_session = spark is None
    spark = spark or get_spark(cfg, "lakebridge-reconcile")
    print(f"Reconciliation {recon_id}: {len(selected)} table(s), layers {', '.join(layers)}")

    all_checks: list[Check] = []
    try:
        for name, spec in selected.items():
            for layer in layers:
                started = time.time()
                try:
                    checks = reconcile_table(spark, cfg, conn, spec, layer, row_values)
                except Exception as exc:   # one broken table must not stop the run
                    text = str(exc).strip()
                    checks = [Check(name, layer, "execution", "reconcile", "error",
                                    details={"message": text.splitlines()[0][:500] if text else type(exc).__name__})]
                for check in checks:
                    ops.save_check(conn, recon_id, check)
                all_checks += checks
                bad = sum(1 for c in checks if c.status != "pass")
                print(f"  {name:<10} {layer:<7} {len(checks) - bad}/{len(checks)} checks passed ({time.time() - started:.1f}s)")
        failed = sum(1 for c in all_checks if c.status != "pass")
        ops.finish_reconciliation(conn, recon_id, len(selected), len(all_checks), failed)
    finally:
        if own_session:
            spark.stop()
        conn.close()
    return {"recon_id": recon_id, "checks": all_checks, "tables": list(selected), "layers": list(layers),
            "total": len(all_checks), "failed": failed}


# ---------- Presentation ----------
def _cell(checks: list[Check]) -> str:
    if not checks:
        return "-"
    if any(c.status == "error" for c in checks):
        return "ERROR"
    return "PASS" if all(c.status == "pass" for c in checks) else "FAIL"


def format_matrix(result: dict) -> str:
    lines = [f"{'table':<10} {'layer':<7} {'rows':<6} {'schema':<7} {'sums':<6} {'values':<7} result"]
    for table in result["tables"]:
        for layer in result["layers"]:
            mine = [c for c in result["checks"] if c.table == table and c.layer == layer]
            by_type = lambda kind: [c for c in mine if c.check_type == kind]   # noqa: E731
            sums = by_type("checksum")
            sums_cell = "-" if not sums else f"{sum(1 for c in sums if c.status == 'pass')}/{len(sums)}"
            lines.append(f"{table:<10} {layer:<7} {_cell(by_type('row_count')):<6} {_cell(by_type('schema')):<7} "
                         f"{sums_cell:<6} {_cell(by_type('row_values')):<7} {_cell(mine)}")
    return "\n".join(lines)


def describe_problem(check) -> list[str]:
    """Plain-language lines for one failed check. Accepts a Check or a stored row of the same shape."""
    d = check.details or {}
    head = f"{check.table} / {check.layer} / {check.check_type}"
    if check.check_type in ("availability", "execution"):
        return [f"{head}: {d.get('message', 'could not be checked')}"]
    if check.check_type == "row_count":
        text = f"{head}: source has {int(check.source_value):,} rows, the {check.layer} table has {int(check.target_value):,} (difference {int(check.difference):+,})"
        parts = d.get("target_parts") or {}
        if len(parts) > 1:
            text += " [" + ", ".join(f"{k} {v:,}" for k, v in parts.items()) + "]"
        return [text]
    if check.check_type == "schema":
        lines = [f"{head}:"]
        if d.get("missing"):
            lines.append(f"    columns missing in the lake: {', '.join(d['missing'])}")
        if d.get("extra"):
            lines.append(f"    unexpected columns in the lake: {', '.join(d['extra'])}")
        for m in d.get("mismatched", []):
            lines.append(f"    {m['column']}: source type {m['source_type']} should be {m['expected']}, lake has {m['found']}")
        return lines
    if check.check_type == "checksum":
        if check.target_value is None:
            return [f"{head} / {check.check_name}: {d.get('message', 'column missing')}"]
        return [f"{head} / {check.check_name}: source sum {check.source_value}, lake sum {check.target_value} "
                f"(difference {Decimal(check.difference):+}, tolerance {check.tolerance})"]
    if check.check_type == "row_values":
        if d.get("message"):
            return [f"{head}: {d['message']}"]
        lines = [f"{head}: compared {d.get('compared_source_rows', 0):,} source rows"]
        labels = [("missing_in_target", "missing in the lake"), ("extra_in_target", "in the lake but not in the source"),
                  ("different_values", "present in both but with different values"),
                  ("duplicate_keys_in_target", "keys that appear more than once in the lake")]
        for key, label in labels:
            if d.get(key):
                example = (d.get("examples") or {}).get(key)
                suffix = f", for example {example[0]}" if example else ""
                lines.append(f"    {d[key]:,} {label}{suffix}")
        return lines
    return [f"{head}: {check.status}"]


def format_problems(checks) -> str:
    lines: list[str] = []
    for check in checks:
        if check.status != "pass":
            lines += describe_problem(check)
    return "\n".join(lines)


def checks_from_rows(rows) -> list[Check]:
    """Rebuild Check objects from rows read back from ops.reconciliation_results."""
    return [Check(table, layer, kind, name, status, source, target, difference,
                  float(tolerance) if tolerance is not None else None, details or {})
            for (table, layer, kind, name, status, source, target, difference, tolerance, details) in rows]
