"""Command line.

    python -m lakebridge list                 show the table specs
    python -m lakebridge validate             check the specs against the source database
    python -m lakebridge validate --offline   check the YAML only
"""
from __future__ import annotations

import argparse

import psycopg
from psycopg import sql

from .config import ConfigError, load_app_config, load_table_specs
from .db import connect

NUMERIC_TYPES = {"smallint", "integer", "bigint", "numeric", "real", "double precision"}


def _load():
    try:
        return load_app_config(), load_table_specs()
    except ConfigError as exc:
        print("Configuration problems:")
        for problem in exc.problems:
            print(f"  - {problem}")
        return None


def cmd_list(_args) -> int:
    loaded = _load()
    if not loaded:
        return 1
    _cfg, specs = loaded
    print(f"{'table':<10} {'source':<16} {'key':<24} {'mode':<6} {'schedule':<12} rules")
    for name, s in specs.items():
        source = f"{s.source.db_schema}.{s.source.table}"
        key = ",".join(s.source.primary_key)
        print(f"{name:<10} {source:<16} {key:<24} {s.load.mode:<6} {s.schedule:<12} {len(s.silver.rules)}")
    return 0


def _check_table(cur, spec) -> tuple[list[str], dict]:
    """Compare one spec with the real table. Returns (problems, facts)."""
    problems: list[str] = []
    facts = {"rows": None, "dupes": None, "violations": 0}
    schema, table = spec.source.db_schema, spec.source.table

    cur.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s",
        (schema, table),
    )
    columns = dict(cur.fetchall())
    if not columns:
        return [f"{schema}.{table} does not exist in the source database"], facts

    def need(column_list, label, numeric=False):
        for column in column_list:
            if column not in columns:
                problems.append(f"{label}: column '{column}' is not in {schema}.{table}")
            elif numeric and columns[column] not in NUMERIC_TYPES:
                problems.append(f"{label}: column '{column}' is {columns[column]}, not numeric")

    need(spec.source.primary_key, "source.primary_key")
    need(spec.silver.dedupe_by, "silver.dedupe_by")
    need(spec.reconcile.checksum_columns, "reconcile.checksum_columns", numeric=True)
    need(spec.load.partition_by, "load.partition_by")
    if spec.load.watermark_column:
        need([spec.load.watermark_column], "load.watermark_column")
    if problems:
        return problems, facts

    full_name = sql.Identifier(schema, table)
    key_columns = sql.SQL(", ").join(sql.Identifier(c) for c in spec.source.primary_key)

    cur.execute(sql.SQL("SELECT count(*) FROM {}").format(full_name))
    facts["rows"] = cur.fetchone()[0]

    # Is the declared key really unique in the source?
    cur.execute(sql.SQL("SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1) d")
                .format(full_name, key_columns))
    facts["dupes"] = cur.fetchone()[0]
    if facts["dupes"]:
        problems.append(f"the key ({', '.join(spec.source.primary_key)}) has {facts['dupes']} duplicated values")

    # How many rows break each silver rule? (zero on clean data)
    for rule in spec.silver.rules:
        try:
            cur.execute(sql.SQL("SELECT count(*) FROM {} WHERE NOT COALESCE(({}), false)")
                        .format(full_name, sql.SQL(rule.expression)))
            bad = cur.fetchone()[0]
        except psycopg.Error as exc:
            problems.append(f"rule '{rule.name}' could not be evaluated: {str(exc).splitlines()[0]}")
            continue
        facts["violations"] += bad
        if bad:
            problems.append(f"rule '{rule.name}' is broken by {bad} rows")
    return problems, facts


def cmd_validate(args) -> int:
    loaded = _load()
    if not loaded:
        return 1
    cfg, specs = loaded
    print(f"Loaded {len(specs)} table specs: {', '.join(specs)}")
    if args.offline:
        print("Offline mode: database checks skipped.")
        return 0

    try:
        connection = connect(cfg)
    except (psycopg.Error, ConfigError) as exc:
        print(f"Cannot connect to the source database: {exc}")
        return 1

    all_problems: list[str] = []
    print(f"\n{'table':<10} {'rows':>10} {'key dupes':>10} {'rule fails':>11}  status")
    with connection, connection.cursor() as cur:
        for name, spec in specs.items():
            problems, facts = _check_table(cur, spec)
            rows = "-" if facts["rows"] is None else f"{facts['rows']:,}"
            dupes = "-" if facts["dupes"] is None else facts["dupes"]
            print(f"{name:<10} {rows:>10} {dupes:>10} {facts['violations']:>11}  {'OK' if not problems else 'PROBLEM'}")
            all_problems += [f"{name}: {p}" for p in problems]

    if all_problems:
        print("\nProblems found:")
        for problem in all_problems:
            print(f"  - {problem}")
        return 1
    print("\nAll specs match the source database.")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="lakebridge")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="show the table specs").set_defaults(func=cmd_list)
    validate = commands.add_parser("validate", help="check the specs against the source database")
    validate.add_argument("--offline", action="store_true", help="check the YAML files only")
    validate.set_defaults(func=cmd_validate)
    args = parser.parse_args(argv)
    return args.func(args)
