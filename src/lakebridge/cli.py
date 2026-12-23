"""Command line.

    python -m lakebridge list                 show the table and gold specs
    python -m lakebridge validate             check the specs against the source database
    python -m lakebridge validate --offline   check the YAML only
    python -m lakebridge spark-check          test Java, Spark, the lake and the JDBC connection
    python -m lakebridge bronze               load the source tables into the bronze layer
    python -m lakebridge silver               clean, deduplicate and quarantine
    python -m lakebridge gold                 build the business tables
    python -m lakebridge pipeline             bronze, silver and gold in one go
    python -m lakebridge quarantine           show what was quarantined, and why
    python -m lakebridge show LAYER TABLE     print rows of a lake table (bronze, silver, quarantine or gold)
    python -m lakebridge runs                 show the run log
"""
from __future__ import annotations

import argparse

import psycopg
from psycopg import sql

from .config import ConfigError, load_app_config, load_gold_specs, load_table_specs
from .db import connect

NUMERIC_TYPES = {"smallint", "integer", "bigint", "numeric", "real", "double precision"}


def _load():
    """(config, table specs, gold specs), or None after printing what is wrong."""
    try:
        cfg = load_app_config()
        specs = load_table_specs()
        gold = load_gold_specs(tables=specs)
        return cfg, specs, gold
    except ConfigError as exc:
        print("Configuration problems:")
        for problem in exc.problems:
            print(f"  - {problem}")
        return None


def cmd_list(_args) -> int:
    loaded = _load()
    if not loaded:
        return 1
    _cfg, specs, gold = loaded
    print(f"{'table':<10} {'source':<16} {'key':<24} {'mode':<12} {'schedule':<12} rules")
    for name, s in specs.items():
        mode = s.load.mode + ("+history" if s.load.keep_history else "")
        print(f"{name:<10} {s.source.db_schema + '.' + s.source.table:<16} {','.join(s.source.primary_key):<24} "
              f"{mode:<12} {s.schedule:<12} {len(s.silver.rules)}")
    if gold:
        print(f"\n{'gold table':<26} depends on")
        for name, g in gold.items():
            print(f"{name:<26} {', '.join(g.depends_on)}")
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
    cfg, specs, gold = loaded
    print(f"Loaded {len(specs)} table specs ({', '.join(specs)}) and {len(gold)} gold specs")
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


def cmd_spark_check(_args) -> int:
    from .checks import run_checks
    return run_checks()


def cmd_bronze(args) -> int:
    from .bronze import run_bronze
    loaded = _load()
    if not loaded:
        return 1
    cfg, specs, _gold = loaded
    try:
        results = run_bronze(cfg, specs, args.tables or None, args.batch_id, args.full_refresh)
    except (ValueError, ConfigError, psycopg.Error) as exc:
        print(f"Cannot start the bronze load: {exc}")
        return 1
    print(f"\n{'table':<10} {'mode':<12} {'rows':>10} {'seconds':>8}  status")
    for r in results:
        rows = "-" if r["rows"] is None else f"{r['rows']:,}"
        print(f"{r['table']:<10} {r['mode']:<12} {rows:>10} {r['seconds']:>8.1f}  {r['status']}")
    total = sum(r["rows"] or 0 for r in results)
    seconds = sum(r["seconds"] for r in results)
    failed = [r for r in results if r["status"] != "success"]
    print(f"\n{len(results) - len(failed)} of {len(results)} tables loaded, {total:,} rows in {seconds:.1f}s")
    return 1 if failed else 0


def _print_silver(results) -> None:
    print(f"\n{'table':<10} {'bronze rows':>12} {'silver':>10} {'quarantined':>12} {'duplicates':>11} {'seconds':>8}  status")
    for r in results:
        i = r["info"]
        if r["status"] == "success":
            print(f"{r['table']:<10} {i['rows_read']:>12,} {i['rows_written']:>10,} {i['rows_quarantined']:>12,} "
                  f"{i['rows_deduplicated']:>11,} {r['seconds']:>8.1f}  success")
        else:
            print(f"{r['table']:<10} {'-':>12} {'-':>10} {'-':>12} {'-':>11} {r['seconds']:>8.1f}  failed")


def _print_gold(results) -> None:
    print(f"\n{'gold table':<26} {'rows':>8} {'seconds':>8}  status")
    for r in results:
        rows = f"{r['info']['rows_written']:,}" if r["status"] == "success" else "-"
        print(f"{r['table']:<26} {rows:>8} {r['seconds']:>8.1f}  {r['status']}")


def cmd_silver(args) -> int:
    from .silver import run_silver
    loaded = _load()
    if not loaded:
        return 1
    cfg, specs, _gold = loaded
    try:
        results = run_silver(cfg, specs, args.tables or None, args.batch_id)
    except (ValueError, ConfigError, psycopg.Error) as exc:
        print(f"Cannot start the silver build: {exc}")
        return 1
    _print_silver(results)
    return 1 if any(r["status"] != "success" for r in results) else 0


def cmd_gold(args) -> int:
    from .gold import run_gold
    loaded = _load()
    if not loaded:
        return 1
    cfg, _specs, gold = loaded
    try:
        results = run_gold(cfg, gold, args.tables or None, args.batch_id)
    except (ValueError, ConfigError, psycopg.Error) as exc:
        print(f"Cannot start the gold build: {exc}")
        return 1
    _print_gold(results)
    return 1 if any(r["status"] != "success" for r in results) else 0


def cmd_pipeline(args) -> int:
    from .pipeline import run_pipeline
    loaded = _load()
    if not loaded:
        return 1
    cfg, specs, gold = loaded
    unknown = [t for t in (args.tables or []) if t not in specs]
    if unknown:
        print(f"Unknown table(s): {', '.join(unknown)}. Known: {', '.join(specs)}")
        return 1
    try:
        outcome = run_pipeline(cfg, specs, gold, args.tables or None, args.full_refresh)
    except (ConfigError, psycopg.Error) as exc:
        print(f"Cannot start the pipeline: {exc}")
        return 1
    print(f"\n=== Pipeline summary, batch {outcome['batch_id']} ===")
    print(f"\nBRONZE  {'table':<10} {'rows':>10}  status")
    for r in outcome["bronze"]:
        rows = "-" if r["rows"] is None else f"{r['rows']:,}"
        print(f"        {r['table']:<10} {rows:>10}  {r['status']}")
    print("\nSILVER", end="")
    _print_silver(outcome["silver"])
    print("\nGOLD", end="")
    _print_gold(outcome["gold"])
    failed = outcome["failed"]
    print(f"\n{'All layers completed.' if not failed else str(len(failed)) + ' job(s) failed.'}")
    return 1 if failed or outcome["skipped_gold"] else 0


def cmd_quarantine(args) -> int:
    from .silver import quarantine_report
    from .spark_session import get_spark
    loaded = _load()
    if not loaded:
        return 1
    cfg, specs, _gold = loaded
    tables = args.tables or list(specs)
    unknown = [t for t in tables if t not in specs]
    if unknown:
        print(f"Unknown table(s): {', '.join(unknown)}. Known: {', '.join(specs)}")
        return 1
    spark = get_spark(cfg, "lakebridge-quarantine")
    try:
        for table in tables:
            try:
                counts, sample = quarantine_report(spark, cfg, table, args.limit)
            except RuntimeError as exc:
                print(f"{table}: {exc}")
                continue
            total = sum(n for _rule, n in counts)
            if not total:
                print(f"{table}: nothing quarantined")
                continue
            print(f"\n{table}: {total:,} quarantined row(s)")
            for rule, n in counts:
                print(f"  {rule:<28} {n:,}")
            sample.drop("_row_hash", "_ingested_at", "_batch_id", "_source_table", "_silver_batch_id",
                        "_silver_processed_at").show(truncate=False)
    finally:
        spark.stop()
    return 0


def cmd_show(args) -> int:
    from .bronze import table_exists
    from .spark_session import FORMAT, get_spark
    loaded = _load()
    if not loaded:
        return 1
    cfg = loaded[0]
    path = cfg.lake.path(args.layer, args.table)
    spark = get_spark(cfg, "lakebridge-show")
    try:
        if not table_exists(spark, path):
            print(f"There is no {args.layer} table called {args.table} ({path}).")
            return 1
        df = spark.read.format(FORMAT).load(path)
        print(f"{args.layer}/{args.table}: {df.count():,} rows, {len(df.columns)} columns")
        if args.columns:
            df = df.select(*args.columns)
        df.limit(args.limit).show(args.limit, truncate=False)
    finally:
        spark.stop()
    return 0


def cmd_runs(args) -> int:
    from . import ops
    loaded = _load()
    if not loaded:
        return 1
    cfg = loaded[0]
    try:
        conn = connect(cfg)
        ops.ensure_schema(conn)
        rows = ops.recent_runs(conn, args.limit)
    except (psycopg.Error, ConfigError) as exc:
        print(f"Cannot read the run log: {exc}")
        return 1
    if not rows:
        print("The run log is empty.")
        return 0
    print(f"{'id':>4} {'batch':<23} {'table':<24} {'layer':<7} {'status':<8} {'rows':>9} {'quar.':>7} {'dups':>8} {'secs':>6}")
    for (rid, batch, table, layer, _mode, status, _read, written, secs, _started, error, quar, dups) in rows:
        def n(value):
            return "-" if value is None else f"{value:,}"
        secs_text = "-" if secs is None else f"{float(secs):.1f}"
        print(f"{rid:>4} {batch:<23} {table:<24} {layer:<7} {status:<8} {n(written):>9} {n(quar):>7} {n(dups):>8} {secs_text:>6}")
        if error:
            print(f"       error: {error}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="lakebridge")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="show the table and gold specs").set_defaults(func=cmd_list)

    validate = commands.add_parser("validate", help="check the specs against the source database")
    validate.add_argument("--offline", action="store_true", help="check the YAML files only")
    validate.set_defaults(func=cmd_validate)

    commands.add_parser("spark-check", help="test Java, Spark, the lake and JDBC").set_defaults(func=cmd_spark_check)

    bronze = commands.add_parser("bronze", help="load source tables into the bronze layer")
    bronze.add_argument("--tables", nargs="+", metavar="TABLE", help="only these tables")
    bronze.add_argument("--batch-id", help="use this batch id instead of a generated one")
    bronze.add_argument("--full-refresh", action="store_true",
                        help="reload incremental tables from scratch and reset kept history")
    bronze.set_defaults(func=cmd_bronze)

    silver = commands.add_parser("silver", help="clean, deduplicate and quarantine")
    silver.add_argument("--tables", nargs="+", metavar="TABLE", help="only these tables")
    silver.add_argument("--batch-id")
    silver.set_defaults(func=cmd_silver)

    gold = commands.add_parser("gold", help="build the business tables")
    gold.add_argument("--tables", nargs="+", metavar="NAME", help="only these gold tables")
    gold.add_argument("--batch-id")
    gold.set_defaults(func=cmd_gold)

    pipeline = commands.add_parser("pipeline", help="bronze, silver and gold in one go")
    pipeline.add_argument("--tables", nargs="+", metavar="TABLE", help="only these source tables")
    pipeline.add_argument("--full-refresh", action="store_true")
    pipeline.set_defaults(func=cmd_pipeline)

    quarantine = commands.add_parser("quarantine", help="show quarantined rows and the rules they broke")
    quarantine.add_argument("--tables", nargs="+", metavar="TABLE")
    quarantine.add_argument("--limit", type=int, default=5, help="sample rows per table")
    quarantine.set_defaults(func=cmd_quarantine)

    show = commands.add_parser("show", help="print rows of a lake table")
    show.add_argument("layer", choices=["bronze", "silver", "quarantine", "gold"])
    show.add_argument("table")
    show.add_argument("--limit", type=int, default=10)
    show.add_argument("--columns", nargs="+", metavar="COLUMN", help="only these columns")
    show.set_defaults(func=cmd_show)

    runs = commands.add_parser("runs", help="show the run log")
    runs.add_argument("--limit", type=int, default=20)
    runs.set_defaults(func=cmd_runs)

    args = parser.parse_args(argv)
    return args.func(args)
