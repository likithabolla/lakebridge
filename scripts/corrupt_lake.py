"""Damage a lake table on purpose, so you can watch reconciliation catch it.

    python scripts/corrupt_lake.py delete     --layer silver --table supplier --rows 5
    python scripts/corrupt_lake.py alter      --layer bronze --table supplier --column s_acctbal --rows 3 --amount 100
    python scripts/corrupt_lake.py alter      --layer silver --table supplier --column s_name --rows 2
    python scripts/corrupt_lake.py duplicate  --layer bronze --table region --rows 2
    python scripts/corrupt_lake.py drop-column --layer silver --table region --column r_comment

Repair everything afterwards with:  python -m lakebridge pipeline --full-refresh
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from lakebridge import corrupt  # noqa: E402
from lakebridge.bronze import table_exists  # noqa: E402
from lakebridge.config import load_app_config, load_table_specs  # noqa: E402
from lakebridge.spark_session import get_spark  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Damage a lake table on purpose")
    parser.add_argument("action", choices=["delete", "alter", "duplicate", "drop-column"])
    parser.add_argument("--layer", required=True, choices=["bronze", "silver", "quarantine"])
    parser.add_argument("--table", required=True)
    parser.add_argument("--rows", type=int, default=3, help="how many rows to affect")
    parser.add_argument("--column", help="column to alter or drop")
    parser.add_argument("--amount", type=float, default=1, help="number added by 'alter' on numeric columns")
    args = parser.parse_args()

    cfg, specs = load_app_config(), load_table_specs()
    if args.table not in specs:
        sys.exit(f"Unknown table '{args.table}'. Known: {', '.join(specs)}")
    if args.action in ("alter", "drop-column") and not args.column:
        sys.exit(f"'{args.action}' needs --column")
    keys = specs[args.table].source.primary_key
    path = cfg.lake.path(args.layer, args.table)

    spark = get_spark(cfg, "lakebridge-corrupt")
    try:
        if not table_exists(spark, path):
            sys.exit(f"There is no {args.layer} table for {args.table}. Run the pipeline first.")
        if args.action == "delete":
            corrupt.delete_rows(spark, path, keys, args.rows)
            print(f"Deleted the first {args.rows} row(s) of {args.layer}/{args.table}.")
        elif args.action == "alter":
            corrupt.alter_values(spark, path, keys, args.column, args.rows, args.amount)
            print(f"Changed {args.column} in the first {args.rows} row(s) of {args.layer}/{args.table}.")
        elif args.action == "duplicate":
            corrupt.duplicate_rows(spark, path, keys, args.rows)
            print(f"Duplicated the first {args.rows} row(s) of {args.layer}/{args.table}.")
        else:
            corrupt.drop_column(spark, path, args.column)
            print(f"Dropped column {args.column} from {args.layer}/{args.table}.")
    finally:
        spark.stop()
    print("Now run:  python -m lakebridge reconcile")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
