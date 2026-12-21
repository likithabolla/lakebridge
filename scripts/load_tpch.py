"""Generate TPC-H data with DuckDB and load it into the PostgreSQL source warehouse.

    python scripts/load_tpch.py --scale 0.1            # about 600,000 lineitem rows
    python scripts/load_tpch.py --scale 1 --reset      # reload with about 6,000,000 rows
"""
import argparse
import sys
import tempfile
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from lakebridge.config import load_app_config  # noqa: E402
from lakebridge.db import connect  # noqa: E402

# Reference tables first, the largest last
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def build_duckdb(scale: float):
    """Create the TPC-H tables inside an in-memory DuckDB database."""
    duck = duckdb.connect()
    try:
        duck.execute("INSTALL tpch")   # downloads the extension the first time (needs internet)
        duck.execute("LOAD tpch")
    except duckdb.Error as exc:
        sys.exit(f"Could not load DuckDB's tpch extension: {exc}\n"
                 "The container needs internet access the first time it runs.")
    print(f"Generating TPC-H data (scale factor {scale})...")
    t0 = time.time()
    duck.execute(f"CALL dbgen(sf={scale})")
    print(f"  generated in {time.time() - t0:.1f}s")
    return duck


def export_tables(duck, outdir: Path) -> dict:
    """Write each table to a CSV file. Returns {table: (csv path, column names, row count)}."""
    files = {}
    for table in TABLES:
        path = outdir / f"{table}.csv"
        columns = [row[0] for row in duck.execute(f"DESCRIBE {table}").fetchall()]
        count = duck.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        duck.execute(f"COPY {table} TO '{path.as_posix()}' (FORMAT csv, HEADER false)")
        files[table] = (path, columns, count)
    return files


def load_postgres(connection, files: dict, reset: bool) -> bool:
    ok = True
    with connection.cursor() as cur:
        existing = {t: cur.execute(f"SELECT count(*) FROM tpch.{t}").fetchone()[0] for t in TABLES}
        if any(existing.values()):
            if not reset:
                sys.exit("The tpch tables already contain data. Run again with --reset to reload them.")
            print("Clearing the existing data...")
            cur.execute("TRUNCATE " + ", ".join(f"tpch.{t}" for t in TABLES))

        print(f"\n{'table':<10} {'expected':>10} {'loaded':>10} {'seconds':>8}")
        for table in TABLES:
            path, columns, expected = files[table]
            t0 = time.time()
            with cur.copy(f"COPY tpch.{table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)") as copy:
                with path.open("rb") as handle:
                    while chunk := handle.read(1 << 20):
                        copy.write(chunk)
            loaded = cur.execute(f"SELECT count(*) FROM tpch.{table}").fetchone()[0]
            cur.execute(f"ANALYZE tpch.{table}")
            status = "" if loaded == expected else "  MISMATCH"
            ok = ok and loaded == expected
            print(f"{table:<10} {expected:>10,} {loaded:>10,} {time.time() - t0:>8.1f}{status}")
    connection.commit()
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description="Load TPC-H data into the source warehouse")
    parser.add_argument("--scale", type=float, default=0.1, help="TPC-H scale factor (default 0.1)")
    parser.add_argument("--reset", action="store_true", help="delete existing data first")
    args = parser.parse_args()
    if args.scale <= 0:
        sys.exit("--scale must be greater than 0")

    cfg = load_app_config()
    connection = connect(cfg)
    connection.autocommit = False
    duck = build_duckdb(args.scale)
    with tempfile.TemporaryDirectory() as tmp:
        files = export_tables(duck, Path(tmp))
        ok = load_postgres(connection, files, args.reset)
    connection.close()
    print("\nLoad complete." if ok else "\nLoad finished with MISMATCHES. Run again with --reset.")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
