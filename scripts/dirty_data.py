"""Put realistic bad data into the source warehouse, and take it out again.

    python scripts/dirty_data.py inject     break a few rows so silver has something to quarantine
    python scripts/dirty_data.py restore    undo exactly what inject did
    python scripts/dirty_data.py status     show what is currently injected

What inject does:
    customer   2 customers get an unknown market segment (will be quarantined)
               1 customer gets spaces around the name (will be trimmed, not quarantined)
    lineitem   5 lines get a 50% discount, above the allowed 10% (will be quarantined)
    orders     4 NEW orders: two with a negative price, one with a bad status, one perfectly valid
Every change is recorded in ops.dirty_backup so that restore can reverse it.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from lakebridge.config import load_app_config  # noqa: E402
from lakebridge.db import connect  # noqa: E402

DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.dirty_backup (
    id             BIGSERIAL PRIMARY KEY,
    action         TEXT NOT NULL,        -- 'update' or 'insert'
    table_name     TEXT NOT NULL,
    key_text       TEXT NOT NULL,
    column_name    TEXT,
    original_value TEXT
);
"""


def count_backup(conn) -> int:
    return conn.execute("SELECT count(*) FROM ops.dirty_backup").fetchone()[0]


def update_with_backup(conn, table, key_column, key, column, new_value):
    """Change one value and remember the old one."""
    old = conn.execute(f"SELECT {column}::text FROM tpch.{table} WHERE {key_column} = %s::bigint", (key,)).fetchone()[0]
    conn.execute("INSERT INTO ops.dirty_backup (action, table_name, key_text, column_name, original_value) "
                 "VALUES ('update', %s, %s, %s, %s)", (table, str(key), column, old))
    conn.execute(f"UPDATE tpch.{table} SET {column} = %s WHERE {key_column} = %s::bigint", (new_value, key))


def inject(conn) -> int:
    if count_backup(conn):
        print("Dirty data is already injected. Run 'restore' first.")
        return 1

    # customers: two unknown segments, one padded name
    for key in (1, 2):
        update_with_backup(conn, "customer", "c_custkey", key, "c_mktsegment", "UNKNOWN")
    update_with_backup(conn, "customer", "c_custkey", 3, "c_name", "   Customer#padded   ")

    # lineitem: five lines with an impossible discount
    lines = conn.execute("SELECT l_orderkey, l_linenumber FROM tpch.lineitem ORDER BY l_orderkey, l_linenumber LIMIT 5").fetchall()
    for order_key, line_number in lines:
        old = conn.execute("SELECT l_discount::text FROM tpch.lineitem WHERE l_orderkey = %s AND l_linenumber = %s",
                           (order_key, line_number)).fetchone()[0]
        conn.execute("INSERT INTO ops.dirty_backup (action, table_name, key_text, column_name, original_value) "
                     "VALUES ('update', 'lineitem', %s, 'l_discount', %s)", (f"{order_key}|{line_number}", old))
        conn.execute("UPDATE tpch.lineitem SET l_discount = 0.50 WHERE l_orderkey = %s AND l_linenumber = %s",
                     (order_key, line_number))

    # orders: four new rows, copied from an existing order
    base = conn.execute("SELECT max(o_orderkey) FROM tpch.orders").fetchone()[0]
    new_orders = [(base + 1, "-50.00", "O"), (base + 2, "-1.00", "F"), (base + 3, "1234.56", "X"), (base + 4, "999.99", "O")]
    for key, price, status in new_orders:
        conn.execute(
            "INSERT INTO tpch.orders SELECT %s, o_custkey, %s, %s::numeric, o_orderdate, o_orderpriority, o_clerk, "
            "o_shippriority, o_comment FROM tpch.orders WHERE o_orderkey = (SELECT min(o_orderkey) FROM tpch.orders)",
            (key, status, price))
        conn.execute("INSERT INTO ops.dirty_backup (action, table_name, key_text) VALUES ('insert', 'orders', %s)",
                     (str(key),))
    print("Injected: 2 customers with an unknown segment, 1 padded customer name, "
          "5 lineitems with a 50% discount, 4 new orders (3 bad, 1 valid).")
    print("Now run:  python -m lakebridge pipeline")
    return 0


def restore(conn) -> int:
    rows = conn.execute("SELECT action, table_name, key_text, column_name, original_value "
                        "FROM ops.dirty_backup ORDER BY id DESC").fetchall()
    if not rows:
        print("Nothing to restore.")
        return 0
    for action, table, key_text, column, original in rows:
        if action == "insert":
            conn.execute(f"DELETE FROM tpch.{table} WHERE o_orderkey = %s::bigint", (key_text,))
        elif table == "lineitem":
            order_key, line_number = key_text.split("|")
            conn.execute(f"UPDATE tpch.lineitem SET {column} = %s::numeric WHERE l_orderkey = %s::bigint "
                         "AND l_linenumber = %s::int", (original, order_key, line_number))
        else:
            conn.execute(f"UPDATE tpch.{table} SET {column} = %s WHERE c_custkey = %s::bigint", (original, key_text))
    conn.execute("DELETE FROM ops.dirty_backup")
    print(f"Restored {len(rows)} change(s). The source is clean again.")
    print("Reload with:  python -m lakebridge pipeline --full-refresh   "
          "(a full refresh is needed because the incremental load never sees deleted orders)")
    return 0


def status(conn) -> int:
    rows = conn.execute("SELECT table_name, action, count(*) FROM ops.dirty_backup GROUP BY 1, 2 ORDER BY 1, 2").fetchall()
    if not rows:
        print("The source is clean (nothing injected).")
    for table, action, n in rows:
        print(f"  {table:<10} {action:<7} {n}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Inject or restore bad data in the source warehouse")
    parser.add_argument("action", choices=["inject", "restore", "status"])
    args = parser.parse_args()
    conn = connect(load_app_config())
    conn.execute(DDL)
    return {"inject": inject, "restore": restore, "status": status}[args.action](conn)


if __name__ == "__main__":
    raise SystemExit(main())
