"""Operational metadata: the run log, kept in PostgreSQL (schema 'ops')."""
from __future__ import annotations

DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.ingestion_runs (
    id                BIGSERIAL PRIMARY KEY,
    batch_id          TEXT NOT NULL,
    table_name        TEXT NOT NULL,
    layer             TEXT NOT NULL,
    status            TEXT NOT NULL,
    load_mode         TEXT,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    rows_read         BIGINT,
    rows_written      BIGINT,
    watermark_value   TEXT,
    duration_seconds  NUMERIC(10, 2),
    error             TEXT
);
ALTER TABLE ops.ingestion_runs ADD COLUMN IF NOT EXISTS rows_quarantined BIGINT;
ALTER TABLE ops.ingestion_runs ADD COLUMN IF NOT EXISTS rows_deduplicated BIGINT;
CREATE INDEX IF NOT EXISTS ingestion_runs_lookup
    ON ops.ingestion_runs (table_name, layer, status, id);
"""


def ensure_schema(conn) -> None:
    conn.execute(DDL)


def start_run(conn, batch_id: str, table: str, layer: str, load_mode: str) -> int:
    row = conn.execute(
        "INSERT INTO ops.ingestion_runs (batch_id, table_name, layer, status, load_mode) "
        "VALUES (%s, %s, %s, 'running', %s) RETURNING id",
        (batch_id, table, layer, load_mode),
    ).fetchone()
    return row[0]


def finish_run(conn, run_id: int, status: str, rows_read=None, rows_written=None,
               watermark=None, error=None, rows_quarantined=None, rows_deduplicated=None) -> None:
    conn.execute(
        "UPDATE ops.ingestion_runs SET status = %s, finished_at = now(), rows_read = %s, "
        "rows_written = %s, watermark_value = %s, error = %s, "
        "rows_quarantined = %s, rows_deduplicated = %s, "
        "duration_seconds = round(extract(epoch FROM (now() - started_at))::numeric, 2) "
        "WHERE id = %s",
        (status, rows_read, rows_written, watermark, error, rows_quarantined, rows_deduplicated, run_id),
    )


def last_watermark(conn, table: str, layer: str = "bronze"):
    """High watermark of the last successful load, or None if there has not been one."""
    row = conn.execute(
        "SELECT watermark_value FROM ops.ingestion_runs "
        "WHERE table_name = %s AND layer = %s AND status = 'success' AND watermark_value IS NOT NULL "
        "ORDER BY id DESC LIMIT 1",
        (table, layer),
    ).fetchone()
    return row[0] if row else None


def recent_runs(conn, limit: int = 20):
    return conn.execute(
        "SELECT id, batch_id, table_name, layer, load_mode, status, rows_read, rows_written, "
        "duration_seconds, started_at, error, rows_quarantined, rows_deduplicated "
        "FROM ops.ingestion_runs ORDER BY id DESC LIMIT %s",
        (limit,),
    ).fetchall()
