"""Connection to the source warehouse."""
from __future__ import annotations

import os

import psycopg

from .config import AppConfig


def connect(cfg: AppConfig) -> psycopg.Connection:
    """Open a connection. LB_DB_HOST and LB_DB_PORT override the YAML (for runs outside Docker)."""
    source = cfg.source
    return psycopg.connect(
        host=os.environ.get("LB_DB_HOST", source.host),
        port=int(os.environ.get("LB_DB_PORT", source.port)),
        dbname=source.database,
        user=source.user,
        password=source.password(),
        connect_timeout=10,
        autocommit=True,
    )
