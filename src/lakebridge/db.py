"""Connection to the source warehouse."""
from __future__ import annotations

import os

import psycopg

from .config import AppConfig


def settings(cfg: AppConfig) -> dict:
    """Connection settings. LB_DB_HOST and LB_DB_PORT override the YAML (for runs outside Docker)."""
    source = cfg.source
    return {
        "host": os.environ.get("LB_DB_HOST", source.host),
        "port": int(os.environ.get("LB_DB_PORT", source.port)),
        "dbname": source.database,
        "user": source.user,
        "password": source.password(),
    }


def jdbc_url(cfg: AppConfig) -> str:
    s = settings(cfg)
    return f"jdbc:postgresql://{s['host']}:{s['port']}/{s['dbname']}"


def connect(cfg: AppConfig) -> psycopg.Connection:
    """Open a connection in autocommit mode."""
    return psycopg.connect(**settings(cfg), connect_timeout=10, autocommit=True)
