"""Connections and schema for the three stores.

PostgreSQL holds source metadata (API keys). DuckDB is the columnar analytics store.
Redis holds the ingest stream, the dedup set and the rate-limit buckets.
"""
import hashlib
import os

import duckdb
import psycopg
import redis

from .config import settings

DUCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id UUID PRIMARY KEY,
    source   VARCHAR NOT NULL,
    type     VARCHAR NOT NULL,
    ts       TIMESTAMPTZ NOT NULL,
    user_id  VARCHAR NOT NULL,
    value    DOUBLE,
    props    JSON,
    accepted_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL
);
"""

PG_SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
    name       TEXT PRIMARY KEY,
    key_sha256 TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def redis_client() -> redis.Redis:
    return redis.Redis.from_url(settings.redis_url, decode_responses=True)


def duck(path: str | None = None, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = path or settings.duckdb_path
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    con = duckdb.connect(path, read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")          # bucket keys and date math must not depend on the host TZ
    if not read_only:
        con.execute(DUCK_SCHEMA)
    return con


def pg() -> psycopg.Connection:
    con = psycopg.connect(settings.pg_dsn, autocommit=True)
    con.execute(PG_SCHEMA)
    return con


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def register_source(con: psycopg.Connection, name: str, key: str) -> None:
    con.execute(
        "INSERT INTO sources (name, key_sha256) VALUES (%s, %s) "
        "ON CONFLICT (name) DO UPDATE SET key_sha256 = EXCLUDED.key_sha256",
        (name, hash_key(key)),
    )


def source_for_key(con: psycopg.Connection, key: str) -> str | None:
    row = con.execute("SELECT name FROM sources WHERE key_sha256 = %s", (hash_key(key),)).fetchone()
    return row[0] if row else None
