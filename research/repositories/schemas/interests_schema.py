"""Schema and migration owner for ``interests.db``."""

from __future__ import annotations

import sqlite3

from research.repositories.schemas.common import (
    INTERESTS_TABLE_NAMES,
    DomainSchemaOwner,
    ensure_columns,
    exec_ddl_statements,
)

INTERESTS_SCHEMA_DDL = """\
-- REQ-13: 无风险利率序列 (仿 fx_series / fx_observations 模式)
CREATE TABLE IF NOT EXISTS risk_free_rate_series (
    series_id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL,
    rate_type TEXT NOT NULL,          -- e.g. china_treasury_yield / shibor
    tenor TEXT,                        -- e.g. 10Y / 3M / ON
    currency TEXT NOT NULL DEFAULT 'CNY',
    unit TEXT NOT NULL DEFAULT 'percent_annual',
    frequency TEXT NOT NULL DEFAULT 'daily',
    timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai',
    source_profile TEXT,
    source TEXT,
    source_mode TEXT,
    data_as_of TEXT,
    row_hash TEXT,
    row_version INTEGER NOT NULL DEFAULT 1,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE TABLE IF NOT EXISTS risk_free_rate_observations (
    series_id TEXT NOT NULL,
    observation_date TEXT NOT NULL,
    source_profile TEXT NOT NULL DEFAULT 'default',
    value REAL,
    revision_id TEXT NOT NULL DEFAULT 'latest',
    source TEXT,
    source_mode TEXT,
    data_as_of TEXT,
    row_hash TEXT,
    row_version INTEGER NOT NULL DEFAULT 1,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (series_id, observation_date, source_profile, revision_id),
    FOREIGN KEY (series_id) REFERENCES risk_free_rate_series(series_id),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_risk_free_obs_series_date
ON risk_free_rate_observations(series_id, observation_date);
"""

_ROW_META_COLUMNS: tuple[tuple[str, str], ...] = (
    ("row_hash", "row_hash TEXT"),
    ("row_version", "row_version INTEGER NOT NULL DEFAULT 1"),
)


def create_interests_schema(conn: sqlite3.Connection) -> int:
    """Create all tables and indexes owned exclusively by ``interests.db``."""
    return exec_ddl_statements(conn, INTERESTS_SCHEMA_DDL)


def migrate_interests_schema(conn: sqlite3.Connection) -> None:
    """Apply idempotent additive migrations owned by ``interests.db``."""
    for table_name in ("risk_free_rate_series", "risk_free_rate_observations"):
        ensure_columns(conn, table_name, _ROW_META_COLUMNS)


INTERESTS_SCHEMA_OWNER = DomainSchemaOwner(
    domain="interests",
    ddl=INTERESTS_SCHEMA_DDL,
    owned_tables=INTERESTS_TABLE_NAMES,
    migrate_fn=migrate_interests_schema,
)

__all__ = [
    "INTERESTS_SCHEMA_DDL",
    "INTERESTS_SCHEMA_OWNER",
    "create_interests_schema",
    "migrate_interests_schema",
]
