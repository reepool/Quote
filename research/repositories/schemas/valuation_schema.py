"""Schema and migration owner for ``valuation.db``."""

from __future__ import annotations

import sqlite3

from research.repositories.schemas.common import (
    VALUATION_TABLE_NAMES,
    DomainSchemaOwner,
    ensure_columns,
    exec_ddl_statements,
)

VALUATION_SCHEMA_DDL = """\
CREATE TABLE IF NOT EXISTS valuation_history (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT 'CNY',
    close_price REAL,
    market_cap REAL,
    float_market_cap REAL,
    pe_ratio REAL,
    pb_ratio REAL,
    ps_ratio REAL,
    pe_static REAL,
    pe_ttm REAL,
    pe_forward REAL,
    pb_mrq REAL,
    ps_static REAL,
    ps_ttm REAL,
    ps_forward REAL,
    calc_method TEXT NOT NULL,
    calc_version TEXT NOT NULL,
    parameter_hash TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    details_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, as_of_date, calc_method, calc_version, parameter_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_valuation_history_instrument
ON valuation_history(instrument_id, as_of_date, updated_at);

CREATE INDEX IF NOT EXISTS idx_valuation_history_exchange_date
ON valuation_history(exchange, as_of_date, instrument_id);

CREATE INDEX IF NOT EXISTS idx_valuation_history_ingestion_run
ON valuation_history(ingestion_run_id);

CREATE TABLE IF NOT EXISTS valuation_inputs (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT 'CNY',
    market_cap REAL,
    shares_outstanding REAL,
    float_market_cap REAL,
    float_shares REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    input_kind TEXT NOT NULL,
    unit TEXT,
    data_as_of TEXT NOT NULL,
    diagnostics_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, as_of_date, source, source_mode, input_kind),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_valuation_inputs_instrument
ON valuation_inputs(instrument_id, as_of_date, updated_at);
"""

_ROW_META_COLUMNS: tuple[tuple[str, str], ...] = (
    ("row_hash", "row_hash TEXT"),
    ("row_version", "row_version INTEGER NOT NULL DEFAULT 1"),
)

_VALUATION_HISTORY_EXTRA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("pe_static", "pe_static REAL"),
    ("pe_ttm", "pe_ttm REAL"),
    ("pe_forward", "pe_forward REAL"),
    ("pb_mrq", "pb_mrq REAL"),
    ("ps_static", "ps_static REAL"),
    ("ps_ttm", "ps_ttm REAL"),
    ("ps_forward", "ps_forward REAL"),
    ("float_market_cap", "float_market_cap REAL"),
)


def create_valuation_schema(conn: sqlite3.Connection) -> int:
    """Create all tables and indexes owned exclusively by ``valuation.db``."""
    return exec_ddl_statements(conn, VALUATION_SCHEMA_DDL)


def migrate_valuation_schema(conn: sqlite3.Connection) -> None:
    """Apply idempotent additive migrations owned by ``valuation.db``."""
    for table_name in ("valuation_inputs", "valuation_history"):
        ensure_columns(conn, table_name, _ROW_META_COLUMNS)
    ensure_columns(conn, "valuation_history", _VALUATION_HISTORY_EXTRA_COLUMNS)


VALUATION_SCHEMA_OWNER = DomainSchemaOwner(
    domain="valuation",
    ddl=VALUATION_SCHEMA_DDL,
    owned_tables=VALUATION_TABLE_NAMES,
    migrate_fn=migrate_valuation_schema,
)

__all__ = [
    "VALUATION_SCHEMA_DDL",
    "VALUATION_SCHEMA_OWNER",
    "create_valuation_schema",
    "migrate_valuation_schema",
]
