"""Schema and migration owner for ``financials.db``."""

from __future__ import annotations

import sqlite3

from research.repositories.schemas.common import (
    FINANCIAL_TABLE_NAMES,
    DomainSchemaOwner,
    ensure_columns,
    exec_ddl_statements,
    sqlite_object_type,
)

FINANCIALS_SCHEMA_DDL = """\
CREATE TABLE IF NOT EXISTS financial_summaries (
    instrument_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_date TEXT,
    pub_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    roe REAL,
    gross_margin REAL,
    net_margin REAL,
    current_ratio REAL,
    quick_ratio REAL,
    liability_to_asset REAL,
    yoy_asset REAL,
    yoy_equity REAL,
    yoy_net_profit REAL,
    cfo_to_revenue REAL,
    cfo_to_net_profit REAL,
    asset_turnover REAL,
    eps REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_summaries_exchange_source
ON financial_summaries(exchange, source, updated_at);

CREATE TABLE IF NOT EXISTS financial_disclosure_event_state (
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    announcement_id TEXT NOT NULL,
    symbol TEXT,
    exchange TEXT,
    status TEXT NOT NULL DEFAULT 'pending_recheck',
    classification TEXT NOT NULL,
    title TEXT,
    announcement_time TEXT,
    selection_reasons_json TEXT NOT NULL DEFAULT '[]',
    missing_fields_json TEXT NOT NULL DEFAULT '[]',
    first_pending_at TEXT,
    pending_recheck_until TEXT,
    processed_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period, announcement_id),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_disclosure_event_state_status
ON financial_disclosure_event_state(status, pending_recheck_until, updated_at);

CREATE TABLE IF NOT EXISTS financial_source_fact_comparison_results (
    run_id INTEGER,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    canonical_fact TEXT NOT NULL,
    record_kind TEXT NOT NULL,
    official_source TEXT,
    official_value REAL,
    fallback_source TEXT,
    fallback_value REAL,
    relative_diff REAL,
    detail_json TEXT NOT NULL DEFAULT '{}',
    compared_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period, canonical_fact, record_kind)
);

CREATE INDEX IF NOT EXISTS idx_fin_source_fact_comparison_run
ON financial_source_fact_comparison_results(run_id, record_kind);

CREATE TABLE IF NOT EXISTS financial_statements_raw (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    statement_type TEXT NOT NULL,
    report_period TEXT NOT NULL,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    statement_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, statement_type, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_statements_raw_instrument
ON financial_statements_raw(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_source_files (
    source_file_id TEXT PRIMARY KEY,
    instrument_id TEXT,
    symbol TEXT,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    filing_id TEXT,
    source_url TEXT,
    archive_path TEXT,
    content_hash TEXT,
    content_length INTEGER,
    published_at TEXT,
    downloaded_at TEXT,
    parser_version TEXT NOT NULL,
    parser_diagnostics_json TEXT NOT NULL DEFAULT '{}',
    schema_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    source_tier TEXT,
    status TEXT NOT NULL,
    supersedes_source_file_id TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_source_files_period
ON financial_source_files(exchange, report_period, source, updated_at);

CREATE INDEX IF NOT EXISTS idx_financial_source_files_annual_asset
ON financial_source_files(
    instrument_id, report_period, report_type, published_at, filing_id
);

CREATE TABLE IF NOT EXISTS financial_source_field_mappings (
    mapping_version TEXT NOT NULL,
    profile TEXT NOT NULL,
    canonical_fact TEXT NOT NULL,
    statement_family TEXT NOT NULL,
    sina_field TEXT NOT NULL,
    ths_metric TEXT NOT NULL,
    relationship TEXT NOT NULL,
    source_unit TEXT NOT NULL,
    canonical_unit TEXT NOT NULL,
    unit_multiplier REAL NOT NULL DEFAULT 1.0,
    value_type TEXT NOT NULL,
    approved_for_core INTEGER NOT NULL DEFAULT 0,
    semantic TEXT NOT NULL DEFAULT '',
    rejection_reason TEXT,
    mapping_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (mapping_version, profile, canonical_fact, sina_field, ths_metric),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_source_field_mappings_profile
ON financial_source_field_mappings(mapping_version, profile, approved_for_core);

CREATE TABLE IF NOT EXISTS financial_source_mapping_audits (
    audit_id TEXT PRIMARY KEY,
    mapping_version TEXT NOT NULL,
    profile TEXT NOT NULL,
    instrument_id TEXT,
    report_period TEXT,
    status TEXT NOT NULL,
    summary_json TEXT NOT NULL DEFAULT '{}',
    audit_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_source_mapping_audits_lookup
ON financial_source_mapping_audits(mapping_version, profile, instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_numeric_facts (
    source_file_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    fact_name TEXT NOT NULL,
    canonical_fact_name TEXT,
    canonical_statement_family TEXT,
    canonical_semantic TEXT,
    canonical_unit TEXT,
    canonical_version TEXT,
    taxonomy_namespace TEXT,
    context_id TEXT NOT NULL DEFAULT '',
    unit TEXT NOT NULL DEFAULT '',
    decimals TEXT,
    precision TEXT,
    period_start TEXT,
    period_end TEXT,
    instant TEXT,
    currency TEXT NOT NULL DEFAULT 'CNY',
    fact_value REAL,
    value_text TEXT,
    dimensions_hash TEXT NOT NULL DEFAULT '',
    dimensions_json TEXT NOT NULL DEFAULT '{}',
    parser_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    raw_fact_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_file_id, fact_name, context_id, unit, dimensions_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE TABLE IF NOT EXISTS financial_numeric_facts_hot (
    source_file_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    fact_name TEXT NOT NULL,
    canonical_fact_name TEXT,
    canonical_statement_family TEXT,
    canonical_semantic TEXT,
    canonical_unit TEXT,
    canonical_version TEXT,
    taxonomy_namespace TEXT,
    context_id TEXT NOT NULL DEFAULT '',
    unit TEXT NOT NULL DEFAULT '',
    decimals TEXT,
    precision TEXT,
    period_start TEXT,
    period_end TEXT,
    instant TEXT,
    currency TEXT NOT NULL DEFAULT 'CNY',
    fact_value REAL,
    value_text TEXT,
    dimensions_hash TEXT NOT NULL DEFAULT '',
    dimensions_json TEXT NOT NULL DEFAULT '{}',
    parser_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    raw_fact_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_file_id, fact_name, context_id, unit, dimensions_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_numeric_facts_hot_instrument
ON financial_numeric_facts_hot(instrument_id, report_period, fact_name);

CREATE TABLE IF NOT EXISTS financial_numeric_facts_history (
    source_file_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    fact_name TEXT NOT NULL,
    canonical_fact_name TEXT,
    canonical_statement_family TEXT,
    canonical_semantic TEXT,
    canonical_unit TEXT,
    canonical_version TEXT,
    taxonomy_namespace TEXT,
    context_id TEXT NOT NULL DEFAULT '',
    unit TEXT NOT NULL DEFAULT '',
    decimals TEXT,
    precision TEXT,
    period_start TEXT,
    period_end TEXT,
    instant TEXT,
    currency TEXT NOT NULL DEFAULT 'CNY',
    fact_value REAL,
    value_text TEXT,
    dimensions_hash TEXT NOT NULL DEFAULT '',
    dimensions_json TEXT NOT NULL DEFAULT '{}',
    parser_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    raw_fact_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_file_id, fact_name, context_id, unit, dimensions_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_numeric_facts_history_instrument
ON financial_numeric_facts_history(instrument_id, report_period, fact_name);

CREATE TABLE IF NOT EXISTS financial_facts (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    data_available_date TEXT,
    source_file_id TEXT,
    filing_id TEXT,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    revenue REAL,
    gross_profit REAL,
    operating_profit REAL,
    pre_tax_profit REAL,
    net_income REAL,
    operating_cf REAL,
    total_cf REAL,
    total_assets REAL,
    total_liabilities REAL,
    equity REAL,
    equity_total REAL,
    minority_equity REAL,
    current_assets REAL,
    current_liabilities REAL,
    inventory REAL,
    receivables REAL,
    fixed_assets REAL,
    intangible_assets REAL,
    shares_outstanding REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    facts_json TEXT NOT NULL,
    lineage_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_facts_instrument
ON financial_facts(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_core_facts_hot (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    data_available_date TEXT,
    source_file_id TEXT,
    filing_id TEXT,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    revenue REAL,
    gross_profit REAL,
    operating_profit REAL,
    pre_tax_profit REAL,
    net_income REAL,
    operating_cf REAL,
    total_cf REAL,
    total_assets REAL,
    total_liabilities REAL,
    equity REAL,
    equity_total REAL,
    minority_equity REAL,
    current_assets REAL,
    current_liabilities REAL,
    inventory REAL,
    receivables REAL,
    fixed_assets REAL,
    intangible_assets REAL,
    shares_outstanding REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    facts_json TEXT NOT NULL,
    lineage_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_core_facts_hot_instrument
ON financial_core_facts_hot(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_core_facts_history (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    report_type TEXT,
    statement_family TEXT,
    data_available_date TEXT,
    source_file_id TEXT,
    filing_id TEXT,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    revenue REAL,
    gross_profit REAL,
    operating_profit REAL,
    pre_tax_profit REAL,
    net_income REAL,
    operating_cf REAL,
    total_cf REAL,
    total_assets REAL,
    total_liabilities REAL,
    equity REAL,
    equity_total REAL,
    minority_equity REAL,
    current_assets REAL,
    current_liabilities REAL,
    inventory REAL,
    receivables REAL,
    fixed_assets REAL,
    intangible_assets REAL,
    shares_outstanding REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    facts_json TEXT NOT NULL,
    lineage_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_core_facts_history_instrument
ON financial_core_facts_history(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_indicator_snapshots (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    gross_margin REAL,
    operating_margin REAL,
    net_margin REAL,
    roe REAL,
    roa REAL,
    current_ratio REAL,
    quick_ratio REAL,
    asset_liability_ratio REAL,
    revenue_per_share REAL,
    operating_cf_to_revenue REAL,
    operating_cf_to_net_income REAL,
    book_value_per_share REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    indicators_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_indicator_snapshots_instrument
ON financial_indicator_snapshots(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_indicator_snapshots_hot (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    gross_margin REAL,
    operating_margin REAL,
    net_margin REAL,
    roe REAL,
    roa REAL,
    current_ratio REAL,
    quick_ratio REAL,
    asset_liability_ratio REAL,
    revenue_per_share REAL,
    operating_cf_to_revenue REAL,
    operating_cf_to_net_income REAL,
    book_value_per_share REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    indicators_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_indicator_snapshots_hot_instrument
ON financial_indicator_snapshots_hot(instrument_id, report_period, updated_at);

CREATE TABLE IF NOT EXISTS financial_indicator_snapshots_history (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    report_period TEXT NOT NULL,
    publish_date TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT NOT NULL DEFAULT 'CNY',
    schema_version TEXT NOT NULL,
    gross_margin REAL,
    operating_margin REAL,
    net_margin REAL,
    roe REAL,
    roa REAL,
    current_ratio REAL,
    quick_ratio REAL,
    asset_liability_ratio REAL,
    revenue_per_share REAL,
    operating_cf_to_revenue REAL,
    operating_cf_to_net_income REAL,
    book_value_per_share REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    indicators_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);

CREATE INDEX IF NOT EXISTS idx_financial_indicator_snapshots_history_instrument
ON financial_indicator_snapshots_history(instrument_id, report_period, updated_at);
"""

_ROW_META_COLUMNS: tuple[tuple[str, str], ...] = (
    ("row_hash", "row_hash TEXT"),
    ("row_version", "row_version INTEGER NOT NULL DEFAULT 1"),
)

_EQUITY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("equity_total", "equity_total REAL"),
    ("minority_equity", "minority_equity REAL"),
)

_FINANCIAL_FACTS_LINEAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("report_type", "report_type TEXT"),
    ("statement_family", "statement_family TEXT"),
    ("data_available_date", "data_available_date TEXT"),
    ("source_file_id", "source_file_id TEXT"),
    ("filing_id", "filing_id TEXT"),
    ("lineage_json", "lineage_json TEXT NOT NULL DEFAULT '{}'"),
)

_SOURCE_FILE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("source_tier", "source_tier TEXT"),
    ("supersedes_source_file_id", "supersedes_source_file_id TEXT"),
)

_CANONICAL_NUMERIC_FACT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("canonical_fact_name", "canonical_fact_name TEXT"),
    ("canonical_statement_family", "canonical_statement_family TEXT"),
    ("canonical_semantic", "canonical_semantic TEXT"),
    ("canonical_unit", "canonical_unit TEXT"),
    ("canonical_version", "canonical_version TEXT"),
)


def create_financials_schema(conn: sqlite3.Connection) -> int:
    """Create all tables and indexes owned exclusively by ``financials.db``."""
    return exec_ddl_statements(conn, FINANCIALS_SCHEMA_DDL)


def migrate_financials_schema(conn: sqlite3.Connection) -> None:
    """Apply idempotent additive migrations owned by ``financials.db``."""
    for table_name in (
        "financial_facts",
        "financial_core_facts_hot",
        "financial_core_facts_history",
        "financial_numeric_facts",
        "financial_numeric_facts_hot",
        "financial_numeric_facts_history",
    ):
        ensure_columns(conn, table_name, _ROW_META_COLUMNS)

    for table_name in (
        "financial_facts",
        "financial_core_facts_hot",
        "financial_core_facts_history",
    ):
        ensure_columns(conn, table_name, _EQUITY_COLUMNS)

    ensure_columns(conn, "financial_source_files", _SOURCE_FILE_COLUMNS)
    ensure_columns(conn, "financial_facts", _FINANCIAL_FACTS_LINEAGE_COLUMNS)

    for table_name in (
        "financial_numeric_facts",
        "financial_numeric_facts_hot",
        "financial_numeric_facts_history",
    ):
        ensure_columns(conn, table_name, _CANONICAL_NUMERIC_FACT_COLUMNS)

    if sqlite_object_type(conn, "financial_numeric_facts") == "table":
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_financial_numeric_facts_canonical
            ON financial_numeric_facts(instrument_id, report_period, canonical_fact_name)
            """
        )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_financial_numeric_facts_hot_canonical
        ON financial_numeric_facts_hot(instrument_id, report_period, canonical_fact_name)
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_financial_numeric_facts_history_canonical
        ON financial_numeric_facts_history(instrument_id, report_period, canonical_fact_name)
        """
    )


FINANCIALS_SCHEMA_OWNER = DomainSchemaOwner(
    domain="financials",
    ddl=FINANCIALS_SCHEMA_DDL,
    owned_tables=FINANCIAL_TABLE_NAMES,
    migrate_fn=migrate_financials_schema,
)

__all__ = [
    "FINANCIALS_SCHEMA_DDL",
    "FINANCIALS_SCHEMA_OWNER",
    "create_financials_schema",
    "migrate_financials_schema",
]
