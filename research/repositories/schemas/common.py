"""Shared DDL/migration helpers and table-ownership metadata for research schemas."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Callable, Iterable, Mapping, Optional, Sequence

from research.storage_schema_meta import (
    FINANCIAL_TABLE_NAMES,
    INTERESTS_TABLE_NAMES,
    RESEARCH_DB_DOMAINS,
    SCHEMA_META_TABLE_SQL,
    SHARED_ALL_SCOPE_TABLES,
    SHARED_AUDIT_DOMAINS,
    SHARED_AUDIT_SCOPE_TABLES,
    VALUATION_TABLE_NAMES,
    canonical_db_scope,
    is_schema_current,
    parse_db_scope_domains,
    record_schema_version,
    research_schema_version_for_scope,
    scope_includes_domain,
    split_sqlite_statements,
    statement_target_table,
    table_belongs_to_scope,
    table_domain,
)

# Ordered deterministically for reproducible initialization and migrations.
ORDERED_RESEARCH_DOMAINS: tuple[str, ...] = (
    "research",
    "financials",
    "valuation",
    "interests",
)

RESEARCH_LEGACY_VIEW_NAME = "company_commodity_exposures_legacy_compatibility"

# Complete list of tables owned exclusively by research.db (excluding shared tables).
RESEARCH_TABLE_NAMES: frozenset[str] = frozenset(
    {
        "analyst_forecasts",
        "announcement_audit",
        "announcement_audit_context",
        "announcement_scan_state",
        "business_profile_announcement_frontier",
        "business_profile_evidence",
        "business_profile_exceptions",
        "business_profile_operation_state",
        "business_profile_publication_manifests",
        "business_profile_readiness_blockers",
        "business_profile_review_audit",
        "business_profile_semantic_artifact_events",
        "business_profile_semantic_artifacts",
        "business_profile_semantic_runs",
        "business_profile_unit_catalog_versions",
        "business_profile_unit_rule_notifications",
        "business_profile_unit_rule_observations",
        "business_profile_unit_rules",
        "business_profile_work_items",
        "company_business_activities",
        "company_business_profile_events",
        "company_business_profile_regimes",
        "company_business_segments",
        "company_commodity_exposure_assumptions",
        "company_commodity_exposure_facts",
        "company_commodity_exposures",
        "company_operating_facts",
        "company_profiles",
        "company_supply_chain_relationships",
        "company_value_chain_roles",
        "industry_classification_history",
        "industry_component_sets",
        "industry_index_analysis_daily",
        "industry_memberships",
        "industry_official_classifications",
        "industry_official_code_mappings",
        "industry_source_files",
        "industry_taxonomy",
        "research_reports",
        "risk_snapshots",
        "sentiment_events",
        "shareholder_change_manifest",
        "shareholder_control_changes",
        "shareholder_snapshots",
        "technical_indicator_latest",
    }
)

DOMAIN_TABLE_OWNERS: Mapping[str, frozenset[str]] = {
    "research": RESEARCH_TABLE_NAMES,
    "financials": FINANCIAL_TABLE_NAMES,
    "valuation": VALUATION_TABLE_NAMES,
    "interests": INTERESTS_TABLE_NAMES,
}

SHARED_ALL_DDL = """
CREATE TABLE IF NOT EXISTS ingestion_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain TEXT NOT NULL,
    job_name TEXT NOT NULL,
    market TEXT,
    source TEXT,
    mode TEXT,
    status TEXT NOT NULL,
    shadow_mode INTEGER NOT NULL DEFAULT 1,
    started_at TEXT,
    completed_at TEXT,
    rows_written INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    metadata_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ingestion_runs_domain_status
ON ingestion_runs(domain, status);

CREATE INDEX IF NOT EXISTS idx_ingestion_runs_job_name
ON ingestion_runs(job_name, started_at);
"""

SHARED_AUDIT_DDL = """
CREATE TABLE IF NOT EXISTS raw_payload_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain TEXT NOT NULL,
    instrument_id TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id),
    UNIQUE(domain, instrument_id, source, payload_hash)
);

CREATE INDEX IF NOT EXISTS idx_raw_payload_domain_instrument
ON raw_payload_audit(domain, instrument_id, fetched_at);

CREATE INDEX IF NOT EXISTS idx_raw_payload_run_id
ON raw_payload_audit(ingestion_run_id);
"""


def sqlite_object_type(conn: sqlite3.Connection, object_name: str) -> Optional[str]:
    """Return SQLite object type (``'table'``, ``'view'``, etc.) or ``None``."""
    row = conn.execute(
        """
        SELECT type
        FROM sqlite_master
        WHERE name = ?
        ORDER BY type
        LIMIT 1
        """,
        (object_name,),
    ).fetchone()
    if row is None:
        return None
    return str(row["type"] if isinstance(row, sqlite3.Row) else row[0])


def _table_columns(conn: sqlite3.Connection, table_name: str) -> dict[str, dict[str, object]]:
    """Return column metadata keyed by column name for ``table_name``."""
    rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    columns: dict[str, dict[str, object]] = {}
    for row in rows:
        if isinstance(row, sqlite3.Row):
            name = str(row["name"])
            notnull = int(row["notnull"] or 0)
        else:
            name = str(row[1])
            notnull = int(row[3] or 0)
        columns[name] = {"name": name, "notnull": notnull}
    return columns


def ensure_column(
    conn: sqlite3.Connection,
    table_name: str,
    column_name: str,
    column_sql: str,
) -> bool:
    """Add ``column_sql`` to ``table_name`` if missing and target is not a view.

    Returns ``True`` when the column was added, ``False`` otherwise.
    """
    columns = _table_columns(conn, table_name)
    if column_name in columns or sqlite_object_type(conn, table_name) == "view":
        return False
    conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_sql}")
    return True


def ensure_columns(
    conn: sqlite3.Connection,
    table_name: str,
    columns: Sequence[tuple[str, str]],
) -> list[str]:
    """Add multiple columns to ``table_name`` when missing and return added names."""
    added: list[str] = []
    for column_name, column_sql in columns:
        if ensure_column(conn, table_name, column_name, column_sql):
            added.append(column_name)
    return added


def rename_column_if_needed(
    conn: sqlite3.Connection,
    table_name: str,
    old_column_name: str,
    new_column_name: str,
) -> bool:
    """Rename ``old_column_name`` to ``new_column_name`` when old exists and new does not."""
    columns = _table_columns(conn, table_name)
    if old_column_name in columns and new_column_name not in columns:
        conn.execute(
            f"ALTER TABLE {table_name} RENAME COLUMN "
            f"{old_column_name} TO {new_column_name}"
        )
        return True
    return False


def exec_ddl_statements(
    conn: sqlite3.Connection,
    sql_or_statements: str | Iterable[str],
) -> int:
    """Execute SQLite DDL statements in order (preserving triggers) and return count."""
    if isinstance(sql_or_statements, str):
        statements = split_sqlite_statements(sql_or_statements)
    else:
        statements = [stmt.strip() for stmt in sql_or_statements if stmt and stmt.strip()]
    for stmt in statements:
        conn.execute(stmt)
    return len(statements)


def shared_tables_for_scope(db_scope: str) -> frozenset[str]:
    """Return shared operational tables required by ``db_scope``."""
    domains = parse_db_scope_domains(db_scope)
    tables = set(SHARED_ALL_SCOPE_TABLES)
    if domains & SHARED_AUDIT_DOMAINS:
        tables.update(SHARED_AUDIT_SCOPE_TABLES)
    return frozenset(tables)


def expected_tables_for_scope(db_scope: str = "all") -> frozenset[str]:
    """Return owned tables + required shared tables + ``schema_meta`` for ``db_scope``."""
    domains = parse_db_scope_domains(db_scope)
    expected: set[str] = {"schema_meta"}
    expected.update(shared_tables_for_scope(db_scope))
    for domain in domains:
        expected.update(DOMAIN_TABLE_OWNERS[domain])
    return frozenset(expected)


def create_shared_tables_for_scope(conn: sqlite3.Connection, db_scope: str) -> int:
    """Create shared operational tables required by ``db_scope``."""
    executed = exec_ddl_statements(conn, SHARED_ALL_DDL)
    if parse_db_scope_domains(db_scope) & SHARED_AUDIT_DOMAINS:
        executed += exec_ddl_statements(conn, SHARED_AUDIT_DDL)
    return executed


@dataclass(frozen=True)
class DomainSchemaOwner:
    """Encapsulates DDL creation, additive migrations, and ownership for one research DB."""

    domain: str
    ddl: str
    owned_tables: frozenset[str]
    migrate_fn: Callable[[sqlite3.Connection], None]

    @property
    def schema_version(self) -> str:
        """Canonical ``schema_meta`` version string for this single-DB owner."""
        return research_schema_version_for_scope(self.domain)

    @property
    def shared_tables(self) -> frozenset[str]:
        """Required shared tables for this domain."""
        return shared_tables_for_scope(self.domain)

    @property
    def all_allowed_tables(self) -> frozenset[str]:
        """All tables permitted in this domain database including ``schema_meta``."""
        return self.owned_tables | self.shared_tables | frozenset({"schema_meta"})

    def create(self, conn: sqlite3.Connection) -> int:
        """Execute this domain's DDL statements and return the executed count."""
        return exec_ddl_statements(conn, self.ddl)

    def migrate(self, conn: sqlite3.Connection) -> None:
        """Apply idempotent additive migrations owned by this domain."""
        self.migrate_fn(conn)

    def initialize(
        self,
        conn: sqlite3.Connection,
        *,
        include_shared: bool = True,
        include_migrations: bool = False,
        record_version: bool = True,
        skip_if_current: bool = False,
    ) -> bool:
        """Initialize this domain database schema with optional ``schema_meta`` short-circuit."""
        if skip_if_current and is_schema_current(conn, self.schema_version):
            return False
        if include_shared:
            create_shared_tables_for_scope(conn, self.domain)
        self.create(conn)
        if include_migrations:
            self.migrate(conn)
        conn.execute(SCHEMA_META_TABLE_SQL)
        if record_version:
            record_schema_version(conn, self.schema_version)
        return True


__all__ = [
    "DOMAIN_TABLE_OWNERS",
    "DomainSchemaOwner",
    "FINANCIAL_TABLE_NAMES",
    "INTERESTS_TABLE_NAMES",
    "ORDERED_RESEARCH_DOMAINS",
    "RESEARCH_DB_DOMAINS",
    "RESEARCH_LEGACY_VIEW_NAME",
    "RESEARCH_TABLE_NAMES",
    "SCHEMA_META_TABLE_SQL",
    "SHARED_ALL_DDL",
    "SHARED_ALL_SCOPE_TABLES",
    "SHARED_AUDIT_DDL",
    "SHARED_AUDIT_DOMAINS",
    "SHARED_AUDIT_SCOPE_TABLES",
    "VALUATION_TABLE_NAMES",
    "canonical_db_scope",
    "create_shared_tables_for_scope",
    "ensure_column",
    "ensure_columns",
    "exec_ddl_statements",
    "expected_tables_for_scope",
    "is_schema_current",
    "parse_db_scope_domains",
    "record_schema_version",
    "rename_column_if_needed",
    "research_schema_version_for_scope",
    "scope_includes_domain",
    "shared_tables_for_scope",
    "split_sqlite_statements",
    "sqlite_object_type",
    "statement_target_table",
    "table_belongs_to_scope",
    "table_domain",
]
