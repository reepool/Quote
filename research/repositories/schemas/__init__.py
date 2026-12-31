"""Scoped schema and migration owners for the four research SQLite databases."""

from __future__ import annotations

import sqlite3
from typing import Mapping

from research.repositories.schemas.common import (
    DOMAIN_TABLE_OWNERS,
    ORDERED_RESEARCH_DOMAINS,
    RESEARCH_LEGACY_VIEW_NAME,
    RESEARCH_TABLE_NAMES,
    SCHEMA_META_TABLE_SQL,
    SHARED_ALL_DDL,
    SHARED_AUDIT_DDL,
    DomainSchemaOwner,
    canonical_db_scope,
    create_shared_tables_for_scope,
    ensure_column,
    ensure_columns,
    exec_ddl_statements,
    expected_tables_for_scope,
    is_schema_current,
    parse_db_scope_domains,
    record_schema_version,
    rename_column_if_needed,
    research_schema_version_for_scope,
    shared_tables_for_scope,
    sqlite_object_type,
)
from research.repositories.schemas.financials_schema import (
    FINANCIALS_SCHEMA_DDL,
    FINANCIALS_SCHEMA_OWNER,
    create_financials_schema,
    migrate_financials_schema,
)
from research.repositories.schemas.interests_schema import (
    INTERESTS_SCHEMA_DDL,
    INTERESTS_SCHEMA_OWNER,
    create_interests_schema,
    migrate_interests_schema,
)
from research.repositories.schemas.research_schema import (
    RESEARCH_SCHEMA_DDL,
    RESEARCH_SCHEMA_OWNER,
    create_research_schema,
    migrate_research_schema,
)
from research.repositories.schemas.valuation_schema import (
    VALUATION_SCHEMA_DDL,
    VALUATION_SCHEMA_OWNER,
    create_valuation_schema,
    migrate_valuation_schema,
)

DOMAIN_SCHEMA_OWNERS: Mapping[str, DomainSchemaOwner] = {
    "research": RESEARCH_SCHEMA_OWNER,
    "financials": FINANCIALS_SCHEMA_OWNER,
    "valuation": VALUATION_SCHEMA_OWNER,
    "interests": INTERESTS_SCHEMA_OWNER,
}


def get_schema_owner(domain: str) -> DomainSchemaOwner:
    """Return the :class:`DomainSchemaOwner` for a single research domain."""
    normalized = (domain or "").strip().lower()
    if normalized not in DOMAIN_SCHEMA_OWNERS:
        raise ValueError(f"Unsupported single research domain: {domain!r}")
    return DOMAIN_SCHEMA_OWNERS[normalized]


def initialize_scoped_schema(
    conn: sqlite3.Connection,
    db_scope: str = "all",
    *,
    record_version: bool = True,
    skip_if_current: bool = False,
) -> bool:
    """Create owned tables, required shared tables, and ``schema_meta`` for ``db_scope``.

    Returns ``True`` when DDL ran, or ``False`` if short-circuited via ``schema_meta``.
    """
    canonical = canonical_db_scope(db_scope)
    target_version = research_schema_version_for_scope(canonical)
    if skip_if_current and is_schema_current(conn, target_version):
        return False

    domains = parse_db_scope_domains(canonical)
    create_shared_tables_for_scope(conn, canonical)
    for domain in ORDERED_RESEARCH_DOMAINS:
        if domain in domains:
            DOMAIN_SCHEMA_OWNERS[domain].create(conn)

    conn.execute(SCHEMA_META_TABLE_SQL)
    if record_version:
        record_schema_version(conn, target_version)
    return True


def migrate_scoped_schema(
    conn: sqlite3.Connection,
    db_scope: str = "all",
) -> list[str]:
    """Run idempotent additive migrations for every domain included in ``db_scope``."""
    domains = parse_db_scope_domains(db_scope)
    migrated: list[str] = []
    for domain in ORDERED_RESEARCH_DOMAINS:
        if domain in domains:
            DOMAIN_SCHEMA_OWNERS[domain].migrate(conn)
            migrated.append(domain)
    return migrated


def initialize_and_migrate_scoped_schema(
    conn: sqlite3.Connection,
    db_scope: str = "all",
    *,
    record_version: bool = True,
    skip_if_current: bool = False,
) -> bool:
    """Create and migrate scoped tables, recording ``schema_meta`` when requested."""
    canonical = canonical_db_scope(db_scope)
    target_version = research_schema_version_for_scope(canonical)
    if skip_if_current and is_schema_current(conn, target_version):
        return False

    initialize_scoped_schema(
        conn,
        canonical,
        record_version=False,
        skip_if_current=False,
    )
    migrate_scoped_schema(conn, canonical)
    if record_version:
        record_schema_version(conn, target_version)
    return True


__all__ = [
    "DOMAIN_SCHEMA_OWNERS",
    "DOMAIN_TABLE_OWNERS",
    "DomainSchemaOwner",
    "FINANCIALS_SCHEMA_DDL",
    "FINANCIALS_SCHEMA_OWNER",
    "INTERESTS_SCHEMA_DDL",
    "INTERESTS_SCHEMA_OWNER",
    "ORDERED_RESEARCH_DOMAINS",
    "RESEARCH_LEGACY_VIEW_NAME",
    "RESEARCH_SCHEMA_DDL",
    "RESEARCH_SCHEMA_OWNER",
    "RESEARCH_TABLE_NAMES",
    "SCHEMA_META_TABLE_SQL",
    "SHARED_ALL_DDL",
    "SHARED_AUDIT_DDL",
    "VALUATION_SCHEMA_DDL",
    "VALUATION_SCHEMA_OWNER",
    "canonical_db_scope",
    "create_financials_schema",
    "create_interests_schema",
    "create_research_schema",
    "create_shared_tables_for_scope",
    "create_valuation_schema",
    "ensure_column",
    "ensure_columns",
    "exec_ddl_statements",
    "expected_tables_for_scope",
    "get_schema_owner",
    "initialize_and_migrate_scoped_schema",
    "initialize_scoped_schema",
    "migrate_financials_schema",
    "migrate_interests_schema",
    "migrate_research_schema",
    "migrate_scoped_schema",
    "migrate_valuation_schema",
    "rename_column_if_needed",
    "shared_tables_for_scope",
    "sqlite_object_type",
]
