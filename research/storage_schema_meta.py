"""Lightweight SQLite schema_meta version checks and per-database DDL filtering."""

from __future__ import annotations

import logging
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, ContextManager, Iterable, Optional

from research.migrations.announcement_legacy_cleanup import LEGACY_AUDIT_TABLE, LEGACY_STATE_TABLE
from utils.sqlite_store_helper import open_readonly_connection

logger = logging.getLogger(__name__)

RESEARCH_SCHEMA_VERSION = "research.v1"
BACKTEST_QUOTES_SCHEMA_VERSION = "backtest_quotes.v1"
FINANCIAL_VINTAGE_SCHEMA_VERSION = "financial_vintage.v1"
FUTURES_SCHEMA_VERSION = "futures.v1"
FX_SCHEMA_VERSION = "fx.v1"
SPECIAL_COMMODITY_SCHEMA_VERSION = "special_commodity.v1"

SCHEMA_META_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    version TEXT PRIMARY KEY,
    migrated_at TEXT NOT NULL
)
"""

RESEARCH_DB_DOMAINS = frozenset({"research", "financials", "valuation", "interests"})

FINANCIAL_TABLE_NAMES = frozenset(
    {
        "financial_core_facts_history",
        "financial_core_facts_hot",
        "financial_disclosure_event_state",
        "financial_facts",
        "financial_indicator_snapshots",
        "financial_indicator_snapshots_history",
        "financial_indicator_snapshots_hot",
        "financial_numeric_facts",
        "financial_numeric_facts_history",
        "financial_numeric_facts_hot",
        "financial_source_fact_comparison_results",
        "financial_source_field_mappings",
        "financial_source_files",
        "financial_source_mapping_audits",
        "financial_statements_raw",
        "financial_summaries",
    }
)

VALUATION_TABLE_NAMES = frozenset(
    {
        "valuation_history",
        "valuation_inputs",
    }
)

INTERESTS_TABLE_NAMES = frozenset(
    {
        "macro_prosperity_observations",
        "macro_prosperity_series",
        "risk_free_rate_observations",
        "risk_free_rate_series",
    }
)

# Shared operational tables referenced by foreign keys or scoped helpers.
SHARED_ALL_SCOPE_TABLES = frozenset({"ingestion_runs"})
SHARED_AUDIT_SCOPE_TABLES = frozenset({"raw_payload_audit"})
SHARED_AUDIT_DOMAINS = frozenset({"research", "financials", "valuation"})

_LINE_COMMENT_RE = re.compile(r"^\s*--[^\n]*\n?")
_BLOCK_COMMENT_RE = re.compile(r"^\s*/\*.*?\*/\s*", re.DOTALL)
_CREATE_TABLE_RE = re.compile(
    r"^CREATE\s+(?:TEMP(?:ORARY)?\s+)?(?:VIRTUAL\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?:\w+\.)?[\"`\[]?(\w+)[\"`\]]?",
    re.IGNORECASE,
)
_CREATE_INDEX_RE = re.compile(
    r"^CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?:\w+\.)?[\"`\[]?\w+[\"`\]]?\s+ON\s+[\"`\[]?(\w+)[\"`\]]?",
    re.IGNORECASE,
)
_CREATE_TRIGGER_RE = re.compile(
    r"^CREATE\s+(?:TEMP(?:ORARY)?\s+)?TRIGGER\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r".+?\bON\s+[\"`\[]?(\w+)[\"`\]]?\b",
    re.IGNORECASE | re.DOTALL,
)
_CREATE_VIEW_RE = re.compile(
    r"^CREATE\s+(?:TEMP(?:ORARY)?\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?:\w+\.)?[\"`\[]?(\w+)[\"`\]]?",
    re.IGNORECASE,
)


def parse_db_scope_domains(db_scope: str) -> frozenset[str]:
    """Resolve a db_scope string into the set of owned research domains.

    Accepted forms: ``"all"``, a single domain (``"research"``, ``"financials"``,
    ``"valuation"``, ``"interests"``), or ``"+"``-joined combinations for partial
    multi-database layouts (e.g. ``"research+financials+interests"``).
    """
    normalized = (db_scope or "all").strip().lower()
    if not normalized or normalized == "all":
        return RESEARCH_DB_DOMAINS
    domains = frozenset(part.strip() for part in normalized.split("+") if part.strip())
    unknown = domains - RESEARCH_DB_DOMAINS
    if not domains or unknown:
        raise ValueError(f"Unsupported research db_scope: {db_scope!r}")
    return domains


def canonical_db_scope(db_scope: str) -> str:
    """Return a stable canonical name for a db_scope string."""
    domains = parse_db_scope_domains(db_scope)
    if domains == RESEARCH_DB_DOMAINS:
        return "all"
    return "+".join(sorted(domains))


def research_schema_version_for_scope(db_scope: str) -> str:
    """Return the schema_meta version key for a research database scope."""
    return f"{RESEARCH_SCHEMA_VERSION}:{canonical_db_scope(db_scope)}"


def scope_includes_domain(db_scope: str, domain: str) -> bool:
    """Return True if ``db_scope`` owns ``domain``."""
    return domain in parse_db_scope_domains(db_scope)


def table_domain(table_name: str) -> str:
    """Return the owning domain for a research-family table name."""
    lower = table_name.strip().lower()
    if lower in FINANCIAL_TABLE_NAMES:
        return "financials"
    if lower in VALUATION_TABLE_NAMES:
        return "valuation"
    if lower in INTERESTS_TABLE_NAMES:
        return "interests"
    if lower in SHARED_ALL_SCOPE_TABLES:
        return "shared_all"
    if lower in SHARED_AUDIT_SCOPE_TABLES:
        return "shared_audit"
    return "research"


def table_belongs_to_scope(table_name: str, db_scope: str) -> bool:
    """Return True if ``table_name`` should exist in ``db_scope``."""
    domains = parse_db_scope_domains(db_scope)
    if domains == RESEARCH_DB_DOMAINS:
        return True
    owner = table_domain(table_name)
    if owner == "shared_all":
        return True
    if owner == "shared_audit":
        return bool(domains & SHARED_AUDIT_DOMAINS)
    return owner in domains


def _strip_leading_sql_comments(sql: str) -> str:
    text = sql.lstrip()
    while text:
        comment = _LINE_COMMENT_RE.match(text) or _BLOCK_COMMENT_RE.match(text)
        if not comment:
            break
        text = text[comment.end() :].lstrip()
    return text


def statement_target_table(statement: str) -> Optional[str]:
    """Extract the target table name from a CREATE TABLE/INDEX/TRIGGER/VIEW statement."""
    cleaned = _strip_leading_sql_comments(statement)
    for pattern in (
        _CREATE_TABLE_RE,
        _CREATE_INDEX_RE,
        _CREATE_TRIGGER_RE,
        _CREATE_VIEW_RE,
    ):
        match = pattern.match(cleaned)
        if match:
            return match.group(1).lower()
    return None


def split_sqlite_statements(sql: str) -> list[str]:
    """Split a SQLite DDL script into complete statements, preserving triggers."""
    statements: list[str] = []
    buffer: list[str] = []
    for line in sql.splitlines():
        buffer.append(line)
        candidate = "\n".join(buffer)
        if sqlite3.complete_statement(candidate):
            stripped = candidate.strip()
            if _strip_leading_sql_comments(stripped):
                statements.append(stripped)
            buffer.clear()
    tail = "\n".join(buffer).strip()
    if _strip_leading_sql_comments(tail):
        statements.append(tail)
    return statements


def filter_ddl_statements_for_scope(sql: str, db_scope: str) -> list[str]:
    """Filter a SQLite DDL script to statements owned by ``db_scope``."""
    statements = split_sqlite_statements(sql)
    if canonical_db_scope(db_scope) == "all":
        return statements
    selected: list[str] = []
    for stmt in statements:
        target = statement_target_table(stmt)
        if target is None:
            raise ValueError(
                f"Cannot determine target table for DDL statement: {stmt[:120]!r}"
            )
        if table_belongs_to_scope(target, db_scope):
            selected.append(stmt)
    return selected


def execute_ddl_for_scope(
    conn: sqlite3.Connection,
    sql: str,
    db_scope: str = "all",
) -> int:
    """Execute DDL statements filtered for ``db_scope`` and return executed count."""
    if canonical_db_scope(db_scope) == "all":
        conn.executescript(sql)
        return len(split_sqlite_statements(sql))
    statements = filter_ddl_statements_for_scope(sql, db_scope)
    if statements:
        conn.executescript("BEGIN;\n" + "\n".join(statements) + "\nCOMMIT;")
    return len(statements)


def is_schema_current(conn: sqlite3.Connection, target_version: str) -> bool:
    """Return True if ``schema_meta`` exists and contains ``target_version`` (read-only)."""
    has_table = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'"
    ).fetchone()
    if has_table is None:
        return False
    row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE version = ?",
        (target_version,),
    ).fetchone()
    return row is not None


def record_schema_version(
    conn: sqlite3.Connection,
    target_version: str,
    migrated_at: Optional[str] = None,
) -> None:
    """Ensure ``schema_meta`` exists and record ``target_version`` with timestamp."""
    stamp = migrated_at or datetime.now(timezone.utc).isoformat()
    conn.execute(SCHEMA_META_TABLE_SQL)
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta (version, migrated_at) VALUES (?, ?)",
        (target_version, stamp),
    )


def _open_readonly_sqlite(db_path: Path) -> sqlite3.Connection:
    return open_readonly_connection(db_path, row_factory=None)


def is_database_schema_current_readonly(
    db_path: str | Path,
    target_version: str,
) -> bool:
    """Check whether an existing SQLite file already matches ``target_version`` without writing."""
    path = Path(db_path)
    if not path.exists():
        return False
    try:
        with closing(_open_readonly_sqlite(path)) as conn:
            return is_schema_current(conn, target_version)
    except sqlite3.Error:
        return False


def verify_readonly_database(
    db_path: str | Path,
    target_version: Optional[str] = None,
) -> bool:
    """Verify an existing SQLite database in strict read-only mode without creating or writing."""
    path = Path(db_path)
    if not path.exists():
        logger.info("[schema_meta] Read-only check skipped: database missing at %s", path)
        return False
    try:
        with closing(_open_readonly_sqlite(path)) as conn:
            has_meta = (
                conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'"
                ).fetchone()
                is not None
            )
            if not has_meta:
                logger.info(
                    "[schema_meta] Read-only open without schema_meta at %s (no writes performed)",
                    path,
                )
                return False
            if target_version is not None and not is_schema_current(conn, target_version):
                logger.info(
                    "[schema_meta] Read-only open version mismatch at %s: expected=%s (no writes performed)",
                    path,
                    target_version,
                )
                return False
            return True
    except sqlite3.Error as exc:
        logger.warning(
            "[schema_meta] Read-only check failed at %s: %s",
            path,
            exc,
        )
        return False


def initialize_managed_store(
    db_path: str | Path,
    target_version: str,
    connection_factory: Callable[[], ContextManager[sqlite3.Connection]],
    apply_schema: Callable[[sqlite3.Connection], None],
    *,
    read_only: bool = False,
) -> bool:
    """Initialize a managed SQLite store with ``schema_meta`` short-circuiting.

    Returns True if schema DDL/migration ran, or False if skipped (already current
    or read-only mode).
    """
    if read_only:
        verify_readonly_database(db_path, target_version)
        return False
    if is_database_schema_current_readonly(db_path, target_version):
        return False
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with connection_factory() as conn:
        if is_schema_current(conn, target_version):
            return False
        apply_schema(conn)
        record_schema_version(conn, target_version)
        conn.commit()
    return True


def _readonly_needs_migration(db_path: str | Path, target_version: str) -> bool:
    """Return True if DB is missing, outdated, or still holds legacy announcement tables."""
    path = Path(db_path)
    if not path.exists():
        return True
    try:
        with closing(_open_readonly_sqlite(path)) as conn:
            if not is_schema_current(conn, target_version):
                return True
            legacy = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' "
                "AND name IN (?, ?) LIMIT 1",
                (LEGACY_STATE_TABLE, LEGACY_AUDIT_TABLE),
            ).fetchone()
            return legacy is not None
    except sqlite3.Error:
        return True


def initialize_research_database(
    storage: object,
    db_path: str,
    db_scope: str,
    *,
    read_only: bool,
    backup_fn: Callable[[str], object],
    reconcile_fn: Callable[..., Optional[dict]],
    change_log_fn: Callable[[sqlite3.Connection], None],
    now_fn: Callable[[], str],
    post_init_fn: Optional[Callable[[sqlite3.Connection], None]] = None,
) -> Optional[dict]:
    """Initialize one research-family database with schema_meta short-circuiting."""
    target_version = research_schema_version_for_scope(db_scope)
    if read_only:
        verify_readonly_database(db_path, target_version)
        return None
    if not _readonly_needs_migration(db_path, target_version):
        return None
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    announcement_backup = backup_fn(db_path)
    cleanup_result: Optional[dict] = None
    with storage.get_connection() as conn:  # type: ignore[attr-defined]
        already_current = is_schema_current(conn, target_version)
        if already_current and announcement_backup is None:
            return None
        if not already_current:
            storage._apply_pragmas(conn)  # type: ignore[attr-defined]
            storage._create_tables(conn, db_scope=db_scope)  # type: ignore[attr-defined]
            storage._migrate_tables(conn, db_scope=db_scope)  # type: ignore[attr-defined]
        cleanup_result = reconcile_fn(
            conn,
            backup=announcement_backup,
            now=now_fn(),
        )
        if not already_current:
            change_log_fn(conn)
            record_schema_version(conn, target_version)
            if post_init_fn is not None:
                post_init_fn(conn)
        conn.commit()
    return cleanup_result


def compute_research_primary_db_scope(
    *,
    separate_financial: bool,
    separate_valuation: bool,
    separate_interests: bool,
) -> str:
    """Compute the canonical db_scope for the primary research.db file."""
    domains: Iterable[str] = (
        "research",
        *(("financials",) if not separate_financial else ()),
        *(("valuation",) if not separate_valuation else ()),
        *(("interests",) if not separate_interests else ()),
    )
    return canonical_db_scope("+".join(domains))
