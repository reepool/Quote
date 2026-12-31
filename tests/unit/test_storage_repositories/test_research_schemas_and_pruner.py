"""Unit tests for scoped research schema owners and triple-gated empty-table pruner."""

from __future__ import annotations

import ast
import json
import logging
import re
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from research.repositories.empty_table_pruner import (
    create_online_backup,
    prune_misplaced_empty_tables,
    verify_backup_gate,
)
from research.repositories.schemas import (
    DOMAIN_SCHEMA_OWNERS,
    DOMAIN_TABLE_OWNERS,
    FINANCIALS_SCHEMA_DDL,
    FINANCIALS_SCHEMA_OWNER,
    INTERESTS_SCHEMA_DDL,
    INTERESTS_SCHEMA_OWNER,
    RESEARCH_LEGACY_VIEW_NAME,
    RESEARCH_SCHEMA_DDL,
    RESEARCH_SCHEMA_OWNER,
    RESEARCH_TABLE_NAMES,
    VALUATION_SCHEMA_DDL,
    VALUATION_SCHEMA_OWNER,
    expected_tables_for_scope,
    initialize_and_migrate_scoped_schema,
    initialize_scoped_schema,
    migrate_scoped_schema,
    shared_tables_for_scope,
)
from research.storage import ResearchStorageManager
from research.storage_schema_meta import (
    _strip_leading_sql_comments,
    is_schema_current,
    research_schema_version_for_scope,
    split_sqlite_statements,
    statement_target_table,
    table_domain,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
PRUNER_SCRIPT = REPO_ROOT / "scripts" / "prune_misplaced_empty_research_tables.py"
NEW_SCHEMA_FILES = (
    REPO_ROOT / "research" / "repositories" / "schemas" / "__init__.py",
    REPO_ROOT / "research" / "repositories" / "schemas" / "common.py",
    REPO_ROOT / "research" / "repositories" / "schemas" / "research_schema.py",
    REPO_ROOT / "research" / "repositories" / "schemas" / "financials_schema.py",
    REPO_ROOT / "research" / "repositories" / "schemas" / "valuation_schema.py",
    REPO_ROOT / "research" / "repositories" / "schemas" / "interests_schema.py",
)
PRUNER_FILE = REPO_ROOT / "research" / "repositories" / "empty_table_pruner.py"
FORBIDDEN_IMPORTS = (
    "data_manager",
    "api",
    "scheduler",
    "main",
    "utils.task_manager",
    "scripts",
    "tests",
    "openspec",
)
HARDCODED_TMP_RE = re.compile(r"(?<![A-Za-z0-9_.-])/tmp(?:/|$|\s|['\"])")


def _open_mem() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    return conn


def _snapshot_schema(conn: sqlite3.Connection) -> dict[str, Any]:
    tables = sorted(
        row["name"]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
    )
    views = sorted(
        row["name"]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'view'").fetchall()
    )
    triggers = sorted(
        (row["name"], row["tbl_name"])
        for row in conn.execute("SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger'").fetchall()
    )
    columns: dict[str, list[tuple[Any, ...]]] = {}
    for table in tables:
        columns[table] = [
            (r["name"], r["type"], r["notnull"], r["dflt_value"], r["pk"])
            for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()
        ]
    indexes: dict[str, list[tuple[Any, ...]]] = {}
    for table in tables:
        idx_rows = sorted(
            conn.execute(f'PRAGMA index_list("{table}")').fetchall(),
            key=lambda r: r["name"],
        )
        entries: list[tuple[Any, ...]] = []
        for idx in idx_rows:
            idx_name = idx["name"]
            if idx_name.startswith("sqlite_autoindex_"):
                continue
            idx_cols = tuple(
                c["name"] for c in conn.execute(f'PRAGMA index_info("{idx_name}")').fetchall()
            )
            entries.append((idx_name, idx["unique"], idx["partial"], idx_cols))
        indexes[table] = entries
    return {
        "tables": tables,
        "views": views,
        "triggers": triggers,
        "columns": columns,
        "indexes": indexes,
    }


def _create_table_targets(ddl: str) -> frozenset[str]:
    targets: set[str] = set()
    for stmt in split_sqlite_statements(ddl):
        if _strip_leading_sql_comments(stmt).upper().startswith("CREATE TABLE "):
            target = statement_target_table(stmt)
            if target:
                targets.add(target)
    return frozenset(targets)


def test_schema_owner_table_sets_match_ddl_and_storage_schema_meta():
    assert set(DOMAIN_SCHEMA_OWNERS) == {"research", "financials", "valuation", "interests"}
    expected_by_domain = {
        "research": (RESEARCH_SCHEMA_OWNER, RESEARCH_SCHEMA_DDL),
        "financials": (FINANCIALS_SCHEMA_OWNER, FINANCIALS_SCHEMA_DDL),
        "valuation": (VALUATION_SCHEMA_OWNER, VALUATION_SCHEMA_DDL),
        "interests": (INTERESTS_SCHEMA_OWNER, INTERESTS_SCHEMA_DDL),
    }
    for domain, (owner, ddl) in expected_by_domain.items():
        ddl_tables = _create_table_targets(ddl)
        assert owner.owned_tables == ddl_tables
        assert DOMAIN_TABLE_OWNERS[domain] == ddl_tables
        for tbl in ddl_tables:
            assert table_domain(tbl) == domain
    assert RESEARCH_TABLE_NAMES == RESEARCH_SCHEMA_OWNER.owned_tables


@pytest.mark.parametrize(
    ("scope", "expect_audit"),
    [
        ("research", True),
        ("financials", True),
        ("valuation", True),
        ("interests", False),
    ],
)
def test_each_domain_initializes_only_owned_tables_shared_and_schema_meta(
    scope: str,
    expect_audit: bool,
):
    with closing(_open_mem()) as conn:
        ran = initialize_and_migrate_scoped_schema(conn, scope)
        assert ran is True
        actual_tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        expected = expected_tables_for_scope(scope)
        assert actual_tables == expected
        assert "ingestion_runs" in actual_tables
        assert "schema_meta" in actual_tables
        assert ("raw_payload_audit" in actual_tables) is expect_audit
        assert shared_tables_for_scope(scope) == (
            frozenset({"ingestion_runs", "raw_payload_audit"})
            if expect_audit
            else frozenset({"ingestion_runs"})
        )
        version = research_schema_version_for_scope(scope)
        assert is_schema_current(conn, version) is True

        # Idempotent short-circuit via schema_meta
        assert initialize_scoped_schema(conn, scope, skip_if_current=True) is False
        assert initialize_and_migrate_scoped_schema(conn, scope, skip_if_current=True) is False


def test_all_scope_schema_is_100pct_equivalent_to_research_storage_manager():
    with closing(_open_mem()) as legacy_conn, closing(_open_mem()) as new_conn:
        ResearchStorageManager._create_tables(legacy_conn, db_scope="all")
        ResearchStorageManager._migrate_tables(legacy_conn, db_scope="all")

        initialize_scoped_schema(new_conn, "all")
        migrated_domains = migrate_scoped_schema(new_conn, "all")
        assert set(migrated_domains) == {"research", "financials", "valuation", "interests"}

        legacy_snap = _snapshot_schema(legacy_conn)
        new_snap = _snapshot_schema(new_conn)

        assert "schema_meta" in new_snap["tables"]
        assert "schema_meta" not in legacy_snap["tables"]
        new_snap_tables = [t for t in new_snap["tables"] if t != "schema_meta"]
        assert new_snap_tables == legacy_snap["tables"]
        assert new_snap["views"] == legacy_snap["views"]
        assert RESEARCH_LEGACY_VIEW_NAME in new_snap["views"]
        assert new_snap["triggers"] == legacy_snap["triggers"]
        for table in legacy_snap["tables"]:
            assert new_snap["columns"][table] == legacy_snap["columns"][table], f"column diff in {table}"
            assert new_snap["indexes"][table] == legacy_snap["indexes"][table], f"index diff in {table}"


def test_repeated_migration_is_idempotent_and_handles_legacy_columns():
    with closing(_open_mem()) as conn:
        # Simulate legacy research tables needing rename, relaxation, and backfill
        conn.execute(
            """
            CREATE TABLE industry_index_analysis_daily (
                taxonomy_system TEXT NOT NULL,
                sw_index_code TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                bargain_amount REAL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE company_commodity_exposures (
                exposure_id TEXT PRIMARY KEY,
                data_available_date TEXT,
                lag_days INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO company_commodity_exposures (exposure_id, data_available_date, lag_days) "
            "VALUES ('exp-1', '2025-01-15', 7)"
        )
        conn.execute(
            "CREATE TABLE shareholder_snapshots (instrument_id TEXT PRIMARY KEY)"
        )
        conn.execute(
            "CREATE TABLE industry_taxonomy (industry_code TEXT PRIMARY KEY)"
        )
        conn.execute(
            "CREATE TABLE industry_memberships (instrument_id TEXT PRIMARY KEY)"
        )
        conn.execute(
            "CREATE TABLE risk_snapshots (instrument_id TEXT PRIMARY KEY)"
        )
        conn.execute(
            "CREATE TABLE technical_indicator_latest (instrument_id TEXT PRIMARY KEY)"
        )
        for tbl in (
            "company_business_segments",
            "company_operating_facts",
            "company_value_chain_roles",
        ):
            conn.execute(f"CREATE TABLE {tbl} (record_id TEXT PRIMARY KEY, data_available_date TEXT)")

        # Run legacy migration directly on the stub legacy schema, then run a second time
        assert migrate_scoped_schema(conn, "research") == ["research"]
        assert migrate_scoped_schema(conn, "research") == ["research"]

        idx_cols = {
            r["name"] for r in conn.execute("PRAGMA table_info(industry_index_analysis_daily)").fetchall()
        }
        assert "bargain_volume" in idx_cols
        assert "bargain_amount" not in idx_cols

        exp_cols = {
            r["name"]: r for r in conn.execute("PRAGMA table_info(company_commodity_exposures)").fetchall()
        }
        assert exp_cols["lag_days"]["notnull"] == 0
        assert "lag_days_legacy_not_null" in exp_cols
        row = conn.execute(
            "SELECT knowledge_from, lag_days FROM company_commodity_exposures WHERE exposure_id = 'exp-1'"
        ).fetchone()
        assert row["knowledge_from"] == "2025-01-15"
        assert row["lag_days"] == 7


def test_financial_numeric_facts_view_skips_canonical_index():
    with closing(_open_mem()) as conn:
        initialize_scoped_schema(conn, "financials")
        conn.execute("DROP TABLE financial_numeric_facts")
        conn.execute("CREATE VIEW financial_numeric_facts AS SELECT * FROM financial_numeric_facts_hot")
        migrate_scoped_schema(conn, "financials")
        idx_names = {
            row["name"]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'").fetchall()
        }
        assert "idx_financial_numeric_facts_canonical" not in idx_names
        assert "idx_financial_numeric_facts_hot_canonical" in idx_names
        assert "idx_financial_numeric_facts_history_canonical" in idx_names


def test_new_files_respect_size_and_architecture_constraints():
    for path in NEW_SCHEMA_FILES:
        lines = path.read_text(encoding="utf-8").splitlines()
        assert len(lines) <= 1350, f"{path} has {len(lines)} lines (>1350)"
    assert len(PRUNER_FILE.read_text(encoding="utf-8").splitlines()) <= 800
    assert len(PRUNER_SCRIPT.read_text(encoding="utf-8").splitlines()) <= 150

    for path in (*NEW_SCHEMA_FILES, PRUNER_FILE):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler) and node.type is None:
                pytest.fail(f"bare except: found in {path}:{node.lineno}")
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in FORBIDDEN_IMPORTS:
                        assert alias.name != forbidden and not alias.name.startswith(f"{forbidden}."), (
                            f"forbidden import {alias.name} in {path}:{node.lineno}"
                        )
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                for forbidden in FORBIDDEN_IMPORTS:
                    assert node.module != forbidden and not node.module.startswith(f"{forbidden}."), (
                        f"forbidden import {node.module} in {path}:{node.lineno}"
                    )
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                if HARDCODED_TMP_RE.search(node.value):
                    # Skip docstrings
                    is_doc = False
                    for parent in ast.walk(tree):
                        if isinstance(
                            parent,
                            (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef),
                        ) and parent.body:
                            first = parent.body[0]
                            if isinstance(first, ast.Expr) and first.value is node:
                                is_doc = True
                                break
                    assert is_doc, f"hardcoded /tmp path in {path}:{node.lineno}: {node.value!r}"


def _build_misplaced_db(db_path: Path, scope: str) -> None:
    with closing(sqlite3.connect(db_path)) as conn:
        initialize_and_migrate_scoped_schema(conn, scope)
        # Misplaced empty table from another domain
        conn.execute("CREATE TABLE company_profiles (instrument_id TEXT PRIMARY KEY)")
        # Misplaced non-empty table from another domain (pick one not owned by scope)
        non_empty_table = "financial_facts" if scope == "valuation" else "valuation_history"
        conn.execute(f"CREATE TABLE {non_empty_table} (instrument_id TEXT PRIMARY KEY)")
        conn.execute(f"INSERT INTO {non_empty_table} (instrument_id) VALUES ('000001.SZ')")
        conn.commit()


def test_pruner_gate1_refuses_missing_empty_corrupt_stale_and_bad_sha_backups(tmp_path: Path):
    db_path = tmp_path / "financials.db"
    _build_misplaced_db(db_path, "financials")

    # No backup supplied
    report = prune_misplaced_empty_tables(db_path, "financials", dry_run=False)
    assert report.status == "refused_no_valid_backup"
    assert report.backup.verified is False
    assert report.dropped_tables == ()

    # Missing backup file
    report = prune_misplaced_empty_tables(
        db_path,
        "financials",
        dry_run=False,
        backup_path=tmp_path / "does_not_exist.bak",
    )
    assert report.status == "refused_no_valid_backup"

    # Empty backup file
    empty_bak = tmp_path / "empty.bak"
    empty_bak.write_bytes(b"")
    report = prune_misplaced_empty_tables(
        db_path,
        "financials",
        dry_run=False,
        backup_path=empty_bak,
    )
    assert report.status == "refused_no_valid_backup"
    assert "empty" in report.backup.reason

    # Corrupt backup file (integrity_check fails)
    corrupt_bak = tmp_path / "corrupt.bak"
    corrupt_bak.write_bytes(b"not a valid sqlite database payload" * 10)
    report = prune_misplaced_empty_tables(
        db_path,
        "financials",
        dry_run=False,
        backup_path=corrupt_bak,
    )
    assert report.status == "refused_no_valid_backup"

    # Stale backup
    backup_dir = tmp_path / "backups"
    created = create_online_backup(db_path, backup_dir)
    assert created.verified is True
    future_now = datetime.now(timezone.utc) + timedelta(hours=48)
    stale_check = verify_backup_gate(
        db_path,
        backup_dir=backup_dir,
        max_backup_age_hours=24.0,
        now=future_now,
    )
    assert stale_check.verified is False
    assert "stale" in stale_check.reason

    # Corrupted manifest SHA-256
    manifest_path = Path(created.manifest_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    bad_sha_check = verify_backup_gate(db_path, manifest_path=manifest_path)
    assert bad_sha_check.verified is False
    assert "sha256 mismatch" in bad_sha_check.reason

    # Confirm nothing was dropped
    with closing(sqlite3.connect(db_path)) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert "company_profiles" in tables
    assert "valuation_history" in tables


def test_pruner_gates_2_and_3_dry_run_and_apply(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    db_path = tmp_path / "financials.db"
    _build_misplaced_db(db_path, "financials")
    with closing(sqlite3.connect(db_path)) as conn:
        # Misplaced empty table referenced by an in-DB view
        conn.execute("CREATE TABLE analyst_forecasts (instrument_id TEXT PRIMARY KEY)")
        conn.execute("CREATE VIEW v_legacy_af AS SELECT * FROM analyst_forecasts")
        # Misplaced empty table referenced by static code
        conn.execute("CREATE TABLE sentiment_events (event_id TEXT PRIMARY KEY)")
        conn.commit()

    scan_dir = tmp_path / "scan"
    scan_dir.mkdir()
    (scan_dir / "active_query.py").write_text(
        'SQL = "SELECT * FROM sentiment_events"\n',
        encoding="utf-8",
    )

    backup_dir = tmp_path / "backups"
    created = create_online_backup(db_path, backup_dir)
    assert created.verified is True

    # Default dry-run reports eligible table without dropping
    dry_report = prune_misplaced_empty_tables(
        db_path,
        "financials",
        backup_dir=backup_dir,
        reference_scan_paths=[scan_dir],
    )
    assert dry_report.dry_run is True
    assert dry_report.status == "dry_run_ok"
    assert dry_report.would_drop_tables == ("company_profiles",)
    assert dry_report.dropped_tables == ()
    assert "valuation_history" in dry_report.refused_non_empty_tables
    assert set(dry_report.refused_referenced_tables) == {"analyst_forecasts", "sentiment_events"}
    assert "financial_facts" in dry_report.skipped_owned_tables
    assert "ingestion_runs" in dry_report.skipped_owned_tables
    assert "raw_payload_audit" in dry_report.skipped_owned_tables
    assert "schema_meta" in dry_report.skipped_owned_tables

    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='company_profiles'"
        ).fetchone() is not None

    # Apply drops ONLY company_profiles and emits refused_non_empty warning
    caplog.set_level(logging.WARNING)
    apply_report = prune_misplaced_empty_tables(
        db_path,
        "financials",
        dry_run=False,
        backup_dir=backup_dir,
        reference_scan_paths=[scan_dir],
    )
    assert apply_report.status == "applied"
    assert apply_report.dropped_tables == ("company_profiles",)
    assert "valuation_history" in apply_report.refused_non_empty_tables
    assert any("Gate 2 REFUSED non-empty table" in rec.message for rec in caplog.records)

    with closing(sqlite3.connect(db_path)) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert "company_profiles" not in tables
    assert "valuation_history" in tables
    assert "analyst_forecasts" in tables
    assert "sentiment_events" in tables
    assert "financial_facts" in tables
    assert "ingestion_runs" in tables
    assert "raw_payload_audit" in tables
    assert "schema_meta" in tables


def test_pruner_real_repo_scan_allows_misplaced_empty_table_in_secondary_db(tmp_path: Path):
    db_path = tmp_path / "interests.db"
    with closing(sqlite3.connect(db_path)) as conn:
        initialize_and_migrate_scoped_schema(conn, "interests")
        conn.execute("CREATE TABLE company_profiles (instrument_id TEXT PRIMARY KEY)")
        conn.commit()
    backup_dir = tmp_path / "backups"
    create_online_backup(db_path, backup_dir)

    report = prune_misplaced_empty_tables(
        db_path,
        "interests",
        dry_run=False,
        backup_dir=backup_dir,
    )
    assert report.status == "applied"
    assert report.dropped_tables == ("company_profiles",)
    assert "risk_free_rate_series" in report.skipped_owned_tables
    assert "risk_free_rate_observations" in report.skipped_owned_tables
    assert "ingestion_runs" in report.skipped_owned_tables
    assert "schema_meta" in report.skipped_owned_tables


def test_pruner_cli_dry_run_refusal_and_apply(tmp_path: Path):
    db_path = tmp_path / "valuation.db"
    _build_misplaced_db(db_path, "valuation")
    backup_dir = tmp_path / "backups"
    create_online_backup(db_path, backup_dir)

    # Without backup -> exit code 2, table remains
    no_bak = subprocess.run(
        [
            sys.executable,
            str(PRUNER_SCRIPT),
            "--db-path",
            str(db_path),
            "--db-scope",
            "valuation",
            "--apply",
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert no_bak.returncode == 2
    assert json.loads(no_bak.stdout)["status"] == "refused_no_valid_backup"

    # Default dry-run -> exit code 0, table remains
    dry = subprocess.run(
        [
            sys.executable,
            str(PRUNER_SCRIPT),
            "--db-path",
            str(db_path),
            "--db-scope",
            "valuation",
            "--backup-dir",
            str(backup_dir),
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry.returncode == 0
    dry_payload = json.loads(dry.stdout)
    assert dry_payload["dry_run"] is True
    assert "company_profiles" in dry_payload["would_drop_tables"]

    # Apply with verified backup -> exit code 0, only empty misplaced table dropped
    applied = subprocess.run(
        [
            sys.executable,
            str(PRUNER_SCRIPT),
            "--db-path",
            str(db_path),
            "--db-scope",
            "valuation",
            "--backup-dir",
            str(backup_dir),
            "--apply",
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert applied.returncode == 0
    applied_payload = json.loads(applied.stdout)
    assert applied_payload["dropped_tables"] == ["company_profiles"]
    assert "valuation_history" in applied_payload["skipped_owned_tables"]
