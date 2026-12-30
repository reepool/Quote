"""Unit tests for SQLite schema_meta short-circuiting and per-DB DDL filtering."""

from __future__ import annotations

import sqlite3
from unittest.mock import patch

from research.backtest_data.financial_store import FinancialVintageStore
from research.backtest_data.quote_store import BacktestQuoteStore
from research.futures_market_data import FuturesStorageManager
from research.fx_market_data import FxStorageManager
from research.special_commodity_market_data import SpecialCommodityStorageManager
from research.storage import ResearchStorageManager
from research.storage_schema_meta import (
    BACKTEST_QUOTES_SCHEMA_VERSION,
    FINANCIAL_TABLE_NAMES,
    FINANCIAL_VINTAGE_SCHEMA_VERSION,
    FUTURES_SCHEMA_VERSION,
    FX_SCHEMA_VERSION,
    INTERESTS_TABLE_NAMES,
    SPECIAL_COMMODITY_SCHEMA_VERSION,
    VALUATION_TABLE_NAMES,
    is_schema_current,
    research_schema_version_for_scope,
    verify_readonly_database,
)
from utils.config_manager import (
    ResearchBudgetConfig,
    ResearchConfig,
    ResearchStorageConfig,
)


def _list_tables(db_path) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }


def _list_triggers(db_path) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'trigger'"
            ).fetchall()
        }


def _list_views(db_path) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'view'"
            ).fetchall()
        }


def _schema_meta_rows(db_path) -> dict[str, str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]: row[1]
            for row in conn.execute("SELECT version, migrated_at FROM schema_meta").fetchall()
        }


def _make_four_db_storage(tmp_path) -> ResearchStorageManager:
    cfg = ResearchConfig(
        enabled=True,
        storage=ResearchStorageConfig(
            db_path=str(tmp_path / "research.db"),
            shadow_mode=True,
            attach_quotes_db=False,
            quotes_db_path=str(tmp_path / "quotes.db"),
            quotes_db_alias="quotes",
            financials_db_path=str(tmp_path / "financials.db"),
            valuation_db_path=str(tmp_path / "valuation.db"),
            interests_db_path=str(tmp_path / "interests.db"),
        ),
        budget=ResearchBudgetConfig(),
    )
    return ResearchStorageManager(cfg)


def _make_single_db_storage(tmp_path) -> ResearchStorageManager:
    db_path = str(tmp_path / "research.db")
    cfg = ResearchConfig(
        enabled=True,
        storage=ResearchStorageConfig(
            db_path=db_path,
            shadow_mode=True,
            attach_quotes_db=False,
            quotes_db_path=str(tmp_path / "quotes.db"),
            quotes_db_alias="quotes",
            financials_db_path=db_path,
            valuation_db_path=db_path,
            interests_db_path=db_path,
        ),
        budget=ResearchBudgetConfig(),
    )
    return ResearchStorageManager(cfg)


def test_four_databases_only_contain_owned_tables_and_schema_meta(tmp_path):
    storage = _make_four_db_storage(tmp_path)
    storage.initialize()

    research_tables = _list_tables(storage.db_path)
    financial_tables = _list_tables(storage.financials_db_path)
    valuation_tables = _list_tables(storage.valuation_db_path)
    interests_tables = _list_tables(storage.interests_db_path)

    # Financials: strictly financial + shared operational + schema_meta
    assert financial_tables == (
        FINANCIAL_TABLE_NAMES
        | {"ingestion_runs", "raw_payload_audit", "data_change_log", "schema_meta"}
    )
    assert financial_tables.isdisjoint(VALUATION_TABLE_NAMES)
    assert financial_tables.isdisjoint(INTERESTS_TABLE_NAMES)
    assert "company_profiles" not in financial_tables
    assert "industry_taxonomy" not in financial_tables
    assert "shareholder_snapshots" not in financial_tables

    # Valuation: strictly valuation + shared operational + schema_meta
    assert valuation_tables == (
        VALUATION_TABLE_NAMES
        | {"ingestion_runs", "raw_payload_audit", "data_change_log", "schema_meta"}
    )
    assert valuation_tables.isdisjoint(FINANCIAL_TABLE_NAMES)
    assert valuation_tables.isdisjoint(INTERESTS_TABLE_NAMES)
    assert "industry_taxonomy" not in valuation_tables
    assert "shareholder_snapshots" not in valuation_tables

    # Interests: strictly interests + ingestion_runs + data_change_log + schema_meta
    assert interests_tables == (
        INTERESTS_TABLE_NAMES | {"ingestion_runs", "data_change_log", "schema_meta"}
    )
    assert interests_tables.isdisjoint(FINANCIAL_TABLE_NAMES)
    assert interests_tables.isdisjoint(VALUATION_TABLE_NAMES)
    assert "raw_payload_audit" not in interests_tables
    assert "industry_taxonomy" not in interests_tables

    # Research: excludes financial, valuation, and interests专属 tables
    assert research_tables.isdisjoint(FINANCIAL_TABLE_NAMES)
    assert research_tables.isdisjoint(VALUATION_TABLE_NAMES)
    assert research_tables.isdisjoint(INTERESTS_TABLE_NAMES)
    assert {
        "ingestion_runs",
        "raw_payload_audit",
        "company_profiles",
        "industry_taxonomy",
        "shareholder_snapshots",
        "data_change_log",
        "schema_meta",
    }.issubset(research_tables)

    # Triggers & compatibility view stay strictly on research.db
    assert _list_triggers(storage.db_path) == {
        "business_profile_review_audit_no_update",
        "business_profile_review_audit_no_delete",
    }
    assert _list_triggers(storage.financials_db_path) == set()
    assert _list_triggers(storage.valuation_db_path) == set()
    assert _list_triggers(storage.interests_db_path) == set()
    assert "company_commodity_exposures_legacy_compatibility" in _list_views(storage.db_path)
    assert _list_views(storage.financials_db_path) == set()
    assert _list_views(storage.valuation_db_path) == set()
    assert _list_views(storage.interests_db_path) == set()

    # Exact schema_meta version keys recorded for every DB
    assert research_schema_version_for_scope("research") in _schema_meta_rows(storage.db_path)
    assert research_schema_version_for_scope("financials") in _schema_meta_rows(
        storage.financials_db_path
    )
    assert research_schema_version_for_scope("valuation") in _schema_meta_rows(
        storage.valuation_db_path
    )
    assert research_schema_version_for_scope("interests") in _schema_meta_rows(
        storage.interests_db_path
    )


def test_single_database_mode_creates_union_of_all_tables(tmp_path):
    single = _make_single_db_storage(tmp_path / "single")
    single.initialize()

    four = _make_four_db_storage(tmp_path / "four")
    four.initialize()

    single_tables = _list_tables(single.db_path)
    four_union = (
        _list_tables(four.db_path)
        | _list_tables(four.financials_db_path)
        | _list_tables(four.valuation_db_path)
        | _list_tables(four.interests_db_path)
    )
    assert single_tables == four_union
    assert research_schema_version_for_scope("all") in _schema_meta_rows(single.db_path)


def test_research_initialize_short_circuits_when_schema_meta_matches(tmp_path):
    storage = _make_four_db_storage(tmp_path)
    storage.initialize()

    with (
        patch.object(ResearchStorageManager, "_create_tables") as mock_create,
        patch.object(ResearchStorageManager, "_migrate_tables") as mock_migrate,
        patch("research.storage.create_verified_backup_if_needed") as mock_backup,
        patch("research.storage.migrate_reconcile_and_drop") as mock_reconcile,
    ):
        storage.initialize()

    assert mock_create.call_count == 0
    assert mock_migrate.call_count == 0
    assert mock_backup.call_count == 0
    assert mock_reconcile.call_count == 0


def test_research_initialize_readonly_does_not_write_or_create_missing_db(tmp_path):
    storage = _make_four_db_storage(tmp_path / "missing")
    storage.initialize(read_only=True)
    for path in (
        storage.db_path,
        storage.financials_db_path,
        storage.valuation_db_path,
        storage.interests_db_path,
    ):
        assert not (tmp_path / "missing" / path.split("/")[-1]).exists()

    # Pre-existing legacy DB without schema_meta remains untouched in read_only mode
    legacy_dir = tmp_path / "legacy"
    legacy_dir.mkdir()
    legacy_db = legacy_dir / "research.db"
    with sqlite3.connect(legacy_db) as conn:
        conn.execute("CREATE TABLE existing_data (id INTEGER PRIMARY KEY, val TEXT)")
        conn.execute("INSERT INTO existing_data (id, val) VALUES (1, 'ok')")
        conn.commit()
    before_bytes = legacy_db.read_bytes()

    legacy_storage = _make_four_db_storage(legacy_dir)
    legacy_storage.initialize(read_only=True)

    assert legacy_db.read_bytes() == before_bytes
    assert _list_tables(legacy_db) == {"existing_data"}
    with sqlite3.connect(legacy_db) as conn:
        assert conn.execute("SELECT val FROM existing_data WHERE id = 1").fetchone()[0] == "ok"


def test_other_managed_stores_short_circuit_and_respect_read_only(tmp_path):
    cfg = ResearchConfig(enabled=True, storage=ResearchStorageConfig(), budget=ResearchBudgetConfig())

    cases = [
        (
            BacktestQuoteStore(tmp_path / "quotes_bt.db"),
            BACKTEST_QUOTES_SCHEMA_VERSION,
        ),
        (
            FinancialVintageStore(tmp_path / "financial_vintage.db"),
            FINANCIAL_VINTAGE_SCHEMA_VERSION,
        ),
        (
            FuturesStorageManager(cfg, db_path=str(tmp_path / "futures.db")),
            FUTURES_SCHEMA_VERSION,
        ),
        (
            FxStorageManager(cfg, db_path=str(tmp_path / "fx.db")),
            FX_SCHEMA_VERSION,
        ),
        (
            SpecialCommodityStorageManager(cfg, db_path=str(tmp_path / "futures.db")),
            SPECIAL_COMMODITY_SCHEMA_VERSION,
        ),
    ]

    for store, expected_version in cases:
        store.initialize(read_only=False)
        with sqlite3.connect(store.db_path) as conn:
            assert is_schema_current(conn, expected_version)
        assert verify_readonly_database(store.db_path, expected_version) is True

        # Second call must short-circuit without touching _schema_sql or _apply
        before_mtime_ns = (
            store.db_path.stat().st_mtime_ns
            if hasattr(store.db_path, "stat")
            else __import__("pathlib").Path(store.db_path).stat().st_mtime_ns
        )
        store.initialize()
        store.initialize(read_only=True)
        after_mtime_ns = (
            store.db_path.stat().st_mtime_ns
            if hasattr(store.db_path, "stat")
            else __import__("pathlib").Path(store.db_path).stat().st_mtime_ns
        )
        assert after_mtime_ns == before_mtime_ns

    # Verify futures.db cleanly records BOTH futures and special_commodity versions
    shared_meta = _schema_meta_rows(tmp_path / "futures.db")
    assert FUTURES_SCHEMA_VERSION in shared_meta
    assert SPECIAL_COMMODITY_SCHEMA_VERSION in shared_meta

    # Missing DB in read_only mode must not be created
    missing_fx = FxStorageManager(cfg, db_path=str(tmp_path / "missing_fx.db"))
    missing_fx.initialize(read_only=True)
    assert not (tmp_path / "missing_fx.db").exists()
