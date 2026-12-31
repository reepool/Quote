"""Wiring tests for the thin ResearchStorageManager aggregate delegate shell."""

from __future__ import annotations

import ast
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

import research.repositories as repos_pkg
import research.storage as storage_mod
from research.providers.base import (
    CompanyProfileSnapshot,
    FinancialSummarySnapshot,
    IndustrySnapshot,
    ShareholderSnapshot,
    ValuationInputSnapshot,
)
from research.repositories.financial_read_repository import (
    _FINANCIAL_MAPPING_REGISTRY_CACHE as REPO_REGISTRY_CACHE,
    _FINANCIAL_MAPPING_REGISTRY_LOCK as REPO_REGISTRY_LOCK,
    FinancialReadRepository,
    FinancialStatementStorageRepository,
)
from research.repositories.financial_tier_repository import FinancialTierRepository
from research.repositories.financial_write_repository import FinancialWriteRepository
from research.repositories.industry_mapping_repository import IndustryMappingRepository
from research.repositories.industry_repository import IndustryRepository
from research.repositories.ingestion_watermark_repository import (
    IngestionWatermarkRepository,
)
from research.repositories.interests_repository import InterestsRepository
from research.repositories.research_core_repository import ResearchCoreRepository
from research.repositories.schemas import expected_tables_for_scope
from research.repositories.shareholder_repository import ShareholderRepository
from research.repositories.valuation_payload_codec import (
    VALUATION_HISTORY_DETAILS_COMPACT_VERSION as CODEC_VERSION,
    VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP as CODEC_INPUT_MAP,
    VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP as CODEC_METRIC_MAP,
)
from research.repositories.valuation_repository import ValuationRepository
from research.storage import (
    COMPAT_STORAGE_DELEGATE_REGISTRY,
    _FINANCIAL_MAPPING_REGISTRY_CACHE,
    _FINANCIAL_MAPPING_REGISTRY_LOCK,
    _READ_CONNECTION_SCOPE,
    FinancialStatementStorageRepository as StorageFacadeClass,
    IngestionRunRecord,
    ResearchStorageManager,
    _read_worker,
)
from utils.config_manager import ResearchConfig

REPO_ROOT = Path(__file__).resolve().parents[3]
STORAGE_PATH = REPO_ROOT / "research" / "storage.py"
REPOS_INIT_PATH = REPO_ROOT / "research" / "repositories" / "__init__.py"


def _make_four_db_storage(base_dir: Path) -> ResearchStorageManager:
    cfg = ResearchConfig()
    cfg.storage.db_path = str(base_dir / "research.db")
    cfg.storage.financials_db_path = str(base_dir / "financials.db")
    cfg.storage.valuation_db_path = str(base_dir / "valuation.db")
    cfg.storage.interests_db_path = str(base_dir / "interests.db")
    cfg.storage.attach_quotes_db = False
    return ResearchStorageManager(research_config=cfg)


def _list_tables(db_path: str) -> set[str]:
    with closing(sqlite3.connect(db_path)) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }


def test_storage_line_count_and_registry_ast_contract() -> None:
    source = STORAGE_PATH.read_text(encoding="utf-8")
    line_count = len(source.splitlines())
    assert line_count <= 2200, f"research/storage.py exceeded 2200 lines: {line_count}"

    tree = ast.parse(source)
    cls = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "ResearchStorageManager"
    )
    methods = {
        node.name: node for node in cls.body if isinstance(node, ast.FunctionDef)
    }

    assert len(COMPAT_STORAGE_DELEGATE_REGISTRY) >= 190
    for method_name, (repo_attr, repo_cls_name, cleanup_stage) in COMPAT_STORAGE_DELEGATE_REGISTRY.items():
        assert cleanup_stage == "Stage 4B"
        assert method_name in methods, f"Missing delegate method: {method_name}"
        node = methods[method_name]
        span = node.end_lineno - node.lineno + 1
        assert span <= 5, f"Delegate {method_name} spans {span} lines (>5)"
        assert hasattr(ResearchStorageManager, repo_attr), f"Missing repo property: {repo_attr}"
        assert hasattr(repos_pkg, repo_cls_name), f"Missing repo export: {repo_cls_name}"


def test_repositories_package_pep562_exports_and_no_heavy_imports() -> None:
    init_tree = ast.parse(REPOS_INIT_PATH.read_text(encoding="utf-8"))
    for node in init_tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            mod = getattr(node, "module", "") or ""
            assert not mod.startswith(("pandas", "numpy", "sqlalchemy", "research.storage"))

    expected = {
        "FinancialWriteRepository": FinancialWriteRepository,
        "FinancialReadRepository": FinancialReadRepository,
        "FinancialStatementStorageRepository": FinancialStatementStorageRepository,
        "FinancialTierRepository": FinancialTierRepository,
        "ValuationRepository": ValuationRepository,
        "InterestsRepository": InterestsRepository,
        "IndustryRepository": IndustryRepository,
        "IndustryMappingRepository": IndustryMappingRepository,
        "ShareholderRepository": ShareholderRepository,
        "IngestionWatermarkRepository": IngestionWatermarkRepository,
        "ResearchCoreRepository": ResearchCoreRepository,
    }
    assert set(repos_pkg.__all__) == set(expected)
    for name, cls in expected.items():
        assert getattr(repos_pkg, name) is cls


def test_reexported_symbols_preserve_object_identity() -> None:
    assert StorageFacadeClass is FinancialStatementStorageRepository
    assert _FINANCIAL_MAPPING_REGISTRY_CACHE is REPO_REGISTRY_CACHE
    assert _FINANCIAL_MAPPING_REGISTRY_LOCK is REPO_REGISTRY_LOCK
    assert storage_mod.VALUATION_HISTORY_DETAILS_COMPACT_VERSION == CODEC_VERSION
    assert storage_mod.VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP is CODEC_INPUT_MAP
    assert storage_mod.VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP is CODEC_METRIC_MAP
    assert _READ_CONNECTION_SCOPE is storage_mod._READ_CONNECTION_SCOPE
    assert callable(_read_worker)
    assert IngestionRunRecord(run_id=7, status="success").run_id == 7


def test_lazy_repo_properties_are_memoized_and_wired(tmp_path: Path) -> None:
    storage = _make_four_db_storage(tmp_path)
    assert isinstance(storage.financial_statements, FinancialStatementStorageRepository)

    expected = (
        ("financial_write_repo", FinancialWriteRepository),
        ("financial_read_repo", FinancialReadRepository),
        ("financial_tier_repo", FinancialTierRepository),
        ("valuation_repo", ValuationRepository),
        ("interests_repo", InterestsRepository),
        ("industry_mapping_repo", IndustryMappingRepository),
        ("industry_repo", IndustryRepository),
        ("shareholder_repo", ShareholderRepository),
        ("ingestion_watermark_repo", IngestionWatermarkRepository),
        ("research_core_repo", ResearchCoreRepository),
    )
    for attr, cls in expected:
        first = getattr(storage, attr)
        second = getattr(storage, attr)
        assert isinstance(first, cls)
        assert first is second

    assert storage.industry_repo.mapping is storage.industry_mapping_repo


def test_four_db_initialize_and_schema_meta_short_circuit(tmp_path: Path) -> None:
    storage = _make_four_db_storage(tmp_path)
    storage.initialize()

    assert _list_tables(storage.db_path) == expected_tables_for_scope("research") | {"data_change_log"}
    assert _list_tables(storage.financials_db_path) == expected_tables_for_scope("financials") | {"data_change_log"}
    assert _list_tables(storage.valuation_db_path) == expected_tables_for_scope("valuation") | {"data_change_log"}
    assert _list_tables(storage.interests_db_path) == expected_tables_for_scope("interests") | {"data_change_log"}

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

    missing = _make_four_db_storage(tmp_path / "missing")
    missing.initialize(read_only=True)
    for path in (
        missing.db_path,
        missing.financials_db_path,
        missing.valuation_db_path,
        missing.interests_db_path,
    ):
        assert not Path(path).exists()


def test_delegate_routing_four_db_isolation_and_read_pin_hygiene(tmp_path: Path) -> None:
    storage = _make_four_db_storage(tmp_path)
    storage.initialize()

    run_id = storage.start_ingestion_run(
        domain="company_profile",
        job_name="delegate_smoke",
        market="CN",
        source="unit",
        mode="shadow",
    )
    finished = storage.finish_ingestion_run(run_id, status="success", rows_written=1)
    assert finished == IngestionRunRecord(run_id=run_id, status="success")

    storage.upsert_company_profile(
        CompanyProfileSnapshot(
            instrument_id="000001.SZ",
            symbol="000001",
            company_name="Ping An Bank",
            short_name="PingAn",
            exchange="SZ",
            market="CN",
            listed_date="1991-04-03",
            industry_raw="Bank",
            sector_raw="Finance",
            source="unit",
            source_mode="shadow",
        ),
        ingestion_run_id=run_id,
    )
    assert storage.get_company_profile("000001.SZ") is not None

    storage.upsert_industry_membership(
        IndustrySnapshot(
            instrument_id="000001.SZ",
            symbol="000001",
            exchange="SZ",
            taxonomy_system="sw",
            taxonomy_version="2021",
            industry_code="480000",
            industry_name="Bank",
            industry_level=1,
            parent_code=None,
            mapping_status="mapped",
            effective_date="2026-01-01",
            source="unit",
            source_mode="shadow",
            membership_json={"l1": "Bank"},
        ),
        ingestion_run_id=run_id,
    )
    assert storage.get_industry_membership("000001.SZ") is not None

    storage.upsert_shareholder_snapshot(
        ShareholderSnapshot(
            instrument_id="000001.SZ",
            symbol="000001",
            exchange="SZ",
            top_holders_report_date="2025-12-31",
            source="unit",
            source_mode="shadow",
            snapshot_json={"holders": []},
        ),
        ingestion_run_id=run_id,
    )
    assert storage.get_shareholder_snapshot("000001.SZ") is not None

    fin_run_id = storage.start_ingestion_run(
        domain="financial_summary",
        job_name="delegate_fin",
        market="CN",
        source="unit",
        mode="shadow",
    )
    storage.upsert_financial_summary(
        FinancialSummarySnapshot(
            instrument_id="000001.SZ",
            symbol="000001",
            exchange="SZ",
            report_date="2025-12-31",
            pub_date="2026-03-01",
            currency="CNY",
            roe=12.5,
            source="unit",
            source_mode="shadow",
            summary_json={"roe": 12.5},
        ),
        ingestion_run_id=fin_run_id,
    )
    assert storage.get_financial_summary("000001.SZ") is not None

    storage.upsert_valuation_input(
        ValuationInputSnapshot(
            instrument_id="000001.SZ",
            symbol="000001",
            exchange="SZ",
            as_of_date="2026-03-01",
            input_kind="market_cap",
            market_cap=1000.0,
            shares_outstanding=100.0,
            currency="CNY",
            unit="shares",
            source="unit",
            source_mode="shadow",
            data_as_of="2026-03-01",
            diagnostics_json={"k": "v"},
        ),
    )
    assert (
        storage.get_latest_valuation_input("000001.SZ", as_of_date="2026-03-01")
        is not None
    )

    storage.upsert_risk_free_rate_series(
        {
            "series_id": "CN10Y",
            "name": "China 10Y Treasury",
            "rate_type": "government_bond",
            "currency": "CNY",
            "tenor": "10Y",
            "source": "unit",
            "source_mode": "shadow",
        }
    )
    assert len(storage.list_risk_free_rate_series()) == 1

    # Confirm active route is restored even on exception inside scope.
    with pytest.raises(RuntimeError, match="boom"):
        with storage.valuation_database_scope():
            assert storage._active_db_path == storage.valuation_db_path
            raise RuntimeError("boom")
    assert storage._active_db_path is None

    # Pinned read connection reuses one connection and closes on exit.
    with storage.financial_database_scope():
        with storage.pinned_financial_read_connection():
            with storage.get_connection() as conn1:
                with storage.get_connection() as conn2:
                    assert conn1 is conn2
                    assert conn1.execute("SELECT COUNT(*) FROM financial_summaries").fetchone()[0] == 1
        with pytest.raises(sqlite3.ProgrammingError):
            conn1.execute("SELECT 1")

    # Static payload codec round-trip and classmethod row semantic helpers.
    sample = {"input_sources": {"market_cap": {"source": "unit", "market_cap": 10.0}}}
    compact = ResearchStorageManager.compact_valuation_history_details_payload(sample)
    assert ResearchStorageManager.expand_valuation_history_details_payload(compact) == sample

    with storage.get_connection() as conn:
        row = conn.execute("SELECT * FROM industry_taxonomy LIMIT 1").fetchone()
        mrow = conn.execute("SELECT * FROM industry_memberships LIMIT 1").fetchone()
    assert row is not None and mrow is not None
    assert isinstance(ResearchStorageManager._industry_taxonomy_row_semantic_payload(row), dict)
    assert isinstance(ResearchStorageManager._industry_membership_row_semantic_payload(mrow), dict)
