"""Offline AST reachability, golden import, and no-legacy-dependency fitness gate (ARCH-17)."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
PROD_SCAN_DIRS = ("api", "scheduler", "utils", "core", "data_sources", "database", "storage", "services", "research")
PROD_SCAN_FILES = ("main.py", "data_manager.py")

# Modules scheduled for retirement across Slice 1 & Slice 3.
# Any module in this set that has been deleted from disk MUST have zero AST imports
# anywhere in production code.
RETIRED_BUSINESS_PROFILE_MODULES: tuple[str, ...] = (
    # Slice 1 (10)
    "research.business_profile_bulk_benchmark",
    "research.business_profile_exchange_discovery",
    "research.business_profile_exposure_components",
    "research.business_profile_llm",
    "research.business_profile_pdf_benchmark",
    "research.business_profile_rollout",
    "research.business_profile_backfill_control",
    "research.business_profile_benchmark",
    "research.business_profile_catalog_governance",
    "research.business_profile_precision_review",
    # Slice 3 (35 + company_profile_sync)
    "research.business_profile_activity_production",
    "research.business_profile_async_production",
    "research.business_profile_checkpoint_lifecycle",
    "research.business_profile_contract_recovery",
    "research.business_profile_corpus",
    "research.business_profile_deterministic_extraction",
    "research.business_profile_disclosure_planner",
    "research.business_profile_disclosure_templates",
    "research.business_profile_discovery",
    "research.business_profile_documents",
    "research.business_profile_exposure_production",
    "research.business_profile_fact_catalog",
    "research.business_profile_governance",
    "research.business_profile_numeric_reconciliation",
    "research.business_profile_occurrence",
    "research.business_profile_pdf_artifacts",
    "research.business_profile_product_catalog",
    "research.business_profile_production_operations",
    "research.business_profile_production_rollout",
    "research.business_profile_promotion",
    "research.business_profile_report_outline",
    "research.business_profile_review",
    "research.business_profile_section_selection",
    "research.business_profile_semantic_artifacts",
    "research.business_profile_semantic_contracts",
    "research.business_profile_semantic_extraction",
    "research.business_profile_semantic_pipeline",
    "research.business_profile_semantic_repair",
    "research.business_profile_semantic_runtime",
    "research.business_profile_semantic_schemas",
    "research.business_profile_source_assets",
    "research.business_profile_structured_ingestion",
    "research.business_profile_structured_sync",
    "research.business_profile_temporal",
    "research.business_profile_unit_conversions",
    "research.business_profile_unit_registry",
    "research.company_profile_sync",
)

RETIRED_COMPANY_PROFILE_MODULES: tuple[str, ...] = (
    # Slice 1 (13)
    "research.company_profile.shadow_batch",
    "research.company_profile.shadow_batch_audit",
    "research.company_profile.shadow_batch_service",
    "research.company_profile.shadow_evidence",
    "research.company_profile.stage5_adjudication",
    "research.company_profile.stage5_benchmark",
    "research.company_profile.stage5_service",
    "research.company_profile.counterparty_research",
    "research.company_profile.material_input_research",
    "research.company_profile.operating_quantity_research",
    "research.company_profile.segment_financial_research",
    "research.company_profile.resource_probe",
    "research.company_profile.bounded_entry",
    # Slice 3 (21)
    "research.company_profile.core_evidence_selection",
    "research.company_profile.direct_reading",
    "research.company_profile.stage5_provider",
    "research.company_profile.report_interpretation",
    "research.company_profile.stage5",
    "research.company_profile.core_assessment_projection",
    "research.company_profile.workflow",
    "research.company_profile.report_wire",
    "research.company_profile.first_expansion",
    "research.company_profile.commodity_exposure",
    "research.company_profile.stage5_bundle",
    "research.company_profile.reading_budget",
    "research.company_profile.live_plan",
    "research.company_profile.acceptance_policy",
    "research.company_profile.source_review",
    "research.company_profile.m4_next_batch",
    "research.company_profile.stage4_restricted_read",
    "research.company_profile.live_run",
    "research.company_profile.legacy_retirement",
    "research.company_profile.projection",
    "research.company_profile.core_skeleton",
)

EXTRACTED_PRIMITIVE_FILES: tuple[str, ...] = (
    "research/document_processing/annual_report_pdf_artifacts.py",
    "research/company_profile/work_infra.py",
    "research/company_profile/gateway_provider.py",
    "research/company_profile/record_models.py",
    "research/company_profile/legacy_context_fallback.py",
)


def _iter_prod_py_files() -> list[Path]:
    files: list[Path] = []
    for rel in PROD_SCAN_FILES:
        p = REPO_ROOT / rel
        if p.is_file():
            files.append(p)
    for d in PROD_SCAN_DIRS:
        base = REPO_ROOT / d
        if base.is_dir():
            files.extend(sorted(base.rglob("*.py")))
    return files


def _imported_modules(py_path: Path) -> set[str]:
    tree = ast.parse(py_path.read_text(encoding="utf-8", errors="ignore"), filename=str(py_path))
    found: set[str] = set()
    rel_parts = list(py_path.relative_to(REPO_ROOT).with_suffix("").parts)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if node.level > 0:
                base_parts = rel_parts[:-node.level]
                mod = ".".join(base_parts + (mod.split(".") if mod else []))
            if mod:
                found.add(mod)
                for alias in node.names:
                    found.add(f"{mod}.{alias.name}")
    return found


def _module_to_path(mod: str) -> Path:
    return REPO_ROOT.joinpath(*mod.split(".")).with_suffix(".py")


@pytest.mark.parametrize(
    "module_name",
    [
        "api.app",
        "api.company_profile_routes",
        "scheduler.tasks",
        "data_manager",
        "research.company_profile",
        "research.company_profile.batch_service",
        "research.company_profile.reads",
        "research.company_profile.task_entry",
        "research.professional_dcf",
    ],
)
def test_core_production_modules_import_cleanly(module_name: str) -> None:
    mod = importlib.import_module(module_name)
    assert mod is not None


def test_deleted_legacy_modules_have_zero_production_ast_imports() -> None:
    deleted_mods = {
        m
        for m in (*RETIRED_BUSINESS_PROFILE_MODULES, *RETIRED_COMPANY_PROFILE_MODULES)
        if not _module_to_path(m).exists()
    }
    if not deleted_mods:
        return
    violations: list[str] = []
    for py_path in _iter_prod_py_files():
        imps = _imported_modules(py_path)
        bad = sorted(imps & deleted_mods)
        if bad:
            violations.append(f"{py_path.relative_to(REPO_ROOT)} -> {bad}")
    assert not violations, "Deleted legacy modules still imported by production code:\n" + "\n".join(violations)


def test_extracted_primitive_modules_have_no_tmp_hardcoding_or_import_side_effects() -> None:
    for rel in EXTRACTED_PRIMITIVE_FILES:
        p = REPO_ROOT / rel
        if not p.is_file():
            continue
        source = p.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert not node.value.startswith("/tmp"), f"Hardcoded /tmp literal in {rel}: {node.value!r}"
        # Ensure no top-level sqlite3.connect / open() calls at module import time
        for stmt in tree.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom)):
                continue
            for sub in ast.walk(stmt):
                if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute):
                    assert sub.func.attr != "connect", f"Top-level DB connect side effect in {rel}"


def test_live_v3_corpus_read_index_smoke() -> None:
    corpus_root = REPO_ROOT / "data/research/company_profile_research_v1_20261123"
    index_db = corpus_root / "company_profile_read_index.sqlite3"
    if not index_db.is_file():
        pytest.skip("Production Phase 1 corpus not present in this workspace")

    from research.company_profile.reads import CompanyProfileReadService

    reader = CompanyProfileReadService(corpus_root)
    catalog = reader.research_profile_index(fiscal_year=2025, latest_only=True, limit=3, offset=0)
    assert catalog["total"] >= 5000
    assert len(catalog["profiles"]) == 3
    sample_id = catalog["profiles"][0]["instrument_id"]
    profile = reader.research_profile(sample_id)
    assert profile["instrument_id"] == sample_id
    assert len(profile["facts"]) > 0


@pytest.mark.asyncio
async def test_legacy_business_profile_response_models_preserve_deprecation_fields() -> None:
    from unittest.mock import AsyncMock, MagicMock

    from api.models import (
        ResearchBusinessProfileReviewQueueResponse,
        ResearchCompanyBusinessProfileHistoryResponse,
        ResearchCompanyBusinessProfileResponse,
        ResearchCompanyCommodityExposureResponse,
    )
    from data_manager import DataManager
    from research.company_profile.legacy_context_fallback import (
        LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
    )

    dm = DataManager.__new__(DataManager)
    dm._require_research_storage = MagicMock(return_value=MagicMock())
    dm._get_dcf_industry_membership = AsyncMock(return_value=None)
    access = MagicMock()
    access.repository.schema_initialized.return_value = False
    dm._get_announcement_asset_access = MagicMock(return_value=access)

    profile_payload = await dm.get_research_company_business_profile("600519.SH")
    profile_model = ResearchCompanyBusinessProfileResponse(**profile_payload).model_dump()
    assert profile_model["deprecation_notice"] == LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE
    assert profile_model["replacement_endpoint"] == "/api/v1/research/company/600519.SH/annual-profile"

    history_payload = await dm.get_research_company_business_profile_history("600519.SH")
    history_model = ResearchCompanyBusinessProfileHistoryResponse(**history_payload).model_dump()
    assert history_model["deprecation_notice"] == LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE
    assert history_model["replacement_endpoint"] == "/api/v1/research/company/600519.SH/annual-profile"

    exposure_payload = await dm.get_research_company_commodity_exposures("600519.SH")
    exposure_model = ResearchCompanyCommodityExposureResponse(**exposure_payload).model_dump()
    assert exposure_model["deprecation_notice"] == LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE
    assert exposure_model["replacement_endpoint"] == "/api/v1/research/company/600519.SH/annual-profile"

    queue_payload = await dm.get_research_business_profile_review_queue()
    queue_model = ResearchBusinessProfileReviewQueueResponse(**queue_payload).model_dump()
    assert queue_model["deprecation_notice"] == LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE
    assert queue_model["replacement_endpoint"] == "/api/v1/research/company/annual-profiles"
