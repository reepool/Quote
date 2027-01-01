"""Offline unit tests for extracted DCF and announcement-asset domain services."""

from __future__ import annotations

import ast
import asyncio
import subprocess
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from research.announcement_asset_orchestration import (
    AnnouncementAssetOrchestrationService,
)
from research.announcement_assets import (
    DAILY_UPDATE_JOB,
    LATEST_BACKFILL_JOB,
    AnnouncementAssetConfig,
)
from research.announcement_assets.models import EffectiveDecisionState
from research.dcf_context_assembler import DcfContextAssembler
from research.dcf_orchestration_service import DcfOrchestrationService

REPO_ROOT = Path(__file__).resolve().parents[3]
SERVICE_FILES = (
    REPO_ROOT / "research" / "dcf_context_assembler.py",
    REPO_ROOT / "research" / "dcf_orchestration_service.py",
    REPO_ROOT / "research" / "announcement_asset_orchestration.py",
)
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


async def _inline_to_thread(fn, /, *args, **kwargs):
    return fn(*args, **kwargs)


def _make_asset_config(tmp_path: Path, *, enabled: bool = True) -> AnnouncementAssetConfig:
    return AnnouncementAssetConfig.from_mapping(
        {
            "enabled": enabled,
            "exchanges": ["SSE", "SZSE", "BSE"],
            "paths": {
                "filings_root": "data/filings",
                "archive_root": "data/filings/announcements",
                "temp_root": "data/filings/announcements/tmp",
                "quarantine_root": "data/filings/announcements/quarantine",
                "require_mount": False,
            },
            "storage": {"max_attachment_bytes": 1024 * 1024},
            "acquisition": {"source_routes": ["cninfo", "sse", "szse"]},
        },
        project_root=tmp_path,
    )


def _make_valuation_config(
    *,
    cache_enabled: bool = True,
    max_entries: int = 2,
    ttl_hours: int = 24,
    artifact_dir: str = "data/reports/dcf_workbooks",
):
    return SimpleNamespace(
        modules={
            "valuation": {
                "enabled": True,
                "dcf": {
                    "beta": {"enabled": True, "window_days": 252},
                    "professional": {
                        "bounded_cache": {
                            "enabled": cache_enabled,
                            "max_entries": max_entries,
                            "ttl_hours": ttl_hours,
                        },
                        "workbook": {"artifact_dir": artifact_dir},
                    },
                },
            },
            "commodity_market_data": {"enabled": True, "special_commodity_market_data": {"enabled": True}},
            "fx_market_data": {"enabled": False},
        }
    )


# ---------------------------------------------------------------------------
# Architecture & isolation invariants
# ---------------------------------------------------------------------------


def test_extracted_services_obey_static_architecture_constraints():
    for path in SERVICE_FILES:
        src = path.read_text(encoding="utf-8")
        lines = src.splitlines()
        assert len(lines) <= 1350, f"{path.name} exceeded 1350 lines ({len(lines)})"
        assert "/tmp" not in src, f"{path.name} references /tmp"
        tree = ast.parse(src, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not any(
                        alias.name == p or alias.name.startswith(p + ".")
                        for p in FORBIDDEN_IMPORTS
                    ), f"{path.name} imports forbidden {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not any(
                    node.module == p or node.module.startswith(p + ".")
                    for p in FORBIDDEN_IMPORTS
                ), f"{path.name} imports forbidden {node.module}"
            elif isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"{path.name} contains bare except:"


def test_importing_extracted_services_does_not_import_data_manager():
    code = (
        "import sys; "
        "import research.dcf_context_assembler; "
        "import research.dcf_orchestration_service; "
        "import research.announcement_asset_orchestration; "
        "assert 'data_manager' not in sys.modules"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


# ---------------------------------------------------------------------------
# DcfContextAssembler
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resolve_business_profile_context_uses_phase1_adapter(tmp_path):
    assembler = DcfContextAssembler(
        research_config=SimpleNamespace(
            modules={"company_profile": {"corpus_root": str(tmp_path)}}
        )
    )
    ctx = await assembler._resolve_business_profile_context(
        storage=None,
        instrument_id="600519.SH",
        valuation_date="2025-05-01",
        industry_membership={"sw_l1_name": "食品饮料"},
        include_candidates=True,
    )
    assert ctx["instrument_id"] == "600519.SH"
    assert ctx["data_available_cutoff"] == "2025-05-01"
    assert ctx["knowledge_module_id"] == "kb.company_profile_annual.v1"
    assert "legacy_business_profile_retired" not in ctx["warnings"]
    assert "company_profile_index_not_found" in ctx["warnings"]


@pytest.mark.asyncio
async def test_dcf_context_futures_industry_candidates_and_tie_breaker():
    candidates = DcfContextAssembler._dcf_futures_industry_mapping_candidates(
        {
            "industry_code": "SW_001",
            "sw_l3_code": "SW_001",
            "sw_l2_code": "SW_002",
            "industry_name": "煤炭开采",
        }
    )
    assert candidates == ["SW_001", "SW_002", "煤炭开采"]
    assert DcfContextAssembler._dcf_mapping_strength("high") == 0.75
    assert DcfContextAssembler._dcf_mapping_strength("medium") == 0.5
    assert DcfContextAssembler._dcf_mapping_strength("low") == 0.25
    assert DcfContextAssembler._dcf_mapping_strength("0.8") == 0.8
    assert DcfContextAssembler._dcf_mapping_strength("bad") == 0.0

    class FakeFuturesStorage:
        def __init__(self, mappings):
            self._mappings = mappings

        def get_exposure_mappings(self, *, scope_type, scope_id):
            if scope_type == "instrument":
                return list(self._mappings)
            return []

        def get_cycle_diagnostics(self, series_id, *, as_of_date=None):
            return [
                {"lookback_years": 5, "latest_price": 100.0, "percentile": 0.4, "as_of_date": as_of_date},
                {"lookback_years": 10, "latest_price": 120.0, "mean_price": 95.0, "percentile": 0.8, "cycle_state": "high", "as_of_date": as_of_date},
            ]

    single_storage = FakeFuturesStorage(
        [
            {
                "mapping_id": "m1",
                "exposure_role": "revenue",
                "revenue_series_id": "ZC",
                "transmission_strength": "high",
            }
        ]
    )
    assembler = DcfContextAssembler(
        futures_storage_provider=lambda: single_storage,
        research_storage_provider=lambda: SimpleNamespace(
            get_industry_membership=lambda *a, **kw: {"industry_code": "SW_COAL"}
        ),
        research_config=SimpleNamespace(modules={"commodity_market_data": {"enabled": True}}),
        hooks={"to_thread": _inline_to_thread},
    )
    ctx = await assembler._get_dcf_futures_cycle_context("601088.SH", valuation_date="2025-05-01")
    assert ctx is not None
    assert ctx["status"] == "success"
    assert ctx["selected_series_id"] == "ZC"
    assert ctx["commodity_price_assumption"] == 120.0
    assert ctx["cycle_index_level"] == 0.8
    assert ctx["diagnostic_lookback_years"] == 10

    tied_storage = FakeFuturesStorage(
        [
            {"mapping_id": "m1", "exposure_role": "revenue", "revenue_series_id": "ZC", "transmission_strength": "high"},
            {"mapping_id": "m2", "exposure_role": "revenue", "revenue_series_id": "JM", "transmission_strength": 0.75},
        ]
    )
    tied_assembler = DcfContextAssembler(
        futures_storage_provider=lambda: tied_storage,
        research_config=SimpleNamespace(modules={"commodity_market_data": {"enabled": True}}),
        hooks={"to_thread": _inline_to_thread},
    )
    assert await tied_assembler._get_dcf_futures_cycle_context("601088.SH") is None


@pytest.mark.asyncio
async def test_dcf_context_membership_shares_and_risk_free_rate():
    nodes = {
        "L3": {"industry_code": "L3", "industry_name": "白酒Ⅲ", "industry_level": 3, "parent_code": "L2"},
        "L2": {"industry_code": "L2", "industry_name": "白酒Ⅱ", "industry_level": 2, "parent_code": "L1"},
        "L1": {"industry_code": "L1", "industry_name": "食品饮料", "industry_level": 1, "parent_code": None},
    }

    class FakeStorage:
        def get_industry_membership_as_of(self, instrument_id, valuation_date, **kwargs):
            return {"taxonomy_system": "sw", "taxonomy_version": "2021", "mapped_industry_code": "L3"}

        def list_industry_taxonomy_records(self, *, industry_code, **kwargs):
            return [nodes[industry_code]] if industry_code in nodes else []

        def get_latest_valuation_input(self, instrument_id, *, as_of_date, include_diagnostics):
            return {"shares_outstanding": "1256197800", "as_of_date": as_of_date, "source": "local_db"}

        def list_risk_free_rate_series(self):
            return [{"series_id": "china_treasury_10y", "unit": "percent_annual", "currency": "CNY", "tenor": "10Y", "source": "chinabond"}]

        def get_risk_free_rate_observations(self, series_id, **kwargs):
            return [{"observation_date": "2025-04-30", "value": 2.15}]

    assembler = DcfContextAssembler(hooks={"to_thread": _inline_to_thread})
    storage = FakeStorage()
    membership = await assembler._get_dcf_industry_membership(
        storage,
        "600519.SH",
        valuation_date="2025-05-01",
        historical_request=True,
    )
    assert membership["sw_l1_name"] == "食品饮料"
    assert membership["sw_l2_name"] == "白酒Ⅱ"
    assert membership["sw_l3_name"] == "白酒Ⅲ"
    assert membership["mapping_status"] == "authoritative"

    bundle = await assembler._enrich_dcf_bundle_with_local_shares(
        storage,
        "600519.SH",
        {"latest_facts": {}},
        valuation_date="2025-05-01",
    )
    assert bundle["shares_outstanding"] == 1256197800.0
    assert bundle["lineage"]["shares_outstanding"]["lineage_hash"]

    rf = await assembler._get_dcf_risk_free_rate_context(
        storage,
        valuation_date="2025-05-01",
        exchange="SSE",
        currency="CNY",
    )
    assert rf["value"] == pytest.approx(0.0215)
    assert rf["lineage_hash"]


@pytest.mark.asyncio
async def test_dcf_context_special_commodity_fx_and_broker_risk_control():
    class FakeSpecialStorage:
        def get_series(self, series_id):
            return {"series_id": series_id, "active": True, "frequency": "annual"}

        def read_observations(self, **kwargs):
            return [
                {"series_id": "lithium", "observation_date": "2023-12-31", "value": 100.0, "currency": "CNY", "available_at": "2024-01-01T00:00:00+08:00"},
                {"series_id": "lithium", "observation_date": "2024-12-31", "value": 120.0, "currency": "CNY", "available_at": "2025-01-01T00:00:00+08:00"},
                {"series_id": "lithium", "observation_date": "2025-03-31", "value": 140.0, "currency": "CNY", "available_at": "2025-04-01T00:00:00+08:00"},
            ]

    assembler = DcfContextAssembler(
        special_commodity_storage_provider=lambda: FakeSpecialStorage(),
        research_config=SimpleNamespace(
            modules={
                "commodity_market_data": {
                    "special_commodity_market_data": {"enabled": True},
                    "diagnostics": {"lookback_years": [3], "min_observation_ratio": 0.7},
                },
                "fx_market_data": {"enabled": False},
            }
        ),
        hooks={"to_thread": _inline_to_thread},
    )
    sc_ctx = await assembler._get_dcf_special_commodity_context(
        valuation_date="2025-05-01",
        target_currency="CNY",
        business_profile_context={
            "instrument_id": "002460.SZ",
            "executable_exposure_mappings": [
                {
                    "source": "approved_company_business_profile",
                    "market_data_family": "special_commodity",
                    "exposure_role": "revenue",
                    "revenue_series_id": "lithium",
                }
            ],
        },
    )
    assert sc_ctx["status"] == "ready"
    assert sc_ctx["commodity_price_assumption"] == 140.0
    assert sc_ctx["cycle_state"] == "high"

    fx_ctx = await assembler._get_dcf_fx_context(valuation_date="2025-05-01", research_mode=True)
    assert fx_ctx["status"] == "disabled"
    assert fx_ctx["blockers"] == ["fx_market_data_disabled"]

    # Broker risk-control eligibility fails closed on ambiguous/provisional decision
    from research.broker_risk_control import BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE

    report_ok = SimpleNamespace(
        decision_state=EffectiveDecisionState.CURRENT,
        asset_id="asset-1",
        version_id="v1",
        content_hash="abc123",
    )
    report_amb = SimpleNamespace(
        decision_state=EffectiveDecisionState.AMBIGUOUS,
        asset_id="asset-1",
        version_id="v1",
        content_hash="abc123",
    )
    row = {
        "report_period": "2024-12-31",
        "fact_value": 500.0,
        "source": "annual_report",
        "source_file_id": "sf-1",
        "raw_fact": {
            "source_profile": BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            "annual_report_asset_id": "asset-1",
            "annual_report_observation_version": "v1",
            "annual_report_content_hash": "ABC123",
        },
    }
    ok_assembler = DcfContextAssembler(
        research_config=SimpleNamespace(modules={}),
        hooks={
            "get_announcement_asset_access": lambda **kw: SimpleNamespace(
                repository=SimpleNamespace(
                    schema_initialized=lambda: True,
                    get_effective_report=lambda inst, yr: report_ok,
                )
            )
        },
    )
    amb_assembler = DcfContextAssembler(
        research_config=SimpleNamespace(modules={}),
        hooks={
            "get_announcement_asset_access": lambda **kw: SimpleNamespace(
                repository=SimpleNamespace(
                    schema_initialized=lambda: True,
                    get_effective_report=lambda inst, yr: report_amb,
                )
            )
        },
    )
    assert ok_assembler._broker_risk_control_fact_is_current_eligible("600030.SH", row) is True
    assert amb_assembler._broker_risk_control_fact_is_current_eligible("600030.SH", row) is False

    broker_storage = SimpleNamespace(
        get_financial_numeric_facts=lambda *a, canonical_fact_name=None, **kw: [row]
        if canonical_fact_name == "net_capital"
        else [],
        get_financial_source_file_manifests=lambda **kw: [
            {"source_file_id": "sf-1", "published_at": "2025-03-30"}
        ],
    )
    enriched = ok_assembler._enrich_dcf_bundle_with_broker_risk_control_facts(
        broker_storage,
        "600030.SH",
        {"latest_facts": {}},
    )
    assert enriched["net_capital"] == 500.0
    assert enriched["latest_facts"]["net_capital_data_available_date"] == "2025-03-30"


# ---------------------------------------------------------------------------
# DcfOrchestrationService
# ---------------------------------------------------------------------------


def test_dcf_run_cache_shared_dict_hit_expiry_and_eviction():
    shared_cache = {}
    cfg = _make_valuation_config(cache_enabled=True, max_entries=2, ttl_hours=1)
    module_cfg = cfg.modules["valuation"]
    svc = DcfOrchestrationService(research_config=cfg, dcf_run_cache=shared_cache)
    assert svc._dcf_run_cache is shared_cache

    k1 = svc._build_dcf_run_cache_key("600519.SH", {"rev": 100}, 1500.0, {"g": 0.05})
    k2 = svc._build_dcf_run_cache_key("600519.SH", {"rev": 100}, 1500.0, {"g": 0.06})
    k3 = svc._build_dcf_run_cache_key("600519.SH", {"rev": 100}, 1500.0, {"g": 0.07})
    assert k1 != k2 != k3

    svc._store_dcf_run_cache(k1, {"instrument_id": "600519.SH", "status": "ok"}, module_cfg)
    shared_cache[k1]["created_at"] = "2026-01-01T00:00:01+00:00"
    svc._store_dcf_run_cache(k2, {"instrument_id": "600519.SH", "status": "ok"}, module_cfg)
    shared_cache[k2]["created_at"] = "2026-01-01T00:00:02+00:00"
    hit = svc._get_dcf_run_cache(k1, module_cfg)
    assert hit is not None
    assert hit["cache_info"]["cache_hit"] is True

    # Adding 3rd entry evicts oldest (k1)
    svc._store_dcf_run_cache(k3, {"instrument_id": "600519.SH", "status": "ok"}, module_cfg)
    assert list(sorted(shared_cache.keys())) == sorted([k2, k3])

    # Expired entry is purged on read
    shared_cache[k2]["expires_at_dt"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    assert svc._get_dcf_run_cache(k2, module_cfg) is None
    assert k2 not in shared_cache

    # Disabled cache returns None and stamps disabled metadata
    disabled_cfg = _make_valuation_config(cache_enabled=False).modules["valuation"]
    res = {"instrument_id": "600519.SH"}
    svc._store_dcf_run_cache("k_disabled", res, disabled_cfg)
    assert res["cache_info"] == {"enabled": False, "cache_hit": False}
    assert svc._get_dcf_run_cache(k3, disabled_cfg) is None


@pytest.mark.asyncio
async def test_get_research_dcf_valuation_uses_hooks_and_cache(monkeypatch, tmp_path):
    shared_cache = {}
    cfg = _make_valuation_config(
        cache_enabled=True,
        max_entries=4,
        artifact_dir=str(tmp_path),
    )
    fake_bundle = {
        "instrument_id": "600519.SH",
        "report_period": "2024-12-31",
        "data_available_date": "2025-04-01",
        "currency": "CNY",
        "facts": {
            "balance_sheet": {"total_cash": 100.0, "short_term_loans": 10.0},
            "cash_flow_sheet": {"pay_fixed_assets_etc_cash": -5.0},
        },
        "latest_facts": {},
    }
    storage = SimpleNamespace(
        get_financial_statement_bundles=lambda *a, **kw: [fake_bundle],
        get_financial_statement_bundle=lambda *a, **kw: fake_bundle,
    )
    db_ops = SimpleNamespace(
        get_instrument_by_id=AsyncMock(
            return_value={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"}
        ),
        get_daily_data=AsyncMock(return_value=pd.DataFrame([{"close": 1500.0}])),
    )
    run_dcf_mock = MagicMock(
        return_value={"status": "success", "instrument_id": "600519.SH", "warnings": ["w1"]}
    )
    monkeypatch.setattr(
        "research.valuation_service.ResearchValuationService.run_dcf",
        run_dcf_mock,
    )

    svc = DcfOrchestrationService(
        db_ops=db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        dcf_run_cache=shared_cache,
        hooks={
            "to_thread": _inline_to_thread,
            "_get_dcf_industry_membership": AsyncMock(return_value={"sw_l1_name": "食品饮料"}),
            "_get_dcf_risk_free_rate_context": AsyncMock(
                return_value={"value": 0.02, "source": "local", "lineage_hash": "rf1"}
            ),
            "get_research_beta": AsyncMock(
                return_value={
                    "items": [
                        {
                            "status": "success",
                            "beta": 0.9,
                            "benchmark_family": "market_default",
                        }
                    ]
                }
            ),
            "_get_dcf_futures_cycle_context": AsyncMock(return_value=None),
            "_get_dcf_special_commodity_context": AsyncMock(
                return_value={"status": "blocked", "blockers": ["missing_spread"]}
            ),
            "_get_dcf_fx_context": AsyncMock(
                return_value={"status": "disabled", "blockers": ["fx_market_data_disabled"], "assumptions": {}}
            ),
        },
    )

    first = await svc.get_research_dcf_valuation("600519.SH", valuation_date="2025-05-01")
    second = await svc.get_research_dcf_valuation("600519.SH", valuation_date="2025-05-01")
    assert run_dcf_mock.call_count == 1
    assert first["cache_info"]["cache_hit"] is False
    assert second["cache_info"]["cache_hit"] is True
    assert "special_commodity_market_data_missing_spread" in first["warnings"]
    assert "fx_market_data_fx_market_data_disabled" in first["warnings"]
    assert "legacy_business_profile_retired" not in first["business_profile_context"]["warnings"]
    assert first["business_profile_context"]["knowledge_module_id"] == "kb.company_profile_annual.v1"

    # Workbook artifact validation
    good = tmp_path / "dcf_abc123.xlsx"
    good.write_bytes(b"ok")
    assert await svc.get_research_dcf_workbook_artifact("dcf_abc123") == good.resolve()
    with pytest.raises(ValueError):
        await svc.get_research_dcf_workbook_artifact("../dcf_escape")


# ---------------------------------------------------------------------------
# AnnouncementAssetOrchestrationService
# ---------------------------------------------------------------------------


def test_announcement_asset_access_routes_and_scheduler_commands(monkeypatch, tmp_path):
    from research.announcements import (
        AnnouncementAcquisitionConfig,
        AnnouncementAcquisitionService,
        AnnouncementAttachmentRetriever,
        AnnouncementProviderCapabilities,
        AnnouncementProviderRegistry,
        AnnouncementRouteConfig,
    )

    config = _make_asset_config(tmp_path, enabled=True)
    research_cfg = SimpleNamespace(
        modules={"official_announcement_assets": config.normalized_mapping()},
        storage=SimpleNamespace(db_path=str(tmp_path / "research.db")),
    )
    providers = [
        SimpleNamespace(
            source_name=name,
            capabilities=AnnouncementProviderCapabilities(
                exchanges=frozenset(exchanges),
                supports_market_scope=True,
                supports_instrument_scope=name != "bse",
                supports_date_filter=True,
                supports_category_filter=name != "bse",
            ),
        )
        for name, exchanges in (
            ("cninfo", {"SSE", "SZSE", "BSE"}),
            ("sse", {"SSE"}),
            ("szse", {"SZSE"}),
            ("bse", {"BSE"}),
        )
    ]
    acq_service = AnnouncementAcquisitionService(
        registry=AnnouncementProviderRegistry(providers),
        config=AnnouncementAcquisitionConfig(
            default_route=AnnouncementRouteConfig(sources=("cninfo",)),
            purpose_routes={"other": {"SSE": AnnouncementRouteConfig(sources=("cninfo",))}},
            provider_configs={"cninfo": {"enabled": True}},
        ),
    )
    retriever = object()
    monkeypatch.setattr(
        AnnouncementAttachmentRetriever,
        "from_provider_configs",
        MagicMock(return_value=retriever),
    )

    svc = AnnouncementAssetOrchestrationService(
        research_config=research_cfg,
        official_announcement_service_builder=lambda: acq_service,
    )
    access = svc._get_announcement_asset_access(initialize_schema=False)
    assert access.service.acquisition_service is acq_service
    assert access.service.attachment_retriever is retriever
    assert acq_service.config.route_for("official_announcement_assets", "SSE").sources == (
        "sse",
        "cninfo",
    )
    assert acq_service.config.route_for("official_announcement_assets", "BSE").sources == (
        "cninfo",
    )
    assert acq_service.config.route_for("other", "SSE").sources == ("cninfo",)
    assert not (tmp_path / "research.db").exists()

    commands = svc._get_announcement_asset_scheduler_commands(initialize_schema=False)
    assert set(commands.runners) == {LATEST_BACKFILL_JOB, DAILY_UPDATE_JOB}
    assert all(
        runner == svc._run_announcement_asset_operation
        for runner in commands.runners.values()
    )

    # Bounded config helper & timestamp helper
    op = SimpleNamespace(scope={"bounds": {"max_pages": 7, "max_download_bytes": 4096}}, progress={})
    bounded = AnnouncementAssetOrchestrationService._announcement_asset_bounded_config(config, op)
    assert bounded.discovery.max_pages == 7
    assert bounded.acquisition.max_task_download_bytes == 4096
    assert AnnouncementAssetOrchestrationService._announcement_asset_timestamp(
        date(2025, 5, 1)
    ) == "2025-05-01T00:00:00+00:00"
    assert AnnouncementAssetOrchestrationService._announcement_asset_timestamp("bad") is None


@pytest.mark.asyncio
async def test_announcement_asset_shared_reads_schedule_check_and_master_refresh(tmp_path):
    config = _make_asset_config(tmp_path, enabled=False)
    repo_uninit = SimpleNamespace(schema_initialized=lambda: False)
    access_uninit = SimpleNamespace(config=config, repository=repo_uninit, service=SimpleNamespace(acquisition_service=None))
    commands_stub = SimpleNamespace(config=config)
    start_job = AsyncMock(return_value={"status": "completed"})

    svc = AnnouncementAssetOrchestrationService(
        research_config=SimpleNamespace(
            modules={"official_announcement_assets": config.normalized_mapping()},
            storage=SimpleNamespace(db_path=str(tmp_path / "research.db")),
        ),
        hooks={
            "to_thread": _inline_to_thread,
            "_get_announcement_asset_access": lambda **kw: access_uninit,
            "_get_announcement_asset_scheduler_commands": lambda **kw: commands_stub,
            "_start_and_execute_announcement_asset_job": start_job,
            "run_master_governance": AsyncMock(
                return_value={
                    "status": "success",
                    "finished_at": "2025-05-01T08:00:00Z",
                    "summary": {"exchanges": ["SSE", "SZSE", "BSE"]},
                    "errors": [],
                }
            ),
        },
    )

    assert await svc.list_shared_annual_report_assets(limit=10, offset=0) == {
        "items": [],
        "returned": 0,
        "limit": 10,
        "offset": 0,
    }
    assert await svc.get_shared_annual_report_asset("600519.SH") is None
    assert await svc.get_shared_annual_report_asset_request("req-1", principal="u1") is None
    readiness = await svc.get_shared_annual_report_readiness(operator=True)
    assert readiness["status"] == "not_initialized"
    assert readiness["operator_diagnostics"] == {}
    assert await svc.resume_shared_annual_report_pending_work(limit=5000) == {
        "asset_operation_ids": [],
        "resumed": 0,
    }
    with pytest.raises(FileNotFoundError):
        await svc.get_shared_annual_report_content("asset-1")
    with pytest.raises(PermissionError):
        await svc.get_shared_annual_report_exact_observation_content(object(), authorized_internal=False)

    with pytest.raises(ValueError, match="daily schedule mismatch"):
        await svc.run_annual_report_asset_daily_update(expected_schedule={"timezone": "UTC"})

    await svc.run_annual_report_asset_latest_backfill(as_of="2025-05-01", principal_id="op-1")
    start_job.assert_awaited_once_with(
        LATEST_BACKFILL_JOB,
        trigger_kind="manual",
        scope={"as_of": "2025-05-01"},
        bounds=None,
        principal_id="op-1",
    )


def test_announcement_asset_master_refresh_persists_evidence(tmp_path):
    config = _make_asset_config(tmp_path, enabled=False)
    svc = AnnouncementAssetOrchestrationService(
        research_config=SimpleNamespace(
            modules={"official_announcement_assets": config.normalized_mapping()},
            storage=SimpleNamespace(db_path=str(tmp_path / "research.db")),
        ),
        hooks={
            "run_master_governance": AsyncMock(
                return_value={
                    "status": "success",
                    "finished_at": "2025-05-01T08:00:00Z",
                    "summary": {"exchanges": ["SSE", "SZSE", "BSE"]},
                    "errors": [],
                }
            ),
        },
    )
    persisted = []
    evidence = svc._refresh_announcement_asset_master_data(
        repository=SimpleNamespace(persist_operational_report=lambda **kw: persisted.append(kw)),
        config=config,
        operation_id="op-refresh",
    )
    assert evidence["status"] == "complete"
    assert len(persisted) == 1
    assert persisted[0]["operation_id"] == "op-refresh"
