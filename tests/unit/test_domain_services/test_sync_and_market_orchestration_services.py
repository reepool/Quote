"""Offline unit, parity, and architecture-boundary tests for Wave 1 Track 2B-W1-C services."""

from __future__ import annotations

import ast
import inspect
import sys
import types
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest

from research.financial_orchestration_service import FinancialOrchestrationService
from research.futures_orchestration_service import FuturesOrchestrationService
from research.fx_and_commodity_orchestration_service import (
    FxAndCommodityOrchestrationService,
)
from research.industry_orchestration_service import IndustryOrchestrationService

REPO_ROOT = Path(__file__).resolve().parents[3]

SERVICE_FILES = [
    REPO_ROOT / "research" / "industry_orchestration_service.py",
    REPO_ROOT / "research" / "financial_orchestration_service.py",
    REPO_ROOT / "research" / "futures_orchestration_service.py",
    REPO_ROOT / "research" / "fx_and_commodity_orchestration_service.py",
]

FORBIDDEN_IMPORT_ROOTS = {
    "data_manager",
    "api",
    "scheduler",
    "main",
    "scripts",
    "tests",
    "openspec",
}

EXPECTED_METHODS: Dict[str, tuple[type, List[str]]] = {
    "industry": (
        IndustryOrchestrationService,
        [
            "run_industry_shadow_sync",
            "run_industry_standard_sync",
            "rebuild_official_industry_standard",
            "run_industry_index_analysis_sync",
            "run_industry_index_analysis_backfill",
            "_run_industry_index_analysis_backfill_chunked",
            "_parse_backfill_date",
            "_iter_backfill_date_chunks",
            "_build_index_analysis_chunked_result",
            "run_industry_official_mapping_refresh",
            "run_industry_standard_gap_fill_sync",
            "sync_risk_free_rate",
        ],
    ),
    "financial": (
        FinancialOrchestrationService,
        [
            "run_financial_summary_shadow_sync",
            "run_shareholder_shadow_sync",
            "run_shareholder_incremental_sync",
            "run_financial_statements_shadow_sync",
            "run_financial_l1_full_import",
            "run_financial_disclosure_incremental_sync",
            "run_broker_risk_control_incremental_sync",
            "run_financial_disclosure_reconciliation_sync",
            "run_analyst_forecast_shadow_sync",
            "run_research_report_shadow_sync",
            "run_sentiment_event_shadow_sync",
            "run_valuation_history_rebuild",
            "run_valuation_input_sync",
            "run_risk_snapshot_rebuild",
            "run_technical_snapshot_refresh",
        ],
    ),
    "futures": (
        FuturesOrchestrationService,
        [
            "run_futures_market_data_sync",
            "run_futures_trading_day_governance",
            "run_futures_official_calendar_backfill",
            "run_futures_master_governance",
            "run_futures_master_discovery_governance",
            "refresh_futures_cycle_diagnostics",
            "recompute_futures_spreads",
            "get_research_futures_readiness",
            "get_research_futures_instruments",
            "get_research_futures_dictionary",
            "get_research_futures_instrument_detail",
            "get_research_futures_contracts",
            "get_research_futures_contract_prices",
            "get_research_futures_series",
            "get_research_futures_default_prices",
            "get_research_futures_mapping",
            "get_research_futures_calendar",
            "get_research_futures_trading_day_governance",
            "get_research_futures_calendar_evidence",
            "get_research_futures_target_dates",
            "get_research_futures_source_manifests",
            "get_research_futures_prices",
            "get_research_futures_cycle_diagnostics",
            "get_research_futures_spreads",
            "get_research_futures_spread_values",
            "get_research_company_futures_exposure",
        ],
    ),
    "fx_and_commodity": (
        FxAndCommodityOrchestrationService,
        [
            "run_fx_master_sync",
            "run_fx_calendar_governance",
            "run_fx_rate_sync",
            "run_fx_rate_backfill",
            "run_fx_derivation_sync",
            "run_fx_quality_check",
            "get_research_fx_readiness",
            "get_research_fx_dictionary",
            "get_research_fx_series",
            "get_research_fx_rates",
            "convert_research_fx_rate",
            "get_research_fx_indices",
            "get_research_fx_index_observations",
            "run_special_commodity_master_sync",
            "run_special_commodity_price_sync",
            "run_special_commodity_calendar_governance",
            "get_special_commodity_dictionary",
            "get_special_commodity_series",
            "get_special_commodity_observations",
            "get_special_commodity_diagnostics",
            "get_special_commodity_policy_events",
            "run_special_commodity_policy_discovery",
            "get_special_commodity_policy_candidates",
            "review_special_commodity_policy_candidate",
            "get_special_commodity_source_documents",
            "get_special_commodity_indicators",
            "run_special_commodity_series_catalog_sync",
            "get_special_commodity_series_candidates",
        ],
    ),
}


def _make_config(
    *,
    enabled: bool = True,
    modules: Dict[str, Any] | None = None,
    sources: Dict[str, Any] | None = None,
    markets: List[str] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        enabled=enabled,
        modules=modules or {},
        sources=sources or {},
        markets=markets if markets is not None else ["SSE", "SZSE", "BSE"],
    )


def _install_fake_module(monkeypatch: pytest.MonkeyPatch, name: str, **attrs: Any) -> types.ModuleType:
    mod = types.ModuleType(name)
    for key, val in attrs.items():
        setattr(mod, key, val)
    monkeypatch.setitem(sys.modules, name, mod)
    return mod


def _dm_methods_ast() -> Dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    src = (REPO_ROOT / "data_manager.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    dm_cls = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "DataManager"
    )
    return {
        item.name: item
        for item in dm_cls.body
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
    }


def _sig_shape(node: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[bool, List[str], List[str], List[str]]:
    args = [a.arg for a in node.args.args if a.arg != "self"]
    kwonly = [a.arg for a in node.args.kwonlyargs]
    defaults = [ast.dump(d) for d in node.args.defaults]
    kw_defaults = [ast.dump(d) if d is not None else "NONE" for d in node.args.kw_defaults]
    return (isinstance(node, ast.AsyncFunctionDef), args, kwonly, defaults + kw_defaults)


# ---------------------------------------------------------------------------
# Architecture & signature-parity guardrails
# ---------------------------------------------------------------------------


def test_service_files_respect_line_budget_and_import_boundaries() -> None:
    for path in SERVICE_FILES:
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert len(lines) <= 1350, f"{path.name} exceeds 1350 lines: {len(lines)}"
        assert "/tmp" not in text, f"{path.name} references /tmp"

        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"{path.name} has bare except:"
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in FORBIDDEN_IMPORT_ROOTS, (
                        f"{path.name} imports forbidden module {alias.name}"
                    )
                    assert alias.name != "utils.task_manager", (
                        f"{path.name} imports forbidden utils.task_manager"
                    )
            if isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in FORBIDDEN_IMPORT_ROOTS, (
                    f"{path.name} imports forbidden module {node.module}"
                )
                assert node.module != "utils.task_manager", (
                    f"{path.name} imports forbidden utils.task_manager"
                )


def test_all_81_methods_match_datamanager_signatures() -> None:
    dm_methods = _dm_methods_ast()
    total = 0
    for domain, (cls, names) in EXPECTED_METHODS.items():
        cls_src = Path(inspect.getsourcefile(cls)).read_text(encoding="utf-8")
        cls_tree = ast.parse(cls_src)
        cls_node = next(
            node for node in cls_tree.body if isinstance(node, ast.ClassDef) and node.name == cls.__name__
        )
        svc_methods = {
            item.name: item
            for item in cls_node.body
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        for name in names:
            assert name in dm_methods, f"missing in DataManager: {name}"
            assert name in svc_methods, f"missing in {cls.__name__} ({domain}): {name}"
            assert _sig_shape(svc_methods[name]) == _sig_shape(dm_methods[name]), (
                f"signature mismatch for {cls.__name__}.{name}"
            )
            total += 1
    assert total == 81


# ---------------------------------------------------------------------------
# IndustryOrchestrationService
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_industry_service_guards_and_governance_hooks(monkeypatch: pytest.MonkeyPatch) -> None:
    disabled_svc = IndustryOrchestrationService(
        db_ops=object(),
        research_storage_provider=lambda: object(),
        research_config=_make_config(enabled=False),
    )
    assert (await disabled_svc.run_industry_shadow_sync())["status"] == "disabled"
    assert (await disabled_svc.run_industry_standard_sync())["status"] == "disabled"
    assert (await disabled_svc.rebuild_official_industry_standard())["status"] == "disabled"
    assert (await disabled_svc.run_industry_index_analysis_sync())["status"] == "disabled"
    assert (
        await disabled_svc.run_industry_index_analysis_backfill(
            start_date="2025-01-01", end_date="2025-01-02"
        )
    )["status"] == "disabled"
    assert (await disabled_svc.run_industry_official_mapping_refresh())["status"] == "disabled"

    no_storage_svc = IndustryOrchestrationService(
        db_ops=object(),
        research_storage_provider=lambda: None,
        research_config=_make_config(enabled=True, modules={"industry": {"enabled": True}}),
    )
    assert (await no_storage_svc.run_industry_shadow_sync())["status"] == "unavailable"
    with pytest.raises(RuntimeError, match="research storage is not initialized"):
        await no_storage_svc.sync_risk_free_rate()

    calls: List[tuple[str, Any]] = []

    class FakeShadowSync:
        def __init__(self, *, db_ops: Any, storage: Any, research_config: Any) -> None:
            calls.append(("shadow_init", (db_ops, storage)))

        async def sync(self, **kwargs: Any) -> Dict[str, Any]:
            calls.append(("shadow_sync", kwargs))
            return {"status": "success", "rows": 3}

    class FakeStandardSync:
        def __init__(self, *, db_ops: Any, storage: Any, research_config: Any) -> None:
            calls.append(("std_init", (db_ops, storage)))

        async def sync(self, **kwargs: Any) -> Dict[str, Any]:
            calls.append(("std_sync", kwargs))
            return {"status": "success", "rows": 5}

        async def refresh_official_mapping_cache(self, **kwargs: Any) -> Dict[str, Any]:
            calls.append(("refresh_map", kwargs))
            return {"status": "success", "mapped": 10}

    class FakeRfrSync:
        def __init__(self, storage: Any) -> None:
            self.storage = storage

        def sync(self, *, data_as_of: str | None = None) -> Dict[str, Any]:
            return {"status": "success", "data_as_of": data_as_of}

    _install_fake_module(monkeypatch, "research.industry_sync", IndustryShadowSyncService=FakeShadowSync)
    _install_fake_module(monkeypatch, "research.industry_standard_sync", IndustryStandardSyncService=FakeStandardSync)
    _install_fake_module(monkeypatch, "research.risk_free_rate_sync", RiskFreeRateSyncService=FakeRfrSync)

    async def fake_gov(*, exchanges: Any, job_name: str, job_type: str = "current") -> Dict[str, Any]:
        calls.append(("gov", (exchanges, job_name, job_type)))
        return {"ok": True, "job_name": job_name}

    storage = object()
    svc = IndustryOrchestrationService(
        db_ops="db",
        research_storage_provider=lambda: storage,
        research_config=_make_config(
            enabled=True,
            modules={"industry": {"enabled": True, "standard": {"enabled": True}}},
        ),
        hooks={"_ensure_research_job_instrument_master_governance": fake_gov},
    )

    shadow_res = await svc.run_industry_shadow_sync(exchanges=["SSE"], limit_per_exchange=2)
    assert shadow_res["instrument_master_governance"] == {"ok": True, "job_name": "industry_shadow_sync"}

    std_res = await svc.run_industry_standard_sync(exchanges=["SZSE"], force_component_refresh=True)
    assert std_res["instrument_master_governance"] == {"ok": True, "job_name": "industry_standard_sync"}

    map_res = await svc.run_industry_official_mapping_refresh(exchanges=["SSE"])
    assert map_res == {"status": "success", "mapped": 10}

    rfr_res = await svc.sync_risk_free_rate(data_as_of="2025-12-31")
    assert rfr_res == {"status": "success", "data_as_of": "2025-12-31"}


@pytest.mark.asyncio
async def test_industry_rebuild_and_gap_fill_and_chunked_backfill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: Dict[str, Any] = {}

    async def fake_rebuild(manager: Any, **kwargs: Any) -> Dict[str, Any]:
        sync_res = await manager.run_industry_standard_sync(exchanges=kwargs["exchanges"])
        readiness = await manager.get_research_industry_standard_readiness()
        seen["kwargs"] = kwargs
        return {"status": "success", "sync": sync_res, "readiness": readiness}

    _install_fake_module(
        monkeypatch,
        "research.industry_standard_operations",
        rebuild_official_industry_standard=fake_rebuild,
    )

    coverage_seq = iter(
        [
            {
                "missing_authoritative_membership_count": 2,
                "targeted_missing_instrument_ids_by_exchange": {"SSE": ["600000.SH", "600519.SH"]},
            },
            {
                "missing_authoritative_membership_count": 1,
                "targeted_missing_instrument_ids_by_exchange": {"SSE": ["600519.SH"]},
            },
        ]
    )

    async def fake_gaps(**kwargs: Any) -> Dict[str, Any]:
        return next(coverage_seq)

    async def fake_std_sync(**kwargs: Any) -> Dict[str, Any]:
        return {"status": "success", "targeted": kwargs}

    async def fake_readiness() -> Dict[str, Any]:
        return {"status": "ready"}

    svc = IndustryOrchestrationService(
        research_storage_provider=lambda: object(),
        research_config=_make_config(
            enabled=True,
            modules={"industry": {"enabled": True, "standard": {"enabled": True}}},
            sources={"swsresearch": {"index_analysis": {"enabled": True, "supported_index_types": ["一级行业", "二级行业"]}}},
        ),
        hooks={
            "get_research_industry_standard_coverage_gaps": fake_gaps,
            "run_industry_standard_sync": fake_std_sync,
            "get_research_industry_standard_readiness": fake_readiness,
        },
    )

    rebuild_res = await svc.rebuild_official_industry_standard(exchanges=["SSE"], limit_per_exchange=1)
    assert rebuild_res["readiness"] == {"status": "ready"}
    assert rebuild_res["sync"]["status"] == "success"

    gap_res = await svc.run_industry_standard_gap_fill_sync(exchanges=["SSE"])
    assert gap_res["status"] == "degraded"
    assert gap_res["repaired_instrument_count"] == 1
    assert gap_res["remaining_missing_instrument_count"] == 1

    # Chunked backfill via hook + static date helpers
    assert svc._parse_backfill_date("20250131") == date(2025, 1, 31)
    chunks = list(svc._iter_backfill_date_chunks(date(2025, 1, 15), date(2025, 4, 10), "quarter"))
    assert chunks == [(date(2025, 1, 15), date(2025, 3, 31)), (date(2025, 4, 1), date(2025, 4, 10))]
    with pytest.raises(ValueError, match="chunk_frequency"):
        list(svc._iter_backfill_date_chunks(date(2025, 1, 1), date(2025, 1, 2), "decade"))

    chunk_calls: List[Dict[str, Any]] = []

    async def fake_backfill(**kwargs: Any) -> Dict[str, Any]:
        chunk_calls.append(kwargs)
        if len(chunk_calls) == 2:
            return {"status": "failed", "rows_written": 0, "reason": "boom"}
        return {"status": "success", "rows_written": 7}

    svc.hooks["run_industry_index_analysis_backfill"] = fake_backfill
    chunked = await svc.run_industry_index_analysis_backfill(
        start_date="2025-01-01",
        end_date="2025-01-02",
        source="akshare",
        chunk_frequency="day",
        split_index_types=False,
        stop_on_error=True,
    )
    assert chunked["status"] == "partial_success"
    assert chunked["chunks_total"] == 2
    assert chunked["chunks_failed"] == 1
    assert chunked["rows_written"] == 7


# ---------------------------------------------------------------------------
# FinancialOrchestrationService
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_financial_service_orchestration_and_hooks(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: List[tuple[str, Any]] = []

    def make_fake_sync_cls(label: str):
        class FakeSync:
            def __init__(self, *, db_ops: Any, storage: Any, research_config: Any, **extra: Any) -> None:
                calls.append((f"{label}_init", extra))

            async def sync(self, **kwargs: Any) -> Dict[str, Any]:
                calls.append((f"{label}_sync", kwargs))
                return {"status": "success", "service": label}

        return FakeSync

    _install_fake_module(
        monkeypatch,
        "research.financial_summary_sync",
        FinancialSummaryShadowSyncService=make_fake_sync_cls("fin_summary"),
    )
    _install_fake_module(
        monkeypatch,
        "research.shareholder_sync",
        ShareholderShadowSyncService=make_fake_sync_cls("sh_shadow"),
    )
    _install_fake_module(
        monkeypatch,
        "research.shareholder_incremental_sync",
        ShareholderIncrementalSyncService=make_fake_sync_cls("sh_inc"),
    )
    _install_fake_module(
        monkeypatch,
        "research.financial_disclosure_incremental_sync",
        FinancialDisclosureIncrementalSyncService=make_fake_sync_cls("disc"),
    )
    _install_fake_module(
        monkeypatch,
        "research.analyst_forecast_sync",
        AnalystForecastShadowSyncService=make_fake_sync_cls("analyst"),
    )
    _install_fake_module(
        monkeypatch,
        "research.research_report_sync",
        ResearchReportShadowSyncService=make_fake_sync_cls("report"),
    )
    _install_fake_module(
        monkeypatch,
        "research.sentiment_event_sync",
        SentimentEventShadowSyncService=make_fake_sync_cls("sentiment"),
    )
    _install_fake_module(
        monkeypatch,
        "research.valuation_history_sync",
        ValuationHistoryRebuildService=make_fake_sync_cls("val_hist"),
    )
    _install_fake_module(
        monkeypatch,
        "research.valuation_input_sync",
        ValuationInputSyncService=make_fake_sync_cls("val_inp"),
    )
    _install_fake_module(
        monkeypatch,
        "research.risk_snapshot_sync",
        RiskSnapshotRebuildService=make_fake_sync_cls("risk"),
    )
    _install_fake_module(
        monkeypatch,
        "research.technical_snapshot_sync",
        TechnicalIndicatorLatestRefreshService=make_fake_sync_cls("tech"),
    )

    def fake_broker_backfill(**kwargs: Any) -> Dict[str, Any]:
        calls.append(("broker", kwargs))
        return {"status": "success"}

    _install_fake_module(
        monkeypatch,
        "research.broker_risk_control_backfill",
        run_broker_risk_control_backfill=fake_broker_backfill,
    )

    async def fake_full_import(**kwargs: Any) -> Dict[str, Any]:
        calls.append(("l1_full", kwargs))
        return {"status": "success", "periods": kwargs["report_periods"]}

    _install_fake_module(
        monkeypatch,
        "research.financial_l1_full_import",
        DEFAULT_ACCEPTED_SOURCE_GAPS=(),
        DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES=(),
        DEFAULT_EXCHANGES=("SSE", "SZSE"),
        DEFAULT_SCHEDULER_LOG_ROOT=Path("data/QuoteBak/test_logs"),
        DEFAULT_SOURCE_ORDER=("cninfo",),
        resolve_full_import_log_dir=lambda log_dir, **kw: Path(log_dir or "data/QuoteBak/test_logs/run1"),
        resolve_report_periods=lambda **kw: ["2024Q4"],
        run_full_import=fake_full_import,
    )
    _install_fake_module(
        monkeypatch,
        "research.financial_coverage_audit",
        DEFAULT_REQUIRED_CANONICAL_FACTS=("revenue",),
    )
    _install_fake_module(
        monkeypatch,
        "research.financial_local_core_manifest",
        load_financial_disclosure_events=lambda path: [],
    )
    _install_fake_module(
        monkeypatch,
        "research.financial_source_field_mapping",
        MAPPING_VERSION="v1",
    )

    import research as research_pkg

    fake_fin_stmt_cls = make_fake_sync_cls("fin_stmt")
    _install_fake_module(
        monkeypatch,
        "research.financial_statements_sync",
        FinancialStatementsShadowSyncService=fake_fin_stmt_cls,
    )
    monkeypatch.setitem(
        research_pkg.__dict__,
        "FinancialStatementsShadowSyncService",
        fake_fin_stmt_cls,
    )

    async def fake_gov(*, exchanges: Any, job_name: str, job_type: str = "current") -> Dict[str, Any]:
        calls.append(("gov", (job_name, job_type)))
        return {"job_name": job_name, "job_type": job_type}

    async def fake_adjust(*args: Any, **kwargs: Any) -> tuple[Any, str]:
        return args[0], "qfq"

    asset_access_sentinel = object()
    svc = FinancialOrchestrationService(
        db_ops="db",
        research_storage_provider=lambda: object(),
        research_config=_make_config(
            enabled=True,
            modules={
                "shareholders": {"enabled": True},
                "financial_statements": {
                    "enabled": True,
                    "broker_risk_control_reports": {"enabled": True},
                },
                "analyst_forecasts": {"enabled": True},
                "research_reports": {"enabled": True},
                "sentiment_events": {"enabled": True},
                "valuation": {"enabled": False},
                "risk": {"enabled": True},
                "technical": {"enabled": True, "latest_cache": {"enabled": True}},
            },
        ),
        data_config=SimpleNamespace(name="data_cfg"),
        hooks={
            "_ensure_research_job_instrument_master_governance": fake_gov,
            "_get_announcement_asset_access": lambda *, initialize_schema=True: asset_access_sentinel,
            "_apply_research_adjustment": fake_adjust,
        },
    )

    assert (await svc.run_financial_summary_shadow_sync())["service"] == "fin_summary"
    assert (await svc.run_shareholder_shadow_sync())["service"] == "sh_shadow"
    assert (await svc.run_shareholder_incremental_sync())["service"] == "sh_inc"
    assert (await svc.run_financial_statements_shadow_sync())["service"] == "fin_stmt"
    assert (await svc.run_financial_l1_full_import())["periods"] == ["2024Q4"]
    assert (await svc.run_financial_disclosure_incremental_sync())["service"] == "disc"
    assert (await svc.run_financial_disclosure_reconciliation_sync())["service"] == "disc"
    broker_res = await svc.run_broker_risk_control_incremental_sync(dry_run=True)
    assert broker_res["mode"] == "incremental_update"
    assert broker_res["lookback_days"] == 14
    assert broker_res["overlap_days"] == 3
    assert any(k == "broker" and v["shared_asset_access"] is asset_access_sentinel for k, v in calls)
    assert (await svc.run_analyst_forecast_shadow_sync())["service"] == "analyst"
    assert (await svc.run_research_report_shadow_sync())["service"] == "report"
    assert (await svc.run_sentiment_event_shadow_sync())["service"] == "sentiment"
    assert (await svc.run_valuation_history_rebuild())["status"] == "disabled"
    vh_res = await svc.run_valuation_history_rebuild(allow_disabled_module=True)
    assert vh_res["instrument_master_governance"]["job_type"] == "historical"
    vi_res = await svc.run_valuation_input_sync(sync_mode="backfill")
    assert vi_res["instrument_master_governance"]["job_type"] == "historical"
    assert (await svc.run_risk_snapshot_rebuild())["service"] == "risk"
    tech_res = await svc.run_technical_snapshot_refresh(adjustment="forward")
    assert tech_res["service"] == "tech"
    assert any(k == "tech_init" and v["adjust_quotes"] is fake_adjust for k, v in calls)
    with pytest.raises(ValueError, match="adjust must be one of"):
        await svc.run_technical_snapshot_refresh(adjustment="bogus")

    # Missing required hooks fail closed
    no_hook_fin = FinancialOrchestrationService(
        db_ops="db",
        research_storage_provider=lambda: object(),
        research_config=_make_config(
            enabled=True,
            modules={"technical": {"enabled": True, "latest_cache": {"enabled": True}}},
        ),
    )
    with pytest.raises(RuntimeError, match="missing required hook: _apply_research_adjustment"):
        await no_hook_fin.run_technical_snapshot_refresh()


# ---------------------------------------------------------------------------
# FuturesOrchestrationService
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_futures_service_sync_governance_and_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeStorage:
        def list_instruments(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
            return [{"instrument_id": "CU", "exchange": "SHFE", "unit": "ton", "currency": "CNY"}]

        def list_series(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
            return [{"series_id": "CU_MAIN", "series_type": "main_continuous"}]

        def list_categories(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
            return [{"category_id": "metals"}]

        def list_source_manifests(self, *, enabled_only: bool = False) -> List[Dict[str, Any]]:
            return [{"source_profile": "shfe"}]

        def get_instrument(self, instrument_id: str) -> Dict[str, Any] | None:
            return {"instrument_id": "CU", "exchange": "SHFE"} if instrument_id == "CU" else None

        def find_series(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"series_id": "CU_MAIN"}]

        def list_contracts(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"contract_id": "CU2505"}]

        def get_contract(self, contract_id: str) -> Dict[str, Any] | None:
            return {"contract_id": contract_id} if contract_id == "CU2505" else None

        def get_contract_price_bars(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"date": "2025-01-02", "close": 75000.0}]

        def resolve_default_series(self, *args: Any, **kwargs: Any) -> Dict[str, Any] | None:
            return {"series_id": "CU_MAIN"} if args[0] == "CU" else None

        def get_price_bars(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"date": "2025-01-02", "close": 75100.0}]

        def list_continuous_mappings(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"trade_date": "2025-01-02", "contract_id": "CU2505"}]

        def get_series(self, series_id: str) -> Dict[str, Any] | None:
            return {"series_id": series_id} if series_id == "CU_MAIN" else None

        def list_calendar_days(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"date": "2025-01-02", "exchange": kwargs.get("exchange"), "is_trading": 1}]

        def list_calendar_notices(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"notice_id": "n1"}]

        def list_manual_calendar_reviews(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"review_id": "r1"}]

        def get_cycle_diagnostics(self, series_id: str, *, as_of_date: str | None = None) -> List[Dict[str, Any]]:
            return [{"series_id": series_id, "as_of_date": as_of_date}]

        def list_spread_definitions(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
            return [{"spread_id": "S1"}]

        def get_spread_values(self, spread_id: str, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"spread_id": spread_id, "value": 100.0}]

    class FakeSelection:
        blockers: List[str] = []
        warnings: List[str] = []
        exchanges = ["SHFE"]

        def as_dict(self) -> Dict[str, Any]:
            return {"exchanges": self.exchanges}

    class FakeTradingDayGov:
        def __init__(self, storage: Any, cfg: Any) -> None:
            pass

        def bootstrap_estimated_calendar(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "rows_written": 1}

        def expand_target_dates(self, **kwargs: Any) -> Dict[str, Any]:
            return {"dates": ["2025-01-02"], "status": "success"}

        def validate_quality_gate(self, expansion: Any, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "expansion": expansion}

        def readiness(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "ready"}

    class FakeSimpleRunner:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def run(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

        def refresh_all(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "refreshed": True}

        def recompute_all(self) -> Dict[str, Any]:
            return {"status": "success", "recomputed": True}

        def build(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "ready"}

    class FakeFuturesSync:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def sync(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "mode": kwargs.get("mode")}

    _install_fake_module(
        monkeypatch,
        "research.futures_market_data",
        FuturesMarketDataSyncService=FakeFuturesSync,
        FuturesTradingDayGovernanceService=FakeTradingDayGov,
        FuturesUniverseSelector=lambda cfg, st: SimpleNamespace(resolve=lambda **kw: FakeSelection()),
        FuturesOfficialCalendarBackfillService=FakeSimpleRunner,
        FuturesMasterGovernanceService=FakeSimpleRunner,
        FuturesMasterDiscoveryGovernanceService=FakeSimpleRunner,
        FuturesDiagnosticsService=FakeSimpleRunner,
        FuturesSpreadService=FakeSimpleRunner,
        FuturesReadinessService=FakeSimpleRunner,
        default_futures_calendar_source_profiles=lambda cfg: [{"profile": "shfe_official"}],
    )

    exposure_calls: List[tuple[str, Any]] = []
    svc = FuturesOrchestrationService(
        futures_storage_provider=FakeStorage,
        research_config=_make_config(enabled=True, modules={"commodity_market_data": {"enabled": True}}),
        hooks={
            "_load_futures_exposure_mappings_for_dcf": lambda st, iid, *, industry_membership=None: (
                exposure_calls.append((iid, industry_membership)) or {"status": "success", "instrument_id": iid}
            )
        },
    )

    assert (await svc.run_futures_market_data_sync(mode="dry"))["mode"] == "dry"
    gov_res = await svc.run_futures_trading_day_governance(exchanges=["SHFE"])
    assert gov_res["status"] == "ready"
    assert gov_res["seed_result"]["status"] == "skipped"
    assert (await svc.run_futures_official_calendar_backfill())["status"] == "success"
    assert (await svc.run_futures_master_governance())["status"] == "success"
    assert (await svc.run_futures_master_discovery_governance())["status"] == "success"
    assert (await svc.refresh_futures_cycle_diagnostics())["refreshed"] is True
    assert (await svc.recompute_futures_spreads())["recomputed"] is True
    assert (await svc.get_research_futures_readiness())["status"] == "ready"
    assert (await svc.get_research_futures_instruments())["status"] == "success"
    assert (await svc.get_research_futures_dictionary())["exchanges"] == ["SHFE"]
    assert (await svc.get_research_futures_instrument_detail("CU"))["status"] == "success"
    assert (await svc.get_research_futures_instrument_detail("NOPE"))["status"] == "not_found"
    assert (await svc.get_research_futures_contracts())["row_count"] == 1
    assert (await svc.get_research_futures_contract_prices("CU2505"))["row_count"] == 1
    assert (await svc.get_research_futures_series())["row_count"] == 1
    def_prices = await svc.get_research_futures_default_prices(instrument_id="CU", include_lineage=True)
    assert def_prices["row_count"] == 1 and len(def_prices["mapping"]) == 1
    assert (await svc.get_research_futures_default_prices(instrument_id="NOPE"))["status"] == "not_found"
    assert (await svc.get_research_futures_mapping("CU_MAIN"))["row_count"] == 1
    assert (await svc.get_research_futures_calendar(instrument_id="CU"))["row_count"] == 1
    assert (await svc.get_research_futures_calendar(instrument_id="NOPE"))["status"] == "not_found"
    assert (await svc.get_research_futures_trading_day_governance(exchange="SHFE"))["status"] == "ready"
    assert (await svc.get_research_futures_calendar_evidence())["notice_count"] == 1
    assert (await svc.get_research_futures_target_dates(exchange="SHFE"))["status"] == "success"
    assert (await svc.get_research_futures_source_manifests())["row_count"] == 1
    assert (await svc.get_research_futures_prices("CU_MAIN"))["row_count"] == 1
    assert (await svc.get_research_futures_cycle_diagnostics("CU_MAIN"))["status"] == "success"
    assert (await svc.get_research_futures_spreads())["spreads"][0]["spread_id"] == "S1"
    assert (await svc.get_research_futures_spread_values("S1"))["row_count"] == 1
    exp_res = await svc.get_research_company_futures_exposure("600519")
    assert exp_res["status"] == "success"
    assert len(exposure_calls) == 1 and exposure_calls[0][1] is None


# ---------------------------------------------------------------------------
# FxAndCommodityOrchestrationService
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fx_and_commodity_service_orchestration(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeFxRead:
        def __init__(self, storage: Any, cfg: Any) -> None:
            pass

        def readiness(self, *, as_of_date: str | None = None) -> Dict[str, Any]:
            return {"status": "ready", "as_of_date": as_of_date}

        def dictionary(self) -> Dict[str, Any]:
            return {"status": "success", "currencies": ["CNY", "USD"]}

        def series(self, *, active_only: bool = True) -> Dict[str, Any]:
            return {"status": "success", "series": []}

        def rates(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "series_id": kwargs["series_id"]}

        def convert(self, **kwargs: Any) -> Dict[str, Any]:
            if kwargs["from_currency"] == "EUR":
                raise RuntimeError("missing EUR rate")
            return {"success": True, "amount": kwargs["amount"] * 7.2}

        def indices(self, *, index_id: str | None = None) -> Dict[str, Any]:
            return {"status": "success", "index_id": index_id}

        def index_observations(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "series_id": kwargs["series_id"]}

    class FakeFxRunner:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def sync(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

        def run(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

    class FakeScRead:
        def __init__(self, storage: Any) -> None:
            pass

        def dictionary(self) -> Dict[str, Any]:
            return {"status": "success"}

        def series(self, *, active_only: bool = True) -> Dict[str, Any]:
            return {"status": "success", "series": []}

        def observations(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "series_id": kwargs["series_id"]}

        def diagnostics(self) -> Dict[str, Any]:
            return {
                "status": "success",
                "latest_observations": [
                    {"series_id": "S_USD", "currency": "USD", "value": 10, "observation_date": "2025-01-02"},
                    {"series_id": "S_EUR", "currency": "EUR", "value": 5, "observation_date": "2025-01-02"},
                ],
            }

        def policy_events(self, *, commodity_id: str | None = None) -> Dict[str, Any]:
            return {"status": "success", "commodity_id": commodity_id}

        def indicators(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

    class FakeScStorage:
        def read_policy_candidates(self, *, review_status: str | None = None) -> List[Dict[str, Any]]:
            return [{"candidate_id": "pol.ndrc.1234567890", "document_id": "doc1"}]

        def read_source_documents(self, *, source_profile: str | None = None) -> List[Dict[str, Any]]:
            return [{"document_id": "doc1", "document_number": "N-1", "title": "Notice"}]

        def resolve_policy_candidate(self, ref: str) -> Dict[str, Any] | None:
            return {"candidate_id": "pol.ndrc.1234567890"} if ref == "12345678" else None

        def set_policy_candidate_review_status(self, **kwargs: Any) -> bool:
            return True

        def read_series_candidates(self, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"series_id": "cand1"}]

    class FakeScRunner:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def sync(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

        def run(self, **kwargs: Any) -> Dict[str, Any]:
            return {"status": "success", "kwargs": kwargs}

        def promote_approved_candidates(self, *, dry_run: bool = False) -> Dict[str, Any]:
            return {"status": "success", "dry_run": dry_run}

    _install_fake_module(
        monkeypatch,
        "research.fx_market_data",
        FxMasterDataService=FakeFxRunner,
        FxCalendarGovernanceService=FakeFxRunner,
        FxRateSyncService=FakeFxRunner,
        FxDerivationService=FakeFxRunner,
        FxQualityService=FakeFxRunner,
        FxReadService=FakeFxRead,
    )
    _install_fake_module(
        monkeypatch,
        "research.special_commodity_market_data",
        SpecialCommodityMasterDataService=FakeScRunner,
        SpecialCommodityPriceSyncService=FakeScRunner,
        SpecialCommodityCalendarGovernanceService=FakeScRunner,
        SpecialCommodityReadService=FakeScRead,
        SpecialCommodityPolicyDiscoveryService=FakeScRunner,
        SpecialCommodityPolicyEventService=FakeScRunner,
        SpecialCommoditySeriesCatalogService=FakeScRunner,
    )

    cfg = _make_config(
        enabled=True,
        modules={
            "fx_market_data": {"enabled": True},
            "commodity_market_data": {"special_commodity_market_data": {"enabled": True}},
        },
    )
    backfill_hook_calls: List[Dict[str, Any]] = []

    async def fake_fx_sync(**kwargs: Any) -> Dict[str, Any]:
        backfill_hook_calls.append(kwargs)
        return {"status": "success", "via": "hook"}

    svc = FxAndCommodityOrchestrationService(
        fx_storage_provider=lambda: object(),
        special_commodity_storage_provider=FakeScStorage,
        research_config=cfg,
        hooks={"run_fx_rate_sync": fake_fx_sync},
    )

    assert (await svc.run_fx_master_sync())["status"] == "success"
    assert (await svc.run_fx_calendar_governance())["status"] == "success"
    assert (await svc.run_fx_rate_sync(scope_id="core"))["status"] == "success"
    with pytest.raises(ValueError, match="start_date and end_date"):
        await svc.run_fx_rate_backfill(start_date="2025-01-01")
    bf_res = await svc.run_fx_rate_backfill(start_date="2025-01-01", end_date="2025-01-10")
    assert bf_res["via"] == "hook" and len(backfill_hook_calls) == 1
    assert (await svc.run_fx_derivation_sync())["status"] == "success"
    assert (await svc.run_fx_quality_check())["status"] == "success"
    assert (await svc.get_research_fx_readiness(as_of_date="2025-01-02"))["status"] == "ready"
    assert (await svc.get_research_fx_dictionary())["currencies"] == ["CNY", "USD"]
    assert (await svc.get_research_fx_series())["status"] == "success"
    assert (await svc.get_research_fx_rates(series_id="USDCNY"))["series_id"] == "USDCNY"
    assert (await svc.convert_research_fx_rate(from_currency="USD", to_currency="CNY", amount=2.0))["amount"] == 14.4
    assert (await svc.get_research_fx_indices(index_id="DXY"))["index_id"] == "DXY"
    assert (await svc.get_research_fx_index_observations(series_id="DXY"))["series_id"] == "DXY"

    assert (await svc.run_special_commodity_master_sync())["status"] == "success"
    assert (await svc.run_special_commodity_price_sync())["status"] == "success"
    assert (await svc.run_special_commodity_calendar_governance())["status"] == "success"
    assert (await svc.get_special_commodity_dictionary())["status"] == "success"
    assert (await svc.get_special_commodity_series())["status"] == "success"
    assert (await svc.get_special_commodity_observations(series_id="SC1"))["series_id"] == "SC1"
    diag = await svc.get_special_commodity_diagnostics(target_currency="CNY")
    assert len(diag["fx_checks"]) == 2
    assert len(diag["fx_dependency_gaps"]) == 1
    assert diag["fx_dependency_gaps"][0]["from_currency"] == "EUR"
    assert (await svc.get_special_commodity_policy_events(commodity_id="COAL"))["commodity_id"] == "COAL"
    assert (await svc.run_special_commodity_policy_discovery())["status"] == "success"
    cands = await svc.get_special_commodity_policy_candidates()
    assert cands["count"] == 1 and cands["candidates"][0]["document_number"] == "N-1"
    with pytest.raises(ValueError, match="approved or rejected"):
        await svc.review_special_commodity_policy_candidate(candidate_ref="12345678", decision="maybe")
    assert (
        await svc.review_special_commodity_policy_candidate(candidate_ref="missing", decision="approved")
    )["status"] == "blocked"
    rev = await svc.review_special_commodity_policy_candidate(candidate_ref="12345678", decision="approved")
    assert rev["status"] == "success" and rev["promoted"] is True
    assert (await svc.get_special_commodity_source_documents())["count"] == 1
    assert (await svc.get_special_commodity_indicators(category="energy"))["status"] == "success"
    assert (await svc.run_special_commodity_series_catalog_sync())["status"] == "success"
    assert (await svc.get_special_commodity_series_candidates())["count"] == 1

    # Disabled FX readiness returns structured disabled payload without touching storage
    disabled_svc = FxAndCommodityOrchestrationService(
        fx_storage_provider=lambda: None,
        research_config=_make_config(enabled=False),
    )
    fx_ready = await disabled_svc.get_research_fx_readiness(as_of_date="2025-01-02")
    assert fx_ready["status"] == "disabled" and fx_ready["enabled"] is False
