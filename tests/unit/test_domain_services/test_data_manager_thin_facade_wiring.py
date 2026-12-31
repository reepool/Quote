"""Offline wiring tests for Stage 2B Wave 2 thin-facade convergence (ARCH-10)."""

from __future__ import annotations

import ast
import asyncio
import pathlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from data_manager import COMPAT_SUNSET_REGISTRY, DataManager
from research.query_service import ResearchQueryService
from runtime.bootstrap import (
    ALL_SERVICE_NAMES,
    READ_SERVICE_NAMES,
    AppRuntime,
    RuntimeMode,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]


def test_app_runtime_service_registry_readonly_vs_full():
    """API_READONLY exposes only read services and rejects command/orchestration services."""
    rt = AppRuntime()
    rt.mode = RuntimeMode.API_READONLY
    dm = object.__new__(DataManager)
    dm.db_ops = None
    dm.research_config = SimpleNamespace(enabled=True, modules={})
    dm.data_config = {}
    dm.research_storage = SimpleNamespace(get_company_profile=lambda *_a, **_kw: None)
    dm.futures_storage = None
    dm.fx_storage = None
    dm.special_commodity_storage = None
    dm._factor_cache = {}
    dm._FACTOR_CACHE_TTL = 3600.0
    dm._dcf_run_cache = {}
    rt._data_manager = dm

    assert isinstance(rt.read_services, frozenset)
    assert rt.read_services == READ_SERVICE_NAMES
    assert set(rt.registered_service_names()) == set(READ_SERVICE_NAMES)

    ind_svc = rt.get_service("industry_read_service")
    fin_svc = rt.get_service("financial_read_service")
    ca_svc = rt.get_service("company_and_analytics_read_service")
    q_svc = rt.get_service("research_query_service")

    assert rt.get_service("industry_read_service") is ind_svc
    assert isinstance(q_svc, ResearchQueryService)
    assert q_svc.industry_read_service is ind_svc
    assert q_svc.financial_read_service is fin_svc
    assert q_svc.company_and_analytics_read_service is ca_svc

    with pytest.raises(RuntimeError, match="read-only"):
        rt.get_service("dcf_orchestration_service")
    with pytest.raises(RuntimeError, match="read-only"):
        rt.get_service("instrument_master_service")
    with pytest.raises(KeyError, match="Unknown runtime service"):
        rt.get_service("does_not_exist")

    # Switching to FULL allows lazy construction of orchestration/command services
    rt.mode = RuntimeMode.FULL
    assert set(rt.registered_service_names()) == set(ALL_SERVICE_NAMES)
    dcf_svc = rt.get_service("dcf_orchestration_service")
    assert dcf_svc._dcf_run_cache is dm._dcf_run_cache

    asyncio.run(rt.close())
    assert rt._services == {}


def test_runtime_bootstrap_and_query_service_cold_import_purity():
    """Importing runtime.bootstrap and research.query_service stays free of data_manager."""
    code = (
        "import sys; "
        "import runtime.bootstrap; "
        "import research.query_service; "
        "bad = [m for m in ('data_manager', 'research.storage', 'pandas', 'sqlalchemy') if m in sys.modules]; "
        "assert not bad, f'eager heavy imports detected: {bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_research_query_service_backward_compat_and_lazy_aggregation():
    """ResearchQueryService(storage) remains 100% compatible and lazily aggregates ReadServices."""
    fake_storage = SimpleNamespace(
        get_company_profile=lambda iid, include_snapshot=True: {
            "instrument_id": iid,
            "symbol": "000001",
            "source": "test",
            "source_mode": "local",
        },
        get_industry_membership=lambda *_a, **_kw: None,
        get_financial_summary=lambda *_a, **_kw: None,
    )
    svc = ResearchQueryService(fake_storage)
    overview = svc.get_company_overview("000001.SZ")
    assert overview is not None
    assert overview["symbol"] == "000001"
    assert svc._industry_read_service is None
    assert svc._financial_read_service is None
    assert svc._company_and_analytics_read_service is None

    read_map = svc.read_services
    assert set(read_map) == {"industry", "financial", "company_and_analytics"}
    assert svc.get_read_service("industry") is read_map["industry"]
    assert svc.get_read_service("financial_read_service") is read_map["financial"]
    with pytest.raises(KeyError):
        svc.get_read_service("unknown")


def test_data_manager_thin_facade_overrides_shared_cache_and_policy_host():
    """Verify _dm_overrides isolation, shared _dcf_run_cache, policy_host, and announcement sync."""
    dm = object.__new__(DataManager)
    dm.db_ops = None
    dm.source_factory = None
    dm.config = None
    dm.data_config = {}
    dm.research_config = SimpleNamespace(enabled=True, modules={})
    dm.research_storage = None
    dm.futures_storage = None
    dm.fx_storage = None
    dm.special_commodity_storage = None
    dm._dcf_run_cache = {"k": {"ok": True}}
    dm._announcement_asset_access = "sentinel-access"
    dm._announcement_asset_access_signature = ("a", "b")
    dm._announcement_asset_scheduler_commands = "sentinel-cmds"
    dm._announcement_asset_scheduler_commands_signature = ("c", "d")

    # Class-level forwarders MUST NOT leak into _dm_overrides
    assert DataManager._dm_overrides(dm, ("get_research_company_profile", "run_master_governance")) == {}

    # Instance-level overrides MUST flow through _dm_overrides
    custom_fn = lambda *a, **kw: {"patched": True}
    dm._get_research_instrument_info = custom_fn
    hooks = DataManager._dm_overrides(dm, ("get_research_instrument_info",))
    assert hooks == {"get_research_instrument_info": custom_fn}
    assert dm.industry_read_service.hooks["get_research_instrument_info"] is custom_fn

    # Shared mutable _dcf_run_cache reference
    dcf_svc = dm.dcf_orchestration_service
    assert dcf_svc._dcf_run_cache is dm._dcf_run_cache
    dcf_svc._dcf_run_cache["added"] = {"v": 1}
    assert "added" in dm._dcf_run_cache

    # InstrumentMasterService keeps policy_host=self
    assert dm.instrument_master_service._policy_host is dm

    # AnnouncementAssetOrchestrationService syncs state in & out cleanly
    aa_svc = dm.announcement_asset_orchestration_service
    assert aa_svc._announcement_asset_access == "sentinel-access"
    assert aa_svc._announcement_asset_scheduler_commands == "sentinel-cmds"
    aa_svc._announcement_asset_access = "updated-access"
    DataManager._sync_announcement_state_out(dm, aa_svc)
    assert dm._announcement_asset_access == "updated-access"


def test_data_manager_unbound_simplenamespace_call_and_sunset_registry():
    """Unbound DataManager calls on SimpleNamespace and COMPAT_SUNSET_REGISTRY stay valid."""
    ns = SimpleNamespace(
        db_ops=None,
        source_factory=None,
        config=None,
        data_config={},
        research_config=SimpleNamespace(enabled=False, modules={}),
        research_storage=None,
        futures_storage=None,
        fx_storage=None,
        special_commodity_storage=None,
    )
    assert DataManager._normalize_research_adjustment("qfq") == "qfq"
    assert DataManager._date_text("2025-01-02") == "2025-01-02"
    assert DataManager._resolve_dm_service(ns, "industry_read_service") is not None

    total_registered = sum(len(v) for v in COMPAT_SUNSET_REGISTRY.values())
    assert total_registered >= 280
    dm_tree = ast.parse((REPO_ROOT / "data_manager.py").read_text(encoding="utf-8"))
    dm_cls = next(n for n in dm_tree.body if isinstance(n, ast.ClassDef) and n.name == "DataManager")
    dm_methods = {
        n.name: n for n in dm_cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    for svc_name, methods in COMPAT_SUNSET_REGISTRY.items():
        for mname in methods:
            assert mname in dm_methods, f"Missing {svc_name}.{mname} on DataManager"
            mnode = dm_methods[mname]
            assert (mnode.end_lineno - mnode.lineno + 1) <= 15


def test_api_routes_and_scheduler_tasks_direct_target_helpers(monkeypatch):
    """_research_service_target and _domain_task_target respect overrides & stubs."""
    import api.routes as routes
    import scheduler.tasks as tasks

    fake_dm = object.__new__(DataManager)
    fake_dm.db_ops = None
    fake_dm.research_config = SimpleNamespace(enabled=True, modules={})
    fake_dm.data_config = {}
    fake_dm.research_storage = None
    fake_dm.futures_storage = None
    fake_dm.fx_storage = None
    fake_dm.special_commodity_storage = None

    monkeypatch.setattr(routes, "data_manager", fake_dm)
    monkeypatch.setattr(tasks, "data_manager", fake_dm)

    # Unpatched -> resolves directly on owning service
    target = routes._research_service_target("industry_read_service", "get_research_industry")
    assert target.__self__.__class__.__name__ == "IndustryReadService"
    t_target = tasks._domain_task_target(
        "industry_orchestration_service", "run_industry_standard_sync"
    )
    assert t_target.__self__.__class__.__name__ == "IndustryOrchestrationService"

    # Instance-level monkeypatch -> returns monkeypatched callable
    patched = lambda *a, **kw: "patched-override"
    monkeypatch.setattr(fake_dm, "get_research_industry", patched, raising=False)
    assert routes._research_service_target("industry_read_service", "get_research_industry") is patched
    monkeypatch.setattr(fake_dm, "run_industry_standard_sync", patched, raising=False)
    assert (
        tasks._domain_task_target("industry_orchestration_service", "run_industry_standard_sync")
        is patched
    )

    # Non-DataManager stub -> returns stub method directly
    stub_fn = lambda *a, **kw: "stub"
    stub_dm = SimpleNamespace(get_research_industry=stub_fn, run_industry_standard_sync=stub_fn)
    monkeypatch.setattr(routes, "data_manager", stub_dm)
    monkeypatch.setattr(tasks, "data_manager", stub_dm)
    assert routes._research_service_target("industry_read_service", "get_research_industry") is stub_fn
    assert (
        tasks._domain_task_target("industry_orchestration_service", "run_industry_standard_sync")
        is stub_fn
    )


def _assert_required_hooks_callable(svc, hook_names, *, attr: str = "hooks") -> None:
    hook_map = getattr(svc, attr)
    for name in hook_names:
        assert callable(hook_map.get(name)), f"{type(svc).__name__} missing callable hook {name}"


def test_data_manager_required_orchestration_hooks_wired(monkeypatch):
    """Default DataManager wires every required cross-service hook without self-loops."""
    dm = DataManager()

    ind_svc = dm.industry_orchestration_service
    _assert_required_hooks_callable(
        ind_svc,
        (
            "_ensure_research_job_instrument_master_governance",
            "get_research_industry_standard_coverage_gaps",
            "get_research_industry_standard_readiness",
            "_require_research_storage",
            "_attach_instrument_master_governance",
        ),
    )

    fin_svc = dm.financial_orchestration_service
    _assert_required_hooks_callable(
        fin_svc,
        (
            "_ensure_research_job_instrument_master_governance",
            "_get_announcement_asset_access",
            "_apply_research_adjustment",
            "_attach_instrument_master_governance",
            "_normalize_research_adjustment",
        ),
    )

    fut_svc = dm.futures_orchestration_service
    _assert_required_hooks_callable(
        fut_svc,
        (
            "_load_futures_exposure_mappings_for_dcf",
            "_initialize_futures_storage",
            "_require_futures_storage",
        ),
    )

    dcf_svc = dm.dcf_orchestration_service
    _assert_required_hooks_callable(
        dcf_svc,
        (
            "require_research_storage",
            "run_financial_storage_call",
            "get_research_beta",
            "get_research_industry_index_benchmark_for_membership",
        ),
        attr="_hooks",
    )

    dcf_ctx = dm.dcf_context_assembler
    _assert_required_hooks_callable(
        dcf_ctx,
        ("get_announcement_asset_access", "run_financial_storage_call"),
        attr="_hooks",
    )

    aa_svc = dm.announcement_asset_orchestration_service
    _assert_required_hooks_callable(aa_svc, ("run_master_governance",), attr="_hooks")
    assert "_run_announcement_asset_operation" not in aa_svc._hooks

    # Instance-level override for _run_announcement_asset_operation still flows through.
    custom_runner = lambda op: {"op": op}
    monkeypatch.setattr(dm, "_run_announcement_asset_operation", custom_runner, raising=False)
    assert dm.announcement_asset_orchestration_service._hooks["_run_announcement_asset_operation"] is custom_runner

    # Direct invocation of key orchestration entry paths must dispatch without missing-hook errors.
    from research.industry_read_service import IndustryReadService
    from research.dcf_context_assembler import DcfContextAssembler
    from research.futures_orchestration_service import FuturesOrchestrationService

    monkeypatch.setattr(
        IndustryReadService,
        "get_research_industry_standard_coverage_gaps",
        lambda self, **_kw: _async_return({"targeted_missing_instrument_ids_by_exchange": {}}),
    )
    gap_res = asyncio.run(ind_svc.run_industry_standard_gap_fill_sync())
    assert gap_res["status"] == "skipped"

    monkeypatch.setattr(
        FuturesOrchestrationService,
        "_require_futures_storage",
        lambda self: SimpleNamespace(),
    )
    monkeypatch.setattr(
        DcfContextAssembler,
        "_load_futures_exposure_mappings_for_dcf",
        lambda self, _storage, iid, industry_membership=None: {
            "instrument_id": iid,
            "mappings": [],
        },
    )
    exp_res = asyncio.run(fut_svc.get_research_company_futures_exposure("000001.SZ"))
    assert exp_res["instrument_id"] == "000001.SZ"


async def _async_return(value):
    return value


def test_announcement_asset_direct_state_cache_and_refresh(tmp_path, monkeypatch):
    """Direct service calls persist announcement asset cache on DataManager and reset on refresh."""
    from dataclasses import replace

    dm = DataManager()
    db_path = str(tmp_path / "research.db")
    base_cfg = dm.research_config
    patched_modules = {
        k: dict(v) if isinstance(v, dict) else v for k, v in (base_cfg.modules or {}).items()
    }
    aa_mod = dict(patched_modules.get("official_announcement_assets") or {})
    aa_mod["enabled"] = False
    aa_mod["scheduled_enabled"] = False
    aa_jobs = dict(aa_mod.get("jobs") or {})
    aa_jobs["daily_enabled"] = False
    aa_mod["jobs"] = aa_jobs
    patched_modules["official_announcement_assets"] = aa_mod
    patched_cfg = replace(
        base_cfg,
        storage=replace(base_cfg.storage, db_path=db_path),
        modules=patched_modules,
    )
    monkeypatch.setattr(dm.config, "get_research_config", lambda: patched_cfg)
    dm.research_config = patched_cfg

    access1 = dm.announcement_asset_orchestration_service._get_announcement_asset_access()
    assert dm._announcement_asset_access is access1
    assert dm._announcement_asset_access_signature is not None

    access2 = dm.announcement_asset_orchestration_service._get_announcement_asset_access()
    assert access2 is access1

    cmds1 = dm.announcement_asset_orchestration_service._get_announcement_asset_scheduler_commands()
    assert dm._announcement_asset_scheduler_commands is cmds1
    assert dm._announcement_asset_scheduler_commands_signature is not None

    cmds2 = dm.announcement_asset_orchestration_service._get_announcement_asset_scheduler_commands()
    assert cmds2 is cmds1

    dm.refresh_runtime_config()
    assert dm._announcement_asset_access is None
    assert dm._announcement_asset_access_signature is None
    assert dm._announcement_asset_scheduler_commands is None
    assert dm._announcement_asset_scheduler_commands_signature is None

    access3 = dm.announcement_asset_orchestration_service._get_announcement_asset_access()
    assert access3 is not access1
    assert dm._announcement_asset_access is access3


def test_app_runtime_orchestration_services_have_required_hooks():
    """AppRuntime.get_service returns orchestration services with all required hooks wired."""
    dm = DataManager()
    rt = AppRuntime()
    rt.mode = RuntimeMode.FULL
    rt._data_manager = dm

    _assert_required_hooks_callable(
        rt.get_service("industry_orchestration_service"),
        (
            "_ensure_research_job_instrument_master_governance",
            "get_research_industry_standard_coverage_gaps",
            "get_research_industry_standard_readiness",
        ),
    )
    _assert_required_hooks_callable(
        rt.get_service("financial_orchestration_service"),
        (
            "_ensure_research_job_instrument_master_governance",
            "_get_announcement_asset_access",
            "_apply_research_adjustment",
        ),
    )
    _assert_required_hooks_callable(
        rt.get_service("futures_orchestration_service"),
        ("_load_futures_exposure_mappings_for_dcf",),
    )
    _assert_required_hooks_callable(
        rt.get_service("dcf_orchestration_service"),
        (
            "require_research_storage",
            "run_financial_storage_call",
            "get_research_beta",
            "get_research_industry_index_benchmark_for_membership",
        ),
        attr="_hooks",
    )
    _assert_required_hooks_callable(
        rt.get_service("dcf_context_assembler"),
        ("get_announcement_asset_access", "run_financial_storage_call"),
        attr="_hooks",
    )
    aa_svc = rt.get_service("announcement_asset_orchestration_service")
    _assert_required_hooks_callable(aa_svc, ("run_master_governance",), attr="_hooks")
    assert "_run_announcement_asset_operation" not in aa_svc._hooks

    asyncio.run(rt.close())
