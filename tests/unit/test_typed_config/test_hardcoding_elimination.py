"""Offline unit tests verifying hardcoding elimination and config overrides (Stage 3B)."""

from __future__ import annotations

import importlib
import ast
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.schemas import RetiredJobNotice, SchedulerSettings, validate_config_directory
from data_sources import (
    cninfo_non_xdxr_announcements as cninfo_rules,
    pytdxdata_client,
    tdx_source,
    tdx_xdxr_client,
)
from data_sources.baostock_source import BaostockSource
from data_sources.tencent_source import TencentSource
from data_sources.yfinance_source import YFinanceSource
from research.backtest_data.index_constituent_history_backfill import SUPPORTED_INDEXES
from research.risk_service import DEFAULT_RISK_PARAMETERS
from utils.config_manager import UnifiedConfigManager, config_manager

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / "config"


@pytest.mark.unit
def test_cninfo_non_xdxr_loads_from_json_with_zero_stock_code_literals():
    rules_path = CONFIG_DIR / "corporate_action_rules.json"
    raw = json.loads(rules_path.read_text(encoding="utf-8"))

    assert cninfo_rules.POLICY_VERSION == raw["policy_version"]
    assert cninfo_rules.REVIEWER == raw["reviewer"]
    assert cninfo_rules.EXPECTED_DECISION_COUNT == raw["expected_decision_count"]
    assert cninfo_rules.EXPECTED_MANIFEST_HASH == raw["expected_manifest_hash"]
    assert list(cninfo_rules.FROZEN_DECISIONS) == raw["frozen_decisions"]
    assert cninfo_rules.validate_decision_manifest() == raw["expected_manifest_hash"]

    first = raw["frozen_decisions"][0]
    resolved = cninfo_rules.resolve_non_xdxr_announcement_decision(
        announcement_key=first["announcement_key"],
        instrument_id=first["instrument_id"],
        title=first["expected_title"],
    )
    assert resolved["matched"] is True
    assert resolved["reason"] == "operator_verified_non_xdxr"

    # Zero stock-code literals inside executable module AST
    src_path = REPO_ROOT / "data_sources" / "cninfo_non_xdxr_announcements.py"
    tree = ast.parse(src_path.read_text(encoding="utf-8"), filename=str(src_path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            for entry in raw["frozen_decisions"]:
                assert entry["instrument_id"] not in node.value


@pytest.mark.unit
def test_database_path_overrides_respected_across_modules(tmp_path, monkeypatch):
    custom_quotes = str(tmp_path / "override_quotes.db")
    custom_research = str(tmp_path / "override_research.db")
    custom_financials = str(tmp_path / "override_financials.db")
    custom_valuation = str(tmp_path / "override_valuation.db")
    custom_interests = str(tmp_path / "override_interests.db")
    custom_futures = str(tmp_path / "override_futures.db")
    custom_fx = str(tmp_path / "override_fx.db")

    override_manager = UnifiedConfigManager(str(CONFIG_DIR))
    override_manager.set_nested("database_config.db_path", custom_quotes)
    override_manager.set_nested("database_config.quotes_db_path", custom_quotes)
    override_manager.set_nested("database_config.research_db_path", custom_research)
    override_manager.set_nested("database_config.financials_db_path", custom_financials)
    override_manager.set_nested("database_config.valuation_db_path", custom_valuation)
    override_manager.set_nested("database_config.interests_db_path", custom_interests)
    override_manager.set_nested("database_config.futures_db_path", custom_futures)
    override_manager.set_nested("database_config.fx_db_path", custom_fx)

    assert override_manager.get_database_path("quotes") == custom_quotes
    assert override_manager.get_database_path("research") == custom_research
    assert override_manager.get_database_path("financials") == custom_financials
    assert override_manager.get_database_path("valuation") == custom_valuation
    assert override_manager.get_database_path("interests") == custom_interests
    assert override_manager.get_database_path("futures") == custom_futures
    assert override_manager.get_database_path("fx") == custom_fx

    cfg_mod = importlib.import_module("utils.config_manager")

    monkeypatch.setattr(cfg_mod, "config_manager", override_manager)

    from research.futures.repository import FuturesStorageManager
    from research.fx.repository import FxStorageManager
    from research.special_commodity.repository_schema import SpecialCommoditySchemaMixin

    empty_rc = SimpleNamespace(modules={})
    assert FuturesStorageManager(empty_rc).db_path == custom_futures
    assert FxStorageManager(empty_rc).db_path == custom_fx
    assert SpecialCommoditySchemaMixin(empty_rc).db_path == custom_futures

    import scheduler.tasks as tasks_mod

    monkeypatch.setattr(tasks_mod, "config_manager", override_manager)
    monkeypatch.setattr(tasks_mod, "data_manager", SimpleNamespace(db_ops=None))
    assert tasks_mod._quote_database_path() == custom_quotes

    import api.routes as routes_mod

    monkeypatch.setattr(routes_mod, "config_manager", override_manager)
    monkeypatch.setattr(routes_mod, "data_manager", SimpleNamespace(db_ops=None))
    captured: dict[str, str] = {}
    import runtime.bootstrap as boot_mod

    monkeypatch.setattr(
        boot_mod,
        "get_app_runtime",
        lambda: SimpleNamespace(
            get_backtest_quote_store=lambda path: captured.setdefault("quotes", path)
        ),
    )
    assert routes_mod._backtest_quotes_store() == custom_quotes
    assert captured["quotes"] == custom_quotes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_probe_symbol_overrides_respected_across_data_sources(monkeypatch):
    override_manager = UnifiedConfigManager(str(CONFIG_DIR))
    override_manager.set_nested("data_sources_config.tencent.probe_symbols", ["601398.SH"])
    override_manager.set_nested("data_sources_config.pytdx.probe_symbols", ["601398.SH", "000333.SZ"])
    override_manager.set_nested(
        "data_sources_config.pytdx.xdxr_probe_symbols",
        {"SSE": "601398.SH", "SZSE": "000333.SZ", "BSE": "920833.BJ"},
    )
    override_manager.set_nested("data_sources_config.pytdxdata.probe_symbols", ["601398.SH"])
    override_manager.set_nested(
        "data_sources_config.yfinance.probe_symbols",
        ["MSFT", "00941.HK", "000300.SS"],
    )

    cfg_mod = importlib.import_module("utils.config_manager")

    monkeypatch.setattr(cfg_mod, "config_manager", override_manager)

    assert tdx_source._load_daily_probe_symbols() == ((1, "601398"), (0, "000333"))
    assert tdx_xdxr_client._load_xdxr_probe_symbols() == {
        "SSE": "601398.SH",
        "SZSE": "000333.SZ",
        "BSE": "920833.BJ",
    }
    assert pytdxdata_client._load_health_probe_symbols() == (("sh601398", 1, "601398"),)

    tencent = TencentSource.__new__(TencentSource)
    tencent.name = "tencent_test"
    tencent.get_daily_data = AsyncMock(
        return_value=[{"time": "2026-01-01", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 10}]
    )
    assert await tencent.health_check() is True
    assert tencent.get_daily_data.await_args.args[:2] == ("601398.SH", "601398")

    yf_us = YFinanceSource.__new__(YFinanceSource)
    yf_us.name = "yfinance_us_stock"
    assert yf_us._get_test_symbol() == "MSFT"
    yf_hk = YFinanceSource.__new__(YFinanceSource)
    yf_hk.name = "yfinance_hk_stock"
    assert yf_hk._get_test_symbol() == "00941.HK"
    yf_cn = YFinanceSource.__new__(YFinanceSource)
    yf_cn.name = "yfinance_a_stock"
    assert yf_cn._get_test_symbol() == "000300.SS"


@pytest.mark.unit
def test_benchmarks_and_paused_scheduler_lifecycle_contract():
    settings = validate_config_directory(CONFIG_DIR, env={})
    benchmarks = settings.policies.market_benchmarks
    assert benchmarks is not None

    assert BaostockSource._load_historical_index_queries() == benchmarks.baostock_constituent_queries()
    assert SUPPORTED_INDEXES == benchmarks.supported_constituent_indexes()
    assert DEFAULT_RISK_PARAMETERS["benchmark_instrument_id"] == benchmarks.default_risk_benchmark

    # Paused job (enabled=False, manual_only=False) must NOT be misclassified as retired
    sched = SchedulerSettings.model_validate(
        {
            "jobs": {
                "paused_job": {"enabled": False, "manual_only": False},
                "explicit_retired": {"enabled": False, "lifecycle_state": "retired"},
            },
            "retired_jobs": {
                "legacy_notice_only": {
                    "lifecycle_state": "retired",
                    "replacement": "company_profile_common_core",
                    "notice": "Use company_profile_common_core.",
                }
            },
        }
    )
    assert sched.resolve_job_lifecycle("paused_job") == "active"
    assert sched.resolve_job_lifecycle("explicit_retired") == "retired"
    assert sched.resolve_job_lifecycle("legacy_notice_only") == "retired"
    notice = sched.get_retired_notice("legacy_notice_only")
    assert isinstance(notice, RetiredJobNotice)
    assert notice.message == "Use company_profile_common_core."
    assert config_manager.get_settings().scheduler.retired_jobs
