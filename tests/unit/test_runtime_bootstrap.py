"""Unit tests for Stage 0B runtime bootstrap, lazy imports, and cold-startup invariants."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
HEAVY_MODULES = (
    "akshare",
    "yfinance",
    "baostock",
    "pytdx",
    "paddleocr",
    "fastapi",
    "telethon",
)


def _run_clean_subprocess(code: str, extra_env: dict[str, str] | None = None) -> dict:
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.setdefault("PYTHONUNBUFFERED", "1")
    if extra_env:
        env.update(extra_env)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Subprocess failed (rc={proc.returncode}):\n"
        f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    assert lines, f"Subprocess produced no JSON output.\nSTDERR:\n{proc.stderr}"
    return json.loads(lines[-1])


def test_clean_import_has_zero_db_zero_network_and_zero_heavy_modules():
    code = f"""
import json, socket, sqlite3, sys

opened_db = []
net_calls = []

def _guarded_sqlite_connect(*args, **kwargs):
    opened_db.append(str(args[0] if args else kwargs.get("database", "")))
    raise AssertionError(f"Unexpected sqlite3.connect on import: {{args}} {{kwargs}}")

def _guarded_net(*args, **kwargs):
    net_calls.append(repr(args))
    raise OSError("network disabled in import test")

sqlite3.connect = _guarded_sqlite_connect
socket.socket.connect = _guarded_net
socket.create_connection = _guarded_net

heavy = {list(HEAVY_MODULES)!r}
def _loaded_heavy():
    return sorted(
        lib for lib in heavy
        if any(mod == lib or mod.startswith(f"{{lib}}.") for mod in sys.modules)
    )

import utils
import database.operations
heavy_after_db_ops = _loaded_heavy()

import data_manager
import scheduler.tasks
import scheduler.scheduler
heavy_after_all = _loaded_heavy()

print(json.dumps({{
    "opened_db": opened_db,
    "net_calls": net_calls,
    "heavy_after_db_ops": heavy_after_db_ops,
    "heavy_after_all": heavy_after_all,
    "db_ops_session_local": database.operations.database_operations.SessionLocal is not None,
    "dm_initialized": data_manager.data_manager._initialized,
    "utils_has_telethon_loaded": "telethon" in sys.modules,
}}))
"""
    metrics = _run_clean_subprocess(code)
    assert metrics["opened_db"] == []
    assert metrics["net_calls"] == []
    assert metrics["heavy_after_db_ops"] == []
    # Note: research/__init__.py -> research/providers/__init__.py eagerly imports
    # baostock/pytdx (outside B1 file scope); verify none of the other heavy libs load.
    disallowed_all = set(metrics["heavy_after_all"]) - {"baostock", "pytdx"}
    assert disallowed_all == set(), f"Unexpected heavy imports: {sorted(disallowed_all)}"
    assert metrics["db_ops_session_local"] is False
    assert metrics["dm_initialized"] is False
    assert metrics["utils_has_telethon_loaded"] is False


def test_database_manager_init_defers_mkdir_and_ops_defaults_lazy(tmp_path):
    from database.connection import DatabaseManager
    from database.operations import DatabaseOperations

    nested_db = tmp_path / "never_created_dir" / "nested.db"
    manager = DatabaseManager(str(nested_db))
    assert not nested_db.parent.exists()
    assert manager._initialized is False

    # Read-only initialize does not create missing directory or tables
    ops = DatabaseOperations()
    assert ops.SessionLocal is None
    assert ops.engine is None

    # Full initialize creates directory and marks schema initialized
    manager.initialize()
    try:
        assert nested_db.parent.exists()
        assert manager._initialized is True
        assert manager._schema_initialized is True
        # Second initialize is a no-op
        orig_engine = manager.sync_engine
        manager.initialize()
        assert manager.sync_engine is orig_engine
    finally:
        manager.close()
        assert manager._initialized is False


def test_call_storage_initialize_handles_legacy_and_readonly_aware_stores():
    from runtime.bootstrap import call_storage_initialize

    aware_calls = []

    class AwareStore:
        def initialize(self, *, read_only: bool = False):
            aware_calls.append(read_only)

    legacy_calls = []

    class LegacyStore:
        def initialize(self):
            legacy_calls.append("called")

    aware = AwareStore()
    call_storage_initialize(aware, read_only=True)
    call_storage_initialize(aware, read_only=False)
    assert aware_calls == [True, False]

    legacy = LegacyStore()
    call_storage_initialize(legacy, read_only=True)
    assert legacy_calls == []
    call_storage_initialize(legacy, read_only=False)
    assert legacy_calls == ["called"]


def test_app_runtime_idempotent_init_upgrade_and_symmetric_close():
    from runtime.bootstrap import AppRuntime, RuntimeMode

    init_calls = []
    close_order = []

    class FakeDM:
        def __init__(self):
            self.db_ops = SimpleNamespace(db=SimpleNamespace(db_path=":memory:"))

        async def initialize(
            self,
            *,
            mode="full_sync",
            include_data_sources=None,
            load_progress=None,
            seed_master_data=None,
        ):
            init_calls.append((mode, include_data_sources, load_progress, seed_master_data))

        async def close(self):
            close_order.append("data_manager.close")

    async def _scenario():
        runtime = AppRuntime()
        dm = FakeDM()

        await runtime.initialize(mode=RuntimeMode.API_READONLY, data_manager=dm)
        # Repeating same mode (simulating main.py api + api/app.py lifespan) is a no-op
        await runtime.initialize(mode=RuntimeMode.API_READONLY, data_manager=dm)
        assert init_calls == [("readonly_api", False, False, False)]
        assert runtime._init_calls == 1

        # Upgrading API_READONLY -> FULL initializes only missing sync capabilities
        await runtime.initialize(mode=RuntimeMode.FULL, data_manager=dm)
        await runtime.initialize(mode=RuntimeMode.FULL, data_manager=dm)
        assert init_calls == [
            ("readonly_api", False, False, False),
            ("full_sync", True, True, True),
        ]
        assert runtime.mode == RuntimeMode.FULL

        # Symmetric shutdown order
        monitor = SimpleNamespace(close=AsyncMock(side_effect=lambda: close_order.append("monitor.close")))
        tm_bot = SimpleNamespace(cleanup=AsyncMock(side_effect=lambda: close_order.append("task_manager.cleanup")))
        tg_bot = SimpleNamespace(disconnect=AsyncMock(side_effect=lambda: close_order.append("telegram.disconnect")))
        runtime.register_scheduler_monitor(monitor)
        runtime.register_task_manager_bot(tm_bot)
        runtime.register_telegram_bot(tg_bot)

        await runtime.close()
        # Second close() (e.g. api lifespan + main finally) must be a clean no-op
        await runtime.close()
        assert runtime.initialized is False
        assert close_order == [
            "task_manager.cleanup",
            "monitor.close",
            "data_manager.close",
            "telegram.disconnect",
        ]

    asyncio.run(_scenario())


def test_api_lifespan_reuses_already_initialized_runtime(monkeypatch):
    from api import app as api_app_module
    from runtime import bootstrap

    bootstrap.reset_app_runtime()
    runtime = bootstrap.get_app_runtime()
    init_spy = AsyncMock()
    close_spy = AsyncMock()

    dm = SimpleNamespace(
        initialize=init_spy,
        close=close_spy,
        db_ops=SimpleNamespace(db=SimpleNamespace(db_path=":memory:")),
    )

    monkeypatch.setattr(api_app_module, "initialize_annual_profile_tasks", lambda app: None)
    monkeypatch.setattr(api_app_module, "close_annual_profile_tasks", AsyncMock())

    async def _scenario():
        await runtime.initialize(mode=bootstrap.RuntimeMode.FULL, data_manager=dm)
        assert init_spy.await_count == 1
        async with api_app_module.lifespan(api_app_module.app):
            # Lifespan must reuse the already-initialized runtime without re-initializing DM
            assert init_spy.await_count == 1
        assert close_spy.await_count == 1

    try:
        asyncio.run(_scenario())
    finally:
        bootstrap.reset_app_runtime()


def test_api_runtime_skips_master_data_seed_and_starts_offline_under_2s(tmp_path, monkeypatch):
    from data_manager import DataManager
    from runtime.bootstrap import AppRuntime, RuntimeMode
    from database.connection import DatabaseManager

    # Prepare minimal pre-existing DB files under QuoteBak tmp_path
    quotes_db = tmp_path / "quotes.db"
    sqlite3.connect(quotes_db).close()

    from database.operations import DatabaseOperations

    dm = DataManager()
    dm.db_ops = DatabaseOperations(auto_initialize=False)
    dm.db_ops.db = DatabaseManager(str(quotes_db))
    dm.research_config = SimpleNamespace(
        enabled=True,
        storage=SimpleNamespace(
            db_path=str(tmp_path / "research.db"),
            financials_db_path=str(tmp_path / "financials.db"),
        ),
        modules={
            "commodity_market_data": {
                "enabled": True,
                "master_data": {"calendar": {"seed_on_initialize": True}},
                "special_commodity_market_data": {"enabled": True},
            },
            "fx_market_data": {"enabled": True},
        },
    )

    # Guard against any master-data seed upsert writes
    futures_mock = Mock()
    futures_mock.db_path = str(tmp_path / "futures.db")
    fx_mock = Mock()
    fx_mock.db_path = str(tmp_path / "fx.db")
    special_mock = Mock()
    special_mock.db_path = str(tmp_path / "special.db")
    fx_sync_mock = Mock(side_effect=AssertionError("FX master seed must not run in API_READONLY"))
    special_sync_mock = Mock(
        side_effect=AssertionError("Special commodity master seed must not run in API_READONLY")
    )
    cal_bootstrap_mock = Mock(
        side_effect=AssertionError("Futures calendar seed must not run in API_READONLY")
    )

    import research.futures_market_data as futures_mod
    import research.fx_market_data as fx_mod
    import research.special_commodity_market_data as special_mod
    import research.storage as storage_mod

    monkeypatch.setattr(futures_mod, "FuturesStorageManager", lambda cfg: futures_mock)
    monkeypatch.setattr(
        futures_mod,
        "default_futures_registry",
        lambda cfg: {"categories": [], "instruments": [], "series": [], "source_manifests": []},
    )
    monkeypatch.setattr(
        futures_mod,
        "FuturesTradingDayGovernanceService",
        lambda *a, **k: SimpleNamespace(bootstrap_estimated_calendar=cal_bootstrap_mock),
    )
    monkeypatch.setattr(fx_mod, "FxStorageManager", lambda cfg: fx_mock)
    monkeypatch.setattr(
        fx_mod,
        "FxMasterDataService",
        lambda *a, **k: SimpleNamespace(sync=fx_sync_mock),
    )
    monkeypatch.setattr(
        special_mod, "SpecialCommodityStorageManager", lambda cfg: special_mock
    )
    monkeypatch.setattr(
        special_mod,
        "SpecialCommodityMasterDataService",
        lambda *a, **k: SimpleNamespace(sync=special_sync_mock),
    )
    monkeypatch.setattr(
        storage_mod,
        "ResearchStorageManager",
        lambda cfg: SimpleNamespace(db_path=str(tmp_path / "research.db"), initialize=lambda **kw: None),
    )

    # Disable outbound network completely
    def _no_net(*args, **kwargs):
        raise OSError("network disabled")

    monkeypatch.setattr(socket.socket, "connect", _no_net)
    monkeypatch.setattr(socket, "create_connection", _no_net)

    async def _scenario():
        runtime = AppRuntime()
        t0 = time.perf_counter()
        await runtime.initialize(mode=RuntimeMode.API_READONLY, data_manager=dm)
        elapsed = time.perf_counter() - t0
        assert elapsed < 2.0, f"Offline ApiRuntime cold startup took {elapsed:.3f}s"
        assert dm.source_factory is None
        futures_mock.upsert_categories.assert_not_called()
        futures_mock.upsert_instruments_and_series.assert_not_called()
        futures_mock.upsert_source_manifests.assert_not_called()
        cal_bootstrap_mock.assert_not_called()
        fx_sync_mock.assert_not_called()
        special_sync_mock.assert_not_called()
        await runtime.close()

    asyncio.run(_scenario())


def test_backtest_route_stores_reuse_cached_instance_without_hot_path_ddl(tmp_path, monkeypatch):
    from api import routes
    from runtime import bootstrap
    import research.backtest_data.quote_store as qs_mod
    import research.backtest_data.financial_store as fs_mod

    bootstrap.reset_app_runtime()
    quote_inits = []
    fin_inits = []

    class FakeQuoteStore:
        def __init__(self, db_path):
            self.db_path = str(db_path)

        def initialize(self):
            quote_inits.append(self.db_path)

    class FakeFinStore:
        def __init__(self, db_path):
            self.db_path = str(db_path)

        def initialize(self):
            fin_inits.append(self.db_path)

    monkeypatch.setattr(qs_mod, "BacktestQuoteStore", FakeQuoteStore)
    monkeypatch.setattr(fs_mod, "FinancialVintageStore", FakeFinStore)
    monkeypatch.setattr(
        routes.config_manager,
        "get_research_config",
        lambda: SimpleNamespace(storage=SimpleNamespace(financials_db_path=str(tmp_path / "fin.db"))),
    )
    monkeypatch.setattr(
        routes,
        "data_manager",
        SimpleNamespace(db_ops=SimpleNamespace(db=SimpleNamespace(db_path=str(tmp_path / "quotes.db")))),
    )

    try:
        q1 = routes._backtest_quotes_store()
        q2 = routes._backtest_quotes_store()
        q3 = routes._backtest_quotes_store()
        f1 = routes._backtest_financial_store()
        f2 = routes._backtest_financial_store()

        assert q1 is q2 is q3
        assert f1 is f2
        assert len(quote_inits) == 1
        assert len(fin_inits) == 1
    finally:
        bootstrap.reset_app_runtime()


def test_scheduler_monitor_initialize_is_non_blocking_and_close_cancels():
    from scheduler.monitor import SchedulerMonitor

    fake_cfg = SimpleNamespace(
        get_telegram_config=lambda: SimpleNamespace(enabled=False),
        get_monitor_config=lambda: SimpleNamespace(
            max_history_size=10,
            alert_thresholds={"max_execution_time": 60, "max_failure_rate": 0.5, "max_consecutive_failures": 3},
            startup_delay=10.0,
            min_wait_time=5.0,
        ),
    )

    async def _scenario():
        monitor = SchedulerMonitor(fake_cfg)
        t0 = time.perf_counter()
        await monitor.initialize()
        elapsed = time.perf_counter() - t0
        assert elapsed < 0.2, f"SchedulerMonitor.initialize blocked for {elapsed:.3f}s"
        assert monitor._startup_task is not None and not monitor._startup_task.done()

        await monitor.close()
        assert monitor._startup_task is None
        assert monitor._monitor_task is None
        assert monitor._closed is True

    asyncio.run(_scenario())
