"""End-to-end entrypoint convergence, Telegram managed execution, and DM shrink tests."""

from __future__ import annotations

import argparse
import ast
import asyncio
import importlib.util
import sqlite3
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import data_manager as dm_module
import scheduler.scheduler as scheduler_module
import scheduler.tasks as scheduler_tasks
from database.connection import DatabaseManager, get_current_db_workload
from database.models import InstrumentDB, TradingCalendarDB
from database.operations import DatabaseOperations
from quote_maintenance import (
    DataGapInfo,
    DownloadProgress,
    GapRepairService,
    TdxFactorAuditService,
)
from scheduler.tasks import ScheduledTasks
from utils.sync_contracts import ExecutionResult, SyncMode
from utils.task_manager.handlers import TaskManagerHandlers
from utils.task_manager.task_manager import TaskManagerBot

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_script_module(rel_path: str, module_name: str):
    path = REPO_ROOT / rel_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


async def _create_temp_ops(db_path: Path):
    manager = DatabaseManager(str(db_path))
    manager.initialize()
    manager.create_tables()
    ops = DatabaseOperations(auto_initialize=False)
    ops.db = manager
    ops.engine = manager.sync_engine
    ops.async_engine = manager.async_engine
    ops.SessionLocal = manager.SessionLocal
    ops.AsyncSessionLocal = manager.TaskAsyncSessionLocal
    return manager, ops


def _seed_fixture(mgr: DatabaseManager, trading_days: list[date]) -> None:
    with mgr.get_session() as session:
        session.add(
            InstrumentDB(
                instrument_id="600000.SH",
                symbol="600000",
                name="PF Bank",
                exchange="SSE",
                type="stock",
                currency="CNY",
                listed_date=date(2020, 1, 1),
                is_active=True,
                trading_status=1,
                status="active",
                source="unit",
            )
        )
        for d in trading_days:
            session.add(
                TradingCalendarDB(
                    exchange="SSE",
                    date=d,
                    is_trading_day=True,
                    session_type="full_day",
                    source="baostock",
                )
            )
        session.add(
            TradingCalendarDB(
                exchange="SSE",
                date=date(2026, 11, 5),
                is_trading_day=False,
                session_type="closed",
                source="baostock",
            )
        )
        session.commit()


def _bar(instrument_id: str, d: date, close: float) -> dict:
    return {
        "time": datetime.combine(d, datetime.min.time()),
        "instrument_id": instrument_id,
        "open": close - 0.1,
        "high": close + 0.2,
        "low": close - 0.2,
        "close": close,
        "volume": 5000,
        "amount": close * 5000,
        "pre_close": close,
        "change": 0.0,
        "pct_change": 0.0,
        "tradestatus": 1,
        "factor": 1.0,
        "adjustment_type": "none",
        "is_complete": True,
        "quality_score": 1.0,
        "source": "unit",
        "batch_id": "conv-batch",
    }


def _dump_quotes(db_path: Path):
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            "SELECT instrument_id, date(time), open, high, low, close, volume "
            "FROM daily_quotes ORDER BY instrument_id, date(time)"
        ).fetchall()
    finally:
        conn.close()


def _dump_skip_list(db_path: Path):
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            "SELECT instrument_id, gap_start, gap_end, reason, fail_count "
            "FROM gap_skip_list ORDER BY instrument_id, gap_start"
        ).fetchall()
    finally:
        conn.close()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_three_entrypoints_produce_equivalent_gap_repair_writes(tmp_path, monkeypatch):
    """GapRepairService, scripts/find_gap_and_repair.py, and ScheduledTasks match identically."""
    days = [date(2026, 11, 2), date(2026, 11, 3), date(2026, 11, 4)]
    closed_day = date(2026, 11, 5)
    script_mod = _load_script_module("scripts/find_gap_and_repair.py", "find_gap_and_repair_test")

    def _make_sf():
        sf = Mock()
        sf.get_trading_days = AsyncMock(return_value=days)
        # Return the missing open day AND an out-of-calendar closed day bar
        sf.get_daily_data = AsyncMock(
            return_value=[_bar("600000.SH", days[1], 10.3), _bar("600000.SH", closed_day, 99.9)]
        )
        sf.get_adjustment_factors = AsyncMock(return_value=[])
        return sf

    results = {}
    quote_dumps = {}
    skip_dumps = {}
    managers = []
    try:
        for name in ("service", "script", "scheduler"):
            db_path = tmp_path / f"{name}.db"
            mgr, ops = await _create_temp_ops(db_path)
            managers.append(mgr)
            _seed_fixture(mgr, days)
            await ops.save_daily_quotes(
                [_bar("600000.SH", days[0], 10.0), _bar("600000.SH", days[2], 10.6)]
            )
            svc = GapRepairService(
                db_ops=ops,
                source_factory=_make_sf(),
                data_config={"instrument_types": ["stock"]},
                sleep_sec=0.0,
            )

            if name == "service":
                results[name] = await svc.run_exact_gap_repair(
                    exchanges=["SSE"],
                    start_date=days[0],
                    end_date=days[2],
                )
            elif name == "script":
                orig_run = svc.run_exact_gap_repair

                async def _capture_run(**kwargs):
                    kwargs.setdefault("start_date", days[0])
                    kwargs.setdefault("end_date", days[2])
                    return await orig_run(**kwargs)

                svc.run_exact_gap_repair = _capture_run
                args = argparse.Namespace(exchange="SSE", type=None, limit=None, dry_run=False)
                results[name] = await script_mod.main(args, service=svc)
            else:
                task = ScheduledTasks()
                task.config = Mock()
                task.config.get_nested.side_effect = lambda key, default=None: default
                captured: dict = {}

                async def _send_report(*, report_data, **_kwargs):
                    captured["report"] = report_data

                task._send_task_report = AsyncMock(side_effect=_send_report)
                monkeypatch.setattr(task, "_resolve_gap_repair_service", lambda s=svc: s)
                ok = await task.find_gap_and_repair(
                    exchanges=["SSE"],
                    start_date=days[0],
                    end_date=days[2],
                )
                assert ok is True
                results[name] = captured["report"]

            quote_dumps[name] = _dump_quotes(db_path)
            skip_dumps[name] = _dump_skip_list(db_path)

        assert quote_dumps["service"] == quote_dumps["script"] == quote_dumps["scheduler"]
        assert len(quote_dumps["service"]) == 3
        assert all(row[1] != "2026-11-05" for row in quote_dumps["service"])
        assert skip_dumps["service"] == skip_dumps["script"] == skip_dumps["scheduler"] == []

        exec_svcs = [ExecutionResult.from_dict(results[k]["execution_result"]) for k in results]
        assert all(e.mode == SyncMode.RECONCILE and e.status == "success" for e in exec_svcs)
        assert exec_svcs[0].counts == exec_svcs[1].counts == exec_svcs[2].counts
    finally:
        for mgr in managers:
            await mgr.close_async()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_smart_fill_and_audit_scripts_delegate_thinly():
    """scripts/smart_fill_gaps.py and scripts/audit_tdx_factors.py forward to services."""
    smart_mod = _load_script_module("scripts/smart_fill_gaps.py", "smart_fill_gaps_test")
    audit_mod = _load_script_module("scripts/audit_tdx_factors.py", "audit_tdx_factors_test")

    fake_gap_svc = Mock()
    fake_gap_svc.run_smart_fill_gaps = AsyncMock(
        return_value={"total_gaps": 1, "filled": 1, "skipped": 0, "failed": 0, "total_records": 2}
    )
    smart_stats = await smart_mod.main(
        argparse.Namespace(min_gap_days=20, exchange="sse", batch_size=10, dry_run=True),
        service=fake_gap_svc,
    )
    assert smart_stats["filled"] == 1
    fake_gap_svc.run_smart_fill_gaps.assert_awaited_once_with(
        min_gap_days=20, exchange="SSE", batch_size=10, dry_run=True
    )

    fake_audit_svc = Mock(spec=TdxFactorAuditService)
    fake_audit_svc.run_audit = AsyncMock(
        return_value={"status": "success", "report_path": "data/reports/audit.md"}
    )
    audit_args = audit_mod.parse_args(["--exchange", "SZSE", "--mode", "full", "--limit", "5"])
    audit_res = await audit_mod.main(audit_args, service=fake_audit_svc)
    assert audit_res["status"] == "success"
    fake_audit_svc.run_audit.assert_awaited_once_with(exchange="SZSE", mode="full", limit=5)


@pytest.mark.asyncio
@pytest.mark.unit
async def test_telegram_commands_use_managed_scheduler_with_zero_subprocess(monkeypatch):
    """All 4 Telegram quote/audit commands run via execute_job_direct with zero subprocesses."""
    spawned = []
    monkeypatch.setattr(
        asyncio,
        "create_subprocess_exec",
        AsyncMock(side_effect=lambda *a, **k: spawned.append(a)),
    )

    registered: dict = {}
    fake_tg = Mock()
    fake_tg.register_command_handler = lambda cmd, fn: registered.setdefault(cmd, fn)
    fake_tg.register_callback_handler = Mock()

    scheduler = Mock()
    scheduler.jobs = {}
    scheduler.running_tasks = {}
    scheduler.execute_job_direct = AsyncMock(return_value=True)
    scheduler.get_worker_run_snapshots = Mock(return_value=[])
    scheduler.request_stop_job = Mock(return_value={"requested": True, "runs": [{"run_id": "r1"}]})

    job_cfg_mgr = Mock()
    job_cfg_mgr.get_job_config.side_effect = lambda job_id: SimpleNamespace(
        job_id=job_id, manual_only=True, parameters={}
    )
    fake_cfg = Mock()
    fake_cfg.get_nested.side_effect = lambda key, default=None: (
        {"manual_only": True} if key.startswith("scheduler_config.jobs.") else default
    )

    bot = TaskManagerBot(
        telegram_bot=fake_tg,
        task_scheduler=scheduler,
        job_config_manager=job_cfg_mgr,
        scheduler_monitor=Mock(),
        config_manager=fake_cfg,
        logger=Mock(),
    )
    bot.send_message = AsyncMock()
    await bot._register_handlers()

    assert "/audit_tdx_factors" in registered
    assert "/audit_factors" in registered
    assert "/smart_fill_gaps" in registered
    assert "/find_gap_and_repair" in registered

    monkeypatch.setattr("utils.config_manager", fake_cfg)

    commands = [
        ("/smart_fill_gaps --min-gap-days 20 --exchange sse --batch-size 10 --dry-run", "smart_fill_gaps", {"min_gap_days": 20, "exchange": "SSE", "batch_size": 10, "dry_run": True}),
        ("/find_gap_and_repair --exchange szse --start-date 2026-01-01 --end-date 2026-01-10 --dry-run --limit 5 --type stock", "find_gap_and_repair", {"exchanges": ["SZSE"], "start_date": "2026-01-01", "end_date": "2026-01-10", "dry_run": True, "limit": 5, "instrument_types": ["stock"]}),
        ("/audit_factors SZSE full", "audit_tdx_factors", {"exchange": "SZSE", "mode": "full", "limit": 0}),
        ("/audit_tdx_factors --exchange BSE --mode resume --limit 3", "audit_tdx_factors", {"exchange": "BSE", "mode": "resume", "limit": 3}),
    ]
    for text, expected_job, expected_params in commands:
        scheduler.execute_job_direct.reset_mock()
        event = SimpleNamespace(chat_id=123, text=text)
        cmd_key = text.split()[0]
        await registered[cmd_key](event)
        bg = bot.handlers._managed_quote_tasks.get(expected_job)
        assert bg is not None
        await bg
        scheduler.execute_job_direct.assert_awaited_once_with(
            expected_job,
            parameters=expected_params,
            include_dependencies=True,
        )

    assert spawned == []

    # Mutual exclusion when scheduler reports the job is already running
    scheduler.running_tasks["smart_fill_gaps"] = {"r1": datetime.now()}
    scheduler.execute_job_direct.reset_mock()
    await bot.handlers.handle_smart_fill_gaps_command(SimpleNamespace(chat_id=123, text="/smart_fill_gaps"))
    scheduler.execute_job_direct.assert_not_called()
    assert "已在运行" in bot.send_message.await_args.args[1]

    # /stop dispatches cleanly through scheduler.request_stop_job
    await bot.handlers.handle_stop_command(SimpleNamespace(chat_id=123, sender_id=1, text="/stop smart_fill_gaps"))
    scheduler.request_stop_job.assert_called_once_with("smart_fill_gaps")


@pytest.mark.asyncio
@pytest.mark.unit
async def test_scheduler_execute_job_direct_runs_in_task_workload_context(monkeypatch):
    """execute_job_direct executes tasks inside db_workload_context('task')."""
    observed: list[str] = []

    async def _probe_task(job_config=None):
        del job_config
        observed.append(get_current_db_workload())
        return True

    cfg_mock = Mock()
    cfg_mock.get_nested.side_effect = lambda key, default=None: (
        True if key == "scheduler_config.worker_isolation.default_run_on_main_loop" else default
    )
    job_cfg = SimpleNamespace(
        job_id="smart_fill_gaps",
        enabled=True,
        manual_only=True,
        max_instances=1,
        parameters={},
        depends_on=[],
    )
    jcm = Mock()
    jcm.get_job_config.return_value = job_cfg
    jcm.get_all_job_configs.return_value = {"smart_fill_gaps": job_cfg}

    ts = object.__new__(type(scheduler_module.task_scheduler))
    ts.config = cfg_mock
    ts.job_config_manager = jcm
    ts.job_configs = {"smart_fill_gaps": job_cfg}
    ts.running_tasks = {}
    ts.dependency_executor = None
    ts._log_dependency_results = Mock()
    ts._send_dependency_report = AsyncMock()

    from database.connection import db_workload_context

    monkeypatch.setattr(scheduler_module.scheduled_tasks, "smart_fill_gaps", _probe_task)

    async with db_workload_context("api"):
        assert await ts.execute_job_direct("smart_fill_gaps", include_dependencies=False) is True
    assert observed == ["task"]


@pytest.mark.unit
def test_data_manager_quote_maintenance_methods_are_thin_forwarders():
    """All migrated quote/gap methods in data_manager.py have body span <= 15 lines."""
    assert dm_module.DataGapInfo is DataGapInfo
    assert dm_module.DownloadProgress is DownloadProgress

    migrated = {
        "download_all_historical_data", "_update_trading_calendar", "_gate_and_save_daily_quotes",
        "_download_exchange_precise", "_download_batch_precise", "_download_instrument_by_trading_days",
        "_calculate_derived_fields", "_check_data_completeness", "_validate_quote_data",
        "_prepare_daily_quote_rows", "_calculate_quality_score", "_post_download_analysis",
        "get_quotes", "download_single_instrument_data", "_generate_download_report",
        "_generate_daily_update_report",
        "_get_repair_universe_governance_config", "_normalize_repair_universe_mode",
        "_build_repair_universe_diagnostics", "_record_repair_degraded_fallback",
        "_record_repair_universe_skip", "_record_repair_universe_clip",
        "_validate_repair_universe_override", "_instrument_types_for_governance_scopes",
        "_run_repair_current_master_refresh", "_load_index_lifecycle_evidence_by_instrument",
        "_normalize_index_lifecycle_evidence", "_load_first_quote_dates_by_instrument",
        "_resolve_repair_window_for_instrument", "filter_repair_universe",
        "_is_gap_lifecycle_eligible", "detect_data_gaps", "_detect_instrument_gaps",
        "_merge_consecutive_dates_with_details", "_assess_gap_severity",
        "_get_gap_recommendation", "build_gap_skip_key", "is_gap_skipped",
        "load_gap_skip_set", "record_gap_skip", "_generate_analysis_report",
        "fill_data_gaps", "_fill_single_gap", "get_top_affected_stocks",
        "_get_daily_update_catchup_config", "_get_daily_update_unresolved_retry_config",
        "_get_daily_update_official_retry_config", "_retry_empty_unresolved_official_daily",
        "_resolve_daily_update_fetch_window", "_apply_quote_filters",
        "_generate_quote_statistics", "_adjust_daily_instrument_failure_counts",
        "_quote_exchange_blocks_stock_watermark", "_is_latest_quote_suspended",
        "_record_a_share_quote_composite_watermark", "update_daily_data",
        "update_daily_data_range",
    }

    tree = ast.parse((REPO_ROOT / "data_manager.py").read_text(encoding="utf-8"))
    found = set()
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "DataManager":
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name in migrated:
                    found.add(item.name)
                    body_span = item.body[-1].end_lineno - item.body[0].lineno + 1
                    assert body_span <= 15, f"DataManager.{item.name} body is {body_span} lines (>15)"
    assert found == migrated


@pytest.mark.asyncio
@pytest.mark.unit
async def test_telegram_commands_reject_invalid_args_without_raising():
    """Malformed integers or unclosed quotes send a friendly error instead of raising."""
    task_mgr = Mock()
    task_mgr.logger = Mock()
    task_mgr.send_message = AsyncMock()
    task_mgr.task_scheduler = SimpleNamespace(running_tasks={})
    handlers = TaskManagerHandlers(task_mgr)
    handlers._dispatch_managed_quote_job = AsyncMock()

    bad_cases = [
        (handlers.handle_smart_fill_gaps_command, "/smart_fill_gaps --min-gap-days abc"),
        (handlers.handle_smart_fill_gaps_command, '/smart_fill_gaps --exchange "SSE'),
        (handlers.handle_audit_factors_command, "/audit_factors --limit xyz"),
        (handlers.handle_find_gap_and_repair_command, "/find_gap_and_repair --limit nope"),
    ]
    for handler, cmd_text in bad_cases:
        task_mgr.send_message.reset_mock()
        handlers._dispatch_managed_quote_job.reset_mock()
        await handler(SimpleNamespace(chat_id=123, text=cmd_text))
        handlers._dispatch_managed_quote_job.assert_not_called()
        task_mgr.send_message.assert_awaited_once()
        assert "参数格式错误" in task_mgr.send_message.await_args.args[1]


@pytest.mark.asyncio
@pytest.mark.unit
async def test_data_manager_download_all_historical_data_guards_is_running():
    """DataManager.download_all_historical_data enforces is_running re-entrancy & reset."""
    dm = dm_module.DataManager.__new__(dm_module.DataManager)
    dm.is_running = True
    fake_svc = Mock()
    fake_svc.download_all_historical_data = AsyncMock(return_value={"status": "success"})
    dm._get_quote_maintenance_service = Mock(return_value=fake_svc)

    # Re-entrant call rejected without invoking service
    assert await dm.download_all_historical_data(exchanges=["SSE"]) == {}
    fake_svc.download_all_historical_data.assert_not_called()
    assert dm.is_running is True

    # Normal run toggles True during execution and resets to False
    dm.is_running = False
    observed: list[bool] = []

    async def _ok_run(**_kwargs):
        observed.append(dm.is_running)
        return {"status": "success"}

    fake_svc.download_all_historical_data = AsyncMock(side_effect=_ok_run)
    res = await dm.download_all_historical_data(exchanges=["SSE"])
    assert res == {"status": "success"}
    assert observed == [True]
    assert dm.is_running is False

    # Exception still resets is_running to False
    fake_svc.download_all_historical_data = AsyncMock(side_effect=RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        await dm.download_all_historical_data(exchanges=["SSE"])
    assert dm.is_running is False
