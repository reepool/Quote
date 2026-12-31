"""Focused regressions for scheduler and maintenance adapters."""

import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scheduler.tasks import ScheduledTasks


@pytest.mark.asyncio
async def test_weekly_valuation_reconcile_uses_adapter_window(monkeypatch):
    from scheduler.adapters import financials_disclosure

    config = json.loads(Path("config/05_scheduler.json").read_text(encoding="utf-8"))
    weekly = config["scheduler_config"]["jobs"]["valuation_history_weekly_reconcile"]
    parameters = dict(weekly["parameters"])
    parameters.pop("max_runtime_seconds")
    parameters.pop("run_on_main_loop")
    monkeypatch.setattr(financials_disclosure.worker_context, "yield_checkpoint", AsyncMock())
    task = ScheduledTasks()
    task.valuation_history_rebuild = AsyncMock(return_value=True)

    assert await task.valuation_history_weekly_reconcile(**parameters) is True
    task.valuation_history_rebuild.assert_awaited_once_with(
        exchanges=["SSE", "SZSE", "BSE"],
        limit_per_exchange=None,
        quote_limit_days=60,
        window_mode="trading_days",
        write_policy="missing_only",
        progress_log_every=200,
        job_config=None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("success", [False, True])
async def test_job_cli_exit_status_and_runtime_cleanup(monkeypatch, success):
    import main

    system = SimpleNamespace(
        initialize_lightweight=AsyncMock(), run_job=AsyncMock(return_value=success)
    )
    runtime = SimpleNamespace(close=AsyncMock())
    monkeypatch.setitem(sys.modules, "runtime.bootstrap", ModuleType("runtime.bootstrap"))
    monkeypatch.setattr(main, "QuoteSystem", lambda: system)
    monkeypatch.setattr(main, "_get_runtime", lambda: runtime)
    monkeypatch.setattr(sys, "argv", ["quote", "job", "--job-id", "fixture"])

    if success:
        await main.main()
    else:
        with pytest.raises(SystemExit) as exc:
            await main.main()
        assert exc.value.code == 1

    system.initialize_lightweight.assert_awaited_once_with()
    system.run_job.assert_awaited_once_with("fixture", parameters=None)
    runtime.close.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_cache_warm_up_reports_zero_when_popular_stock_warmup_is_disabled(monkeypatch):
    import scheduler.tasks as tasks_module

    manager = SimpleNamespace(db_ops=SimpleNamespace())
    cache = SimpleNamespace(enabled=True)
    monkeypatch.setattr(tasks_module, "data_manager", manager)
    monkeypatch.setattr(tasks_module, "cache_manager", cache)

    task = ScheduledTasks()
    task._send_task_report = AsyncMock()

    assert await task.cache_warm_up(
        warm_popular_stocks=False,
        warm_market_indices=False,
    ) is True
    report = task._send_task_report.await_args.kwargs["report_data"]
    assert report["stocks_warmed"] == 0
    assert report["popular_stocks"] == "预热了0支热门股票"
