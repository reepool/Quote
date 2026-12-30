from datetime import date
from unittest.mock import AsyncMock, Mock, patch

import pytest

from scheduler.tasks import ScheduledTasks


def _task() -> ScheduledTasks:
    task = ScheduledTasks.__new__(ScheduledTasks)
    task._active_tasks = set()
    task.config = Mock()
    task.config.get_nested.side_effect = lambda key, default=None: default
    task._send_task_report = AsyncMock(return_value=False)
    task._wait_for_markets_close = AsyncMock()
    return task


def _reported_data(task: ScheduledTasks):
    call = task._send_task_report.await_args
    return call.args[0] if call.args else call.kwargs["report_data"]


@pytest.mark.asyncio
async def test_daily_update_treats_explicit_closed_calendar_row_as_non_trading_day():
    task = _task()
    with patch("scheduler.tasks.data_manager") as dm:
        dm._update_trading_calendar = AsyncMock(return_value=1)
        dm.db_ops.get_trading_calendar_records = AsyncMock(return_value=[
            {"date": date.today(), "is_trading_day": False, "source": "baostock"},
        ])
        dm.update_daily_data = AsyncMock()

        result = await task.daily_data_update(
            exchanges=["SSE"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert result is False
    dm.update_daily_data.assert_not_awaited()
    report = _reported_data(task)
    assert report["status"] == "info"
    assert report["non_trading_day"] is True
    assert report["calendar_closed"] == ["SSE"]


@pytest.mark.asyncio
async def test_daily_update_does_not_fallback_to_date_utils_for_missing_equity_calendar():
    task = _task()
    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.DateUtils.is_trading_day", return_value=True
    ) as is_trading_day:
        dm._update_trading_calendar = AsyncMock(return_value=0)
        dm.db_ops.get_trading_calendar_records = AsyncMock(return_value=[])
        dm.update_daily_data = AsyncMock()

        result = await task.daily_data_update(
            exchanges=["SSE"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert result is False
    is_trading_day.assert_not_called()
    dm.update_daily_data.assert_not_awaited()
    report = _reported_data(task)
    assert report["status"] == "warning"
    assert report["calendar_unknown"] == ["SSE"]
    assert report["calendar_blockers"][0]["reason"] == "missing_calendar_record"


@pytest.mark.asyncio
async def test_daily_update_blocks_legacy_unverified_row_and_non_equity_missing_calendar():
    task = _task()
    # 1) Legacy NULL-source row on HKEX resolves to unknown (not open or closed)
    with patch("scheduler.tasks.data_manager") as dm:
        dm._update_trading_calendar = AsyncMock(return_value=0)
        dm.db_ops.get_trading_calendar_records = AsyncMock(return_value=[
            {"date": date.today(), "is_trading_day": True, "source": None},
        ])
        dm.update_daily_data = AsyncMock()

        res_hk = await task.daily_data_update(
            exchanges=["HKEX"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert res_hk is False
    dm.update_daily_data.assert_not_awaited()
    hk_report = _reported_data(task)
    assert hk_report["status"] == "warning"
    assert hk_report["calendar_unknown"] == ["HKEX"]
    assert hk_report["calendar_blockers"][0]["reason"] == "legacy_unverified_row"

    # 2) Non-equity NASDAQ missing calendar record MUST NOT fall back to DateUtils.is_trading_day
    task_us = _task()
    with patch("scheduler.tasks.data_manager") as dm_us, patch(
        "scheduler.tasks.DateUtils.is_trading_day", return_value=True
    ) as is_trading_day:
        dm_us._update_trading_calendar = AsyncMock(return_value=0)
        dm_us.db_ops.get_trading_calendar_records = AsyncMock(return_value=[])
        dm_us.update_daily_data = AsyncMock()

        res_us = await task_us.daily_data_update(
            exchanges=["NASDAQ"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert res_us is False
    is_trading_day.assert_not_called()
    dm_us.update_daily_data.assert_not_awaited()
    us_report = _reported_data(task_us)
    assert us_report["status"] == "warning"
    assert us_report["calendar_unknown"] == ["NASDAQ"]
    assert us_report["calendar_blockers"][0]["exchange"] == "NASDAQ"
    assert us_report["calendar_blockers"][0]["status"] == "unknown"
    assert us_report["calendar_blockers"][0]["reason"] == "missing_calendar_record"


@pytest.mark.asyncio
async def test_daily_update_reports_calendar_unknown_on_db_read_failure():
    task = _task()
    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.DateUtils.is_trading_day",
        return_value=True,
    ) as is_trading_day:
        dm._update_trading_calendar = AsyncMock(return_value=0)
        dm.db_ops.get_trading_calendar_records = AsyncMock(
            side_effect=RuntimeError("sqlite io error")
        )
        dm.update_daily_data = AsyncMock()

        result = await task.daily_data_update(
            exchanges=["SSE"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert result is False
    is_trading_day.assert_not_called()
    dm.update_daily_data.assert_not_awaited()
    report = _reported_data(task)
    assert report["status"] == "warning"
    assert report["calendar_unknown"] == ["SSE"]
    assert report["calendar_blockers"][0]["reason"] == "calendar_read_failed"


@pytest.mark.asyncio
async def test_daily_update_does_not_report_success_when_one_exchange_calendar_is_unknown():
    task = _task()
    update_result = {
        "success_count": 1,
        "failure_count": 0,
        "total_quotes_added": 1,
        "exchange_stats": {"SZSE": {"total_instruments": 1}},
    }

    async def calendar_rows(exchange, _start, _end):
        if exchange == "SSE":
            return []
        return [{"date": date.today(), "is_trading_day": True, "source": "baostock"}]

    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.BacktestDataMaintenance"
    ), patch(
        "scheduler.tasks._run_backtest_stage", new=AsyncMock(return_value={})
    ):
        dm._update_trading_calendar = AsyncMock(return_value=0)
        dm.db_ops.get_trading_calendar_records = AsyncMock(side_effect=calendar_rows)
        dm.update_daily_data = AsyncMock(return_value=update_result)

        result = await task.daily_data_update(
            exchanges=["SSE", "SZSE"],
            target_date=date.today(),
            wait_for_market_close=False,
            run_factor_audit=False,
        )

    assert result is False
    dm.update_daily_data.assert_awaited_once()
    report = _reported_data(task)
    assert report["status"] == "warning"
    assert report["calendar_unknown"] == ["SSE"]
    assert report["calendar_blockers"][0]["exchange"] == "SSE"


@pytest.mark.asyncio
async def test_daily_update_half_day_runs_with_unchanged_eod_timing():
    task = _task()
    update_result = {
        "success_count": 1,
        "failure_count": 0,
        "total_quotes_added": 1,
        "exchange_stats": {"HKEX": {"total_instruments": 1, "calendar_session_type": "half_day"}},
    }
    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.BacktestDataMaintenance"
    ), patch(
        "scheduler.tasks._run_backtest_stage", new=AsyncMock(return_value={})
    ):
        dm._update_trading_calendar = AsyncMock(return_value=1)
        dm.db_ops.get_trading_calendar_records = AsyncMock(return_value=[
            {
                "date": date.today(),
                "is_trading_day": True,
                "source": "hkex_official",
                "session_type": "half_day",
            },
        ])
        dm.update_daily_data = AsyncMock(return_value=update_result)

        result = await task.daily_data_update(
            exchanges=["HKEX"],
            target_date=date.today(),
            wait_for_market_close=True,
            market_close_delay_minutes=15,
            run_factor_audit=False,
        )

    assert result is True
    task._wait_for_markets_close.assert_awaited_once_with(["HKEX"], 15)
    dm.update_daily_data.assert_awaited_once()
    report = _reported_data(task)
    assert report["status"] == "success"
    assert report["half_day_exchanges"] == ["HKEX"]


@pytest.mark.asyncio
async def test_daily_update_precheck_disabled_still_surfaces_calendar_unknown_blocker():
    task = _task()
    update_result = {
        "success_count": 0,
        "failure_count": 0,
        "total_quotes_added": 0,
        "exchange_stats": {
            "HKEX": {
                "total_instruments": 0,
                "calendar_status": "unknown",
                "calendar_reason": "missing_calendar_record",
            }
        },
        "calendar_unknown_exchanges": ["HKEX"],
        "calendar_blockers": [{
            "exchange": "HKEX",
            "date": date.today().isoformat(),
            "status": "unknown",
            "reason": "missing_calendar_record",
            "source": None,
            "conflict_blocked": False,
        }],
    }
    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.BacktestDataMaintenance"
    ), patch(
        "scheduler.tasks._run_backtest_stage", new=AsyncMock(return_value={})
    ):
        dm._update_trading_calendar = AsyncMock(return_value=0)
        dm.update_daily_data = AsyncMock(return_value=update_result)

        result = await task.daily_data_update(
            exchanges=["HKEX"],
            target_date=date.today(),
            wait_for_market_close=False,
            enable_trading_day_check=False,
            run_factor_audit=False,
        )

    assert result is False
    report = _reported_data(task)
    assert report["status"] == "warning"
    assert report["calendar_unknown"] == ["HKEX"]
    assert report["calendar_blockers"][0]["reason"] == "missing_calendar_record"


@pytest.mark.asyncio
async def test_daily_update_step1_refreshes_calendar_with_14_day_lookback():
    from datetime import timedelta

    task = _task()
    target = date(2026, 12, 29)
    with patch("scheduler.tasks.data_manager") as dm, patch(
        "scheduler.tasks.BacktestDataMaintenance"
    ), patch(
        "scheduler.tasks._run_backtest_stage", new=AsyncMock(return_value={})
    ):
        dm._update_trading_calendar = AsyncMock(return_value=22)
        dm.resolve_equity_calendar_statuses = AsyncMock(
            return_value={
                target: Mock(
                    is_open=False,
                    is_closed=True,
                    is_half_day=False,
                    source="baostock",
                )
            }
        )
        dm.update_daily_data = AsyncMock()

        result = await task.daily_data_update(
            exchanges=["SSE"],
            target_date=target,
            wait_for_market_close=False,
            enable_trading_day_check=True,
            run_factor_audit=False,
        )

    assert result is False
    dm._update_trading_calendar.assert_awaited_once_with(
        "SSE",
        target - timedelta(days=14),
        target + timedelta(days=7),
    )
