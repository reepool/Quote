"""Domain adapter mixin for futures market data, calendars, and governance."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from research.futures.reporting import (
    _format_futures_market_data_scheduler_report,
    _format_futures_market_data_scheduler_reports,
    _summarize_futures_master_governance_results,
)
from scheduler.adapters.base import (
    _domain_task_target,
    get_asyncio,
    get_data_manager,
    get_scheduler_logger,
)
from scheduler.job_config import JobConfig
from utils import worker_context
from utils.date_utils import get_shanghai_time


class MarketDataFuturesAdapterMixin:
    """Thin scheduler adapter methods for futures domain jobs."""


    async def futures_market_data_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
        dry_run: bool = False,
        requires_trading_calendar_backfill: bool = True,
        requires_trading_day_governance: bool = True,
        requires_master_data_governance: bool = True,
        master_governance_max_days: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货行情日更任务。"""
        self._active_tasks.add('futures_market_data_sync')
        official_provider = None
        try:
            await worker_context.yield_checkpoint(
                phase="futures_sync_start",
                completed=0,
                total=4,
            )
            master_results: List[Dict[str, Any]] = []
            blocked_calendar_exchanges: List[str] = []
            blocked_master_exchanges: List[str] = []
            holiday_notice_warnings: List[str] = []
            effective_scope_id = scope_id
            effective_scope_ids = scope_ids
            effective_exchanges = exchanges
            if requires_trading_calendar_backfill or requires_master_data_governance:
                from research.providers.official_futures import OfficialFuturesMarketDataProvider

                official_provider = OfficialFuturesMarketDataProvider(
                    get_data_manager().research_config
                )
            if requires_trading_day_governance:
                await worker_context.yield_checkpoint(
                    phase="futures_sync_calendar_governance",
                    completed=1,
                    total=4,
                )
                calendar_start_date = start_date or end_date
                calendar_end_date = end_date or start_date
                if requires_trading_calendar_backfill:
                    get_scheduler_logger().info(
                        "[Scheduler] Futures official calendar preflight start exchanges=%s scope_id=%s scope_ids=%s start=%s end=%s dry_run=%s",
                        exchanges,
                        scope_id,
                        scope_ids,
                        calendar_start_date,
                        calendar_end_date,
                        dry_run,
                    )
                    calendar_backfill_result = await _domain_task_target("futures_orchestration_service", "run_futures_official_calendar_backfill")(
                        scope_id=scope_id,
                        scope_ids=scope_ids,
                        exchanges=exchanges,
                        categories=categories,
                        instrument_ids=instrument_ids,
                        series_ids=series_ids,
                        series_types=series_types,
                        start_date=calendar_start_date,
                        end_date=calendar_end_date,
                        dry_run=dry_run,
                        official_provider=official_provider,
                    )
                    get_scheduler_logger().info(
                        "[Scheduler] Futures official calendar preflight done status=%s exchanges=%s start=%s end=%s totals=%s",
                        calendar_backfill_result.get("status"),
                        calendar_backfill_result.get("exchanges") or exchanges,
                        calendar_start_date,
                        calendar_end_date,
                        calendar_backfill_result.get("totals") or {},
                    )
                    holiday_notice_warnings = [
                        str(item)
                        for item in (calendar_backfill_result.get("holiday_notice_warnings") or [])
                        if str(item).strip()
                    ]
                    if calendar_backfill_result.get("status") == "blocked" and not dry_run:
                        exchange_results = calendar_backfill_result.get("exchanges") or []
                        blocked_calendar_exchanges = sorted(
                            {
                                str(item.get("exchange") or "").upper()
                                for item in exchange_results
                                if str(item.get("status") or "") == "blocked"
                                and str(item.get("exchange") or "").strip()
                            }
                        )
                        runnable_calendar_exchanges = sorted(
                            {
                                str(item.get("exchange") or "").upper()
                                for item in exchange_results
                                if str(item.get("status") or "") != "blocked"
                                and str(item.get("exchange") or "").strip()
                            }
                        )
                        if not runnable_calendar_exchanges:
                            await self._send_task_report(
                                report_data={
                                    'name': '商品期货官方交易日历前置回填报告',
                                    'content': _format_futures_market_data_scheduler_report(calendar_backfill_result),
                                    'status': 'error',
                                    'tasks_completed': 0,
                                    'duration': 'N/A',
                                    'maintenance_tasks': [
                                        {
                                            'task_name': 'futures_official_calendar_backfill',
                                            'status': "; ".join(
                                                calendar_backfill_result.get("blockers") or ["blocked"]
                                            ),
                                        }
                                    ],
                                },
                                report_type='maintenance_report',
                                task_name='商品期货官方交易日历前置回填',
                                job_config=job_config,
                            )
                            return False
                        get_scheduler_logger().warning(
                            "[Scheduler] Futures official calendar preflight partially blocked; "
                            "continuing with runnable exchanges blocked=%s runnable=%s",
                            blocked_calendar_exchanges,
                            runnable_calendar_exchanges,
                        )
                        await self._send_task_report(
                            report_data={
                                'name': '商品期货官方交易日历前置回填报告',
                                'content': _format_futures_market_data_scheduler_report(calendar_backfill_result),
                                'status': 'warning',
                                'tasks_completed': len(runnable_calendar_exchanges),
                                'duration': 'N/A',
                                'maintenance_tasks': [
                                    {
                                        'task_name': 'futures_official_calendar_backfill',
                                        'status': (
                                            "blocked="
                                            + ",".join(blocked_calendar_exchanges or ["unknown"])
                                            + "; continued="
                                            + ",".join(runnable_calendar_exchanges)
                                        ),
                                    }
                                ],
                            },
                            report_type='maintenance_report',
                            task_name='商品期货官方交易日历前置回填',
                            job_config=job_config,
                        )
                        effective_scope_id = None
                        effective_scope_ids = None
                        effective_exchanges = runnable_calendar_exchanges
                else:
                    get_scheduler_logger().info(
                        "[Scheduler] Futures official calendar preflight skipped exchanges=%s scope_id=%s "
                        "scope_ids=%s start=%s end=%s",
                        effective_exchanges,
                        effective_scope_id,
                        effective_scope_ids,
                        calendar_start_date,
                        calendar_end_date,
                    )
                governance_result = await _domain_task_target("futures_orchestration_service", "run_futures_trading_day_governance")(
                    scope_id=effective_scope_id,
                    scope_ids=effective_scope_ids,
                    exchanges=effective_exchanges,
                    categories=categories,
                    instrument_ids=instrument_ids,
                    series_ids=series_ids,
                    series_types=series_types,
                    start_date=start_date,
                    end_date=end_date,
                    dry_run=dry_run,
                )
                governance_status = governance_result.get("status")
                if governance_status == "blocked" and not dry_run:
                    await self._send_task_report(
                        report_data={
                            'name': '商品期货交易日治理前置检查报告',
                            'content': _format_futures_market_data_scheduler_report(governance_result),
                            'status': 'error',
                            'tasks_completed': 0,
                            'duration': 'N/A',
                            'maintenance_tasks': [
                                {
                                    'task_name': 'futures_trading_day_governance',
                                    'status': "; ".join(
                                        governance_result.get("target_date_expansion", {}).get("blockers") or
                                        governance_result.get("readiness", {}).get("blockers") or
                                        ["blocked"]
                                    ),
                                }
                            ],
                        },
                        report_type='maintenance_report',
                        task_name='商品期货交易日治理前置检查',
                        job_config=job_config,
                    )
                    return False
            if requires_master_data_governance:
                master_start_date = start_date
                master_end_date = end_date
                target_dates_by_exchange = (
                    (governance_result.get("target_date_expansion") or {}).get("target_dates_by_exchange") or {}
                    if requires_trading_day_governance
                    else {}
                )
                target_dates = sorted(
                    {
                        str(trade_date)
                        for dates in target_dates_by_exchange.values()
                        for trade_date in (dates or [])
                        if trade_date
                    }
                )
                if target_dates and not (master_start_date or master_end_date):
                    master_start_date = target_dates[0]
                    master_end_date = target_dates[-1]
                if not target_dates and requires_trading_day_governance:
                    get_scheduler_logger().info(
                        "[Scheduler] Futures master governance skipped because trading-day governance returned no target dates"
                    )
                else:
                    exchange_dates = {
                        str(exchange).upper(): sorted(str(item) for item in dates or [] if item)
                        for exchange, dates in target_dates_by_exchange.items()
                        if str(exchange).strip()
                    }
                    if exchange_dates:
                        for ex_idx, (exchange, dates) in enumerate(sorted(exchange_dates.items())):
                            if not dates:
                                continue
                            await worker_context.yield_checkpoint(
                                phase="futures_sync_master_governance",
                                exchange=exchange,
                                completed=ex_idx,
                                total=len(exchange_dates),
                            )
                            master_results.append(
                                await _domain_task_target("futures_orchestration_service", "run_futures_master_governance")(
                                    exchanges=[exchange],
                                    categories=categories,
                                    instrument_ids=instrument_ids,
                                    series_ids=series_ids,
                                    series_types=series_types,
                                    start_date=dates[0],
                                    end_date=dates[-1],
                                    dry_run=dry_run,
                                    max_days=master_governance_max_days,
                                    official_provider=official_provider,
                                )
                            )
                    else:
                        master_results.append(
                            await _domain_task_target("futures_orchestration_service", "run_futures_master_governance")(
                                scope_id=effective_scope_id,
                                scope_ids=effective_scope_ids,
                                exchanges=effective_exchanges,
                                categories=categories,
                                instrument_ids=instrument_ids,
                                series_ids=series_ids,
                                series_types=series_types,
                                start_date=master_start_date,
                                end_date=master_end_date,
                                dry_run=dry_run,
                                max_days=master_governance_max_days,
                                official_provider=official_provider,
                            )
                        )
                    blocked_master_results = [
                        item for item in master_results
                        if item.get("status") == "blocked"
                    ]
                    if blocked_master_results and not dry_run:
                        blocked_master_exchanges = sorted({
                            exchange.strip().upper()
                            for item in blocked_master_results
                            for exchange in str(item.get("exchange") or "").split(",")
                            if exchange.strip()
                        })
                        governed_exchanges = sorted({
                            exchange.strip().upper()
                            for item in master_results
                            for exchange in str(item.get("exchange") or "").split(",")
                            if exchange.strip()
                        })
                        runnable_master_exchanges = [
                            exchange
                            for exchange in (
                                list(effective_exchanges or [])
                                or sorted(exchange_dates)
                                or governed_exchanges
                            )
                            if str(exchange).upper() not in blocked_master_exchanges
                        ]
                        report_status = "warning" if runnable_master_exchanges else "error"
                        for blocked_result in blocked_master_results:
                            await self._send_task_report(
                                report_data={
                                    'name': '商品期货主数据治理前置检查报告',
                                    'content': _format_futures_market_data_scheduler_report(blocked_result),
                                    'status': report_status,
                                    'tasks_completed': len(runnable_master_exchanges),
                                    'duration': 'N/A',
                                    'maintenance_tasks': [
                                        {
                                            'task_name': 'futures_master_governance',
                                            'status': "; ".join(
                                                blocked_result.get("blockers")
                                                or [blocked_result.get("reason") or "blocked"]
                                            ),
                                        }
                                    ],
                                },
                                report_type='maintenance_report',
                                task_name='商品期货主数据治理前置检查',
                                job_config=job_config,
                            )
                        if not runnable_master_exchanges:
                            return False
                        get_scheduler_logger().warning(
                            "[Scheduler] Futures master governance partially blocked; "
                            "continuing with runnable exchanges blocked=%s runnable=%s",
                            blocked_master_exchanges,
                            runnable_master_exchanges,
                        )
                        effective_scope_id = None
                        effective_scope_ids = None
                        effective_exchanges = runnable_master_exchanges
            await worker_context.yield_checkpoint(
                phase="futures_sync_market_data",
                completed=3,
                total=4,
            )
            result = await _domain_task_target("futures_orchestration_service", "run_futures_market_data_sync")(
                scope_id=effective_scope_id,
                scope_ids=effective_scope_ids,
                exchanges=effective_exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                mode=mode,
                dry_run=dry_run,
                official_provider=official_provider,
            )
            if holiday_notice_warnings:
                result["holiday_notice_warnings"] = holiday_notice_warnings
            if master_results:
                master_governance_summary = _summarize_futures_master_governance_results(master_results)
                result["master_data_governance"] = master_governance_summary
                try:
                    run_id = result.get("run_id")
                    if run_id is not None:
                        get_data_manager()._require_futures_storage().heartbeat_ingestion_run(
                            int(run_id),
                            metadata={"master_data_governance": master_governance_summary},
                        )
                except Exception as metadata_error:
                    get_scheduler_logger().warning(
                        "[Scheduler] Failed to persist futures master governance report context "
                        "run_id=%s error=%s",
                        result.get("run_id"),
                        metadata_error,
                    )
            status = result.get('status', 'failed')
            if (
                dry_run
                and requires_trading_day_governance
                and str(governance_result.get("status") or "") != "success"
                and status == "success"
            ):
                status = "partial"
                result["status"] = status
                result["governance_preflight"] = {
                    "status": governance_result.get("status"),
                    "blockers": (
                        (governance_result.get("target_date_expansion") or {}).get("blockers")
                        or []
                    ),
                    "warnings": (
                        (governance_result.get("target_date_expansion") or {}).get("warnings")
                        or []
                    ),
                }
            preflight_context_changed = False
            if blocked_calendar_exchanges:
                result["calendar_preflight"] = {
                    "status": "blocked",
                    "blocked_exchanges": blocked_calendar_exchanges,
                    "continued_exchanges": effective_exchanges or [],
                }
                if status == "success":
                    status = "partial"
                result["status"] = status
                preflight_context_changed = True
            if blocked_master_exchanges:
                result["master_preflight"] = {
                    "status": "blocked",
                    "blocked_exchanges": blocked_master_exchanges,
                    "continued_exchanges": effective_exchanges or [],
                }
                if status == "success":
                    status = "partial"
                result["status"] = status
                preflight_context_changed = True
            if preflight_context_changed:
                try:
                    run_id = result.get("run_id")
                    if run_id is not None:
                        get_data_manager()._require_futures_storage().finish_ingestion_run(
                            int(run_id),
                            status=status,
                            metadata=result,
                        )
                except Exception as metadata_error:
                    get_scheduler_logger().warning(
                        "[Scheduler] Failed to persist calendar preflight status context "
                        "run_id=%s error=%s",
                        result.get("run_id"),
                        metadata_error,
                    )
            success = status == 'success'
            reports = _format_futures_market_data_scheduler_reports(result)
            report_mode = (
                "compact"
                if len(reports) == 1 and "*商品期货行情日更*" in reports[0]
                else "detailed"
            )
            get_scheduler_logger().info(
                "[Scheduler] Futures market-data report prepared run_id=%s status=%s "
                "report_mode=%s report_count=%s inserted=%s changed=%s unchanged=%s failed=%s",
                result.get("run_id"),
                status,
                report_mode,
                len(reports),
                (result.get("totals") or {}).get("inserted", 0),
                (result.get("totals") or {}).get("changed", 0),
                (result.get("totals") or {}).get("unchanged", 0),
                (result.get("totals") or {}).get("failed", 0),
            )
            for index, content in enumerate(reports, start=1):
                await worker_context.yield_checkpoint(
                    phase="futures_sync_report",
                    completed=index - 1,
                    total=len(reports),
                )
                await self._send_task_report(
                    report_data={
                        'name': '商品期货行情数据维护报告',
                        'content': content,
                        'status': 'success' if success else status,
                        'tasks_completed': len(result.get('series') or []),
                        'duration': 'N/A',
                        'maintenance_tasks': [
                            {
                                'task_name': item.get('series_id', 'unknown'),
                                'status': str((item.get('write_result') or {}).get('inserted', 0)),
                            }
                            for item in (result.get('series') or [])
                        ],
                    },
                    report_type='maintenance_report',
                    task_name=(
                        '商品期货行情数据维护'
                        if index == 1
                        else f'商品期货行情数据维护明细{index - 1}'
                    ),
                    job_config=job_config,
                )
            await worker_context.yield_checkpoint(
                phase="futures_sync_done",
                completed=4,
                total=4,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures market-data sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '商品期货行情数据维护报告',
                    'content': _format_futures_market_data_scheduler_report({
                        'status': 'error',
                        'reason': str(e),
                        'totals': {},
                        'series': [],
                    }),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'futures_market_data_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货行情数据维护',
                job_config=job_config,
            )
            return False
        finally:
            if official_provider is not None:
                try:
                    await get_asyncio().to_thread(official_provider.close)
                except Exception as close_error:
                    get_scheduler_logger().warning(
                        "[Scheduler] Failed to close task-scoped futures official provider: %s",
                        close_error,
                    )
            self._active_tasks.discard('futures_market_data_sync')


    async def futures_market_data_backfill(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
        dry_run: bool = False,
        requires_trading_calendar_backfill: bool = True,
        requires_trading_day_governance: bool = True,
        requires_master_data_governance: bool = True,
        master_governance_max_days: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货行情历史回补任务，要求显式日期范围。"""
        if not start_date or not end_date:
            raise ValueError("futures_market_data_backfill requires start_date and end_date")
        return await self.futures_market_data_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
            start_date=start_date,
            end_date=end_date,
            mode=mode,
            dry_run=dry_run,
            requires_trading_calendar_backfill=requires_trading_calendar_backfill,
            requires_trading_day_governance=requires_trading_day_governance,
            requires_master_data_governance=requires_master_data_governance,
            master_governance_max_days=master_governance_max_days,
            job_config=job_config,
        )


    async def futures_trading_day_governance(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货交易日治理前置任务。"""
        self._active_tasks.add('futures_trading_day_governance')
        try:
            result = await _domain_task_target("futures_orchestration_service", "run_futures_trading_day_governance")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'warning', 'partial'} or (dry_run and status == 'blocked')
            await self._send_task_report(
                report_data={
                    'name': '商品期货交易日治理报告',
                    'content': _format_futures_market_data_scheduler_report(result),
                    'status': 'success' if success else 'error',
                    'tasks_completed': 1 if success else 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {
                            'task_name': 'futures_trading_day_governance',
                            'status': status,
                        }
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货交易日治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures trading-day governance failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '商品期货交易日治理报告',
                    'content': _format_futures_market_data_scheduler_report({
                        'status': 'error',
                        'reason': str(e),
                        'target_date_expansion': {},
                    }),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'futures_trading_day_governance', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货交易日治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('futures_trading_day_governance')


    async def futures_official_calendar_backfill(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        max_days: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货官方交易日历回填任务；不下载行情价格。"""
        self._active_tasks.add('futures_official_calendar_backfill')
        try:
            result = await _domain_task_target("futures_orchestration_service", "run_futures_official_calendar_backfill")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'warning', 'partial'} or (dry_run and status == 'blocked')
            await self._send_task_report(
                report_data={
                    'name': '商品期货官方交易日历回填报告',
                    'content': _format_futures_market_data_scheduler_report(result),
                    'status': 'success' if success else 'error',
                    'tasks_completed': 1 if success else 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {
                            'task_name': 'futures_official_calendar_backfill',
                            'status': status,
                        }
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货官方交易日历回填',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures official calendar backfill failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '商品期货官方交易日历回填报告',
                    'content': _format_futures_market_data_scheduler_report({
                        'status': 'error',
                        'domain': 'futures_official_trading_calendar_backfill',
                        'reason': str(e),
                    }),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'futures_official_calendar_backfill', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货官方交易日历回填',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('futures_official_calendar_backfill')


    async def futures_master_governance(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        max_days: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货主数据治理任务；按交易所执行官方日行情合约发现。"""
        self._active_tasks.add('futures_master_governance')
        try:
            result = await _domain_task_target("futures_orchestration_service", "run_futures_master_governance")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'warning'} or (dry_run and status == 'blocked')
            await self._send_task_report(
                report_data={
                    'name': '商品期货主数据治理报告',
                    'content': _format_futures_market_data_scheduler_report(result),
                    'status': 'success' if success else 'error',
                    'tasks_completed': 1 if success else 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {
                            'task_name': 'futures_master_governance',
                            'status': status,
                        }
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货主数据治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures master governance failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '商品期货主数据治理报告',
                    'content': _format_futures_market_data_scheduler_report({
                        'status': 'error',
                        'domain': 'futures_master_governance',
                        'reason': str(e),
                        'counts': {},
                    }),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'futures_master_governance', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货主数据治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('futures_master_governance')


    async def futures_master_discovery_governance(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        max_days: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货主数据发现治理任务；按交易所 adapter 发现未知品种。"""
        self._active_tasks.add('futures_master_discovery_governance')
        try:
            result = await _domain_task_target("futures_orchestration_service", "run_futures_master_discovery_governance")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'warning'} or (dry_run and status == 'blocked')
            await self._send_task_report(
                report_data={
                    'name': '商品期货主数据发现治理报告',
                    'content': _format_futures_market_data_scheduler_report(result),
                    'status': 'success' if success else 'error',
                    'tasks_completed': 1 if success else 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {
                            'task_name': 'futures_master_discovery_governance',
                            'status': status,
                        }
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货主数据发现治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures master discovery governance failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '商品期货主数据发现治理报告',
                    'content': _format_futures_market_data_scheduler_report({
                        'status': 'error',
                        'domain': 'futures_master_discovery_governance',
                        'reason': str(e),
                        'counts': {},
                    }),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'futures_master_discovery_governance', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货主数据发现治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('futures_master_discovery_governance')


    async def futures_cycle_diagnostics_refresh(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货周期诊断刷新任务。"""
        self._active_tasks.add('futures_cycle_diagnostics_refresh')
        try:
            result = await _domain_task_target("futures_orchestration_service", "refresh_futures_cycle_diagnostics")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
            )
            success = result.get('status') == 'success'
            await self._send_task_report(
                report_data={
                    'name': '商品期货周期诊断刷新报告',
                    'status': 'success' if success else result.get('status', 'failed'),
                    'tasks_completed': result.get('series_count', 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'diagnostics_written', 'status': str(result.get('diagnostics_written', 0))}
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货周期诊断刷新',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures diagnostics refresh failed: {e}")
            return False
        finally:
            self._active_tasks.discard('futures_cycle_diagnostics_refresh')


    async def futures_spread_recompute(
        self,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """商品期货价差重算任务。"""
        self._active_tasks.add('futures_spread_recompute')
        try:
            result = await _domain_task_target("futures_orchestration_service", "recompute_futures_spreads")()
            success = result.get('status') == 'success'
            await self._send_task_report(
                report_data={
                    'name': '商品期货价差重算报告',
                    'status': 'success' if success else result.get('status', 'failed'),
                    'tasks_completed': len(result.get('spreads') or []),
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {
                            'task_name': item.get('spread_id', 'unknown'),
                            'status': f"values={item.get('values_written', 0)}",
                        }
                        for item in (result.get('spreads') or [])
                    ],
                },
                report_type='maintenance_report',
                task_name='商品期货价差重算',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Futures spread recompute failed: {e}")
            return False
        finally:
            self._active_tasks.discard('futures_spread_recompute')
