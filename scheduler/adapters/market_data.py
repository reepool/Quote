"""Domain adapter mixin for FX, risk-free rate, and special commodity market data."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from scheduler.adapters.base import (
    _domain_task_target,
    get_data_manager,
    get_scheduler_logger,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import (
    _format_fx_market_data_scheduler_report,
    _format_macro_prosperity_sync_report,
    _format_risk_free_rate_sync_report,
    _format_special_commodity_scheduler_report,
)
from utils import worker_context
from utils.date_utils import get_shanghai_time


def _resolve_special_commodity_sync_window(
    start_date: Optional[str],
    end_date: Optional[str],
    *,
    lookback_days: int,
    as_of_date: Optional[date] = None,
) -> tuple[str, str]:
    """Resolve an explicit or rolling calendar-day window for scheduled sync."""
    if bool(start_date) != bool(end_date):
        raise ValueError("special commodity sync requires both start_date and end_date")
    if start_date and end_date:
        return str(start_date)[:10], str(end_date)[:10]
    days = max(1, int(lookback_days))
    resolved_end = as_of_date or get_shanghai_time().date()
    resolved_start = resolved_end - timedelta(days=days - 1)
    return resolved_start.isoformat(), resolved_end.isoformat()


def _resolve_special_commodity_task_window(
    start_date: Optional[str],
    end_date: Optional[str],
    *,
    lookback_days: int,
    window_mode: str,
    as_of_date: Optional[date] = None,
) -> tuple[Optional[str], Optional[str]]:
    """Resolve rolling windows or leave latest-snapshot sources unbounded."""
    normalized_mode = str(window_mode or "rolling").strip().lower()
    if normalized_mode == "rolling":
        return _resolve_special_commodity_sync_window(
            start_date,
            end_date,
            lookback_days=lookback_days,
            as_of_date=as_of_date,
        )
    if normalized_mode == "provider_latest":
        if bool(start_date) != bool(end_date):
            raise ValueError(
                "special commodity provider_latest sync requires both start_date and end_date"
            )
        if start_date and end_date:
            return str(start_date)[:10], str(end_date)[:10]
        return None, None
    raise ValueError(f"unsupported special commodity window_mode: {window_mode}")


def _resolve_special_commodity_monthly_sync_window(
    start_date: Optional[str],
    end_date: Optional[str],
    *,
    lookback_months: int,
    as_of_date: Optional[date] = None,
) -> tuple[str, str]:
    """Resolve a bounded month-aligned window for scheduled monthly sources."""
    if bool(start_date) != bool(end_date):
        raise ValueError("special commodity monthly sync requires both start_date and end_date")
    if start_date and end_date:
        return str(start_date)[:10], str(end_date)[:10]

    months = max(1, int(lookback_months))
    resolved_end = as_of_date or get_shanghai_time().date()
    month_index = resolved_end.year * 12 + resolved_end.month - months
    start_year, start_month_zero_based = divmod(month_index, 12)
    resolved_start = date(start_year, start_month_zero_based + 1, 1)
    return resolved_start.isoformat(), resolved_end.isoformat()


def _special_commodity_scope_run_due(
    scope_run: Dict[str, Any], *, as_of_date: Optional[date] = None
) -> bool:
    """Return whether a configured scope profile is due on this scheduler run."""
    if scope_run.get("enabled") is False:
        return False
    resolved = as_of_date or get_shanghai_time().date()
    days = [int(value) for value in scope_run.get("run_days_of_month", [])]
    return not days or resolved.day in days


def _resolve_special_commodity_scope_run_window(
    scope_run: Dict[str, Any], *, as_of_date: Optional[date] = None
) -> tuple[Optional[str], Optional[str]]:
    """Resolve one industrial scope's provider-specific observation window."""
    mode = str(scope_run.get("window_mode") or "rolling").strip().lower()
    if mode == "monthly":
        return _resolve_special_commodity_monthly_sync_window(
            None,
            None,
            lookback_months=max(1, int(scope_run.get("lookback_months") or 4)),
            as_of_date=as_of_date,
        )
    return _resolve_special_commodity_task_window(
        None,
        None,
        lookback_days=max(1, int(scope_run.get("lookback_days") or 10)),
        window_mode=mode,
        as_of_date=as_of_date,
    )


def _aggregate_special_commodity_scope_results(
    results: List[Dict[str, Any]], skipped_scopes: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Aggregate independently governed scopes into one operator-facing task result."""
    severity = {
        "success": 0,
        "skipped": 0,
        "disabled": 0,
        "warning": 1,
        "partial": 1,
        "blocked": 2,
        "error": 3,
        "failed": 3,
    }
    statuses = [str(item.get("status") or "error") for item in results]
    status = max(statuses, key=lambda value: severity.get(value, 3)) if statuses else "skipped"
    aggregate: Dict[str, Any] = {
        "status": status,
        "dry_run": any(bool(item.get("dry_run")) for item in results),
        "run_ids": [item.get("run_id") for item in results if item.get("run_id") is not None],
        "venues": sorted({venue for item in results for venue in item.get("venues", [])}),
        "target_series": sum(int(item.get("target_series", 0) or 0) for item in results),
        "fetched_rows": sum(int(item.get("fetched_rows", 0) or 0) for item in results),
        "inserted": sum(int(item.get("inserted", 0) or 0) for item in results),
        "changed": sum(int(item.get("changed", 0) or 0) for item in results),
        "unchanged": sum(int(item.get("unchanged", 0) or 0) for item in results),
        "would_write": sum(int(item.get("would_write", 0) or 0) for item in results),
        "master_governance_records": sum(
            int(item.get("master_governance_records", 0) or 0) for item in results
        ),
        "source_date_count": sum(
            int(item.get("source_date_count", 0) or 0) for item in results
        ),
        "master_data_governance": (
            "success" if results and all(item.get("master_data_governance") == "success" for item in results)
            else status
        ),
        "date_governance": (
            "success" if results and all(item.get("date_governance") == "success" for item in results)
            else status
        ),
        "per_source": {},
        "warnings": [],
        "blockers": [],
        "scope_results": [],
        "skipped_scopes": skipped_scopes,
    }
    for item in results:
        scope_id = item.get("scope_id")
        for source_id, source_result in (item.get("per_source") or {}).items():
            aggregate["per_source"][f"{scope_id}:{source_id}"] = source_result
        aggregate["warnings"].extend(
            [{**warning, "scope_id": scope_id} for warning in item.get("warnings", [])]
        )
        aggregate["blockers"].extend(
            [{**blocker, "scope_id": scope_id} for blocker in item.get("blockers", [])]
        )
        aggregate["scope_results"].append(
            {
                "scope_id": scope_id,
                "status": item.get("status"),
                "run_id": item.get("run_id"),
                "fetched_rows": item.get("fetched_rows", 0),
                "inserted": item.get("inserted", 0),
                "changed": item.get("changed", 0),
                "unchanged": item.get("unchanged", 0),
            }
        )
    return aggregate


class MarketDataAdapterMixin:
    """Thin scheduler adapter methods for FX, rates, and special commodities."""


    async def fx_master_sync(self, job_config: Optional[JobConfig] = None) -> bool:
        """外汇主数据治理任务。"""
        self._active_tasks.add('fx_master_sync')
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_fx_master_sync")()
            success = result.get("status") == "success"
            await self._send_task_report(
                report_data={
                    'name': '外汇主数据治理报告',
                    'content': _format_fx_market_data_scheduler_report(result),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': sum((result.get("counts") or {}).values()),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_master_sync', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='外汇主数据治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] FX master sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '外汇主数据治理报告',
                    'content': _format_fx_market_data_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_master_sync', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='外汇主数据治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('fx_master_sync')


    async def fx_calendar_governance(
        self,
        source_profiles: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """外汇发布日历治理任务。"""
        self._active_tasks.add('fx_calendar_governance')
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_fx_calendar_governance")(
                source_profiles=source_profiles,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            success = result.get("status") == "success"
            await self._send_task_report(
                report_data={
                    'name': '外汇发布日历治理报告',
                    'content': _format_fx_market_data_scheduler_report(result),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': int(result.get("rows") or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_calendar_governance', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='外汇发布日历治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] FX calendar governance failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '外汇发布日历治理报告',
                    'content': _format_fx_market_data_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_calendar_governance', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='外汇发布日历治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('fx_calendar_governance')


    async def fx_rate_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """外汇汇率日更任务。"""
        self._active_tasks.add('fx_rate_sync')
        try:
            await worker_context.yield_checkpoint(phase="fx_rate_sync_start", completed=0, total=1)
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_fx_rate_sync")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                series_ids=series_ids,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            success = result.get("status") == "success"
            await worker_context.yield_checkpoint(phase="fx_rate_sync_done", completed=1, total=1)
            await self._send_task_report(
                report_data={
                    'name': '外汇汇率数据维护报告',
                    'content': _format_fx_market_data_scheduler_report(result),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': len((result.get("scope_selection") or {}).get("series_ids") or []),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_rate_sync', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='外汇汇率数据维护',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] FX rate sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '外汇汇率数据维护报告',
                    'content': _format_fx_market_data_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_rate_sync', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='外汇汇率数据维护',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('fx_rate_sync')


    async def risk_free_rate_sync(
        self,
        data_as_of: Optional[str] = None,
        include_multi_tenor: bool = False,
        lookback_days: int = 30,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """无风险利率序列（及可选多期限国债/AAA信用曲线）日更任务 (REQ-13 / Wave 2)。

        采集失败降级为空写入, 不抛出; 只写 risk_free_rate_* 表, 消费端只读。
        """
        self._active_tasks.add('risk_free_rate_sync')
        try:
            await worker_context.yield_checkpoint(phase="risk_free_rate_sync_start", completed=0, total=1)
            target = _domain_task_target("industry_orchestration_service", "sync_risk_free_rate")
            if include_multi_tenor:
                result = await target(
                    data_as_of=data_as_of,
                    include_multi_tenor=True,
                    lookback_days=lookback_days,
                )
            else:
                result = await target(data_as_of=data_as_of)
            success = result.get("status") in ("ok", "empty")
            await worker_context.yield_checkpoint(phase="risk_free_rate_sync_done", completed=1, total=1)
            get_scheduler_logger().info(f"[Scheduler] risk_free_rate_sync: {result}")
            await self._send_task_report(
                report_data={
                    'name': '无风险利率序列同步报告',
                    'status': 'success' if success else 'error',
                    'content': _format_risk_free_rate_sync_report(result),
                },
                report_type='maintenance_report',
                task_name='无风险利率序列同步',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] risk_free_rate_sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '无风险利率序列同步报告',
                    'status': 'error',
                    'content': _format_risk_free_rate_sync_report(
                        {'status': 'error', 'reason': str(e)}
                    ),
                },
                report_type='maintenance_report',
                task_name='无风险利率序列同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('risk_free_rate_sync')


    async def macro_prosperity_sync(
        self,
        data_as_of: Optional[str] = None,
        series_ids: Optional[List[str]] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """宏观景气度 PIT 序列周更任务 (Wave 2, 写入 interests.db)。"""
        self._active_tasks.add('macro_prosperity_sync')
        try:
            await worker_context.yield_checkpoint(phase="macro_prosperity_sync_start", completed=0, total=1)
            target = _domain_task_target("industry_orchestration_service", "sync_macro_prosperity")
            result = await target(data_as_of=data_as_of, series_ids=series_ids)
            success = result.get("status") in ("ok", "empty", "partial")
            await worker_context.yield_checkpoint(phase="macro_prosperity_sync_done", completed=1, total=1)
            get_scheduler_logger().info(f"[Scheduler] macro_prosperity_sync: {result}")
            await self._send_task_report(
                report_data={
                    'name': '宏观景气度 PIT 序列同步报告',
                    'status': 'success' if result.get("status") in ("ok", "empty") else ('warning' if result.get("status") == "partial" else 'error'),
                    'content': _format_macro_prosperity_sync_report(result),
                },
                report_type='maintenance_report',
                task_name='宏观景气度 PIT 序列同步',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] macro_prosperity_sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '宏观景气度 PIT 序列同步报告',
                    'status': 'error',
                    'content': _format_macro_prosperity_sync_report(
                        {'status': 'error', 'reason': str(e)}
                    ),
                },
                report_type='maintenance_report',
                task_name='宏观景气度 PIT 序列同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('macro_prosperity_sync')


    async def fx_rate_backfill(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """外汇汇率历史回补任务，要求显式日期范围。"""
        if not start_date or not end_date:
            raise ValueError("fx_rate_backfill requires start_date and end_date")
        return await self.fx_rate_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            series_ids=series_ids,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
            job_config=job_config,
        )


    async def fx_derivation_sync(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """外汇派生汇率同步任务。"""
        self._active_tasks.add('fx_derivation_sync')
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_fx_derivation_sync")(
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            success = result.get("status") in {"success", "partial"}
            await self._send_task_report(
                report_data={
                    'name': '外汇派生汇率维护报告',
                    'content': _format_fx_market_data_scheduler_report(result),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': int((result.get("totals") or {}).get("inserted", 0)),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_derivation_sync', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='外汇派生汇率维护',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] FX derivation sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '外汇派生汇率维护报告',
                    'content': _format_fx_market_data_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_derivation_sync', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='外汇派生汇率维护',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('fx_derivation_sync')


    async def fx_quality_check(
        self,
        as_of_date: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """外汇数据质量检查任务。"""
        self._active_tasks.add('fx_quality_check')
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_fx_quality_check")(as_of_date=as_of_date)
            success = result.get("status") in {"success", "warning"}
            await self._send_task_report(
                report_data={
                    'name': '外汇数据质量检查报告',
                    'content': _format_fx_market_data_scheduler_report(result.get("readiness") or result),
                    'status': result.get("status", "success") if success else result.get("status", "error"),
                    'tasks_completed': int(result.get("issues_recorded") or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_quality_check', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='外汇数据质量检查',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] FX quality check failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '外汇数据质量检查报告',
                    'content': _format_fx_market_data_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'fx_quality_check', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='外汇数据质量检查',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('fx_quality_check')


    async def _run_special_commodity_observation_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_days: int = 10,
        window_mode: str = 'rolling',
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
        _task_id: Optional[str] = None,
        _task_name: Optional[str] = None,
    ) -> bool:
        """Run one governed special-commodity observation task."""
        if not _task_id or not _task_name:
            raise ValueError('special commodity task identity is required')
        self._active_tasks.add(_task_id)
        try:
            start_date, end_date = _resolve_special_commodity_task_window(
                start_date,
                end_date,
                lookback_days=lookback_days,
                window_mode=window_mode,
            )
            get_scheduler_logger().info(
                "[Scheduler] Starting special commodity task: task_id=%s task_name=%s scope_id=%s scope_ids=%s start=%s end=%s lookback_days=%s window_mode=%s dry_run=%s",
                _task_id,
                _task_name,
                scope_id,
                scope_ids,
                start_date,
                end_date,
                lookback_days,
                window_mode,
                dry_run,
            )
            await worker_context.yield_checkpoint(phase=f"{_task_id}_start", completed=0, total=1)
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_price_sync")(
                scope_id=scope_id,
                scope_ids=scope_ids,
                venues=venues,
                categories=categories,
                commodity_ids=commodity_ids,
                series_ids=series_ids,
                frequencies=frequencies,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            await worker_context.yield_checkpoint(phase=f"{_task_id}_done", completed=1, total=1)
            success = result.get("status") == "success"
            await self._send_task_report(
                report_data={
                    'name': f'{_task_name}报告',
                    'content': _format_special_commodity_scheduler_report(
                        result, title=_task_name
                    ),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': int(result.get("target_series", 0) or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': _task_id, 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name=_task_name,
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().exception(
                "[Scheduler] Special commodity task failed: task_id=%s task_name=%s",
                _task_id,
                _task_name,
            )
            await self._send_task_report(
                report_data={
                    'name': f'{_task_name}报告',
                    'content': _format_special_commodity_scheduler_report(
                        {'status': 'error', 'reason': str(e)}, title=_task_name
                    ),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': _task_id, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name=_task_name,
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(_task_id)


    async def special_commodity_overseas_daily_price_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_days: int = 10,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """同步海外特殊商品日频价格。"""
        return await self._run_special_commodity_observation_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies or ['daily'],
            start_date=start_date,
            end_date=end_date,
            lookback_days=lookback_days,
            dry_run=dry_run,
            job_config=job_config,
            _task_id='special_commodity_overseas_daily_price_sync',
            _task_name='海外特殊商品日频价格同步',
        )


    async def special_commodity_domestic_spot_price_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_days: int = 10,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """国内特殊商品现货与价格基准同步，共用治理与持久化链路。"""
        return await self._run_special_commodity_observation_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies,
            start_date=start_date,
            end_date=end_date,
            lookback_days=lookback_days,
            dry_run=dry_run,
            job_config=job_config,
            _task_id='special_commodity_domestic_spot_price_sync',
            _task_name='国内特殊商品现货价格与基准同步',
        )


    async def special_commodity_industrial_indicator_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_days: int = 10,
        window_mode: str = 'provider_latest',
        scope_runs: Optional[List[Dict[str, Any]]] = None,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Aggregate independently scheduled industrial-indicator scopes."""
        task_id = 'special_commodity_industrial_indicator_sync'
        task_name = '大宗商品非价格产业指标聚合同步'
        self._active_tasks.add(task_id)
        try:
            explicit_selection = any(
                (
                    scope_id,
                    scope_ids,
                    venues,
                    categories,
                    commodity_ids,
                    series_ids,
                    frequencies,
                    start_date,
                    end_date,
                )
            )
            if scope_runs and not explicit_selection:
                as_of_date = get_shanghai_time().date()
                results: List[Dict[str, Any]] = []
                skipped_scopes: List[Dict[str, Any]] = []
                for scope_idx, scope_run in enumerate(scope_runs):
                    configured_scope = str(scope_run.get('scope_id') or '').strip()
                    await worker_context.yield_checkpoint(
                        phase="special_commodity_industrial_scope",
                        completed=scope_idx,
                        total=len(scope_runs),
                    )
                    if not configured_scope:
                        raise ValueError('industrial indicator scope_run requires scope_id')
                    if not _special_commodity_scope_run_due(
                        scope_run, as_of_date=as_of_date
                    ):
                        skip_reason = (
                            'disabled'
                            if scope_run.get('enabled') is False
                            else 'not_due'
                        )
                        skipped_scopes.append(
                            {
                                'scope_id': configured_scope,
                                'reason': skip_reason,
                                'run_days_of_month': scope_run.get('run_days_of_month', []),
                            }
                        )
                        get_scheduler_logger().info(
                            "[Scheduler] Industrial indicator scope skipped: scope_id=%s reason=%s as_of=%s",
                            configured_scope,
                            skip_reason,
                            as_of_date,
                        )
                        continue
                    scope_start, scope_end = _resolve_special_commodity_scope_run_window(
                        scope_run, as_of_date=as_of_date
                    )
                    get_scheduler_logger().info(
                        "[Scheduler] Industrial indicator scope start: scope_id=%s window_mode=%s start=%s end=%s dry_run=%s",
                        configured_scope,
                        scope_run.get('window_mode'),
                        scope_start,
                        scope_end,
                        dry_run,
                    )
                    try:
                        result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_price_sync")(
                            scope_id=configured_scope,
                            start_date=scope_start,
                            end_date=scope_end,
                            dry_run=dry_run,
                        )
                    except Exception as exc:
                        get_scheduler_logger().exception(
                            "[Scheduler] Industrial indicator scope failed: scope_id=%s",
                            configured_scope,
                        )
                        result = {
                            'status': 'error',
                            'dry_run': dry_run,
                            'target_series': 0,
                            'fetched_rows': 0,
                            'inserted': 0,
                            'changed': 0,
                            'unchanged': 0,
                            'would_write': 0,
                            'master_data_governance': 'error',
                            'date_governance': 'error',
                            'warnings': [],
                            'blockers': [
                                {
                                    'reason': 'industrial_scope_sync_failed',
                                    'error': str(exc),
                                }
                            ],
                            'per_source': {},
                        }
                    result['scope_id'] = configured_scope
                    results.append(result)
                combined = _aggregate_special_commodity_scope_results(
                    results, skipped_scopes
                )
            else:
                resolved_start, resolved_end = _resolve_special_commodity_task_window(
                    start_date,
                    end_date,
                    lookback_days=lookback_days,
                    window_mode=window_mode,
                )
                combined = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_price_sync")(
                    scope_id=scope_id,
                    scope_ids=scope_ids,
                    venues=venues,
                    categories=categories,
                    commodity_ids=commodity_ids,
                    series_ids=series_ids,
                    frequencies=frequencies,
                    start_date=resolved_start,
                    end_date=resolved_end,
                    dry_run=dry_run,
                )
                combined['scope_id'] = scope_id
            success = combined.get('status') in {'success', 'skipped'}
            await self._send_task_report(
                report_data={
                    'name': '大宗商品非价格产业指标聚合同步报告',
                    'content': _format_special_commodity_scheduler_report(
                        combined, title=task_name
                    ),
                    'status': 'success' if success else combined.get('status', 'error'),
                    'tasks_completed': int(combined.get('target_series', 0) or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': task_id, 'status': combined.get('status')}
                    ],
                },
                report_type='maintenance_report',
                task_name=task_name,
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(
                "[Scheduler] Industrial indicator sync failed: %s", e
            )
            await self._send_task_report(
                report_data={
                    'name': '大宗商品非价格产业指标聚合同步报告',
                    'content': _format_special_commodity_scheduler_report(
                        {'status': 'error', 'reason': str(e)}, title=task_name
                    ),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': task_id, 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name=task_name,
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_id)


    async def special_commodity_observation_backfill(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """特殊商品价格和产业指标历史观测回补，要求显式日期范围。"""
        if not start_date or not end_date:
            raise ValueError(
                "special_commodity_observation_backfill requires start_date and end_date"
            )
        return await self._run_special_commodity_observation_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
            job_config=job_config,
            _task_id='special_commodity_observation_backfill',
            _task_name='特殊商品价格与产业指标历史回补',
        )


    async def special_commodity_international_monthly_price_sync(
        self,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_months: int = 6,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Monthly special-commodity sync using the shared governance-first path."""
        start_date, end_date = _resolve_special_commodity_monthly_sync_window(
            start_date,
            end_date,
            lookback_months=lookback_months,
        )
        get_scheduler_logger().info(
            "[Scheduler] Starting monthly special commodity sync: scope_id=%s scope_ids=%s "
            "start=%s end=%s lookback_months=%s dry_run=%s",
            scope_id,
            scope_ids,
            start_date,
            end_date,
            lookback_months,
            dry_run,
        )
        return await self._run_special_commodity_observation_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies or ["monthly"],
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
            job_config=job_config,
            _task_id='special_commodity_international_monthly_price_sync',
            _task_name='国际特殊商品月度价格基准同步',
        )


    async def special_commodity_calendar_governance(
        self,
        scope_id: Optional[str] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """特殊商品观测/发布日历治理任务。"""
        self._active_tasks.add('special_commodity_calendar_governance')
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_calendar_governance")(
                scope_id=scope_id,
                series_ids=series_ids,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            success = result.get("status") == "success"
            await self._send_task_report(
                report_data={
                    'name': '特殊商品发布日历治理报告',
                    'content': _format_special_commodity_scheduler_report(result),
                    'status': 'success' if success else result.get("status", "error"),
                    'tasks_completed': int(result.get("target_series", 0) or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'special_commodity_calendar_governance', 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='特殊商品发布日历治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Special commodity calendar governance failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '特殊商品发布日历治理报告',
                    'content': _format_special_commodity_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': 'special_commodity_calendar_governance', 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='特殊商品发布日历治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('special_commodity_calendar_governance')


    async def special_commodity_policy_governance_sync(
        self,
        adapter_id: str = "ndrc",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """特殊商品官方政策目录发现与候选治理任务。"""
        task_id = 'special_commodity_policy_governance_sync'
        self._active_tasks.add(task_id)
        try:
            await worker_context.yield_checkpoint(phase="special_commodity_policy_start", completed=0, total=1)
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_policy_discovery")(
                adapter_id=adapter_id,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
            await worker_context.yield_checkpoint(phase="special_commodity_policy_done", completed=1, total=1)
            success = result.get("status") in {"success", "warning"}
            await self._send_task_report(
                report_data={
                    'name': '特殊商品政策目录发现与事件治理报告',
                    'content': _format_special_commodity_scheduler_report(result),
                    'status': result.get("status", "error"),
                    'tasks_completed': int(result.get("documents", 0) or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_id, 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='特殊商品政策目录发现与事件治理',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error("[Scheduler] Special commodity policy discovery failed: %s", e)
            await self._send_task_report(
                report_data={
                    'name': '特殊商品政策目录发现与事件治理报告',
                    'content': _format_special_commodity_scheduler_report({'status': 'error', 'reason': str(e)}),
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_id, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='特殊商品政策目录发现与事件治理',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_id)


    async def special_commodity_policy_candidate_review(
        self,
        candidate_ref: str,
        decision: str,
        reviewer: str = "telegram_operator",
        notes: str = "",
        promote: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """人工审核政策候选；正式事件仍由独立治理任务提升。"""
        task_id = "special_commodity_policy_candidate_review"
        self._active_tasks.add(task_id)
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "review_special_commodity_policy_candidate")(
                candidate_ref=candidate_ref,
                decision=decision,
                reviewer=reviewer,
                notes=notes,
                promote=promote,
            )
            success = result.get("status") == "success"
            await self._send_task_report(
                report_data={
                    "name": "特殊商品政策候选审核报告",
                    "content": _format_special_commodity_scheduler_report(result),
                    "status": result.get("status", "error"),
                    "tasks_completed": 1 if success else 0,
                    "duration": "N/A",
                    "maintenance_tasks": [{"task_name": task_id, "status": result.get("status")}],
                },
                report_type="maintenance_report",
                task_name="特殊商品政策候选审核",
                job_config=job_config,
            )
            return success
        except Exception as exc:
            get_scheduler_logger().error("[Scheduler] Special commodity policy candidate review failed: %s", exc)
            return False
        finally:
            self._active_tasks.discard(task_id)


    async def special_commodity_series_catalog_sync(
        self,
        dry_run: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """特殊商品扩品候选目录同步任务。"""
        task_id = 'special_commodity_series_catalog_sync'
        self._active_tasks.add(task_id)
        try:
            result = await _domain_task_target("fx_and_commodity_orchestration_service", "run_special_commodity_series_catalog_sync")(dry_run=dry_run)
            success = result.get("status") in {"success", "warning"}
            await self._send_task_report(
                report_data={
                    'name': '特殊商品扩品候选目录报告',
                    'content': _format_special_commodity_scheduler_report(result),
                    'status': result.get("status", "error"),
                    'tasks_completed': int(result.get("candidates", 0) or 0),
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_id, 'status': result.get("status")}],
                },
                report_type='maintenance_report',
                task_name='特殊商品扩品候选目录',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error("[Scheduler] Special commodity series catalog sync failed: %s", e)
            return False
        finally:
            self._active_tasks.discard(task_id)
