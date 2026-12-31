"""Domain adapter mixin for financial summary, statements, L1 import, and shareholders."""

from __future__ import annotations

from datetime import datetime
from typing import List, Optional

from scheduler.adapters.base import (
    _domain_task_target,
    get_data_manager,
    get_scheduler_logger,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import _attach_instrument_master_governance_report
from scheduler.report_formatters_research import (
    _format_financial_l1_import_scheduler_report,
    _format_shareholder_incremental_scheduler_report,
    _format_shareholder_shadow_scheduler_report,
)


class FinancialsAdapterMixin:
    """Thin scheduler adapter methods for financial and shareholder sync jobs."""


    async def financial_summary_shadow_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 financial summary 影子同步任务。"""
        self._active_tasks.add('financial_summary_shadow_sync')
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial summary shadow sync...")

            result = await _domain_task_target("financial_orchestration_service", "run_financial_summary_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
            )

            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}

            report_data = {
                'name': '财务摘要影子同步报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"({exchange_result.get('source') or 'no-source'})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务摘要影子同步',
                job_config=job_config,
            )

            return success

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial summary shadow sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务摘要影子同步报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'financial_summary_shadow_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='财务摘要影子同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('financial_summary_shadow_sync')


    async def shareholder_shadow_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        write_policy: str = "refresh_all",
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 shareholders 影子同步任务。"""
        self._active_tasks.add('shareholder_shadow_sync')
        try:
            get_scheduler_logger().info("[Scheduler] Starting shareholder shadow sync...")

            result = await _domain_task_target("financial_orchestration_service", "run_shareholder_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
                write_policy=write_policy,
            )
            try:
                readiness = await _domain_task_target("financial_read_service", "get_research_shareholder_readiness")()
            except Exception as readiness_error:
                get_scheduler_logger().warning(
                    "[Scheduler] Failed to load shareholder readiness for report: %s",
                    readiness_error,
                )
                readiness = None

            status = result.get('status', 'failed')
            success = status == 'success'

            report_data = {
                'name': '股东摘要影子同步报告',
                'status': status if status in {'success', 'degraded'} else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'content': _format_shareholder_shadow_scheduler_report(
                    result,
                    readiness,
                ),
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"({exchange_result.get('source') or 'no-source'})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='股东摘要影子同步',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Shareholder shadow sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '股东摘要影子同步报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'shareholder_shadow_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='股东摘要影子同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('shareholder_shadow_sync')


    async def shareholder_reconciliation_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        write_policy: str = "changed_only",
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 shareholders 周期复核与补足任务。"""
        self._active_tasks.add('shareholder_reconciliation_sync')
        try:
            get_scheduler_logger().info("[Scheduler] Starting shareholder reconciliation sync...")

            result = await _domain_task_target("financial_orchestration_service", "run_shareholder_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
                write_policy=write_policy,
            )
            try:
                readiness = await _domain_task_target("financial_read_service", "get_research_shareholder_readiness")()
            except Exception as readiness_error:
                get_scheduler_logger().warning(
                    "[Scheduler] Failed to load shareholder readiness for reconciliation report: %s",
                    readiness_error,
                )
                readiness = None

            status = result.get('status', 'failed')
            success = status == 'success'

            report_data = {
                'name': '股东摘要周期复核与补足报告',
                'status': status if status in {'success', 'degraded'} else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'content': _format_shareholder_shadow_scheduler_report(
                    result,
                    readiness,
                ),
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"({exchange_result.get('source') or 'no-source'}, "
                            f"write_policy={result.get('write_policy', write_policy)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='股东摘要周期复核与补足',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Shareholder reconciliation sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '股东摘要周期复核与补足报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'shareholder_reconciliation_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='股东摘要周期复核与补足',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('shareholder_reconciliation_sync')


    async def shareholder_incremental_sync(
        self,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages_per_market: Optional[int] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 shareholders 每日增量/变更检查任务。"""
        self._active_tasks.add('shareholder_incremental_sync')
        try:
            get_scheduler_logger().info("[Scheduler] Starting shareholder incremental sync...")

            result = await _domain_task_target("financial_orchestration_service", "run_shareholder_incremental_sync")(
                exchanges=exchanges,
                lookback_days=lookback_days,
                overlap_days=overlap_days,
                page_size=page_size,
                max_pages_per_market=max_pages_per_market,
                max_candidates=max_candidates,
                pending_recheck_days=pending_recheck_days,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
                dry_run=dry_run,
            )
            try:
                readiness = await _domain_task_target("financial_read_service", "get_research_shareholder_readiness")()
            except Exception as readiness_error:
                get_scheduler_logger().warning(
                    "[Scheduler] Failed to load shareholder readiness for incremental report: %s",
                    readiness_error,
                )
                readiness = None

            status = result.get('status', 'failed')
            success = status == 'success'

            report_data = {
                'name': '股东摘要每日增量检查报告',
                'status': 'warning' if status == 'degraded' else ('success' if success else 'error'),
                'tasks_completed': result.get('changed_instruments', 0),
                'duration': 'N/A',
                'content': _format_shareholder_incremental_scheduler_report(
                    result,
                    readiness,
                ),
                'maintenance_tasks': [
                    {
                        'task_name': 'shareholder_incremental_sync',
                        'status': (
                            f"{status} "
                            f"(candidates={result.get('candidate_instruments', 0)}, "
                            f"written={result.get('snapshots_written', 0)})"
                        ),
                    }
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='股东摘要每日增量检查',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Shareholder incremental sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '股东摘要每日增量检查报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'shareholder_incremental_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='股东摘要每日增量检查',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('shareholder_incremental_sync')


    async def financial_statements_shadow_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 financial statements 影子同步任务。"""
        self._active_tasks.add('financial_statements_shadow_sync')
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial statements shadow sync...")

            result = await _domain_task_target("financial_orchestration_service", "run_financial_statements_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
            )

            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}

            report_data = {
                'name': '财务报表影子同步报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"({exchange_result.get('source') or 'no-source'})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务报表影子同步',
                job_config=job_config,
            )

            return success

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial statements shadow sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务报表影子同步报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'financial_statements_shadow_sync', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='财务报表影子同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('financial_statements_shadow_sync')


    async def financial_statements_catchup_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        sync_mode: str = "catchup",
        force_full: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 financial statements 日度增量 catch-up 任务。"""
        task_name = 'financial_statements_catchup_sync'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial statements catch-up sync...")
            result = await _domain_task_target("financial_orchestration_service", "run_financial_statements_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
                sync_mode=sync_mode,
                force_full=force_full,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            report_data = {
                'name': '财务报表日度增量同步报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"(rows={exchange_result.get('rows_written', 0)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务报表日度增量同步',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial statements catch-up failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务报表日度增量同步报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='财务报表日度增量同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def financial_statements_reconciliation_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        sync_mode: str = "catchup",
        force_full: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 financial statements 周度对账与修复任务。"""
        task_name = 'financial_statements_reconciliation_sync'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial statements reconciliation sync...")
            result = await _domain_task_target("financial_orchestration_service", "run_financial_statements_shadow_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                budget_mode=budget_mode,
                allow_paid_proxy=allow_paid_proxy,
                sync_mode=sync_mode,
                force_full=force_full,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            report_data = {
                'name': '财务报表周度对账修复报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"(rows={exchange_result.get('rows_written', 0)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务报表周度对账修复',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(
                f"[Scheduler] Financial statements reconciliation failed: {e}"
            )
            await self._send_task_report(
                report_data={
                    'name': '财务报表周度对账修复报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='财务报表周度对账修复',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def financial_l1_full_import(
        self,
        exchanges: Optional[List[str]] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        db_path: Optional[str] = None,
        log_dir: Optional[str] = None,
        limit_per_exchange: Optional[int] = None,
        batch_size: int = 20,
        resume: bool = False,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        financial_disclosure_events_path: Optional[str] = None,
        manifest_only: bool = False,
        start_batch: Optional[int] = None,
        end_batch: Optional[int] = None,
        max_batches: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """财务 L1 本地核心层全量/补处理手工任务。"""
        task_name = 'financial_l1_full_import'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial L1 full import...")
            result = await _domain_task_target("financial_orchestration_service", "run_financial_l1_full_import")(
                exchanges=exchanges,
                report_periods=report_periods,
                period_window=period_window,
                rolling_quarters=rolling_quarters,
                baseline_report_period=baseline_report_period,
                latest_report_period=latest_report_period,
                db_path=db_path,
                log_dir=log_dir,
                limit_per_exchange=limit_per_exchange,
                batch_size=batch_size,
                resume=resume,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
                financial_disclosure_events_path=financial_disclosure_events_path,
                manifest_only=manifest_only,
                start_batch=start_batch,
                end_batch=end_batch,
                max_batches=max_batches,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'success_with_review', 'manifest_ready'}
            report_data = {
                'name': '财务 L1 本地核心层全量导入报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('completed_batch_count', 0),
                'duration': f"{result.get('elapsed_seconds', 0)}s",
                'content': _format_financial_l1_import_scheduler_report(result),
                'maintenance_tasks': [
                    {
                        'task_name': task_name,
                        'status': (
                            f"{status} "
                            f"(batches={result.get('completed_batch_count', 0)}/"
                            f"{result.get('selected_batch_count', result.get('batch_count', 0))})"
                        ),
                    }
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务 L1 本地核心层全量导入',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial L1 full import failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务 L1 本地核心层全量导入报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='财务 L1 本地核心层全量导入',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)
