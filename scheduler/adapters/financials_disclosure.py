"""Domain adapter mixin for financial disclosure, broker risk, and valuation jobs."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from scheduler.adapters.base import (
    _domain_task_target,
    get_asyncio,
    get_config_manager,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import get_run_backtest_stage
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import (
    _attach_instrument_master_governance_report,
    _format_seconds_for_report,
)
from scheduler.report_formatters_research import (
    _financial_vintage_stage_report,
    _format_broker_risk_control_scheduler_report,
    _format_financial_disclosure_scheduler_report,
    _format_valuation_history_scheduler_report,
    _format_valuation_input_scheduler_report,
)
from utils import worker_context


class FinancialsDisclosureAdapterMixin:
    """Thin scheduler adapter methods for disclosure, broker risk, and valuation."""


    async def _run_broker_risk_control_incremental_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages: Optional[int] = None,
        per_instrument_page_size: Optional[int] = None,
        per_instrument_max_pages: Optional[int] = None,
        limit_instruments: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        report_period_types: Optional[List[str]] = None,
        source_profile: Optional[str] = None,
        include_standalone_supplement: Optional[bool] = None,
        archive_root: Optional[str] = None,
        dry_run: bool = False,
        scan_only: bool = False,
    ) -> Dict[str, Any]:
        """Execute broker regulatory incremental sync and return the raw result."""
        get_scheduler_logger().info("[Scheduler] Starting broker risk-control incremental sync...")
        return await _domain_task_target("financial_orchestration_service", "run_broker_risk_control_incremental_sync")(
            exchanges=exchanges,
            lookback_days=lookback_days,
            overlap_days=overlap_days,
            page_size=page_size,
            max_pages=max_pages,
            per_instrument_page_size=per_instrument_page_size,
            per_instrument_max_pages=per_instrument_max_pages,
            limit_instruments=limit_instruments,
            instrument_ids=instrument_ids,
            report_period_types=report_period_types,
            source_profile=source_profile,
            include_standalone_supplement=include_standalone_supplement,
            archive_root=archive_root,
            dry_run=dry_run,
            scan_only=scan_only,
        )


    async def broker_risk_control_incremental_sync(
        self,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages: Optional[int] = None,
        per_instrument_page_size: Optional[int] = None,
        per_instrument_max_pages: Optional[int] = None,
        limit_instruments: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        report_period_types: Optional[List[str]] = None,
        source_profile: Optional[str] = None,
        include_standalone_supplement: Optional[bool] = None,
        archive_root: Optional[str] = None,
        dry_run: bool = False,
        scan_only: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """券商风控指标公告增量维护任务。"""
        task_name = 'broker_risk_control_incremental_sync'
        self._active_tasks.add(task_name)
        try:
            result = await self._run_broker_risk_control_incremental_sync(
                exchanges=exchanges,
                lookback_days=lookback_days,
                overlap_days=overlap_days,
                page_size=page_size,
                max_pages=max_pages,
                per_instrument_page_size=per_instrument_page_size,
                per_instrument_max_pages=per_instrument_max_pages,
                limit_instruments=limit_instruments,
                instrument_ids=instrument_ids,
                report_period_types=report_period_types,
                source_profile=source_profile,
                include_standalone_supplement=include_standalone_supplement,
                archive_root=archive_root,
                dry_run=dry_run,
                scan_only=scan_only,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'partial', 'scan_only', 'disabled', 'unavailable'}
            backfill = result.get("backfill") or {}
            report_data = {
                'name': '券商风控指标增量维护报告',
                'status': 'success' if success else 'error',
                'tasks_completed': backfill.get('facts_written', 0),
                'duration': _format_seconds_for_report(result.get('elapsed_seconds')),
                'content': _format_broker_risk_control_scheduler_report(result),
                'maintenance_tasks': [
                    {
                        'task_name': task_name,
                        'status': (
                            f"{status} "
                            f"(reports={backfill.get('reports_parsed', 0)}, "
                            f"facts={backfill.get('facts_parsed', 0)}, "
                            f"written={backfill.get('facts_written', 0)})"
                        ),
                    }
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='券商风控指标增量维护',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Broker risk-control incremental sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '券商风控指标增量维护报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='券商风控指标增量维护',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def financial_disclosure_incremental_sync(
        self,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages_per_market: Optional[int] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        target_symbols: Optional[List[str]] = None,
        announcement_search_key: Optional[str] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        db_path: Optional[str] = None,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        dry_run: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """财务公告驱动增量检查任务。"""
        task_name = 'financial_disclosure_incremental_sync'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial disclosure incremental sync...")
            result = await _domain_task_target("financial_orchestration_service", "run_financial_disclosure_incremental_sync")(
                exchanges=exchanges,
                lookback_days=lookback_days,
                overlap_days=overlap_days,
                page_size=page_size,
                max_pages_per_market=max_pages_per_market,
                max_candidates=max_candidates,
                pending_recheck_days=pending_recheck_days,
                target_instrument_ids=target_instrument_ids,
                target_symbols=target_symbols,
                announcement_search_key=announcement_search_key,
                report_periods=report_periods,
                period_window=period_window,
                rolling_quarters=rolling_quarters,
                baseline_report_period=baseline_report_period,
                latest_report_period=latest_report_period,
                db_path=db_path,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
                dry_run=dry_run,
            )
            result.setdefault('backtest_stages', {})[
                'financial_filing_vintages'
            ] = await get_run_backtest_stage(
                'financial_filing_vintages',
                _financial_vintage_stage_report,
                str(result.get('db_path') or db_path or get_config_manager().get_database_path('financials')),
                inherited_scope={
                    'exchanges': list(exchanges or result.get('exchanges') or []),
                    'instrument_ids': list(target_instrument_ids or []),
                    'symbols': list(target_symbols or []),
                    'report_periods': list(report_periods or result.get('report_periods') or []),
                },
                dry_run=bool(dry_run),
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            report_data = {
                'name': '财务公告驱动增量检查报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('changed_count', 0),
                'duration': f"{result.get('elapsed_seconds', 0)}s",
                'content': _format_financial_disclosure_scheduler_report(result),
                'maintenance_tasks': [
                    {
                        'task_name': task_name,
                        'status': (
                            f"{status} "
                            f"(candidates={result.get('candidate_count', 0)}, "
                            f"changed={result.get('changed_count', 0)})"
                        ),
                    }
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务公告驱动增量检查',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial disclosure incremental sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务公告驱动增量检查报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='财务公告驱动增量检查',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def financial_disclosure_reconciliation_sync(
        self,
        exchanges: Optional[List[str]] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        target_symbols: Optional[List[str]] = None,
        db_path: Optional[str] = None,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        dry_run: bool = False,
        sync_regulatory_pdfs: bool = False,
        regulatory_fiscal_years: Optional[List[int]] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """财务本地核心层周度有界对账任务。"""
        task_name = 'financial_disclosure_reconciliation_sync'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info("[Scheduler] Starting financial disclosure reconciliation sync...")
            result = await _domain_task_target("financial_orchestration_service", "run_financial_disclosure_reconciliation_sync")(
                exchanges=exchanges,
                report_periods=report_periods,
                period_window=period_window,
                rolling_quarters=rolling_quarters,
                baseline_report_period=baseline_report_period,
                latest_report_period=latest_report_period,
                max_candidates=max_candidates,
                pending_recheck_days=pending_recheck_days,
                target_instrument_ids=target_instrument_ids,
                target_symbols=target_symbols,
                db_path=db_path,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
                dry_run=dry_run,
            )
            result.setdefault('backtest_stages', {})[
                'financial_filing_vintages'
            ] = await get_run_backtest_stage(
                'financial_filing_vintages',
                _financial_vintage_stage_report,
                str(result.get('db_path') or db_path or get_config_manager().get_database_path('financials')),
                inherited_scope={
                    'exchanges': list(exchanges or result.get('exchanges') or []),
                    'instrument_ids': list(target_instrument_ids or []),
                    'symbols': list(target_symbols or []),
                    'report_periods': list(report_periods or result.get('report_periods') or []),
                },
                dry_run=bool(dry_run),
            )
            if sync_regulatory_pdfs:
                await worker_context.yield_checkpoint(
                    phase="financial_regulatory_pdf_sync_start", completed=0, total=1
                )
                try:
                    from research.financial_regulatory_backfill import (
                        run_financial_regulatory_local_sync,
                    )

                    result['regulatory_pdf_sync'] = await get_asyncio().to_thread(
                        run_financial_regulatory_local_sync,
                        fiscal_years=regulatory_fiscal_years,
                        exchanges=tuple(exchanges or ('SSE', 'SZSE', 'BSE')),
                        instrument_ids=target_instrument_ids,
                        write=not bool(dry_run),
                        include_brokers=True,
                    )
                except Exception as reg_exc:
                    get_scheduler_logger().warning(
                        "[Scheduler] Non-fatal regulatory PDF sync failed: %s",
                        reg_exc,
                    )
                    result['regulatory_pdf_sync'] = {
                        'status': 'failed',
                        'error': str(reg_exc),
                    }
                await worker_context.yield_checkpoint(
                    phase="financial_regulatory_pdf_sync_done", completed=1, total=1
                )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            report_data = {
                'name': '财务本地核心层周度对账报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('changed_count', 0),
                'duration': f"{result.get('elapsed_seconds', 0)}s",
                'content': _format_financial_disclosure_scheduler_report(result),
                'maintenance_tasks': [
                    {
                        'task_name': task_name,
                        'status': (
                            f"{status} "
                            f"(candidates={result.get('candidate_count', 0)}, "
                            f"blockers={result.get('blocking_gap_count', 0)})"
                        ),
                    }
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)
            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='财务本地核心层周度对账',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Financial disclosure reconciliation sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '财务本地核心层周度对账报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [{'task_name': task_name, 'status': str(e)}],
                },
                report_type='maintenance_report',
                task_name='财务本地核心层周度对账',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def valuation_history_rebuild(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        quote_limit_days: Optional[int] = None,
        window_mode: str = "trading_days",
        write_policy: str = "missing_only",
        progress_log_every: int = 200,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 valuation history 重建任务。"""
        self._active_tasks.add('valuation_history_rebuild')
        try:
            await worker_context.yield_checkpoint(
                phase="valuation_history_rebuild_start",
                completed=0,
                total=2,
            )
            get_scheduler_logger().info("[Scheduler] Starting valuation history rebuild...")

            result = await _domain_task_target("financial_orchestration_service", "run_valuation_history_rebuild")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                allow_disabled_module=True,
                quote_limit_days=quote_limit_days,
                window_mode=window_mode,
                write_policy=write_policy,
                progress_log_every=progress_log_every,
            )

            await worker_context.yield_checkpoint(
                phase="valuation_history_rebuild_report",
                completed=1,
                total=2,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            report_data = {
                'name': '估值历史重建报告',
                'status': 'success' if success else 'error',
                'content': _format_valuation_history_scheduler_report(
                    result,
                    title='估值历史重建报告',
                ),
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': 'N/A',
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"(rows={exchange_result.get('rows_written', 0)}, "
                            f"existing={exchange_result.get('existing_rows_skipped', 0)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='估值历史重建',
                job_config=job_config,
            )
            await worker_context.yield_checkpoint(
                phase="valuation_history_rebuild_done",
                completed=2,
                total=2,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Valuation history rebuild failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '估值历史重建报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': 'valuation_history_rebuild', 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='估值历史重建',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('valuation_history_rebuild')


    async def valuation_history_weekly_reconcile(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        quote_limit_days: Optional[int] = 60,
        write_policy: str = "missing_only",
        progress_log_every: int = 200,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 valuation history 周度回补校验任务。"""
        await worker_context.yield_checkpoint(
            phase="valuation_history_weekly_reconcile_start",
            completed=0,
            total=1,
        )
        ok = await self.valuation_history_rebuild(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            quote_limit_days=quote_limit_days,
            window_mode="trading_days",
            write_policy=write_policy,
            progress_log_every=progress_log_every,
            job_config=job_config,
        )
        await worker_context.yield_checkpoint(
            phase="valuation_history_weekly_reconcile_done",
            completed=1,
            total=1,
        )
        return ok


    async def valuation_history_12q_rebuild(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        quote_limit_days: Optional[int] = None,
        window_mode: str = "last_12_quarters",
        write_policy: str = "missing_only",
        progress_log_every: int = 200,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 valuation history 过去 12 个季度窗口重建任务。"""
        return await self.valuation_history_rebuild(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            quote_limit_days=quote_limit_days,
            window_mode="last_12_quarters",
            write_policy=write_policy,
            progress_log_every=progress_log_every,
            job_config=job_config,
        )


    async def valuation_history_full_rebuild(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        quote_limit_days: Optional[int] = None,
        window_mode: str = "last_12_quarters",
        write_policy: str = "missing_only",
        progress_log_every: int = 200,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Backward-compatible alias for the 12-quarter valuation rebuild."""
        return await self.valuation_history_12q_rebuild(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            quote_limit_days=quote_limit_days,
            window_mode=window_mode,
            write_policy=write_policy,
            progress_log_every=progress_log_every,
            job_config=job_config,
        )


    async def valuation_input_sync(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        sync_mode: str = "incremental",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 valuation inputs 同步任务。"""
        task_name = 'valuation_input_sync'
        self._active_tasks.add(task_name)
        try:
            await worker_context.yield_checkpoint(
                phase="valuation_input_sync_start",
                completed=0,
                total=2,
            )
            get_scheduler_logger().info(
                "[Scheduler] Starting valuation input sync: exchanges=%s "
                "limit_per_exchange=%s source=%s source_mode=%s sync_mode=%s "
                "start_date=%s end_date=%s",
                exchanges,
                limit_per_exchange,
                source,
                source_mode,
                sync_mode,
                start_date,
                end_date,
            )

            result = await _domain_task_target("financial_orchestration_service", "run_valuation_input_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                source=source,
                source_mode=source_mode,
                sync_mode=sync_mode,
                start_date=start_date,
                end_date=end_date,
            )

            await worker_context.yield_checkpoint(
                phase="valuation_input_sync_report",
                completed=1,
                total=2,
            )
            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            duration = _format_seconds_for_report(result.get('elapsed_seconds'))
            report_data = {
                'name': '估值输入同步报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': duration,
                'total_requested_instruments': result.get('total_requested_instruments', 0),
                'total_covered_instruments': result.get('total_covered_instruments', 0),
                'total_missing_instruments': result.get('total_missing_instruments', 0),
                'total_snapshots_written': result.get('total_snapshots_written', 0),
                'content': _format_valuation_input_scheduler_report(
                    result,
                    title='估值输入同步报告',
                ),
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"(rows={exchange_result.get('snapshots_written', 0)}, "
                            f"missing={exchange_result.get('missing_instruments', 0)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='估值输入同步',
                job_config=job_config,
            )
            await worker_context.yield_checkpoint(
                phase="valuation_input_sync_done",
                completed=2,
                total=2,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Valuation input sync failed: {e}")
            await self._send_task_report(
                report_data={
                    'name': '估值输入同步报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': task_name, 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='估值输入同步',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)


    async def valuation_input_full_backfill(
        self,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """研究域 valuation inputs 全量历史回填任务。"""
        task_name = 'valuation_input_full_backfill'
        self._active_tasks.add(task_name)
        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting valuation input full backfill: exchanges=%s "
                "limit_per_exchange=%s source=%s source_mode=%s start_date=%s end_date=%s",
                exchanges,
                limit_per_exchange,
                source,
                source_mode,
                start_date,
                end_date,
            )

            result = await _domain_task_target("financial_orchestration_service", "run_valuation_input_sync")(
                exchanges=exchanges,
                limit_per_exchange=limit_per_exchange,
                source=source,
                source_mode=source_mode,
                sync_mode="full",
                start_date=start_date,
                end_date=end_date,
            )

            status = result.get('status', 'failed')
            success = status in {'success', 'degraded'}
            duration = _format_seconds_for_report(result.get('elapsed_seconds'))
            report_data = {
                'name': '估值输入全量回填报告',
                'status': 'success' if success else 'error',
                'tasks_completed': result.get('successful_exchanges', 0),
                'duration': duration,
                'total_requested_instruments': result.get('total_requested_instruments', 0),
                'total_covered_instruments': result.get('total_covered_instruments', 0),
                'total_missing_instruments': result.get('total_missing_instruments', 0),
                'total_snapshots_written': result.get('total_snapshots_written', 0),
                'content': _format_valuation_input_scheduler_report(
                    result,
                    title='估值输入全量回填报告',
                ),
                'maintenance_tasks': [
                    {
                        'task_name': exchange_result.get('exchange', 'unknown'),
                        'status': (
                            f"{exchange_result.get('status')} "
                            f"(rows={exchange_result.get('snapshots_written', 0)}, "
                            f"missing={exchange_result.get('missing_instruments', 0)})"
                        ),
                    }
                    for exchange_result in result.get('exchanges', [])
                ],
            }
            _attach_instrument_master_governance_report(report_data, result)

            await self._send_task_report(
                report_data=report_data,
                report_type='maintenance_report',
                task_name='估值输入全量回填',
                job_config=job_config,
            )
            return success
        except Exception as e:
            get_scheduler_logger().error(
                f"[Scheduler] Valuation input full backfill failed: {e}"
            )
            await self._send_task_report(
                report_data={
                    'name': '估值输入全量回填报告',
                    'status': 'error',
                    'tasks_completed': 0,
                    'duration': 'N/A',
                    'maintenance_tasks': [
                        {'task_name': task_name, 'status': str(e)}
                    ],
                },
                report_type='maintenance_report',
                task_name='估值输入全量回填',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_name)
