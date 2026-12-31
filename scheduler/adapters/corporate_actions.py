"""Domain adapter mixin for corporate action validation and adjustment factors."""

from __future__ import annotations

import time as time_module
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Union

from research.backtest_data.corporate_action_projection import (
    CanonicalCorporateActionProjector,
)
from scheduler.adapters.base import (
    _ca_task_target,
    get_data_manager,
    get_quote_database_path,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import get_run_backtest_stage
from scheduler.job_config import JobConfig
from scheduler.report_formatters_cninfo_daily import (
    _format_a_share_canonical_factor_promotion_report,
    _format_a_share_canonical_factor_selection_report,
    _format_a_share_canonical_storage_report,
    _format_cninfo_primary_factor_report,
)
from scheduler.report_formatters_corporate_actions import (
    _format_a_share_corporate_action_validation_report,
)
from scheduler.report_formatters_market import _attach_instrument_master_governance_report
from utils import worker_context
from utils.a_share_historical_backfill import coerce_date, normalize_string_list
from utils.date_utils import get_shanghai_time


class CorporateActionsAdapterMixin:
    """Thin scheduler adapter methods for factor governance and TDX refresh."""


    async def a_share_adjustment_factor_rebuild(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source: str = 'akshare',
        dry_run: bool = True,
        resume: bool = True,
        chunk_size: int = 100,
        request_interval_seconds: float = 1.0,
        checkpoint_id: Optional[str] = None,
        build_canonical: bool = True,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Reject the obsolete AkShare-era rebuild entry point."""

        raise RuntimeError(
            "a_share_adjustment_factor_rebuild is deprecated; use "
            "a_share_cninfo_adjustment_factor_rebuild, "
            "a_share_canonical_adjustment_factor_selection, and "
            "a_share_canonical_adjustment_factor_promotion"
        )


    async def a_share_corporate_action_validation(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        reference_sources: Optional[List[str]] = None,
        scan_official_announcements: bool = True,
        official_sample_limit: int = 50,
        official_lookback_years: int = 3,
        field_tolerance: float = 0.0001,
        acceptable_cumulative_error_pct: float = 0.1,
        warning_cumulative_error_pct: float = 0.5,
        per_source_timeout_sec: int = 60,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Run the manual read-only A-share corporate-action validation."""
        task_id = 'a_share_corporate_action_validation'
        self._active_tasks.add(task_id)
        try:
            normalized_start = coerce_date(start_date, field_name='start_date')
            normalized_end = coerce_date(end_date, field_name='end_date')
            normalized_exchanges = [
                item.upper() for item in normalize_string_list(exchanges)
            ] or ['SSE', 'SZSE', 'BSE']
            normalized_ids = [
                item.upper() for item in normalize_string_list(instrument_ids)
            ]
            normalized_sources = [
                item.lower() for item in normalize_string_list(reference_sources)
            ] or ['baostock', 'akshare']
            scan_official = (
                scan_official_announcements
                if isinstance(scan_official_announcements, bool)
                else str(scan_official_announcements).strip().lower()
                in {'1', 'true', 'yes', 'y', 'on'}
            )
            result = await _ca_task_target("corporate_action_observation_service", "validate_a_share_corporate_actions")(
                start_date=normalized_start,
                end_date=normalized_end,
                exchanges=normalized_exchanges,
                instrument_ids=normalized_ids,
                reference_sources=normalized_sources,
                scan_official_announcements=scan_official,
                official_sample_limit=int(official_sample_limit),
                official_lookback_years=int(official_lookback_years),
                field_tolerance=float(field_tolerance),
                acceptable_cumulative_error_pct=float(
                    acceptable_cumulative_error_pct
                ),
                warning_cumulative_error_pct=float(
                    warning_cumulative_error_pct
                ),
                per_source_timeout_sec=int(per_source_timeout_sec),
                sample_limit=int(sample_limit),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        'name': 'A 股公司行动多源验证',
                        'status': result.get('status'),
                        'content': _format_a_share_corporate_action_validation_report(
                            result
                        ),
                        'result': result,
                    },
                    report_type='maintenance_report',
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] A-share corporate-action validation failed: %s",
                exc,
            )
            failure = {
                'status': 'failed',
                'operation': task_id,
                'read_only': True,
                'error': str(exc),
                'errors': [str(exc)],
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        'name': 'A 股公司行动多源验证',
                        'status': 'failed',
                        'content': _format_a_share_corporate_action_validation_report(
                            failure
                        ),
                        'result': failure,
                    },
                    report_type='maintenance_report',
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_adjustment_factor_rebuild(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        dry_run: bool = True,
        build_canonical: bool = False,
        series_version: str = "a_share_cninfo_primary_v1",
        field_tolerance: float = 0.0001,
        factor_relative_tolerance: float = 0.001,
        max_session_shift: int = 3,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Run the manual CNInfo-primary factor rebuild and reconciliation."""
        task_id = "a_share_cninfo_adjustment_factor_rebuild"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("adjustment_factor_service", "rebuild_cninfo_primary_adjustment_factors")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                dry_run=bool(dry_run),
                build_canonical=bool(build_canonical),
                series_version=series_version,
                field_tolerance=float(field_tolerance),
                factor_relative_tolerance=float(factor_relative_tolerance),
                max_session_shift=int(max_session_shift),
                sample_limit=int(sample_limit),
            )
            if not dry_run:
                result.setdefault("backtest_stages", {})[
                    "canonical_corporate_actions"
                ] = await get_run_backtest_stage(
                    "canonical_corporate_actions",
                    CanonicalCorporateActionProjector(
                        get_quote_database_path()
                    ).project,
                    instrument_ids=instrument_ids,
                )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股 CNInfo 主线复权因子重建",
                        "status": result.get("status"),
                        "content": _format_cninfo_primary_factor_report(result),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] CNInfo-primary factor rebuild failed: %s", exc
            )
            return {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_canonical_adjustment_factor_selection(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        dry_run: bool = True,
        build_canonical: bool = True,
        series_version: str = "a_share_cninfo_primary_v1",
        field_tolerance: float = 0.0001,
        factor_relative_tolerance: float = 0.001,
        max_session_shift: int = 3,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Build a local CNInfo/TDX/BaoStock-Sina staging candidate."""
        task_id = "a_share_canonical_adjustment_factor_selection"
        self._active_tasks.add(task_id)
        parameters = {
            "start_date": start_date,
            "end_date": end_date,
            "exchanges": exchanges or ["SSE", "SZSE"],
            "instrument_ids": instrument_ids or [],
            "dry_run": bool(dry_run),
            "build_canonical": bool(build_canonical),
            "series_version": series_version,
            "field_tolerance": float(field_tolerance),
            "factor_relative_tolerance": float(factor_relative_tolerance),
            "max_session_shift": int(max_session_shift),
            "sample_limit": int(sample_limit),
        }
        try:
            selection_result = (
                await _ca_task_target("adjustment_factor_service", "rebuild_cninfo_primary_adjustment_factors")(
                    start_date=start_date,
                    end_date=end_date,
                    exchanges=exchanges,
                    instrument_ids=instrument_ids,
                    dry_run=bool(dry_run),
                    build_canonical=bool(build_canonical),
                    series_version=series_version,
                    source_selection_mode="three_source",
                    field_tolerance=float(field_tolerance),
                    factor_relative_tolerance=float(
                        factor_relative_tolerance
                    ),
                    max_session_shift=int(max_session_shift),
                    sample_limit=int(sample_limit),
                )
            )
            selection_status = str(
                selection_result.get("status") or "failed"
            ).lower()
            if dry_run:
                status = (
                    "partial"
                    if selection_status in {"failed", "partial"}
                    else "dry_run"
                )
            else:
                status = (
                    "failed"
                    if selection_status == "failed"
                    else "partial"
                    if selection_status == "partial"
                    else "success"
                )
            result = {
                "status": status,
                "operation": task_id,
                "dry_run": bool(dry_run),
                "production_isolation": True,
                "parameters": parameters,
                "selection": selection_result,
                "promoted": False,
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股三源主复权因子候选选择",
                        "status": status,
                        "content": (
                            _format_a_share_canonical_factor_selection_report(
                                result
                            )
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] A-share canonical factor selection failed: %s",
                exc,
            )
            return {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "production_isolation": True,
                "parameters": parameters,
                "promoted": False,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_canonical_adjustment_factor_promotion(
        self,
        staging_series_version: Optional[str] = None,
        target_series_version: str = "a_share_cninfo_primary_v1",
        action: str = "promote",
        activate_reads: bool = True,
        dry_run: bool = True,
        confirm: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Explicitly validate/promote/activate or roll back canonical reads."""

        task_id = "a_share_canonical_adjustment_factor_promotion"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("canonical_promotion_service", "promote_a_share_canonical_adjustment_factor_candidate")(
                staging_series_version=staging_series_version, target_series_version=target_series_version,
                action=action, activate_reads=bool(activate_reads), dry_run=bool(dry_run), confirm=bool(confirm),
            )
            if not dry_run:
                result.setdefault("backtest_stages", {})[
                    "canonical_corporate_actions"
                ] = await get_run_backtest_stage(
                    "canonical_corporate_actions",
                    CanonicalCorporateActionProjector(
                        get_quote_database_path()
                    ).project,
                )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股主复权因子发布与回滚",
                        "status": result.get("status"),
                        "content": (
                            _format_a_share_canonical_factor_promotion_report(
                                result
                            )
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] A-share canonical factor promotion failed: %s",
                exc,
            )
            failure = {
                "status": "failed",
                "operation": task_id,
                "action": str(action or "promote"),
                "dry_run": bool(dry_run),
                "confirmed": bool(confirm),
                "parameters": {
                    "staging_series_version": staging_series_version,
                    "target_series_version": target_series_version,
                    "activate_reads": bool(activate_reads),
                },
                "errors": [str(exc)],
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股主复权因子发布与回滚",
                        "status": "failed",
                        "content": (
                            _format_a_share_canonical_factor_promotion_report(
                                failure
                            )
                        ),
                        "result": failure,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_canonical_adjustment_factor_storage_maintenance(
        self,
        operation: str = "migrate_decisions",
        series_versions: Optional[List[str]] = None,
        keep_recent_staging: int = 2,
        keep_recent_benchmarks: int = 5,
        endpoint_status_retention_days: int = 90,
        dry_run: bool = True,
        confirm: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Preview or apply canonical metadata migration and retention."""

        task_id = "a_share_canonical_adjustment_factor_storage_maintenance"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("canonical_promotion_service", "maintain_a_share_canonical_adjustment_factor_storage")(
                operation=operation, series_versions=series_versions, keep_recent_staging=int(keep_recent_staging),
                keep_recent_benchmarks=int(keep_recent_benchmarks), endpoint_status_retention_days=int(endpoint_status_retention_days),
                dry_run=bool(dry_run), confirm=bool(confirm),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股主复权因子存储维护",
                        "status": result.get("status"),
                        "content": _format_a_share_canonical_storage_report(
                            result
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] Canonical factor storage maintenance failed: %s",
                exc,
            )
            failure = {
                "status": "failed",
                "operation": task_id,
                "maintenance_operation": operation,
                "dry_run": bool(dry_run),
                "confirmed": bool(confirm),
                "errors": [str(exc)],
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股主复权因子存储维护",
                        "status": "failed",
                        "content": _format_a_share_canonical_storage_report(
                            failure
                        ),
                        "result": failure,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_tdx_corporate_action_weekly_full_refresh(
        self,
        start_date: Optional[Union[str, date, datetime]] = None,
        end_date: Optional[Union[str, date, datetime]] = None,
        exchanges: Optional[List[str]] = None,
        per_instrument_timeout_sec: int = 60,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Refresh the full TDX XDXR reference universe on a periodic schedule."""
        from data_sources.tdx_xdxr_client import TdxXdxrClient
        from utils.a_share_historical_backfill import coerce_date

        task_id = "a_share_tdx_corporate_action_weekly_full_refresh"
        self._active_tasks.add(task_id)
        try:
            normalized_end = coerce_date(
                end_date or get_shanghai_time().date(),
                field_name="end_date",
            )
            normalized_start = coerce_date(
                start_date or date(1990, 12, 19),
                field_name="start_date",
            )
            started_at = time_module.monotonic()
            await worker_context.yield_checkpoint(
                phase="tdx_weekly_backfill_start", completed=0, total=2
            )
            async with TdxXdxrClient() as xdxr_client:
                result = await _ca_task_target("corporate_action_observation_service", "backfill_tdx_xdxr_history")(
                    exchanges=exchanges,
                    start_date=normalized_start,
                    end_date=normalized_end,
                    instrument_ids=None,
                    derive_factors=True,
                    repair_universe_mode="current_repair",
                    per_instrument_timeout_sec=int(per_instrument_timeout_sec),
                    dry_run=False,
                    xdxr_client=xdxr_client,
                )
            totals = result.get("totals") or {}
            await worker_context.yield_checkpoint(
                phase="tdx_weekly_backfill_done", completed=1, total=2
            )
            if totals.get("processed_instruments", 0):
                result.setdefault("backtest_stages", {})[
                    "canonical_corporate_actions"
                ] = await get_run_backtest_stage(
                    "canonical_corporate_actions",
                    CanonicalCorporateActionProjector(get_quote_database_path()).project,
                )
            result["refresh_mode"] = "full"
            result["duration_seconds"] = round(
                time_module.monotonic() - started_at,
                3,
            )
            if self.telegram_enabled:
                unavailable = [exchange for exchange, stats in (result.get("by_exchange") or {}).items()
                               if stats.get("status") == "source_unavailable"]
                errors = result.get("errors") or []
                reason = str(result.get("error") or (errors[0] if errors else ""))
                reason = " ".join(reason.replace("`", "'").split())[:220]
                details = (f"未覆盖市场: `{', '.join(unavailable)}`\n" if unavailable else "")
                if reason:
                    details += f"首个错误: `{reason}`\n"
                await self._send_task_report(
                    report_data={
                        "name": "A 股 TDX 公司行动周度全市场参考刷新",
                        "status": result.get("status"),
                        "content": (
                            "ℹ️ *A 股 TDX 公司行动周度参考刷新*\n\n"
                            f"状态: `{result.get('status')}`\n"
                            "模式: `full`\n"
                            f"处理标的: `{totals.get('processed_instruments', 0)}`\n"
                            f"事件: `{totals.get('raw_events', 0)}`\n"
                            f"错误: `{totals.get('errors', 0)}`；"
                            f"超时: `{totals.get('timeouts', 0)}`\n"
                            f"耗时: `{result.get('duration_seconds', 0):.1f}s`\n"
                            f"{details}"
                            "说明: `TDX 仅为参考源，不改变 CNInfo 主源就绪度`"
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] Weekly full TDX corporate-action refresh failed: %s",
                exc,
            )
            return {
                "status": "failed",
                "operation": task_id,
                "refresh_mode": "full",
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)
