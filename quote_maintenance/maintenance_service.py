"""Authoritative application service for daily, range, historical, and single quote updates.

Implements ``ARCH-05`` as the single authoritative writer for quote maintenance
without importing ``data_manager``, ``scheduler``, ``api``, ``main``,
``scripts``, or ``utils.task_manager``.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Sequence, Union

from instrument_master_governance import build_master_governance_pre_step
from utils.date_utils import DateUtils, get_shanghai_time, normalize_date_range
from utils.sync_contracts import ExecutionResult, SyncMode

from .models import (
    DownloadProgress,
    HistoricalDownloadCommand,
    QuoteMaintenanceMode,
    QuoteUpdateCommand,
    coerce_date,
    normalize_instrument_id,
    rows_cover_date,
)
from .quote_preparation import QuotePreparationService
from .repair_universe import RepairUniverseGovernor
from .historical_download import HistoricalDownloadMixin
from .range_backfill import RangeBackfillMixin
from .reporting import (
    empty_official_retry_stats,
    generate_daily_update_report,
    generate_download_report,
    save_json_report,
)

qm_logger = logging.getLogger("quote_maintenance.service")


def _resolve_narrow_repo(db_ops: Any, attr_name: str, explicit: Any = None) -> Any:
    """Resolve an optional narrow Quote repository, avoiding Mock auto-children."""
    if explicit is not None:
        return explicit
    if db_ops is None:
        return None
    if attr_name in getattr(db_ops, "__dict__", ()) or isinstance(
        getattr(type(db_ops), attr_name, None), property
    ):
        candidate = getattr(db_ops, attr_name, None)
        if candidate is not None:
            return candidate
    return db_ops


class QuoteMaintenanceService(HistoricalDownloadMixin, RangeBackfillMixin):
    """Single authoritative application service for quote ingestion and updates."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        daily_quote_repo: Any = None,
        instrument_repo: Any = None,
        calendar_repo: Any = None,
        watermark_repo: Any = None,
        source_factory: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        config_manager: Any = None,
        progress: Optional[DownloadProgress] = None,
        preparation: Optional[QuotePreparationService] = None,
        repair_universe: Optional[RepairUniverseGovernor] = None,
        download_chunk_days: int = 0,
        master_governance_pre_step_runner: Optional[Callable[..., Any]] = None,
        master_governance_runner: Optional[Callable[..., Any]] = None,
        master_governance_requirements_builder: Optional[Callable[..., Any]] = None,
        factor_sync_runner: Optional[Callable[..., Any]] = None,
        tdx_factor_audit_runner: Optional[Callable[..., Any]] = None,
        gap_detector: Optional[Callable[..., Any]] = None,
        calendar_updater: Optional[Callable[..., Any]] = None,
        save_progress_callback: Optional[Callable[..., Any]] = None,
        official_daily_retry_source_factory: Optional[Callable[..., Any]] = None,
        unresolved_retry_runner: Optional[Callable[..., Any]] = None,
        daily_report_generator: Optional[Callable[..., Any]] = None,
        download_report_generator: Optional[Callable[..., Any]] = None,
        composite_watermark_recorder: Optional[Callable[..., Any]] = None,
        reports_dir: Optional[str] = None,
        persist_reports: bool = True,
    ) -> None:
        self.db_ops = db_ops
        self._explicit_daily_quote_repo = daily_quote_repo
        self._explicit_instrument_repo = instrument_repo
        self._explicit_calendar_repo = calendar_repo
        self._explicit_watermark_repo = watermark_repo
        self.daily_quote_repo = _resolve_narrow_repo(db_ops, "daily_quote_repo", daily_quote_repo)
        self.instrument_repo = _resolve_narrow_repo(db_ops, "instrument_repo", instrument_repo)
        self.calendar_repo = _resolve_narrow_repo(db_ops, "calendar_repo", calendar_repo)
        self.watermark_repo = _resolve_narrow_repo(db_ops, "watermark_repo", watermark_repo)
        self.source_factory = source_factory
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.config = config_manager
        self.progress = progress if progress is not None else DownloadProgress()
        self.is_running = False
        self.download_chunk_days = int(download_chunk_days or 0)
        self.reports_dir = reports_dir
        self.persist_reports = bool(persist_reports)

        self.preparation = preparation or QuotePreparationService(
            db_ops=db_ops,
            data_config=self.data_config,
            config_manager=config_manager,
            source_factory=source_factory,
            progress=self.progress,
        )
        self.repair_universe = repair_universe or RepairUniverseGovernor(
            db_ops=db_ops,
            data_config=self.data_config,
            config_manager=config_manager,
            master_governance_runner=master_governance_runner,
            master_governance_requirements_builder=master_governance_requirements_builder,
        )

        self._master_governance_pre_step_runner = master_governance_pre_step_runner
        self._factor_sync_runner = factor_sync_runner
        self._tdx_factor_audit_runner = tdx_factor_audit_runner
        self._gap_detector = gap_detector
        self._calendar_updater = calendar_updater
        self._save_progress_callback = save_progress_callback
        self._official_daily_retry_source_factory = official_daily_retry_source_factory
        self._unresolved_retry_runner = unresolved_retry_runner
        self._daily_report_generator = daily_report_generator
        self._download_report_generator = download_report_generator
        self._composite_watermark_recorder = composite_watermark_recorder

    def _sync_collaborators(self) -> None:
        """Keep shared references aligned when callers replace ``source_factory`` or ``progress``."""
        self.daily_quote_repo = _resolve_narrow_repo(
            self.db_ops, "daily_quote_repo", self._explicit_daily_quote_repo
        )
        self.instrument_repo = _resolve_narrow_repo(
            self.db_ops, "instrument_repo", self._explicit_instrument_repo
        )
        self.calendar_repo = _resolve_narrow_repo(
            self.db_ops, "calendar_repo", self._explicit_calendar_repo
        )
        self.watermark_repo = _resolve_narrow_repo(
            self.db_ops, "watermark_repo", self._explicit_watermark_repo
        )
        self.preparation.db_ops = self.db_ops
        self.preparation.source_factory = self.source_factory
        self.preparation.data_config = self.data_config
        self.preparation.progress = self.progress
        self.repair_universe.db_ops = self.db_ops
        self.repair_universe.data_config = self.data_config

    def _resolved_reports_dir(self) -> str:
        return self.reports_dir or "data/reports"

    async def _save_progress(self) -> None:
        if self._save_progress_callback is not None:
            result = self._save_progress_callback()
            if inspect.isawaitable(result):
                await result

    async def _run_master_governance_pre_step(
        self,
        exchanges: List[str],
        target_date: date,
        *,
        instrument_types: List[str],
        job_name: str,
    ) -> Dict[str, Any]:
        if self._master_governance_pre_step_runner is None:
            return {
                "status": "skipped",
                "reason": "no_master_governance_runner",
                "target_date": target_date.isoformat(),
                "exchanges": {},
                "warnings": [],
                "errors": [],
            }
        result = await self._master_governance_pre_step_runner(
            exchanges,
            target_date,
            instrument_types=instrument_types,
            job_name=job_name,
        )
        return result if isinstance(result, dict) else {}

    async def _run_factor_sync(
        self,
        exchange: str,
        stocks: List[Dict[str, Any]],
        *,
        skip_filter: bool = False,
        sync_reason: str = "daily",
    ) -> Dict[str, Any]:
        if self._factor_sync_runner is None or not stocks:
            return {"status": "skipped", "synced": 0, "failed": 0, "reason": "no_factor_sync_runner"}
        return await self._factor_sync_runner(
            exchange,
            stocks,
            skip_filter=skip_filter,
            sync_reason=sync_reason,
        )

    async def _run_tdx_factor_audit(
        self,
        exchange: str,
        stocks: List[Dict[str, Any]],
        factor_result: Dict[str, Any],
    ) -> None:
        if self._tdx_factor_audit_runner is None:
            return
        await self._tdx_factor_audit_runner(exchange, stocks, factor_result)

    async def _record_composite_watermark(
        self,
        *,
        target_date: date,
        exchanges: Sequence[str],
        update_results: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        if self._composite_watermark_recorder is not None:
            return await self._composite_watermark_recorder(
                target_date=target_date,
                exchanges=exchanges,
                update_results=update_results,
            )
        return await self.preparation.record_a_share_quote_composite_watermark(
            target_date=target_date,
            exchanges=exchanges,
            update_results=update_results,
        )

    async def _generate_daily_update_report(
        self,
        exchanges: List[str],
        target_date: date,
        update_results: Dict[str, Any],
    ) -> Dict[str, Any]:
        if self._daily_report_generator is not None:
            return await self._daily_report_generator(exchanges, target_date, update_results)
        return await generate_daily_update_report(exchanges, target_date, update_results)

    async def _generate_download_report(self, exchanges: List[str]) -> Dict[str, Any]:
        if self._download_report_generator is not None:
            return await self._download_report_generator(exchanges)
        return await generate_download_report(self.db_ops, self.progress, exchanges)

    async def generate_daily_update_report(
        self,
        exchanges: List[str],
        target_date: date,
        update_results: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Public wrapper for daily update report generation."""
        return await self._generate_daily_update_report(exchanges, target_date, update_results)

    async def generate_download_report(self, exchanges: List[str]) -> Dict[str, Any]:
        """Public wrapper for historical download report generation."""
        return await self._generate_download_report(exchanges)

    def _resolve_daily_update_fetch_window(self, **kwargs: Any) -> Dict[str, Any]:
        return self.preparation.resolve_daily_update_fetch_window(**kwargs)

    async def execute(
        self,
        command: Union[QuoteUpdateCommand, HistoricalDownloadCommand],
    ) -> Dict[str, Any]:
        """Unified command dispatcher for quote update and historical downloads."""
        if isinstance(command, HistoricalDownloadCommand):
            return await self.download_all_historical_data(
                exchanges=command.exchanges,
                start_date=command.start_date,
                end_date=command.end_date,
                resume=command.resume,
                quality_threshold=command.quality_threshold,
                force_update_calendar=command.force_update_calendar,
                instrument_types=command.instrument_types,
            )

        if not isinstance(command, QuoteUpdateCommand):
            raise TypeError(
                f"Expected QuoteUpdateCommand or HistoricalDownloadCommand, got {type(command).__name__}"
            )

        mode = command.mode
        if mode in (QuoteMaintenanceMode.DAILY, QuoteMaintenanceMode.TARGET_DATE):
            return await self.update_daily_data(
                exchanges=command.exchanges,
                target_date=command.target_date,
                per_instrument_timeout_sec=command.per_instrument_timeout_sec,
                progress_log_every=command.progress_log_every,
                progress_log_interval_sec=command.progress_log_interval_sec,
                instrument_types=command.instrument_types,
                run_factor_audit=command.run_factor_audit,
                master_governance_job_name=command.master_governance_job_name,
            )
        if mode == QuoteMaintenanceMode.RANGE:
            return await self.update_daily_data_range(
                exchanges=command.exchanges,
                start_date=command.start_date,
                end_date=command.end_date,
                per_instrument_timeout_sec=command.per_instrument_timeout_sec,
                progress_log_every=command.progress_log_every,
                progress_log_interval_sec=command.progress_log_interval_sec,
                instrument_types=command.instrument_types,
                run_factor_audit=command.run_factor_audit,
                repair_universe_mode=command.repair_universe_mode,
                override_lifecycle_filter=command.override_lifecycle_filter,
                repair_universe_limit=command.repair_universe_limit,
                instrument_ids=command.instrument_ids,
                instrument_date_ranges=command.instrument_date_ranges,
                sync_adjustment_factors=command.sync_adjustment_factors,
                factor_sync_reason=command.factor_sync_reason,
                force_current_master_refresh=command.force_current_master_refresh,
                current_master_refresh_scopes=command.current_master_refresh_scopes,
            )
        if mode == QuoteMaintenanceMode.HISTORICAL:
            return await self.download_all_historical_data(
                exchanges=command.exchanges,
                start_date=command.start_date,
                end_date=command.end_date,
                instrument_types=command.instrument_types,
            )
        raise ValueError(
            f"Mode {mode!r} is not handled by QuoteMaintenanceService; "
            "use GapRepairService for gap_repair."
        )

    async def get_quotes(
        self,
        instrument_id: Optional[str] = None,
        symbol: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        include_quality: bool = True,
        return_format: str = "pandas",
    ) -> Any:
        """Query persisted daily quotes with canonical ID normalization."""
        from utils.validation import DataValidator

        if instrument_id:
            instrument_id = DataValidator.validate_instrument_id(instrument_id)
            instrument_id, _ = normalize_instrument_id(instrument_id)
        if symbol:
            symbol = DataValidator.validate_symbol(symbol)
        start_date, end_date = DataValidator.validate_date_range(start_date, end_date)
        if not (instrument_id or symbol):
            raise ValueError("Either instrument_id or symbol must be provided")
        data = await self.daily_quote_repo.get_daily_quotes(
            instrument_id=instrument_id,
            symbol=symbol,
            start_date=start_date,
            end_date=end_date,
            include_quality=include_quality,
        )
        return self.preparation.format_response(data, return_format)

    async def update_daily_data(
        self,
        exchanges: Optional[List[str]] = None,
        target_date: Optional[date] = None,
        per_instrument_timeout_sec: Optional[int] = None,
        progress_log_every: int = 200,
        progress_log_interval_sec: int = 300,
        instrument_types: Optional[List[str]] = None,
        run_factor_audit: bool = True,
        master_governance_job_name: str = "daily_data_update",
    ) -> Dict[str, Any]:
        """Authoritative daily incremental quote update."""
        self._sync_collaborators()
        try:
            if exchanges is None:
                from utils.config_manager import config_manager

                exchanges = list(config_manager.get_exchange_rules().a_share_exchanges)
            if target_date is None:
                target_date = date.today()
            if instrument_types is None:
                instrument_types = self.data_config.get("instrument_types", ["stock", "index"])

            update_results: Dict[str, Any] = {
                "success_count": 0,
                "failure_count": 0,
                "stock_failure_count": 0,
                "index_failure_count": 0,
                "total_quotes_added": 0,
                "integrity_stats": {
                    "empty_unresolved": 0,
                    "quality_rejected": 0,
                    "stale_source": 0,
                    "refetched_incomplete": 0,
                    "legitimate_no_quote": 0,
                    "calendar_unknown": 0,
                    "calendar_closed": 0,
                    "calendar_rejected_bars": 0,
                    "samples": [],
                },
                "calendar_blockers": [],
                "calendar_unknown_exchanges": [],
                "calendar_closed_exchanges": [],
                "exchange_stats": {},
                "catchup_stats": {
                    "new_instrument_count": 0,
                    "short_gap_count": 0,
                    "capped_count": 0,
                    "skipped_missing_listed_date": 0,
                    "catchup_quotes_added": 0,
                    "samples": [],
                },
                "changelog_stats": {
                    "inserted": 0,
                    "changed": 0,
                    "unchanged": 0,
                    "skipped": 0,
                    "failed": 0,
                    "changelog_written": 0,
                },
                "official_retry_stats": empty_official_retry_stats(),
            }
            empty_unresolved_retries: List[Dict[str, Any]] = []
            run_started_at = get_shanghai_time()
            instrument_master_sync = await self._run_master_governance_pre_step(
                exchanges,
                target_date,
                instrument_types=instrument_types,
                job_name=master_governance_job_name,
            )
            update_results["instrument_master_sync"] = instrument_master_sync
            update_results["instrument_master_governance"] = instrument_master_sync
            update_results["index_master_governance"] = instrument_master_sync.get(
                "index_master_governance"
            )
            pre_step = build_master_governance_pre_step(instrument_master_sync)
            update_results["pre_steps"] = {pre_step.name: pre_step.to_dict()}

            catchup_config = self.preparation.get_daily_update_catchup_config()
            catchup_sample_limit = int(catchup_config.get("sample_limit", 10))
            retry_config = self.preparation.get_daily_update_unresolved_retry_config()

            def _record_sample(bucket: str, exchange_result: Dict[str, Any], sample: Dict[str, Any]) -> None:
                if catchup_sample_limit <= 0:
                    return
                global_samples = update_results[bucket]["samples"]
                if len(global_samples) < catchup_sample_limit:
                    global_samples.append(sample)
                exchange_samples = exchange_result[bucket]["samples"]
                if len(exchange_samples) < catchup_sample_limit:
                    exchange_samples.append(sample)

            for exchange in exchanges:
                try:
                    instruments = await self.instrument_repo.get_active_instruments(
                        exchange,
                        instrument_types=instrument_types,
                        tradable_only=True,
                    )
                    total_instruments = len(instruments)
                    exchange_result: Dict[str, Any] = {
                        "success_count": 0,
                        "failure_count": 0,
                        "stock_failure_count": 0,
                        "index_failure_count": 0,
                        "quotes_added": 0,
                        "integrity_stats": {
                            "empty_unresolved": 0,
                            "quality_rejected": 0,
                            "stale_source": 0,
                            "refetched_incomplete": 0,
                            "legitimate_no_quote": 0,
                            "calendar_unknown": 0,
                            "calendar_closed": 0,
                            "calendar_rejected_bars": 0,
                            "samples": [],
                        },
                        "calendar_status": None,
                        "calendar_session_type": None,
                        "calendar_blockers": [],
                        "total_instruments": total_instruments,
                        "catchup_stats": {
                            "new_instrument_count": 0,
                            "short_gap_count": 0,
                            "capped_count": 0,
                            "skipped_missing_listed_date": 0,
                            "catchup_quotes_added": 0,
                            "samples": [],
                        },
                        "changelog_stats": {
                            "inserted": 0,
                            "changed": 0,
                            "unchanged": 0,
                            "skipped": 0,
                            "failed": 0,
                            "changelog_written": 0,
                        },
                    }
                    last_progress_log = datetime.now()
                    stocks_needing_factors: List[Dict[str, Any]] = []
                    from utils.config_manager import config_manager

                    is_a_stock = exchange in config_manager.get_exchange_rules().a_share_exchanges

                    target_calendar_statuses = None
                    if self.preparation.supports_strict_equity_calendar():
                        from utils.equity_trading_calendar import (
                            assess_required_calendar_dates,
                            is_equity_calendar_exchange,
                        )

                        if is_equity_calendar_exchange(exchange):
                            target_calendar_statuses = (
                                await self.preparation.resolve_equity_calendar_statuses(
                                    exchange, [target_date]
                                )
                            )
                            assessment = assess_required_calendar_dates(
                                exchange, [target_date], target_calendar_statuses
                            )
                            target_st = target_calendar_statuses.get(target_date)
                            exchange_result["calendar_status"] = (
                                target_st.status if target_st else "unknown"
                            )
                            exchange_result["calendar_session_type"] = (
                                target_st.session_type if target_st else None
                            )
                            if assessment.all_closed:
                                exchange_result["integrity_stats"]["calendar_closed"] += 1
                                update_results["integrity_stats"]["calendar_closed"] += 1
                                update_results["calendar_closed_exchanges"].append(exchange)
                                update_results["exchange_stats"][exchange] = exchange_result
                                continue
                            if assessment.has_calendar_blocker:
                                exchange_result["integrity_stats"]["calendar_unknown"] += 1
                                update_results["integrity_stats"]["calendar_unknown"] += 1
                                exchange_result["calendar_blockers"].extend(assessment.blockers)
                                update_results["calendar_blockers"].extend(assessment.blockers)
                                update_results["calendar_unknown_exchanges"].append(exchange)
                                for blocker in assessment.blockers:
                                    _record_sample(
                                        "integrity_stats",
                                        exchange_result,
                                        {"category": "calendar_unknown", **blocker},
                                    )
                                update_results["exchange_stats"][exchange] = exchange_result
                                continue

                    previous_trading_day = (
                        await self.preparation.resolve_a_share_previous_trading_day(
                            exchange, target_date
                        )
                        if is_a_stock
                        else None
                    )

                    for idx, instrument in enumerate(instruments, start=1):
                        try:
                            latest_date = await self.daily_quote_repo.get_latest_quote_date(
                                instrument["instrument_id"]
                            )
                            target_datetime = datetime.combine(target_date, datetime.min.time())
                            should_update = latest_date is None or latest_date < target_datetime
                            if latest_date is not None and latest_date >= target_datetime:
                                getter = getattr(self.daily_quote_repo, "get_daily_quote", None)
                                if getter and inspect.iscoroutinefunction(getter):
                                    existing_target = await getter(
                                        instrument["instrument_id"], target_date
                                    )
                                    if existing_target is not None:
                                        should_update = not (
                                            bool(existing_target.get("is_complete"))
                                            and self.preparation.validate_quote_data(existing_target)
                                        )
                                        if should_update:
                                            exchange_result["integrity_stats"]["refetched_incomplete"] += 1
                                            update_results["integrity_stats"]["refetched_incomplete"] += 1

                            window = self.preparation.resolve_daily_update_fetch_window(
                                exchange=exchange,
                                target_date=target_date,
                                latest_quote_date=latest_date,
                                listed_date=instrument.get("listed_date"),
                                instrument_type=instrument.get("type", "stock"),
                                catchup_config=catchup_config,
                                previous_trading_day=previous_trading_day,
                            )
                            fetch_start_date = window["fetch_start_date"]
                            factor_start_date = fetch_start_date if is_a_stock else target_date
                            end_date = target_date
                            data = None
                            is_catchup = window["reason"] in (
                                "new_instrument_catchup",
                                "short_gap_catchup",
                            )
                            if window.get("skipped_reason") == "missing_listed_date":
                                exchange_result["catchup_stats"]["skipped_missing_listed_date"] += 1
                                update_results["catchup_stats"]["skipped_missing_listed_date"] += 1

                            if should_update:
                                fetch_coro = self.source_factory.get_daily_data(
                                    exchange,
                                    instrument["instrument_id"],
                                    instrument["symbol"],
                                    datetime.combine(fetch_start_date, datetime.min.time()),
                                    datetime.combine(end_date, datetime.max.time()),
                                    instrument_type=instrument.get("type", "stock"),
                                    source_symbol=instrument.get("source_symbol", ""),
                                )
                                data = (
                                    await asyncio.wait_for(
                                        fetch_coro, timeout=per_instrument_timeout_sec
                                    )
                                    if per_instrument_timeout_sec
                                    else await fetch_coro
                                )
                                prepared_data, rejected_count = (
                                    self.preparation.prepare_daily_quote_rows(
                                        data or [], instrument, batch_id=self.progress.batch_id
                                    )
                                )
                                source_diagnostic = getattr(
                                    self.source_factory, "last_daily_data_diagnostic", {}
                                )
                                if isinstance(source_diagnostic, dict) and source_diagnostic.get(
                                    "stale_source"
                                ):
                                    exchange_result["integrity_stats"]["stale_source"] += 1
                                    update_results["integrity_stats"]["stale_source"] += 1
                                if rejected_count:
                                    exchange_result["integrity_stats"]["quality_rejected"] += rejected_count
                                    update_results["integrity_stats"]["quality_rejected"] += rejected_count
                                if not prepared_data:
                                    master_exempt = instrument.get("trading_status") not in (None, 1)
                                    suspension_exempt = False
                                    if (
                                        not master_exempt
                                        and is_a_stock
                                        and instrument.get("type", "stock") == "stock"
                                        and not rejected_count
                                    ):
                                        suspension_exempt = (
                                            await self.preparation.is_latest_quote_suspended(
                                                instrument["instrument_id"], latest_date
                                            )
                                        )
                                    if master_exempt or suspension_exempt:
                                        exchange_result["integrity_stats"]["legitimate_no_quote"] += 1
                                        update_results["integrity_stats"]["legitimate_no_quote"] += 1
                                    else:
                                        exchange_result["integrity_stats"]["empty_unresolved"] += 1
                                        update_results["integrity_stats"]["empty_unresolved"] += 1
                                        self.preparation.adjust_daily_instrument_failure_counts(
                                            exchange_result, update_results, instrument, 1
                                        )
                                        _record_sample(
                                            "integrity_stats",
                                            exchange_result,
                                            {
                                                "instrument_id": instrument.get("instrument_id"),
                                                "symbol": instrument.get("symbol"),
                                                "exchange": exchange,
                                                "category": "empty_unresolved",
                                                "skipped_sources": list(
                                                    source_diagnostic.get("skipped_sources") or []
                                                )
                                                if isinstance(source_diagnostic, dict)
                                                else [],
                                                "probed_sources": list(
                                                    source_diagnostic.get("probed_sources") or []
                                                )
                                                if isinstance(source_diagnostic, dict)
                                                else [],
                                                "stale_source": bool(
                                                    isinstance(source_diagnostic, dict)
                                                    and source_diagnostic.get("stale_source")
                                                ),
                                                "transport_error": bool(
                                                    isinstance(source_diagnostic, dict)
                                                    and source_diagnostic.get("transport_error")
                                                ),
                                            },
                                        )
                                        if exchange in retry_config["exchanges"]:
                                            empty_unresolved_retries.append(
                                                {
                                                    "exchange": exchange,
                                                    "instrument": instrument,
                                                    "fetch_start_date": fetch_start_date,
                                                    "end_date": end_date,
                                                    "is_catchup": is_catchup,
                                                    "window": window,
                                                }
                                            )
                                    continue

                                write_stats, bar_filter = (
                                    await self.preparation.gate_and_save_daily_quotes(
                                        prepared_data,
                                        exchange=exchange,
                                        start_date=fetch_start_date,
                                        end_date=end_date,
                                        instrument_type=instrument.get("type", "stock"),
                                        return_stats=True,
                                        calendar_statuses=target_calendar_statuses,
                                    )
                                )
                                if bar_filter.rejected_count:
                                    exchange_result["integrity_stats"]["calendar_rejected_bars"] += bar_filter.rejected_count
                                    update_results["integrity_stats"]["calendar_rejected_bars"] += bar_filter.rejected_count
                                prepared_data = bar_filter.admitted
                                if not prepared_data:
                                    exchange_result["integrity_stats"]["empty_unresolved"] += 1
                                    update_results["integrity_stats"]["empty_unresolved"] += 1
                                    self.preparation.adjust_daily_instrument_failure_counts(
                                        exchange_result, update_results, instrument, 1
                                    )
                                    continue
                                if not isinstance(write_stats, dict):
                                    write_stats = {}
                                for stat_key in (
                                    "inserted",
                                    "changed",
                                    "unchanged",
                                    "skipped",
                                    "failed",
                                    "changelog_written",
                                ):
                                    val = int(write_stats.get(stat_key, 0) or 0)
                                    exchange_result["changelog_stats"][stat_key] += val
                                    update_results["changelog_stats"][stat_key] += val
                                if int(write_stats.get("failed", 0) or 0):
                                    raise RuntimeError(
                                        "daily quote persistence was incomplete: "
                                        f"failed={int(write_stats.get('failed') or 0)}"
                                    )
                                exchange_result["quotes_added"] += len(prepared_data)
                                update_results["total_quotes_added"] += len(prepared_data)
                                if is_catchup:
                                    exchange_result["catchup_stats"]["catchup_quotes_added"] += len(prepared_data)
                                    update_results["catchup_stats"]["catchup_quotes_added"] += len(prepared_data)
                                    counter_name = (
                                        "new_instrument_count"
                                        if window["reason"] == "new_instrument_catchup"
                                        else "short_gap_count"
                                    )
                                    exchange_result["catchup_stats"][counter_name] += 1
                                    update_results["catchup_stats"][counter_name] += 1
                                    if window.get("capped"):
                                        exchange_result["catchup_stats"]["capped_count"] += 1
                                        update_results["catchup_stats"]["capped_count"] += 1
                                    _record_sample(
                                        "catchup_stats",
                                        exchange_result,
                                        {
                                            "instrument_id": instrument.get("instrument_id"),
                                            "symbol": instrument.get("symbol"),
                                            "exchange": exchange,
                                            "reason": window["reason"],
                                            "listed_date": window["listed_date"].isoformat()
                                            if window.get("listed_date")
                                            else None,
                                            "latest_quote_date": window["latest_quote_date"].isoformat()
                                            if window.get("latest_quote_date")
                                            else None,
                                            "fetch_start_date": fetch_start_date.isoformat(),
                                            "end_date": end_date.isoformat(),
                                            "capped": bool(window.get("capped")),
                                            "quotes_added": len(prepared_data),
                                        },
                                    )
                                has_target_date = rows_cover_date(
                                    prepared_data,
                                    target_date,
                                    exchange=exchange,
                                    instrument_type=instrument.get("type", "stock"),
                                )
                                if not has_target_date:
                                    master_exempt = instrument.get("trading_status") not in (None, 1)
                                    suspension_exempt = False
                                    if (
                                        not master_exempt
                                        and is_a_stock
                                        and instrument.get("type", "stock") == "stock"
                                        and not rejected_count
                                    ):
                                        suspension_exempt = (
                                            await self.preparation.is_latest_quote_suspended(
                                                instrument["instrument_id"], latest_date
                                            )
                                        )
                                    if master_exempt or suspension_exempt:
                                        exchange_result["integrity_stats"]["legitimate_no_quote"] += 1
                                        update_results["integrity_stats"]["legitimate_no_quote"] += 1
                                    else:
                                        exchange_result["integrity_stats"]["empty_unresolved"] += 1
                                        update_results["integrity_stats"]["empty_unresolved"] += 1
                                        self.preparation.adjust_daily_instrument_failure_counts(
                                            exchange_result, update_results, instrument, 1
                                        )
                                        _record_sample(
                                            "integrity_stats",
                                            exchange_result,
                                            {
                                                "instrument_id": instrument.get("instrument_id"),
                                                "symbol": instrument.get("symbol"),
                                                "exchange": exchange,
                                                "category": "empty_unresolved",
                                                "target_date_missing": True,
                                                "quality_rejected": rejected_count,
                                                "skipped_sources": list(
                                                    source_diagnostic.get("skipped_sources") or []
                                                )
                                                if isinstance(source_diagnostic, dict)
                                                else [],
                                                "probed_sources": list(
                                                    source_diagnostic.get("probed_sources") or []
                                                )
                                                if isinstance(source_diagnostic, dict)
                                                else [],
                                                "stale_source": bool(
                                                    isinstance(source_diagnostic, dict)
                                                    and source_diagnostic.get("stale_source")
                                                ),
                                                "transport_error": bool(
                                                    isinstance(source_diagnostic, dict)
                                                    and source_diagnostic.get("transport_error")
                                                ),
                                            },
                                        )
                                        if exchange in retry_config["exchanges"]:
                                            empty_unresolved_retries.append(
                                                {
                                                    "exchange": exchange,
                                                    "instrument": instrument,
                                                    "fetch_start_date": fetch_start_date,
                                                    "end_date": end_date,
                                                    "is_catchup": is_catchup,
                                                    "window": window,
                                                }
                                            )
                                    continue
                                exchange_result["success_count"] += 1
                                update_results["success_count"] += 1

                            if instrument.get("type", "stock") == "stock" and (
                                is_a_stock or (data and len(data) > 0)
                            ):
                                stocks_needing_factors.append(
                                    {
                                        "instrument_id": instrument["instrument_id"],
                                        "symbol": instrument["symbol"],
                                        "start_date": factor_start_date,
                                        "end_date": end_date,
                                    }
                                )

                            now = datetime.now()
                            if (progress_log_every and idx % progress_log_every == 0) or (
                                progress_log_interval_sec
                                and (now - last_progress_log).total_seconds() >= progress_log_interval_sec
                            ):
                                qm_logger.info(
                                    "[QuoteMaintenance] Daily update progress %s: %s/%s",
                                    exchange,
                                    idx,
                                    total_instruments,
                                )
                                last_progress_log = now
                        except asyncio.TimeoutError:
                            self.preparation.adjust_daily_instrument_failure_counts(
                                exchange_result, update_results, instrument, 1
                            )
                        except Exception as exc:
                            qm_logger.error("Failed to update %s: %s", instrument.get("symbol"), exc)
                            self.preparation.adjust_daily_instrument_failure_counts(
                                exchange_result, update_results, instrument, 1
                            )

                    update_results["exchange_stats"][exchange] = exchange_result
                    if stocks_needing_factors:
                        factor_result = await self._run_factor_sync(
                            exchange, stocks_needing_factors, sync_reason="daily"
                        )
                        update_results.setdefault("factor_stats", {})[exchange] = factor_result
                        if run_factor_audit:
                            try:
                                await self._run_tdx_factor_audit(
                                    exchange, stocks_needing_factors, factor_result
                                )
                            except Exception as audit_exc:
                                qm_logger.warning(
                                    "Phase 2.5 tdx audit failed for %s (non-critical): %s",
                                    exchange,
                                    audit_exc,
                                )
                except Exception as exc:
                    qm_logger.error("Failed to update %s: %s", exchange, exc)
                    update_results["failure_count"] += 1
                    update_results["exchange_stats"][exchange] = {"error": str(exc)}

            if retry_config.get("enabled") and empty_unresolved_retries:
                runner = self._unresolved_retry_runner or self._retry_empty_unresolved_official_daily
                update_results["official_retry_stats"] = await runner(
                    candidates=empty_unresolved_retries,
                    update_results=update_results,
                    retry_config=retry_config,
                    per_instrument_timeout_sec=per_instrument_timeout_sec,
                    catchup_sample_limit=catchup_sample_limit,
                )
            update_results["integrity_stats"]["official_retry"] = update_results[
                "official_retry_stats"
            ]

            try:
                update_results["quote_composite_watermark"] = (
                    await self._record_composite_watermark(
                        target_date=target_date,
                        exchanges=exchanges,
                        update_results=update_results,
                    )
                )
            except Exception as wm_exc:
                qm_logger.error("Failed to persist composite watermark: %s", wm_exc)
                update_results["quote_composite_watermark"] = {
                    "status": "failed",
                    "reason": "watermark_persistence_failed",
                    "error": str(wm_exc),
                }

            update_report = await self._generate_daily_update_report(
                exchanges, target_date, update_results
            )
            if self.persist_reports:
                save_json_report(
                    update_report,
                    os.path.join(
                        self._resolved_reports_dir(),
                        f"daily_update_report_{target_date.isoformat()}.json",
                    ),
                )

            run_finished_at = get_shanghai_time()
            exec_status = (
                "failed"
                if update_results["failure_count"] > 0 and update_results["success_count"] == 0
                else ("partial" if update_results["failure_count"] > 0 else "success")
            )
            execution_result = ExecutionResult(
                job_name=master_governance_job_name,
                mode=SyncMode.INCREMENTAL,
                status=exec_status,
                counts={
                    "success_count": int(update_results["success_count"]),
                    "failure_count": int(update_results["failure_count"]),
                    "stock_failure_count": int(update_results["stock_failure_count"]),
                    "index_failure_count": int(update_results["index_failure_count"]),
                    "total_quotes_added": int(update_results["total_quotes_added"]),
                },
                started_at=run_started_at.isoformat(),
                finished_at=run_finished_at.isoformat(),
                elapsed_sec=round((run_finished_at - run_started_at).total_seconds(), 3),
                metadata={"target_date": target_date.isoformat(), "exchanges": list(exchanges)},
            )
            execution_result.add_pre_step(pre_step)
            update_results["execution_result"] = execution_result.to_dict()
            return update_results
        except Exception as exc:
            qm_logger.error("Daily data update failed: %s", exc)
            return {
                "success_count": 0,
                "failure_count": 0,
                "total_quotes_added": 0,
                "exchange_results": {},
                "error": str(exc),
            }


__all__ = ["QuoteMaintenanceService"]
