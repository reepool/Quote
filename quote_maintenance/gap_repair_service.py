"""Authoritative gap-detection and gap-repair service converging all 3 strategies.

Unifies:
- ``GapRepairStrategy.STANDARD``      (``DataManager.fill_data_gaps``)
- ``GapRepairStrategy.CHUNKED_RANGE`` (``scripts/smart_fill_gaps.py`` SQL ``LEAD()``)
- ``GapRepairStrategy.EXACT_DAILY``   (``scheduler/tasks.py:find_gap_and_repair`` & ``scripts/find_gap_and_repair.py``)

Zero imports of ``data_manager``, ``scheduler``, ``api``, ``main``, ``scripts``,
or ``utils.task_manager``.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from instrument_master_governance import build_master_governance_pre_step
from utils.date_utils import get_shanghai_time, normalize_date_range
from utils.sync_contracts import ExecutionResult, SyncMode

from .models import (
    DataGapInfo,
    DownloadProgress,
    GapRepairCommand,
    GapRepairStrategy,
    coerce_date,
    normalize_instrument_id,
)
from .quote_preparation import QuotePreparationService
from .gap_detection import GapDetectionMixin
from .repair_universe import RepairUniverseGovernor
from .reporting import generate_analysis_report

qm_logger = logging.getLogger("quote_maintenance.gap_repair")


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


class GapRepairService(GapDetectionMixin):
    """Single authoritative owner for quote gap detection, skip lists, and repairs."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        daily_quote_repo: Any = None,
        instrument_repo: Any = None,
        calendar_repo: Any = None,
        corporate_action_repo: Any = None,
        source_factory: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        config_manager: Any = None,
        preparation: Optional[QuotePreparationService] = None,
        repair_universe: Optional[RepairUniverseGovernor] = None,
        progress: Optional[DownloadProgress] = None,
        factor_sync_runner: Optional[Callable[..., Any]] = None,
        persist_adjustment_factor_batch: Optional[Callable[..., Any]] = None,
        single_gap_filler: Optional[Callable[..., Any]] = None,
        sleep_sec: Optional[float] = None,
    ) -> None:
        self.db_ops = db_ops
        self._explicit_daily_quote_repo = daily_quote_repo
        self._explicit_instrument_repo = instrument_repo
        self._explicit_calendar_repo = calendar_repo
        self._explicit_corporate_action_repo = corporate_action_repo
        self.daily_quote_repo = _resolve_narrow_repo(db_ops, "daily_quote_repo", daily_quote_repo)
        self.instrument_repo = _resolve_narrow_repo(db_ops, "instrument_repo", instrument_repo)
        self.calendar_repo = _resolve_narrow_repo(db_ops, "calendar_repo", calendar_repo)
        self.corporate_action_repo = _resolve_narrow_repo(
            db_ops, "corporate_action_repo", corporate_action_repo
        )
        self.source_factory = source_factory
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.config = config_manager
        self.progress = progress if progress is not None else DownloadProgress()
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
        )
        self._factor_sync_runner = factor_sync_runner
        self._persist_adjustment_factor_batch = persist_adjustment_factor_batch
        self._single_gap_filler = single_gap_filler
        self._sleep_sec = sleep_sec

    def _sync_collaborators(self) -> None:
        self.daily_quote_repo = _resolve_narrow_repo(
            self.db_ops, "daily_quote_repo", self._explicit_daily_quote_repo
        )
        self.instrument_repo = _resolve_narrow_repo(
            self.db_ops, "instrument_repo", self._explicit_instrument_repo
        )
        self.calendar_repo = _resolve_narrow_repo(
            self.db_ops, "calendar_repo", self._explicit_calendar_repo
        )
        self.corporate_action_repo = _resolve_narrow_repo(
            self.db_ops, "corporate_action_repo", self._explicit_corporate_action_repo
        )
        self.preparation.db_ops = self.db_ops
        self.preparation.source_factory = self.source_factory
        self.preparation.data_config = self.data_config
        self.preparation.progress = self.progress
        self.repair_universe.db_ops = self.db_ops
        self.repair_universe.data_config = self.data_config

    def _resolve_sleep(self, default_sec: float) -> float:
        return default_sec if self._sleep_sec is None else max(0.0, float(self._sleep_sec))

    def _get_nested_config(self, key: str, default: Any = None) -> Any:
        if self.config is None:
            return default
        getter = getattr(self.config, "get_nested", None)
        return getter(key, default) if callable(getter) else default

    async def execute(self, command: GapRepairCommand) -> Dict[str, Any]:
        """Dispatch gap repair according to ``command.strategy``."""
        strategy = (
            command.strategy
            if isinstance(command.strategy, GapRepairStrategy)
            else GapRepairStrategy(str(command.strategy).strip().lower())
        )
        exchanges = list(command.exchanges) if command.exchanges else None
        if strategy == GapRepairStrategy.STANDARD:
            return await self.fill_data_gaps(
                exchange=exchanges[0] if exchanges and len(exchanges) == 1 else None,
                exchanges=exchanges,
                severity_filter=command.severity_filter,
                start_date=command.start_date,
                end_date=command.end_date,
                instrument_ids=command.instrument_ids,
                instrument_types=command.instrument_types,
                gap_type_filter=command.gap_type_filter,
                max_gap_days=command.max_gap_days,
                dry_run=command.dry_run,
                repair_universe_mode=command.repair_universe_mode,
                override_lifecycle_filter=command.override_lifecycle_filter,
                repair_universe_limit=command.repair_universe_limit,
                force_current_master_refresh=command.force_current_master_refresh,
                current_master_refresh_scopes=command.current_master_refresh_scopes,
            )
        if strategy == GapRepairStrategy.CHUNKED_RANGE:
            return await self.run_smart_fill_gaps(
                min_gap_days=int(command.min_gap_days if command.min_gap_days is not None else 15),
                exchange=exchanges[0] if exchanges and len(exchanges) == 1 else None,
                exchanges=exchanges,
                instrument_types=command.instrument_types,
                instrument_ids=command.instrument_ids,
                batch_size=int(command.batch_size or 50),
                limit=command.limit,
                dry_run=command.dry_run,
            )
        if strategy == GapRepairStrategy.EXACT_DAILY:
            return await self.run_exact_gap_repair(
                exchanges=exchanges,
                start_date=command.start_date,
                end_date=command.end_date,
                instrument_ids=command.instrument_ids,
                instrument_types=command.instrument_types,
                severity_filter=command.severity_filter,
                gap_type_filter=command.gap_type_filter,
                min_gap_days=command.min_gap_days,
                max_gap_days=command.max_gap_days,
                limit=command.limit,
                dry_run=command.dry_run,
                skip_failed_segments=command.skip_failed_segments,
                skip_ttl_days=command.skip_ttl_days,
                hkex_max_gap_segments_per_instrument=command.hkex_max_gap_segments_per_instrument,
                hkex_max_missing_days_per_instrument=command.hkex_max_missing_days_per_instrument,
                repair_universe_mode=command.repair_universe_mode or "historical_backfill",
                override_lifecycle_filter=command.override_lifecycle_filter,
                repair_universe_limit=command.repair_universe_limit,
                force_current_master_refresh=command.force_current_master_refresh,
                current_master_refresh_scopes=command.current_master_refresh_scopes,
                max_no_data_failures_per_instrument=command.max_no_data_failures_per_instrument,
                max_index_no_data_failures_per_instrument=command.max_index_no_data_failures_per_instrument,
            )
        raise ValueError(f"Unsupported gap repair strategy: {command.strategy!r}")

    async def _sync_factors_for_range(
        self,
        exchange: str,
        instrument_id: str,
        symbol: str,
        start_dt: datetime,
        end_dt: datetime,
    ) -> None:
        if self._factor_sync_runner is not None:
            await self._factor_sync_runner(
                exchange,
                [
                    {
                        "instrument_id": instrument_id,
                        "symbol": symbol,
                        "start_date": start_dt.date(),
                        "end_date": end_dt.date(),
                    }
                ],
                skip_filter=True,
                sync_reason="gap_repair",
            )
            return
        factors = await self.source_factory.get_adjustment_factors(
            exchange, instrument_id, symbol, start_dt, end_dt
        )
        if not factors:
            return
        if self._persist_adjustment_factor_batch is not None:
            await self._persist_adjustment_factor_batch(exchange, factors)
        elif hasattr(self.corporate_action_repo, "save_adjustment_factors"):
            await self.corporate_action_repo.save_adjustment_factors(factors)

    async def fill_single_gap(self, gap: DataGapInfo) -> bool:
        """Fill one ``DataGapInfo`` segment through the unified calendar write guard."""
        if self._single_gap_filler is not None:
            return bool(await self._single_gap_filler(gap))
        self._sync_collaborators()
        try:
            instrument = await self.instrument_repo.get_instrument_info(instrument_id=gap.instrument_id)
            converted_id = None
            if not instrument:
                converted_id, _ = normalize_instrument_id(gap.instrument_id, exchange=gap.exchange)
                if converted_id and converted_id != gap.instrument_id:
                    instrument = await self.instrument_repo.get_instrument_info(instrument_id=converted_id)
            if not instrument and gap.symbol:
                instrument = await self.instrument_repo.get_instrument_info(symbol=gap.symbol)
            if not instrument:
                return False

            eligible, clipped_start, clipped_end, reason = (
                await self.repair_universe.is_gap_lifecycle_eligible(
                    gap, instrument, mode="historical_backfill"
                )
            )
            if not eligible:
                qm_logger.info(
                    "[GapRepair] Lifecycle-skipped %s %s~%s reason=%s",
                    gap.instrument_id,
                    gap.gap_start,
                    gap.gap_end,
                    reason,
                )
                return False

            eff_start = clipped_start or gap.gap_start
            eff_end = clipped_end or gap.gap_end
            start_dt = datetime.combine(eff_start, datetime.min.time())
            end_dt = datetime.combine(eff_end, datetime.max.time())
            source_id = (
                converted_id
                if converted_id and converted_id != gap.instrument_id
                else gap.instrument_id
            )
            quote_symbol = gap.symbol or instrument.get("symbol")

            data = await self.source_factory.get_daily_data(
                gap.exchange,
                source_id,
                quote_symbol,
                start_dt,
                end_dt,
                instrument_type=instrument.get("type", "stock"),
                source_symbol=instrument.get("source_symbol") or "",
            )
            if not data:
                return False

            target_dates = {d for d in (gap.missing_dates or []) if eff_start <= d <= eff_end}
            if not target_dates:
                cur = eff_start
                while cur <= eff_end:
                    target_dates.add(cur)
                    cur += timedelta(days=1)
            fetched_dates = {
                parsed
                for quote in data
                for parsed in [
                    coerce_date(
                        quote.get("time") or quote.get("date") or quote.get("trade_date")
                    )
                ]
                if parsed is not None
            }
            if target_dates and not target_dates.issubset(fetched_dates):
                return False

            if self.preparation.supports_strict_equity_calendar() and target_dates:
                from utils.equity_trading_calendar import (
                    assess_required_calendar_dates,
                    is_equity_calendar_exchange,
                )

                if is_equity_calendar_exchange(gap.exchange):
                    statuses = await self.preparation.resolve_equity_calendar_statuses(
                        gap.exchange, target_dates
                    )
                    assessment = assess_required_calendar_dates(gap.exchange, target_dates, statuses)
                    if assessment.has_calendar_blocker:
                        return False
                    target_dates = set(assessment.open_dates)

            for quote in data:
                quote["instrument_id"] = instrument.get("instrument_id")
            success, _filter = await self.preparation.gate_and_save_daily_quotes(
                data,
                exchange=gap.exchange,
                start_date=eff_start,
                end_date=eff_end,
                instrument_type=instrument.get("type", "stock"),
            )
            if not success:
                return False

            saved_dates = {
                coerce_date(d)
                for d in await self.daily_quote_repo.get_existing_data_dates(
                    instrument.get("instrument_id"), eff_start, eff_end
                )
            }
            saved_dates.discard(None)
            if target_dates and not target_dates.issubset(saved_dates):
                return False

            if instrument.get("type", "stock") == "stock":
                try:
                    await self._sync_factors_for_range(
                        gap.exchange,
                        instrument.get("instrument_id"),
                        instrument.get("source_symbol") or quote_symbol,
                        start_dt,
                        end_dt,
                    )
                except Exception as factor_exc:
                    qm_logger.debug(
                        "[GapRepair] Factor sync skipped for %s: %s", gap.instrument_id, factor_exc
                    )
            return True
        except Exception as exc:
            qm_logger.error("Failed to fill gap for %s: %s", gap.instrument_id, exc)
            return False

    async def fill_data_gaps(
        self,
        exchange: Optional[str] = None,
        severity_filter: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        instrument_ids: Optional[List[str]] = None,
        gap_type_filter: Optional[List[str]] = None,
        max_gap_days: Optional[int] = None,
        dry_run: bool = False,
        repair_universe_mode: Optional[str] = None,
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        force_current_master_refresh: bool = False,
        *,
        exchanges: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        current_master_refresh_scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Standard gap repair (``GapRepairStrategy.STANDARD``)."""
        self._sync_collaborators()
        started_at = get_shanghai_time()
        try:
            if end_date is None:
                end_date = date.today()
            from utils.config_manager import config_manager

            resolved_exchanges = (
                list(exchanges)
                if exchanges
                else ([exchange] if exchange else list(config_manager.get_exchange_rules().a_share_exchanges))
            )
            gap_result = await self.detect_data_gaps(
                resolved_exchanges,
                start_date,
                end_date,
                instrument_types=instrument_types,
                instrument_ids=instrument_ids,
                repair_universe_mode=repair_universe_mode,
                override_lifecycle_filter=override_lifecycle_filter,
                repair_universe_limit=repair_universe_limit,
                dry_run=dry_run,
                force_current_master_refresh=force_current_master_refresh,
                current_master_refresh_scopes=current_master_refresh_scopes,
                include_diagnostics=True,
            )
            all_gaps = gap_result["gaps"]
            selected = list(all_gaps)
            if severity_filter:
                selected = [g for g in selected if g.severity in severity_filter]
            if gap_type_filter:
                selected = [g for g in selected if g.gap_type in gap_type_filter]
            if max_gap_days is not None:
                selected = [g for g in selected if g.gap_days <= max_gap_days]

            filled_count = 0
            sleep_sec = self._resolve_sleep(1.0)
            for gap in selected:
                try:
                    if not dry_run and await self.fill_single_gap(gap):
                        filled_count += 1
                    if sleep_sec > 0:
                        await asyncio.sleep(sleep_sec)
                except Exception as exc:
                    qm_logger.error("Failed to fill gap for %s: %s", gap.instrument_id, exc)

            finished_at = get_shanghai_time()
            status = "dry_run" if dry_run else "success"
            exec_result = ExecutionResult(
                job_name="gap_repair_standard",
                mode=SyncMode.RECONCILE,
                status=status,
                counts={
                    "gaps_detected": len(all_gaps),
                    "gaps_selected": len(selected),
                    "filled_count": filled_count,
                },
                started_at=started_at.isoformat(),
                finished_at=finished_at.isoformat(),
                elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
                metadata={
                    "strategy": GapRepairStrategy.STANDARD.value,
                    "exchanges": resolved_exchanges,
                    "dry_run": dry_run,
                },
            )
            gov = gap_result.get("instrument_master_governance")
            if isinstance(gov, dict):
                exec_result.add_pre_step(build_master_governance_pre_step(gov))
            return {
                "status": "success",
                "dry_run": dry_run,
                "strategy": GapRepairStrategy.STANDARD.value,
                "gaps_detected": len(all_gaps),
                "gaps_selected": len(selected),
                "filled_count": filled_count,
                "repair_universe": gap_result.get("repair_universe", {}),
                "instrument_master_governance": gov,
                "execution_result": exec_result.to_dict(),
            }
        except Exception as exc:
            finished_at = get_shanghai_time()
            qm_logger.error("Data gap filling failed: %s", exc)
            exec_result = ExecutionResult(
                job_name="gap_repair_standard",
                mode=SyncMode.RECONCILE,
                status="failed",
                errors=[str(exc)],
                started_at=started_at.isoformat(),
                finished_at=finished_at.isoformat(),
                elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
                metadata={"strategy": GapRepairStrategy.STANDARD.value, "dry_run": dry_run},
            )
            return {
                "status": "error",
                "error": str(exc),
                "dry_run": dry_run,
                "strategy": GapRepairStrategy.STANDARD.value,
                "gaps_detected": 0,
                "gaps_selected": 0,
                "filled_count": 0,
                "execution_result": exec_result.to_dict(),
            }

    async def run_smart_fill_gaps(
        self,
        *,
        min_gap_days: int = 15,
        exchange: Optional[str] = None,
        exchanges: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        batch_size: int = 50,
        limit: Optional[int] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Chunked-range gap repair unified from ``scripts/smart_fill_gaps.py``."""
        self._sync_collaborators()
        started_at = get_shanghai_time()
        gaps = await self.scan_chunked_gaps(
            min_gap_days=min_gap_days,
            exchange=exchange,
            exchanges=exchanges,
            instrument_types=instrument_types,
            instrument_ids=instrument_ids,
            limit=limit,
        )
        stats: Dict[str, Any] = {
            "status": "dry_run" if dry_run else "success",
            "strategy": GapRepairStrategy.CHUNKED_RANGE.value,
            "dry_run": dry_run,
            "total_gaps": len(gaps),
            "filled": 0,
            "skipped": 0,
            "failed": 0,
            "total_records": 0,
            "calendar_rejected": 0,
            "gaps": gaps if dry_run else [],
        }

        if not dry_run:
            sleep_sec = self._resolve_sleep(0.3)
            for idx, gap in enumerate(gaps, 1):
                raw_id = gap["instrument_id"]
                ex = str(gap["exchange"] or "").upper()
                instrument_id, _ = normalize_instrument_id(raw_id, exchange=ex)
                symbol = gap["symbol"]
                inst_type = gap.get("type", "stock")
                gap_after = coerce_date(gap.get("gap_after_date"))
                gap_before = coerce_date(gap.get("gap_before_date"))
                if gap_after is None or gap_before is None:
                    stats["skipped"] += 1
                    continue
                start_d = gap_after + timedelta(days=1)
                end_d = gap_before - timedelta(days=1)
                if start_d > end_d:
                    stats["skipped"] += 1
                    continue
                start_dt = datetime.combine(start_d, datetime.min.time())
                end_dt = datetime.combine(end_d, datetime.max.time())
                try:
                    data = await self.source_factory.get_daily_data(
                        ex,
                        instrument_id,
                        symbol,
                        start_dt,
                        end_dt,
                        instrument_type=inst_type,
                        source_symbol=gap.get("source_symbol") or "",
                    )
                    if not data:
                        stats["skipped"] += 1
                        continue
                    for record in data:
                        record["instrument_id"] = instrument_id
                    write_stats, filter_res = await self.preparation.gate_and_save_daily_quotes(
                        data,
                        exchange=ex,
                        start_date=start_d,
                        end_date=end_d,
                        instrument_type=inst_type,
                        return_stats=True,
                    )
                    stats["calendar_rejected"] += int(filter_res.rejected_count or 0)
                    write_failed = (
                        int(write_stats.get("failed", 0) or 0)
                        if isinstance(write_stats, dict)
                        else (0 if write_stats else 1)
                    )
                    if write_failed or not filter_res.admitted:
                        if write_failed:
                            stats["failed"] += 1
                        else:
                            stats["skipped"] += 1
                        continue
                    stats["filled"] += 1
                    stats["total_records"] += len(filter_res.admitted)
                    if inst_type == "stock":
                        try:
                            await self._sync_factors_for_range(
                                ex, instrument_id, gap.get("source_symbol") or symbol, start_dt, end_dt
                            )
                        except Exception as fe:
                            qm_logger.warning("Factor sync failed for %s: %s", instrument_id, fe)
                except Exception as exc:
                    stats["failed"] += 1
                    qm_logger.error("Chunked gap fill failed for %s: %s", instrument_id, exc)
                if sleep_sec > 0:
                    if batch_size > 0 and idx % batch_size == 0:
                        await asyncio.sleep(sleep_sec * 3)
                    else:
                        await asyncio.sleep(sleep_sec)

        finished_at = get_shanghai_time()
        final_status = (
            "dry_run"
            if dry_run
            else (
                "failed"
                if stats["failed"] > 0 and stats["filled"] == 0
                else ("partial" if stats["failed"] > 0 else "success")
            )
        )
        stats["status"] = final_status
        exec_result = ExecutionResult(
            job_name="smart_fill_gaps",
            mode=SyncMode.RECONCILE,
            status=final_status,
            counts={
                "total_gaps": int(stats["total_gaps"]),
                "filled": int(stats["filled"]),
                "skipped": int(stats["skipped"]),
                "failed": int(stats["failed"]),
                "total_records": int(stats["total_records"]),
                "calendar_rejected": int(stats["calendar_rejected"]),
            },
            started_at=started_at.isoformat(),
            finished_at=finished_at.isoformat(),
            elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
            metadata={
                "strategy": GapRepairStrategy.CHUNKED_RANGE.value,
                "min_gap_days": int(min_gap_days),
                "dry_run": dry_run,
            },
        )
        stats["execution_result"] = exec_result.to_dict()
        return stats

    async def run_exact_gap_repair(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        instrument_ids: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        severity_filter: Optional[List[str]] = None,
        gap_type_filter: Optional[List[str]] = None,
        min_gap_days: Optional[int] = None,
        max_gap_days: Optional[int] = None,
        limit: Optional[int] = None,
        dry_run: bool = False,
        skip_failed_segments: bool = True,
        skip_ttl_days: int = 30,
        hkex_max_gap_segments_per_instrument: Optional[int] = 20,
        hkex_max_missing_days_per_instrument: Optional[int] = 60,
        repair_universe_mode: str = "historical_backfill",
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
        max_no_data_failures_per_instrument: Optional[int] = None,
        max_index_no_data_failures_per_instrument: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Exact daily gap repair unified from scheduler & ``scripts/find_gap_and_repair.py``."""
        self._sync_collaborators()
        started_at = get_shanghai_time()

        from utils.config_manager import config_manager

        resolved_exchanges = list(exchanges) if exchanges else list(
            self._get_nested_config(
                "data_config.market_presets.a_shares",
                config_manager.get_exchange_rules().a_share_exchanges,
            )
        )
        resolved_start = coerce_date(start_date) or date(2024, 1, 1)
        resolved_end = coerce_date(end_date) or date.today()
        effective_universe_limit = (
            repair_universe_limit if repair_universe_limit is not None else limit
        )

        gap_result = await self.detect_data_gaps(
            resolved_exchanges,
            resolved_start,
            resolved_end,
            instrument_types=instrument_types,
            instrument_ids=instrument_ids,
            repair_universe_mode=repair_universe_mode,
            override_lifecycle_filter=override_lifecycle_filter,
            repair_universe_limit=effective_universe_limit,
            dry_run=dry_run,
            force_current_master_refresh=force_current_master_refresh,
            current_master_refresh_scopes=current_master_refresh_scopes,
            include_diagnostics=True,
        )
        all_gaps: List[DataGapInfo] = gap_result["gaps"]
        repair_universe = gap_result.get("repair_universe", {})

        gaps_to_repair = list(all_gaps)
        if severity_filter:
            gaps_to_repair = [g for g in gaps_to_repair if g.severity in severity_filter]
        if gap_type_filter:
            gaps_to_repair = [g for g in gaps_to_repair if g.gap_type in gap_type_filter]
        if min_gap_days is not None:
            gaps_to_repair = [g for g in gaps_to_repair if g.gap_days >= min_gap_days]
        if max_gap_days is not None:
            gaps_to_repair = [g for g in gaps_to_repair if g.gap_days <= max_gap_days]

        gaps_to_repair, hkex_guard_details, hkex_guard_skipped = self.apply_hkex_gap_guard(
            gaps_to_repair,
            hkex_max_gap_segments_per_instrument,
            hkex_max_missing_days_per_instrument,
        )

        skip_set: Set[str] = set()
        if skip_failed_segments:
            skip_set = await self.load_gap_skip_set(ttl_days=skip_ttl_days)

        max_stock_fails = (
            int(max_no_data_failures_per_instrument)
            if max_no_data_failures_per_instrument is not None
            else int(
                self._get_nested_config(
                    "data_config.repair_universe_governance.max_no_data_failures_per_instrument",
                    3,
                )
                or 0
            )
        )
        max_index_fails = (
            int(max_index_no_data_failures_per_instrument)
            if max_index_no_data_failures_per_instrument is not None
            else int(
                self._get_nested_config(
                    "data_config.repair_universe_governance.max_index_no_data_failures_per_instrument",
                    1,
                )
                or 0
            )
        )

        repaired = 0
        failed = 0
        skipped_known_failures = 0
        skipped_after_no_data_failures = 0
        no_data_failures_by_instrument: Dict[str, int] = {}
        reportable_gaps: List[DataGapInfo] = []
        failure_details: List[Dict[str, Any]] = []
        sleep_sec = self._resolve_sleep(0.5)

        for gap in gaps_to_repair:
            if skip_failed_segments and self.is_gap_skipped(
                skip_set, gap.instrument_id, gap.gap_start, gap.gap_end
            ):
                skipped_known_failures += 1
                continue

            limit_for_inst = (
                max_index_fails
                if str(getattr(gap, "instrument_type", "") or "").lower() == "index"
                else max_stock_fails
            )
            if (
                not dry_run
                and limit_for_inst > 0
                and no_data_failures_by_instrument.get(gap.instrument_id, 0) >= limit_for_inst
            ):
                skipped_after_no_data_failures += 1
                if skip_failed_segments:
                    await self.record_gap_skip(
                        gap.instrument_id,
                        gap.gap_start,
                        gap.gap_end,
                        reason="instrument_no_data_failure_limit",
                    )
                    skip_set.add(
                        self.build_gap_skip_key(gap.instrument_id, gap.gap_start, gap.gap_end)
                    )
                continue

            reportable_gaps.append(gap)
            if dry_run:
                continue

            try:
                success = await self.fill_single_gap(gap)
                if success:
                    repaired += 1
                    no_data_failures_by_instrument[gap.instrument_id] = 0
                else:
                    no_data_failures_by_instrument[gap.instrument_id] = (
                        no_data_failures_by_instrument.get(gap.instrument_id, 0) + 1
                    )
                    if skip_failed_segments:
                        await self.record_gap_skip(
                            gap.instrument_id, gap.gap_start, gap.gap_end, reason="no_data"
                        )
                        skip_set.add(
                            self.build_gap_skip_key(gap.instrument_id, gap.gap_start, gap.gap_end)
                        )
                    failure_details.append(
                        {
                            "instrument_id": gap.instrument_id,
                            "exchange": gap.exchange,
                            "gap_start": gap.gap_start,
                            "gap_end": gap.gap_end,
                            "reason": "fill_returned_false",
                        }
                    )
                    failed += 1
            except Exception as gap_exc:
                if skip_failed_segments:
                    await self.record_gap_skip(
                        gap.instrument_id, gap.gap_start, gap.gap_end, reason="source_error"
                    )
                    skip_set.add(
                        self.build_gap_skip_key(gap.instrument_id, gap.gap_start, gap.gap_end)
                    )
                failure_details.append(
                    {
                        "instrument_id": gap.instrument_id,
                        "exchange": gap.exchange,
                        "gap_start": gap.gap_start,
                        "gap_end": gap.gap_end,
                        "reason": str(gap_exc),
                    }
                )
                failed += 1
            if sleep_sec > 0:
                await asyncio.sleep(sleep_sec)

        severity_distribution = dict(Counter(gap.severity for gap in reportable_gaps))
        affected_stocks = len({gap.instrument_id for gap in reportable_gaps})
        top_affected_stocks = self.get_top_affected_stocks(reportable_gaps, limit=10)
        repair_universe_degraded = bool(
            repair_universe.get("warnings") or repair_universe.get("errors")
        )
        finished_at = get_shanghai_time()
        exec_status = (
            "dry_run"
            if dry_run
            else ("success" if failed == 0 and not repair_universe_degraded else "partial")
        )
        report_status = (
            "success" if failed == 0 and not repair_universe_degraded else "warning"
        )
        exec_result = ExecutionResult(
            job_name="find_gap_and_repair",
            mode=SyncMode.RECONCILE,
            status=exec_status,
            counts={
                "detected_gaps": len(all_gaps),
                "candidate_gaps": len(gaps_to_repair),
                "reportable_gaps": len(reportable_gaps),
                "repaired_gaps": repaired,
                "failed_repairs": failed,
                "skipped_known_failures": skipped_known_failures,
                "skipped_after_no_data_failures": skipped_after_no_data_failures,
                "skipped_by_hkex_guard": hkex_guard_skipped,
                "lifecycle_skipped_instruments": int(
                    repair_universe.get("skipped_instrument_count", 0) or 0
                ),
                "lifecycle_skipped_gap_segments": int(
                    repair_universe.get("skipped_gap_segment_count", 0) or 0
                ),
                "lifecycle_skipped_missing_days": int(
                    repair_universe.get("skipped_missing_days", 0) or 0
                ),
            },
            started_at=started_at.isoformat(),
            finished_at=finished_at.isoformat(),
            elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
            metadata={
                "strategy": GapRepairStrategy.EXACT_DAILY.value,
                "exchanges": resolved_exchanges,
                "start_date": resolved_start.isoformat(),
                "end_date": resolved_end.isoformat(),
                "dry_run": dry_run,
            },
        )
        gov = gap_result.get("instrument_master_governance")
        if isinstance(gov, dict):
            exec_result.add_pre_step(build_master_governance_pre_step(gov))

        return {
            "name": "数据缺口检测与修复报告",
            "status": report_status,
            "strategy": GapRepairStrategy.EXACT_DAILY.value,
            "dry_run": dry_run,
            "total_gaps": len(reportable_gaps),
            "affected_stocks": affected_stocks,
            "severity_distribution": severity_distribution,
            "top_affected_stocks": top_affected_stocks,
            "summary": {
                "total_gaps": len(reportable_gaps),
                "affected_stocks": affected_stocks,
                "severity_distribution": severity_distribution,
                "detected_gaps": len(all_gaps),
                "candidate_gaps": len(gaps_to_repair),
                "reportable_gaps": len(reportable_gaps),
                "repaired_gaps": repaired,
                "failed_repairs": failed,
                "skipped_known_failures": skipped_known_failures,
                "skipped_after_no_data_failures": skipped_after_no_data_failures,
                "skipped_by_hkex_guard": hkex_guard_skipped,
                "lifecycle_skipped_instruments": repair_universe.get("skipped_instrument_count", 0),
                "lifecycle_skipped_gap_segments": repair_universe.get("skipped_gap_segment_count", 0),
                "lifecycle_skipped_missing_days": repair_universe.get("skipped_missing_days", 0),
            },
            "failure_details": failure_details[:50],
            "skipped_instruments": hkex_guard_details[:50],
            "repair_universe": repair_universe,
            "repair_universe_summary": self.repair_universe.format_repair_universe_summary(
                repair_universe
            ),
            "instrument_master_governance": gov,
            "filters": {
                "exchanges": resolved_exchanges,
                "start_date": resolved_start.isoformat(),
                "end_date": resolved_end.isoformat(),
                "instrument_ids": instrument_ids or [],
                "severity_filter": severity_filter,
                "gap_type_filter": gap_type_filter,
                "min_gap_days": min_gap_days,
                "max_gap_days": max_gap_days,
                "skip_failed_segments": skip_failed_segments,
                "skip_ttl_days": skip_ttl_days,
                "hkex_max_gap_segments_per_instrument": hkex_max_gap_segments_per_instrument,
                "hkex_max_missing_days_per_instrument": hkex_max_missing_days_per_instrument,
                "repair_universe_mode": repair_universe_mode,
                "override_lifecycle_filter": override_lifecycle_filter,
                "repair_universe_limit": effective_universe_limit,
                "force_current_master_refresh": force_current_master_refresh,
                "current_master_refresh_scopes": current_master_refresh_scopes,
            },
            "execution_result": exec_result.to_dict(),
        }


__all__ = ["GapRepairService"]
