"""Range backfill and unresolved daily retry mixin."""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from instrument_master_governance import build_master_governance_pre_step
from utils.date_utils import DateUtils, get_shanghai_time
from utils.sync_contracts import ExecutionResult, SyncMode

from .models import coerce_date, rows_cover_date
from .reporting import (
    empty_official_retry_stats,
    patch_integrity_sample,
    remove_integrity_sample,
)

qm_logger = logging.getLogger("quote_maintenance.range_backfill")


class RangeBackfillMixin:
    """Provides date-range backfill and end-of-run unresolved daily retry."""

    async def _retry_empty_unresolved_official_daily(
        self,
        *,
        candidates: List[Dict[str, Any]],
        update_results: Dict[str, Any],
        retry_config: Dict[str, Any],
        per_instrument_timeout_sec: Optional[int],
        catchup_sample_limit: int,
    ) -> Dict[str, Any]:
        stats = empty_official_retry_stats()
        if not candidates:
            return stats

        max_instruments = int(retry_config.get("max_instruments", 50) or 0)
        source_names = list(retry_config.get("sources") or ["primary"])
        stats["sources"] = list(source_names)
        ignore_coverage_breaker = bool(retry_config.get("ignore_coverage_breaker", True))
        if max_instruments <= 0 or not source_names:
            return stats

        to_retry = candidates[:max_instruments]
        stats["capped"] = len(candidates) > len(to_retry)
        retry_sf = (
            self._official_daily_retry_source_factory()
            if self._official_daily_retry_source_factory is not None
            else self.source_factory
        )

        for item in to_retry:
            instrument = item.get("instrument") or {}
            exchange = str(item.get("exchange") or instrument.get("exchange") or "").upper()
            exchange_result = (update_results.get("exchange_stats") or {}).get(exchange)
            instrument_id = instrument.get("instrument_id")
            symbol = instrument.get("symbol") or instrument_id
            if not isinstance(exchange_result, dict) or "error" in exchange_result:
                stats["still_unresolved"] += 1
                continue

            fetch_start_date = item.get("fetch_start_date")
            end_date = item.get("end_date")
            stats["attempted"] += 1
            try:
                coro = retry_sf.get_daily_data(
                    exchange,
                    instrument["instrument_id"],
                    instrument["symbol"],
                    datetime.combine(fetch_start_date, datetime.min.time()),
                    datetime.combine(end_date, datetime.max.time()),
                    instrument_type=instrument.get("type", "stock"),
                    source_symbol=instrument.get("source_symbol", ""),
                    source_names=source_names,
                    ignore_coverage_breaker=ignore_coverage_breaker,
                )
                data = (
                    await asyncio.wait_for(coro, timeout=per_instrument_timeout_sec)
                    if per_instrument_timeout_sec
                    else await coro
                )
            except asyncio.TimeoutError:
                stats["still_unresolved"] += 1
                patch_integrity_sample(
                    update_results["integrity_stats"], instrument_id, {"official_retry": "timeout"}
                )
                patch_integrity_sample(
                    exchange_result["integrity_stats"], instrument_id, {"official_retry": "timeout"}
                )
                continue
            except Exception:
                stats["still_unresolved"] += 1
                patch_integrity_sample(
                    update_results["integrity_stats"], instrument_id, {"official_retry": "error"}
                )
                patch_integrity_sample(
                    exchange_result["integrity_stats"], instrument_id, {"official_retry": "error"}
                )
                continue

            prepared_data, rejected_count = self.preparation.prepare_daily_quote_rows(
                data or [], instrument, batch_id=self.progress.batch_id
            )
            source_diagnostic = getattr(retry_sf, "last_daily_data_diagnostic", {})
            if rejected_count:
                exchange_result["integrity_stats"]["quality_rejected"] += rejected_count
                update_results["integrity_stats"]["quality_rejected"] += rejected_count
            if not prepared_data:
                stats["still_unresolved"] += 1
                retry_patch = {
                    "official_retry": "empty",
                    "stale_source": bool(
                        isinstance(source_diagnostic, dict) and source_diagnostic.get("stale_source")
                    ),
                    "transport_error": bool(
                        isinstance(source_diagnostic, dict)
                        and source_diagnostic.get("transport_error")
                    ),
                }
                patch_integrity_sample(update_results["integrity_stats"], instrument_id, retry_patch)
                patch_integrity_sample(exchange_result["integrity_stats"], instrument_id, retry_patch)
                continue

            write_stats, _retry_filter = await self.preparation.gate_and_save_daily_quotes(
                prepared_data,
                exchange=exchange,
                start_date=fetch_start_date,
                end_date=end_date,
                instrument_type=instrument.get("type", "stock"),
                return_stats=True,
            )
            if not isinstance(write_stats, dict):
                write_stats = {}
            if int(write_stats.get("failed", 0) or 0):
                stats["still_unresolved"] += 1
                patch_integrity_sample(
                    update_results["integrity_stats"],
                    instrument_id,
                    {"official_retry": "persist_failed"},
                )
                patch_integrity_sample(
                    exchange_result["integrity_stats"],
                    instrument_id,
                    {"official_retry": "persist_failed"},
                )
                continue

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

            if _retry_filter.rejected_count:
                exchange_result["integrity_stats"]["calendar_rejected_bars"] += _retry_filter.rejected_count
                update_results["integrity_stats"]["calendar_rejected_bars"] += _retry_filter.rejected_count
            admitted_rows = list(_retry_filter.admitted)
            if not admitted_rows or (
                end_date is not None
                and not rows_cover_date(
                    admitted_rows,
                    end_date,
                    exchange=exchange,
                    instrument_type=instrument.get("type", "stock"),
                )
            ):
                stats["still_unresolved"] += 1
                retry_reason = "empty" if not admitted_rows else "target_date_missing"
                retry_patch = {
                    "official_retry": retry_reason,
                    "stale_source": bool(
                        isinstance(source_diagnostic, dict) and source_diagnostic.get("stale_source")
                    ),
                    "transport_error": bool(
                        isinstance(source_diagnostic, dict)
                        and source_diagnostic.get("transport_error")
                    ),
                }
                if rejected_count:
                    retry_patch["quality_rejected"] = rejected_count
                patch_integrity_sample(update_results["integrity_stats"], instrument_id, retry_patch)
                patch_integrity_sample(exchange_result["integrity_stats"], instrument_id, retry_patch)
                continue

            quotes_added = len(admitted_rows)
            exchange_result["quotes_added"] += quotes_added
            update_results["total_quotes_added"] += quotes_added
            exchange_result["success_count"] += 1
            update_results["success_count"] += 1
            self.preparation.adjust_daily_instrument_failure_counts(
                exchange_result, update_results, instrument, -1
            )
            exchange_result["integrity_stats"]["empty_unresolved"] = max(
                0, exchange_result["integrity_stats"]["empty_unresolved"] - 1
            )
            update_results["integrity_stats"]["empty_unresolved"] = max(
                0, update_results["integrity_stats"]["empty_unresolved"] - 1
            )
            remove_integrity_sample(update_results["integrity_stats"], instrument_id)
            remove_integrity_sample(exchange_result["integrity_stats"], instrument_id)

            window = item.get("window") or {}
            if item.get("is_catchup"):
                counter_name = (
                    "new_instrument_count"
                    if window.get("reason") == "new_instrument_catchup"
                    else "short_gap_count"
                )
                exchange_result["catchup_stats"][counter_name] += 1
                update_results["catchup_stats"][counter_name] += 1
                exchange_result["catchup_stats"]["catchup_quotes_added"] += quotes_added
                update_results["catchup_stats"]["catchup_quotes_added"] += quotes_added
                if window.get("capped"):
                    exchange_result["catchup_stats"]["capped_count"] += 1
                    update_results["catchup_stats"]["capped_count"] += 1

            stats["recovered"] += 1
            stats["quotes_added"] += quotes_added
            if catchup_sample_limit > 0 and len(stats["recovered_samples"]) < catchup_sample_limit:
                stats["recovered_samples"].append(
                    {
                        "instrument_id": instrument_id,
                        "symbol": symbol,
                        "exchange": exchange,
                        "quotes_added": quotes_added,
                    }
                )
        return stats


    async def update_daily_data_range(
        self,
        exchanges: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        per_instrument_timeout_sec: Optional[int] = None,
        progress_log_every: int = 200,
        progress_log_interval_sec: int = 300,
        instrument_types: Optional[List[str]] = None,
        run_factor_audit: bool = False,
        repair_universe_mode: str = "historical_backfill",
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        instrument_date_ranges: Optional[Dict[str, Dict[str, Any]]] = None,
        sync_adjustment_factors: bool = True,
        factor_sync_reason: str = "daily",
        force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Authoritative date-range daily quote backfill (``SyncMode.BACKFILL``)."""
        self._sync_collaborators()
        if start_date is None or end_date is None:
            raise ValueError("start_date and end_date are required")
        if end_date < start_date:
            raise ValueError(f"end_date {end_date} is earlier than start_date {start_date}")

        if exchanges is None:
            from utils.config_manager import config_manager

            exchanges = list(config_manager.get_exchange_rules().a_share_exchanges)
        if instrument_types is None:
            instrument_types = self.data_config.get("instrument_types", ["stock", "index"])

        run_started_at = get_shanghai_time()
        master_sync_payload: Dict[str, Any] = {
            "status": "skipped",
            "reason": "range_backfill_uses_existing_master",
            "target_date": end_date.isoformat(),
            "exchanges": {},
            "warnings": [],
            "errors": [],
        }
        update_results: Dict[str, Any] = {
            "operation": "range_backfill",
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "success_count": 0,
            "failure_count": 0,
            "total_quotes_added": 0,
            "exchange_stats": {},
            "instrument_master_sync": master_sync_payload,
            "repair_universe": self.repair_universe.build_repair_universe_diagnostics(
                mode=self.repair_universe.normalize_repair_universe_mode(repair_universe_mode),
                start_date=start_date,
                end_date=end_date,
                override_lifecycle_filter=override_lifecycle_filter,
            ),
        }

        if force_current_master_refresh:
            refresh_types = self.repair_universe.instrument_types_for_governance_scopes(
                current_master_refresh_scopes,
                instrument_types or self.data_config.get("instrument_types", ["stock", "index"]),
            )
            governance = await self.repair_universe.run_repair_current_master_refresh(
                job_name="daily_data_backfill_range",
                exchanges=exchanges,
                instrument_types=refresh_types,
                target_date=end_date,
                scopes=current_master_refresh_scopes,
            )
            master_sync_payload = governance
            update_results["instrument_master_sync"] = governance
            update_results["instrument_master_governance"] = governance
            update_results["repair_universe"]["current_master_refresh"] = {
                "requested": True,
                "status": governance.get("status"),
                "scopes": current_master_refresh_scopes
                or [
                    child.get("scope")
                    for child in (governance.get("children") or [])
                    if isinstance(child, dict) and child.get("scope")
                ],
                "operator_requested": True,
            }

        pre_step = build_master_governance_pre_step(master_sync_payload)
        update_results["pre_steps"] = {pre_step.name: pre_step.to_dict()}

        for exchange in exchanges:
            try:
                if hasattr(self.db_ops, "get_repair_universe_instruments"):
                    raw_instruments = await self.db_ops.get_repair_universe_instruments(
                        exchange, instrument_types=instrument_types
                    )
                else:
                    raw_instruments = await self.db_ops.get_active_instruments(
                        exchange, instrument_types=instrument_types, tradable_only=True
                    )
                instruments, repair_diag = await self.repair_universe.filter_repair_universe(
                    raw_instruments,
                    start_date=start_date,
                    end_date=end_date,
                    mode=repair_universe_mode,
                    instrument_ids=instrument_ids,
                    override_lifecycle_filter=override_lifecycle_filter,
                    limit=repair_universe_limit,
                )
                self.repair_universe.merge_repair_universe_diagnostics(
                    update_results["repair_universe"], repair_diag
                )

                exchange_result: Dict[str, Any] = {
                    "success_count": 0,
                    "failure_count": 0,
                    "quotes_added": 0,
                    "raw_total_instruments": len(raw_instruments),
                    "total_instruments": len(instruments),
                    "skipped_not_listed": 0,
                    "repair_universe": repair_diag,
                    "calendar_blockers": [],
                }

                range_calendar_statuses = None
                if self.preparation.supports_strict_equity_calendar():
                    from utils.equity_trading_calendar import (
                        assess_required_calendar_dates,
                        enumerate_calendar_dates,
                        is_equity_calendar_exchange,
                    )

                    if is_equity_calendar_exchange(exchange):
                        business_dates = enumerate_calendar_dates(start_date, end_date)
                        range_calendar_statuses = (
                            await self.preparation.resolve_equity_calendar_statuses(
                                exchange, business_dates
                            )
                        )
                        range_assessment = assess_required_calendar_dates(
                            exchange, business_dates, range_calendar_statuses
                        )
                        if range_assessment.has_calendar_blocker:
                            exchange_result["calendar_blockers"] = list(range_assessment.blockers)
                            update_results.setdefault("calendar_blockers", []).extend(
                                range_assessment.blockers
                            )

                from utils.config_manager import config_manager

                is_a_stock = exchange in config_manager.get_exchange_rules().a_share_exchanges
                range_fetch_start = (
                    start_date - timedelta(days=1)
                    if is_a_stock
                    else DateUtils.get_previous_trading_day(exchange, start_date)
                )
                last_progress_log = datetime.now()
                stocks_needing_factors: List[Dict[str, Any]] = []

                for idx, instrument in enumerate(instruments, start=1):
                    try:
                        listed_date = coerce_date(instrument.get("listed_date"))
                        if listed_date and listed_date > end_date:
                            exchange_result["skipped_not_listed"] += 1
                            continue

                        query_start = range_fetch_start
                        repair_start = coerce_date(instrument.get("_repair_start_date"))
                        repair_end = coerce_date(instrument.get("_repair_end_date")) or end_date
                        frozen_range = (instrument_date_ranges or {}).get(
                            instrument.get("instrument_id")
                        ) or {}
                        repair_start = coerce_date(frozen_range.get("start_date")) or repair_start
                        repair_end = coerce_date(frozen_range.get("end_date")) or repair_end
                        if listed_date and listed_date > query_start:
                            query_start = listed_date
                        if repair_start and repair_start > query_start:
                            query_start = repair_start
                        query_end = min(end_date, repair_end)
                        if query_start > query_end:
                            exchange_result["skipped_not_listed"] += 1
                            continue

                        fetch_coro = self.source_factory.get_daily_data(
                            exchange,
                            instrument["instrument_id"],
                            instrument["symbol"],
                            datetime.combine(query_start, datetime.min.time()),
                            datetime.combine(query_end, datetime.max.time()),
                            instrument_type=instrument.get("type", "stock"),
                            source_symbol=instrument.get("source_symbol", ""),
                        )
                        data = (
                            await asyncio.wait_for(fetch_coro, timeout=per_instrument_timeout_sec)
                            if per_instrument_timeout_sec
                            else await fetch_coro
                        )
                        if data:
                            _ok, range_filter = await self.preparation.gate_and_save_daily_quotes(
                                data,
                                exchange=exchange,
                                start_date=query_start,
                                end_date=query_end,
                                instrument_type=instrument.get("type", "stock"),
                                calendar_statuses=range_calendar_statuses,
                            )
                            exchange_result["quotes_added"] += len(range_filter.admitted)
                            update_results["total_quotes_added"] += len(range_filter.admitted)

                        exchange_result["success_count"] += 1
                        update_results["success_count"] += 1

                        if instrument.get("type", "stock") == "stock" and (
                            is_a_stock or (data and len(data) > 0)
                        ):
                            stocks_needing_factors.append(
                                {
                                    "instrument_id": instrument["instrument_id"],
                                    "symbol": instrument["symbol"],
                                    "start_date": query_start,
                                    "end_date": query_end,
                                }
                            )

                        now = datetime.now()
                        if (progress_log_every and idx % progress_log_every == 0) or (
                            progress_log_interval_sec
                            and (now - last_progress_log).total_seconds() >= progress_log_interval_sec
                        ):
                            qm_logger.info(
                                "[QuoteMaintenance] Range backfill progress %s: %s/%s",
                                exchange,
                                idx,
                                len(instruments),
                            )
                            last_progress_log = now
                    except asyncio.TimeoutError:
                        exchange_result["failure_count"] += 1
                        update_results["failure_count"] += 1
                    except Exception as exc:
                        qm_logger.error("Range backfill failed for %s: %s", instrument.get("symbol"), exc)
                        exchange_result["failure_count"] += 1
                        update_results["failure_count"] += 1

                update_results["exchange_stats"][exchange] = exchange_result
                if sync_adjustment_factors and stocks_needing_factors:
                    factor_result = await self._run_factor_sync(
                        exchange,
                        stocks_needing_factors,
                        skip_filter=factor_sync_reason != "daily",
                        sync_reason=factor_sync_reason,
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
                qm_logger.error("Range backfill failed for %s: %s", exchange, exc)
                update_results["failure_count"] += 1
                update_results["exchange_stats"][exchange] = {"error": str(exc)}

        run_finished_at = get_shanghai_time()
        exec_status = (
            "failed"
            if update_results["failure_count"] > 0 and update_results["success_count"] == 0
            else ("partial" if update_results["failure_count"] > 0 else "success")
        )
        execution_result = ExecutionResult(
            job_name="daily_data_backfill_range",
            mode=SyncMode.BACKFILL,
            status=exec_status,
            counts={
                "success_count": int(update_results["success_count"]),
                "failure_count": int(update_results["failure_count"]),
                "total_quotes_added": int(update_results["total_quotes_added"]),
            },
            started_at=run_started_at.isoformat(),
            finished_at=run_finished_at.isoformat(),
            elapsed_sec=round((run_finished_at - run_started_at).total_seconds(), 3),
            metadata={
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "exchanges": list(exchanges),
                "repair_universe_mode": repair_universe_mode,
            },
        )
        execution_result.add_pre_step(pre_step)
        update_results["execution_result"] = execution_result.to_dict()
        return update_results

__all__ = ["RangeBackfillMixin"]
