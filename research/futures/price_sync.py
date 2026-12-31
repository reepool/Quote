"""Futures market-data sync orchestration and bar normalization."""

from __future__ import annotations

import asyncio
import time

from dataclasses import replace
from datetime import (
    date,
    datetime,
    timedelta,
)
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
)

from research.futures.calendar_backfill import FuturesOfficialCalendarBackfillService
from research.futures.calendar_governance import FuturesTradingDayGovernanceService
from research.futures.constants import logger
from research.futures.models import (
    FuturesBar,
    FuturesContinuousMapping,
    FuturesContract,
    FuturesContractBar,
    FuturesSeries,
)
from research.futures.policies import (
    _date_key,
    _empty_futures_write_result,
    _first_value,
    _float_or_none,
    _futures_publication_context,
    _futures_publication_cutoff_at,
    _hash_payload,
    _load_futures_publication_policy,
    _merge_futures_write_result,
    _quality_at_least,
    _quality_flag,
    _series_lifecycle_exclusion,
    _series_lifecycle_filter,
)
from research.futures.registry import default_futures_registry
from research.futures.repository import FuturesStorageManager
from research.futures.spreads_and_cycle import FuturesDiagnosticsService
from research.futures.universe import FuturesUniverseSelector
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time


class FuturesMarketDataSyncService:
    """Synchronize futures bars from configured providers into futures.db."""

    def __init__(
        self,
        storage: FuturesStorageManager,
        research_config: ResearchConfig,
        *,
        now_provider: Callable[[], datetime] = get_shanghai_time,
        official_provider: Optional[Any] = None,
    ):
        self.storage = storage
        self.research_config = research_config
        self.now_provider = now_provider
        self.official_provider = official_provider
        self.module_cfg = research_config.modules.get("commodity_market_data", {})
        _, self.publication_policy = _load_futures_publication_policy(self.module_cfg)
        sync_cfg = self.module_cfg.get("market_data_sync", {}) if isinstance(self.module_cfg, dict) else {}
        try:
            self.progress_log_every = max(1, int(sync_cfg.get("progress_log_every", 250)))
        except (TypeError, ValueError):
            self.progress_log_every = 250
        try:
            self.heartbeat_every_seconds = max(5.0, float(sync_cfg.get("heartbeat_every_seconds", 60)))
        except (TypeError, ValueError):
            self.heartbeat_every_seconds = 60.0

    def _with_publication_state(
        self,
        bar: FuturesBar | FuturesContractBar,
        *,
        exchange: str,
        run_at: datetime,
        ingestion_run_id: Optional[int],
    ) -> FuturesBar | FuturesContractBar:
        publication = _futures_publication_context(
            exchange,
            self.publication_policy,
            run_at,
        )
        trade_date = _date_key(bar.trade_date)
        publication_eligible = trade_date <= publication["publication_as_of_date"]
        has_final_values = (
            bar.close is not None
            and str(bar.quality_flag or "").lower() != "partial"
        )
        publication_state = (
            "final" if publication_eligible and has_final_values else "provisional"
        )
        cutoff_at = _futures_publication_cutoff_at(
            trade_date,
            timezone_name=publication["timezone"],
            cutoff=publication["publication_cutoff"],
        )
        metadata = {
            **dict(bar.metadata or {}),
            "publication_state": publication_state,
            "acquired_at": publication["local_run_at"],
            "publication_timezone": publication["timezone"],
            "publication_cutoff": publication["publication_cutoff"],
            "publication_cutoff_at": cutoff_at.isoformat(),
            "publication_eligible": publication_eligible,
        }
        if publication_state == "final":
            metadata.update(
                {
                    "final_verified_at": publication["local_run_at"],
                    "final_verified_run_id": ingestion_run_id,
                    "finalization_reason": "publication_eligible_complete_payload",
                }
            )
        else:
            metadata["finalization_reason"] = (
                "before_publication_cutoff"
                if not publication_eligible
                else "incomplete_final_fields"
            )
        return replace(bar, metadata=metadata)

    def _low_quality_calendar_ranges(
        self,
        *,
        exchanges: Sequence[str],
        start_date: Optional[str],
        end_date: Optional[str],
        minimum_quality: str,
    ) -> List[Dict[str, str]]:
        if not start_date or not end_date:
            return []
        start = date.fromisoformat(_date_key(start_date))
        end = date.fromisoformat(_date_key(end_date))
        if start > end:
            return []
        ranges: List[Dict[str, str]] = []
        for exchange in exchanges:
            rows = self.storage.list_calendar_days(
                exchange=exchange,
                start_date=start.isoformat(),
                end_date=end.isoformat(),
            )
            row_map = {str(row.get("trade_date")): row for row in rows}
            current = start
            range_start: Optional[str] = None
            previous_bad: Optional[str] = None
            while current <= end:
                key = current.isoformat()
                row = row_map.get(key)
                quality = str((row or {}).get("quality_flag") or "missing")
                is_bad = not _quality_at_least(quality, minimum_quality)
                if is_bad and range_start is None:
                    range_start = key
                if not is_bad and range_start is not None and previous_bad is not None:
                    ranges.append({"exchange": exchange, "start_date": range_start, "end_date": previous_bad})
                    range_start = None
                if is_bad:
                    previous_bad = key
                current += timedelta(days=1)
            if range_start is not None and previous_bad is not None:
                ranges.append({"exchange": exchange, "start_date": range_start, "end_date": previous_bad})
        return ranges

    def _auto_backfill_official_calendar(
        self,
        *,
        exchanges: Sequence[str],
        start_date: Optional[str],
        end_date: Optional[str],
        minimum_quality: str,
    ) -> Dict[str, Any]:
        ranges = self._low_quality_calendar_ranges(
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
            minimum_quality=minimum_quality,
        )
        if not ranges:
            return {"attempted": False, "ranges": [], "results": []}
        service = FuturesOfficialCalendarBackfillService(
            self.storage,
            self.research_config,
            self.module_cfg,
        )
        results = []
        for item in ranges:
            logger.info(
                "[FuturesMarketDataSync] auto official calendar backfill exchange=%s start=%s end=%s minimum_quality=%s",
                item["exchange"],
                item["start_date"],
                item["end_date"],
                minimum_quality,
            )
            result = service.run(
                exchanges=[item["exchange"]],
                start_date=item["start_date"],
                end_date=item["end_date"],
                dry_run=False,
            )
            results.append(
                {
                    "exchange": item["exchange"],
                    "start_date": item["start_date"],
                    "end_date": item["end_date"],
                    "status": result.get("status"),
                    "totals": result.get("totals") or {},
                    "blockers": result.get("blockers") or [],
                    "warnings": result.get("warnings") or [],
                }
            )
        return {
            "attempted": True,
            "minimum_quality": minimum_quality,
            "ranges": ranges,
            "results": results,
            "status": "success" if all(item.get("status") == "success" for item in results) else "blocked",
        }

    def _build_exchange_completeness(
        self,
        *,
        target_series: Sequence[FuturesSeries],
        series_results: Sequence[Mapping[str, Any]],
        calendar_gate: Mapping[str, Any],
        dry_run: bool,
        governance_blocked: bool = False,
    ) -> Dict[str, Dict[str, Any]]:
        series_by_exchange: Dict[str, List[FuturesSeries]] = {}
        for item in target_series:
            exchange = str(item.instrument_id).split(".")[-1].upper()
            series_by_exchange.setdefault(exchange, []).append(item)
        result_by_series = {
            str(item.get("series_id")): item for item in series_results if item.get("series_id")
        }
        calendar_diagnostics = calendar_gate.get("exchange_diagnostics") or {}
        target_dates_by_exchange = calendar_gate.get("target_dates_by_exchange") or {}
        outcomes: Dict[str, Dict[str, Any]] = {}
        for exchange, scoped_series in sorted(series_by_exchange.items()):
            governance_diagnostic = calendar_diagnostics.get(exchange) or {}
            publication_timezone = str(
                governance_diagnostic.get("publication_timezone")
                or self.publication_policy[exchange]["timezone"]
            )
            publication_cutoff = str(
                governance_diagnostic.get("publication_cutoff")
                or self.publication_policy[exchange]["cutoff"]
            )
            governed_dates = sorted(
                str(item) for item in target_dates_by_exchange.get(exchange, []) if item
            )
            required_dates: set[str] = set()
            lifecycle_skips = 0
            failed_series: List[str] = []
            if governance_blocked:
                required_dates.update(governed_dates)
            else:
                for series in scoped_series:
                    series_result = result_by_series.get(series.series_id) or {}
                    if str(series_result.get("status") or "") == "failed":
                        failed_series.append(series.series_id)
                    if str(series_result.get("status") or "") in {
                        "lifecycle_skip",
                        "calendar_skip",
                    }:
                        lifecycle_skips += 1
                        continue
                    required_dates.update(
                        str(item)
                        for item in series_result.get("target_trade_dates") or []
                        if item
                    )
            scoped_series_ids = [item.series_id for item in scoped_series]
            if governed_dates:
                bounded_coverage = self.storage.get_exchange_price_coverage(
                    exchange,
                    start_date=governed_dates[0],
                    end_date=governed_dates[-1],
                    series_ids=scoped_series_ids,
                    publication_timezone=publication_timezone,
                    publication_cutoff=publication_cutoff,
                )
            else:
                bounded_coverage = {
                    "covered_dates": [],
                    "finalized_dates": [],
                    "provisional_dates": [],
                    "series_count_by_date": {},
                }
            all_coverage = self.storage.get_exchange_price_coverage(
                exchange,
                series_ids=scoped_series_ids,
                publication_timezone=publication_timezone,
                publication_cutoff=publication_cutoff,
            )
            covered_dates = set(bounded_coverage.get("covered_dates") or [])
            finalized_covered_dates = set(bounded_coverage.get("finalized_dates") or [])
            provisional_covered_dates = set(bounded_coverage.get("provisional_dates") or [])
            missing_dates = sorted(required_dates - covered_dates)
            stale_provisional_dates = sorted(
                required_dates & provisional_covered_dates - finalized_covered_dates
            )
            blockers = list(governance_diagnostic.get("blockers") or [])
            blockers.extend(
                f"missing_price_coverage:{exchange}:{trade_date}"
                for trade_date in missing_dates
            )
            blockers.extend(
                f"stale_provisional_price_coverage:{exchange}:{trade_date}"
                for trade_date in stale_provisional_dates
            )
            blockers.extend(
                f"provider_failure:{exchange}:{series_id}"
                for series_id in failed_series
            )
            if governance_blocked and not blockers:
                blockers.append(f"trading_day_governance_blocked:{exchange}")
            status = "blocked" if governance_blocked else ("partial" if blockers else "success")
            exchange_write_semantics = _empty_futures_write_result()
            for series in scoped_series:
                series_result = result_by_series.get(series.series_id) or {}
                _merge_futures_write_result(
                    exchange_write_semantics,
                    series_result.get("write_result") or {},
                )
            outcomes[exchange] = {
                "exchange": exchange,
                "status": status,
                "requested_start_date": governance_diagnostic.get("requested_start_date"),
                "requested_end_date": governance_diagnostic.get("requested_end_date"),
                "publication_cutoff": governance_diagnostic.get("publication_cutoff"),
                "publication_timezone": governance_diagnostic.get("publication_timezone"),
                "publication_as_of_date": governance_diagnostic.get("publication_as_of_date"),
                "governed_target_dates": governed_dates,
                "required_target_dates": sorted(required_dates),
                "expected_latest_trading_date": governance_diagnostic.get(
                    "expected_latest_trading_date"
                ),
                "actual_latest_price_date": all_coverage.get("actual_latest_price_date"),
                "finalized_latest_price_date": all_coverage.get(
                    "finalized_latest_price_date"
                ),
                "finalized_covered_dates": sorted(finalized_covered_dates),
                "remaining_provisional_dates": stale_provisional_dates,
                "current_run_finalized_dates": list(
                    exchange_write_semantics.get("finalized_dates") or []
                ),
                "repaired_dates": list(governance_diagnostic.get("repaired_dates") or []),
                "remaining_missing_dates": missing_dates,
                "lifecycle_skipped_series": lifecycle_skips,
                "write_semantics": exchange_write_semantics,
                "blockers": sorted(set(blockers)),
                "warnings": list(governance_diagnostic.get("warnings") or []),
                "dry_run": dry_run,
            }
        return outcomes

    async def sync(
        self,
        *,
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
    ) -> Dict[str, Any]:
        registry = default_futures_registry(self.module_cfg)
        self.storage.upsert_categories(registry.get("categories", []))
        self.storage.upsert_instruments_and_series(
            registry["instruments"],
            registry["series"],
        )
        self.storage.upsert_source_manifests(registry.get("source_manifests", []))
        universe_selector = FuturesUniverseSelector(self.module_cfg, self.storage)
        scope_selection = universe_selector.resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )
        if scope_selection.blockers:
            result = {
                "status": "blocked",
                "run_id": None,
                "totals": {
                    "inserted": 0,
                    "changed": 0,
                    "unchanged": 0,
                    "changelog_written": 0,
                    "failed": 0,
                    "calendar_skipped": 0,
                    "provider_empty_on_trading_day": 0,
                    "fetched_rows": 0,
                    "would_write_price_bars": 0,
                },
                "source_selection": {},
                "scope_selection": scope_selection.as_dict(),
                "trading_day_governance": {},
                "series": [],
                "reason": "; ".join(scope_selection.blockers),
            }
            return result
        run_at = self.now_provider()
        governance = FuturesTradingDayGovernanceService(
            self.storage,
            self.module_cfg,
            now_provider=lambda: run_at,
        )
        selected_series_ids = {item.upper() for item in scope_selection.series_ids}
        target_series = [
            item for item in universe_selector.series
            if item.active and item.series_id.upper() in selected_series_ids
        ]
        instrument_by_id = {
            item.instrument_id.upper(): item
            for item in universe_selector.instruments
        }
        contract_observed_windows = self.storage.get_contract_observed_windows(
            [item.instrument_id for item in target_series]
        )
        target_exchanges = sorted(
            {
                str(item.instrument_id).split(".")[-1].upper()
                for item in target_series
                if item.instrument_id
            }
        )
        market_sync_cfg = self.module_cfg.get("market_data_sync") or {}
        allow_estimated_calendar_bootstrap = bool(
            market_sync_cfg.get("allow_estimated_calendar_bootstrap")
            or market_sync_cfg.get("allow_estimated_calendar_bootstrap_on_write")
        )
        if allow_estimated_calendar_bootstrap:
            governance.bootstrap_estimated_calendar(
                exchanges=target_exchanges,
                start_date=start_date,
                end_date=end_date,
            )
        purpose = "backfill" if start_date and end_date else "sync"
        calendar_expansion = governance.expand_target_dates(
            exchanges=target_exchanges,
            start_date=start_date,
            end_date=end_date,
            purpose=purpose,
            dry_run=dry_run,
        )
        enforce_verified_calendar = bool(self.module_cfg.get("trading_day_governance"))
        minimum_quality_floor = (
            "backfilled_verified"
            if (not dry_run and enforce_verified_calendar)
            else None
        )
        calendar_gate = governance.validate_quality_gate(
            calendar_expansion,
            dry_run=dry_run,
            purpose=purpose,
            minimum_quality_floor=minimum_quality_floor,
        )
        auto_calendar_backfill: Dict[str, Any] = {"attempted": False, "ranges": [], "results": []}
        if (
            not dry_run
            and minimum_quality_floor
            and calendar_gate.get("status") == "blocked"
            and start_date
            and end_date
        ):
            auto_calendar_backfill = self._auto_backfill_official_calendar(
                exchanges=target_exchanges,
                start_date=start_date,
                end_date=end_date,
                minimum_quality=minimum_quality_floor,
            )
            calendar_expansion = governance.expand_target_dates(
                exchanges=target_exchanges,
                start_date=start_date,
                end_date=end_date,
                purpose=purpose,
                dry_run=dry_run,
            )
            calendar_gate = governance.validate_quality_gate(
                calendar_expansion,
                dry_run=dry_run,
                purpose=purpose,
                minimum_quality_floor=minimum_quality_floor,
            )
            calendar_gate["auto_official_calendar_backfill"] = auto_calendar_backfill
        run_id = self.storage.start_ingestion_run(
            job_name="futures_market_data_sync",
            source="futures_source_router",
            mode=mode,
            metadata={
                "scope_selection": scope_selection.as_dict(),
                "series_ids": series_ids or [],
                "scope_id": scope_id,
                "scope_ids": scope_ids or [],
                "exchanges": exchanges or [],
                "categories": categories or [],
                "instrument_ids": instrument_ids or [],
                "series_types": series_types or [],
                "start_date": start_date,
                "end_date": end_date,
                "preferred_order": self.module_cfg.get("sources", {}).get("preferred_order")
                or ["exchange_official", "akshare_futures"],
                "trading_day_governance": {
                    "status": calendar_gate.get("status"),
                    "minimum_quality": calendar_gate.get("minimum_quality"),
                    "target_date_count": calendar_gate.get("target_date_count"),
                    "skipped_date_count": calendar_gate.get("skipped_date_count"),
                    "blockers": calendar_gate.get("blockers") or [],
                    "warnings": calendar_gate.get("warnings") or [],
                    "auto_official_calendar_backfill": auto_calendar_backfill,
                },
            },
        )
        logger.info(
            "[FuturesMarketDataSync] started run_id=%s exchanges=%s series=%s start=%s end=%s "
            "dry_run=%s target_dates=%s calendar_status=%s",
            run_id,
            target_exchanges,
            len(target_series),
            start_date,
            end_date,
            dry_run,
            calendar_gate.get("target_date_count"),
            calendar_gate.get("status"),
        )
        if calendar_gate.get("status") == "blocked" and not dry_run:
            exchange_completeness = self._build_exchange_completeness(
                target_series=target_series,
                series_results=[],
                calendar_gate=calendar_gate,
                dry_run=dry_run,
                governance_blocked=True,
            )
            result = {
                "status": "blocked",
                "run_id": run_id,
                "totals": {
                    "inserted": 0,
                    "changed": 0,
                    "unchanged": 0,
                    "failed": 0,
                    "calendar_skipped": calendar_gate.get("skipped_date_count", 0),
                    "provider_empty_on_trading_day": 0,
                },
                "source_selection": {},
                "scope_selection": scope_selection.as_dict(),
                "trading_day_governance": calendar_gate,
                "exchange_completeness": exchange_completeness,
                "series": [],
                "reason": "; ".join(calendar_gate.get("blockers") or ["trading_day_governance_blocked"]),
            }
            self.storage.finish_ingestion_run(run_id, status="blocked", metadata=result)
            return result
        totals = {
            **_empty_futures_write_result(),
            "failed": 0,
            "calendar_skipped": calendar_gate.get("skipped_date_count", 0),
            "provider_empty_on_trading_day": 0,
            "fetched_rows": 0,
            "would_write_price_bars": 0,
        }
        source_selection = {
            "official_success": 0,
            "official_failed": 0,
            "official_unsupported": 0,
            "fallback_success": 0,
            "fallback_failed": 0,
        }
        series_results = []
        try:
            from research.providers.akshare_futures import AkshareFuturesMarketDataProvider
            from research.providers.official_futures import (
                OfficialFuturesMarketDataProvider,
                OfficialFuturesSourceUnavailable,
            )

            official_provider = (
                self.official_provider
                or OfficialFuturesMarketDataProvider(self.research_config)
            )
            owns_official_provider = self.official_provider is None
            fallback_provider = AkshareFuturesMarketDataProvider(self.research_config)
            official_enabled = self._source_enabled("exchange_official", default=False)
            fallback_enabled = self._source_enabled("akshare_futures", default=True)
            target_dates_by_exchange = calendar_gate.get("target_dates_by_exchange") or {}
            official_exchange_cache: Dict[tuple[str, str], List[Any]] = {}
            official_exchange_errors: Dict[tuple[str, str], Dict[str, str]] = {}
            fanout_diagnostics = {
                "exchange_payload_requests": 0,
                "exchange_payload_cache_hits": 0,
                "series_artifacts_built": 0,
                "official_empty": 0,
                "fallback_attempts": 0,
            }
            last_heartbeat_ts = time.monotonic()
            processed_series_count = 0

            def heartbeat(stage: str, extra: Optional[Dict[str, Any]] = None, *, force: bool = False) -> None:
                nonlocal last_heartbeat_ts
                now_ts = time.monotonic()
                if not force and now_ts - last_heartbeat_ts < self.heartbeat_every_seconds:
                    return
                payload = {
                    "progress": {
                        "stage": stage,
                        "processed_series": processed_series_count,
                        "total_series": len(target_series),
                        "totals": totals,
                        "source_selection": source_selection,
                        "official_fanout": fanout_diagnostics,
                    }
                }
                if extra:
                    payload["progress"].update(extra)
                try:
                    self.storage.heartbeat_ingestion_run(run_id, metadata=payload)
                except Exception as exc:
                    logger.warning(
                        "[FuturesMarketDataSync] heartbeat failed run_id=%s stage=%s error=%s",
                        run_id,
                        stage,
                        exc,
                    )
                last_heartbeat_ts = now_ts

            for item in target_series:
                bars: List[FuturesBar] = []
                contracts: List[FuturesContract] = []
                contract_bars: List[FuturesContractBar] = []
                mappings: List[FuturesContinuousMapping] = []
                selected_profile: Optional[str] = None
                official_status = "disabled"
                official_reason = ""
                fallback_status = "not_attempted"
                fallback_reason = ""
                exchange = str(item.instrument_id).split(".")[-1].upper()
                original_target_dates = list(target_dates_by_exchange.get(exchange) or [])
                target_dates, lifecycle_note = _series_lifecycle_filter(
                    item,
                    original_target_dates,
                    instrument_by_id,
                    contract_observed_windows,
                )
                date_results: List[Dict[str, Any]] = []
                logger.info(
                    "[FuturesMarketDataSync] series start run_id=%s series=%s exchange=%s "
                    "target_dates=%s dry_run=%s lifecycle=%s",
                    run_id,
                    item.series_id,
                    exchange,
                    len(target_dates),
                    dry_run,
                    lifecycle_note,
                )
                heartbeat(
                    "series_start",
                    {"series_id": item.series_id, "exchange": exchange, "series_target_dates": len(target_dates)},
                    force=True,
                )
                if not target_dates:
                    skip_status = (
                        "lifecycle_skip"
                        if lifecycle_note and lifecycle_note.get("status") == "lifecycle_skip"
                        else "calendar_skip"
                    )
                    series_results.append(
                        {
                            "series_id": item.series_id,
                            "status": skip_status,
                            "source_profile": None,
                            "fetched_rows": 0,
                            "write_result": {"inserted": 0, "changed": 0, "unchanged": 0},
                            "calendar": {
                                "exchange": exchange,
                                "target_dates": [],
                                "reason": "no_governed_trading_dates",
                            },
                            "lifecycle": lifecycle_note,
                        }
                    )
                    processed_series_count += 1
                    logger.info(
                        "[FuturesMarketDataSync] series skipped run_id=%s series=%s reason=no_governed_trading_dates "
                        "lifecycle=%s",
                        run_id,
                        item.series_id,
                        lifecycle_note,
                    )
                    continue
                lifecycle_skip = _series_lifecycle_exclusion(
                    item,
                    target_dates,
                    instrument_by_id,
                )
                if lifecycle_skip:
                    series_results.append(
                        {
                            "series_id": item.series_id,
                            "status": "lifecycle_skip",
                            "source_profile": None,
                            "fetched_rows": 0,
                            "write_result": {"inserted": 0, "changed": 0, "unchanged": 0},
                            "calendar": {
                                "exchange": exchange,
                                "target_dates": target_dates,
                            },
                            "lifecycle": lifecycle_skip,
                        }
                    )
                    processed_series_count += 1
                    logger.info(
                        "[FuturesMarketDataSync] series skipped run_id=%s series=%s reason=lifecycle_skip "
                        "details=%s",
                        run_id,
                        item.series_id,
                        lifecycle_skip,
                    )
                    continue
                try:
                    for date_index, target_date in enumerate(target_dates, start=1):
                        day_bars: List[FuturesBar] = []
                        day_official_status = "disabled"
                        day_official_reason = ""
                        day_fallback_status = "not_attempted"
                        day_fallback_reason = ""
                        if official_enabled and official_provider.supports_series(item):
                            cache_key = (exchange, target_date)
                            if cache_key in official_exchange_cache:
                                fanout_diagnostics["exchange_payload_cache_hits"] += 1
                                exchange_rows = official_exchange_cache[cache_key]
                            elif cache_key in official_exchange_errors:
                                fanout_diagnostics["exchange_payload_cache_hits"] += 1
                                error_payload = official_exchange_errors[cache_key]
                                day_official_status = error_payload.get("status") or "failed"
                                day_official_reason = error_payload.get("reason") or day_official_status
                                exchange_rows = None
                            else:
                                exchange_rows = None
                                try:
                                    fanout_diagnostics["exchange_payload_requests"] += 1
                                    request_no = fanout_diagnostics["exchange_payload_requests"]
                                    if request_no == 1 or request_no % self.progress_log_every == 0:
                                        logger.info(
                                            "[FuturesMarketDataSync] official payload progress run_id=%s "
                                            "exchange=%s request=%s trade_date=%s series=%s "
                                            "series_date_index=%s/%s fetched_rows=%s failed=%s",
                                            run_id,
                                            exchange,
                                            request_no,
                                            target_date,
                                            item.series_id,
                                            date_index,
                                            len(target_dates),
                                            totals["fetched_rows"],
                                            totals["failed"],
                                        )
                                        heartbeat(
                                            "official_payload_fetch",
                                            {
                                                "exchange": exchange,
                                                "trade_date": target_date,
                                                "series_id": item.series_id,
                                                "series_date_index": date_index,
                                                "series_target_dates": len(target_dates),
                                            },
                                            force=True,
                                        )
                                    exchange_rows = await self._fetch_official_exchange_rows(
                                        official_provider,
                                        exchange,
                                        target_date,
                                        mode=mode,
                                    )
                                    official_exchange_cache[cache_key] = list(exchange_rows)
                                except OfficialFuturesSourceUnavailable as exc:
                                    day_official_status = "unavailable"
                                    day_official_reason = str(exc)
                                    official_exchange_errors[cache_key] = {
                                        "status": day_official_status,
                                        "reason": day_official_reason,
                                    }
                                    logger.warning(
                                        "[FuturesMarketDataSync] official payload unavailable run_id=%s "
                                        "exchange=%s trade_date=%s series=%s reason=%s",
                                        run_id,
                                        exchange,
                                        target_date,
                                        item.series_id,
                                        exc,
                                    )
                                except Exception as exc:
                                    day_official_status = "failed"
                                    day_official_reason = str(exc)
                                    official_exchange_errors[cache_key] = {
                                        "status": day_official_status,
                                        "reason": day_official_reason,
                                    }
                                    logger.warning(
                                        "[FuturesMarketDataSync] official payload failed run_id=%s "
                                        "exchange=%s trade_date=%s series=%s error=%s",
                                        run_id,
                                        exchange,
                                        target_date,
                                        item.series_id,
                                        exc,
                                    )
                            if exchange_rows is not None:
                                try:
                                    official_artifacts = official_provider.build_series_artifacts_from_contract_rows(
                                        item,
                                        exchange_rows,
                                        mode=mode,
                                    )
                                    day_bars = [
                                        self._with_publication_state(
                                            bar,
                                            exchange=exchange,
                                            run_at=run_at,
                                            ingestion_run_id=run_id,
                                        )
                                        for bar in official_artifacts.get("series_bars") or []
                                    ]
                                    day_official_status = "success" if day_bars else "empty"
                                    if day_bars:
                                        fanout_diagnostics["series_artifacts_built"] += 1
                                        contracts.extend(official_artifacts.get("contracts") or [])
                                        contract_bars.extend(
                                            self._with_publication_state(
                                                bar,
                                                exchange=exchange,
                                                run_at=run_at,
                                                ingestion_run_id=run_id,
                                            )
                                            for bar in official_artifacts.get("contract_bars") or []
                                        )
                                        mappings.extend(official_artifacts.get("mappings") or [])
                                        selected_profile = "exchange_official"
                                    else:
                                        fanout_diagnostics["official_empty"] += 1
                                        day_official_reason = "official provider returned no rows for series"
                                except OfficialFuturesSourceUnavailable as exc:
                                    day_official_status = "unavailable"
                                    day_official_reason = str(exc)
                                except Exception as exc:
                                    day_official_status = "failed"
                                    day_official_reason = str(exc)
                        elif official_enabled:
                            day_official_status = "unsupported"
                            day_official_reason = f"official source unsupported for {item.instrument_id}"
                        else:
                            day_official_status = "disabled"

                        if not day_bars and fallback_enabled:
                            try:
                                fanout_diagnostics["fallback_attempts"] += 1
                                fallback_no = fanout_diagnostics["fallback_attempts"]
                                if fallback_no == 1 or fallback_no % self.progress_log_every == 0:
                                    logger.info(
                                        "[FuturesMarketDataSync] fallback progress run_id=%s profile=akshare_futures "
                                        "attempt=%s series=%s trade_date=%s fetched_rows=%s",
                                        run_id,
                                        fallback_no,
                                        item.series_id,
                                        target_date,
                                        totals["fetched_rows"],
                                    )
                                    heartbeat(
                                        "fallback_fetch",
                                        {
                                            "series_id": item.series_id,
                                            "exchange": exchange,
                                            "trade_date": target_date,
                                            "fallback_attempts": fallback_no,
                                        },
                                        force=True,
                                    )
                                day_bars = await asyncio.wait_for(
                                    fallback_provider.fetch_daily_bars(
                                        item,
                                        start_date=target_date,
                                        end_date=target_date,
                                        mode=mode,
                                    ),
                                    timeout=self._request_timeout_seconds("akshare_futures"),
                                )
                                day_bars = [
                                    self._with_publication_state(
                                        bar,
                                        exchange=exchange,
                                        run_at=run_at,
                                        ingestion_run_id=run_id,
                                    )
                                    for bar in day_bars
                                ]
                                day_fallback_status = "success" if day_bars else "empty"
                                if day_bars:
                                    selected_profile = selected_profile or "akshare_futures"
                                else:
                                    day_fallback_reason = "AkShare provider returned no rows"
                            except Exception as exc:
                                day_fallback_status = "failed"
                                day_fallback_reason = str(exc)
                                logger.warning(
                                    "[FuturesMarketDataSync] fallback failed run_id=%s profile=akshare_futures "
                                    "series=%s trade_date=%s error=%s",
                                    run_id,
                                    item.series_id,
                                    target_date,
                                    exc,
                                )
                        elif not day_bars:
                            day_fallback_status = "disabled"
                        if day_bars:
                            bars.extend(day_bars)
                            totals["fetched_rows"] += len(day_bars)
                        else:
                            totals["provider_empty_on_trading_day"] += 1
                        date_results.append(
                            {
                                "trade_date": target_date,
                                "fetched_rows": len(day_bars),
                                "official_status": day_official_status,
                                "official_reason": day_official_reason,
                                "fallback_status": day_fallback_status,
                                "fallback_reason": day_fallback_reason,
                                "publication_states": sorted(
                                    {
                                        str((bar.metadata or {}).get("publication_state") or "unknown")
                                        for bar in day_bars
                                    }
                                ),
                            }
                        )
                    if any(item.get("official_status") == "success" for item in date_results):
                        source_selection["official_success"] += 1
                        official_status = "success"
                    elif any(item.get("official_status") == "unsupported" for item in date_results):
                        source_selection["official_unsupported"] += 1
                        official_status = "unsupported"
                        official_reason = "official source unsupported for one or more target dates"
                    elif any(item.get("official_status") in {"failed", "unavailable", "empty"} for item in date_results):
                        source_selection["official_failed"] += 1
                        official_statuses = {item.get("official_status") for item in date_results}
                        official_status = "unavailable" if official_statuses == {"unavailable"} else "failed"
                        official_reason = "; ".join(
                            item.get("official_reason") or item.get("official_status") or ""
                            for item in date_results
                            if item.get("official_status") in {"failed", "unavailable", "empty"}
                        )[:500]
                    if any(item.get("fallback_status") == "success" for item in date_results):
                        source_selection["fallback_success"] += 1
                        fallback_status = "success"
                    elif any(item.get("fallback_status") in {"failed", "empty"} for item in date_results):
                        source_selection["fallback_failed"] += 1
                        fallback_status = "failed"
                        fallback_reason = "; ".join(
                            item.get("fallback_reason") or item.get("fallback_status") or ""
                            for item in date_results
                            if item.get("fallback_status") in {"failed", "empty"}
                        )[:500]
                    else:
                        fallback_status = date_results[-1].get("fallback_status") if date_results else "not_attempted"
                    if not bars:
                        raise RuntimeError(
                            "; ".join(
                                part
                                for part in [
                                    f"official={official_status}:{official_reason}" if official_reason else f"official={official_status}",
                                    f"fallback={fallback_status}:{fallback_reason}" if fallback_reason else f"fallback={fallback_status}",
                                ]
                                if part
                            )
                        )
                    contract_write_result = _empty_futures_write_result()
                    if not dry_run and contracts:
                        self.storage.upsert_contracts(contracts)
                        contract_write_result = self.storage.upsert_contract_price_bars(
                            contract_bars,
                            ingestion_run_id=run_id,
                        )
                        totals["changelog_written"] += int(
                            contract_write_result.get("changelog_written", 0) or 0
                        )
                        self.storage.upsert_continuous_mappings(mappings)
                    write_result = {
                        **_empty_futures_write_result(),
                        "would_write_rows": len(bars),
                    }
                    if dry_run:
                        totals["would_write_price_bars"] += len(bars)
                    if not dry_run:
                        write_result = self.storage.upsert_price_bars(bars, ingestion_run_id=run_id)
                    _merge_futures_write_result(totals, write_result)
                    series_results.append(
                        {
                            "series_id": item.series_id,
                            "status": "success" if len(bars) == len(target_dates) else "partial",
                            "source_profile": selected_profile,
                            "official_status": official_status,
                            "official_reason": official_reason,
                            "fallback_status": fallback_status,
                            "fallback_reason": fallback_reason,
                            "fetched_rows": len(bars),
                            "target_trade_dates": target_dates,
                            "original_target_trade_date_count": len(original_target_dates),
                            "lifecycle": lifecycle_note,
                            "date_results": date_results,
                            "write_result": write_result,
                            "contract_write_result": contract_write_result,
                        }
                    )
                    processed_series_count += 1
                    logger.info(
                        "[FuturesMarketDataSync] series done run_id=%s series=%s status=%s "
                        "fetched=%s target_dates=%s inserted=%s changed=%s unchanged=%s would_write=%s",
                        run_id,
                        item.series_id,
                        "success" if len(bars) == len(target_dates) else "partial",
                        len(bars),
                        len(target_dates),
                        write_result.get("inserted", 0),
                        write_result.get("changed", 0),
                        write_result.get("unchanged", 0),
                        write_result.get("would_write_rows", 0),
                    )
                    heartbeat(
                        "series_done",
                        {"series_id": item.series_id, "series_fetched_rows": len(bars)},
                        force=True,
                    )
                except Exception as exc:
                    totals["failed"] += 1
                    series_results.append(
                        {
                            "series_id": item.series_id,
                            "status": "failed",
                            "source_profile": selected_profile,
                            "official_status": official_status,
                            "official_reason": official_reason,
                            "fallback_status": fallback_status,
                            "fallback_reason": fallback_reason,
                            "target_trade_dates": target_dates,
                            "original_target_trade_date_count": len(original_target_dates),
                            "lifecycle": lifecycle_note,
                            "date_results": date_results,
                            "reason": str(exc),
                        }
                    )
                    processed_series_count += 1
                    logger.warning(
                        "[FuturesMarketDataSync] series failed run_id=%s series=%s exchange=%s "
                        "target_dates=%s reason=%s",
                        run_id,
                        item.series_id,
                        exchange,
                        len(target_dates),
                        exc,
                    )
                    heartbeat(
                        "series_failed",
                        {"series_id": item.series_id, "exchange": exchange, "reason": str(exc)[:500]},
                        force=True,
                    )
            exchange_completeness = self._build_exchange_completeness(
                target_series=target_series,
                series_results=series_results,
                calendar_gate=calendar_gate,
                dry_run=dry_run,
            )
            incomplete_exchanges = [
                exchange
                for exchange, item in exchange_completeness.items()
                if item.get("status") != "success"
            ]
            status = "success"
            if (
                totals["failed"]
                or incomplete_exchanges
                or (dry_run and calendar_gate.get("status") != "success")
            ):
                status = "partial"
            if not dry_run:
                FuturesDiagnosticsService(self.storage, self.module_cfg).refresh_all()
            result = {
                "status": status,
                "run_id": run_id,
                "dry_run": dry_run,
                "totals": totals,
                "source_selection": source_selection,
                "official_fanout": fanout_diagnostics,
                "scope_selection": scope_selection.as_dict(),
                "trading_day_governance": calendar_gate,
                "exchange_completeness": exchange_completeness,
                "series": series_results,
            }
            if owns_official_provider:
                close = getattr(official_provider, "close", None)
                if callable(close):
                    await asyncio.to_thread(close)
            self.storage.finish_ingestion_run(run_id, status=status, metadata=result)
            logger.info(
                "[FuturesMarketDataSync] done run_id=%s status=%s dry_run=%s fetched=%s "
                "would_write=%s inserted=%s changed=%s unchanged=%s failed=%s official_requests=%s "
                "cache_hits=%s fallback_attempts=%s",
                run_id,
                status,
                dry_run,
                totals.get("fetched_rows"),
                totals.get("would_write_price_bars"),
                totals.get("inserted"),
                totals.get("changed"),
                totals.get("unchanged"),
                totals.get("failed"),
                fanout_diagnostics.get("exchange_payload_requests"),
                fanout_diagnostics.get("exchange_payload_cache_hits"),
                fanout_diagnostics.get("fallback_attempts"),
            )
            return result
        except Exception as exc:
            if "official_provider" in locals() and owns_official_provider:
                close = getattr(official_provider, "close", None)
                if callable(close):
                    await asyncio.to_thread(close)
            self.storage.finish_ingestion_run(run_id, status="failed", metadata={"reason": str(exc)})
            logger.exception("[FuturesMarketDataSync] failed run_id=%s error=%s", run_id, exc)
            raise

    def _source_enabled(self, profile: str, *, default: bool) -> bool:
        source_cfg = self.module_cfg.get("sources", {}).get(profile, {})
        return bool(source_cfg.get("enabled", default))

    def _request_timeout_seconds(self, profile: str) -> float:
        source_cfg = self.module_cfg.get("sources", {}).get(profile, {})
        timeout = source_cfg.get("timeout_seconds")
        if timeout is None and profile == "akshare_futures":
            timeout = (
                self.research_config.sources.get("akshare", {})
                .get("futures_market_data", {})
                .get("timeout_seconds", 30)
            )
        if timeout is None:
            timeout = 30
        try:
            value = float(timeout)
        except (TypeError, ValueError):
            value = 30.0
        return max(1.0, value)

    async def _fetch_official_exchange_rows(
        self,
        provider: Any,
        exchange: str,
        trade_date: str,
        *,
        mode: str,
    ) -> List[Any]:
        request = provider.fetch_exchange_contract_bars(
            exchange,
            trade_date,
            mode=mode,
        )
        if str(exchange).upper() == "DCE" and bool(
            getattr(provider, "dce_browser_enabled", False)
        ):
            return await request
        return await asyncio.wait_for(
            request,
            timeout=self._request_timeout_seconds("exchange_official"),
        )


def normalize_provider_bars(
    rows: Iterable[Dict[str, Any]],
    series: FuturesSeries,
    *,
    source: str,
    source_mode: str,
    source_profile: str,
    source_interface: str,
    parser_version: str,
) -> List[FuturesBar]:
    bars: List[FuturesBar] = []
    for row in rows:
        normalized = {str(key).strip(): value for key, value in dict(row).items()}
        trade_date = _first_value(normalized, ["trade_date", "date", "日期", "交易日"])
        if not trade_date:
            continue
        open_price = _float_or_none(_first_value(normalized, ["open", "开盘", "开盘价"]))
        high = _float_or_none(_first_value(normalized, ["high", "最高", "最高价"]))
        low = _float_or_none(_first_value(normalized, ["low", "最低", "最低价"]))
        close = _float_or_none(_first_value(normalized, ["close", "收盘", "收盘价"]))
        settlement = _float_or_none(_first_value(normalized, ["settlement", "结算", "结算价"]))
        volume = _float_or_none(_first_value(normalized, ["volume", "成交量"]))
        open_interest = _float_or_none(_first_value(normalized, ["open_interest", "持仓量"]))
        amount = _float_or_none(_first_value(normalized, ["amount", "成交额"]))
        quality_flag = _quality_flag(
            open_price,
            high,
            low,
            close,
            settlement=settlement,
            volume=volume,
            open_interest=open_interest,
            amount=amount,
        )
        bars.append(
            FuturesBar(
                series_id=series.series_id,
                trade_date=_date_key(trade_date),
                open=open_price,
                high=high,
                low=low,
                close=close,
                settlement=settlement,
                volume=volume,
                open_interest=open_interest,
                amount=amount,
                currency=series.currency,
                unit=series.unit,
                source=source,
                source_mode=source_mode,
                source_profile=source_profile,
                source_interface=source_interface,
                parser_version=parser_version,
                quality_flag=quality_flag,
                raw_payload_hash=_hash_payload(normalized),
                metadata={"source_symbol": series.symbol},
            )
        )
    bars.sort(key=lambda item: item.trade_date)
    return bars
