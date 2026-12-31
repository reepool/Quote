"""Futures official exchange calendar backfill service."""

from __future__ import annotations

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
    List,
    Mapping,
    Optional,
    Sequence,
)

from research.futures.calendar_governance import FuturesTradingDayGovernanceService
from research.futures.constants import logger
from research.futures.models import FuturesTradingCalendarDay
from research.futures.policies import (
    _date_key,
    _date_range_count,
    _futures_publication_context,
    _load_futures_publication_policy,
    _metric_delta,
    _next_date,
    _provider_metrics_for_exchange,
)
from research.futures.registry import _configured_futures_exchanges
from research.futures.repository import FuturesStorageManager
from research.futures.universe import FuturesUniverseSelector
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time


class FuturesOfficialCalendarBackfillService:
    """Backfill exchange calendars from official daily market-data evidence."""

    default_start_date = "2010-01-01"
    source_profile = "exchange_official_daily_probe"

    def __init__(
        self,
        storage: FuturesStorageManager,
        research_config: ResearchConfig,
        module_cfg: Optional[Dict[str, Any]] = None,
        *,
        now_provider: Callable[[], datetime] = get_shanghai_time,
        official_provider: Optional[Any] = None,
    ):
        self.storage = storage
        self.research_config = research_config
        self.module_cfg = module_cfg or research_config.modules.get("commodity_market_data", {})
        self.now_provider = now_provider
        self.official_provider = official_provider
        governance_cfg = self.module_cfg.get("trading_day_governance") or {}
        self.repair_lookback_days, self.publication_policy = _load_futures_publication_policy(
            self.module_cfg
        )
        backfill_cfg = governance_cfg.get("official_calendar_backfill") or {}
        master_cfg = self.module_cfg.get("master_data", {}) if isinstance(self.module_cfg.get("master_data", {}), dict) else {}
        self.start_date = str(backfill_cfg.get("start_date") or self.default_start_date)
        self.retry_unresolved_passes = max(0, int(backfill_cfg.get("retry_unresolved_passes", 1)))
        self.retry_unresolved_pause_seconds = max(0.0, float(backfill_cfg.get("retry_unresolved_pause_seconds", 60)))
        self.progress_log_every = max(0, int(backfill_cfg.get("progress_log_every", 100)))
        self.default_timezone = str(
            backfill_cfg.get("timezone")
            or governance_cfg.get("default_timezone")
            or master_cfg.get("default_timezone")
            or "Asia/Shanghai"
        )
        self.enabled_exchanges = [
            exchange
            for exchange in _configured_futures_exchanges(self.module_cfg)
            if exchange in {"SHFE", "INE", "DCE", "CZCE", "GFEX"}
        ]

    def run(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        exchanges: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        series_types: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        max_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        from research.providers.official_futures import (
            OfficialFuturesMarketDataProvider,
            classify_official_futures_failure,
        )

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
            return {
                "status": "blocked",
                "domain": "futures_official_trading_calendar_backfill",
                "source_profile": self.source_profile,
                "quality_flag": "backfilled_verified",
                "start_date": start_date,
                "end_date": end_date,
                "dry_run": dry_run,
                "scope_selection": scope_selection.as_dict(),
                "exchanges": [],
                "totals": {
                    "rows_written": 0,
                    "trading_days": 0,
                    "closed_days": 0,
                    "unresolved_dates": 0,
                    "request_count": 0,
                    "future_dates_unresolved": 0,
                },
                "warnings": scope_selection.warnings,
                "blockers": scope_selection.blockers,
            }
        exchange_list = self._resolve_exchanges(scope_selection.exchanges)
        run_at = self.now_provider()
        explicit_range = bool(start_date or end_date)
        if explicit_range:
            start = _date_key(start_date or end_date)
            requested_end = _date_key(end_date or start_date)
        else:
            publication_dates = [
                date.fromisoformat(
                    _futures_publication_context(
                        exchange,
                        self.publication_policy,
                        run_at,
                    )["publication_as_of_date"]
                )
                for exchange in exchange_list
            ]
            requested_end = max(publication_dates).isoformat()
            start = min(
                item - timedelta(days=self.repair_lookback_days - 1)
                for item in publication_dates
            ).isoformat()
        if start > requested_end:
            raise ValueError("start_date must be earlier than or equal to end_date")

        today = run_at.date().isoformat()
        probe_end = min(requested_end, today)
        provider = self.official_provider or OfficialFuturesMarketDataProvider(self.research_config)
        owns_provider = self.official_provider is None
        governance = FuturesTradingDayGovernanceService(self.storage, self.module_cfg)

        exchange_results: List[Dict[str, Any]] = []
        total_written = 0
        total_trading = 0
        total_closed = 0
        total_unresolved = 0
        total_blocking_unresolved = 0
        total_not_due = 0
        total_future_unresolved = 0
        total_requests = 0
        total_challenges = 0
        total_challenge_backoff_seconds = 0.0
        total_dce_proxy_leases = 0
        total_dce_proxy_rotations = 0
        total_dce_proxy_successes = 0
        total_dce_proxy_failures = 0
        total_dce_proxy_expired = 0
        total_dce_route_rate_limits = 0
        total_dce_payload_requests = 0
        total_dce_payload_cache_hits = 0
        total_dce_browser_timeouts = 0
        total_dce_circuit_breaks = 0
        total_dce_circuit_break_hits = 0
        total_batch_pauses = 0
        total_batch_pause_seconds = 0.0
        total_rate_limits = 0
        total_rate_limit_backoff_seconds = 0.0
        total_truncated_dates = 0
        total_preserved_verified = 0
        max_total_days = int(max_days) if max_days else None

        try:
            self._holiday_notice_cache = {}
            self._prefetch_source_holiday_notices(exchange_list, dry_run=dry_run)
            for exchange in exchange_list:
                publication = _futures_publication_context(
                    exchange,
                    self.publication_policy,
                    run_at,
                )
                exchange_today = publication["local_run_at"][:10]
                if explicit_range:
                    exchange_start = start
                    exchange_end = requested_end
                else:
                    exchange_end = publication["publication_as_of_date"]
                    exchange_start = (
                        date.fromisoformat(exchange_end)
                        - timedelta(days=self.repair_lookback_days - 1)
                    ).isoformat()
                exchange_probe_end = min(exchange_end, exchange_today)
                exchange_future_unresolved = (
                    _date_range_count(max(exchange_start, _next_date(exchange_today)), exchange_end)
                    if exchange_end > exchange_today
                    else 0
                )
                metrics_before = _provider_metrics_for_exchange(provider, exchange)
                logger.info(
                    "[FuturesOfficialCalendarBackfill] start exchange=%s start=%s end=%s probe_end=%s dry_run=%s",
                    exchange,
                    exchange_start,
                    exchange_end,
                    exchange_probe_end if exchange_start <= exchange_probe_end else None,
                    dry_run,
                )
                result: Dict[str, Any] = {
                    "exchange": exchange,
                    "start_date": exchange_start,
                    "end_date": exchange_end,
                    "probe_end_date": exchange_probe_end if exchange_start <= exchange_probe_end else None,
                    "requested_start_date": start,
                    "requested_end_date": requested_end,
                    "explicit_range": explicit_range,
                    "repair_lookback_days": self.repair_lookback_days,
                    "publication_cutoff": publication["publication_cutoff"],
                    "publication_timezone": publication["timezone"],
                    "publication_as_of_date": publication["publication_as_of_date"],
                    "rows_written": 0,
                    "trading_days": 0,
                    "closed_days": 0,
                    "unresolved_dates": 0,
                    "future_dates_unresolved": exchange_future_unresolved,
                    "not_yet_due_dates": 0,
                    "repaired_dates": [],
                    "preserved_verified_dates": [],
                    "preserved_probe_failures": [],
                    "invalidated_weak_dates": [],
                    "request_count": 0,
                    "latest_verified_date": None,
                    "failure_samples": [],
                    "retry_passes_attempted": 0,
                    "retry_dates_resolved": 0,
                    "challenge_count": 0,
                    "challenge_backoff_seconds": 0.0,
                    "dce_proxy_lease_count": 0,
                    "dce_proxy_rotation_count": 0,
                    "dce_proxy_success_count": 0,
                    "dce_proxy_failure_count": 0,
                    "dce_proxy_expired_count": 0,
                    "dce_route_rate_limit_count": 0,
                    "dce_payload_request_count": 0,
                    "dce_payload_cache_hit_count": 0,
                    "dce_browser_timeout_count": 0,
                    "dce_circuit_break_count": 0,
                    "dce_circuit_break_hit_count": 0,
                    "batch_pause_count": 0,
                    "batch_pause_seconds": 0.0,
                    "rate_limit_count": 0,
                    "rate_limit_backoff_seconds": 0.0,
                }
                verified_by_date: Dict[str, FuturesTradingCalendarDay] = {}
                unresolved_reasons: Dict[str, str] = {}
                unresolved_retryable: Dict[str, bool] = {}
                existing_by_date = {
                    str(item.get("trade_date")): item
                    for item in self.storage.list_calendar_days(
                        exchange=exchange,
                        start_date=exchange_start,
                        end_date=exchange_probe_end,
                    )
                }
                weak_unresolved_dates: set[str] = set()
                holiday_notice = self._refresh_holiday_notice(exchange, dry_run=dry_run)
                result["holiday_notice"] = {
                    key: holiday_notice.get(key)
                    for key in (
                        "status",
                        "notice_id",
                        "closed_dates",
                        "open_dates",
                        "night_session_suspensions",
                        "review_dates",
                        "warning",
                        "adopted_from_exchange",
                    )
                }
                notice_closed = set(holiday_notice.get("closed_dates") or [])
                notice_open = set(holiday_notice.get("open_dates") or [])
                notice_days = {
                    item.trade_date: item for item in holiday_notice.get("calendar_days") or []
                }
                if exchange_start <= exchange_probe_end:
                    current = date.fromisoformat(exchange_start)
                    end_obj = date.fromisoformat(exchange_probe_end)
                    while current <= end_obj:
                        key = current.isoformat()
                        if key in notice_closed and key in notice_days:
                            verified_by_date[key] = notice_days[key]
                            current += timedelta(days=1)
                            continue
                        if current.weekday() >= 5:
                            existing_weekend = existing_by_date.get(key) or {}
                            existing_weekend_rule = str(
                                (existing_weekend.get("metadata") or {}).get("classification_rule") or ""
                            )
                            if key in notice_open and key in notice_days:
                                verified_by_date[key] = notice_days[key]
                            elif (
                                existing_weekend_rule == "official_holiday_notice"
                                and bool(existing_weekend.get("is_trading_day"))
                            ):
                                verified_by_date[key] = self._calendar_day_from_existing(existing_weekend)
                            else:
                                verified_by_date[key] = self._weekend_calendar_day(
                                    exchange,
                                    key,
                                    existing_weekend or None,
                                )
                            current += timedelta(days=1)
                            continue
                        existing_rule = str(
                            ((existing_by_date.get(key) or {}).get("metadata") or {}).get(
                                "classification_rule"
                            )
                            or ""
                        )
                        if existing_rule == "official_holiday_notice" and not bool(
                            (existing_by_date.get(key) or {}).get("is_trading_day")
                        ):
                            verified_by_date[key] = self._calendar_day_from_existing(
                                existing_by_date[key]
                            )
                            current += timedelta(days=1)
                            continue
                        if max_total_days is not None and total_requests >= max_total_days:
                            remaining = _date_range_count(key, exchange_probe_end)
                            result["truncated"] = True
                            result["truncated_from_date"] = key
                            result["truncated_remaining_dates"] = remaining
                            logger.warning(
                                "[FuturesOfficialCalendarBackfill] max_days reached exchange=%s trade_date=%s remaining_dates=%s request_count=%s",
                                exchange,
                                key,
                                remaining,
                                result["request_count"],
                            )
                            break
                        probe = provider.probe_exchange_trading_day(exchange, key)
                        result["request_count"] += 1
                        total_requests += 1
                        calendar_day = self._calendar_day_from_probe(
                            exchange,
                            key,
                            probe,
                            existing=existing_by_date.get(key),
                        )
                        if calendar_day:
                            calendar_day = self._attach_night_suspension(calendar_day, holiday_notice)
                            verified_by_date[key] = calendar_day
                            if calendar_day.metadata.get("calendar_repair"):
                                result["repaired_dates"].append(key)
                        elif self._is_strong_verified_calendar_row(existing_by_date.get(key)):
                            verified_by_date[key] = self._calendar_day_from_existing(
                                existing_by_date[key]
                            )
                            result["preserved_verified_dates"].append(key)
                            result["preserved_probe_failures"].append(
                                {
                                    "trade_date": key,
                                    "reason": self._probe_unresolved_reason(
                                        key,
                                        probe,
                                        publication,
                                    ),
                                }
                            )
                            logger.warning(
                                "[FuturesOfficialCalendarBackfill] current probe unresolved; "
                                "preserving strong official evidence exchange=%s trade_date=%s "
                                "classification_rule=%s reason=%s",
                                exchange,
                                key,
                                (existing_by_date[key].get("metadata") or {}).get(
                                    "classification_rule"
                                ),
                                probe.failure_reason or probe.status,
                            )
                        else:
                            unresolved_reasons[key] = self._probe_unresolved_reason(
                                key,
                                probe,
                                publication,
                            )
                            if self._is_weak_empty_calendar_row(existing_by_date.get(key)):
                                weak_unresolved_dates.add(key)
                            failure_classification = classify_official_futures_failure(
                                unresolved_reasons[key]
                            )
                            unresolved_retryable[key] = bool(
                                probe.metadata.get(
                                    "is_retryable",
                                    failure_classification.is_retryable,
                                )
                            ) and key <= publication["publication_as_of_date"]
                            logger.warning(
                                "[FuturesOfficialCalendarBackfill] unresolved exchange=%s trade_date=%s reason=%s category=%s retryable=%s",
                                exchange,
                                key,
                                unresolved_reasons[key],
                                probe.metadata.get("failure_category"),
                                probe.metadata.get("is_retryable"),
                            )
                        if self.progress_log_every and result["request_count"] % self.progress_log_every == 0:
                            logger.info(
                                "[FuturesOfficialCalendarBackfill] progress exchange=%s requests=%s verified=%s unresolved=%s latest=%s",
                                exchange,
                                result["request_count"],
                                len(verified_by_date),
                                len(unresolved_reasons),
                                key,
                            )
                        current += timedelta(days=1)
                    if unresolved_reasons and not result.get("truncated") and self.retry_unresolved_passes > 0:
                        for retry_pass in range(1, self.retry_unresolved_passes + 1):
                            retry_dates = sorted(
                                key
                                for key in unresolved_reasons
                                if unresolved_retryable.get(key, True)
                            )
                            if not retry_dates:
                                break
                            result["retry_passes_attempted"] = retry_pass
                            if self.retry_unresolved_pause_seconds > 0:
                                logger.info(
                                    "[FuturesOfficialCalendarBackfill] unresolved retry pause exchange=%s pass=%s dates=%s pause_seconds=%s",
                                    exchange,
                                    retry_pass,
                                    len(retry_dates),
                                    self.retry_unresolved_pause_seconds,
                                )
                                time.sleep(self.retry_unresolved_pause_seconds)
                            logger.warning(
                                "[FuturesOfficialCalendarBackfill] unresolved retry start exchange=%s pass=%s dates=%s first=%s last=%s",
                                exchange,
                                retry_pass,
                                len(retry_dates),
                                retry_dates[0],
                                retry_dates[-1],
                            )
                            pass_resolved = 0
                            for key in retry_dates:
                                if max_total_days is not None and total_requests >= max_total_days:
                                    logger.warning(
                                        "[FuturesOfficialCalendarBackfill] retry stopped by max_days exchange=%s pass=%s trade_date=%s total_requests=%s",
                                        exchange,
                                        retry_pass,
                                        key,
                                        total_requests,
                                    )
                                    break
                                probe = provider.probe_exchange_trading_day(exchange, key)
                                result["request_count"] += 1
                                total_requests += 1
                                calendar_day = self._calendar_day_from_probe(
                                    exchange,
                                    key,
                                    probe,
                                    existing=existing_by_date.get(key),
                                )
                                if calendar_day:
                                    calendar_day = self._attach_night_suspension(
                                        calendar_day, holiday_notice
                                    )
                                    verified_by_date[key] = calendar_day
                                    unresolved_reasons.pop(key, None)
                                    weak_unresolved_dates.discard(key)
                                    if calendar_day.metadata.get("calendar_repair"):
                                        result["repaired_dates"].append(key)
                                    pass_resolved += 1
                                    result["retry_dates_resolved"] += 1
                                else:
                                    unresolved_reasons[key] = self._probe_unresolved_reason(
                                        key,
                                        probe,
                                        publication,
                                    )
                                    failure_classification = classify_official_futures_failure(
                                        unresolved_reasons[key]
                                    )
                                    unresolved_retryable[key] = bool(
                                        probe.metadata.get(
                                            "is_retryable",
                                            failure_classification.is_retryable,
                                        )
                                    )
                                    logger.warning(
                                        "[FuturesOfficialCalendarBackfill] unresolved retry still failed exchange=%s pass=%s trade_date=%s reason=%s category=%s retryable=%s",
                                        exchange,
                                        retry_pass,
                                        key,
                                        unresolved_reasons[key],
                                        probe.metadata.get("failure_category"),
                                        probe.metadata.get("is_retryable"),
                                    )
                            logger.warning(
                                "[FuturesOfficialCalendarBackfill] unresolved retry end exchange=%s pass=%s resolved=%s remaining=%s",
                                exchange,
                                retry_pass,
                                pass_resolved,
                                len(unresolved_reasons),
                            )
                if exchange_end > exchange_today:
                    result["future_note"] = "future dates require official notice evidence and were not weekday-filled"
                remaining_weak_dates = sorted(
                    key for key in weak_unresolved_dates if key in unresolved_reasons
                )
                if remaining_weak_dates and not dry_run:
                    for key in remaining_weak_dates:
                        self.storage.delete_trading_calendar_day(exchange, key)
                result["invalidated_weak_dates"] = remaining_weak_dates
                result["preserved_verified"] = len(result["preserved_verified_dates"])
                calendar_days = [verified_by_date[key] for key in sorted(verified_by_date)]
                result["trading_days"] = sum(1 for item in calendar_days if item.is_trading_day)
                result["closed_days"] = sum(1 for item in calendar_days if not item.is_trading_day)
                result["unresolved_dates"] = len(unresolved_reasons)
                not_due_dates = sorted(
                    key
                    for key in unresolved_reasons
                    if key > publication["publication_as_of_date"]
                )
                result["not_yet_due_dates"] = len(not_due_dates)
                blocking_unresolved_dates = sorted(
                    key for key in unresolved_reasons if key not in not_due_dates
                )
                result["blocking_unresolved_dates"] = len(blocking_unresolved_dates)
                result["latest_verified_date"] = max(verified_by_date) if verified_by_date else None
                result["failure_samples"] = [
                    {"trade_date": key, "reason": reason}
                    for key, reason in sorted(unresolved_reasons.items())[:20]
                ]
                truncated_dates = int(result.get("truncated_remaining_dates") or 0)
                result["truncated_dates"] = truncated_dates
                total_truncated_dates += truncated_dates
                total_trading += int(result["trading_days"])
                total_closed += int(result["closed_days"])
                metrics_after = _provider_metrics_for_exchange(provider, exchange)
                exchange_metrics = _metric_delta(metrics_before, metrics_after)
                result["challenge_count"] = int(exchange_metrics.get("challenge_count", 0))
                result["challenge_backoff_seconds"] = float(exchange_metrics.get("challenge_backoff_seconds", 0.0))
                result["dce_proxy_lease_count"] = int(exchange_metrics.get("dce_proxy_lease_count", 0))
                result["dce_proxy_rotation_count"] = int(exchange_metrics.get("dce_proxy_rotation_count", 0))
                result["dce_proxy_success_count"] = int(exchange_metrics.get("dce_proxy_success_count", 0))
                result["dce_proxy_failure_count"] = int(exchange_metrics.get("dce_proxy_failure_count", 0))
                result["dce_proxy_expired_count"] = int(exchange_metrics.get("dce_proxy_expired_count", 0))
                result["dce_route_rate_limit_count"] = int(exchange_metrics.get("dce_route_rate_limit_count", 0))
                result["dce_payload_request_count"] = int(exchange_metrics.get("dce_payload_request_count", 0))
                result["dce_payload_cache_hit_count"] = int(exchange_metrics.get("dce_payload_cache_hit_count", 0))
                result["dce_browser_timeout_count"] = int(exchange_metrics.get("dce_browser_timeout_count", 0))
                result["dce_circuit_break_count"] = int(exchange_metrics.get("dce_circuit_break_count", 0))
                result["dce_circuit_break_hit_count"] = int(exchange_metrics.get("dce_circuit_break_hit_count", 0))
                result["batch_pause_count"] = int(exchange_metrics.get("batch_pause_count", 0))
                result["batch_pause_seconds"] = float(exchange_metrics.get("batch_pause_seconds", 0.0))
                result["retry_backoff_count"] = int(exchange_metrics.get("retry_backoff_count", 0))
                result["retry_backoff_seconds"] = float(exchange_metrics.get("retry_backoff_seconds", 0.0))
                result["rate_limit_count"] = int(exchange_metrics.get("rate_limit_count", 0))
                result["rate_limit_backoff_seconds"] = float(exchange_metrics.get("rate_limit_backoff_seconds", 0.0))
                total_challenges += int(result["challenge_count"])
                total_challenge_backoff_seconds += float(result["challenge_backoff_seconds"])
                total_dce_proxy_leases += int(result["dce_proxy_lease_count"])
                total_dce_proxy_rotations += int(result["dce_proxy_rotation_count"])
                total_dce_proxy_successes += int(result["dce_proxy_success_count"])
                total_dce_proxy_failures += int(result["dce_proxy_failure_count"])
                total_dce_proxy_expired += int(result["dce_proxy_expired_count"])
                total_dce_route_rate_limits += int(result["dce_route_rate_limit_count"])
                total_dce_payload_requests += int(result["dce_payload_request_count"])
                total_dce_payload_cache_hits += int(result["dce_payload_cache_hit_count"])
                total_dce_browser_timeouts += int(result["dce_browser_timeout_count"])
                total_dce_circuit_breaks += int(result["dce_circuit_break_count"])
                total_dce_circuit_break_hits += int(result["dce_circuit_break_hit_count"])
                total_batch_pauses += int(result["batch_pause_count"])
                total_batch_pause_seconds += float(result["batch_pause_seconds"])
                total_rate_limits += int(result["rate_limit_count"])
                total_rate_limit_backoff_seconds += float(result["rate_limit_backoff_seconds"])
                total_preserved_verified += int(result["preserved_verified"])
                if calendar_days and not dry_run:
                    result["rows_written"] = self.storage.upsert_trading_calendar(calendar_days)
                    total_written += int(result["rows_written"])
                if blocking_unresolved_dates and not dry_run:
                    governance.create_review_required(
                        exchange=exchange,
                        evidence_ref=(
                            f"{self.source_profile}:{exchange}:"
                            f"{exchange_start}:{exchange_probe_end}"
                        ),
                        reason="official calendar backfill unresolved dates",
                        scope_type="exchange",
                        scope_id=exchange,
                        start_date=exchange_start,
                        end_date=exchange_probe_end,
                        trade_dates=blocking_unresolved_dates[:200],
                        metadata={
                            "unresolved_count": len(blocking_unresolved_dates),
                            "failure_samples": result["failure_samples"],
                            "source_profile": self.source_profile,
                        },
                    )
                exchange_status = "success"
                if result["blocking_unresolved_dates"] or result["future_dates_unresolved"]:
                    exchange_status = "blocked"
                elif result["not_yet_due_dates"]:
                    exchange_status = "warning"
                elif truncated_dates:
                    exchange_status = "partial"
                result["status"] = exchange_status
                total_unresolved += int(result["unresolved_dates"]) + int(result["future_dates_unresolved"])
                total_blocking_unresolved += int(result["blocking_unresolved_dates"]) + int(
                    result["future_dates_unresolved"]
                )
                total_not_due += int(result["not_yet_due_dates"])
                total_future_unresolved += int(result["future_dates_unresolved"])
                logger.info(
                    "[FuturesOfficialCalendarBackfill] exchange done exchange=%s status=%s requests=%s trading=%s closed=%s unresolved=%s retry_passes=%s retry_resolved=%s challenges=%s challenge_backoff_seconds=%s batch_pauses=%s batch_pause_seconds=%s rows_written=%s dry_run=%s",
                    exchange,
                    exchange_status,
                    result["request_count"],
                    result["trading_days"],
                    result["closed_days"],
                    result["unresolved_dates"],
                    result["retry_passes_attempted"],
                    result["retry_dates_resolved"],
                    result["challenge_count"],
                    result["challenge_backoff_seconds"],
                    result["batch_pause_count"],
                    result["batch_pause_seconds"],
                    result["rows_written"],
                    dry_run,
                )
                exchange_results.append(result)
        finally:
            if owns_provider:
                close = getattr(provider, "close", None)
                if callable(close):
                    close()

        overall_status = "success"
        if total_blocking_unresolved:
            overall_status = "blocked"
        elif total_truncated_dates:
            overall_status = "partial"
        elif total_not_due:
            overall_status = "warning"

        holiday_notice_warnings = [
            str((item.get("holiday_notice") or {}).get("warning"))
            for item in exchange_results
            if (item.get("holiday_notice") or {}).get("warning")
        ]
        warnings = (
            ["future_dates_require_official_notice_evidence"]
            if requested_end > today
            else []
        )
        warnings.extend(holiday_notice_warnings)

        return {
            "status": overall_status,
            "domain": "futures_official_trading_calendar_backfill",
            "source_profile": self.source_profile,
            "quality_flag": "backfilled_verified",
            "start_date": start,
            "end_date": requested_end,
            "probe_end_date": probe_end if start <= probe_end else None,
            "dry_run": dry_run,
            "scope_selection": scope_selection.as_dict(),
            "exchanges": exchange_results,
            "totals": {
                "rows_written": total_written,
                "trading_days": total_trading,
                "closed_days": total_closed,
                "unresolved_dates": total_unresolved,
                "blocking_unresolved_dates": total_blocking_unresolved,
                "not_yet_due_dates": total_not_due,
                "request_count": total_requests,
                "future_dates_unresolved": total_future_unresolved,
                "truncated_dates": total_truncated_dates,
                "challenge_count": total_challenges,
                "challenge_backoff_seconds": total_challenge_backoff_seconds,
                "dce_proxy_lease_count": total_dce_proxy_leases,
                "dce_proxy_rotation_count": total_dce_proxy_rotations,
                "dce_proxy_success_count": total_dce_proxy_successes,
                "dce_proxy_failure_count": total_dce_proxy_failures,
                "dce_proxy_expired_count": total_dce_proxy_expired,
                "dce_route_rate_limit_count": total_dce_route_rate_limits,
                "dce_payload_request_count": total_dce_payload_requests,
                "dce_payload_cache_hit_count": total_dce_payload_cache_hits,
                "dce_browser_timeout_count": total_dce_browser_timeouts,
                "dce_circuit_break_count": total_dce_circuit_breaks,
                "dce_circuit_break_hit_count": total_dce_circuit_break_hits,
                "batch_pause_count": total_batch_pauses,
                "batch_pause_seconds": total_batch_pause_seconds,
                "rate_limit_count": total_rate_limits,
                "rate_limit_backoff_seconds": total_rate_limit_backoff_seconds,
                "preserved_verified": total_preserved_verified,
            },
            "warnings": warnings,
            "holiday_notice_warnings": holiday_notice_warnings,
            "blockers": (
                ["unresolved_official_calendar_dates"]
                if total_blocking_unresolved
                else []
            ),
        }

    def _resolve_exchanges(self, exchanges: Optional[Sequence[str]]) -> List[str]:
        if exchanges:
            requested = [str(exchange).upper() for exchange in exchanges if str(exchange).strip()]
        else:
            requested = list(self.enabled_exchanges)
        unsupported = [exchange for exchange in requested if exchange not in self.enabled_exchanges]
        if unsupported:
            raise ValueError(f"unsupported futures official calendar exchanges: {', '.join(unsupported)}")
        return requested

    @staticmethod
    def _is_weak_empty_calendar_row(row: Optional[Mapping[str, Any]]) -> bool:
        if not row or bool(row.get("is_trading_day")):
            return False
        metadata = row.get("metadata") or {}
        classification_rule = str(metadata.get("classification_rule") or "")
        return classification_rule in {
            "official_empty_payload",
            "official_no_report_response",
            "official_empty_payload_before_reliable_history_start",
            "official_no_report_before_reliable_history_start",
        }

    @staticmethod
    def _is_strong_verified_calendar_row(row: Optional[Mapping[str, Any]]) -> bool:
        if not row or str(row.get("quality_flag") or "") != "backfilled_verified":
            return False
        classification_rule = str(
            (row.get("metadata") or {}).get("classification_rule") or ""
        )
        return classification_rule in {
            "official_daily_rows",
            "official_holiday_notice",
            "official_temporary_closure_notice",
            "official_closure_notice",
        }

    @staticmethod
    def _calendar_day_from_existing(row: Mapping[str, Any]) -> FuturesTradingCalendarDay:
        return FuturesTradingCalendarDay(
            exchange=str(row.get("exchange") or ""),
            trade_date=str(row.get("trade_date") or ""),
            is_trading_day=bool(row.get("is_trading_day")),
            timezone=str(row.get("timezone") or "Asia/Shanghai"),
            session_type=str(row.get("session_type") or ""),
            source_profile=str(row.get("source_profile") or ""),
            quality_flag=str(row.get("quality_flag") or ""),
            parser_version=str(row.get("parser_version") or ""),
            evidence_url=str(row.get("evidence_url") or ""),
            notice_id=str(row.get("notice_id") or ""),
            manual_override_id=str(row.get("manual_override_id") or ""),
            metadata=dict(row.get("metadata") or {}),
        )

    @staticmethod
    def _attach_night_suspension(
        calendar_day: FuturesTradingCalendarDay,
        holiday_notice: Mapping[str, Any],
    ) -> FuturesTradingCalendarDay:
        nights = set(holiday_notice.get("night_session_suspensions") or [])
        if calendar_day.trade_date not in nights or not calendar_day.is_trading_day:
            return calendar_day
        return replace(
            calendar_day,
            metadata={
                **dict(calendar_day.metadata or {}),
                "night_session_suspended": True,
                "night_session_notice_id": holiday_notice.get("notice_id"),
            },
        )

    def _prefetch_source_holiday_notices(self, exchanges: Sequence[str], *, dry_run: bool) -> None:
        notices_cfg = (self.module_cfg.get("trading_day_governance") or {}).get("holiday_notices") or {}
        exchange_cfgs = notices_cfg.get("exchanges") or {}
        for exchange in exchanges:
            exchange_cfg = exchange_cfgs.get(exchange) or {}
            if exchange_cfg.get("adopt_notice_from"):
                continue
            if not (exchange_cfg.get("listing_url") or exchange_cfg.get("notice_url")):
                continue
            self._holiday_notice_cache[exchange] = self._refresh_holiday_notice(exchange, dry_run=dry_run)

    def _refresh_holiday_notice(self, exchange: str, *, dry_run: bool) -> Dict[str, Any]:
        governance_cfg = self.module_cfg.get("trading_day_governance") or {}
        notices_cfg = governance_cfg.get("holiday_notices") or {}
        if not notices_cfg.get("enabled", False):
            return {"status": "disabled", "closed_dates": [], "open_dates": [], "calendar_days": []}
        cached = getattr(self, "_holiday_notice_cache", {}).get(exchange)
        if cached is not None:
            return cached
        exchange_cfg = (notices_cfg.get("exchanges") or {}).get(exchange) or {}
        if not exchange_cfg:
            return {"status": "disabled", "closed_dates": [], "open_dates": [], "calendar_days": []}
        donor_exchange = str(exchange_cfg.get("adopt_notice_from") or "").upper()
        fetched = None
        fetch_error = ""
        if exchange_cfg.get("notice_url") or exchange_cfg.get("listing_url"):
            try:
                from research.providers.official_futures_calendar import OfficialFuturesCalendarProvider

                fetched = OfficialFuturesCalendarProvider(self.research_config).fetch_holiday_notice_text(
                    exchange
                )
            except Exception as exc:
                fetch_error = str(exc)
                logger.warning(
                    "[FuturesOfficialCalendarBackfill] holiday notice unavailable exchange=%s error=%s",
                    exchange,
                    exc,
                )
        if fetched and str(fetched.get("text") or "").strip():
            governance = FuturesTradingDayGovernanceService(
                self.storage,
                self.module_cfg,
                now_provider=self.now_provider,
            )
            applied = governance.apply_holiday_notice_text(
                exchange=exchange,
                url=str(fetched.get("url") or ""),
                text=str(fetched.get("text") or ""),
                dry_run=dry_run,
            )
            if applied.get("status") == "parsed":
                applied["source_text"] = str(fetched.get("text") or "")
                applied["source_url"] = str(fetched.get("url") or "")
                if donor_exchange and self._donor_notice_is_newer(donor_exchange, applied["source_text"]):
                    adopted = self._adopt_holiday_notice(exchange, donor_exchange, dry_run=dry_run)
                    if adopted.get("status") == "parsed":
                        adopted["warning"] = self._stale_holiday_notice_warning(exchange, donor_exchange)
                        return adopted
                return applied
            if not donor_exchange:
                return applied
            fetch_error = fetch_error or "holiday notice text was not confident"
        if donor_exchange:
            adopted = self._adopt_holiday_notice(exchange, donor_exchange, dry_run=dry_run)
            if adopted.get("status") == "parsed":
                if exchange_cfg.get("notice_url") or exchange_cfg.get("listing_url"):
                    adopted["warning"] = self._stale_holiday_notice_warning(exchange, donor_exchange)
                return adopted
            fetch_error = fetch_error or str(adopted.get("error") or "donor holiday notice unavailable")
        if fetch_error:
            return {
                "status": "unavailable",
                "closed_dates": [],
                "open_dates": [],
                "calendar_days": [],
                "error": fetch_error,
            }
        return {"status": "disabled", "closed_dates": [], "open_dates": [], "calendar_days": []}

    @staticmethod
    def _stale_holiday_notice_warning(exchange: str, donor_exchange: str) -> str:
        return (
            f"{exchange}未发现新年度休市安排，已采用{donor_exchange}公告，"
            f"请核对{exchange}新通知地址"
        )

    def _donor_notice_is_newer(self, donor_exchange: str, own_text: str) -> bool:
        from research.providers.official_futures_calendar import parse_holiday_notice_text

        donor_text = str((getattr(self, "_holiday_notice_cache", {}).get(donor_exchange) or {}).get("source_text") or "")
        if not donor_text:
            notices = self.storage.list_calendar_notices(exchange=donor_exchange, parse_status="parsed")
            donor = next(
                (
                    item for item in notices
                    if str(item.get("notice_type") or "") == "holiday_notice"
                ),
                None,
            )
            donor_text = str(((donor or {}).get("raw_payload") or {}).get("text") or "")
        donor_year = parse_holiday_notice_text(donor_text).get("notice_year")
        own_year = parse_holiday_notice_text(own_text).get("notice_year")
        return bool(donor_year and own_year and donor_year > own_year)

    def _adopt_holiday_notice(self, exchange: str, donor_exchange: str, *, dry_run: bool) -> Dict[str, Any]:
        cached = getattr(self, "_holiday_notice_cache", {}).get(donor_exchange) or {}
        donor_text = str(cached.get("source_text") or "")
        donor_url = str(cached.get("source_url") or "")
        if not donor_text:
            notices = self.storage.list_calendar_notices(exchange=donor_exchange, parse_status="parsed")
            donor = next(
                (
                    item for item in notices
                    if str(item.get("notice_type") or "") == "holiday_notice"
                    and str((item.get("raw_payload") or {}).get("text") or "").strip()
                ),
                None,
            )
            if donor is None:
                return {"status": "unavailable", "error": f"no parsed holiday notice for {donor_exchange}"}
            donor_text = str((donor.get("raw_payload") or {}).get("text") or "")
            donor_url = str(donor.get("url") or "")
        governance = FuturesTradingDayGovernanceService(
            self.storage,
            self.module_cfg,
            now_provider=self.now_provider,
        )
        return governance.apply_holiday_notice_text(
            exchange=exchange,
            url=donor_url,
            text=donor_text,
            dry_run=dry_run,
            donor_exchange=donor_exchange,
        )

    def _weekend_calendar_day(
        self,
        exchange: str,
        trade_date: str,
        existing: Optional[Mapping[str, Any]],
    ) -> FuturesTradingCalendarDay:
        metadata: Dict[str, Any] = {
            "classification_status": "closed",
            "classification_rule": "deterministic_weekend",
            "verified_by": "calendar_weekend_rule",
        }
        if self._is_weak_empty_calendar_row(existing):
            metadata.update(
                {
                    "calendar_repair": True,
                    "repaired_from": {
                        "source_profile": existing.get("source_profile"),
                        "quality_flag": existing.get("quality_flag"),
                        "metadata": existing.get("metadata") or {},
                    },
                }
            )
        return FuturesTradingCalendarDay(
            exchange=exchange,
            trade_date=trade_date,
            is_trading_day=False,
            timezone=self.publication_policy[exchange]["timezone"],
            session_type="closed",
            source_profile="deterministic_weekend",
            quality_flag="backfilled_verified",
            metadata=metadata,
        )

    @staticmethod
    def _probe_unresolved_reason(
        trade_date: str,
        probe: Any,
        publication: Mapping[str, str],
    ) -> str:
        base_reason = str(probe.failure_reason or probe.status or "unresolved")
        if trade_date > publication["publication_as_of_date"]:
            return (
                "not_yet_due_before_publication_cutoff:"
                f"{publication['publication_cutoff']}:{base_reason}"
            )
        classification_rule = str((probe.metadata or {}).get("classification_rule") or "")
        if classification_rule in {
            "official_empty_payload_unresolved",
            "official_no_report_unresolved",
        }:
            return (
                "post_cutoff_empty_or_no_report:"
                f"{publication['publication_cutoff']}:{base_reason}"
            )
        return base_reason

    def _calendar_day_from_probe(
        self,
        exchange: str,
        trade_date: str,
        probe: Any,
        *,
        existing: Optional[Mapping[str, Any]] = None,
    ) -> Optional[FuturesTradingCalendarDay]:
        if probe.status not in {"trading", "closed"} or probe.is_trading_day is None:
            return None
        classification_rule = str((probe.metadata or {}).get("classification_rule") or "")
        if not probe.is_trading_day and classification_rule not in {
            "official_holiday_notice",
            "official_temporary_closure_notice",
            "official_closure_notice",
        }:
            return None
        metadata: Dict[str, Any] = {
            "classification_status": probe.status,
            "classification_rule": classification_rule,
            "source_interface": probe.source_interface,
            "row_count": probe.row_count,
            "payload_hash": probe.payload_hash,
            "failure_reason": probe.failure_reason,
            "verified_by": "official_exchange_daily_market_data",
        }
        if probe.is_trading_day and self._is_weak_empty_calendar_row(existing):
            metadata.update(
                {
                    "calendar_repair": True,
                    "repaired_from": {
                        "source_profile": existing.get("source_profile"),
                        "quality_flag": existing.get("quality_flag"),
                        "metadata": existing.get("metadata") or {},
                    },
                }
            )
        return FuturesTradingCalendarDay(
            exchange=exchange,
            trade_date=trade_date,
            is_trading_day=bool(probe.is_trading_day),
            timezone=self.publication_policy[exchange]["timezone"],
            session_type="day_and_night" if probe.is_trading_day else "closed",
            source_profile=self.source_profile,
            quality_flag="backfilled_verified",
            parser_version=probe.parser_version,
            evidence_url=probe.evidence_url,
            metadata=metadata,
        )
