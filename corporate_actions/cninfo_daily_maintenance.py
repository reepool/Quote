"""CNInfo-primary daily corporate-action maintenance orchestrator.

Migrates verbatim from ``data_manager.py``:
- ``maintain_a_share_cninfo_primary_factors`` (L23024-24897),
  split cohesively with ``corporate_actions.cninfo_daily_maintenance_helpers``.
"""

from __future__ import annotations

import inspect
import logging
import time
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Set, Union

from corporate_actions.cninfo_daily_maintenance_helpers import (
    aggregate_maintenance_readiness,
    persist_daily_factor_retry_queue,
    phase_pending_instrument_ids,
    readiness_phase_summary,
    run_canonical_incremental_maintenance,
)
from corporate_actions.policies import date_from_any
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.cninfo_daily_maintenance")


async def maintain_a_share_cninfo_primary_factors(
    service: Any,
    *,
    start_date: Optional[Union[str, date, datetime]] = None,
    end_date: Optional[Union[str, date, datetime]] = None,
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    rolling_days: int = 7,
    announcement_schedule_mode: str = "trading_day",
    announcement_overlap_days: int = 0,
    announcement_page_size: int = 30,
    announcement_max_pages: int = 60,
    event_lookahead_days: int = 14,
    candidate_limit: int = 1000,
    safety_sweep_size: int = 100,
    tdx_refresh_mode: str = "targeted",
    tdx_rotating_sample_size: int = 100,
    request_interval_seconds: float = 0.5,
    per_instrument_timeout_sec: int = 60,
    build_canonical: bool = False,
    maintain_promoted_canonical: bool = True,
    series_version: str = "a_share_cninfo_primary_v1",
    anomaly_llm_enabled: bool = True,
    anomaly_llm_max_events: int = 50,
    anomaly_llm_profile: str = "semantic_extraction",
    anomaly_llm_verifier_profile: str = (
        "corporate_action_semantic_verification"
    ),
    anomaly_llm_download_documents: bool = True,
    anomaly_llm_run_ocr: bool = False,
    anomaly_llm_auto_promote_validated: bool = True,
    anomaly_llm_title_max_concurrency: int = 50,
    anomaly_llm_pipeline_mode: str = "async",
    anomaly_llm_pipeline_llm_concurrency: int = 50,
    anomaly_llm_pipeline_download_concurrency: int = 8,
    anomaly_llm_pipeline_document_parse_concurrency: int = 8,
    anomaly_llm_pipeline_progress_interval_seconds: float = 30.0,
    announcement_xdxr_llm_mode: str = "disabled",
    announcement_xdxr_llm_profile: str = "semantic_extraction",
    announcement_xdxr_llm_requests_per_minute: int = 0,
    announcement_xdxr_low_likelihood: float = 0.15,
    announcement_xdxr_high_likelihood: float = 0.80,
    announcement_xdxr_confidence_floor: float = 0.70,
    announcement_xdxr_max_cases: int = 20,
    announcement_xdxr_max_announcements_per_case: int = 5,
) -> Dict[str, Any]:
    """Incrementally refresh events and rebuild only affected factor paths."""
    from data_sources.cninfo_corporate_action_incremental import (
        build_targeted_tdx_refresh_instruments,
        resolve_daily_announcement_window,
        resolve_tdx_refresh_mode,
    )
    from data_sources.cninfo_corporate_actions import CNINFO_SUPPORTED_EXCHANGES
    from utils.a_share_historical_backfill import coerce_date, normalize_string_list

    stage_durations: Dict[str, float] = {}
    operation_started_at = time.monotonic()
    # An explicitly requested start_date marks a historical catch-up run:
    # the announcement scan must replay the whole requested range instead
    # of the single daily slice (see announcement_scan_start below).
    explicit_start_requested = start_date is not None

    normalized_end = coerce_date(
        end_date or get_shanghai_time().date(),
        field_name="end_date",
    )
    normalized_start = coerce_date(
        start_date or normalized_end - timedelta(days=max(1, int(rolling_days))),
        field_name="start_date",
    )
    normalized_exchanges = [
        item.upper() for item in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE", "BSE"]
    requested_ids = set(normalize_string_list(instrument_ids))
    normalized_schedule_mode = str(
        announcement_schedule_mode or ""
    ).strip().lower()
    if normalized_schedule_mode not in {"calendar_daily", "trading_day"}:
        raise ValueError(
            "announcement_schedule_mode must be calendar_daily or trading_day"
        )
    actual_run_at = get_shanghai_time()
    announcement_run_at = (
        actual_run_at
        if normalized_end == actual_run_at.date()
        else datetime.combine(normalized_end, actual_run_at.timetz())
    )
    active_rows_by_exchange: Dict[str, List[Dict[str, Any]]] = {}
    for exchange in normalized_exchanges:
        rows = await service.db_ops.get_active_instruments(
            exchange, instrument_types=["stock"], tradable_only=False
        )
        normalized_rows = []
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "").strip()
            if not instrument_id or (
                requested_ids and instrument_id not in requested_ids
            ):
                continue
            normalized_rows.append({
                **dict(row),
                "instrument_id": instrument_id,
                "symbol": str(
                    row.get("symbol") or instrument_id.split(".")[0]
                ).strip(),
                "exchange": exchange,
            })
        active_rows_by_exchange[exchange] = sorted(
            normalized_rows,
            key=lambda item: item["instrument_id"],
        )
    active_ids_by_exchange = {
        exchange: [row["instrument_id"] for row in rows]
        for exchange, rows in active_rows_by_exchange.items()
    }
    active_ids = sorted({
        instrument_id
        for values in active_ids_by_exchange.values()
        for instrument_id in values
    })
    if requested_ids:
        missing_ids = sorted(requested_ids - set(active_ids))
        if missing_ids:
            return {
                "status": "partial",
                "operation": "a_share_cninfo_primary_daily_maintenance",
                "production_isolation": True,
                "error": "requested instruments are not active",
                "missing_instruments": missing_ids[:50],
            }
    if not active_ids:
        return {
            "status": "partial",
            "operation": "a_share_cninfo_primary_daily_maintenance",
            "production_isolation": True,
            "error": "active A-share stock universe is empty",
        }

    quote_exchange_ids = [
        exchange
        for exchange in normalized_exchanges
        if active_ids_by_exchange.get(exchange)
    ]
    previous_trading_days: Dict[str, date] = {}
    for exchange in quote_exchange_ids:
        candidate = await service.db_ops.get_previous_trading_day(
            exchange,
            normalized_end,
        )
        if (parsed := date_from_any(candidate)) is not None:
            previous_trading_days[exchange] = parsed
    previous_trading_day = None
    if (
        normalized_schedule_mode == "trading_day"
        and {"SSE", "SZSE"} & set(normalized_exchanges)
    ):
        previous_candidates = [
            previous_trading_days[exchange]
            for exchange in ("SSE", "SZSE")
            if exchange in previous_trading_days
        ]
        if not previous_candidates:
            raise ValueError(
                "no prior SSE/SZSE trading day is available for "
                "announcement discovery"
            )
        previous_trading_day = min(previous_candidates)

    effective_tdx_refresh_mode = resolve_tdx_refresh_mode(tdx_refresh_mode)
    resolved_window_mode = (
        normalized_schedule_mode
        if previous_trading_day is not None
        or normalized_schedule_mode == "calendar_daily"
        else "calendar_daily"
    )
    announcement_window = resolve_daily_announcement_window(
        run_at=announcement_run_at,
        schedule_mode=resolved_window_mode,
        previous_trading_day=previous_trading_day,
    )
    announcement_scan_start = (
        min(announcement_window["start_date"], normalized_start)
        if explicit_start_requested
        else announcement_window["start_date"]
    )

    bse_active_rows = active_rows_by_exchange.get("BSE", [])
    if "BSE" in normalized_exchanges:
        bse_started_at = time.monotonic()
        try:
            bse_official_result = (
                await service._refresh_bse_official_recent_corporate_actions(
                    active_instruments=bse_active_rows,
                    start_date=max(normalized_start, announcement_scan_start),
                    end_date=normalized_end,
                    page_size=announcement_page_size,
                    max_pages=announcement_max_pages,
                    request_interval_seconds=request_interval_seconds,
                    request_timeout_seconds=max(
                        1.0, float(per_instrument_timeout_sec)
                    ),
                )
            )
        except Exception as exc:
            logger.exception(
                "[CorporateActionObservationService] BSE official recent stage "
                "failed without interrupting independent sources: %s",
                exc,
            )
            bse_official_result = {
                "status": "failed",
                "source": "bse",
                "coverage_scope": "recent_window_only",
                "full_history_complete": False,
                "errors": [str(exc)],
            }
        stage_durations["bse_official_refresh_seconds"] = (
            time.monotonic() - bse_started_at
        )
    else:
        bse_official_result = {
            "status": "skipped",
            "source": "bse",
            "coverage_scope": "recent_window_only",
            "reason": "bse_not_requested",
        }

    factor_retry_ids: Set[str] = set()
    factor_retry_load_error: Optional[str] = None
    factor_retry_loader = getattr(
        service.db_ops,
        "get_corporate_action_daily_factor_retry_instrument_ids",
        None,
    )
    if callable(factor_retry_loader):
        try:
            loaded_factor_retry_ids = factor_retry_loader(active_ids)
            if inspect.isawaitable(loaded_factor_retry_ids):
                loaded_factor_retry_ids = await loaded_factor_retry_ids
            if isinstance(loaded_factor_retry_ids, (list, tuple, set)):
                factor_retry_ids.update(
                    str(item).strip()
                    for item in loaded_factor_retry_ids
                    if str(item).strip() in active_ids
                )
        except Exception as exc:
            logger.exception(
                "[CorporateActionObservationService] Corporate-action daily factor "
                "retry load failed; the persisted queue will be preserved: %s",
                exc,
            )
            factor_retry_load_error = str(exc)

    quote_dates_loader = getattr(
        service.db_ops,
        "get_latest_stock_quote_dates_by_exchange",
        None,
    )
    latest_quote_dates: Dict[str, date] = {}
    quote_cutoff_evaluated = False
    if callable(quote_dates_loader):
        quote_dates_result = quote_dates_loader(
            quote_exchange_ids,
            listed_on_or_before=(
                min(previous_trading_days.values())
                if previous_trading_days
                else normalized_end - timedelta(days=1)
            ),
            completed_on_or_before=(
                min(previous_trading_days.values())
                if previous_trading_days
                else normalized_end - timedelta(days=1)
            ),
        )
        if inspect.isawaitable(quote_dates_result):
            quote_dates_result = await quote_dates_result
        if isinstance(quote_dates_result, Mapping):
            quote_cutoff_evaluated = True
            latest_quote_dates = {
                str(exchange): parsed
                for exchange, value in quote_dates_result.items()
                if (parsed := date_from_any(value)) is not None
            }
    missing_quote_exchanges = sorted(
        set(quote_exchange_ids) - set(latest_quote_dates)
    )
    quote_cutoff_status = (
        "partial"
        if quote_cutoff_evaluated and missing_quote_exchanges
        else "success"
        if quote_cutoff_evaluated
        else "not_evaluated"
    )
    factor_end_date: Optional[date] = (
        min(normalized_end, min(latest_quote_dates.values()))
        if quote_cutoff_status == "success"
        else normalized_end
        if quote_cutoff_status == "not_evaluated"
        else None
    )

    cninfo_exchanges = [
        exchange
        for exchange in normalized_exchanges
        if exchange in CNINFO_SUPPORTED_EXCHANGES
    ]
    cninfo_excluded_exchanges = [
        exchange
        for exchange in normalized_exchanges
        if exchange not in CNINFO_SUPPORTED_EXCHANGES
    ]
    cninfo_active_ids = sorted({
        instrument_id
        for exchange in cninfo_exchanges
        for instrument_id in active_ids_by_exchange.get(exchange, [])
    })
    cninfo_active_rows = [
        row
        for exchange in cninfo_exchanges
        for row in active_rows_by_exchange.get(exchange, [])
    ]
    effective_factor_governance, factor_activation = (
        service._effective_adjustment_factor_governance()
    )
    active_canonical_version = (
        str(
            effective_factor_governance.get("canonical_series_version") or ""
        ).strip()
        if (
            maintain_promoted_canonical
            and str(effective_factor_governance.get("read_dataset") or "")
            .strip()
            .lower()
            == "canonical"
        )
        else ""
    )
    active_canonical_status = None
    canonical_status_check_available = False
    if active_canonical_version:
        light_status_loader = getattr(
            service.db_ops,
            "get_adjustment_factor_series_status_light",
            None,
        )
        compatibility_status_loader = getattr(
            service.db_ops,
            "get_adjustment_factor_series_status",
            None,
        )
        active_status_loader = (
            light_status_loader
            if callable(light_status_loader)
            and inspect.iscoroutinefunction(light_status_loader)
            else compatibility_status_loader
            if callable(compatibility_status_loader)
            and inspect.iscoroutinefunction(compatibility_status_loader)
            else None
        )
        if active_status_loader is not None:
            canonical_status_check_available = True
            loaded_active_status = active_status_loader(active_canonical_version)
            if inspect.isawaitable(loaded_active_status):
                loaded_active_status = await loaded_active_status
            if isinstance(loaded_active_status, Mapping):
                active_canonical_status = dict(loaded_active_status)
    canonical_activation_valid = bool(
        active_canonical_status
        and active_canonical_status.get("status") == "promoted"
        and active_canonical_status.get("promotion_eligible")
    )
    canonical_missing_coverage_ids: List[str] = []
    if canonical_activation_valid:
        canonical_status_rows = (
            await service.db_ops.list_adjustment_factor_instrument_statuses(
                series_version=active_canonical_version,
            )
        )
        canonical_covered_ids = {
            str(row.get("instrument_id") or "").strip()
            for row in canonical_status_rows
            if str(row.get("instrument_id") or "").strip()
        }
        canonical_missing_coverage_ids = sorted(
            set(cninfo_active_ids) - canonical_covered_ids
        )
    logger.info(
        "[CorporateActionObservationService] A-share corporate-action incremental "
        "maintenance started: range=%s..%s active=%d cninfo_active=%d "
        "exchanges=%s canonical=%s missing_coverage=%d",
        normalized_start,
        normalized_end,
        len(active_ids),
        len(cninfo_active_ids),
        normalized_exchanges,
        active_canonical_version or "inactive",
        len(canonical_missing_coverage_ids),
    )
    if cninfo_active_ids:
        discovery_started_at = time.monotonic()
        discovery_result = await service.discover_a_share_cninfo_daily_candidates(
            active_instruments=cninfo_active_rows,
            exchanges=cninfo_exchanges,
            start_date=normalized_start,
            end_date=normalized_end,
            explicit_instrument_ids=sorted(requested_ids),
            announcement_start_date=announcement_scan_start,
            announcement_run_at=announcement_window["run_at"],
            announcement_resume_from_watermark=(not explicit_start_requested),
            announcement_overlap_days=announcement_overlap_days,
            announcement_page_size=announcement_page_size,
            announcement_max_pages=announcement_max_pages,
            event_lookahead_days=event_lookahead_days,
            candidate_limit=candidate_limit,
            safety_sweep_size=safety_sweep_size,
            request_interval_seconds=request_interval_seconds,
        )
        stage_durations["candidate_discovery_seconds"] = (
            time.monotonic() - discovery_started_at
        )
        cninfo_candidate_ids = list(discovery_result.get("candidate_ids") or [])
        cninfo_endpoint_targets = list(
            discovery_result.get("endpoint_targets") or []
        )
        announcement_governance_context = discovery_result.pop(
            "_announcement_governance_context", None
        )
    else:
        discovery_result = {
            "status": "skipped",
            "selection_mode": "none",
            "candidate_ids": [],
            "candidate_count": 0,
            "reason": "no_instruments_in_supported_exchanges",
        }
        cninfo_candidate_ids = []
        cninfo_endpoint_targets = []
        announcement_governance_context = None
    if canonical_missing_coverage_ids:
        cninfo_candidate_ids = sorted({
            *cninfo_candidate_ids,
            *canonical_missing_coverage_ids,
        })
        missing_endpoint_targets = [
            {
                "instrument_id": instrument_id,
                "source_profile": source_profile,
            }
            for instrument_id in canonical_missing_coverage_ids
            for source_profile in ("cninfo_dividend", "cninfo_allotment")
        ]
        cninfo_endpoint_targets = [
            *cninfo_endpoint_targets,
            *missing_endpoint_targets,
        ]
        discovery_result["canonical_missing_coverage_count"] = len(
            canonical_missing_coverage_ids
        )
        discovery_result["canonical_missing_coverage_ids"] = (
            canonical_missing_coverage_ids[:100]
        )
        discovery_result["canonical_missing_endpoint_targets"] = (
            missing_endpoint_targets[:200]
        )
    if cninfo_candidate_ids:
        logger.info(
            "[CorporateActionObservationService] CNInfo incremental refresh "
            "started: candidates=%d",
            len(cninfo_candidate_ids),
        )
        cninfo_started_at = time.monotonic()
        cninfo_result = await service.backfill_a_share_cninfo_corporate_actions(
            start_date=normalized_start,
            end_date=normalized_end,
            exchanges=cninfo_exchanges,
            instrument_ids=cninfo_candidate_ids,
            endpoint_targets=cninfo_endpoint_targets,
            dry_run=False,
            resume=False,
            chunk_size=50,
            request_interval_seconds=request_interval_seconds,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            active_only=True,
        )
        stage_durations["cninfo_refresh_seconds"] = (
            time.monotonic() - cninfo_started_at
        )
    else:
        cninfo_result = {
            "status": "skipped",
            "operation": "a_share_cninfo_corporate_action_backfill",
            "production_isolation": True,
            "reason": (
                "no_instruments_in_supported_exchanges"
                if not cninfo_active_ids
                else "no_incremental_candidates"
            ),
            "affected_instrument_ids": [],
        }
    cninfo_result["source_coverage"] = {
        "supported_exchanges": sorted(CNINFO_SUPPORTED_EXCHANGES),
        "requested_exchanges": normalized_exchanges,
        "refreshed_exchanges": cninfo_exchanges,
        "excluded_exchanges": cninfo_excluded_exchanges,
        "excluded_reason": (
            "source_not_supported" if cninfo_excluded_exchanges else None
        ),
    }
    pending_candidate_ids: List[str] = []
    carried_factor_ids: Set[str] = set(factor_retry_ids)
    if announcement_governance_context:
        failed_ids = {
            str(item.get("instrument_id") or "").strip()
            for item in (cninfo_result.get("errors") or [])
            if item.get("instrument_id")
        }
        selected_announcement_ids = {
            str(item.get("instrument_id") or "").strip()
            for item in (discovery_result.get("candidates") or [])
            if {
                str(reason) for reason in (item.get("reasons") or [])
            } & {"deferred_announcement", "announcement_activity"}
        }
        pending_candidate_ids = sorted(
            set(
                announcement_governance_context.get("pending_candidate_ids", [])
            )
            | (failed_ids & selected_announcement_ids)
        )
        carried_factor_ids.update(
            str(item).strip()
            for item in (
                announcement_governance_context["announcement_scan"].get(
                    "deferred_factor_instrument_ids", []
                )
            )
            if str(item).strip() in active_ids
        )
    announcement_instrument_ids = set(
        (discovery_result.get("announcement_scan") or {}).get(
            "announcement_instrument_ids"
        ) or []
    )
    if effective_tdx_refresh_mode == "full":
        tdx_target_plan = {
            "instrument_ids": active_ids,
            "instrument_count": len(active_ids),
            "rotating_sample_count": 0,
            "reason_counts": {"full_market": len(active_ids)},
            "targets": [],
        }
    else:
        tdx_target_plan = build_targeted_tdx_refresh_instruments(
            active_instrument_ids=active_ids,
            cninfo_candidate_ids=cninfo_candidate_ids,
            announcement_ids=announcement_instrument_ids,
            retry_or_carryover_ids=carried_factor_ids,
            rotating_sample_size=tdx_rotating_sample_size,
            as_of_date=normalized_end,
        )
    tdx_started_at = time.monotonic()
    tdx_result = await service.backfill_tdx_xdxr_history(
        exchanges=normalized_exchanges,
        start_date=normalized_start,
        end_date=normalized_end,
        instrument_ids=tdx_target_plan["instrument_ids"],
        derive_factors=True,
        repair_universe_mode="current_repair",
        per_instrument_timeout_sec=per_instrument_timeout_sec,
        dry_run=False,
    )
    stage_durations["tdx_refresh_seconds"] = time.monotonic() - tdx_started_at
    tdx_result["refresh_mode"] = effective_tdx_refresh_mode
    tdx_result["target_scope"] = {
        key: value for key, value in tdx_target_plan.items() if key != "targets"
    }
    cninfo_affected_ids = set(cninfo_result.get("affected_instrument_ids") or [])
    tdx_affected_ids = set(tdx_result.get("event_instrument_ids") or [])
    affected_ids = sorted(
        cninfo_affected_ids | tdx_affected_ids | carried_factor_ids
    )
    logger.info(
        "[CorporateActionObservationService] Corporate-action affected instruments "
        "resolved: total=%d cninfo=%d tdx=%d",
        len(affected_ids),
        len(cninfo_affected_ids),
        len(tdx_affected_ids),
    )
    if affected_ids and factor_end_date is not None:
        logger.info(
            "[CorporateActionObservationService] Targeted corporate-action factor "
            "rebuild started: instruments=%d",
            len(affected_ids),
        )
        factor_started_at = time.monotonic()
        rebuild_result = await service.rebuild_cninfo_primary_adjustment_factors(
            start_date=date(1990, 12, 19),
            end_date=factor_end_date,
            exchanges=normalized_exchanges,
            instrument_ids=affected_ids,
            dry_run=False,
            build_canonical=bool(
                build_canonical and not canonical_activation_valid
            ),
            series_version=series_version,
        )
        stage_durations["factor_rebuild_seconds"] = (
            time.monotonic() - factor_started_at
        )
    else:
        logger.info(
            "[CorporateActionObservationService] Targeted corporate-action factor "
            "rebuild skipped: no affected instruments"
        )
        rebuild_result = {
            "status": "skipped",
            "operation": "a_share_cninfo_adjustment_factor_rebuild",
            "production_isolation": True,
            "reason": (
                "factor_cutoff_unavailable"
                if affected_ids
                else "no_affected_instruments"
            ),
            "parameters": {
                "start_date": date(1990, 12, 19).isoformat(),
                "end_date": (
                    factor_end_date.isoformat()
                    if factor_end_date is not None
                    else None
                ),
                "instrument_ids": [],
                "build_canonical": bool(build_canonical),
                "series_version": series_version,
            },
        }
    anomaly_started_at = time.monotonic()
    anomaly_governance = await service._govern_cninfo_daily_anomalies(
        start_date=normalized_start,
        end_date=normalized_end,
        exchanges=cninfo_exchanges,
        cninfo_result=cninfo_result,
        announcement_governance_context=announcement_governance_context,
        rebuild_result=rebuild_result,
        tdx_result=tdx_result,
        enabled=bool(anomaly_llm_enabled),
        max_events=int(anomaly_llm_max_events),
        profile=anomaly_llm_profile,
        verifier_profile=anomaly_llm_verifier_profile,
        download_documents=bool(anomaly_llm_download_documents),
        run_ocr=bool(anomaly_llm_run_ocr),
        auto_promote_validated=bool(anomaly_llm_auto_promote_validated),
        title_max_concurrency=int(anomaly_llm_title_max_concurrency),
        pipeline_mode=anomaly_llm_pipeline_mode,
        pipeline_llm_concurrency=int(anomaly_llm_pipeline_llm_concurrency),
        pipeline_download_concurrency=int(
            anomaly_llm_pipeline_download_concurrency
        ),
        pipeline_document_parse_concurrency=int(
            anomaly_llm_pipeline_document_parse_concurrency
        ),
        pipeline_progress_interval_seconds=float(
            anomaly_llm_pipeline_progress_interval_seconds
        ),
        announcement_xdxr_llm_mode=announcement_xdxr_llm_mode,
        announcement_xdxr_llm_profile=announcement_xdxr_llm_profile,
        announcement_xdxr_llm_requests_per_minute=(
            announcement_xdxr_llm_requests_per_minute
        ),
        announcement_xdxr_low_likelihood=float(
            announcement_xdxr_low_likelihood
        ),
        announcement_xdxr_high_likelihood=float(
            announcement_xdxr_high_likelihood
        ),
        announcement_xdxr_confidence_floor=float(
            announcement_xdxr_confidence_floor
        ),
        announcement_xdxr_max_cases=int(announcement_xdxr_max_cases),
        announcement_xdxr_max_announcements_per_case=int(
            announcement_xdxr_max_announcements_per_case
        ),
    )
    stage_durations["anomaly_llm_seconds"] = (
        time.monotonic() - anomaly_started_at
    )
    inactive_announcement_ids = set(
        (anomaly_governance.get("announcement_only_triage") or {}).get(
            "inactive_instrument_ids"
        )
        or ()
    )
    pending_candidate_ids = sorted({
        *(set(pending_candidate_ids) - inactive_announcement_ids),
        *(anomaly_governance.get("deferred_instrument_ids") or []),
    })
    promoted_instrument_ids = set(
        anomaly_governance.get("promoted_instrument_ids") or []
    )
    factor_rebuild_scope_ids = sorted(
        set(affected_ids) | promoted_instrument_ids
    )
    initial_rebuild_result = rebuild_result
    promotion_rebuild_result: Optional[Dict[str, Any]] = None
    if promoted_instrument_ids and factor_end_date is not None:
        final_rebuild_ids = sorted(promoted_instrument_ids)
        logger.info(
            "[CorporateActionObservationService] Rebuilding factors after "
            "governed anomaly promotion: promoted=%d instruments=%d",
            len(promoted_instrument_ids),
            len(final_rebuild_ids),
        )
        promotion_factor_started_at = time.monotonic()
        promotion_rebuild_result = (
            await service.rebuild_cninfo_primary_adjustment_factors(
                start_date=date(1990, 12, 19),
                end_date=factor_end_date,
                exchanges=normalized_exchanges,
                instrument_ids=final_rebuild_ids,
                dry_run=False,
                build_canonical=bool(
                    build_canonical and not canonical_activation_valid
                ),
                series_version=series_version,
            )
        )
        stage_durations["factor_rebuild_seconds"] = (
            stage_durations.get("factor_rebuild_seconds", 0.0)
            + time.monotonic()
            - promotion_factor_started_at
        )
        rebuild_result = promotion_rebuild_result

    canonical_maintenance, canonical_retry_ids = (
        await run_canonical_incremental_maintenance(
            service,
            maintain_promoted_canonical=maintain_promoted_canonical,
            factor_activation=factor_activation,
            active_canonical_version=active_canonical_version,
            canonical_activation_valid=canonical_activation_valid,
            canonical_status_check_available=canonical_status_check_available,
            canonical_missing_coverage_ids=canonical_missing_coverage_ids,
            factor_rebuild_scope_ids=factor_rebuild_scope_ids,
            cninfo_active_ids=cninfo_active_ids,
            active_ids_by_exchange=active_ids_by_exchange,
            cninfo_supported_exchanges=CNINFO_SUPPORTED_EXCHANGES,
            factor_end_date=factor_end_date,
            initial_rebuild_result=initial_rebuild_result,
            anomaly_governance=anomaly_governance,
            stage_durations=stage_durations,
        )
    )

    pending_factor_ids: Set[str] = set()
    if factor_end_date is None:
        pending_factor_ids.update(factor_rebuild_scope_ids)
    else:
        pending_factor_ids.update(
            await service._load_daily_factor_cutoff_deferred_instrument_ids(
                factor_rebuild_scope_ids,
                cutoff_date=factor_end_date,
                end_date=normalized_end,
            )
        )
        initial_pending_ids = phase_pending_instrument_ids(
            initial_rebuild_result,
            set(affected_ids),
        )
        if promotion_rebuild_result is not None:
            initial_pending_ids.difference_update(promoted_instrument_ids)
            pending_factor_ids.update(
                phase_pending_instrument_ids(
                    promotion_rebuild_result,
                    promoted_instrument_ids,
                )
            )
        pending_factor_ids.update(initial_pending_ids)
    pending_factor_ids.update(canonical_retry_ids)

    factor_retry_state = await persist_daily_factor_retry_queue(
        service.db_ops,
        pending_factor_ids=pending_factor_ids,
        active_ids=active_ids,
        factor_retry_load_error=factor_retry_load_error,
    )
    if announcement_governance_context:
        try:
            pending_candidate_reasons = {
                str(instrument_id): "semantic_anomaly_deferred"
                for instrument_id in (
                    anomaly_governance.get("deferred_instrument_ids") or []
                )
            }
            pending_candidate_reasons.update({
                str(instrument_id): "unmatched_special_announcement"
                for instrument_id in (
                    anomaly_governance.get("unmatched_instrument_ids") or []
                )
            })
            discovery_result["governance"] = (
                service._persist_cninfo_daily_announcement_activity(
                    announcement_governance_context["announcement_scan"],
                    pending_candidate_ids=pending_candidate_ids,
                    pending_candidate_reasons=pending_candidate_reasons,
                    pending_special_announcements_by_instrument=(
                        anomaly_governance.get(
                            "deferred_special_announcements_by_instrument"
                        )
                        or {}
                    ),
                    pending_semantic_event_keys_by_instrument=(
                        anomaly_governance.get(
                            "deferred_semantic_event_keys_by_instrument"
                        )
                        or {}
                    ),
                    announcement_xdxr_cases=(
                        anomaly_governance.get("announcement_xdxr_cases") or []
                    ),
                    pending_factor_instrument_ids=sorted(pending_factor_ids),
                    active_instruments=announcement_governance_context[
                        "active_instruments"
                    ],
                )
            )
        except Exception as exc:
            logger.exception(
                "[CorporateActionObservationService] CNInfo daily announcement "
                "governance persistence failed: %s",
                exc,
            )
            discovery_result["status"] = "partial"
            discovery_result["governance"] = {
                "status": "failed",
                "error": str(exc),
            }

    # If CNInfo refresh is "partial" solely due to partial_missing_fields
    # (e.g., non-ex-right restructuring capitalizations where CNInfo never
    # publishes ex_date) and every such instrument's missing-ex_date events
    # are already terminally resolved in corporate_action_resolution_states,
    # do not degrade the daily operational status to "partial".
    cninfo_counters = cninfo_result.get("counters") or {}
    cninfo_endpoint_metrics = cninfo_result.get("endpoint_metrics") or {}
    cninfo_partial_ids = sorted({
        str(item).strip()
        for item in (cninfo_result.get("partial_instruments") or ())
        if str(item).strip()
    })
    cninfo_missing_fields_only = (
        str(cninfo_result.get("status") or "").strip().lower() == "partial"
        and bool(cninfo_partial_ids)
        and not (cninfo_result.get("errors") or [])
        and int(cninfo_counters.get("indeterminate") or 0) == 0
        and int(cninfo_endpoint_metrics.get("final_retry_failed") or 0) == 0
        and int((cninfo_result.get("universe") or {}).get("pending_count") or 0)
        == 0
    )
    if cninfo_missing_fields_only:
        read_query = getattr(service.db_ops, "execute_read_query", None)
        if callable(read_query):
            try:
                resolved_partial_ids: Set[str] = set()
                for offset in range(0, len(cninfo_partial_ids), 200):
                    chunk = cninfo_partial_ids[offset: offset + 200]
                    params = {
                        f"inst_{idx}": inst_id
                        for idx, inst_id in enumerate(chunk)
                    }
                    placeholders = ", ".join(
                        f":inst_{idx}" for idx in range(len(chunk))
                    )
                    rows = read_query(
                        f"""
                        SELECT obs.instrument_id,
                               COUNT(*) AS missing_total,
                               SUM(
                                   CASE
                                       WHEN EXISTS (
                                           SELECT 1
                                           FROM corporate_action_resolution_states AS st
                                           WHERE st.instrument_id = obs.instrument_id
                                             AND st.source_event_key = obs.source_event_key
                                             AND st.is_terminal = 1
                                       ) THEN 0
                                       ELSE 1
                                   END
                               ) AS missing_unresolved
                        FROM corporate_action_observations AS obs
                        WHERE obs.source = 'cninfo'
                          AND obs.is_current = 1
                          AND obs.instrument_id IN ({placeholders})
                          AND (obs.ex_date IS NULL OR obs.quality_status LIKE 'partial_%')
                        GROUP BY obs.instrument_id
                        """,
                        params,
                    )
                    if inspect.isawaitable(rows):
                        rows = await rows
                    for row in rows or ():
                        if not isinstance(row, Mapping):
                            continue
                        inst_id = str(row.get("instrument_id") or "").strip()
                        missing_total = int(row.get("missing_total") or 0)
                        missing_unresolved = int(
                            row.get("missing_unresolved") or 0
                        )
                        if (
                            inst_id
                            and missing_total > 0
                            and missing_unresolved == 0
                        ):
                            resolved_partial_ids.add(inst_id)
                unresolved_partial_ids = sorted(
                    set(cninfo_partial_ids) - resolved_partial_ids
                )
                cninfo_result["resolved_partial_instruments"] = sorted(
                    resolved_partial_ids
                )
                cninfo_result["unresolved_partial_instruments"] = (
                    unresolved_partial_ids
                )
                if not unresolved_partial_ids and resolved_partial_ids:
                    cninfo_result["status"] = "success"
            except Exception as exc:
                logger.warning(
                    "[CorporateActionObservationService] Failed to verify "
                    "terminal resolution for partial_missing_fields "
                    "instruments (failing closed): %s",
                    exc,
                )

    operational_statuses = {
        str(discovery_result.get("status")),
        str(cninfo_result.get("status")),
        str(quote_cutoff_status),
        str(factor_retry_state.get("status")),
        str(anomaly_governance.get("execution_status")),
        str(canonical_maintenance.get("status")),
        str(bse_official_result.get("status")),
    }
    operational_status = (
        "partial"
        if operational_statuses & {"partial", "failed"}
        or initial_rebuild_result.get("status") == "failed"
        or (
            promotion_rebuild_result is not None
            and promotion_rebuild_result.get("status") == "failed"
        )
        else "success"
    )
    reference_status = (
        "partial"
        if str(tdx_result.get("status")) in {"partial", "failed"}
        else "success"
    )

    readiness = aggregate_maintenance_readiness(
        initial_rebuild_result=initial_rebuild_result,
        promotion_rebuild_result=promotion_rebuild_result,
        affected_ids=affected_ids,
        promoted_instrument_ids=promoted_instrument_ids,
    )
    logger.info(
        "[CorporateActionObservationService] A-share corporate-action incremental "
        "maintenance finished: operational_status=%s readiness=%s "
        "cninfo_candidates=%d affected=%d pending_factors=%d",
        operational_status,
        readiness["data_readiness_status"],
        len(cninfo_candidate_ids),
        len(affected_ids),
        readiness["pending_factor_events"],
    )
    stage_durations["total_seconds"] = time.monotonic() - operation_started_at
    return {
        "status": operational_status,
        "operation": "a_share_cninfo_primary_daily_maintenance",
        "production_isolation": not bool(canonical_maintenance.get("merge")),
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": normalized_exchanges,
            "cninfo_exchanges": cninfo_exchanges,
            "cninfo_excluded_exchanges": cninfo_excluded_exchanges,
            "tdx_exchanges": normalized_exchanges,
            "bse_official_exchanges": (
                ["BSE"] if "BSE" in normalized_exchanges else []
            ),
            "requested_instrument_ids": sorted(requested_ids),
            "active_instrument_count": len(active_ids),
            "cninfo_candidate_count": len(cninfo_candidate_ids),
            "rolling_days": int(rolling_days),
            "announcement_overlap_days": int(announcement_overlap_days),
            "announcement_schedule_mode": normalized_schedule_mode,
            "announcement_start_date": announcement_scan_start.isoformat(),
            "announcement_replayed_history": bool(explicit_start_requested),
            "announcement_run_at": announcement_window["run_at"].isoformat(),
            "announcement_page_size": int(announcement_page_size),
            "announcement_max_pages": int(announcement_max_pages),
            "event_lookahead_days": int(event_lookahead_days),
            "candidate_limit": int(candidate_limit),
            "safety_sweep_size": int(safety_sweep_size),
            "tdx_refresh_mode": str(tdx_refresh_mode),
            "tdx_effective_refresh_mode": effective_tdx_refresh_mode,
            "tdx_rotating_sample_size": int(tdx_rotating_sample_size),
            "maintain_promoted_canonical": bool(maintain_promoted_canonical),
            "active_canonical_series_version": active_canonical_version or None,
            "factor_end_date": (
                factor_end_date.isoformat()
                if factor_end_date is not None
                else None
            ),
            "anomaly_llm_enabled": bool(anomaly_llm_enabled),
            "anomaly_llm_max_events": int(anomaly_llm_max_events),
            "anomaly_llm_profile": anomaly_llm_profile,
            "anomaly_llm_verifier_profile": anomaly_llm_verifier_profile,
            "anomaly_llm_title_max_concurrency": int(
                anomaly_llm_title_max_concurrency
            ),
            "anomaly_llm_pipeline_mode": anomaly_llm_pipeline_mode,
            "anomaly_llm_pipeline_llm_concurrency": int(
                anomaly_llm_pipeline_llm_concurrency
            ),
            "announcement_xdxr_llm_mode": str(announcement_xdxr_llm_mode),
            "announcement_xdxr_llm_profile": str(announcement_xdxr_llm_profile),
            "announcement_xdxr_llm_requests_per_minute": (
                announcement_xdxr_llm_requests_per_minute
            ),
            "announcement_xdxr_low_likelihood": float(
                announcement_xdxr_low_likelihood
            ),
            "announcement_xdxr_high_likelihood": float(
                announcement_xdxr_high_likelihood
            ),
            "announcement_xdxr_confidence_floor": float(
                announcement_xdxr_confidence_floor
            ),
            "announcement_xdxr_max_cases": int(announcement_xdxr_max_cases),
            "announcement_xdxr_max_announcements_per_case": int(
                announcement_xdxr_max_announcements_per_case
            ),
        },
        "candidate_discovery": discovery_result,
        "cninfo_refresh": cninfo_result,
        "bse_official_refresh": bse_official_result,
        "tdx_refresh": tdx_result,
        "stage_durations": {
            key: round(value, 3) for key, value in sorted(stage_durations.items())
        },
        "execution_status": {
            "primary": operational_status,
            "tdx_reference": reference_status,
            "bse_official": bse_official_result.get("status"),
            "reconciliation": readiness["reconciliation_status"],
            "canonical": canonical_maintenance.get("status"),
        },
        "affected_instruments": {
            "count": len(affected_ids),
            "cninfo_count": len(cninfo_affected_ids),
            "tdx_count": len(tdx_affected_ids),
            "instrument_ids": affected_ids[:100],
        },
        "factor_rebuild": rebuild_result,
        "canonical_maintenance": canonical_maintenance,
        "factor_rebuild_phases": {
            "initial_status": initial_rebuild_result.get("status"),
            "initial_readiness": readiness_phase_summary(initial_rebuild_result),
            "post_promotion_status": (
                promotion_rebuild_result.get("status")
                if promotion_rebuild_result is not None
                else "not_run"
            ),
            "post_promotion_readiness": readiness_phase_summary(
                promotion_rebuild_result
            ),
            "post_promotion_instrument_ids": sorted(promoted_instrument_ids),
        },
        "anomaly_governance": anomaly_governance,
        "factor_retry_state": factor_retry_state,
        "factor_cutoff": {
            "status": quote_cutoff_status,
            "requested_end_date": normalized_end.isoformat(),
            "resolved_end_date": (
                factor_end_date.isoformat()
                if factor_end_date is not None
                else None
            ),
            "latest_quote_dates": {
                exchange: value.isoformat()
                for exchange, value in sorted(latest_quote_dates.items())
            },
            "missing_exchanges": missing_quote_exchanges,
        },
        "data_readiness": {
            "status": readiness["data_readiness_status"],
            "pending_factor_events": readiness["pending_factor_events"],
            "cninfo": {
                **readiness["cninfo_readiness"],
                "pending_factor_events": readiness["cninfo_pending_factor_events"],
            },
            "tdx_reference": {
                **readiness["tdx_readiness"],
                "pending_factor_events": readiness["tdx_pending_factor_events"],
            },
            "reconciliation": {
                **readiness["reconciliation_readiness"],
                "status": readiness["reconciliation"].get("status"),
                "totals": readiness["reconciliation"].get("totals") or {},
            },
            "reconciliation_status": readiness["reconciliation"].get("status"),
            "reconciliation_totals": readiness["reconciliation"].get("totals") or {},
            "overall_completeness_status": readiness["overall_completeness"].get(
                "status"
            ),
            "overall_incomplete_instruments": int(
                readiness["overall_completeness"].get(
                    "overall_incomplete_instruments", 0
                )
                or 0
            ),
        },
    }


__all__ = ["maintain_a_share_cninfo_primary_factors"]
