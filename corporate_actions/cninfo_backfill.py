"""CNInfo & BSE official corporate-action backfill and announcement helpers.

Migrates verbatim from ``data_manager.py``:
- ``_persist_corporate_action_announcement_governance`` (L1206-1256)
- ``_corporate_action_report_periods`` (L17796-17806, via ``corporate_actions.policies``)
- ``backfill_a_share_cninfo_corporate_actions`` (L17808-18432)
- ``_refresh_bse_official_recent_corporate_actions`` (L22694-23022)
- ``_fetch_eastmoney_corporate_action_rows`` (L24899-24961)
- ``_scan_official_corporate_action_announcements`` (L24963-25039)
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import date, datetime
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from corporate_actions.policies import (
    corporate_action_report_periods,
    date_from_any,
)

logger = logging.getLogger("quote_system.corporate_actions.cninfo_backfill")


def persist_corporate_action_announcement_governance(
    service: Any,
    *,
    route_result: Any,
    instrument_id: str,
    symbol: str,
    ingestion_run_id: int,
    business_run_id: str,
    selection_metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, int]:
    """Persist generic scan lineage for a corporate-action announcement query."""
    scan_result = getattr(route_result, "scan_result", None)
    if scan_result is None:
        raise ValueError("announcement route result has no scan result")
    storage = service._require_research_storage()
    attempts = [
        asdict(item)
        for item in tuple(getattr(route_result, "attempts", ()) or ())
    ]
    storage.upsert_announcement_scan_state(
        scan_result=scan_result,
        attempts=attempts,
        metadata={
            "fallback_used": bool(
                getattr(route_result, "fallback_used", False)
            ),
            "fallback_reason": getattr(
                route_result, "fallback_reason", None
            ),
            "business_domain": "corporate_action",
            "business_run_id": business_run_id,
            "selection_metadata": selection_metadata or {},
        },
    )
    audited = 0
    for record in scan_result.selected_records:
        storage.store_announcement_audit(
            purpose_key=scan_result.query.purpose_key,
            record=record,
            instrument_id=instrument_id,
            symbol=symbol,
            ingestion_run_id=ingestion_run_id,
            scope_key=scan_result.query.scope.scope_key,
            context_metadata={
                **scan_result.query.scope.source_options,
                "selection_metadata": selection_metadata or {},
                "selection_reasons": list(record.selection_reasons),
            },
        )
        audited += 1
    return {"scan_states_persisted": 1, "audits_persisted": audited}


async def backfill_a_share_cninfo_corporate_actions(
    service: Any,
    *,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    scopes: Optional[List[str]] = None,
    endpoint_targets: Optional[Sequence[Mapping[str, Any]]] = None,
    dry_run: bool = True,
    resume: bool = True,
    chunk_size: int = 50,
    request_interval_seconds: float = 1.0,
    per_instrument_timeout_sec: int = 60,
    checkpoint_id: Optional[str] = None,
    active_only: bool = False,
) -> Dict[str, Any]:
    """Backfill isolated official CNInfo dividend and allotment evidence."""
    from data_sources.cninfo_corporate_actions import (
        ALLOTMENT_PROFILE,
        CNINFO_SOURCE,
        DIVIDEND_PROFILE,
        CninfoCorporateActionProvider,
        CninfoEndpointResult,
    )
    from utils.a_share_historical_backfill import (
        AShareBackfillCheckpointStore,
        coerce_date,
        normalize_string_list,
    )
    from utils.adaptive_throttle import (
        AdaptiveSourceThrottle,
        get_adaptive_source_throttle,
    )

    normalized_start = coerce_date(start_date, field_name="start_date")
    normalized_end = coerce_date(end_date, field_name="end_date")
    if normalized_end < normalized_start:
        raise ValueError("end_date must not be earlier than start_date")
    normalized_exchanges = [
        item.upper() for item in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE", "BSE"]
    unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE", "BSE"})
    if unsupported:
        raise ValueError(f"unsupported A-share exchanges: {unsupported}")
    normalized_ids = set(normalize_string_list(instrument_ids))
    normalized_scopes = [
        item.lower() for item in normalize_string_list(scopes)
    ] or ["dividends", "allotments"]
    unsupported_scopes = sorted(
        set(normalized_scopes) - {"dividends", "allotments"}
    )
    if unsupported_scopes:
        raise ValueError(
            f"unsupported CNInfo corporate-action scopes: {unsupported_scopes}"
        )
    profile_to_scope = {
        DIVIDEND_PROFILE: "dividends",
        ALLOTMENT_PROFILE: "allotments",
    }
    requested_profiles_by_id: Dict[str, Set[str]] = defaultdict(set)
    for target in endpoint_targets or ():
        instrument_id = str(target.get("instrument_id") or "").strip()
        source_profile = str(target.get("source_profile") or "").strip()
        if not instrument_id or source_profile not in profile_to_scope:
            raise ValueError(
                "endpoint targets require a valid instrument_id and "
                f"source_profile, got {target!r}"
            )
        if profile_to_scope[source_profile] not in normalized_scopes:
            raise ValueError(
                f"endpoint target {source_profile} is outside requested scopes"
            )
        requested_profiles_by_id[instrument_id].add(source_profile)
    target_instrument_ids = set(requested_profiles_by_id)
    if normalized_ids and not target_instrument_ids <= normalized_ids:
        raise ValueError(
            "endpoint target instruments must be included in instrument_ids"
        )
    if target_instrument_ids and not normalized_ids:
        normalized_ids = set(target_instrument_ids)
    chunk_size = max(1, min(int(chunk_size), 1000))
    request_interval_seconds = max(0.0, float(request_interval_seconds))
    per_instrument_timeout_sec = max(1, int(per_instrument_timeout_sec))

    universe: List[Dict[str, Any]] = []
    for exchange in normalized_exchanges:
        instruments = await service.db_ops.get_instruments_list(
            exchange=exchange,
            type="stock",
            is_active=True if active_only else None,
        )
        for instrument in instruments:
            instrument_id = str(instrument.get("instrument_id") or "").strip()
            if normalized_ids and instrument_id not in normalized_ids:
                continue
            universe.append({
                "instrument_id": instrument_id,
                "symbol": str(instrument.get("symbol") or "").strip().zfill(6),
                "exchange": exchange,
            })
    universe.sort(key=lambda item: (item["exchange"], item["instrument_id"]))
    universe_ids = {item["instrument_id"] for item in universe}
    missing_requested = sorted(normalized_ids - universe_ids)
    if missing_requested:
        raise ValueError(
            "requested instruments are absent from the selected historical universe: "
            f"{missing_requested[:20]}"
        )
    if not universe:
        raise ValueError("A-share CNInfo corporate-action universe is empty")

    parameters = {
        "start_date": normalized_start,
        "end_date": normalized_end,
        "exchanges": normalized_exchanges,
        "instrument_ids": sorted(normalized_ids),
        "scopes": normalized_scopes,
        "endpoint_targets": [
            {
                "instrument_id": instrument_id,
                "source_profile": source_profile,
            }
            for instrument_id, profiles in sorted(
                requested_profiles_by_id.items()
            )
            for source_profile in sorted(profiles)
        ],
        "resume": bool(resume),
        "chunk_size": chunk_size,
        "request_interval_seconds": request_interval_seconds,
        "per_instrument_timeout_sec": per_instrument_timeout_sec,
        "active_only": bool(active_only),
    }
    identity = hashlib.sha256(json.dumps(
        {
            key: value.isoformat() if isinstance(value, date) else value
            for key, value in parameters.items() if key != "resume"
        },
        sort_keys=True,
    ).encode("utf-8")).hexdigest()[:16]
    resolved_checkpoint_id = checkpoint_id or f"a_share_cninfo_actions_{identity}"
    checkpoint_store = AShareBackfillCheckpointStore(
        service.data_config.get("data_dir", "data")
    )
    result: Dict[str, Any] = {
        "operation": "a_share_cninfo_corporate_action_backfill",
        "status": "dry_run" if dry_run else "running",
        "dry_run": bool(dry_run),
        "checkpoint_id": resolved_checkpoint_id,
        "parameters": {
            **parameters,
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
        },
        "universe": {
            "instrument_count": len(universe),
            "completed_count": 0,
            "pending_count": len(universe),
        },
        "production_isolation": True,
        "endpoint_plan": {
            "target_count": sum(
                len(profiles)
                for profiles in requested_profiles_by_id.values()
            )
            if requested_profiles_by_id
            else len(universe) * len(normalized_scopes),
            "target_counts": dict(sorted(Counter(
                source_profile
                for profiles in requested_profiles_by_id.values()
                for source_profile in profiles
            ).items())) if requested_profiles_by_id else {
                profile: len(universe)
                for profile in (
                    (DIVIDEND_PROFILE,)
                    if normalized_scopes == ["dividends"]
                    else (ALLOTMENT_PROFILE,)
                    if normalized_scopes == ["allotments"]
                    else (DIVIDEND_PROFILE, ALLOTMENT_PROFILE)
                )
            },
            "mode": (
                "targeted" if requested_profiles_by_id else "profile_complete"
            ),
        },
    }
    if dry_run:
        return result

    checkpoint_parameters = dict(parameters)
    checkpoint = (
        checkpoint_store.load(resolved_checkpoint_id, checkpoint_parameters)
        if resume else None
    )
    if checkpoint is None:
        checkpoint = checkpoint_store.initialize(
            resolved_checkpoint_id, checkpoint_parameters, universe
        )
    stage = checkpoint.setdefault("stages", {}).setdefault(
        "cninfo_corporate_actions",
        {
            "completed_instruments": [],
            "partial_instruments": [],
            "errors": [],
        },
    )
    completed = set(stage.get("completed_instruments") or []) if resume else set()
    stage["errors"] = [
        error for error in (stage.get("errors") or [])
        if error.get("instrument_id") not in completed
    ]
    pending = [
        item for item in universe if item["instrument_id"] not in completed
    ]
    result["universe"] = {
        "instrument_count": len(universe),
        "completed_count": len(completed),
        "pending_count": len(pending),
    }

    provider = CninfoCorporateActionProvider(
        request_timeout_seconds=per_instrument_timeout_sec
    )
    provider_throttle = getattr(provider, "adaptive_throttle", None)
    if not isinstance(provider_throttle, AdaptiveSourceThrottle):
        provider_throttle = get_adaptive_source_throttle(CNINFO_SOURCE)
    throttle_before = provider_throttle.snapshot()
    counters = Counter({
        "requested_instruments": 0,
        "requested_endpoints": 0,
        "completed_instruments": len(completed),
        "observations_inserted": 0,
        "observations_changed": 0,
        "observations_unchanged": 0,
        "observations_reactivated": 0,
        "observations_retired": 0,
        "complete_with_events": 0,
        "complete_no_events": 0,
        "partial_missing_fields": 0,
        "indeterminate": 0,
        "missing_ex_date_events": 0,
        "ignored_placeholders": 0,
        "final_retry_targets": 0,
        "final_retry_recovered": 0,
        "final_retry_failed": 0,
    })
    endpoint_request_counts: Counter[str] = Counter()
    observed_instrument_ids: Set[str] = set()
    observed_event_keys: Set[str] = set()
    persisted_event_keys: Set[str] = set()
    persisted_event_keys_by_instrument: Dict[str, Set[str]] = defaultdict(set)
    inserted_event_keys: Set[str] = set()
    changed_event_keys: Set[str] = set()
    reactivated_event_keys: Set[str] = set()
    inserted_instrument_ids: Set[str] = set()
    changed_instrument_ids: Set[str] = set()
    reactivated_instrument_ids: Set[str] = set()
    retired_instrument_ids: Set[str] = set()
    endpoint_specs = []
    if "dividends" in normalized_scopes:
        endpoint_specs.append((DIVIDEND_PROFILE, provider.fetch_dividends))
    if "allotments" in normalized_scopes:
        endpoint_specs.append((ALLOTMENT_PROFILE, provider.fetch_allotments))

    instrument_states: Dict[str, Dict[str, Union[bool, int]]] = {
        item["instrument_id"]: {
            "indeterminate": False,
            "partial": False,
            "pending_retry": 0,
        }
        for item in pending
    }
    final_retry_targets: List[
        Tuple[Dict[str, Any], str, Callable[..., CninfoEndpointResult]]
    ] = []

    async def _persist_endpoint_result(
        item: Dict[str, Any],
        source_profile: str,
        endpoint_result: CninfoEndpointResult,
    ) -> CninfoEndpointResult:
        instrument_id = item["instrument_id"]
        instrument_state = instrument_states[instrument_id]
        observations = endpoint_result.observations
        if observations:
            observed_instrument_ids.add(instrument_id)
            observed_event_keys.update(
                str(observation.get("source_event_key") or "").strip()
                for observation in observations
                if str(observation.get("source_event_key") or "").strip()
            )
        write_stats = await service.db_ops.save_corporate_action_observations(
            observations,
            ingestion_run_id=resolved_checkpoint_id,
            include_event_keys=True,
        )
        if int(write_stats.get("failed", 0)) == 0:
            endpoint_persisted_event_keys = {
                str(observation.get("source_event_key") or "").strip()
                for observation in observations
                if str(observation.get("source_event_key") or "").strip()
            }
            persisted_event_keys.update(endpoint_persisted_event_keys)
            persisted_event_keys_by_instrument[instrument_id].update(
                endpoint_persisted_event_keys
            )
        inserted_event_keys.update(
            write_stats.get("inserted_event_keys") or []
        )
        changed_event_keys.update(
            write_stats.get("changed_event_keys") or []
        )
        reactivated_event_keys.update(
            write_stats.get("reactivated_event_keys") or []
        )
        if int(write_stats.get("inserted", 0)) > 0:
            inserted_instrument_ids.add(instrument_id)
        if int(write_stats.get("changed", 0)) > 0:
            changed_instrument_ids.add(instrument_id)
        if int(write_stats.get("reactivated", 0)) > 0:
            reactivated_instrument_ids.add(instrument_id)
        if int(write_stats.get("failed", 0)) > 0:
            endpoint_result = CninfoEndpointResult(
                source_profile=source_profile,
                coverage_status="indeterminate",
                observations=observations,
                rows_received=endpoint_result.rows_received,
                ignored_placeholders=endpoint_result.ignored_placeholders,
                error=f"observation persistence incomplete: {write_stats}",
            )
        elif endpoint_result.coverage_status != "indeterminate":
            try:
                retired = await service.db_ops.reconcile_corporate_action_observation_snapshot(
                    instrument_id=instrument_id,
                    source=CNINFO_SOURCE,
                    source_profile=source_profile,
                    requested_start_date=normalized_start,
                    requested_end_date=normalized_end,
                    seen_event_keys=[
                        str(observation.get("source_event_key") or "")
                        for observation in observations
                    ],
                    ingestion_run_id=resolved_checkpoint_id,
                )
                counters["observations_retired"] += int(retired)
                if int(retired) > 0:
                    retired_instrument_ids.add(instrument_id)
            except Exception as exc:
                endpoint_result = CninfoEndpointResult(
                    source_profile=source_profile,
                    coverage_status="indeterminate",
                    observations=observations,
                    rows_received=endpoint_result.rows_received,
                    ignored_placeholders=endpoint_result.ignored_placeholders,
                    error=f"observation snapshot reconciliation failed: {exc}",
                )
        for key in ("inserted", "changed", "unchanged", "reactivated"):
            counters[f"observations_{key}"] += int(write_stats.get(key, 0))

        event_dates = [
            date_from_any(observation.get("ex_date"))
            for observation in observations
            if observation.get("ex_date") is not None
        ]
        event_dates = [value for value in event_dates if value is not None]
        missing_ex_dates = sum(
            observation.get("ex_date") is None
            for observation in observations
        )
        counters["missing_ex_date_events"] += int(missing_ex_dates)
        counters["ignored_placeholders"] += int(
            endpoint_result.ignored_placeholders
        )
        counters[endpoint_result.coverage_status] += 1
        try:
            await service.db_ops.upsert_corporate_action_instrument_status({
                "instrument_id": instrument_id,
                "source": CNINFO_SOURCE,
                "source_profile": source_profile,
                "coverage_status": endpoint_result.coverage_status,
                "event_count": len(observations),
                "missing_ex_date_count": missing_ex_dates,
                "requested_start_date": normalized_start,
                "requested_end_date": normalized_end,
                "earliest_event_date": min(event_dates) if event_dates else None,
                "latest_event_date": max(event_dates) if event_dates else None,
                "error_message": endpoint_result.error,
                "ingestion_run_id": resolved_checkpoint_id,
            })
        except Exception as exc:
            counters[endpoint_result.coverage_status] -= 1
            counters["indeterminate"] += 1
            endpoint_result = CninfoEndpointResult(
                source_profile=source_profile,
                coverage_status="indeterminate",
                observations=observations,
                rows_received=endpoint_result.rows_received,
                ignored_placeholders=endpoint_result.ignored_placeholders,
                error=f"coverage persistence failed: {exc}",
            )
        if endpoint_result.coverage_status == "indeterminate":
            instrument_state["indeterminate"] = True
            stage.setdefault("errors", []).append({
                "instrument_id": instrument_id,
                "source_profile": source_profile,
                "reason": endpoint_result.error or "indeterminate response",
            })
        elif endpoint_result.coverage_status == "partial_missing_fields":
            instrument_state["partial"] = True
        return endpoint_result

    def _finalize_instrument(instrument_id: str) -> None:
        instrument_state = instrument_states[instrument_id]
        if int(instrument_state["pending_retry"]) > 0:
            return
        if bool(instrument_state["partial"]):
            stage["partial_instruments"] = sorted(
                set(stage.get("partial_instruments") or []) | {instrument_id}
            )
        else:
            stage["partial_instruments"] = sorted(
                set(stage.get("partial_instruments") or []) - {instrument_id}
            )
        if not bool(instrument_state["indeterminate"]):
            completed.add(instrument_id)
            stage["completed_instruments"] = sorted(completed)
            counters["completed_instruments"] += 1

    for index, item in enumerate(pending, start=1):
        instrument_id = item["instrument_id"]
        counters["requested_instruments"] += 1
        stage["errors"] = [
            error for error in (stage.get("errors") or [])
            if error.get("instrument_id") != instrument_id
        ]
        for source_profile, fetcher in endpoint_specs:
            if (
                requested_profiles_by_id
                and source_profile
                not in requested_profiles_by_id.get(instrument_id, set())
            ):
                continue
            counters["requested_endpoints"] += 1
            endpoint_request_counts[source_profile] += 1
            try:
                endpoint_result = await asyncio.to_thread(
                    fetcher,
                    instrument_id,
                    item["symbol"],
                    start_date=normalized_start,
                    end_date=normalized_end,
                )
            except Exception as exc:
                endpoint_result = CninfoEndpointResult(
                    source_profile=source_profile,
                    coverage_status="indeterminate",
                    observations=[],
                    error=str(exc),
                )
            if (
                endpoint_result.coverage_status == "indeterminate"
                and endpoint_result.retryable
            ):
                counters["final_retry_targets"] += 1
                instrument_states[instrument_id]["pending_retry"] = (
                    int(instrument_states[instrument_id]["pending_retry"]) + 1
                )
                final_retry_targets.append((item, source_profile, fetcher))
            else:
                await _persist_endpoint_result(
                    item,
                    source_profile,
                    endpoint_result,
                )
            if request_interval_seconds:
                await asyncio.sleep(request_interval_seconds)

        _finalize_instrument(instrument_id)
        checkpoint_store.save(checkpoint)
        if index == 1 or index % chunk_size == 0 or index == len(pending):
            logger.info(
                "[CorporateActionObservationService] CNInfo corporate-action progress: "
                "%d/%d completed=%d partial=%d errors=%d observations=%d",
                index,
                len(pending),
                counters["completed_instruments"],
                len(stage.get("partial_instruments") or []),
                len(stage.get("errors") or []),
                counters["observations_inserted"]
                + counters["observations_changed"]
                + counters["observations_unchanged"],
            )

    for retry_index, (
        item,
        source_profile,
        fetcher,
    ) in enumerate(final_retry_targets, start=1):
        instrument_id = item["instrument_id"]
        counters["requested_endpoints"] += 1
        endpoint_request_counts[source_profile] += 1
        try:
            endpoint_result = await asyncio.to_thread(
                fetcher,
                instrument_id,
                item["symbol"],
                start_date=normalized_start,
                end_date=normalized_end,
            )
        except Exception as exc:
            endpoint_result = CninfoEndpointResult(
                source_profile=source_profile,
                coverage_status="indeterminate",
                observations=[],
                error=str(exc),
            )
        endpoint_result = await _persist_endpoint_result(
            item,
            source_profile,
            endpoint_result,
        )
        if endpoint_result.coverage_status == "indeterminate":
            counters["final_retry_failed"] += 1
        else:
            counters["final_retry_recovered"] += 1
        instrument_states[instrument_id]["pending_retry"] = max(
            0,
            int(instrument_states[instrument_id]["pending_retry"]) - 1,
        )
        _finalize_instrument(instrument_id)
        checkpoint_store.save(checkpoint)
        if (
            retry_index == 1
            or retry_index % chunk_size == 0
            or retry_index == len(final_retry_targets)
        ):
            logger.info(
                "[CorporateActionObservationService] CNInfo final endpoint recovery: "
                "%d/%d recovered=%d failed=%d",
                retry_index,
                len(final_retry_targets),
                counters["final_retry_recovered"],
                counters["final_retry_failed"],
            )

    has_partial = bool(stage.get("partial_instruments"))
    has_errors = bool(stage.get("errors"))
    throttle_after = provider_throttle.snapshot()

    def _metric_delta(field_name: str) -> Union[int, float]:
        before_value = getattr(throttle_before, field_name)
        after_value = getattr(throttle_after, field_name)
        return after_value - before_value

    result.update({
        "status": "partial" if has_partial or has_errors else "success",
        "universe": {
            "instrument_count": len(universe),
            "completed_count": len(completed),
            "pending_count": len(universe) - len(completed),
        },
        "counters": dict(counters),
        "endpoint_metrics": {
            "request_counts": dict(sorted(endpoint_request_counts.items())),
            "target_counts": result["endpoint_plan"]["target_counts"],
            "final_retry_targets": int(counters["final_retry_targets"]),
            "final_retry_recovered": int(counters["final_retry_recovered"]),
            "final_retry_failed": int(counters["final_retry_failed"]),
        },
        "adaptive_throttle": {
            "source_key": throttle_after.source_key,
            "http_403_count": int(_metric_delta("http_403_count")),
            "http_429_count": int(_metric_delta("http_429_count")),
            "wait_count": int(_metric_delta("wait_count")),
            "adaptive_wait_seconds": float(
                _metric_delta("total_wait_seconds")
            ),
            "short_cooldown_count": int(
                _metric_delta("cooldown_count")
            ),
            "circuit_trip_count": int(
                _metric_delta("circuit_trip_count")
            ),
            "circuit_wait_seconds": float(
                _metric_delta("circuit_wait_seconds")
            ),
            "ending_interval_seconds": (
                throttle_after.current_interval_seconds
            ),
            "circuit_open": throttle_after.circuit_open,
        },
        "partial_instruments": list(stage.get("partial_instruments") or []),
        "errors": list(stage.get("errors") or [])[:50],
        "announcement_recovery_required": (
            len(stage.get("partial_instruments") or [])
            + int(counters["indeterminate"])
        ),
        "observed_instrument_ids": sorted(observed_instrument_ids),
        "observed_event_keys": sorted(observed_event_keys),
        "persisted_event_keys": sorted(persisted_event_keys),
        "persisted_event_keys_by_instrument": {
            instrument_id: sorted(event_keys)
            for instrument_id, event_keys in sorted(
                persisted_event_keys_by_instrument.items()
            )
            if event_keys
        },
        "inserted_event_keys": sorted(inserted_event_keys),
        "changed_event_keys": sorted(changed_event_keys),
        "reactivated_event_keys": sorted(reactivated_event_keys),
        "inserted_instrument_ids": sorted(inserted_instrument_ids),
        "changed_instrument_ids": sorted(changed_instrument_ids),
        "reactivated_instrument_ids": sorted(reactivated_instrument_ids),
        "retired_instrument_ids": sorted(retired_instrument_ids),
        "affected_instrument_ids": sorted(
            observed_instrument_ids
            | inserted_instrument_ids
            | changed_instrument_ids
            | reactivated_instrument_ids
            | retired_instrument_ids
        ),
    })
    checkpoint_store.save(checkpoint)
    return result


async def refresh_bse_official_recent_corporate_actions(
    service: Any,
    *,
    active_instruments: Sequence[Mapping[str, Any]],
    start_date: date,
    end_date: date,
    page_size: int,
    max_pages: int,
    request_interval_seconds: float,
    request_timeout_seconds: float,
) -> Dict[str, Any]:
    """Scan one bounded BSE market window and persist official evidence."""
    from data_sources.bse_corporate_actions import (
        BSE_DIVIDEND_PROFILE,
        parse_bse_dividend_implementation,
    )
    from data_sources.cninfo_corporate_action_documents import (
        CninfoCorporateActionDocumentService,
        CorporateActionPageText,
    )
    from research.announcements import AnnouncementQuery, AnnouncementScope

    instrument_by_symbol = {
        str(item.get("symbol") or "").strip(): str(
            item.get("instrument_id") or ""
        ).strip()
        for item in active_instruments
        if str(item.get("symbol") or "").strip()
        and str(item.get("instrument_id") or "").strip()
    }
    if not instrument_by_symbol:
        return {
            "status": "skipped",
            "reason": "no_active_bse_instruments",
            "source": "bse",
            "source_profile": BSE_DIVIDEND_PROFILE,
            "coverage_scope": "recent_window_only",
        }
    acquisition_service = service._build_official_announcement_acquisition_service(
        request_timeout_seconds=request_timeout_seconds,
        request_interval_seconds=request_interval_seconds,
    )
    ingestion_run_id = (
        "bse-ca-" + hashlib.sha256(
            f"{start_date.isoformat()}|{end_date.isoformat()}".encode("utf-8")
        ).hexdigest()[:16]
    )
    try:
        route_result = await asyncio.to_thread(
            acquisition_service.acquire,
            AnnouncementQuery(
                purpose_key="a_share_bse_corporate_action_daily",
                source="bse",
                scope=AnnouncementScope(
                    exchange="BSE",
                    market="BSE",
                    start_date=start_date.isoformat(),
                    end_date=end_date.isoformat(),
                    keyword="权益分派实施公告",
                    page_size=max(1, int(page_size)),
                    max_pages=max(1, int(max_pages)),
                ),
            ),
        )
        scan_result = route_result.scan_result
        if scan_result is None:
            raise RuntimeError("bse_announcement_route_returned_no_result")
    except Exception as exc:
        logger.exception(
            "[CorporateActionObservationService] BSE official corporate-action "
            "discovery failed: %s",
            exc,
        )
        return {
            "status": "failed",
            "source": "bse",
            "source_profile": BSE_DIVIDEND_PROFILE,
            "coverage_scope": "recent_window_only",
            "requested_start_date": start_date.isoformat(),
            "requested_end_date": end_date.isoformat(),
            "errors": [str(exc)],
        }

    document_service = CninfoCorporateActionDocumentService(
        research_config=service.research_config
    )
    observations: List[Dict[str, Any]] = []
    parse_diagnostics: List[Dict[str, Any]] = []
    event_counts: Dict[str, int] = defaultdict(int)
    missing_ex_dates: Dict[str, int] = defaultdict(int)
    documents_saved = 0
    documents_reused = 0
    for record in scan_result.records:
        symbol = next(
            (value for value in record.symbols if value in instrument_by_symbol),
            None,
        )
        instrument_id = instrument_by_symbol.get(symbol or "")
        if not instrument_id:
            parse_diagnostics.append({
                "announcement_key": record.announcement_key,
                "status": "skipped",
                "diagnostics": ["instrument_not_in_active_bse_universe"],
            })
            continue
        if not record.attachments:
            parse_diagnostics.append({
                "instrument_id": instrument_id,
                "announcement_key": record.announcement_key,
                "status": "partial",
                "diagnostics": ["official_attachment_missing"],
            })
            missing_ex_dates[instrument_id] += 1
            continue
        try:
            announcement_id = f"bse:{record.source_announcement_id}"
            attachment_url = (
                record.attachments[0].resolved_url
                or record.attachments[0].source_url
            )
            existing = (
                await service.db_ops.get_corporate_action_document_bundle(
                    announcement_id=announcement_id,
                    limit=1000,
                    offset=0,
                )
            )
            stored = (existing.get("items") or [None])[-1]
            stored_metadata = (
                dict(stored.get("metadata") or {}) if stored else {}
            )
            stored_requested_url = (
                stored_metadata.get("requested_source_url")
                or (stored.get("source_url") if stored else None)
            )
            if (
                stored
                and stored.get("pages")
                and str(stored_requested_url or "").strip()
                == str(attachment_url or "").strip()
            ):
                bundle_pages = tuple(
                    CorporateActionPageText(
                        page_number=int(page["page_number"]),
                        text=str(page["text"]),
                        text_hash=str(page["text_hash"]),
                        announcement_id=announcement_id,
                        extraction_method=str(
                            page.get("extraction_method")
                            or "native_text"
                        ),
                        quality_status=str(
                            page.get("quality_status") or "usable"
                        ),
                    )
                    for page in stored["pages"]
                )
                document_metadata = {
                    "announcement_id": announcement_id,
                    "source_url": stored.get("source_url"),
                    "content_hash": stored.get("content_hash"),
                    "archive_path": stored.get("archive_path"),
                    "parser_version": stored.get("parser_version"),
                }
                documents_reused += 1
            else:
                bundle = await asyncio.to_thread(
                    document_service.ingest,
                    announcement_id=announcement_id,
                    source_url=attachment_url,
                    source="bse",
                    title=record.title,
                    announcement_time=record.published_at_raw,
                )
                artifact_row = bundle.artifact_row(
                    title=record.title,
                    announcement_time=record.published_at_raw,
                )
                artifact_row["metadata"] = {
                    **dict(artifact_row.get("metadata") or {}),
                    "requested_source_url": attachment_url,
                }
                await service.db_ops.save_corporate_action_document_bundle(
                    artifact_row,
                    [page.to_row() for page in bundle.pages],
                )
                bundle_pages = tuple(bundle.pages)
                document_metadata = {
                    "announcement_id": bundle.announcement_id,
                    "source_url": bundle.source_url,
                    "content_hash": bundle.content_hash,
                    "archive_path": bundle.archive_path,
                    "parser_version": artifact_row["parser_version"],
                }
                documents_saved += 1
            parsed = parse_bse_dividend_implementation(
                record=record,
                instrument_id=instrument_id,
                pages=bundle_pages,
                document=document_metadata,
                as_of_date=end_date,
            )
        except Exception as exc:
            parsed = None
            parse_diagnostics.append({
                "instrument_id": instrument_id,
                "announcement_key": record.announcement_key,
                "status": "partial",
                "diagnostics": [
                    f"document_processing_failed:{type(exc).__name__}:{exc}"
                ],
            })
            missing_ex_dates[instrument_id] += 1
        if parsed is None:
            continue
        if parsed.observation is not None:
            observations.append(parsed.observation)
            event_counts[instrument_id] += 1
        else:
            missing_ex_dates[instrument_id] += int(
                "ex_date_missing" in parsed.diagnostics
            )
        parse_diagnostics.append({
            "instrument_id": instrument_id,
            "announcement_key": record.announcement_key,
            "status": parsed.status,
            "diagnostics": list(parsed.diagnostics),
        })

    persistence = await service.db_ops.save_corporate_action_observations(
        observations,
        ingestion_run_id=ingestion_run_id,
        include_event_keys=True,
    )
    scan_complete = bool(scan_result.is_complete) and scan_result.status in {
        "success", "success_empty"
    }
    parse_failed_ids = {
        str(item.get("instrument_id") or "").strip()
        for item in parse_diagnostics
        if item.get("status") == "partial" and item.get("instrument_id")
    }
    status_errors: List[Dict[str, str]] = []
    status_instrument_ids = sorted(
        set(event_counts) | parse_failed_ids
    )
    for instrument_id in status_instrument_ids:
        coverage_status = (
            "partial"
            if not scan_complete or instrument_id in parse_failed_ids
            else "complete_with_events"
        )
        try:
            await service.db_ops.upsert_corporate_action_instrument_status({
                "instrument_id": instrument_id,
                "source": "bse",
                "source_profile": BSE_DIVIDEND_PROFILE,
                "coverage_status": coverage_status,
                "event_count": event_counts.get(instrument_id, 0),
                "missing_ex_date_count": missing_ex_dates.get(
                    instrument_id, 0
                ),
                "requested_start_date": start_date,
                "requested_end_date": end_date,
                "earliest_event_date": min(
                    (
                        item["ex_date"] for item in observations
                        if item["instrument_id"] == instrument_id
                    ),
                    default=None,
                ),
                "latest_event_date": max(
                    (
                        item["ex_date"] for item in observations
                        if item["instrument_id"] == instrument_id
                    ),
                    default=None,
                ),
                "error_message": (
                    "; ".join(scan_result.errors) or None
                    if not scan_complete
                    else None
                ),
                "ingestion_run_id": ingestion_run_id,
            })
        except Exception as exc:
            status_errors.append({
                "instrument_id": instrument_id,
                "error": str(exc),
            })
    failed = bool(
        scan_result.status in {"failed", "indeterminate"}
        or persistence.get("failed")
        or status_errors
    )
    partial = bool(
        failed
        or scan_result.status == "degraded"
        or parse_failed_ids
    )
    return {
        "status": "partial" if partial else "success",
        "source": "bse",
        "source_profile": BSE_DIVIDEND_PROFILE,
        "coverage_scope": "recent_window_only",
        "full_history_complete": False,
        "requested_start_date": start_date.isoformat(),
        "requested_end_date": end_date.isoformat(),
        "scan": {
            "status": scan_result.status,
            "is_complete": scan_result.is_complete,
            "stop_reason": scan_result.stop_reason,
            "pages_scanned": scan_result.pages_scanned,
            "announcements_seen": scan_result.announcements_seen,
            "diagnostics": scan_result.diagnostics,
            "errors": list(scan_result.errors),
        },
        "active_instrument_count": len(instrument_by_symbol),
        "matched_announcement_count": len(scan_result.records),
        "parsed_event_count": len(observations),
        "documents_saved": documents_saved,
        "documents_reused": documents_reused,
        "instrument_status_count": len(status_instrument_ids),
        "parse_partial_count": len(parse_failed_ids),
        "parse_diagnostics": parse_diagnostics[:50],
        "persistence": persistence,
        "status_errors": status_errors[:50],
        "affected_instrument_ids": sorted(event_counts),
    }


async def fetch_eastmoney_corporate_action_rows(
    service: Any,
    *,
    start_date: date,
    end_date: date,
    target_symbols: Set[str],
    per_period_timeout_sec: int,
) -> Dict[str, Any]:
    """Fetch implemented-distribution candidates through AkShare/Eastmoney."""
    periods = service._corporate_action_report_periods(start_date, end_date)
    rows: List[Dict[str, Any]] = []
    failed_periods: List[Dict[str, str]] = []
    empty_periods: List[str] = []
    try:
        import akshare as ak
    except ImportError as exc:
        return {
            "status": "unavailable",
            "source": "eastmoney_stock_fhps",
            "adapter": "akshare.stock_fhps_em",
            "rows": [],
            "periods_requested": periods,
            "periods_succeeded": 0,
            "empty_periods": [],
            "failed_periods": [{"period": "*", "error": str(exc)}],
        }

    for index, period in enumerate(periods, start=1):
        try:
            frame = await asyncio.wait_for(
                asyncio.to_thread(ak.stock_fhps_em, date=period),
                timeout=max(1, int(per_period_timeout_sec)),
            )
            if frame is None or frame.empty:
                empty_periods.append(period)
                continue
            period_rows = frame.to_dict(orient="records")
            for row in period_rows:
                symbol = str(row.get("代码") or "").strip().zfill(6)
                if target_symbols and symbol not in target_symbols:
                    continue
                rows.append({**row, "_report_period": period})
        except Exception as exc:
            failed_periods.append({"period": period, "error": str(exc)})
        if index == 1 or index % 4 == 0 or index == len(periods):
            logger.info(
                "[CorporateActionObservationService] corporate-action Eastmoney progress: "
                "%d/%d rows=%d failures=%d",
                index,
                len(periods),
                len(rows),
                len(failed_periods),
            )
    return {
        "status": "partial" if failed_periods else "success",
        "source": "eastmoney_stock_fhps",
        "adapter": "akshare.stock_fhps_em",
        "rows": rows,
        "periods_requested": periods,
        "periods_succeeded": len(periods) - len(failed_periods),
        "empty_periods": empty_periods,
        "failed_periods": failed_periods,
    }


async def scan_official_corporate_action_announcements(
    service: Any,
    *,
    instrument_ids: List[str],
    start_date: date,
    end_date: date,
    per_instrument_timeout_sec: int,
) -> Dict[str, Any]:
    """Scan bounded official implementation-announcement metadata."""
    from research.announcements import AnnouncementQuery, AnnouncementScope

    bounded_request_timeout = max(
        1.0,
        min(20.0, float(per_instrument_timeout_sec) / 3.0),
    )
    acquisition_service = service._build_official_announcement_acquisition_service(
        request_timeout_seconds=bounded_request_timeout,
    )
    records: List[Any] = []
    errors: List[Dict[str, str]] = []
    scanned = 0
    for index, instrument_id in enumerate(instrument_ids, start=1):
        symbol = str(instrument_id).split(".")[0].zfill(6)
        exchange = (
            "SSE"
            if str(instrument_id).endswith(".SH")
            else ("SZSE" if str(instrument_id).endswith(".SZ") else "BSE")
        )
        try:
            route_result = await asyncio.to_thread(
                acquisition_service.acquire,
                AnnouncementQuery(
                    purpose_key="a_share_corporate_action_validation",
                    scope=AnnouncementScope(
                        exchange=exchange,
                        market=exchange,
                        instrument_id=str(instrument_id),
                        symbol=symbol,
                        keyword="权益分派实施公告",
                        start_date=start_date.isoformat(),
                        end_date=end_date.isoformat(),
                        page_size=30,
                        max_pages=20,
                    ),
                ),
            )
            scan_result = route_result.scan_result
            if scan_result is None:
                raise RuntimeError("announcement_route_returned_no_result")
            scanned += 1
            records.extend(scan_result.records)
            errors.extend({
                "instrument_id": instrument_id,
                "error": error,
            } for error in scan_result.errors)
        except Exception as exc:
            errors.append({"instrument_id": instrument_id, "error": str(exc)})
        if index == 1 or index % 10 == 0 or index == len(instrument_ids):
            logger.info(
                "[CorporateActionObservationService] corporate-action "
                "official-announcement progress: %d/%d records=%d errors=%d",
                index,
                len(instrument_ids),
                len(records),
                len(errors),
            )
    return {
        "status": "partial" if errors else "success",
        "source": "cninfo_announcement_metadata",
        "records": records,
        "instruments_requested": len(instrument_ids),
        "instruments_scanned": scanned,
        "errors": errors,
    }


__all__ = [
    "corporate_action_report_periods",
    "persist_corporate_action_announcement_governance",
    "backfill_a_share_cninfo_corporate_actions",
    "refresh_bse_official_recent_corporate_actions",
    "fetch_eastmoney_corporate_action_rows",
    "scan_official_corporate_action_announcements",
]
