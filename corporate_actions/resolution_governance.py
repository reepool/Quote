"""CNInfo corporate-action resolution governance and reset orchestration.

Migrated from ``data_manager.py``:
- ``reset_cninfo_corporate_action_resolution_governance`` (L25041-25163)
- ``govern_cninfo_corporate_action_resolutions`` (L26626-27429)

Batch asymmetric review, discovery, inventory loading, candidate analysis, and
factor rebuild are invoked via injected callbacks so this module has zero hard
dependencies on Track B2 or ``data_manager``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections import Counter
from copy import deepcopy
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from corporate_actions.models import CorporateActionStage
from corporate_actions.resolution_candidate_helpers import (
    compute_effective_route_rpm_limits,
)
from corporate_actions.state_machine import CorporateActionStateMachine

logger = logging.getLogger("quote_system.corporate_actions.resolution_governance")


async def reset_cninfo_corporate_action_resolution_governance(
    *,
    db_ops: Any,
    research_storage_provider: Optional[Callable[[], Any]] = None,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    source_event_keys: Optional[List[str]] = None,
    include_unanchored: bool = False,
    dry_run: bool = True,
    confirm_reset: bool = False,
) -> Dict[str, Any]:
    """Reset non-resolved CNInfo governance artifacts before an LLM rebuild."""
    from utils.a_share_historical_backfill import (
        coerce_date,
        normalize_string_list,
    )

    normalized_start = coerce_date(start_date, field_name="start_date")
    normalized_end = coerce_date(end_date, field_name="end_date")
    normalized_exchanges = [
        item.upper() for item in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE"]
    unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE"})
    if unsupported:
        raise ValueError(
            "CNInfo resolution reset supports SSE/SZSE only: "
            f"{unsupported}"
        )
    if not dry_run and not confirm_reset:
        raise ValueError(
            "write reset requires confirm_reset=true; run dry_run first"
        )
    logger.info(
        "[CorporateActionResolution] CNInfo resolution reset started: range=%s..%s "
        "exchanges=%s instruments=%s events=%s include_unanchored=%s dry_run=%s",
        normalized_start,
        normalized_end,
        normalized_exchanges,
        len(instrument_ids or []),
        len(source_event_keys or []),
        include_unanchored,
        dry_run,
    )
    quote_result = await db_ops.reset_cninfo_corporate_action_resolution_data(
        start_date=normalized_start,
        end_date=normalized_end,
        exchanges=normalized_exchanges,
        instrument_ids=normalize_string_list(instrument_ids) or None,
        source_event_keys=normalize_string_list(source_event_keys) or None,
        include_unanchored=bool(include_unanchored),
        dry_run=bool(dry_run),
    )
    research_result = {
        "scan_states": 0,
        "announcement_audit_contexts": 0,
        "announcement_audits": 0,
    }
    research_error = None
    try:
        if research_storage_provider is None:
            raise RuntimeError("research_storage_provider is not configured")
        storage = research_storage_provider()
        research_result = await asyncio.to_thread(
            storage.reset_corporate_action_announcement_governance,
            purpose_key="a_share_cninfo_special_action_discovery",
            instrument_ids=quote_result.get("reset_instrument_ids") or [],
            source_event_keys=quote_result.get("reset_source_event_keys") or [],
            preserve_instrument_ids=(
                quote_result.get("protected_instrument_ids") or []
            ),
            preserve_announcement_ids=(
                quote_result.get("protected_announcement_ids") or []
            ),
            dry_run=bool(dry_run),
        )
    except Exception as exc:
        research_error = str(exc)
        logger.exception(
            "[CorporateActionResolution] CNInfo resolution research governance reset failed: %s",
            exc,
        )
    deleted = {
        **(quote_result.get("deleted") or {}),
        **research_result,
    }
    status = "dry_run" if dry_run else (
        "partial" if research_error else "success"
    )
    result = {
        "status": status,
        "operation": "a_share_cninfo_corporate_action_resolution_reset",
        "dry_run": bool(dry_run),
        "confirmed": bool(confirm_reset),
        "production_isolation": True,
        "raw_observation_modified": False,
        "tdx_modified": False,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": normalized_exchanges,
            "instrument_ids": normalize_string_list(instrument_ids),
            "source_event_keys": normalize_string_list(source_event_keys),
            "include_unanchored": bool(include_unanchored),
        },
        "events": {
            "selected": int(quote_result.get("selected_events") or 0),
            "protected_resolved": int(
                quote_result.get("protected_resolved_events") or 0
            ),
            "reset": int(quote_result.get("reset_events") or 0),
        },
        "deleted": deleted,
        "errors": [] if research_error is None else [research_error],
    }
    logger.info(
        "[CorporateActionResolution] CNInfo resolution reset completed: status=%s "
        "selected=%d protected=%d reset=%d rows=%s",
        status,
        result["events"]["selected"],
        result["events"]["protected_resolved"],
        result["events"]["reset"],
        deleted,
    )
    return result


async def govern_cninfo_corporate_action_resolutions(
    *,
    db_ops: Any,
    config: Any,
    inventory_loader: Callable[..., Any],
    candidate_analyzer: Callable[..., Any],
    discovery_runner: Optional[Callable[..., Any]] = None,
    factor_rebuilder: Optional[Callable[..., Any]] = None,
    asymmetric_passthrough_batch_runner: Optional[Callable[..., Any]] = None,
    tdx_asymmetric_match_batch_runner: Optional[Callable[..., Any]] = None,
    state_machine: Optional[CorporateActionStateMachine] = None,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    source_event_keys: Optional[List[str]] = None,
    scopes: Optional[List[str]] = None,
    max_events: int = 100,
    target_offset: int = 0,
    profile: str = "semantic_extraction",
    verifier_profile: str = "corporate_action_semantic_verification",
    resume: bool = True,
    dry_run: bool = True,
    download_documents: bool = True,
    run_ocr: bool = False,
    refresh_documents: bool = False,
    auto_promote_validated: bool = True,
    exclude_reviewed_events: bool = True,
    retry_evidence_unavailable: bool = False,
    window_before_days: int = 30,
    window_after_days: int = 30,
    max_window_days: int = 180,
    max_anchor_gap_days: int = 60,
    page_size: int = 30,
    max_pages: int = 5,
    request_interval_seconds: float = 0.5,
    per_event_timeout_sec: int = 60,
    classify_titles_with_llm: bool = True,
    title_classification_profile: str = "corporate_action_title_classification",
    title_max_titles_per_request: int = 80,
    title_max_concurrency: int = 50,
    pipeline: Optional[Dict[str, Any]] = None,
    sample_limit: int = 20,
    hooks: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Govern unresolved CNInfo events through bounded reusable stages."""
    candidate_analyzer = (
        (hooks or {}).get("analyze_cninfo_corporate_action_candidates")
        or candidate_analyzer
    )
    from data_sources.cninfo_announcement_title_llm import (
        CninfoAnnouncementTitleClassifier,
    )
    from data_sources.cninfo_corporate_action_pipeline import (
        CninfoCorporateActionPipelineConfig,
    )
    from utils.a_share_historical_backfill import (
        coerce_date,
        normalize_string_list,
    )

    normalized_start = coerce_date(start_date, field_name="start_date")
    normalized_end = coerce_date(end_date, field_name="end_date")
    if normalized_end < normalized_start:
        raise ValueError("end_date must not be earlier than start_date")
    normalized_exchanges = [
        item.upper() for item in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE"]
    unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE", "BSE"})
    if unsupported:
        raise ValueError(f"unsupported A-share exchanges: {unsupported}")
    normalized_ids = normalize_string_list(instrument_ids)
    normalized_event_keys = normalize_string_list(source_event_keys)
    normalized_scopes = [
        item.lower() for item in normalize_string_list(scopes)
    ] or ["inventory", "discovery", "resolution"]
    allowed_scopes = {
        "inventory",
        "discovery",
        "resolution",
        "factors",
        "asymmetric_review",
        "tdx_asymmetric_review",
    }
    invalid_scopes = sorted(set(normalized_scopes) - allowed_scopes)
    if invalid_scopes:
        raise ValueError(f"unsupported governance scopes: {invalid_scopes}")
    if "inventory" not in normalized_scopes:
        normalized_scopes.insert(0, "inventory")
    limit = max(1, min(int(max_events), 400))
    offset = max(0, int(target_offset))
    effective_title_max_concurrency = max(
        1,
        min(
            int(title_max_concurrency),
            CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY,
        ),
    )
    pipeline_config = CninfoCorporateActionPipelineConfig.from_mapping(pipeline)
    resolved_verifier_profile = str(verifier_profile or "").strip() or profile
    llm_config = config.get_llm_config()
    pipeline_report = pipeline_config.to_dict()
    effective_rpm, _, effective_verifier_rpm = compute_effective_route_rpm_limits(
        llm_config,
        profile=profile,
        verifier_profile=resolved_verifier_profile,
        business_rpm=pipeline_config.llm_requests_per_minute,
    )
    if effective_rpm is not None:
        pipeline_report["effective_llm_requests_per_minute"] = effective_rpm
    if effective_verifier_rpm is not None:
        pipeline_report["effective_verifier_llm_requests_per_minute"] = (
            effective_verifier_rpm
        )
    run_id = "a_share_cninfo_resolution_governance_" + hashlib.sha256(
        json.dumps(
            {
                "start": normalized_start.isoformat(),
                "end": normalized_end.isoformat(),
                "exchanges": normalized_exchanges,
                "instrument_ids": sorted(normalized_ids),
                "source_event_keys": sorted(normalized_event_keys),
                "scopes": normalized_scopes,
                "max_events": limit,
                "offset": offset,
                "profile": profile,
                "verifier_profile": resolved_verifier_profile,
                "retry_evidence_unavailable": bool(retry_evidence_unavailable),
                "window_before_days": int(window_before_days),
                "window_after_days": int(window_after_days),
                "max_window_days": int(max_window_days),
                "max_anchor_gap_days": int(max_anchor_gap_days),
                "classify_titles_with_llm": bool(classify_titles_with_llm),
                "title_classification_profile": title_classification_profile,
                "title_max_titles_per_request": int(title_max_titles_per_request),
                "title_max_concurrency": effective_title_max_concurrency,
                "pipeline": pipeline_config.to_dict(),
            },
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()[:16]
    logger.info(
        "[CorporateActionResolution] CNInfo resolution governance started: run_id=%s "
        "range=%s..%s exchanges=%s scopes=%s max_events=%s offset=%s dry_run=%s",
        run_id,
        normalized_start,
        normalized_end,
        normalized_exchanges,
        normalized_scopes,
        limit,
        offset,
        dry_run,
    )
    if state_machine is not None:
        state_machine.validate_transition(
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.RESOLUTION,
            reason=f"governance_run:{run_id}",
        )
    inventory = await inventory_loader(
        start_date=normalized_start,
        end_date=normalized_end,
        exchanges=normalized_exchanges,
        instrument_ids=normalized_ids or None,
        source_event_keys=normalized_event_keys or None,
    )
    actionable = [
        item
        for item in inventory
        if not item["is_terminal"] and item["exchange"] in {"SSE", "SZSE"}
    ]
    processable_next_actions = set()
    if "discovery" in normalized_scopes:
        processable_next_actions.update({
            "discover_official_announcements",
            "discover_implementation_evidence",
            "write_discovery_candidates",
        })
        if retry_evidence_unavailable:
            processable_next_actions.add("retry_discovery")
    if "resolution" in normalized_scopes:
        processable_next_actions.update({
            "semantic_resolution",
            "retry_or_review",
            "auto_promote_or_review",
            "repair_document_context",
        })
    processable = [
        item
        for item in actionable
        if (
            item["next_action"] in processable_next_actions
            or (
                item["next_action"] == "retry_failed_stage"
                and (
                    (
                        item["candidate_count"] > 0
                        and "resolution" in normalized_scopes
                    )
                    or (
                        item["candidate_count"] == 0
                        and "discovery" in normalized_scopes
                    )
                )
            )
        )
    ]
    batch = processable[offset : offset + limit]
    batch_keys = [item["source_event_key"] for item in batch]
    batch_key_set = set(batch_keys)
    asymmetric_batch = (
        actionable[offset : offset + limit]
        if "asymmetric_review" in normalized_scopes
        else []
    )
    asymmetric_has_more = (
        "asymmetric_review" in normalized_scopes
        and offset + len(asymmetric_batch) < len(actionable)
    )
    asymmetric_batch_keys = [item["source_event_key"] for item in asymmetric_batch]
    tdx_asymmetric_batch = (
        actionable[offset : offset + limit]
        if "tdx_asymmetric_review" in normalized_scopes
        else []
    )
    tdx_asymmetric_has_more = (
        "tdx_asymmetric_review" in normalized_scopes
        and offset + len(tdx_asymmetric_batch) < len(actionable)
    )
    tdx_asymmetric_batch_keys = [
        item["source_event_key"] for item in tdx_asymmetric_batch
    ]
    repair_key_set = {
        item["source_event_key"]
        for item in batch
        if item["next_action"] == "repair_document_context"
    }
    batch_instruments = sorted({str(item["instrument_id"]) for item in batch})
    has_more = offset + len(batch) < len(processable)
    stage_results: Dict[str, Any] = {"inventory": {"status": "success"}}
    error_by_event: Dict[str, str] = {}
    scan_status_by_event: Dict[str, str] = {}
    overlapped_resolution_results: List[Dict[str, Any]] = []
    overlapped_resolution_keys: Set[str] = set()
    resolution_ready_queue: Optional[asyncio.Queue[Any]] = None
    resolution_consumer: Optional[asyncio.Task[None]] = None
    resolution_sentinel = object()

    if "asymmetric_review" in normalized_scopes:
        if asymmetric_passthrough_batch_runner is None:
            raise ValueError(
                "asymmetric_passthrough_batch_runner is required for asymmetric_review scope"
            )
        stage_results["asymmetric_review"] = (
            await asymmetric_passthrough_batch_runner(
                items=asymmetric_batch,
                dry_run=bool(dry_run),
                exclude_reviewed_events=bool(exclude_reviewed_events),
                ingestion_run_id=run_id,
                sample_limit=int(sample_limit),
            )
        )
    if "tdx_asymmetric_review" in normalized_scopes:
        if tdx_asymmetric_match_batch_runner is None:
            raise ValueError(
                "tdx_asymmetric_match_batch_runner is required for tdx_asymmetric_review scope"
            )
        stage_results["tdx_asymmetric_review"] = (
            await tdx_asymmetric_match_batch_runner(
                items=tdx_asymmetric_batch,
                start_date=normalized_start,
                end_date=normalized_end,
                exchanges=normalized_exchanges,
                dry_run=bool(dry_run),
                exclude_reviewed_events=bool(exclude_reviewed_events),
                ingestion_run_id=run_id,
                sample_limit=int(sample_limit),
            )
        )

    enqueue_ready_resolution = None
    if (
        pipeline_config.mode == "async"
        and not dry_run
        and "discovery" in normalized_scopes
        and "resolution" in normalized_scopes
        and classify_titles_with_llm
    ):
        resolution_ready_queue = asyncio.Queue(
            maxsize=pipeline_config.stage_queue_size
        )

        async def consume_ready_resolutions() -> None:
            stop_after_batch = False
            batch_size = max(1, pipeline_config.llm_concurrency)
            while True:
                first = await resolution_ready_queue.get()
                if first is resolution_sentinel:
                    resolution_ready_queue.task_done()
                    return
                event_keys = [str(first)]
                resolution_ready_queue.task_done()
                coalesce_deadline = asyncio.get_running_loop().time() + 0.5
                while len(event_keys) < batch_size:
                    remaining = (
                        coalesce_deadline - asyncio.get_running_loop().time()
                    )
                    if remaining <= 0:
                        break
                    try:
                        queued = await asyncio.wait_for(
                            resolution_ready_queue.get(),
                            timeout=remaining,
                        )
                    except asyncio.TimeoutError:
                        break
                    resolution_ready_queue.task_done()
                    if queued is resolution_sentinel:
                        stop_after_batch = True
                        break
                    event_keys.append(str(queued))
                try:
                    resolution_result = await candidate_analyzer(
                        start_date=normalized_start,
                        end_date=normalized_end,
                        exchanges=normalized_exchanges,
                        instrument_ids=batch_instruments or None,
                        source_event_keys=event_keys,
                        max_events=len(event_keys),
                        target_offset=0,
                        profile=profile,
                        verifier_profile=resolved_verifier_profile,
                        resume=bool(resume),
                        dry_run=False,
                        download_documents=bool(download_documents),
                        run_ocr=bool(run_ocr),
                        refresh_documents=bool(refresh_documents),
                        discover_candidates=False,
                        auto_promote_validated=bool(auto_promote_validated),
                        exclude_reviewed_events=bool(exclude_reviewed_events),
                        pipeline=pipeline_config.to_dict(),
                        sample_limit=int(sample_limit),
                    )
                except Exception as exc:
                    resolution_result = {
                        "status": "failed",
                        "errors": [
                            {
                                "source_event_key": event_key,
                                "code": "overlapped_resolution_failed",
                                "error": str(exc),
                            }
                            for event_key in event_keys
                        ],
                    }
                overlapped_resolution_results.append(resolution_result)
                if stop_after_batch:
                    return

        async def _enqueue_ready(payload: Dict[str, Any]) -> None:
            event_key = str(payload.get("source_event_key") or "").strip()
            if not event_key or event_key in overlapped_resolution_keys:
                return
            overlapped_resolution_keys.add(event_key)
            await resolution_ready_queue.put(event_key)

        enqueue_ready_resolution = _enqueue_ready
        resolution_consumer = asyncio.create_task(
            consume_ready_resolutions(),
            name="cninfo-resolution-ready-consumer",
        )

    if "discovery" in normalized_scopes:
        discovery_keys = [
            item["source_event_key"]
            for item in batch
            if item["next_action"] in {
                "discover_official_announcements",
                "retry_discovery",
                "discover_implementation_evidence",
                "retry_failed_stage",
                "manual_anchor_or_external_evidence",
            }
            and (
                item["candidate_count"] == 0
                or item["next_action"] in {
                    "discover_implementation_evidence",
                    "retry_discovery",
                }
            )
        ]
        if discovery_keys:
            if discovery_runner is None:
                if resolution_ready_queue is not None:
                    await resolution_ready_queue.put(resolution_sentinel)
                if resolution_consumer is not None:
                    await resolution_consumer
                raise ValueError(
                    "discovery_runner is required for discovery scope"
                )
            logger.info(
                "[CorporateActionResolution] CNInfo resolution governance discovery: "
                "run_id=%s events=%s",
                run_id,
                len(discovery_keys),
            )
            try:
                discovery_result = await discovery_runner(
                    start_date=normalized_start,
                    end_date=normalized_end,
                    exchanges=normalized_exchanges,
                    instrument_ids=batch_instruments or None,
                    source_event_keys=discovery_keys,
                    dry_run=bool(dry_run),
                    max_events=len(discovery_keys),
                    target_offset=0,
                    window_before_days=int(window_before_days),
                    window_after_days=int(window_after_days),
                    max_window_days=int(max_window_days),
                    max_anchor_gap_days=int(max_anchor_gap_days),
                    page_size=int(page_size),
                    max_pages=int(max_pages),
                    request_interval_seconds=request_interval_seconds,
                    per_event_timeout_sec=int(per_event_timeout_sec),
                    classify_titles_with_llm=bool(classify_titles_with_llm),
                    title_classification_profile=title_classification_profile,
                    title_max_titles_per_request=int(
                        title_max_titles_per_request
                    ),
                    title_max_concurrency=effective_title_max_concurrency,
                    on_event_ready=enqueue_ready_resolution,
                    sample_limit=max(len(discovery_keys), int(sample_limit)),
                )
            finally:
                if resolution_ready_queue is not None:
                    await resolution_ready_queue.put(resolution_sentinel)
                if resolution_consumer is not None:
                    await resolution_consumer
            stage_results["discovery"] = discovery_result
            for item in discovery_result.get("target_samples") or []:
                event_key = str(item.get("source_event_key") or "")
                scan_status_by_event[event_key] = (
                    "candidates_unpersisted"
                    if dry_run and int(item.get("candidate_count") or 0) > 0
                    else "success"
                    if int(item.get("candidate_count") or 0) > 0
                    else "complete_no_candidates"
                    if bool(item.get("scan_complete"))
                    else "partial_no_candidates"
                )
            for item in discovery_result.get("skipped_samples") or []:
                event_key = str(item.get("source_event_key") or "")
                if event_key and item.get("reason") == "unbounded_anchor":
                    scan_status_by_event[event_key] = "unbounded_anchor"
            for item in discovery_result.get("errors") or []:
                event_key = str(item.get("source_event_key") or "")
                if event_key:
                    error_by_event[event_key] = str(
                        item.get("error") or "announcement_discovery_failed"
                    )
        else:
            stage_results["discovery"] = {
                "status": "skipped",
                "reason": "no_discovery_targets",
            }
            if resolution_ready_queue is not None:
                await resolution_ready_queue.put(resolution_sentinel)
            if resolution_consumer is not None:
                await resolution_consumer

    if not dry_run and "discovery" in normalized_scopes:
        inventory = await inventory_loader(
            start_date=normalized_start,
            end_date=normalized_end,
            exchanges=normalized_exchanges,
            instrument_ids=normalized_ids or None,
            source_event_keys=normalized_event_keys or None,
            scan_status_by_event=scan_status_by_event,
            error_by_event=error_by_event,
        )

    if "resolution" in normalized_scopes:
        resolution_keys = [
            item["source_event_key"]
            for item in inventory
            if item["source_event_key"] in batch_key_set
            and item["source_event_key"] not in overlapped_resolution_keys
            and item["candidate_count"] > 0
            and not item["is_terminal"]
        ]
        resolution_runs = list(overlapped_resolution_results)
        normal_resolution_keys = [
            key for key in resolution_keys if key not in repair_key_set
        ]
        repair_resolution_keys = [
            key for key in resolution_keys if key in repair_key_set
        ]
        for current_keys, repair_context in (
            (normal_resolution_keys, False),
            (repair_resolution_keys, True),
        ):
            if not current_keys:
                continue
            logger.info(
                "[CorporateActionResolution] CNInfo resolution governance semantic stage: "
                "run_id=%s events=%s document_context_repair=%s",
                run_id,
                len(current_keys),
                repair_context,
            )
            resolution_result = await candidate_analyzer(
                start_date=normalized_start,
                end_date=normalized_end,
                exchanges=normalized_exchanges,
                instrument_ids=batch_instruments or None,
                source_event_keys=current_keys,
                max_events=len(current_keys),
                target_offset=0,
                profile=profile,
                verifier_profile=resolved_verifier_profile,
                resume=False if repair_context else bool(resume),
                dry_run=bool(dry_run),
                download_documents=bool(download_documents),
                run_ocr=bool(run_ocr),
                refresh_documents=bool(refresh_documents),
                document_context_repair=repair_context,
                discover_candidates=False,
                auto_promote_validated=bool(auto_promote_validated),
                exclude_reviewed_events=bool(exclude_reviewed_events),
                pipeline=pipeline_config.to_dict(),
                sample_limit=int(sample_limit),
            )
            resolution_runs.append(resolution_result)
        if resolution_runs:
            if len(resolution_runs) == 1:
                merged_resolution = dict(resolution_runs[0])
            else:
                merged_resolution = deepcopy(resolution_runs[0])
                merged_counts: Counter[str] = Counter()
                merged_errors: List[Dict[str, Any]] = []
                for resolution_run in resolution_runs:
                    merged_counts.update({
                        key: int(value or 0)
                        for key, value in (
                            resolution_run.get("counts") or {}
                        ).items()
                        if isinstance(value, (int, float))
                    })
                    merged_errors.extend(resolution_run.get("errors") or [])
                merged_resolution["status"] = (
                    "partial"
                    if any(
                        str(item.get("status")) in {"partial", "failed"}
                        for item in resolution_runs
                    )
                    else "success"
                )
                merged_resolution["counts"] = dict(merged_counts)
                merged_resolution["errors"] = merged_errors
                merged_targets = dict(merged_resolution.get("targets") or {})
                merged_targets["batch_events"] = sum(
                    int(
                        (item.get("targets") or {}).get("batch_events", 0) or 0
                    )
                    for item in resolution_runs
                )
                merged_resolution["targets"] = merged_targets
                merged_resolution["pipeline_runs"] = [
                    {
                        "status": item.get("status"),
                        "batch_events": int(
                            (item.get("targets") or {}).get("batch_events", 0)
                            or 0
                        ),
                    }
                    for item in resolution_runs
                ]
            merged_resolution["title_overlap"] = {
                "enabled": bool(overlapped_resolution_keys),
                "event_count": len(overlapped_resolution_keys),
                "run_count": len(overlapped_resolution_results),
            }
            stage_results["resolution"] = merged_resolution
            for item in merged_resolution.get("errors") or []:
                event_key = str(item.get("source_event_key") or "")
                if event_key:
                    error_by_event[event_key] = str(
                        item.get("code")
                        or item.get("error")
                        or "resolution_failed"
                    )
        else:
            stage_results["resolution"] = {
                "status": "skipped",
                "reason": "no_candidate_targets",
            }

    final_inventory = await inventory_loader(
        start_date=normalized_start,
        end_date=normalized_end,
        exchanges=normalized_exchanges,
        instrument_ids=normalized_ids or None,
        source_event_keys=normalized_event_keys or None,
        scan_status_by_event=scan_status_by_event,
        error_by_event=error_by_event,
    )
    state_write = {"inserted": 0, "changed": 0, "unchanged": 0, "failed": 0}
    if not dry_run:
        current_identities: Set[Tuple[str, str]] = set()
        for identity_offset in range(0, len(final_inventory), 400):
            identity_chunk = final_inventory[
                identity_offset : identity_offset + 400
            ]
            identity_params: Dict[str, Any] = {}
            identity_clauses = []
            for identity_index, item in enumerate(identity_chunk):
                instrument_key = f"current_instrument_{identity_index}"
                event_key = f"current_event_{identity_index}"
                identity_params[instrument_key] = item["instrument_id"]
                identity_params[event_key] = item["source_event_key"]
                identity_clauses.append(
                    f"(instrument_id = :{instrument_key} "
                    f"AND source_event_key = :{event_key})"
                )
            if not identity_clauses:
                continue
            current_rows = await db_ops.execute_read_query(
                f"""
                SELECT instrument_id, source_event_key
                FROM corporate_action_observations
                WHERE source = 'cninfo'
                  AND is_current = 1
                  AND ({' OR '.join(identity_clauses)})
                """,
                identity_params,
            )
            current_identities.update({
                (
                    str(item.get("instrument_id") or ""),
                    str(item.get("source_event_key") or ""),
                )
                for item in current_rows
            })
        current_inventory = [
            item
            for item in final_inventory
            if (
                str(item.get("instrument_id") or ""),
                str(item.get("source_event_key") or ""),
            )
            in current_identities
        ]
        stale_state_count = len(final_inventory) - len(current_inventory)
        state_write = await db_ops.upsert_corporate_action_resolution_states(
            current_inventory,
            ingestion_run_id=run_id,
        )
        state_write["failed"] = int(state_write.get("failed") or 0) + (
            stale_state_count
        )
        if stale_state_count:
            logger.warning(
                "[CorporateActionResolution] CNInfo governance skipped stale state commits: "
                "run_id=%s stale_events=%s",
                run_id,
                stale_state_count,
            )

    factor_result = None
    factor_exchanges = [
        exchange for exchange in normalized_exchanges if exchange in {"SSE", "SZSE"}
    ]
    if "factors" in normalized_scopes and factor_exchanges:
        if factor_rebuilder is None:
            raise ValueError("factor_rebuilder is required for factors scope")
        factor_result = await factor_rebuilder(
            start_date=normalized_start,
            end_date=normalized_end,
            exchanges=factor_exchanges,
            instrument_ids=normalized_ids or None,
            dry_run=bool(dry_run),
        )
        stage_results["factors"] = factor_result

    state_counts = Counter(
        str(item["resolution_state"]) for item in final_inventory
    )
    next_action_counts = Counter(
        str(item["next_action"])
        for item in final_inventory
        if not item["is_terminal"]
    )
    factor_blockers = [item for item in final_inventory if item["factor_blocking"]]
    asymmetric_next_target_offset = None
    if asymmetric_has_more:
        if dry_run:
            asymmetric_next_target_offset = offset + len(asymmetric_batch)
        else:
            asymmetric_result = stage_results.get("asymmetric_review") or {}
            terminalized_count = sum(
                int(asymmetric_result.get(field_name) or 0)
                for field_name in ("promoted", "updated", "unchanged")
            )
            asymmetric_next_target_offset = max(
                0,
                offset + len(asymmetric_batch) - terminalized_count,
            )
    tdx_asymmetric_next_target_offset = None
    if tdx_asymmetric_has_more:
        if dry_run:
            tdx_asymmetric_next_target_offset = offset + len(tdx_asymmetric_batch)
        else:
            tdx_asymmetric_result = (
                stage_results.get("tdx_asymmetric_review") or {}
            )
            terminalized_count = sum(
                int(tdx_asymmetric_result.get(field_name) or 0)
                for field_name in ("promoted", "updated", "unchanged")
            )
            tdx_asymmetric_next_target_offset = max(
                0,
                offset + len(tdx_asymmetric_batch) - terminalized_count,
            )
    stage_failures = [
        name
        for name, value in stage_results.items()
        if str((value or {}).get("status")) in {"failed", "partial"}
    ]
    status = (
        "dry_run"
        if dry_run
        else "partial"
        if factor_blockers or stage_failures or has_more
        else "success"
    )
    result = {
        "status": status,
        "operation": "a_share_cninfo_corporate_action_resolution_governance",
        "dry_run": bool(dry_run),
        "production_isolation": True,
        "raw_observation_modified": False,
        "production_factor_modified": False,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": normalized_exchanges,
            "instrument_ids": normalized_ids,
            "source_event_keys": normalized_event_keys,
            "scopes": normalized_scopes,
            "max_events": limit,
            "target_offset": offset,
            "retry_evidence_unavailable": bool(retry_evidence_unavailable),
            "window_before_days": int(window_before_days),
            "window_after_days": int(window_after_days),
            "max_window_days": int(max_window_days),
            "max_anchor_gap_days": int(max_anchor_gap_days),
            "page_size": int(page_size),
            "max_pages": int(max_pages),
            "request_interval_seconds": float(request_interval_seconds),
            "per_event_timeout_sec": int(per_event_timeout_sec),
            "classify_titles_with_llm": bool(classify_titles_with_llm),
            "title_classification_profile": title_classification_profile,
            "title_max_titles_per_request": int(title_max_titles_per_request),
            "title_max_concurrency": effective_title_max_concurrency,
            "verifier_profile": resolved_verifier_profile,
            "pipeline": pipeline_report,
        },
        "inventory": {
            "total_events": len(final_inventory),
            "actionable_events": sum(
                1 for item in final_inventory if not item["is_terminal"]
            ),
            "terminal_events": sum(
                1 for item in final_inventory if item["is_terminal"]
            ),
            "factor_blocking_events": len(factor_blockers),
            "source_unsupported_events": state_counts.get(
                "source_not_supported", 0
            ),
            "state_counts": dict(sorted(state_counts.items())),
            "next_action_counts": dict(sorted(next_action_counts.items())),
        },
        "targets": {
            "eligible_events": len(actionable),
            "processable_events": len(processable),
            "batch_events": len(batch),
            "batch_event_keys": batch_keys,
            "asymmetric_batch_events": len(asymmetric_batch),
            "asymmetric_batch_event_keys": asymmetric_batch_keys,
            "asymmetric_has_more": asymmetric_has_more,
            "asymmetric_next_target_offset": asymmetric_next_target_offset,
            "tdx_asymmetric_batch_events": len(tdx_asymmetric_batch),
            "tdx_asymmetric_batch_event_keys": tdx_asymmetric_batch_keys,
            "tdx_asymmetric_has_more": tdx_asymmetric_has_more,
            "tdx_asymmetric_next_target_offset": tdx_asymmetric_next_target_offset,
            "target_offset": offset,
            "has_more": has_more,
            "next_target_offset": (
                offset + len(batch)
                if dry_run and has_more
                else 0
                if has_more
                else None
            ),
        },
        "stages": stage_results,
        "state_write": state_write,
        "factor_rebuild": factor_result,
        "stage_failures": stage_failures,
        "samples": factor_blockers[: max(0, int(sample_limit))],
        "ingestion_run_id": run_id,
    }
    logger.info(
        "[CorporateActionResolution] CNInfo resolution governance finished: run_id=%s "
        "status=%s total=%s actionable=%s terminal=%s blockers=%s states=%s "
        "stage_failures=%s next_offset=%s",
        run_id,
        status,
        len(final_inventory),
        result["inventory"]["actionable_events"],
        result["inventory"]["terminal_events"],
        len(factor_blockers),
        dict(state_counts),
        stage_failures,
        result["targets"]["next_target_offset"],
    )
    return result
