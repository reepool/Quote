"""CNInfo special-action effective-date discovery service.

Migrates verbatim from ``data_manager.py``:
- ``discover_cninfo_special_action_effective_dates`` (L27431-28884),
  split cohesively with ``corporate_actions.special_action_discovery_helpers``.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
from collections import Counter
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from corporate_actions.special_action_discovery_helpers import (
    build_classification_events_payload,
    build_special_action_target_groups,
    compute_calendar_bounds,
    load_adjacent_event_dates,
    load_special_action_rows,
    persist_window_announcement_governance,
    prefilter_special_action_scan_items,
    reuse_persisted_title_classifications,
)

logger = logging.getLogger("quote_system.corporate_actions.special_action_discovery")


async def discover_cninfo_special_action_effective_dates(
    service: Any,
    *,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    source_event_keys: Optional[List[str]] = None,
    dry_run: bool = True,
    max_events: int = 500,
    target_offset: int = 0,
    window_before_days: int = 30,
    window_after_days: int = 30,
    max_window_days: int = 180,
    max_anchor_gap_days: int = 60,
    page_size: int = 30,
    max_pages: int = 5,
    request_interval_seconds: float = 0.5,
    per_event_timeout_sec: int = 60,
    classify_titles_with_llm: bool = False,
    title_classification_profile: str = "corporate_action_title_classification",
    title_max_titles_per_request: int = 80,
    title_max_concurrency: int = 50,
    title_llm_client: Optional[Any] = None,
    reuse_existing_title_classifications: bool = False,
    on_event_ready: Optional[Callable[[Dict[str, Any]], Any]] = None,
    sample_limit: int = 20,
) -> Dict[str, Any]:
    """Discover candidate official documents for unresolved special actions."""
    from data_sources.cninfo_announcement_title_llm import (
        TITLE_CLASSIFICATION_PROMPT_VERSION,
        TITLE_CLASSIFICATION_SCHEMA_VERSION,
        CninfoAnnouncementTitleClassifier,
        TitleClassificationEventOutcome,
    )
    from data_sources.cninfo_corporate_actions import CNINFO_SUPPORTED_EXCHANGES
    from data_sources.cninfo_special_action_resolution import (
        announcement_match_reasons,
        best_structured_anchor,
        build_candidate_evidence,
        build_classified_announcement_evidence,
        build_prefiltered_announcement_evidence,
        build_search_targets,
        classify_cninfo_announcement_title_prefilter,
        is_implementation_grade_decision,
        parse_date,
    )
    from research.announcements import AnnouncementQuery, AnnouncementScope
    from utils.a_share_historical_backfill import coerce_date, normalize_string_list

    normalized_start = coerce_date(start_date, field_name="start_date")
    normalized_end = coerce_date(end_date, field_name="end_date")
    if normalized_end < normalized_start:
        raise ValueError("end_date must not be earlier than start_date")
    normalized_exchanges = [
        value.upper() for value in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE"]
    unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE", "BSE"})
    if unsupported:
        raise ValueError(f"unsupported A-share exchanges: {unsupported}")
    scan_exchanges = [
        value for value in normalized_exchanges
        if value in CNINFO_SUPPORTED_EXCHANGES
    ]
    excluded_exchanges = [
        value for value in normalized_exchanges
        if value not in CNINFO_SUPPORTED_EXCHANGES
    ]
    requested_ids = sorted(set(normalize_string_list(instrument_ids)))
    requested_event_keys = sorted(set(normalize_string_list(source_event_keys)))
    effective_title_max_concurrency = max(
        1,
        min(
            int(title_max_concurrency),
            CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY,
        ),
    )

    rows = await load_special_action_rows(
        service.db_ops,
        scan_exchanges=scan_exchanges,
        requested_ids=requested_ids,
        requested_event_keys=requested_event_keys,
    )
    row_instrument_ids = sorted({
        str(row.get("instrument_id") or "").strip()
        for row in rows
        if row.get("instrument_id")
    })
    event_dates_by_instrument = await load_adjacent_event_dates(
        service.db_ops,
        row_instrument_ids,
        parse_date=parse_date,
    )
    calendar_start, calendar_end = compute_calendar_bounds(
        rows,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        parse_date=parse_date,
    )
    trading_days_by_exchange: Dict[str, List[date]] = {}
    for exchange in scan_exchanges:
        trading_days_by_exchange[exchange] = await service.db_ops.get_trading_days(
            exchange=exchange,
            start_date=calendar_start,
            end_date=calendar_end,
            is_trading_day=True,
        )

    (
        target_groups,
        skipped_outside_range,
        skipped_without_bounded_anchor,
        skipped_target_results,
    ) = build_special_action_target_groups(
        rows,
        event_dates_by_instrument=event_dates_by_instrument,
        trading_days_by_exchange=trading_days_by_exchange,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        requested_event_keys=requested_event_keys,
        window_before_days=window_before_days,
        window_after_days=window_after_days,
        max_window_days=max_window_days,
        max_anchor_gap_days=max_anchor_gap_days,
        build_search_targets=build_search_targets,
        parse_date=parse_date,
    )

    total_searchable_events = len(target_groups)
    target_limit = min(5000, max(1, int(max_events)))
    normalized_target_offset = max(0, int(target_offset))
    batch_end_offset = min(
        total_searchable_events,
        normalized_target_offset + target_limit,
    )
    target_groups = target_groups[normalized_target_offset:batch_end_offset]
    has_more_targets = batch_end_offset < total_searchable_events
    identity = hashlib.sha256(json.dumps({
        "start_date": normalized_start.isoformat(),
        "end_date": normalized_end.isoformat(),
        "exchanges": scan_exchanges,
        "instrument_ids": requested_ids,
        "source_event_keys": requested_event_keys,
        "target_offset": normalized_target_offset,
        "target_keys": [
            group["targets"][0].source_event_key for group in target_groups
        ],
    }, sort_keys=True).encode("utf-8")).hexdigest()[:16]
    run_id = f"a_share_cninfo_special_action_{identity}"
    bounded_request_timeout = max(
        1.0,
        min(20.0, float(per_event_timeout_sec) / 3.0),
    )
    effective_request_interval = max(0.2, float(request_interval_seconds))
    announcement_service = service._build_official_announcement_acquisition_service(
        request_timeout_seconds=bounded_request_timeout,
        request_interval_seconds=effective_request_interval,
    )
    evidence_rows: List[Dict[str, Any]] = []
    target_results: List[Dict[str, Any]] = []
    errors: List[Dict[str, str]] = []
    announcement_governance: Dict[str, Any] = {
        "ingestion_run_id": None,
        "scan_states_persisted": 0,
        "audits_persisted": 0,
        "errors": 0,
    }
    if not dry_run and target_groups:
        try:
            storage = service._require_research_storage()
            announcement_governance["ingestion_run_id"] = await asyncio.to_thread(
                storage.start_ingestion_run,
                domain="corporate_actions",
                job_name="a_share_cninfo_special_action_discovery",
                market=",".join(scan_exchanges),
                source="cninfo",
                mode="announcement_governance",
                metadata={
                    "business_run_id": run_id,
                    "target_count": len(target_groups),
                    "target_offset": normalized_target_offset,
                },
            )
            logger.info(
                "[CorporateActionObservationService] CNInfo special-action "
                "announcement governance started: business_run_id=%s "
                "ingestion_run_id=%s targets=%d",
                run_id,
                announcement_governance["ingestion_run_id"],
                len(target_groups),
            )
        except Exception as exc:
            announcement_governance["errors"] += 1
            logger.warning(
                "[CorporateActionObservationService] CNInfo special-action "
                "announcement governance start failed: business_run_id=%s error=%s",
                run_id,
                exc,
            )
            errors.append({
                "instrument_id": "",
                "source_event_key": "",
                "error": f"announcement_governance_run_start_failed: {exc}",
            })

    scan_items: List[Dict[str, Any]] = []
    for index, group in enumerate(target_groups, start=1):
        row = group["row"]
        row_targets = group["targets"]
        primary_target = row_targets[0]
        symbol = primary_target.instrument_id.split(".")[0].zfill(6)
        exchange = (
            "SSE" if primary_target.instrument_id.endswith(".SH") else "SZSE"
        )
        records_by_id: Dict[str, Any] = {}
        route_results = []
        window_results = []
        event_errors = []
        for window_index, target in enumerate(row_targets, start=1):
            try:
                route_result = await asyncio.to_thread(
                    announcement_service.acquire,
                    AnnouncementQuery(
                        purpose_key="a_share_cninfo_special_action_discovery",
                        scope=AnnouncementScope(
                            exchange=exchange,
                            market=exchange,
                            instrument_id=target.instrument_id,
                            symbol=symbol,
                            start_date=target.start_date.isoformat(),
                            end_date=target.end_date.isoformat(),
                            page_size=min(50, max(1, int(page_size))),
                            max_pages=min(20, max(1, int(max_pages))),
                            source_options={
                                "source_event_key": target.source_event_key,
                                "window_index": window_index,
                                "search_basis": target.search_basis,
                                "search_start_date": target.start_date.isoformat(),
                                "search_end_date": target.end_date.isoformat(),
                            },
                        ),
                    ),
                    selectors=(
                        None
                        if classify_titles_with_llm
                        else [
                            lambda record, current=target: announcement_match_reasons(
                                current, record.title
                            )
                        ]
                    ),
                )
                scan_result = route_result.scan_result
                if scan_result is None:
                    raise RuntimeError("announcement_route_returned_no_result")
                route_results.append((target, route_result))
                for record in scan_result.records:
                    records_by_id.setdefault(
                        str(record.source_announcement_id), record
                    )
                window_results.append({
                    "search_start_date": target.start_date.isoformat(),
                    "search_end_date": target.end_date.isoformat(),
                    "search_basis": target.search_basis,
                    "anchor_roles": list(target.anchor_roles),
                    "source_anchor_dates": [
                        value.isoformat()
                        for value in target.source_anchor_dates
                    ],
                    "announcements_seen": scan_result.announcements_seen,
                    "status": scan_result.status,
                    "stop_reason": scan_result.stop_reason,
                })
                if not scan_result.cursor_commit_allowed:
                    event_errors.append(
                        "announcement_scan_incomplete: "
                        f"status={scan_result.status} "
                        f"stop_reason={scan_result.stop_reason}"
                    )
                event_errors.extend(scan_result.errors)
            except Exception as exc:
                event_errors.append(str(exc))
            if window_index < len(row_targets):
                await asyncio.sleep(effective_request_interval)
        scan_items.append({
            "row": row,
            "primary_target": primary_target,
            "targets": row_targets,
            "symbol": symbol,
            "records": list(records_by_id.values()),
            "route_results": route_results,
            "search_windows": window_results,
            "errors": event_errors,
        })
        for error in event_errors:
            errors.append({
                "instrument_id": primary_target.instrument_id,
                "source_event_key": primary_target.source_event_key,
                "error": error,
            })
        if index == 1 or index % 10 == 0 or index == len(target_groups):
            logger.info(
                "[CorporateActionObservationService] CNInfo special-action scan "
                "progress: %d/%d windows=%d announcements=%d errors=%d",
                index,
                len(target_groups),
                sum(len(item["targets"]) for item in scan_items),
                sum(len(item["records"]) for item in scan_items),
                len(errors),
            )
        if index < len(target_groups):
            await asyncio.sleep(effective_request_interval)

    (
        prefiltered_title_count,
        title_prefilter_reason_counts,
        title_prefilter_samples,
    ) = prefilter_special_action_scan_items(
        scan_items,
        sample_limit=sample_limit,
        classify_prefilter=classify_cninfo_announcement_title_prefilter,
    )

    title_batch = None
    title_classification_error: Optional[str] = None
    classification_items = [item for item in scan_items if item["records"]]
    reused_classification_events: Dict[str, Dict[str, Any]] = {}
    reused_title_count = 0
    pending_classification_items = list(classification_items)
    classified_event_state: Dict[str, Dict[str, Any]] = {}
    prepersisted_evidence_keys: Set[Tuple[str, str]] = set()
    early_write_result = Counter({
        "inserted": 0,
        "changed": 0,
        "unchanged": 0,
        "failed": 0,
    })

    if (
        classify_titles_with_llm
        and reuse_existing_title_classifications
        and classification_items
    ):
        (
            reused_classification_events,
            reused_title_count,
            pending_classification_items,
        ) = await reuse_persisted_title_classifications(
            service.db_ops,
            classification_items,
            title_classification_profile=title_classification_profile,
            prompt_version=TITLE_CLASSIFICATION_PROMPT_VERSION,
            schema_version=TITLE_CLASSIFICATION_SCHEMA_VERSION,
            build_classified_announcement_evidence=build_classified_announcement_evidence,
            dry_run=dry_run,
            on_event_ready=on_event_ready,
            prepersisted_evidence_keys=prepersisted_evidence_keys,
        )

    scan_item_by_event = {
        item["primary_target"].source_event_key: item
        for item in pending_classification_items
    }

    async def publish_classified_event(
        outcome: TitleClassificationEventOutcome,
    ) -> None:
        item = scan_item_by_event.get(outcome.source_event_key)
        if item is None:
            return
        target = item["primary_target"]
        decisions = dict(outcome.decisions)
        applicability = dict(outcome.applicability or {})
        lineage = list(outcome.lineage)
        event_evidence = (
            []
            if outcome.error
            else build_classified_announcement_evidence(
                target,
                item["records"],
                decisions=decisions,
                applicability=applicability,
                lineage=lineage,
                search_windows=item["search_windows"],
            )
        )
        classified_event_state[outcome.source_event_key] = {
            "decisions": decisions,
            "applicability": applicability,
            "lineage": lineage,
            "event_evidence": event_evidence,
            "error": outcome.error,
        }
        if dry_run or outcome.error or not event_evidence:
            return
        try:
            saved = await service.db_ops.save_corporate_action_effective_date_evidence(
                event_evidence,
                ingestion_run_id=run_id,
            )
        except Exception as exc:
            classified_event_state[outcome.source_event_key][
                "early_persistence_error"
            ] = str(exc)
            logger.warning(
                "[CorporateActionObservationService] CNInfo early event evidence "
                "persistence failed; deferring to final batch: event=%s error=%s",
                target.source_event_key,
                exc,
            )
            return
        if int(saved.get("failed", 0) or 0) > 0:
            return
        for key in early_write_result:
            early_write_result[key] += int(saved.get(key, 0) or 0)
        prepersisted_evidence_keys.update(
            (
                str(row.get("source_event_key") or ""),
                str(row.get("evidence_key") or ""),
            )
            for row in event_evidence
            if row.get("evidence_key")
        )
        candidate_count = sum(
            row.get("resolution_status") == "candidate"
            for row in event_evidence
        )
        event_applicability = str(
            applicability.get("event_applicability") or ""
        ).strip()
        if (
            candidate_count <= 0
            or on_event_ready is None
            or event_applicability in {"non_effective", "scope_mismatch"}
        ):
            return
        callback_result = on_event_ready({
            "instrument_id": target.instrument_id,
            "source_event_key": target.source_event_key,
            "candidate_count": candidate_count,
        })
        if inspect.isawaitable(callback_result):
            await callback_result

    if classify_titles_with_llm and pending_classification_items:
        llm_config = service.config.get_llm_config()
        logical_profile_enabled = llm_config.is_logical_profile_enabled(
            title_classification_profile
        )
        try:
            title_route_fingerprint = llm_config.route_fingerprint(
                title_classification_profile
            )
        except (AttributeError, ValueError):
            title_route_fingerprint = None
        if title_llm_client is None:
            if not llm_config.enabled or not logical_profile_enabled:
                title_classification_error = "title_classification_llm_disabled"
            else:
                title_llm_client = service._get_or_create_llm_client()
        if title_classification_error is None:
            title_classifier = CninfoAnnouncementTitleClassifier(
                title_llm_client,
                profile=title_classification_profile,
                model_identity=title_route_fingerprint,
                max_titles_per_request=title_max_titles_per_request,
                max_concurrency=effective_title_max_concurrency,
            )
            classification_events = build_classification_events_payload(
                pending_classification_items
            )
            logger.info(
                "[CorporateActionObservationService] CNInfo title classification "
                "started: events=%d titles=%d profile=%s max_concurrency=%d",
                len(classification_events),
                sum(len(item["announcements"]) for item in classification_events),
                title_classification_profile,
                title_classifier.max_concurrency,
            )
            try:
                title_batch = await title_classifier.classify(
                    classification_events,
                    tolerate_event_errors=True,
                    on_event_complete=(
                        publish_classified_event
                        if on_event_ready is not None and not dry_run
                        else None
                    ),
                )
                logger.info(
                    "[CorporateActionObservationService] CNInfo title classification "
                    "completed: events=%d titles=%d requests=%d max_concurrency=%d "
                    "peak_concurrency=%d event_errors=%d isolated_retries=%d/%d",
                    title_batch.input_event_count,
                    title_batch.input_title_count,
                    title_batch.request_count,
                    title_batch.max_concurrency,
                    title_batch.peak_concurrency,
                    len(title_batch.errors_by_event),
                    title_batch.isolated_retry_request_count,
                    title_batch.isolated_retry_event_count,
                )
            except Exception as exc:
                title_classification_error = "title_classification_failed: " + str(exc)
                logger.exception(
                    "[CorporateActionObservationService] CNInfo title classification "
                    "failed: %s",
                    exc,
                )

    candidate_evidence_count = 0
    rejected_evidence_count = 0
    for index, item in enumerate(scan_items, start=1):
        target = item["primary_target"]
        event_key = target.source_event_key
        event_evidence: List[Dict[str, Any]] = build_prefiltered_announcement_evidence(
            target,
            item["prefiltered_records"],
            search_windows=item["search_windows"],
        )
        applicability: Dict[str, Any] = {}
        lineage: List[Dict[str, Any]] = []
        decisions: Dict[str, Dict[str, Any]] = {}
        if classify_titles_with_llm:
            if not item["records"]:
                pass
            elif event_key in reused_classification_events:
                reused = reused_classification_events[event_key]
                decisions = dict(reused.get("decisions") or {})
                applicability = dict(reused.get("applicability") or {})
                lineage = list(reused.get("lineage") or [])
                event_evidence.extend(reused.get("event_evidence") or ())
            elif title_batch is None:
                errors.append({
                    "instrument_id": target.instrument_id,
                    "source_event_key": event_key,
                    "error": title_classification_error or "title_classification_unavailable",
                })
            elif event_key in title_batch.errors_by_event:
                errors.append({
                    "instrument_id": target.instrument_id,
                    "source_event_key": event_key,
                    "error": (
                        "title_classification_failed: "
                        + title_batch.errors_by_event[event_key]
                    ),
                })
                lineage = title_batch.lineage_by_event.get(event_key, [])
            else:
                classified = classified_event_state.get(event_key) or {}
                decisions = classified.get("decisions") or (
                    title_batch.decisions_by_event.get(event_key, {})
                )
                applicability = classified.get("applicability") or (
                    title_batch.applicability_by_event.get(event_key, {})
                )
                lineage = classified.get("lineage") or (
                    title_batch.lineage_by_event.get(event_key, [])
                )
                classified_evidence = classified.get("event_evidence") or (
                    build_classified_announcement_evidence(
                        target,
                        item["records"],
                        decisions=decisions,
                        applicability=applicability,
                        lineage=lineage,
                        search_windows=item["search_windows"],
                    )
                )
                event_evidence.extend(classified_evidence)
        else:
            evidence_by_key = {}
            filtered_ids = {
                str(record.source_announcement_id)
                for record, _ in item["prefiltered_records"]
            }
            for window_target, route_result in item["route_results"]:
                scan_result = route_result.scan_result
                for evidence in build_candidate_evidence(
                    window_target,
                    (
                        record for record in scan_result.selected_records
                        if str(record.source_announcement_id) not in filtered_ids
                    ) if scan_result else (),
                ):
                    evidence_by_key[evidence["evidence_key"]] = evidence
            event_evidence.extend(evidence_by_key.values())
        evidence_rows.extend(event_evidence)
        event_candidates = [
            row for row in event_evidence if row["resolution_status"] == "candidate"
        ]
        event_rejected = [
            row for row in event_evidence if row["resolution_status"] == "rejected"
        ]
        candidate_evidence_count += len(event_candidates)
        rejected_evidence_count += len(event_rejected)
        if not classify_titles_with_llm:
            event_title_status = "lexical_fallback"
        elif not item["records"]:
            event_title_status = "not_required"
        elif event_key in reused_classification_events:
            event_title_status = "reused"
        elif title_batch is None or event_key in title_batch.errors_by_event:
            event_title_status = "failed"
        else:
            event_title_status = "success"

        selected_ids = {
            announcement_id
            for announcement_id, decision in decisions.items()
            if is_implementation_grade_decision(decision)
        }
        if not dry_run and announcement_governance["ingestion_run_id"] is not None:
            await persist_window_announcement_governance(
                service,
                item=item,
                target=target,
                event_key=event_key,
                run_id=run_id,
                ingestion_run_id=int(announcement_governance["ingestion_run_id"]),
                classify_titles_with_llm=classify_titles_with_llm,
                decisions=decisions,
                selected_ids=selected_ids,
                applicability=applicability,
                lineage=lineage,
                announcement_governance=announcement_governance,
                errors=errors,
            )
        target_results.append({
            "instrument_id": target.instrument_id,
            "source_event_key": event_key,
            "event_class": target.event_class,
            "search_windows": item["search_windows"],
            "candidate_effective_dates": [
                value.isoformat() for value in target.candidate_effective_dates
            ],
            "announcements_seen": len(item["all_records"]),
            "titles_prefiltered": len(item["prefiltered_records"]),
            "titles_sent_to_classifier": len(item["records"]),
            "candidate_count": len(event_candidates),
            "rejected_count": len(event_rejected),
            "title_classification_status": event_title_status,
            "event_applicability": applicability,
            "best_anchor_date": (
                None
                if best_structured_anchor(item["row"]) is None
                else best_structured_anchor(item["row"]).isoformat()
            ),
            "scan_complete": bool(
                item["search_windows"]
                and not item["errors"]
                and event_title_status in {"success", "not_required", "reused"}
                and all(
                    str(window.get("status") or "").lower()
                    in {"success", "success_empty"}
                    for window in item["search_windows"]
                )
            ),
            "classification_samples": list(decisions.values())[:10],
            "errors": list(item["errors"]),
        })
        if index == 1 or index % 10 == 0 or index == len(scan_items):
            logger.info(
                "[CorporateActionObservationService] CNInfo special-action "
                "selection progress: %d/%d candidates=%d rejected=%d "
                "governed_scans=%d audited=%d errors=%d",
                index,
                len(scan_items),
                candidate_evidence_count,
                rejected_evidence_count,
                announcement_governance["scan_states_persisted"],
                announcement_governance["audits_persisted"],
                len(errors),
            )

    write_result = dict(early_write_result)
    write_exception: Optional[Exception] = None
    if not dry_run:
        remaining_evidence_rows = [
            row for row in evidence_rows
            if (
                str(row.get("source_event_key") or ""),
                str(row.get("evidence_key") or ""),
            )
            not in prepersisted_evidence_keys
        ]
        try:
            if remaining_evidence_rows:
                saved = await service.db_ops.save_corporate_action_effective_date_evidence(
                    remaining_evidence_rows,
                    ingestion_run_id=run_id,
                )
                for key in write_result:
                    write_result[key] += int(saved.get(key, 0) or 0)
        except Exception as exc:
            write_exception = exc
            write_result["failed"] += max(1, len(remaining_evidence_rows))
            errors.append({
                "instrument_id": "",
                "source_event_key": "",
                "error": f"corporate_action_evidence_write_failed: {exc}",
            })
    status = (
        "failed"
        if write_exception is not None
        else "partial"
        if (
            errors
            or int(write_result.get("failed", 0) or 0) > 0
            or (has_more_targets and not dry_run)
        )
        else "dry_run" if dry_run else "success"
    )
    if announcement_governance["ingestion_run_id"] is not None:
        try:
            storage = service._require_research_storage()
            await asyncio.to_thread(
                storage.finish_ingestion_run,
                int(announcement_governance["ingestion_run_id"]),
                status=status,
                rows_written=int(announcement_governance["audits_persisted"]),
                error_message=(
                    "; ".join(item["error"] for item in errors[:3])
                    if status in {"partial", "failed"}
                    else None
                ),
                metadata={
                    "business_run_id": run_id,
                    "scan_states_persisted": announcement_governance[
                        "scan_states_persisted"
                    ],
                    "audits_persisted": announcement_governance["audits_persisted"],
                    "governance_errors": announcement_governance["errors"],
                },
            )
            logger.info(
                "[CorporateActionObservationService] CNInfo special-action "
                "announcement governance finished: business_run_id=%s "
                "ingestion_run_id=%s status=%s scans=%d audits=%d errors=%d",
                run_id,
                announcement_governance["ingestion_run_id"],
                status,
                announcement_governance["scan_states_persisted"],
                announcement_governance["audits_persisted"],
                announcement_governance["errors"],
            )
        except Exception as exc:
            announcement_governance["errors"] += 1
            logger.warning(
                "[CorporateActionObservationService] CNInfo special-action "
                "announcement governance finish failed: business_run_id=%s "
                "ingestion_run_id=%s error=%s",
                run_id,
                announcement_governance["ingestion_run_id"],
                exc,
            )
            errors.append({
                "instrument_id": "",
                "source_event_key": "",
                "error": f"announcement_governance_run_finish_failed: {exc}",
            })
            status = "partial"
    batch_failed = bool(errors or int(write_result.get("failed", 0) or 0) > 0)
    if write_exception is not None:
        raise write_exception
    return {
        "status": status,
        "operation": "a_share_cninfo_special_action_discovery",
        "dry_run": bool(dry_run),
        "production_isolation": True,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "requested_exchanges": normalized_exchanges,
            "scanned_exchanges": scan_exchanges,
            "excluded_exchanges": excluded_exchanges,
            "excluded_reason": (
                "source_not_supported" if excluded_exchanges else None
            ),
            "instrument_ids": requested_ids,
            "source_event_keys": requested_event_keys,
            "max_events": target_limit,
            "target_offset": normalized_target_offset,
            "window_before_days": int(window_before_days),
            "window_after_days": int(window_after_days),
            "max_window_days": int(max_window_days),
            "max_anchor_gap_days": int(max_anchor_gap_days),
            "classify_titles_with_llm": bool(classify_titles_with_llm),
            "title_classification_profile": title_classification_profile,
            "title_max_titles_per_request": int(title_max_titles_per_request),
            "title_max_concurrency": effective_title_max_concurrency,
            "request_interval_seconds": effective_request_interval,
            "request_timeout_seconds": bounded_request_timeout,
        },
        "targets": {
            "candidate_rows_loaded": len(rows),
            "searchable_events": total_searchable_events,
            "batch_events": len(target_groups),
            "search_windows": sum(len(item["targets"]) for item in scan_items),
            "target_offset": normalized_target_offset,
            "batch_end_offset": batch_end_offset,
            "has_more": has_more_targets,
            "next_target_offset": (
                batch_end_offset if has_more_targets and not batch_failed else None
            ),
            "retry_target_offset": (
                normalized_target_offset if batch_failed else None
            ),
            "skipped_outside_range": skipped_outside_range,
            "skipped_without_bounded_anchor": skipped_without_bounded_anchor,
            "events_with_candidates": sum(
                1 for item in target_results if item["candidate_count"] > 0
            ),
            "events_without_candidates": sum(
                1 for item in target_results if item["candidate_count"] == 0
            ),
        },
        "evidence": {
            "candidate_count": candidate_evidence_count,
            "rejected_count": rejected_evidence_count,
            "classified_count": (
                candidate_evidence_count + rejected_evidence_count
            ),
            "resolved_count": 0,
            "write_result": write_result,
        },
        "title_classification": {
            "enabled": bool(classify_titles_with_llm),
            "status": (
                "not_required"
                if classify_titles_with_llm and not classification_items
                else "reused"
                if (
                    classify_titles_with_llm
                    and not pending_classification_items
                    and reused_classification_events
                )
                else "failed" if (
                    classify_titles_with_llm
                    and pending_classification_items
                    and title_batch is None
                )
                else "partial" if (
                    title_batch is not None and title_batch.errors_by_event
                )
                else "success" if title_batch is not None
                else "disabled"
            ),
            "error": title_classification_error,
            "reused_event_count": len(reused_classification_events),
            "reused_title_count": reused_title_count,
            "event_errors": (
                len(title_batch.errors_by_event) if title_batch else 0
            ),
            "request_count": title_batch.request_count if title_batch else 0,
            "max_concurrency": (
                title_batch.max_concurrency
                if title_batch else effective_title_max_concurrency
            ),
            "peak_concurrency": (
                title_batch.peak_concurrency if title_batch else 0
            ),
            "isolated_retry_request_count": (
                title_batch.isolated_retry_request_count if title_batch else 0
            ),
            "isolated_retry_event_count": (
                title_batch.isolated_retry_event_count if title_batch else 0
            ),
            "input_event_count": (
                title_batch.input_event_count if title_batch else 0
            ),
            "input_title_count": (
                title_batch.input_title_count if title_batch else 0
            ),
        },
        "title_prefilter": {
            "policy_version": "cninfo_title_prefilter_v1",
            "excluded_count": prefiltered_title_count,
            "reason_counts": dict(title_prefilter_reason_counts),
            "samples": title_prefilter_samples,
        },
        "announcement_governance": announcement_governance,
        "target_samples": target_results[:max(0, int(sample_limit))],
        "skipped_samples": skipped_target_results[:max(0, int(sample_limit))],
        "errors": errors[:max(0, int(sample_limit))],
        "ingestion_run_id": run_id,
    }


__all__ = ["discover_cninfo_special_action_effective_dates"]
