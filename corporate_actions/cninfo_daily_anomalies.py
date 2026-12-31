"""CNInfo daily semantic anomaly governance service.

Migrates verbatim from ``data_manager.py``:
- ``_govern_cninfo_daily_anomalies`` (L21846-21984)
- ``_govern_cninfo_daily_structured_anomalies`` (L21986-22657)
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Set

from corporate_actions.policies import date_from_any
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.cninfo_daily_anomalies")


async def govern_cninfo_daily_anomalies(
    service: Any,
    *,
    start_date: date,
    end_date: date,
    exchanges: List[str],
    cninfo_result: Mapping[str, Any],
    announcement_governance_context: Optional[Mapping[str, Any]],
    rebuild_result: Mapping[str, Any],
    enabled: bool,
    max_events: int,
    profile: str,
    verifier_profile: str = "corporate_action_semantic_verification",
    download_documents: bool,
    run_ocr: bool,
    auto_promote_validated: bool,
    title_max_concurrency: int,
    pipeline_mode: str,
    pipeline_llm_concurrency: int,
    pipeline_download_concurrency: int,
    pipeline_document_parse_concurrency: int,
    pipeline_progress_interval_seconds: float,
    tdx_result: Optional[Mapping[str, Any]] = None,
    announcement_xdxr_llm_mode: str = "disabled",
    announcement_xdxr_llm_profile: str = "semantic_extraction",
    announcement_xdxr_llm_requests_per_minute: int = 0,
    announcement_xdxr_low_likelihood: float = 0.15,
    announcement_xdxr_high_likelihood: float = 0.80,
    announcement_xdxr_confidence_floor: float = 0.70,
    announcement_xdxr_max_cases: int = 20,
    announcement_xdxr_max_announcements_per_case: int = 5,
) -> Dict[str, Any]:
    """Combine structured-event governance with announcement-only triage."""
    from data_sources.cninfo_announcement_xdxr_triage import (
        AnnouncementXdxrTriageConfig,
        CninfoAnnouncementDocumentLoader,
        CninfoAnnouncementXdxrClassifier,
        CninfoAnnouncementXdxrDailyGovernanceService,
        CninfoAnnouncementXdxrTriageService,
        build_source_reactivation_signals,
    )

    announcement_scan = (
        announcement_governance_context.get("announcement_scan") or {}
        if announcement_governance_context
        else {}
    )
    normalized_mode = str(announcement_xdxr_llm_mode or "").strip().lower()
    config = AnnouncementXdxrTriageConfig(
        mode=normalized_mode,
        profile=announcement_xdxr_llm_profile,
        requests_per_minute=announcement_xdxr_llm_requests_per_minute,
        low_likelihood=announcement_xdxr_low_likelihood,
        high_likelihood=announcement_xdxr_high_likelihood,
        confidence_floor=announcement_xdxr_confidence_floor,
        max_cases=announcement_xdxr_max_cases,
        max_announcements_per_case=(
            announcement_xdxr_max_announcements_per_case
        ),
    )
    source_signals = (
        build_source_reactivation_signals(
            cninfo_result=cninfo_result,
            tdx_result=tdx_result or {},
            reconciliation=(rebuild_result.get("reconciliation") or {}),
        )
        if config.mode != "disabled"
        else {}
    )
    if config.mode == "active":
        announcement_scan = (
            CninfoAnnouncementXdxrDailyGovernanceService.prepare_structured_scan(
                announcement_scan,
                source_signals_by_instrument=source_signals,
                max_announcements_per_case=(
                    config.max_announcements_per_case
                ),
            )
        )
    structured_context = (
        {
            **dict(announcement_governance_context),
            "announcement_scan": announcement_scan,
        }
        if announcement_governance_context
        else None
    )
    structured = await service._govern_cninfo_daily_structured_anomalies(
        start_date=start_date,
        end_date=end_date,
        exchanges=exchanges,
        cninfo_result=cninfo_result,
        announcement_governance_context=structured_context,
        rebuild_result=rebuild_result,
        enabled=enabled,
        max_events=max_events,
        profile=profile,
        verifier_profile=verifier_profile,
        download_documents=download_documents,
        run_ocr=run_ocr,
        auto_promote_validated=auto_promote_validated,
        title_max_concurrency=title_max_concurrency,
        pipeline_mode=pipeline_mode,
        pipeline_llm_concurrency=pipeline_llm_concurrency,
        pipeline_download_concurrency=pipeline_download_concurrency,
        pipeline_document_parse_concurrency=(
            pipeline_document_parse_concurrency
        ),
        pipeline_progress_interval_seconds=(
            pipeline_progress_interval_seconds
        ),
    )
    classifier = None
    document_loader = None
    if config.mode != "disabled":
        classifier = CninfoAnnouncementXdxrClassifier(
            service._get_or_create_llm_client(),
            profile=config.profile,
            requests_per_minute=config.requests_per_minute,
        )
        document_loader = CninfoAnnouncementDocumentLoader(
            db_ops=service.db_ops,
            research_config=service.research_config,
        ).load
    triage_service = CninfoAnnouncementXdxrTriageService(
        config=config,
        classifier=classifier,
        document_loader=document_loader,
    )
    return await CninfoAnnouncementXdxrDailyGovernanceService(
        triage_service
    ).govern(
        structured,
        announcement_scan=announcement_scan,
        cninfo_result=cninfo_result,
        tdx_result=tdx_result or {},
        rebuild_result=rebuild_result,
        source_signals_by_instrument=source_signals,
    )


async def govern_cninfo_daily_structured_anomalies(
    service: Any,
    *,
    start_date: date,
    end_date: date,
    exchanges: List[str],
    cninfo_result: Mapping[str, Any],
    announcement_governance_context: Optional[Mapping[str, Any]],
    rebuild_result: Mapping[str, Any],
    enabled: bool,
    max_events: int,
    profile: str,
    verifier_profile: str = "corporate_action_semantic_verification",
    download_documents: bool,
    run_ocr: bool,
    auto_promote_validated: bool,
    title_max_concurrency: int,
    pipeline_mode: str,
    pipeline_llm_concurrency: int,
    pipeline_download_concurrency: int,
    pipeline_document_parse_concurrency: int,
    pipeline_progress_interval_seconds: float,
) -> Dict[str, Any]:
    """Run bounded semantic governance only for deterministic anomalies."""
    from data_sources.cninfo_corporate_action_incremental import (
        associate_exceptional_announcements,
        classify_daily_corporate_action_title,
        select_daily_semantic_anomalies,
    )

    announcement_scan = (
        announcement_governance_context.get("announcement_scan") or {}
        if announcement_governance_context
        else {}
    )
    carried_event_keys_by_instrument = {
        str(instrument_id or "").strip(): sorted({
            str(item).strip()
            for item in event_keys or ()
            if str(item).strip()
        })
        for instrument_id, event_keys in (
            announcement_scan.get(
                "deferred_semantic_event_keys_by_instrument"
            ) or {}
        ).items()
        if str(instrument_id or "").strip()
    }
    carried_event_keys = {
        event_key
        for event_keys in carried_event_keys_by_instrument.values()
        for event_key in event_keys
    }
    persisted_event_key_values = (
        cninfo_result.get("persisted_event_keys")
        if "persisted_event_keys" in cninfo_result
        else cninfo_result.get("observed_event_keys")
    )
    observed_event_keys = {
        str(item).strip()
        for item in (persisted_event_key_values or [])
        if str(item).strip()
    }
    current_event_keys_by_instrument = {
        str(instrument_id or "").strip(): {
            str(item).strip()
            for item in event_keys or ()
            if str(item).strip()
        }
        for instrument_id, event_keys in (
            cninfo_result.get("persisted_event_keys_by_instrument") or {}
        ).items()
        if str(instrument_id or "").strip()
    }
    affected_instrument_ids = {
        str(item).strip()
        for item in (
            cninfo_result.get("affected_instrument_ids") or []
        )
        if str(item).strip()
    }
    if (
        not current_event_keys_by_instrument
        and len(affected_instrument_ids) == 1
        and observed_event_keys
    ):
        current_event_keys_by_instrument[next(iter(
            affected_instrument_ids
        ))] = set(observed_event_keys)
    semantic_event_keys = sorted(observed_event_keys | carried_event_keys)
    exceptional_announcements_by_instrument: Dict[
        str, Dict[str, Dict[str, Any]]
    ] = defaultdict(dict)
    if announcement_governance_context:
        for instrument_id, announcements in (
            announcement_scan.get(
                "deferred_special_announcements_by_instrument"
            ) or {}
        ).items():
            normalized_instrument_id = str(instrument_id or "").strip()
            for item in announcements or ():
                announcement_key = str(
                    item.get("announcement_key") or ""
                ).strip()
                if normalized_instrument_id and announcement_key:
                    exceptional_announcements_by_instrument[
                        normalized_instrument_id
                    ][announcement_key] = dict(item)
        matched_instruments_by_record = (
            announcement_scan.get("matched_instruments_by_record") or {}
        )
        for records in (
            announcement_scan.get("matched_records_by_exchange") or {}
        ).values():
            for record in records or ():
                decision = classify_daily_corporate_action_title(
                    getattr(record, "title", "")
                )
                if not decision.get("requires_semantic_review"):
                    continue
                published_at = None
                if getattr(record, "published_at", None):
                    try:
                        published_at = datetime.fromisoformat(
                            str(record.published_at).replace("Z", "+00:00")
                        )
                    except ValueError:
                        published_at = None
                if published_at is not None and published_at.tzinfo is not None:
                    announcement_date = published_at.astimezone(
                        get_shanghai_time().tzinfo
                    ).date()
                elif published_at is not None:
                    announcement_date = published_at.date()
                else:
                    announcement_date = None
                announcement_key = str(
                    getattr(record, "announcement_key", "") or ""
                ).strip()
                attachments = tuple(
                    getattr(record, "attachments", ()) or ()
                )
                attachment_url = None
                if attachments:
                    attachment_url = (
                        getattr(attachments[0], "resolved_url", None)
                        or getattr(attachments[0], "source_url", None)
                    )
                for instrument_id in matched_instruments_by_record.get(
                    getattr(record, "announcement_key", ""), ()
                ):
                    normalized_instrument_id = str(instrument_id or "").strip()
                    if not normalized_instrument_id or not announcement_key:
                        continue
                    exceptional_announcements_by_instrument[
                        normalized_instrument_id
                    ][announcement_key] = {
                        "announcement_key": announcement_key,
                        "announcement_date": (
                            announcement_date.isoformat()
                            if announcement_date is not None
                            else None
                        ),
                        "title": str(getattr(record, "title", "") or ""),
                        "attachment_url": attachment_url,
                        "exceptional_markers": sorted({
                            str(item).strip()
                            for item in (
                                decision.get("exceptional_markers") or []
                            )
                            if str(item).strip()
                        }),
                    }
    try:
        events = (
            await service._load_cninfo_daily_semantic_events(
                semantic_event_keys
            )
            if semantic_event_keys
            else []
        )
    except Exception as exc:
        logger.exception(
            "[CorporateActionObservationService] CNInfo daily semantic event load failed: %s",
            exc,
        )
        pending_event_keys_by_instrument: Dict[str, Set[str]] = defaultdict(
            set
        )
        for instrument_id, event_keys in (
            carried_event_keys_by_instrument.items()
        ):
            pending_event_keys_by_instrument[instrument_id].update(
                event_keys
            )
        for instrument_id, event_keys in (
            current_event_keys_by_instrument.items()
        ):
            pending_event_keys_by_instrument[instrument_id].update(
                event_keys
            )
        deferred_instrument_ids = sorted({
            *(
                str(item).strip()
                for item in (
                    cninfo_result.get("affected_instrument_ids") or []
                )
                if str(item).strip()
            ),
            *pending_event_keys_by_instrument,
            *exceptional_announcements_by_instrument,
        })
        return {
            "status": "partial",
            "execution_status": "partial",
            "readiness_status": "partial",
            "candidate_event_count": len(semantic_event_keys),
            "selected_event_count": 0,
            "deferred_event_count": len(semantic_event_keys),
            "unmatched_special_announcement_count": sum(
                len(items)
                for items in (
                    exceptional_announcements_by_instrument.values()
                )
            ),
            "reason_counts": {},
            "candidates": [],
            "deferred_candidates": [],
            "source_event_keys": [],
            "deferred_source_event_keys": semantic_event_keys,
            "instrument_ids": [],
            "deferred_instrument_ids": deferred_instrument_ids,
            "unmatched_instrument_ids": sorted(
                exceptional_announcements_by_instrument
            ),
            "unmatched_special_announcements_by_instrument": {
                instrument_id: list(items.values())
                for instrument_id, items in sorted(
                    exceptional_announcements_by_instrument.items()
                )
            },
            "matched_exceptional_announcement_keys": [],
            "deferred_special_announcements_by_instrument": {
                instrument_id: list(items.values())
                for instrument_id, items in sorted(
                    exceptional_announcements_by_instrument.items()
                )
            },
            "deferred_semantic_event_keys_by_instrument": (
                {
                    instrument_id: sorted(event_keys)
                    for instrument_id, event_keys in sorted(
                        pending_event_keys_by_instrument.items()
                    )
                    if event_keys
                }
            ),
            "promoted_instrument_ids": [],
            "promoted_source_event_keys": [],
            "llm": {
                "status": "failed",
                "stage": "load_semantic_events",
                "error": str(exc),
            },
        }
    association = associate_exceptional_announcements(
        events,
        exceptional_announcements_by_instrument={
            instrument_id: list(items.values())
            for instrument_id, items in (
                exceptional_announcements_by_instrument.items()
            )
        },
    )
    unmatched_special_announcements: Dict[
        str, Dict[str, Dict[str, Any]]
    ] = defaultdict(dict)
    for item in association["unmatched_announcements"]:
        instrument_id = str(item.get("instrument_id") or "").strip()
        announcement_key = str(
            item.get("announcement_key") or ""
        ).strip()
        if instrument_id and announcement_key:
            unmatched_special_announcements[instrument_id][
                announcement_key
            ] = {
                key: value
                for key, value in dict(item).items()
                if key != "instrument_id"
            }
    unmatched_announcement_keys = {
        announcement_key
        for items in unmatched_special_announcements.values()
        for announcement_key in items
    }
    matched_exceptional_announcement_keys = sorted({
        announcement_key
        for items in exceptional_announcements_by_instrument.values()
        for announcement_key in items
        if announcement_key not in unmatched_announcement_keys
    })
    conflict_event_keys = {
        str(event_key).strip()
        for conflict in (
            (rebuild_result.get("reconciliation") or {}).get(
                "conflicts", []
            )
        )
        for event_key in (conflict.get("source_event_keys") or [])
        if str(event_key).strip()
    }
    changed_event_keys = {
        str(item).strip()
        for field_name in (
            "inserted_event_keys",
            "changed_event_keys",
            "reactivated_event_keys",
        )
        for item in (cninfo_result.get(field_name) or [])
        if str(item).strip()
    }
    selection = select_daily_semantic_anomalies(
        events,
        exceptional_markers_by_event=association[
            "exceptional_markers_by_event"
        ],
        conflict_event_keys=conflict_event_keys,
        changed_event_keys=changed_event_keys,
        priority_event_keys=carried_event_keys,
        max_events=max_events,
    )
    selected_candidates = selection["candidates"]
    candidate_instrument_by_key = {
        str(item["source_event_key"]): str(item["instrument_id"])
        for item in [
            *selection["candidates"],
            *selection["deferred"],
        ]
    }

    def _deferred_semantic_event_keys(
        event_keys: Iterable[str],
    ) -> Dict[str, List[str]]:
        grouped: Dict[str, Set[str]] = defaultdict(set)
        for event_key in event_keys:
            normalized_event_key = str(event_key or "").strip()
            instrument_id = candidate_instrument_by_key.get(
                normalized_event_key, ""
            )
            if normalized_event_key and instrument_id:
                grouped[instrument_id].add(normalized_event_key)
        return {
            instrument_id: sorted(keys)
            for instrument_id, keys in sorted(grouped.items())
        }

    selected_instruments = sorted({
        str(item["instrument_id"]) for item in selected_candidates
    })
    deferred_instruments = sorted({
        *association["unmatched_instrument_ids"],
        *(
            str(item["instrument_id"])
            for item in selection["deferred"]
        ),
    })

    announcement_lineage_by_key = {
        announcement_key: {
            **dict(item),
            "instrument_id": instrument_id,
        }
        for instrument_id, announcements in (
            exceptional_announcements_by_instrument.items()
        )
        for announcement_key, item in announcements.items()
    }

    def _deferred_special_lineage(
        event_keys: Iterable[str],
    ) -> Dict[str, List[Dict[str, Any]]]:
        pending_announcement_keys = {
            announcement_key
            for event_key in event_keys
            for announcement_key in (
                association["announcement_keys_by_event"].get(
                    str(event_key), ()
                )
            )
        }
        pending_items = [
            *association["unmatched_announcements"],
            *(
                announcement_lineage_by_key[announcement_key]
                for announcement_key in sorted(pending_announcement_keys)
                if announcement_key in announcement_lineage_by_key
            ),
        ]
        grouped: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        for item in pending_items:
            instrument_id = str(
                item.get("instrument_id") or ""
            ).strip()
            announcement_key = str(
                item.get("announcement_key") or ""
            ).strip()
            if not instrument_id or not announcement_key:
                continue
            grouped[instrument_id][announcement_key] = {
                key: value
                for key, value in dict(item).items()
                if key != "instrument_id"
            }
        return {
            instrument_id: list(items.values())
            for instrument_id, items in sorted(grouped.items())
        }

    deferred_special_lineage = _deferred_special_lineage(
        selection["deferred_source_event_keys"]
    )
    base = {
        "candidate_event_count": selection["candidate_count"],
        "selected_event_count": selection["selected_count"],
        "deferred_event_count": selection["deferred_count"],
        "unmatched_special_announcement_count": len(
            association["unmatched_announcements"]
        ),
        "reason_counts": selection["reason_counts"],
        "candidates": selected_candidates,
        "deferred_candidates": selection["deferred"],
        "source_event_keys": selection["source_event_keys"],
        "deferred_source_event_keys": selection[
            "deferred_source_event_keys"
        ],
        "instrument_ids": selected_instruments,
        "deferred_instrument_ids": deferred_instruments,
        "unmatched_instrument_ids": association[
            "unmatched_instrument_ids"
        ],
        "unmatched_special_announcements_by_instrument": {
            instrument_id: list(items.values())
            for instrument_id, items in sorted(
                unmatched_special_announcements.items()
            )
        },
        "matched_exceptional_announcement_keys": (
            matched_exceptional_announcement_keys
        ),
        "deferred_special_announcements_by_instrument": (
            deferred_special_lineage
        ),
        "deferred_semantic_event_keys_by_instrument": (
            _deferred_semantic_event_keys(
                selection["deferred_source_event_keys"]
            )
        ),
        "promoted_instrument_ids": [],
        "promoted_source_event_keys": [],
    }
    if not enabled:
        disabled_deferred_instruments = sorted({
            *deferred_instruments,
            *selected_instruments,
        })
        return {
            **base,
            "status": "disabled",
            "execution_status": "disabled",
            "readiness_status": (
                "partial"
                if selection["candidate_count"]
                or association["unmatched_instrument_ids"]
                else "success"
            ),
            "deferred_instrument_ids": disabled_deferred_instruments,
            "deferred_special_announcements_by_instrument": (
                _deferred_special_lineage(
                    selection["source_event_keys"]
                    + selection["deferred_source_event_keys"]
                )
            ),
            "deferred_semantic_event_keys_by_instrument": (
                _deferred_semantic_event_keys(
                    selection["source_event_keys"]
                    + selection["deferred_source_event_keys"]
                )
            ),
            "llm": None,
        }
    if not selection["source_event_keys"]:
        return {
            **base,
            "status": "skipped",
            "execution_status": "skipped",
            "readiness_status": (
                "partial"
                if selection["deferred_count"]
                or association["unmatched_instrument_ids"]
                else "success"
            ),
            "llm": None,
        }
    semantic_anchor_dates = [
        parsed
        for event in events
        if str(event.get("source_event_key") or "").strip()
        in set(selection["source_event_keys"])
        for field_name in (
            "announcement_date",
            "record_date",
            "ex_date",
            "pay_date",
            "share_arrival_date",
        )
        if (parsed := date_from_any(event.get(field_name))) is not None
    ]
    semantic_start_date = min([start_date, *semantic_anchor_dates])
    semantic_end_date = max([end_date, *semantic_anchor_dates])
    try:
        llm_result = await service.analyze_cninfo_corporate_action_candidates(
            start_date=semantic_start_date,
            end_date=semantic_end_date,
            exchanges=exchanges,
            instrument_ids=selected_instruments,
            source_event_keys=selection["source_event_keys"],
            max_events=len(selection["source_event_keys"]),
            target_offset=0,
            profile=profile,
            verifier_profile=verifier_profile,
            resume=True,
            dry_run=False,
            download_documents=download_documents,
            run_ocr=run_ocr,
            refresh_documents=False,
            discover_candidates=True,
            auto_promote_validated=auto_promote_validated,
            exclude_reviewed_events=False,
            title_max_concurrency=title_max_concurrency,
            pipeline={
                "mode": pipeline_mode,
                "llm_concurrency": pipeline_llm_concurrency,
                "download_concurrency": pipeline_download_concurrency,
                "document_parse_concurrency": (
                    pipeline_document_parse_concurrency
                ),
                "progress_interval_seconds": (
                    pipeline_progress_interval_seconds
                ),
                "title_max_titles_per_request": 80,
            },
        )
    except Exception as exc:
        logger.exception(
            "[CorporateActionObservationService] CNInfo daily anomaly governance failed: %s",
            exc,
        )
        return {
            **base,
            "status": "partial",
            "execution_status": "partial",
            "readiness_status": "partial",
            "deferred_instrument_ids": sorted({
                *deferred_instruments,
                *selected_instruments,
            }),
            "deferred_special_announcements_by_instrument": (
                _deferred_special_lineage(
                    selection["source_event_keys"]
                    + selection["deferred_source_event_keys"]
                )
            ),
            "deferred_semantic_event_keys_by_instrument": (
                _deferred_semantic_event_keys(
                    selection["source_event_keys"]
                    + selection["deferred_source_event_keys"]
                )
            ),
            "llm": {
                "status": "failed",
                "error": str(exc),
            },
        }
    counts = llm_result.get("counts") or {}
    promotion = llm_result.get("auto_promotion") or {}
    review = llm_result.get("review_workload") or {}
    targets = llm_result.get("targets") or {}
    discovery = llm_result.get("discovery") or {}
    promoted_source_event_keys = {
        str(item).strip()
        for item in (
            promotion.get("promoted_source_event_keys") or []
        )
        if str(item).strip()
    }
    promoted_source_event_keys.update(
        str(item.get("source_event_key") or "").strip()
        for item in (promotion.get("samples") or [])
        if str(item.get("status") or "") == "promoted"
        and str(item.get("source_event_key") or "").strip()
    )
    promoted_instruments = sorted({
        candidate_instrument_by_key[event_key]
        for event_key in promoted_source_event_keys
        if event_key in candidate_instrument_by_key
    })
    promotion_attribution_missing = (
        int(promotion.get("promoted") or 0)
        > len({
            event_key
            for event_key in promoted_source_event_keys
            if event_key in candidate_instrument_by_key
        })
    )
    unprocessed_event_count = max(
        0,
        len(selection["source_event_keys"])
        - int(targets.get("candidate_events") or 0),
    )
    execution_failed = bool(
        llm_result.get("errors")
        or int(counts.get("errors") or 0)
        or int(counts.get("document_failures") or 0)
        or int(counts.get("llm_disabled") or 0)
        or int(promotion.get("failed") or 0)
        or promotion_attribution_missing
        or str(discovery.get("status") or "") in {"partial", "failed"}
    )
    remaining_review = int(review.get("remaining_manual_review") or 0)
    has_more = bool(targets.get("has_more"))
    if execution_failed or unprocessed_event_count:
        deferred_instruments = sorted({
            *deferred_instruments,
            *selected_instruments,
        })
        deferred_special_lineage = _deferred_special_lineage(
            selection["source_event_keys"]
            + selection["deferred_source_event_keys"]
        )
        deferred_semantic_event_keys = _deferred_semantic_event_keys(
            selection["source_event_keys"]
            + selection["deferred_source_event_keys"]
        )
    else:
        deferred_semantic_event_keys = _deferred_semantic_event_keys(
            selection["deferred_source_event_keys"]
        )
    return {
        **base,
        "status": "partial" if execution_failed else "success",
        "execution_status": "partial" if execution_failed else "success",
        "readiness_status": (
            "partial"
            if remaining_review
            or has_more
            or unprocessed_event_count
            or selection["deferred_count"]
            or association["unmatched_instrument_ids"]
            else "success"
        ),
        "unprocessed_event_count": unprocessed_event_count,
        "deferred_instrument_ids": deferred_instruments,
        "deferred_special_announcements_by_instrument": (
            deferred_special_lineage
        ),
        "deferred_semantic_event_keys_by_instrument": (
            deferred_semantic_event_keys
        ),
        "promoted_instrument_ids": promoted_instruments,
        "promoted_source_event_keys": sorted(promoted_source_event_keys),
        "llm": llm_result,
    }


__all__ = [
    "govern_cninfo_daily_anomalies",
    "govern_cninfo_daily_structured_anomalies",
]
