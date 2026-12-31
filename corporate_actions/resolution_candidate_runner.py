"""CNInfo corporate-action candidate analysis runner (sync & async pipeline dispatch).

Extracted from ``data_manager.py``:
- ``analyze_cninfo_corporate_action_candidates`` (L29959-31495)
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Dict, List, Optional, Union

from corporate_actions.models import CorporateActionStage
from corporate_actions.resolution_candidate_helpers import (
    CandidateRunTracker,
    build_analysis_summary_payload,
    build_initial_candidate_result,
    build_llm_failure_record,
    build_llm_success_record,
    build_stored_document_pages,
    build_unsupported_exchange_candidate_result,
    load_cninfo_candidate_events,
    lookup_resumable_analysis,
    make_analysis_key,
    resolve_llm_profiles_and_resolver,
)
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.resolution_runner")


async def analyze_cninfo_corporate_action_candidates(
    service: Any,
    *,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    source_event_keys: Optional[List[str]] = None,
    max_events: int = 100,
    target_offset: int = 0,
    profile: str = "semantic_extraction",
    verifier_profile: str = "corporate_action_semantic_verification",
    resume: bool = True,
    dry_run: bool = True,
    download_documents: bool = True,
    run_ocr: bool = False,
    refresh_documents: bool = False,
    document_context_repair: bool = False,
    discover_candidates: bool = False,
    auto_promote_validated: bool = True,
    exclude_reviewed_events: bool = False,
    title_max_concurrency: int = 50,
    pipeline: Optional[Dict[str, Any]] = None,
    sample_limit: int = 20,
    llm_client: Any = None,
    ocr_adapter: Any = None,
) -> Dict[str, Any]:
    """Analyze CNInfo candidates and promote only fully governed results."""
    from data_sources.cninfo_announcement_title_llm import (
        CninfoAnnouncementTitleClassifier,
    )
    from data_sources.cninfo_corporate_action_documents import (
        CninfoCorporateActionDocumentService,
        CorporateActionPageText,
        select_relevant_pages,
    )
    from data_sources.cninfo_corporate_action_llm import (
        AUTO_PROMOTION_POLICY_VERSION,
        CninfoCorporateActionLlmResolver,
        MAX_EVENT_PAGES,
        PARSER_VERSION,
        PROMPT_VERSION,
        REVALIDATABLE_PARSER_VERSIONS,
        SCHEMA_VERSION,
    )
    from data_sources.cninfo_corporate_action_pipeline import (
        CninfoCorporateActionPipelineConfig,
        normalize_cninfo_pipeline_exchanges,
    )

    doc_service_cls = (
        service._get_hook("cninfo_document_service_cls")
        or CninfoCorporateActionDocumentService
    )
    resolver_cls = (
        service._get_hook("cninfo_llm_resolver_cls")
        or CninfoCorporateActionLlmResolver
    )
    title_classifier_cls = (
        service._get_hook("title_classifier_cls")
        or CninfoAnnouncementTitleClassifier
    )

    task_started = asyncio.get_running_loop().time()
    normalized_start = date.fromisoformat(str(start_date or "1990-12-19")[:10])
    normalized_end = date.fromisoformat(
        str(end_date or get_shanghai_time().date())[:10]
    )
    if normalized_end < normalized_start:
        raise ValueError("end_date must not be earlier than start_date")
    if refresh_documents and not download_documents:
        raise ValueError("refresh_documents requires download_documents=true")

    selected_exchanges_tuple, excluded_exchanges_tuple = (
        normalize_cninfo_pipeline_exchanges(exchanges)
    )
    selected_exchanges = list(selected_exchanges_tuple)
    excluded_exchanges = list(excluded_exchanges_tuple)
    pipeline_config = CninfoCorporateActionPipelineConfig.from_mapping(pipeline)
    selected_ids = sorted({
        str(item).strip() for item in (instrument_ids or []) if str(item).strip()
    })
    selected_event_keys = sorted({
        str(item).strip()
        for item in (source_event_keys or [])
        if str(item).strip()
    })
    if not selected_exchanges:
        return build_unsupported_exchange_candidate_result(
            normalized_start=normalized_start,
            normalized_end=normalized_end,
            excluded_exchanges=excluded_exchanges,
            selected_ids=selected_ids,
            selected_event_keys=selected_event_keys,
            pipeline_config=pipeline_config,
            dry_run=dry_run,
            auto_promote_validated=auto_promote_validated,
        )

    effective_title_max_concurrency = max(
        1,
        min(
            int(title_max_concurrency),
            title_classifier_cls.MAX_CONCURRENCY,
        ),
    )
    logger.info(
        "[CorporateActionResolution] CNInfo LLM resolution preparing: range=%s..%s "
        "exchanges=%s instruments=%s max_events=%s offset=%s profile=%s "
        "resume=%s dry_run=%s download_documents=%s run_ocr=%s "
        "refresh_documents=%s discover_candidates=%s auto_promote_validated=%s "
        "exclude_reviewed_events=%s document_context_repair=%s",
        normalized_start,
        normalized_end,
        selected_exchanges,
        selected_ids or "all",
        max_events,
        target_offset,
        profile,
        resume,
        dry_run,
        download_documents,
        run_ocr,
        refresh_documents,
        discover_candidates,
        auto_promote_validated,
        exclude_reviewed_events,
        document_context_repair,
    )

    discovery_result = None
    if discover_candidates:
        discovery_runner = service._resolve_discovery_runner()
        if discovery_runner is None:
            raise ValueError(
                "discovery_runner is required when discover_candidates=True"
            )
        logger.info(
            "[CorporateActionResolution] CNInfo LLM resolution candidate discovery started"
        )
        discovery_result = await discovery_runner(
            start_date=normalized_start,
            end_date=normalized_end,
            exchanges=selected_exchanges,
            instrument_ids=selected_ids or None,
            source_event_keys=selected_event_keys or None,
            dry_run=bool(dry_run),
            max_events=max_events,
            target_offset=target_offset,
            classify_titles_with_llm=True,
            title_classification_profile="corporate_action_title_classification",
            title_max_concurrency=effective_title_max_concurrency,
            title_llm_client=llm_client,
            reuse_existing_title_classifications=bool(
                resume and not refresh_documents
            ),
        )
        logger.info(
            "[CorporateActionResolution] CNInfo LLM resolution candidate discovery "
            "completed: status=%s",
            (discovery_result or {}).get("status"),
        )

    logger.info(
        "[CorporateActionResolution] CNInfo LLM resolution loading candidate evidence"
    )
    all_events, candidate_policy_rejections, raw_row_count = (
        await load_cninfo_candidate_events(
            service.db_ops,
            normalized_start=normalized_start,
            normalized_end=normalized_end,
            selected_exchanges=selected_exchanges,
            selected_ids=selected_ids,
            selected_event_keys=selected_event_keys,
            exclude_reviewed_events=exclude_reviewed_events,
        )
    )
    limit = max(1, min(int(max_events), 5000))
    offset = max(0, int(target_offset))
    batch = all_events[offset : offset + limit]
    has_more = offset + len(batch) < len(all_events)
    run_id = "a_share_cninfo_corporate_action_llm_" + hashlib.sha256(
        json.dumps(
            {
                "start": normalized_start.isoformat(),
                "end": normalized_end.isoformat(),
                "ids": selected_ids,
                "event_keys": selected_event_keys,
                "offset": offset,
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()[:16]
    logger.info(
        "[CorporateActionResolution] CNInfo LLM resolution candidates loaded: "
        "run_id=%s evidence_rows=%s current_policy_rejections=%s "
        "candidate_events=%s batch_events=%s has_more=%s",
        run_id,
        raw_row_count,
        len(candidate_policy_rejections),
        len(all_events),
        len(batch),
        has_more,
    )

    result = build_initial_candidate_result(
        run_id=run_id,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        selected_exchanges=selected_exchanges,
        excluded_exchanges=excluded_exchanges,
        selected_ids=selected_ids,
        selected_event_keys=selected_event_keys,
        limit=limit,
        offset=offset,
        profile=profile,
        resume=resume,
        dry_run=dry_run,
        download_documents=download_documents,
        run_ocr=run_ocr,
        ocr_adapter_configured=ocr_adapter is not None,
        refresh_documents=refresh_documents,
        document_context_repair=document_context_repair,
        discover_candidates=discover_candidates,
        auto_promote_validated=auto_promote_validated,
        exclude_reviewed_events=exclude_reviewed_events,
        effective_title_max_concurrency=effective_title_max_concurrency,
        pipeline_config=pipeline_config,
        all_events_count=len(all_events),
        batch_count=len(batch),
        has_more=has_more,
        candidate_policy_rejections=candidate_policy_rejections,
        sample_limit=sample_limit,
        discovery_result=discovery_result,
        auto_promotion_policy_version=AUTO_PROMOTION_POLICY_VERSION,
    )
    tracker = CandidateRunTracker(result, sample_limit=sample_limit)

    resolver, route_fingerprint = resolve_llm_profiles_and_resolver(
        config=service.config,
        llm_client=llm_client,
        llm_client_provider=service._get_or_create_llm_client,
        resolver_cls=resolver_cls,
        profile=profile,
        verifier_profile=verifier_profile,
        pipeline_config=pipeline_config,
        result=result,
        batch_size=len(batch),
        run_id=run_id,
    )
    if resolver is None:
        return result

    if pipeline_config.mode == "async":
        pipeline_runner = (
            service._get_hook("run_cninfo_candidate_resolution_pipeline")
            or service._run_cninfo_candidate_resolution_pipeline
        )
        runtime = await pipeline_runner(
            batch=batch,
            run_id=run_id,
            resolver=resolver,
            pipeline_config=pipeline_config,
            normalized_start=normalized_start,
            normalized_end=normalized_end,
            profile=profile,
            configured_profile=route_fingerprint,
            resume=bool(resume),
            dry_run=bool(dry_run),
            download_documents=bool(download_documents),
            run_ocr=bool(run_ocr),
            refresh_documents=bool(refresh_documents),
            document_context_repair=bool(document_context_repair),
            auto_promote_validated=bool(auto_promote_validated),
            ocr_adapter=ocr_adapter,
        )
        return await _finalize_async_pipeline_result(
            service=service,
            runtime=runtime,
            tracker=tracker,
            result=result,
            run_id=run_id,
            batch=batch,
            has_more=has_more,
            sample_limit=sample_limit,
            task_started=task_started,
        )

    await _run_sync_candidate_loop(
        service=service,
        batch=batch,
        run_id=run_id,
        resolver=resolver,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        profile=profile,
        resume=bool(resume),
        dry_run=bool(dry_run),
        download_documents=bool(download_documents),
        run_ocr=bool(run_ocr),
        refresh_documents=bool(refresh_documents),
        document_context_repair=bool(document_context_repair),
        auto_promote_validated=bool(auto_promote_validated),
        ocr_adapter=ocr_adapter,
        sample_limit=sample_limit,
        tracker=tracker,
        result=result,
        doc_service_cls=doc_service_cls,
        page_text_cls=CorporateActionPageText,
        select_relevant_pages_fn=select_relevant_pages,
        max_event_pages=MAX_EVENT_PAGES,
        schema_version=SCHEMA_VERSION,
        prompt_version=PROMPT_VERSION,
        parser_version=PARSER_VERSION,
        revalidatable_parser_versions=REVALIDATABLE_PARSER_VERSIONS,
    )
    final_result = await tracker.finalize(
        db_ops=service.db_ops,
        run_id=run_id,
        batch=batch,
        has_more=has_more,
    )
    logger.info(
        "[CorporateActionResolution] CNInfo LLM resolution finished: run_id=%s "
        "status=%s elapsed_seconds=%.1f processed=%s analyzed=%s validated=%s "
        "manual=%s machine_rework=%s quick_review=%s deep_review=%s "
        "input_tokens=%s output_tokens=%s budget_overruns=%s resumed=%s "
        "auto_eligible=%s auto_promoted=%s auto_skipped=%s auto_failed=%s "
        "remaining_review=%s document_failures=%s errors=%s persisted=%s next_offset=%s",
        run_id,
        final_result["status"],
        asyncio.get_running_loop().time() - task_started,
        final_result["counts"]["processed"],
        final_result["counts"]["analyzed"],
        final_result["counts"]["validated_candidates"],
        final_result["counts"]["manual_required"],
        final_result["review_workload"]["tiers"].get("machine_rework", 0),
        final_result["review_workload"]["tiers"].get("quick_review", 0),
        final_result["review_workload"]["tiers"].get("deep_review", 0),
        final_result["llm_metrics"]["input_tokens"],
        final_result["llm_metrics"]["output_tokens"],
        final_result["llm_metrics"]["provider_output_budget_overruns"],
        final_result["counts"]["resumed"],
        final_result["auto_promotion"]["eligible"],
        final_result["auto_promotion"]["promoted"],
        final_result["auto_promotion"]["skipped"],
        final_result["auto_promotion"]["failed"],
        final_result["review_workload"]["remaining_manual_review"],
        final_result["counts"]["document_failures"],
        final_result["counts"]["errors"],
        final_result["counts"]["persisted_analyses"],
        final_result["targets"]["next_target_offset"],
    )
    return final_result


async def _finalize_async_pipeline_result(
    *,
    service: Any,
    runtime: Dict[str, Any],
    tracker: CandidateRunTracker,
    result: Dict[str, Any],
    run_id: str,
    batch: List[Dict[str, Any]],
    has_more: bool,
    sample_limit: int,
    task_started: float,
) -> Dict[str, Any]:
    pipeline_run = runtime["pipeline_run"]
    result["counts"]["processed"] = pipeline_run.submitted
    result["pipeline_runtime"] = {
        "mode": "async",
        "submitted": pipeline_run.submitted,
        "duplicate_submissions": pipeline_run.duplicate_submissions,
        "elapsed_ms": pipeline_run.elapsed_ms,
        "stage_snapshots": [
            value.__dict__ for value in pipeline_run.stage_snapshots
        ],
    }
    for failure in runtime["pipeline_failures"]:
        result["counts"]["errors"] += 1
        result["review_workload"]["tiers"]["machine_rework"] += 1
        tracker.record_gate_signature("pipeline_error:" + str(failure["code"]))
        result["errors"].append(failure)
    for summary in runtime["event_summaries"]:
        document_errors = summary.get("document_errors") or []
        result["counts"]["document_failures"] += len(document_errors)
        result["errors"].extend(document_errors)
        analysis_error = summary.get("analysis_error")
        if analysis_error:
            result["counts"]["errors"] += 1
            result["review_workload"]["tiers"]["machine_rework"] += 1
            tracker.record_gate_signature(
                "analysis_error:" + str(analysis_error.get("code"))
            )
            result["errors"].append(analysis_error)
        analysis = summary.get("analysis")
        if summary.get("persisted_analysis"):
            result["counts"]["persisted_analyses"] += 1
        if summary.get("resumed"):
            result["counts"]["resumed"] += 1
        elif analysis:
            result["counts"]["analyzed"] += 1
            validation_status = str(analysis.get("validation_status") or "")
            if validation_status == "validated_candidate":
                result["counts"]["validated_candidates"] += 1
            else:
                result["counts"]["manual_required"] += 1
            classification = (
                (analysis.get("result") or {}).get("_review_classification") or {}
            )
            tracker.record_reason_codes(
                classification,
                fallback=(
                    "validated_candidate_requires_explicit_review"
                    if validation_status == "validated_candidate"
                    else "semantic_event_ambiguous"
                ),
            )
            gate_signature = str(
                classification.get("gate_signature") or "unclassified"
            )
            tracker.record_gate_signature(gate_signature)
            tracker.record_usage_and_latency(
                usage=analysis.get("usage"),
                warnings=analysis.get("warnings") or [],
                latency_ms=analysis.get("latency_ms"),
            )
            if len(result["samples"]) < max(0, int(sample_limit)):
                result["samples"].append({
                    "source_event_key": summary["source_event_key"],
                    "validation_status": validation_status,
                    "gate_results": analysis.get("gate_results") or {},
                    "result": analysis.get("result") or {},
                    "auto_promotion": summary.get("promotion"),
                })
        promotion_outcome = summary.get("promotion")
        if promotion_outcome:
            fallback_tier = "deep_review"
            if analysis:
                fallback_tier = str(
                    (
                        (analysis.get("result") or {}).get(
                            "_review_classification"
                        )
                        or {}
                    ).get("review_tier")
                    or "deep_review"
                )
            tracker.record_auto_promotion(
                promotion_outcome,
                fallback_tier=fallback_tier,
            )
        if analysis:
            tracker.record_unresolved_asymmetric(
                instrument_id=(
                    analysis.get("instrument_id") or summary.get("instrument_id")
                ),
                source_event_key=summary.get("source_event_key"),
                analysis_result=analysis.get("result") or {},
                promotion_outcome=promotion_outcome,
            )
    final_result = await tracker.finalize(
        db_ops=service.db_ops,
        run_id=run_id,
        batch=batch,
        has_more=has_more,
    )
    logger.info(
        "[CorporateActionResolution] CNInfo async LLM resolution finished: run_id=%s "
        "status=%s elapsed_seconds=%.1f processed=%s analyzed=%s "
        "resumed=%s promoted=%s manual_remaining=%s document_failures=%s "
        "errors=%s persisted=%s",
        run_id,
        final_result["status"],
        asyncio.get_running_loop().time() - task_started,
        final_result["counts"]["processed"],
        final_result["counts"]["analyzed"],
        final_result["counts"]["resumed"],
        final_result["auto_promotion"]["promoted"],
        final_result["review_workload"]["remaining_manual_review"],
        final_result["counts"]["document_failures"],
        final_result["counts"]["errors"],
        final_result["counts"]["persisted_analyses"],
    )
    return final_result


async def _run_sync_candidate_loop(
    *,
    service: Any,
    batch: List[Dict[str, Any]],
    run_id: str,
    resolver: Any,
    normalized_start: date,
    normalized_end: date,
    profile: str,
    resume: bool,
    dry_run: bool,
    download_documents: bool,
    run_ocr: bool,
    refresh_documents: bool,
    document_context_repair: bool,
    auto_promote_validated: bool,
    ocr_adapter: Any,
    sample_limit: int,
    tracker: CandidateRunTracker,
    result: Dict[str, Any],
    doc_service_cls: Any,
    page_text_cls: Any,
    select_relevant_pages_fn: Any,
    max_event_pages: int,
    schema_version: str,
    prompt_version: str,
    parser_version: str,
    revalidatable_parser_versions: Any,
) -> None:
    with TemporaryDirectory(prefix="cninfo_ca_llm_") as temporary_root:
        archive_root = (
            temporary_root
            if dry_run
            else service.data_config.get("data_dir", "data")
        )
        doc_service = doc_service_cls(
            archive_root=Path(archive_root) / "filings" / "corporate_actions",
            ocr_adapter=ocr_adapter if run_ocr else None,
        )
        for event_index, event in enumerate(batch, start=1):
            event_started = asyncio.get_running_loop().time()
            source_event_key = str(event.get("source_event_key") or "")
            service.state_machine.record_transition(
                CorporateActionStage.OBSERVATION,
                CorporateActionStage.RESOLUTION,
                candidate_key=source_event_key or None,
                reason=f"candidate_resolution:{run_id}",
                metadata={"mode": "sync", "instrument_id": event.get("instrument_id")},
            )
            result["counts"]["processed"] += 1
            logger.info(
                "[CorporateActionResolution] CNInfo LLM event started: run_id=%s "
                "progress=%s/%s instrument=%s event_key=%s profile=%s "
                "action_type=%s candidates=%s",
                run_id,
                event_index,
                len(batch),
                event.get("instrument_id"),
                source_event_key,
                event.get("source_profile"),
                event.get("action_type"),
                len(event.get("candidates") or []),
            )
            pages: List[Any] = []
            archived_pages: List[Any] = []
            artifact_ids: List[int] = []
            repair_source = (
                await service._load_cninfo_document_context_repair_source(
                    instrument_id=str(event.get("instrument_id") or ""),
                    source_event_key=source_event_key,
                )
                if document_context_repair
                else {}
            )
            for candidate_index, candidate in enumerate(
                event["candidates"], start=1
            ):
                announcement_id = str(
                    candidate.get("announcement_id") or ""
                ).strip()
                source_url = str(candidate.get("evidence_url") or "").strip()
                if not announcement_id or not source_url:
                    result["counts"]["document_failures"] += 1
                    result["errors"].append({
                        "source_event_key": source_event_key,
                        "code": "document_url_missing",
                        "announcement_id": announcement_id,
                    })
                    continue
                try:
                    existing = (
                        await service.db_ops.get_corporate_action_document_bundle(
                            announcement_id=announcement_id,
                            limit=1000,
                            offset=0,
                        )
                    )
                    should_download = bool(download_documents) and (
                        refresh_documents or not existing.get("items")
                    )
                    if should_download:
                        logger.info(
                            "[CorporateActionResolution] CNInfo document download started: "
                            "run_id=%s event=%s candidate=%s/%s announcement_id=%s refresh=%s",
                            run_id,
                            source_event_key,
                            candidate_index,
                            len(event["candidates"]),
                            announcement_id,
                            refresh_documents,
                        )
                        bundle = await asyncio.to_thread(
                            doc_service.ingest,
                            announcement_id=announcement_id,
                            source_url=source_url,
                            title=candidate.get("announcement_title"),
                            announcement_time=candidate.get("announcement_time"),
                        )
                        selected_bundle_pages = (
                            list(bundle.pages)
                            if document_context_repair
                            else select_relevant_pages_fn(bundle.pages)
                        )
                        if document_context_repair:
                            archived_pages.extend(selected_bundle_pages)
                        else:
                            pages.extend(selected_bundle_pages)
                        logger.info(
                            "[CorporateActionResolution] CNInfo document extracted: "
                            "run_id=%s event=%s announcement_id=%s bytes=%s "
                            "pages_total=%s pages_selected=%s extraction_status=%s",
                            run_id,
                            source_event_key,
                            announcement_id,
                            bundle.content_length,
                            len(bundle.pages),
                            len(selected_bundle_pages),
                            bundle.extraction_status,
                        )
                        if not dry_run:
                            saved = await service.db_ops.save_corporate_action_document_bundle(
                                bundle.artifact_row(
                                    title=candidate.get("announcement_title"),
                                    announcement_time=candidate.get(
                                        "announcement_time"
                                    ),
                                ),
                                [page.to_row() for page in bundle.pages],
                            )
                            artifact_ids.append(int(saved["artifact_id"]))
                            logger.info(
                                "[CorporateActionResolution] CNInfo document lineage persisted: "
                                "run_id=%s event=%s announcement_id=%s artifact_id=%s",
                                run_id,
                                source_event_key,
                                announcement_id,
                                saved.get("artifact_id"),
                            )
                    elif existing.get("items"):
                        item = existing["items"][-1]
                        stored_pages = build_stored_document_pages(
                            item,
                            announcement_id=announcement_id,
                            page_text_cls=page_text_cls,
                        )
                        selected_stored_pages = (
                            stored_pages
                            if document_context_repair
                            else select_relevant_pages_fn(stored_pages)
                        )
                        if document_context_repair:
                            archived_pages.extend(selected_stored_pages)
                        else:
                            pages.extend(selected_stored_pages)
                        artifact_ids.append(int(item["artifact_id"]))
                        logger.info(
                            "[CorporateActionResolution] CNInfo document reused: "
                            "run_id=%s event=%s announcement_id=%s artifact_id=%s "
                            "stored_pages=%s pages_selected=%s",
                            run_id,
                            source_event_key,
                            announcement_id,
                            item.get("artifact_id"),
                            len(stored_pages),
                            len(selected_stored_pages),
                        )
                    else:
                        result["counts"]["document_failures"] += 1
                        result["errors"].append({
                            "source_event_key": source_event_key,
                            "announcement_id": announcement_id,
                            "code": "document_download_disabled",
                        })
                except Exception as exc:
                    result["counts"]["document_failures"] += 1
                    error_code = str(exc)
                    if (
                        run_ocr
                        and ocr_adapter is None
                        and error_code == "ocr_unavailable"
                    ):
                        error_code = "ocr_adapter_unconfigured"
                    result["errors"].append({
                        "source_event_key": source_event_key,
                        "announcement_id": announcement_id,
                        "code": error_code,
                    })
                    logger.warning(
                        "[CorporateActionResolution] CNInfo document processing failed: "
                        "run_id=%s event=%s announcement_id=%s code=%s",
                        run_id,
                        source_event_key,
                        announcement_id,
                        error_code,
                    )
            if document_context_repair:
                pages, repair_lineage = (
                    service._select_cninfo_document_context_repair_pages(
                        archived_pages,
                        source_context=repair_source,
                        max_pages=max_event_pages,
                    )
                )
                event["_document_context_repair"] = repair_lineage
            if not pages:
                logger.warning(
                    "[CorporateActionResolution] CNInfo LLM event skipped without "
                    "usable pages: run_id=%s event=%s document_failures=%s",
                    run_id,
                    source_event_key,
                    result["counts"]["document_failures"],
                )
                continue
            current_input_hash = resolver.input_hash(event, pages)
            prompt_payload = resolver.build_payload(event, pages)
            context_window = prompt_payload.get("context_window") or {}
            logger.info(
                "[CorporateActionResolution] CNInfo LLM analysis started: "
                "run_id=%s event=%s selected_pages=%s prompt_characters=%s "
                "context_complete=%s input_hash=%s",
                run_id,
                source_event_key,
                len(pages),
                context_window.get("prompt_characters"),
                context_window.get("context_complete"),
                current_input_hash[:16],
            )
            try:
                if resume and not dry_run:
                    matching_analysis = await lookup_resumable_analysis(
                        db_ops=service.db_ops,
                        resolver=resolver,
                        event=event,
                        pages=pages,
                        current_input_hash=current_input_hash,
                        schema_version=schema_version,
                        parser_version=parser_version,
                        revalidatable_parser_versions=revalidatable_parser_versions,
                        revalidate_fn=service._revalidate_resumable_cninfo_analysis,
                        allowed_start=normalized_start,
                        allowed_end=normalized_end,
                    )
                    if matching_analysis is not None:
                        try:
                            matching_analysis, persisted = (
                                await service._persist_revalidated_cninfo_analysis(
                                    analysis=matching_analysis,
                                    artifact_ids=artifact_ids,
                                    run_id=run_id,
                                    fallback_profile=profile,
                                )
                            )
                        except Exception as exc:
                            result["counts"]["errors"] += 1
                            result["errors"].append({
                                "source_event_key": source_event_key,
                                "code": "revalidated_analysis_persistence_failed",
                                "error": str(exc),
                            })
                            logger.exception(
                                "[CorporateActionResolution] CNInfo revalidated analysis "
                                "persistence failed; prior analysis retained: "
                                "run_id=%s event=%s",
                                run_id,
                                source_event_key,
                            )
                            continue
                        result["counts"]["persisted_analyses"] += int(persisted)
                        classification = (
                            (matching_analysis.get("result") or {}).get(
                                "_review_classification"
                            )
                            or {}
                        )
                        tracker.record_reason_codes(
                            classification,
                            fallback="semantic_event_ambiguous",
                        )
                        review_tier = str(
                            classification.get("review_tier") or "deep_review"
                        )
                        gate_signature = str(
                            classification.get("gate_signature") or "unclassified"
                        )
                        tracker.record_gate_signature(gate_signature)
                        promotion_outcome = (
                            await service._maybe_auto_promote_cninfo_analysis(
                                analysis=matching_analysis,
                                pages=pages,
                                enabled=bool(auto_promote_validated),
                                dry_run=False,
                            )
                        )
                        tracker.record_auto_promotion(
                            promotion_outcome,
                            fallback_tier=review_tier,
                        )
                        tracker.record_unresolved_asymmetric(
                            instrument_id=event.get("instrument_id"),
                            source_event_key=source_event_key,
                            analysis_result=matching_analysis.get("result") or {},
                            promotion_outcome=promotion_outcome,
                        )
                        result["counts"]["resumed"] += 1
                        logger.info(
                            "[CorporateActionResolution] CNInfo LLM event resumed from "
                            "prior analysis: run_id=%s event=%s input_hash=%s "
                            "auto_promotion=%s",
                            run_id,
                            source_event_key,
                            current_input_hash[:16],
                            promotion_outcome.get("status"),
                        )
                        continue
                analysis = await resolver.analyze(
                    event=event,
                    pages=pages,
                    allowed_start=normalized_start,
                    allowed_end=normalized_end,
                )
                result["counts"]["analyzed"] += 1
                if analysis.validation_status == "validated_candidate":
                    result["counts"]["validated_candidates"] += 1
                else:
                    result["counts"]["manual_required"] += 1
                classification = (
                    analysis.result.get("_review_classification") or {}
                )
                tracker.record_reason_codes(
                    classification,
                    fallback=(
                        "validated_candidate_requires_explicit_review"
                        if analysis.validation_status == "validated_candidate"
                        else "semantic_event_ambiguous"
                    ),
                )
                review_tier = str(
                    classification.get("review_tier") or "deep_review"
                )
                gate_signature = str(
                    classification.get("gate_signature") or "unclassified"
                )
                tracker.record_gate_signature(gate_signature)
                tracker.record_usage_and_latency(
                    usage=analysis.usage,
                    warnings=analysis.warnings,
                    latency_ms=analysis.latency_ms,
                )
                logger.info(
                    "[CorporateActionResolution] CNInfo LLM analysis completed: "
                    "run_id=%s event=%s validation_status=%s review_tier=%s "
                    "gate_signature=%s attempts=%s latency_ms=%s passed_gates=%s/%s "
                    "failed_gates=%s date_facts=%s economic_primitives=%s "
                    "economic_derivations=%s derivation_conflicts=%s usage=%s warnings=%s",
                    run_id,
                    source_event_key,
                    analysis.validation_status,
                    review_tier,
                    gate_signature,
                    analysis.attempt_count,
                    analysis.latency_ms,
                    sum(1 for v in analysis.gate_results.values() if v is True),
                    len(analysis.gate_results),
                    sorted(
                        k for k, v in analysis.gate_results.items() if v is not True
                    ),
                    len(analysis.result.get("date_facts") or []),
                    len(analysis.result.get("economic_primitives") or []),
                    len(analysis.result.get("economic_derivations") or []),
                    len(analysis.result.get("economic_derivation_conflicts") or []),
                    analysis.usage,
                    list(analysis.warnings),
                )
                saved = None
                if not dry_run:
                    saved = await service.db_ops.save_corporate_action_llm_analysis(
                        build_llm_success_record(
                            analysis_key=make_analysis_key(
                                source_event_key,
                                analysis.input_hash,
                                schema_version,
                            ),
                            instrument_id=event["instrument_id"],
                            source_event_key=source_event_key,
                            profile=profile,
                            schema_version=schema_version,
                            prompt_version=prompt_version,
                            parser_version=parser_version,
                            artifact_ids=artifact_ids,
                            analysis=analysis,
                            run_id=run_id,
                        )
                    )
                    result["counts"]["persisted_analyses"] += 1 if saved else 0
                    logger.info(
                        "[CorporateActionResolution] CNInfo LLM analysis lineage "
                        "persisted: run_id=%s event=%s analysis_id=%s",
                        run_id,
                        source_event_key,
                        saved.get("analysis_id") if isinstance(saved, dict) else None,
                    )
                promotion_outcome = (
                    await service._maybe_auto_promote_cninfo_analysis(
                        analysis=build_analysis_summary_payload(
                            saved=saved,
                            instrument_id=event["instrument_id"],
                            source_event_key=source_event_key,
                            schema_version=schema_version,
                            parser_version=parser_version,
                            analysis=analysis,
                        ),
                        pages=pages,
                        enabled=bool(auto_promote_validated),
                        dry_run=bool(dry_run),
                    )
                )
                tracker.record_auto_promotion(
                    promotion_outcome,
                    fallback_tier=review_tier,
                )
                tracker.record_unresolved_asymmetric(
                    instrument_id=event.get("instrument_id"),
                    source_event_key=source_event_key,
                    analysis_result=analysis.result,
                    promotion_outcome=promotion_outcome,
                )
                logger.info(
                    "[CorporateActionResolution] CNInfo LLM auto-promotion evaluated: "
                    "run_id=%s event=%s eligible=%s status=%s reason=%s",
                    run_id,
                    source_event_key,
                    promotion_outcome.get("eligible"),
                    promotion_outcome.get("status"),
                    promotion_outcome.get("reason"),
                )
                if len(result["samples"]) < max(0, int(sample_limit)):
                    result["samples"].append({
                        "source_event_key": source_event_key,
                        "validation_status": analysis.validation_status,
                        "gate_results": analysis.gate_results,
                        "result": analysis.result,
                        "auto_promotion": promotion_outcome,
                    })
            except Exception as exc:
                result["counts"]["errors"] += 1
                llm_error_code = str(getattr(exc, "code", None) or "llm_failed")
                result["review_workload"]["tiers"]["machine_rework"] += 1
                tracker.record_gate_signature(f"analysis_error:{llm_error_code}")
                tracker.record_reason_codes(
                    {},
                    fallback=(
                        "provider_retryable"
                        if any(
                            marker in llm_error_code
                            for marker in ("retry", "transport", "timeout")
                        )
                        else "provider_or_pipeline_error"
                    ),
                )
                result["errors"].append({
                    "source_event_key": source_event_key,
                    "code": llm_error_code,
                    "error": str(exc),
                    "attempt_count": getattr(exc, "attempt_count", None),
                })
                logger.warning(
                    "[CorporateActionResolution] CNInfo LLM analysis failed: "
                    "run_id=%s event=%s code=%s attempts=%s elapsed_seconds=%.1f detail=%s",
                    run_id,
                    source_event_key,
                    llm_error_code,
                    getattr(exc, "attempt_count", None),
                    asyncio.get_running_loop().time() - event_started,
                    str(exc),
                )
                if not dry_run:
                    try:
                        await service.db_ops.save_corporate_action_llm_analysis(
                            build_llm_failure_record(
                                analysis_key=make_analysis_key(
                                    source_event_key,
                                    current_input_hash,
                                    schema_version,
                                ),
                                instrument_id=event["instrument_id"],
                                source_event_key=source_event_key,
                                profile=profile,
                                schema_version=schema_version,
                                prompt_version=prompt_version,
                                parser_version=parser_version,
                                input_hash=current_input_hash,
                                artifact_ids=artifact_ids,
                                exc=exc,
                                error_code=llm_error_code,
                                run_id=run_id,
                            )
                        )
                    except Exception as persistence_exc:
                        result["errors"].append({
                            "source_event_key": source_event_key,
                            "code": "persistence_failed",
                            "error": str(persistence_exc),
                        })
                        logger.exception(
                            "[CorporateActionResolution] CNInfo LLM failure lineage "
                            "persistence failed: run_id=%s event=%s",
                            run_id,
                            source_event_key,
                        )
            logger.info(
                "[CorporateActionResolution] CNInfo LLM event finished: run_id=%s "
                "progress=%s/%s elapsed_seconds=%.1f analyzed=%s errors=%s "
                "document_failures=%s",
                run_id,
                event_index,
                len(batch),
                asyncio.get_running_loop().time() - event_started,
                result["counts"]["analyzed"],
                result["counts"]["errors"],
                result["counts"]["document_failures"],
            )
