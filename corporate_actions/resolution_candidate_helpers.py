"""Pure and lightweight helpers for CNInfo corporate-action candidate resolution.

Extracted from ``data_manager.py``:
- ``_effective_llm_requests_per_minute`` (L1111-1129)
- ``_min_member_llm_requests_per_minute`` (L1132-1162)
- Candidate loading, initial/unsupported response builders, LLM profile wiring,
  persisted analysis payload builders, and workload/auto-promotion tracking from
  ``analyze_cninfo_corporate_action_candidates`` (L29959-31495).
"""

from __future__ import annotations

import hashlib
import logging
from datetime import date, timedelta
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

logger = logging.getLogger("quote_system.corporate_actions.resolution_helpers")


def effective_llm_requests_per_minute(
    llm_config: Any,
    *,
    profile_name: str,
    business_override: int = 0,
) -> Optional[int]:
    """Return the effective positive RPM bound for a logical LLM route."""
    try:
        effective = llm_config.effective_route_limits(profile_name)
    except (AttributeError, ValueError):
        return None
    limits = [
        value
        for value in (
            effective.get("requests_per_minute", 0),
            business_override,
        )
        if value > 0
    ]
    return min(limits) if limits else 0


def min_member_llm_requests_per_minute(
    llm_config: Any,
    *,
    profile_name: str,
) -> Optional[int]:
    """Return the minimum positive per-member RPM bound for a logical route.

    ``LlmClient._resolve_business_rpm`` validates business overrides against
    each selected member's ``min(provider_rpm, profile_rpm)``, not the pool sum.
    """
    limits: List[int] = []
    try:
        description = llm_config.describe_logical_profile(profile_name)
    except (AttributeError, ValueError):
        description = None
    if description is not None:
        for resource_limits in (
            getattr(description, "provider_resource_limits", None) or {}
        ).values():
            rpm = int((resource_limits or {}).get("requests_per_minute") or 0)
            if rpm > 0:
                limits.append(rpm)
    try:
        concrete_profiles = llm_config.concrete_profiles_for(profile_name)
    except (AttributeError, ValueError):
        concrete_profiles = ()
    for concrete in concrete_profiles or ():
        rpm = int(getattr(concrete, "requests_per_minute", 0) or 0)
        if rpm > 0:
            limits.append(rpm)
    return min(limits) if limits else None


def compute_effective_route_rpm_limits(
    llm_config: Any,
    *,
    profile: str,
    verifier_profile: str,
    business_rpm: int,
) -> Tuple[Optional[int], int, Optional[int]]:
    """Compute primary RPM, capped verifier business RPM, and effective verifier RPM."""
    effective_rpm = effective_llm_requests_per_minute(
        llm_config,
        profile_name=profile,
        business_override=business_rpm,
    )
    verifier_business_rpm = business_rpm
    if verifier_business_rpm > 0 and verifier_profile != profile:
        verifier_min_rpm = min_member_llm_requests_per_minute(
            llm_config,
            profile_name=verifier_profile,
        )
        if verifier_min_rpm is not None:
            verifier_business_rpm = min(verifier_business_rpm, verifier_min_rpm)
    effective_verifier_rpm = effective_llm_requests_per_minute(
        llm_config,
        profile_name=verifier_profile,
        business_override=verifier_business_rpm,
    )
    return effective_rpm, verifier_business_rpm, effective_verifier_rpm


def build_unsupported_exchange_candidate_result(
    *,
    normalized_start: date,
    normalized_end: date,
    excluded_exchanges: List[str],
    selected_ids: List[str],
    selected_event_keys: List[str],
    pipeline_config: Any,
    dry_run: bool,
    auto_promote_validated: bool,
) -> Dict[str, Any]:
    """Return the empty skip payload when no SSE/SZSE exchange is selected."""
    return {
        "status": "dry_run" if dry_run else "success",
        "operation": "a_share_cninfo_corporate_action_llm_resolution",
        "dry_run": bool(dry_run),
        "production_isolation": True,
        "raw_observation_modified": False,
        "resolved_layer_write_allowed": False,
        "production_factor_modified": False,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": [],
            "excluded_exchanges": excluded_exchanges,
            "instrument_ids": selected_ids,
            "source_event_keys": selected_event_keys,
            "pipeline": pipeline_config.to_dict(),
        },
        "targets": {
            "candidate_events": 0,
            "batch_events": 0,
            "has_more": False,
            "next_target_offset": None,
        },
        "counts": {
            "processed": 0,
            "analyzed": 0,
            "resumed": 0,
            "validated_candidates": 0,
            "manual_required": 0,
            "llm_disabled": 0,
            "document_failures": 0,
            "errors": 0,
            "persisted_analyses": 0,
        },
        "review_workload": {
            "tiers": {},
            "gate_signatures": {},
            "reason_codes": {},
            "remaining_manual_review": 0,
        },
        "auto_promotion": {
            "enabled": bool(auto_promote_validated),
            "eligible": 0,
            "promoted": 0,
            "dry_run_eligible": 0,
            "skipped": 0,
            "failed": 0,
            "promoted_source_event_keys": [],
            "reason_counts": {"source_not_supported": 1},
            "samples": [],
        },
        "llm_metrics": {},
        "errors": [],
        "samples": [],
        "discovery": None,
        "skip_reason": "cninfo_bse_not_supported",
    }


def build_initial_candidate_result(
    *,
    run_id: str,
    normalized_start: date,
    normalized_end: date,
    selected_exchanges: List[str],
    excluded_exchanges: List[str],
    selected_ids: List[str],
    selected_event_keys: List[str],
    limit: int,
    offset: int,
    profile: str,
    resume: bool,
    dry_run: bool,
    download_documents: bool,
    run_ocr: bool,
    ocr_adapter_configured: bool,
    refresh_documents: bool,
    document_context_repair: bool,
    discover_candidates: bool,
    auto_promote_validated: bool,
    exclude_reviewed_events: bool,
    effective_title_max_concurrency: int,
    pipeline_config: Any,
    all_events_count: int,
    batch_count: int,
    has_more: bool,
    candidate_policy_rejections: List[Dict[str, Any]],
    sample_limit: int,
    discovery_result: Any,
    auto_promotion_policy_version: str,
) -> Dict[str, Any]:
    """Initialize the candidate-resolution result envelope."""
    return {
        "status": "dry_run" if dry_run else "success",
        "operation": "a_share_cninfo_corporate_action_llm_resolution",
        "dry_run": bool(dry_run),
        "production_isolation": True,
        "raw_observation_modified": False,
        "resolved_layer_write_allowed": bool(
            auto_promote_validated and not dry_run
        ),
        "production_factor_modified": False,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": selected_exchanges,
            "instrument_ids": selected_ids,
            "source_event_keys": selected_event_keys,
            "max_events": limit,
            "target_offset": offset,
            "profile": profile,
            "resume": bool(resume),
            "download_documents": bool(download_documents),
            "run_ocr": bool(run_ocr),
            "ocr_adapter_configured": ocr_adapter_configured,
            "refresh_documents": bool(refresh_documents),
            "document_context_repair": bool(document_context_repair),
            "discover_candidates": bool(discover_candidates),
            "auto_promote_validated": bool(auto_promote_validated),
            "exclude_reviewed_events": bool(exclude_reviewed_events),
            "title_max_concurrency": effective_title_max_concurrency,
            "excluded_exchanges": excluded_exchanges,
            "pipeline": pipeline_config.to_dict(),
        },
        "targets": {
            "candidate_events": all_events_count,
            "candidate_rows_rejected_by_current_policy": len(
                candidate_policy_rejections
            ),
            "candidate_policy_rejection_samples": (
                candidate_policy_rejections[: max(0, int(sample_limit))]
            ),
            "batch_events": batch_count,
            "has_more": has_more,
            "next_target_offset": (
                offset + batch_count if has_more else None
            ),
        },
        "counts": {
            "processed": 0,
            "analyzed": 0,
            "resumed": 0,
            "validated_candidates": 0,
            "manual_required": 0,
            "llm_disabled": 0,
            "document_failures": 0,
            "errors": 0,
            "persisted_analyses": 0,
        },
        "review_workload": {
            "tiers": {
                "auto_eligible": 0,
                "auto_promoted": 0,
                "machine_rework": 0,
                "quick_review": 0,
                "deep_review": 0,
            },
            "gate_signatures": {},
            "reason_codes": {},
            "remaining_manual_review": 0,
        },
        "auto_promotion": {
            "enabled": bool(auto_promote_validated),
            "policy_version": auto_promotion_policy_version,
            "eligible": 0,
            "promoted": 0,
            "dry_run_eligible": 0,
            "skipped": 0,
            "failed": 0,
            "promoted_source_event_keys": [],
            "reason_counts": {},
            "samples": [],
        },
        "llm_metrics": {
            "input_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
            "provider_output_budget_overruns": 0,
            "latency_ms": {
                "count": 0,
                "min": None,
                "p50": None,
                "p95": None,
                "max": None,
            },
        },
        "errors": [],
        "samples": [],
        "unresolved_asymmetric_events": [],
        "discovery": discovery_result,
        "ingestion_run_id": run_id,
    }


async def load_cninfo_candidate_events(
    db_ops: Any,
    *,
    normalized_start: date,
    normalized_end: date,
    selected_exchanges: List[str],
    selected_ids: List[str],
    selected_event_keys: List[str],
    exclude_reviewed_events: bool,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], int]:
    """Load current CNInfo candidate evidence rows and group them by event key."""
    from data_sources.cninfo_special_action_resolution import (
        classify_special_action,
        deterministic_title_match,
    )

    exchange_suffixes = {"SSE": ".SH", "SZSE": ".SZ"}
    params: Dict[str, Any] = {
        "start_date": normalized_start.isoformat(),
        "end_date": normalized_end.isoformat(),
    }
    suffix_clauses = []
    for index, exchange in enumerate(selected_exchanges):
        key = f"suffix_{index}"
        params[key] = f"%{exchange_suffixes[exchange]}"
        suffix_clauses.append(f"o.instrument_id LIKE :{key}")
    id_clause = ""
    if selected_ids:
        keys = []
        for index, item in enumerate(selected_ids):
            key = f"instrument_{index}"
            params[key] = item
            keys.append(f":{key}")
        id_clause = f" AND o.instrument_id IN ({', '.join(keys)})"
    event_clause = ""
    if selected_event_keys:
        keys = []
        for index, item in enumerate(selected_event_keys):
            key = f"source_event_key_{index}"
            params[key] = item
            keys.append(f":{key}")
        event_clause = f" AND o.source_event_key IN ({', '.join(keys)})"
    candidate_date_filter = (
        ""
        if selected_event_keys
        else """
          AND (
               o.announcement_date >= :start_date
               AND o.announcement_date < :end_date_exclusive
               OR o.record_date >= :start_date
               AND o.record_date < :end_date_exclusive
               OR e.announcement_time >= :start_date
               AND e.announcement_time < :end_date_exclusive
               OR o.fiscal_period LIKE :fiscal_year
          )
        """
    )
    reviewed_filter = ""
    terminal_filter = """
          AND NOT EXISTS (
              SELECT 1
              FROM corporate_action_resolution_states s
              WHERE s.instrument_id = o.instrument_id
                AND s.source_event_key = o.source_event_key
                AND s.resolution_state IN (
                    'non_effective',
                    'pre_listing',
                    'scope_mismatch',
                    'archive_gap_ignored',
                    'not_applicable',
                    'resolved_source',
                    'source_not_supported',
                    'superseded',
                    'official_archive_unavailable'
              )
          )
    """
    if selected_event_keys and not exclude_reviewed_events:
        terminal_filter = ""
    if exclude_reviewed_events:
        reviewed_filter = """
          AND NOT EXISTS (
              SELECT 1
              FROM corporate_action_resolution_reviews r
              WHERE r.instrument_id = o.instrument_id
                AND r.source_event_key = o.source_event_key
          )
        """
        terminal_filter = """
          AND NOT EXISTS (
              SELECT 1
              FROM corporate_action_resolution_states s
              WHERE s.instrument_id = o.instrument_id
                AND s.source_event_key = o.source_event_key
                AND s.is_terminal = 1
          )
        """
    rows = await db_ops.execute_read_query(
        f"""
        SELECT o.instrument_id, o.source_event_key, o.source_profile,
               o.action_type, o.fiscal_period, o.announcement_date,
               o.record_date, o.ex_date, o.pay_date, o.share_arrival_date,
               o.cash_dividend_per_share, o.bonus_shares_per_share,
               o.capitalization_shares_per_share, o.rights_shares_per_share,
               o.rights_price, o.description, o.raw_payload_json,
               e.announcement_id, e.announcement_title, e.announcement_time,
               e.evidence_url, e.raw_payload_json AS evidence_payload_json
        FROM corporate_action_observations o
        JOIN corporate_action_effective_date_evidence e
          ON e.instrument_id = o.instrument_id
         AND e.source_event_key = o.source_event_key
         AND e.resolution_status = 'candidate'
         AND e.evidence_source = 'cninfo_announcement_metadata'
         AND json_valid(e.raw_payload_json) = 1
         AND json_array_length(e.raw_payload_json, '$.llm_lineage') > 0
         AND json_extract(
                e.raw_payload_json,
                '$.title_classification.announcement_role'
             ) IN (
                'implementation',
                'implementation_completion',
                'record_date_notice',
                'share_arrival_notice',
                'rights_issue',
                'share_reform',
                'compensation_share_distribution'
             )
        WHERE o.source = 'cninfo' AND o.is_current = 1
          AND o.source_profile IN ('cninfo_dividend', 'cninfo_allotment')
          {terminal_filter}
          {candidate_date_filter}
          AND ({' OR '.join(suffix_clauses)}) {id_clause}
          {event_clause}
          {reviewed_filter}
        ORDER BY o.instrument_id, o.source_event_key, e.announcement_id
        """,
        {
            **params,
            "end_date_exclusive": (normalized_end + timedelta(days=1)).isoformat(),
            "fiscal_year": f"%{normalized_start.year}%",
        },
    )
    grouped: Dict[str, Dict[str, Any]] = {}
    candidate_policy_rejections: List[Dict[str, Any]] = []
    for row in rows:
        deterministic = deterministic_title_match(
            classify_special_action(row) or "",
            row.get("fiscal_period"),
            row.get("announcement_title"),
            row.get("action_type"),
        )
        if deterministic.get("status") != "accepted":
            candidate_policy_rejections.append({
                "instrument_id": row.get("instrument_id"),
                "source_event_key": row.get("source_event_key"),
                "announcement_id": row.get("announcement_id"),
                "reason": deterministic.get("reason"),
            })
            continue
        key = str(row.get("source_event_key") or "").strip()
        if not key:
            continue
        event = grouped.setdefault(key, {
            "instrument_id": row.get("instrument_id"),
            "source_event_key": key,
            "source_profile": row.get("source_profile"),
            "action_type": row.get("action_type"),
            "fiscal_period": row.get("fiscal_period"),
            "announcement_date": row.get("announcement_date"),
            "record_date": row.get("record_date"),
            "ex_date": row.get("ex_date"),
            "pay_date": row.get("pay_date"),
            "share_arrival_date": row.get("share_arrival_date"),
            "cash_dividend_per_share": row.get("cash_dividend_per_share"),
            "bonus_shares_per_share": row.get("bonus_shares_per_share"),
            "capitalization_shares_per_share": row.get("capitalization_shares_per_share"),
            "rights_shares_per_share": row.get("rights_shares_per_share"),
            "rights_price": row.get("rights_price"),
            "description": row.get("description"),
            "raw_payload_json": row.get("raw_payload_json"),
            "candidates": [],
        })
        event["candidates"].append({
            "announcement_id": row.get("announcement_id"),
            "announcement_title": row.get("announcement_title"),
            "announcement_time": row.get("announcement_time"),
            "evidence_url": row.get("evidence_url"),
            "raw_payload_json": row.get("evidence_payload_json"),
        })
    all_events = sorted(
        grouped.values(),
        key=lambda item: (str(item.get("instrument_id")), str(item.get("source_event_key"))),
    )
    return all_events, candidate_policy_rejections, len(rows)


def resolve_llm_profiles_and_resolver(
    *,
    config: Any,
    llm_client: Any,
    llm_client_provider: Callable[[], Any],
    resolver_cls: Any,
    profile: str,
    verifier_profile: str,
    pipeline_config: Any,
    result: Dict[str, Any],
    batch_size: int,
    run_id: str,
) -> Tuple[Optional[Any], Optional[str]]:
    """Validate LLM profile enablement, compute RPM bounds, and construct resolver."""
    resolved_verifier_profile = str(verifier_profile or "").strip() or profile
    llm_config = config.get_llm_config()
    logical_profile_enabled = llm_config.is_logical_profile_enabled(profile)
    verifier_profile_enabled = llm_config.is_logical_profile_enabled(
        resolved_verifier_profile
    )
    try:
        route_fingerprint = llm_config.route_fingerprint(profile)
    except (AttributeError, ValueError):
        route_fingerprint = None
    try:
        verifier_route_fingerprint = llm_config.route_fingerprint(
            resolved_verifier_profile
        )
    except (AttributeError, ValueError):
        verifier_route_fingerprint = None
    result["parameters"]["verifier_profile"] = resolved_verifier_profile
    result["parameters"]["verifier_profile_enabled"] = bool(
        verifier_profile_enabled
    )
    if llm_client is None:
        if (
            not llm_config.enabled
            or not logical_profile_enabled
            or not verifier_profile_enabled
        ):
            disabled_reason = (
                "verifier_profile_disabled"
                if llm_config.enabled
                and logical_profile_enabled
                and not verifier_profile_enabled
                else "llm_disabled"
            )
            result["parameters"]["disabled_reason"] = disabled_reason
            logger.warning(
                "[CorporateActionResolution] CNInfo LLM resolution stopped before analysis: "
                "profile=%s verifier_profile=%s gateway_enabled=%s "
                "profile_enabled=%s verifier_profile_enabled=%s reason=%s",
                profile,
                resolved_verifier_profile,
                llm_config.enabled,
                logical_profile_enabled,
                verifier_profile_enabled,
                disabled_reason,
            )
            result["counts"]["llm_disabled"] = batch_size
            result["status"] = "partial" if batch_size else result["status"]
            return None, None
        llm_client = llm_client_provider()
    effective_rpm, verifier_business_rpm, effective_verifier_rpm = (
        compute_effective_route_rpm_limits(
            llm_config,
            profile=profile,
            verifier_profile=resolved_verifier_profile,
            business_rpm=pipeline_config.llm_requests_per_minute,
        )
    )
    if effective_rpm is not None:
        result["parameters"]["pipeline"][
            "effective_llm_requests_per_minute"
        ] = effective_rpm
    if effective_verifier_rpm is not None:
        result["parameters"]["pipeline"][
            "effective_verifier_llm_requests_per_minute"
        ] = effective_verifier_rpm
    logger.info(
        "[CorporateActionResolution] CNInfo LLM logical profile ready: run_id=%s "
        "profile=%s route_fingerprint=%s effective_rpm=%s verifier_profile=%s "
        "verifier_route_fingerprint=%s effective_verifier_rpm=%s",
        run_id,
        profile,
        route_fingerprint,
        effective_rpm,
        resolved_verifier_profile,
        verifier_route_fingerprint,
        effective_verifier_rpm,
    )
    resolver = resolver_cls(
        llm_client,
        profile=profile,
        model_identity=route_fingerprint,
        requests_per_minute=pipeline_config.llm_requests_per_minute,
        verifier_profile=resolved_verifier_profile,
        verifier_model_identity=verifier_route_fingerprint,
        verifier_requests_per_minute=verifier_business_rpm,
    )
    return resolver, route_fingerprint


async def lookup_resumable_analysis(
    *,
    db_ops: Any,
    resolver: Any,
    event: Dict[str, Any],
    pages: Sequence[Any],
    current_input_hash: str,
    schema_version: str,
    parser_version: str,
    revalidatable_parser_versions: Sequence[str],
    revalidate_fn: Callable[..., Optional[Dict[str, Any]]],
    allowed_start: date,
    allowed_end: date,
) -> Optional[Dict[str, Any]]:
    """Find and revalidate a prior matching LLM analysis for resume mode."""
    source_event_key = str(event.get("source_event_key") or "")
    resumable_input_hashes = {
        parser_version: current_input_hash,
        **{
            pv: resolver.input_hash_for_parser(event, pages, parser_version=pv)
            for pv in revalidatable_parser_versions
            if pv != parser_version
        },
    }
    prior = await db_ops.get_corporate_action_llm_analyses(
        instrument_id=event["instrument_id"],
        source_event_key=source_event_key,
        limit=1000,
        offset=0,
    )
    matching_analysis = next(
        (
            row
            for row in prior.get("items", [])
            if row.get("schema_version") == schema_version
            and row.get("parser_version") in revalidatable_parser_versions
            and row.get("input_hash")
            == resumable_input_hashes.get(row.get("parser_version"))
            and row.get("validation_status")
            in {"validated_candidate", "manual_required", "no_matching_evidence"}
        ),
        None,
    )
    matching_analysis = revalidate_fn(
        analysis=matching_analysis,
        event=event,
        pages=list(pages),
        allowed_start=allowed_start,
        allowed_end=allowed_end,
    )
    if matching_analysis is not None and matching_analysis.get("_resume_revalidated"):
        matching_analysis["input_hash"] = current_input_hash
    return matching_analysis


def build_llm_failure_record(
    *,
    analysis_key: str,
    instrument_id: Any,
    source_event_key: Any,
    profile: str,
    schema_version: str,
    prompt_version: str,
    parser_version: str,
    input_hash: str,
    artifact_ids: List[int],
    exc: Any,
    error_code: str,
    run_id: str,
) -> Dict[str, Any]:
    """Build the DB payload for a failed corporate-action LLM analysis."""
    lineage = getattr(exc, "lineage", None) or {}
    return {
        "analysis_key": analysis_key,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "analysis_status": "manual_required",
        "validation_status": "failed",
        "profile": profile,
        "model": None,
        "source_label": lineage.get("llm_source"),
        "selected_profile": lineage.get("selected_profile"),
        "route_fingerprint": lineage.get("route_fingerprint"),
        "lineage": lineage,
        "failover_count": lineage.get("failover_count") or 0,
        "schema_version": schema_version,
        "prompt_version": prompt_version,
        "parser_version": parser_version,
        "input_hash": input_hash,
        "artifact_ids": artifact_ids,
        "result": {},
        "gate_results": {},
        "attempt_count": int(getattr(exc, "attempt_count", 0) or 0),
        "error_code": error_code,
        "error_message": str(exc),
        "ingestion_run_id": run_id,
    }


def build_llm_success_record(
    *,
    analysis_key: str,
    instrument_id: Any,
    source_event_key: Any,
    profile: str,
    schema_version: str,
    prompt_version: str,
    parser_version: str,
    artifact_ids: List[int],
    analysis: Any,
    run_id: str,
) -> Dict[str, Any]:
    """Build the DB payload for a completed corporate-action LLM analysis."""
    return {
        "analysis_key": analysis_key,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "analysis_status": analysis.result.get("analysis_status"),
        "validation_status": analysis.validation_status,
        "profile": profile,
        "model": analysis.model,
        "source_label": analysis.source_label,
        "selected_profile": analysis.selected_profile,
        "route_fingerprint": analysis.route_fingerprint,
        "lineage": {
            "logical_profile": analysis.logical_profile,
            "selected_profile": analysis.selected_profile,
            "llm_source": analysis.source_label,
            "route_fingerprint": analysis.route_fingerprint,
            "failover_count": analysis.failover_count,
            "attempts": [dict(item) for item in analysis.attempts],
            "verifier_source_label": analysis.verifier_source_label,
            "verifier_selected_profile": analysis.verifier_selected_profile,
            "verifier_route_fingerprint": analysis.verifier_route_fingerprint,
        },
        "failover_count": analysis.failover_count,
        "schema_version": schema_version,
        "prompt_version": prompt_version,
        "parser_version": parser_version,
        "input_hash": analysis.input_hash,
        "response_hash": analysis.response_hash,
        "request_id": analysis.request_id,
        "artifact_ids": artifact_ids,
        "result": analysis.result,
        "gate_results": analysis.gate_results,
        "usage": {
            **(analysis.usage or {}),
            "warnings": list(analysis.warnings),
        },
        "latency_ms": analysis.latency_ms,
        "attempt_count": analysis.attempt_count,
        "ingestion_run_id": run_id,
    }


def make_analysis_key(source_event_key: Any, input_hash: str, schema_version: str) -> str:
    """Compute the deterministic SHA-256 idempotency key for an analysis row."""
    return hashlib.sha256(
        f"{source_event_key}:{input_hash}:{schema_version}".encode()
    ).hexdigest()


def build_stored_document_pages(
    stored: Mapping[str, Any],
    *,
    announcement_id: str,
    page_text_cls: Any,
) -> List[Any]:
    """Rehydrate stored document bundle pages into ``CorporateActionPageText`` items."""
    return [
        page_text_cls(
            page_number=int(page["page_number"]),
            text=str(page["text"]),
            text_hash=str(page["text_hash"]),
            announcement_id=announcement_id,
            extraction_method=str(page.get("extraction_method") or "native_text"),
            quality_status=str(page.get("quality_status") or "usable"),
        )
        for page in stored.get("pages") or []
    ]


def build_revalidated_analysis_record(
    *,
    analysis: Mapping[str, Any],
    current_analysis_key: str,
    artifact_ids: List[int],
    run_id: str,
    fallback_profile: str,
) -> Dict[str, Any]:
    """Build the DB payload for persisting a revalidated resumed analysis."""
    return {
        "analysis_key": current_analysis_key,
        "instrument_id": analysis.get("instrument_id"),
        "source_event_key": analysis.get("source_event_key"),
        "analysis_status": analysis.get("analysis_status"),
        "validation_status": analysis.get("validation_status"),
        "profile": analysis.get("profile") or fallback_profile,
        "model": analysis.get("model"),
        "source_label": analysis.get("source_label"),
        "selected_profile": analysis.get("selected_profile"),
        "route_fingerprint": analysis.get("route_fingerprint"),
        "lineage": analysis.get("lineage") or {},
        "failover_count": analysis.get("failover_count") or 0,
        "schema_version": analysis.get("schema_version"),
        "prompt_version": analysis.get("prompt_version"),
        "parser_version": analysis.get("parser_version"),
        "input_hash": analysis.get("input_hash"),
        "response_hash": analysis.get("response_hash"),
        "request_id": analysis.get("request_id"),
        "artifact_ids": artifact_ids,
        "result": analysis.get("result") or {},
        "gate_results": analysis.get("gate_results") or {},
        "usage": analysis.get("usage") or {},
        "latency_ms": analysis.get("latency_ms"),
        "attempt_count": analysis.get("attempt_count"),
        "ingestion_run_id": run_id,
    }


def build_analysis_summary_payload(
    *,
    saved: Any,
    instrument_id: Any,
    source_event_key: Any,
    schema_version: str,
    parser_version: str,
    analysis: Any,
) -> Dict[str, Any]:
    """Build the normalized summary dict shared by auto-promotion and reporting."""
    return {
        "analysis_id": saved.get("analysis_id") if isinstance(saved, dict) else None,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "validation_status": analysis.validation_status,
        "schema_version": schema_version,
        "parser_version": parser_version,
        "result": analysis.result,
        "gate_results": analysis.gate_results,
        "usage": analysis.usage,
        "warnings": list(analysis.warnings),
        "latency_ms": analysis.latency_ms,
        "attempt_count": analysis.attempt_count,
        "source_label": analysis.source_label,
        "selected_profile": analysis.selected_profile,
        "route_fingerprint": analysis.route_fingerprint,
        "failover_count": analysis.failover_count,
        "verifier_source_label": analysis.verifier_source_label,
    }


def select_cninfo_document_context_repair_pages(
    pages: Iterable[Any],
    *,
    source_context: Mapping[str, Any],
    max_pages: int,
) -> Tuple[List[Any], Dict[str, Any]]:
    """Select a distinct archived-page slice led by prior omissions."""
    normalized_limit = max(1, int(max_pages))
    unique_pages: List[Any] = []
    page_by_section: Dict[str, Any] = {}
    for page in sorted(
        pages,
        key=lambda item: (
            str(getattr(item, "announcement_id", "") or ""),
            int(getattr(item, "page_number", 0) or 0),
            str(getattr(item, "text_hash", "") or ""),
        ),
    ):
        section_id = (
            f"{getattr(page, 'announcement_id', None)}:"
            f"p{int(getattr(page, 'page_number', 0) or 0)}"
        )
        if section_id in page_by_section:
            continue
        page_by_section[section_id] = page
        unique_pages.append(page)

    requested_sections = list(
        dict.fromkeys([
            str(value)
            for value in (
                list(source_context.get("truncated_sections") or [])
                + list(source_context.get("omitted_sections") or [])
            )
            if str(value)
        ])
    )
    selected: List[Any] = []
    selected_sections: Set[str] = set()

    def add_page(page: Any) -> None:
        section_id = (
            f"{getattr(page, 'announcement_id', None)}:"
            f"p{int(getattr(page, 'page_number', 0) or 0)}"
        )
        if section_id in selected_sections or len(selected) >= normalized_limit:
            return
        selected.append(page)
        selected_sections.add(section_id)

    for section_id in requested_sections:
        page = page_by_section.get(section_id)
        if page is not None:
            add_page(page)
    for page in unique_pages:
        add_page(page)

    lineage = {
        "attempted": True,
        "source_analysis_id": source_context.get("source_analysis_id"),
        "source_input_hash": source_context.get("source_input_hash"),
        "archive_pages_available": len(unique_pages),
        "archive_pages_selected": len(selected),
        "archive_pages_omitted": max(0, len(unique_pages) - len(selected)),
        "archive_context_complete": len(selected) == len(unique_pages),
        "selected_sections": [
            (
                f"{getattr(page, 'announcement_id', None)}:"
                f"p{int(getattr(page, 'page_number', 0) or 0)}"
            )
            for page in selected
        ],
    }
    return selected, lineage


class CandidateRunTracker:
    """Accumulates workload tiers, auto-promotion stats, asymmetric items, and latency."""

    def __init__(self, result: Dict[str, Any], *, sample_limit: int) -> None:
        self.result = result
        self.sample_limit = max(0, int(sample_limit))
        self.latency_samples: List[int] = []
        self.manual_tier_by_event_key: Dict[str, str] = {}

    def record_unresolved_asymmetric(
        self,
        *,
        instrument_id: Any,
        source_event_key: Any,
        analysis_result: Any,
        promotion_outcome: Optional[Mapping[str, Any]],
    ) -> None:
        if (
            isinstance(promotion_outcome, Mapping)
            and str(promotion_outcome.get("status") or "") == "promoted"
        ):
            return
        if not isinstance(analysis_result, Mapping):
            return
        event_type = str(analysis_result.get("event_type") or "").strip()
        primitive_scopes = {
            str(item.get("beneficiary_scope") or "").strip()
            for item in (analysis_result.get("economic_primitives") or [])
            if isinstance(item, Mapping)
        }
        if (
            event_type != "restructuring_capitalization"
            and "restructuring_recipients" not in primitive_scopes
        ):
            return
        self.result["unresolved_asymmetric_events"].append({
            "instrument_id": str(instrument_id or "").strip(),
            "source_event_key": str(source_event_key or "").strip(),
            "event_type": event_type,
            "effective_date": analysis_result.get("effective_date"),
        })

    async def filter_reviewed_unresolved_asymmetric(self, db_ops: Any) -> None:
        candidates = self.result.get("unresolved_asymmetric_events") or []
        candidate_keys = {
            str(item.get("source_event_key") or "").strip()
            for item in candidates
            if isinstance(item, Mapping)
            and str(item.get("source_event_key") or "").strip()
        }
        manual_keys = {
            str(event_key).strip()
            for event_key in self.manual_tier_by_event_key
            if str(event_key).strip()
        }
        keys_to_check = sorted(candidate_keys | manual_keys)
        if not keys_to_check:
            return
        review_loader = getattr(
            db_ops, "get_corporate_action_resolution_reviews", None
        )
        if not callable(review_loader):
            return
        reviewed_keys: set[str] = set()
        for event_key in keys_to_check:
            try:
                existing = await review_loader(
                    source_event_key=event_key,
                    limit=1,
                    offset=0,
                )
                review_items = (
                    existing.get("items")
                    if isinstance(existing, Mapping)
                    else []
                ) or []
                if any(
                    str(rev.get("decision") or "").strip().lower()
                    in {"resolved", "rejected"}
                    for rev in review_items
                    if isinstance(rev, Mapping)
                ):
                    reviewed_keys.add(event_key)
            except Exception as exc:
                logger.warning(
                    "[CorporateActionResolution] Review lookup failed while filtering "
                    "reviewed manual event=%s (failing closed): %s",
                    event_key,
                    exc,
                )
        if not reviewed_keys:
            return
        for event_key in reviewed_keys:
            recorded_tier = self.manual_tier_by_event_key.pop(event_key, None)
            if recorded_tier:
                tiers = self.result["review_workload"]["tiers"]
                tiers[recorded_tier] = max(
                    0, int(tiers.get(recorded_tier, 0)) - 1
                )
        if candidates:
            self.result["unresolved_asymmetric_events"] = [
                item
                for item in candidates
                if str(item.get("source_event_key") or "").strip()
                not in reviewed_keys
            ]

    def record_auto_promotion(
        self,
        outcome: Dict[str, Any],
        *,
        fallback_tier: str,
    ) -> None:
        promotion = self.result["auto_promotion"]
        if outcome.get("eligible"):
            promotion["eligible"] += 1
        status = str(outcome.get("status") or "skipped")
        reason = str(outcome.get("reason") or status)
        source_event_key = str(outcome.get("source_event_key") or "").strip()
        if status == "promoted":
            promotion["promoted"] += 1
            if (
                source_event_key
                and source_event_key not in promotion["promoted_source_event_keys"]
            ):
                promotion["promoted_source_event_keys"].append(source_event_key)
            self.result["review_workload"]["tiers"]["auto_promoted"] += 1
        elif status == "eligible_dry_run":
            promotion["dry_run_eligible"] += 1
            self.result["review_workload"]["tiers"]["auto_eligible"] += 1
        elif status == "failed":
            promotion["failed"] += 1
            tier_counts = self.result["review_workload"]["tiers"]
            tier_counts[fallback_tier] = int(tier_counts.get(fallback_tier, 0)) + 1
        else:
            promotion["skipped"] += 1
            if reason != "prior_event_review_exists":
                tier_counts = self.result["review_workload"]["tiers"]
                tier_counts[fallback_tier] = (
                    int(tier_counts.get(fallback_tier, 0)) + 1
                )
                if source_event_key:
                    self.manual_tier_by_event_key[source_event_key] = fallback_tier
        reason_counts = promotion["reason_counts"]
        reason_counts[reason] = int(reason_counts.get(reason, 0)) + 1
        if len(promotion["samples"]) < self.sample_limit:
            promotion["samples"].append(outcome)

    def record_reason_codes(
        self,
        classification: Mapping[str, Any] | None,
        *,
        fallback: str | None = None,
    ) -> None:
        codes = [
            str(item).strip()
            for item in ((classification or {}).get("reason_codes") or [])
            if str(item).strip()
        ]
        if not codes and fallback:
            codes = [fallback]
        counts = self.result["review_workload"]["reason_codes"]
        for code in dict.fromkeys(codes):
            counts[code] = int(counts.get(code, 0)) + 1

    def record_gate_signature(self, signature: str) -> None:
        signatures = self.result["review_workload"]["gate_signatures"]
        signatures[signature] = int(signatures.get(signature, 0)) + 1

    def record_usage_and_latency(
        self,
        *,
        usage: Optional[Mapping[str, Any]],
        warnings: Sequence[Any],
        latency_ms: Optional[int],
    ) -> None:
        if usage:
            for token_name in ("input_tokens", "output_tokens", "total_tokens"):
                self.result["llm_metrics"][token_name] += int(
                    usage.get(token_name) or 0
                )
        if "provider_output_budget_exceeded" in warnings:
            self.result["llm_metrics"]["provider_output_budget_overruns"] += 1
        if latency_ms is not None:
            self.latency_samples.append(int(latency_ms))

    async def finalize(
        self,
        *,
        db_ops: Any,
        run_id: str,
        batch: List[Dict[str, Any]],
        has_more: bool,
    ) -> Dict[str, Any]:
        if self.latency_samples:
            ordered = sorted(self.latency_samples)

            def _percentile(p: float) -> int:
                index = round((len(ordered) - 1) * p)
                return ordered[max(0, min(index, len(ordered) - 1))]

            self.result["llm_metrics"]["latency_ms"] = {
                "count": len(ordered),
                "min": ordered[0],
                "p50": _percentile(0.50),
                "p95": _percentile(0.95),
                "max": ordered[-1],
            }
        await self.filter_reviewed_unresolved_asymmetric(db_ops)
        self.result["review_workload"]["remaining_manual_review"] = sum(
            int(self.result["review_workload"]["tiers"].get(tier, 0))
            for tier in ("machine_rework", "quick_review", "deep_review")
        )
        self.result["status"] = (
            "partial"
            if (
                self.result["errors"]
                or self.result["counts"]["document_failures"]
                or self.result["auto_promotion"]["failed"]
                or self.result["review_workload"]["remaining_manual_review"]
                or has_more
            )
            else self.result["status"]
        )
        self.result["checkpoint"] = {
            "run_id": run_id,
            "next_target_offset": self.result["targets"]["next_target_offset"],
            "input_event_keys": [item["source_event_key"] for item in batch],
        }
        return self.result
