"""Corporate action audit, resolution, and adjustment factor API routes."""

from datetime import date
from fastapi import (
    APIRouter,
    Body,
    Depends,
    HTTPException,
    Query,
)
from typing import Any, Dict, Optional
from utils.code_utils import convert_to_database_format
from ..data_query_contract import DataQueryRoute
from ..security import require_scopes
from ..schemas import AdjustmentFactorPageResponse, AdjustmentFactorQualityResponse, XdxrAuditPageResponse
from .common import (
    _ca_read_service,
    _ca_review_target,
    _normalize_optional_query,
    _query_default,
    _resolve_adjustment_factor_series_version,
)

router = APIRouter(route_class=DataQueryRoute)

@router.get(
    "/corporate-actions/xdxr",
    response_model=XdxrAuditPageResponse,
    tags=["Corporate Actions"],
)
async def get_xdxr_audit_events(
    instrument_id: Optional[str] = Query(None, description="证券 ID 过滤"),
    start_date: Optional[date] = Query(None, description="除权日起始, 双端包含"),
    end_date: Optional[date] = Query(None, description="除权日结束, 双端包含"),
    validation_result: Optional[str] = Query(None, description="审计验证状态过滤"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=1000),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """查询隔离的 TDX XDXR 审计事件, 不读取生产复权因子表。"""
    instrument_id = _normalize_optional_query(instrument_id)
    start_date = _normalize_optional_query(start_date)
    end_date = _normalize_optional_query(end_date)
    validation_result = _normalize_optional_query(validation_result)
    limit = int(_query_default(limit, 100))
    offset = int(_query_default(offset, 0))

    if start_date and end_date and end_date < start_date:
        raise HTTPException(
            status_code=400,
            detail="end_date must be greater than or equal to start_date",
        )

    normalized_instrument_id = None
    if instrument_id:
        normalized_instrument_id = convert_to_database_format(
            str(instrument_id).strip()
        )
    normalized_validation = (
        str(validation_result).strip() if validation_result else None
    )

    page = await _ca_read_service().get_tdx_audit_factors(
        instrument_id=normalized_instrument_id,
        start_date=start_date,
        end_date=end_date,
        validation_result=normalized_validation,
        limit=limit,
        offset=offset,
    )
    return XdxrAuditPageResponse(
        audit_only=True,
        dataset="adjustment_factors_tdx",
        filters={
            "instrument_id": normalized_instrument_id,
            "start_date": start_date.isoformat() if start_date else None,
            "end_date": end_date.isoformat() if end_date else None,
            "validation_result": normalized_validation,
        },
        **page,
    )


@router.get(
    "/corporate-actions/adjustment-factor-observations",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_adjustment_factor_observations(
    instrument_id: Optional[str] = Query(None),
    source: Optional[str] = Query(None),
    source_profile: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query source-isolated adjustment-factor observations."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    page = await _ca_read_service().get_adjustment_factor_observations(
        instrument_id=normalized_id,
        source=_normalize_optional_query(source),
        source_profile=_normalize_optional_query(source_profile),
        start_date=_normalize_optional_query(start_date),
        end_date=_normalize_optional_query(end_date),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="adjustment_factor_observations",
        filters={
            "instrument_id": normalized_id,
            "source": _normalize_optional_query(source),
            "source_profile": _normalize_optional_query(source_profile),
            "start_date": str(_normalize_optional_query(start_date) or "") or None,
            "end_date": str(_normalize_optional_query(end_date) or "") or None,
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/official-observations",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_official_corporate_action_observations(
    instrument_id: Optional[str] = Query(None),
    source: Optional[str] = Query("cninfo"),
    source_profile: Optional[str] = Query(None),
    action_type: Optional[str] = Query(None),
    quality_status: Optional[str] = Query(None),
    include_inactive: bool = Query(False),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query isolated official corporate-action evidence, not production factors."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    normalized_start = _normalize_optional_query(start_date)
    normalized_end = _normalize_optional_query(end_date)
    if normalized_start and normalized_end and normalized_end < normalized_start:
        raise HTTPException(
            status_code=400,
            detail="end_date must be greater than or equal to start_date",
        )
    page = await _ca_read_service().get_corporate_action_observations(
        instrument_id=normalized_id,
        source=_normalize_optional_query(source),
        source_profile=_normalize_optional_query(source_profile),
        action_type=_normalize_optional_query(action_type),
        quality_status=_normalize_optional_query(quality_status),
        include_inactive=bool(_query_default(include_inactive, False)),
        start_date=normalized_start,
        end_date=normalized_end,
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_observations",
        filters={
            "instrument_id": normalized_id,
            "source": _normalize_optional_query(source),
            "source_profile": _normalize_optional_query(source_profile),
            "action_type": _normalize_optional_query(action_type),
            "quality_status": _normalize_optional_query(quality_status),
            "include_inactive": bool(_query_default(include_inactive, False)),
            "start_date": str(normalized_start or "") or None,
            "end_date": str(normalized_end or "") or None,
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/official-coverage",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_official_corporate_action_coverage(
    instrument_id: Optional[str] = Query(None),
    source_profile: Optional[str] = Query(None),
    coverage_status: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query endpoint-level CNInfo history completeness states."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    page = await _ca_read_service().get_corporate_action_instrument_status_page(
        instrument_id=normalized_id,
        source_profile=_normalize_optional_query(source_profile),
        coverage_status=_normalize_optional_query(coverage_status),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_instrument_status",
        filters={
            "instrument_id": normalized_id,
            "source_profile": _normalize_optional_query(source_profile),
            "coverage_status": _normalize_optional_query(coverage_status),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/effective-date-evidence",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_effective_date_evidence(
    instrument_id: Optional[str] = Query(None),
    source_event_key: Optional[str] = Query(None),
    source_profile: Optional[str] = Query(None),
    evidence_source: Optional[str] = Query(None),
    resolution_status: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query candidate and resolved effective-date evidence without mutation."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    page = await _ca_read_service().get_corporate_action_effective_date_evidence(
        instrument_id=normalized_id,
        source_event_key=_normalize_optional_query(source_event_key),
        source_profile=_normalize_optional_query(source_profile),
        evidence_source=_normalize_optional_query(evidence_source),
        resolution_status=_normalize_optional_query(resolution_status),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_effective_date_evidence",
        filters={
            "instrument_id": normalized_id,
            "source_event_key": _normalize_optional_query(source_event_key),
            "source_profile": _normalize_optional_query(source_profile),
            "evidence_source": _normalize_optional_query(evidence_source),
            "resolution_status": _normalize_optional_query(resolution_status),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/resolution-states",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_resolution_states(
    instrument_id: Optional[str] = Query(None),
    source_event_key: Optional[str] = Query(None),
    resolution_state: Optional[str] = Query(None),
    is_terminal: Optional[bool] = Query(None),
    factor_blocking: Optional[bool] = Query(None),
    next_action: Optional[str] = Query(None),
    current_only: bool = Query(True),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query current event-level CNInfo resolution governance state."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    normalized_state = _normalize_optional_query(resolution_state)
    normalized_action = _normalize_optional_query(next_action)
    page = await _ca_read_service().get_corporate_action_resolution_states(
        instrument_id=normalized_id,
        source_event_key=_normalize_optional_query(source_event_key),
        resolution_state=normalized_state,
        is_terminal=is_terminal,
        factor_blocking=factor_blocking,
        next_action=normalized_action,
        current_only=bool(_query_default(current_only, True)),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_resolution_states",
        filters={
            "instrument_id": normalized_id,
            "source_event_key": _normalize_optional_query(source_event_key),
            "resolution_state": normalized_state,
            "is_terminal": is_terminal,
            "factor_blocking": factor_blocking,
            "next_action": normalized_action,
            "current_only": bool(_query_default(current_only, True)),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/document-artifacts",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_document_artifacts(
    announcement_id: Optional[str] = Query(None),
    content_hash: Optional[str] = Query(None),
    source_event_key: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query immutable official documents and page-level extraction lineage."""
    page = await _ca_read_service().get_corporate_action_document_bundle(
        announcement_id=_normalize_optional_query(announcement_id),
        content_hash=_normalize_optional_query(content_hash),
        source_event_key=_normalize_optional_query(source_event_key),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_document_artifacts",
        filters={
            "announcement_id": _normalize_optional_query(announcement_id),
            "content_hash": _normalize_optional_query(content_hash),
            "source_event_key": _normalize_optional_query(source_event_key),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/llm-analyses",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_llm_analyses(
    instrument_id: Optional[str] = Query(None),
    source_event_key: Optional[str] = Query(None),
    validation_status: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query candidate analyses and deterministic gate results without mutation."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    page = await _ca_read_service().get_corporate_action_llm_analyses(
        instrument_id=normalized_id,
        source_event_key=_normalize_optional_query(source_event_key),
        validation_status=_normalize_optional_query(validation_status),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_llm_analyses",
        filters={
            "instrument_id": normalized_id,
            "source_event_key": _normalize_optional_query(source_event_key),
            "validation_status": _normalize_optional_query(validation_status),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/resolution-review-queue",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_resolution_review_queue(
    instrument_id: Optional[str] = Query(None),
    validation_status: Optional[str] = Query(None),
    review_tier: Optional[str] = Query(None),
    failed_gate: Optional[str] = Query(None),
    gate_signature: Optional[str] = Query(None),
    source_profile: Optional[str] = Query(None),
    action_type: Optional[str] = Query(None),
    event_type: Optional[str] = Query(None),
    reviewed_state: Optional[str] = Query(None),
    include_machine_rework: bool = Query(False),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Return compact latest-analysis cards for evidence-bound review."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    normalized_tier = _normalize_optional_query(review_tier)
    include_machine = bool(_query_default(include_machine_rework, False)) or (
        normalized_tier == "machine_rework"
    )
    try:
        page = await _ca_read_service().get_corporate_action_review_queue(
            instrument_id=normalized_id,
            validation_status=_normalize_optional_query(validation_status),
            review_tier=normalized_tier,
            failed_gate=_normalize_optional_query(failed_gate),
            gate_signature=_normalize_optional_query(gate_signature),
            source_profile=_normalize_optional_query(source_profile),
            action_type=_normalize_optional_query(action_type),
            event_type=_normalize_optional_query(event_type),
            reviewed_state=_normalize_optional_query(reviewed_state),
            include_machine_rework=include_machine,
            limit=int(_query_default(limit, 100)),
            offset=int(_query_default(offset, 0)),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_resolution_review_queue",
        filters={
            "instrument_id": normalized_id,
            "validation_status": _normalize_optional_query(validation_status),
            "review_tier": normalized_tier,
            "failed_gate": _normalize_optional_query(failed_gate),
            "gate_signature": _normalize_optional_query(gate_signature),
            "source_profile": _normalize_optional_query(source_profile),
            "action_type": _normalize_optional_query(action_type),
            "event_type": _normalize_optional_query(event_type),
            "reviewed_state": _normalize_optional_query(reviewed_state),
            "include_machine_rework": include_machine,
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/resolution-reviews",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_resolution_reviews(
    source_event_key: Optional[str] = Query(None),
    decision: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query governed human or system review lineage without changing state."""
    page = await _ca_read_service().get_corporate_action_resolution_reviews(
        source_event_key=_normalize_optional_query(source_event_key),
        decision=_normalize_optional_query(decision),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_resolution_reviews",
        filters={
            "source_event_key": _normalize_optional_query(source_event_key),
            "decision": _normalize_optional_query(decision),
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/resolved-terms",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_corporate_action_resolved_terms(
    instrument_id: Optional[str] = Query(None),
    source_event_key: Optional[str] = Query(None),
    active_only: bool = Query(True),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query reviewed per-share economic overlays without changing raw CNInfo rows."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    page = await _ca_read_service().get_corporate_action_resolved_terms_page(
        instrument_id=normalized_id,
        source_event_key=_normalize_optional_query(source_event_key),
        active_only=bool(_query_default(active_only, True)),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="corporate_action_resolved_terms",
        filters={
            "instrument_id": normalized_id,
            "source_event_key": _normalize_optional_query(source_event_key),
            "active_only": bool(_query_default(active_only, True)),
        },
        items=page.pop("items"),
        **page,
    )


@router.post(
    "/corporate-actions/resolution-reviews",
    tags=["Corporate Actions"],
    dependencies=[Depends(require_scopes("review"))],
)
async def review_corporate_action_resolution(payload: Dict[str, Any] = Body(...)):
    """Explicitly review one validated candidate; never edits the raw CNInfo row."""
    try:
        return await _ca_review_target("review_cninfo_corporate_action_resolution")(dict(payload))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/corporate-actions/resolution-reviews/asymmetric-override",
    tags=["Corporate Actions"],
    dependencies=[Depends(require_scopes("review"))],
)
async def review_corporate_action_asymmetric_override(
    payload: Dict[str, Any] = Body(...),
):
    """Apply an explicit CNInfo asymmetric correction from persisted data."""
    try:
        return await _ca_review_target("review_cninfo_asymmetric_manual_override")(dict(payload))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/corporate-actions/resolution-reviews/batch",
    tags=["Corporate Actions"],
    dependencies=[Depends(require_scopes("review"))],
)
async def review_corporate_action_resolutions_batch(
    payload: Dict[str, Any] = Body(...),
):
    """Review up to 100 quick-review candidates with per-item results."""
    try:
        return await _ca_review_target("review_cninfo_corporate_action_resolutions_batch")(dict(payload))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get(
    "/corporate-actions/adjustment-factor-canonical",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_canonical_adjustment_factors(
    instrument_id: Optional[str] = Query(None),
    series_version: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query versioned canonical adjustment-factor rows."""
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id) else None
    )
    version = _resolve_adjustment_factor_series_version(series_version)
    page = await _ca_read_service().get_canonical_adjustment_factor_page(
        series_version=version,
        instrument_id=normalized_id,
        start_date=_normalize_optional_query(start_date),
        end_date=_normalize_optional_query(end_date),
        limit=int(_query_default(limit, 100)),
        offset=int(_query_default(offset, 0)),
    )
    return AdjustmentFactorPageResponse(
        dataset="adjustment_factors_canonical",
        filters={
            "instrument_id": normalized_id,
            "series_version": version,
            "start_date": str(_normalize_optional_query(start_date) or "") or None,
            "end_date": str(_normalize_optional_query(end_date) or "") or None,
        },
        items=page.pop("items"),
        **page,
    )


@router.get(
    "/corporate-actions/adjustment-factor-quality",
    response_model=AdjustmentFactorQualityResponse,
    tags=["Corporate Actions"],
)
async def get_adjustment_factor_quality(
    series_version: Optional[str] = Query(None),
):
    """Query canonical series quality and promotion eligibility."""
    version = _resolve_adjustment_factor_series_version(series_version)
    report = await _ca_read_service().get_adjustment_factor_series_quality(
        version
    )
    if report is None:
        raise HTTPException(status_code=404, detail="factor series status not found")
    return AdjustmentFactorQualityResponse(
        series_version=version,
        status=str(report.get("status") or "unknown"),
        promotion_eligible=bool(report.get("promotion_eligible")),
        report=report,
    )


@router.get(
    "/corporate-actions/adjustment-factor-decisions",
    response_model=AdjustmentFactorPageResponse,
    tags=["Corporate Actions"],
)
async def get_adjustment_factor_decisions(
    series_version: Optional[str] = Query(None),
    instrument_id: Optional[str] = Query(None),
    confidence: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Query normalized canonical source-selection decisions."""

    version = _resolve_adjustment_factor_series_version(series_version)
    normalized_id = (
        convert_to_database_format(str(instrument_id).strip())
        if _normalize_optional_query(instrument_id)
        else None
    )
    page = await _ca_read_service().get_adjustment_factor_decision_page(
        series_version=version,
        instrument_id=normalized_id,
        confidence=_normalize_optional_query(confidence),
        limit=limit,
        offset=offset,
    )
    return AdjustmentFactorPageResponse(
        dataset="adjustment_factor_decisions",
        filters={
            "series_version": version,
            "instrument_id": normalized_id,
            "confidence": _normalize_optional_query(confidence),
        },
        items=page.pop("items"),
        **page,
    )
