"""Instrument lookup and HKEX master review API routes."""

from datetime import date
from fastapi import APIRouter, Depends, HTTPException, Query
from typing import List, Optional
from ..data_query_contract import DataQueryRoute
from ..security import require_scopes
from ..schemas import (
    HKEXManualReviewListResponse,
    HKEXManualReviewRequest,
    HKEXManualReviewResponse,
    HKEXReviewRequiredResponse,
    InstrumentResponse,
)
from .common import _research_service_target, get_data_manager

router = APIRouter(route_class=DataQueryRoute)

@router.get("/instruments", response_model=List[InstrumentResponse], tags=["Instruments"])
async def get_instruments(
    exchange: Optional[str] = Query(None, description="交易所代码"),
    type: Optional[str] = Query(None, description="品种类型"),
    industry: Optional[str] = Query(None, description="行业"),
    sector: Optional[str] = Query(None, description="板块"),
    market: Optional[str] = Query(None, description="市场"),
    status: Optional[str] = Query(None, description="状态"),
    is_active: Optional[bool] = Query(None, description="是否活跃"),
    is_st: Optional[bool] = Query(None, description="是否ST股"),
    trading_status: Optional[int] = Query(None, description="交易状态码"),
    listed_after: Optional[date] = Query(None, description="上市日期晚于"),
    listed_before: Optional[date] = Query(None, description="上市日期早于"),
    delisted_after: Optional[date] = Query(None, description="退市日期晚于 (REQ-01.1)"),
    delisted_before: Optional[date] = Query(None, description="退市日期早于 (REQ-01.1)"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=1000),
    offset: int = Query(0, description="偏移量"),
    sort_by: str = Query("symbol", description="排序字段"),
    sort_order: str = Query("asc", description="排序方向")
):
    """获取交易品种列表"""
    try:
        instruments = await get_data_manager().db_ops.get_instruments_with_filters(
            exchange=exchange,
            instrument_type=type,
            industry=industry,
            sector=sector,
            market=market,
            status=status,
            is_active=is_active,
            is_st=is_st,
            trading_status=trading_status,
            listed_after=listed_after,
            listed_before=listed_before,
            delisted_after=delisted_after,
            delisted_before=delisted_before,
            limit=limit,
            offset=offset,
            sort_by=sort_by,
            sort_order=sort_order
        )

        return [InstrumentResponse(**inst) for inst in instruments]

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get instruments: {str(e)}")


@router.get("/instruments/symbol/{symbol}", response_model=InstrumentResponse, tags=["Instruments"])
async def get_instrument_by_symbol(symbol: str):
    """根据交易代码获取交易品种信息"""
    try:
        instrument = await get_data_manager().db_ops.get_instrument_by_symbol(symbol)
        if not instrument:
            raise HTTPException(status_code=404, detail="Instrument not found")

        return InstrumentResponse(**instrument)

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get instrument: {str(e)}")


@router.get(
    "/instruments/hkex/master/review-required",
    response_model=HKEXReviewRequiredResponse,
    tags=["Instruments"],
)
async def get_hkex_master_review_required(
    limit: int = Query(20, description="返回待复核样本数量", ge=1, le=100),
):
    """Run an audit-only HKEX master sync and return review-required samples."""
    try:
        result = await _research_service_target("hkex_master_service", "sync_hkex_instrument_master")(mode="audit_only")
        hkex = (result.get("exchanges") or {}).get("HKEX", {})
        samples = hkex.get("review_required_samples", [])[:limit]
        return HKEXReviewRequiredResponse(
            status=result.get("status", "unknown"),
            mode=result.get("mode", "audit_only"),
            review_required=int((result.get("summary") or {}).get("review_required", 0) or 0),
            samples=samples,
            warnings=result.get("warnings", []),
            errors=result.get("errors", []),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get HKEX review-required samples: {str(e)}",
        )


@router.get(
    "/instruments/hkex/master/manual-review",
    response_model=HKEXManualReviewListResponse,
    tags=["Instruments"],
)
async def list_hkex_manual_review_evidence(
    limit: int = Query(100, description="返回最近人工复核记录数量", ge=1, le=1000),
):
    """List stored HKEX manual lifecycle review evidence."""
    try:
        payload = await _research_service_target("hkex_master_service", "get_hkex_manual_review_evidence")(limit=limit)
        return HKEXManualReviewListResponse(**payload)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list HKEX manual review evidence: {str(e)}",
        )


@router.post(
    "/instruments/hkex/master/manual-review",
    response_model=HKEXManualReviewResponse,
    tags=["Instruments"],
    dependencies=[Depends(require_scopes("review"))],
)
async def append_hkex_manual_review_evidence(request: HKEXManualReviewRequest):
    """Append one HKEX manual lifecycle review conclusion."""
    try:
        payload = await _research_service_target("hkex_master_service", "append_hkex_manual_review_evidence")(
            instrument_id=request.instrument_id,
            action=request.action,
            effective_date=request.effective_date,
            reason=request.reason,
            evidence_url=request.evidence_url,
            reviewed_by=request.reviewed_by,
        )
        if request.run_audit_after:
            payload["audit"] = await _research_service_target("hkex_master_service", "sync_hkex_instrument_master")(mode="audit_only")
        return HKEXManualReviewResponse(**payload)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to append HKEX manual review evidence: {str(e)}",
        )


@router.get("/instruments/{instrument_id}", response_model=InstrumentResponse, tags=["Instruments"])
async def get_instrument_by_id(instrument_id: str):
    """根据ID获取交易品种信息"""
    try:
        instrument = await get_data_manager().db_ops.get_instrument_by_id(instrument_id)
        if not instrument:
            raise HTTPException(status_code=404, detail="Instrument not found")

        return InstrumentResponse(**instrument)

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get instrument: {str(e)}")
