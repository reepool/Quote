"""
API routes for the quote system.
Defines all REST API endpoints with comprehensive features.
"""

import inspect
from typing import List, Optional, Dict, Any, Callable
from datetime import datetime, date, timedelta
from fastapi import APIRouter, HTTPException, Query, Depends, BackgroundTasks, Body
from fastapi.params import Param
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
import pandas as pd
import io

from data_manager import DataManager, data_manager
from database.connection import db_workload_context
from utils.code_utils import convert_to_database_format
from utils.validation import QueryValidator, DataValidator
from utils.date_utils import DateUtils, get_shanghai_time
from .models import *
from .data_query_contract import DataQueryRoute, invalid_query
from .route_profiles import (BUSINESS_PROFILE_CANDIDATE_POLICY, BUSINESS_PROFILE_HISTORY_POLICY, COMMODITY_EXPOSURES_CANDIDATE_POLICY, with_route_policy)
from research.backtest_data.catalog import load_default_catalog
from research.backtest_data.quote_store import BacktestQuoteStore
from research.backtest_data.financial_store import FinancialVintageStore
from research.financial_pit_panel import FinancialPitPanelStore
from research.quote_read_semantics import (
    preserve_raw_quote_fields, project_quote_frame,
    quote_units, eod_timing, batch_identity_kind,
)
from utils import config_manager

router = APIRouter(route_class=DataQueryRoute)

async def _run_data_task_workload(func: Callable, *args, **kwargs):
    """Run API-triggered data-production work on the task DB workload."""
    async with db_workload_context("task"):
        result = func(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result

def _query_default(value, default=None):
    """Normalize FastAPI Param defaults when route functions are unit-called."""
    return default if isinstance(value, Param) else value

def _normalize_optional_query(value, default=None):
    if isinstance(value, Param):
        return default
    return value

def _backtest_quotes_store() -> BacktestQuoteStore:
    from runtime.bootstrap import get_app_runtime
    db = getattr(getattr(data_manager, "db_ops", None), "db", None)
    db_path = getattr(db, "db_path", None) or config_manager.get_database_path("quotes")
    return get_app_runtime().get_backtest_quote_store(db_path)

def _backtest_financial_store() -> FinancialVintageStore:
    from runtime.bootstrap import get_app_runtime
    research_config = config_manager.get_research_config()
    return get_app_runtime().get_backtest_financial_store(
        research_config.storage.financials_db_path
    )

@router.get("/backtest-data/capabilities", tags=["Backtest Data"])
async def get_backtest_data_capabilities(
    market: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    strict_pit: bool = Query(True),
):
    """Return catalog route decisions and scoped local readiness."""
    try:
        catalog = load_default_catalog()
        quote_store = _backtest_quotes_store()
        financial_store = _backtest_financial_store()
        return {
            "catalog_version": catalog.catalog_version,
            "scope": {
                "market": market,
                "start_date": start_date.isoformat() if start_date else None,
                "end_date": end_date.isoformat() if end_date else None,
                "strict_pit": strict_pit,
            },
            "resources": [item.as_dict() for item in catalog.resources],
            "readiness": {
                "quotes": quote_store.readiness(),
                "financials": financial_store.readiness(),
            },
            "discovery": {
                "industry_membership_as_of": "/api/v1/research/company/{instrument_id}/industry/as-of",
                "industry_returns": "/api/v1/research/industry/index-analysis",
                "industry_temporal_contract": "effective_date_only",
            },
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read backtest capabilities: {exc}")


@router.get("/indices/{instrument_id}/constituents", tags=["Backtest Data"])
async def get_backtest_index_constituents(
    instrument_id: str,
    as_of_date: date = Query(...),
    known_at: Optional[str] = Query(None),
    strict: bool = Query(True),
    limit: int = Query(1000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
):
    try:
        return _backtest_quotes_store().list_index_constituents(
            instrument_id,
            as_of_date=as_of_date.isoformat(),
            known_at=known_at,
            strict=strict,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read index constituents: {exc}")


@router.get("/instruments/{instrument_id}/market-state", tags=["Backtest Data"])
async def get_backtest_market_state(
    instrument_id: str,
    effective_date: date = Query(...),
    known_at: str = Query(...),
    strict: bool = Query(True),
):
    try:
        return _backtest_quotes_store().resolve_security_state(
            instrument_id,
            effective_date=effective_date.isoformat(),
            known_at=known_at,
            strict=strict,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read market state: {exc}")


@router.get("/instruments/{instrument_id}/price-limits", tags=["Backtest Data"])
async def get_backtest_price_limits(
    instrument_id: str,
    trade_date: date = Query(...),
    known_at: str = Query(...),
    strict: bool = Query(True),
):
    try:
        return _backtest_quotes_store().resolve_price_limit(
            instrument_id,
            trade_date=trade_date.isoformat(),
            known_at=known_at,
            strict=strict,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read price limits: {exc}")


@router.get("/research/company/{instrument_id}/financial-facts/as-of", tags=["Backtest Data"])
async def get_financial_facts_as_of(
    instrument_id: str,
    known_at: str = Query(...),
    report_period: Optional[date] = Query(None),
    fact_name: Optional[str] = Query(None),
    period_semantic: Optional[str] = Query(None),
    strict: bool = Query(True),
    availability_policy: str = Query("strict"),
    limit: int = Query(1000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
):
    try:
        return _backtest_financial_store().resolve_facts(
            instrument_id,
            known_at=known_at,
            report_period=report_period.isoformat() if report_period else None,
            fact_name=fact_name,
            period_semantic=period_semantic,
            strict=strict,
            availability_policy=availability_policy,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read financial facts: {exc}")


def _pit_panel_store() -> FinancialPitPanelStore:
    """Build the PIT panel store (API entry forwards only; module owns writes)."""
    research_config = config_manager.get_research_config()
    quotes_db_path = config_manager.get_database_path("quotes")
    store = FinancialPitPanelStore(
        research_config.storage.financials_db_path,
        quotes_db_path=quotes_db_path,
        valuation_db_path=getattr(
            research_config.storage, "valuation_db_path", None
        ),
    )
    store.initialize()
    return store


@router.get("/research/financials/pit/cross-section", response_model=FinancialPitCrossSectionResponse, response_model_exclude_unset=True, tags=["Research Financials PIT"])
async def get_financial_pit_cross_section(
    as_of: str = Query(..., description="时点，YYYYMMDD 或 YYYY-MM-DD"),
    report_period: Optional[str] = Query(None, description="报告期过滤，YYYYMMDD"),
    exchange: Optional[str] = Query(None, description="SSE/SZSE/BSE，逗号分隔"),
    fields: Optional[str] = Query(None, description="字段投影，逗号分隔"),
    limit: int = Query(1000, ge=1, le=2000),
    offset: int = Query(0, ge=0),
    available_at_quality: Optional[str] = Query(None, description="exact,exact_event,statutory_deadline,delayed_estimate白名单"),
    exclude_unverified: bool = Query(False),
    exclude_discrepancy: bool = Query(False),
):
    """时点横截面：每票截至 as_of 最新可知报告期（服务端装配，无未来函数）。

    恒为 strict 更正防护（实测影响面低于阈值，未提供宽松模式）；
    is_delisted 为预留字段（本期恒 false，无数据承诺）。
    """
    try:
        field_list = (
            [item.strip() for item in fields.split(",") if item.strip()]
            if fields
            else None
        )
        return _pit_panel_store().query_cross_section(
            as_of,
            report_period=report_period,
            exchanges=exchange,
            fields=field_list,
            limit=limit,
            offset=offset,
            available_at_quality=_query_default(available_at_quality),
            exclude_unverified=_query_default(exclude_unverified, False),
            exclude_discrepancy=_query_default(exclude_discrepancy, False),
        )
    except ValueError as exc:
        if "available_at_quality" in str(exc):
            raise invalid_query("available_at_quality", str(exc)) from exc
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read PIT cross-section: {exc}")


@router.get("/research/financials/pit/panel", tags=["Research Financials PIT"])
async def get_financial_pit_panel(
    report_period: Optional[str] = Query(None, description="报告期，YYYYMMDD"),
    instrument_id: Optional[str] = Query(None),
    available_at_lte: Optional[str] = Query(None, description="YYYYMMDD"),
    limit: int = Query(2000, ge=1, le=2000),
    offset: int = Query(0, ge=0),
):
    """面板原始行分页访问，供客户端整缓存后离线装配（双源拼接依赖此端点）。"""
    try:
        return _pit_panel_store().query_panel(
            report_period=report_period,
            instrument_id=instrument_id,
            available_at_lte=available_at_lte,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read PIT panel: {exc}")


@router.get("/research/financials/pit/coverage", tags=["Research Financials PIT"])
async def get_financial_pit_coverage(
    report_period: Optional[str] = Query(None, description="YYYYMMDD；缺省逐期汇总"),
):
    """覆盖自检：实际/应有（生命周期推导）/缺口 + 质量分布 + 完整期标记。"""
    try:
        return _pit_panel_store().coverage(
            report_period=report_period,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read PIT coverage: {exc}")


@router.get("/research/financials/pit/changes", tags=["Research Financials PIT"])
async def get_financial_pit_changes(
    cursor: Optional[int] = Query(None, description="data_change_log.sequence_id 游标"),
    limit: int = Query(2000, ge=1, le=5000),
):
    """追加型变更流：sequence_id 单调游标，重放幂等。"""
    try:
        return _pit_panel_store().changes(cursor=cursor, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read PIT changes: {exc}")


@router.get("/research/industries/as-of", tags=["Research Financials PIT"])
async def get_industries_as_of(
    as_of: str = Query(..., description="时点，YYYYMMDD 或 YYYY-MM-DD"),
    taxonomy_system: Optional[str] = Query(None),
    exchange: Optional[str] = Query(None),
    limit: int = Query(2000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
):
    """批量时点行业归属：每票 as_of 当日生效分类；当日无生效分类不返回。"""
    try:
        as_of_iso = as_of if "-" in as_of else f"{as_of[:4]}-{as_of[4:6]}-{as_of[6:8]}"
        result = await _research_service_target("financial_read_service", "get_research_industry_memberships_as_of")(
            as_of_iso,
            taxonomy_system=taxonomy_system,
            exchange=exchange,
            limit=limit,
            offset=offset,
        )
        return result
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read industries as-of: {exc}")


@router.get("/corporate-actions/canonical", tags=["Backtest Data"])
async def list_canonical_corporate_actions(
    instrument_id: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    action_type: Optional[str] = Query(None),
    ready_only: bool = Query(False),
    known_at: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    cursor: Optional[str] = Query(None),
):
    try:
        store = _backtest_quotes_store()
        result = store.list_canonical_actions(
            instrument_id=instrument_id,
            start_date=start_date.isoformat() if start_date else None,
            end_date=end_date.isoformat() if end_date else None,
            action_type=action_type,
            ready_only=ready_only,
            known_at=known_at,
            change_cursor=cursor,
            limit=limit,
            offset=offset,
        )
        if cursor:
            result["changes"] = store.read_changes(cursor=cursor, limit=limit)
        return result
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read canonical corporate actions: {exc}")


# Health Check
@router.get("/health", response_model=SystemStatusResponse, tags=["System"])
async def health_check():
    """系统健康检查"""
    try:
        # 复用 /system/status 的逻辑，确保返回的数据结构与 SystemStatusResponse 模型匹配
        status_data = await data_manager.get_system_status()
        if not status_data:
            raise HTTPException(status_code=503, detail="System status is unavailable.")
        
        return SystemStatusResponse(**status_data)

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"health check failed: {str(e)}")


# System Status
@router.get("/system/status", response_model=SystemStatusResponse, tags=["System"])
async def get_system_status():
    """获取系统状态"""
    try:
        return await data_manager.get_system_status()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get system status: {str(e)}")


@router.get("/system/worker-runs", tags=["System"])
async def get_worker_runs():
    """获取当前在 worker 事件循环上运行的调度任务详情（run_id、阶段、进度、耗时）。"""
    try:
        from scheduler.scheduler import task_scheduler

        return {
            "runs": task_scheduler.get_worker_run_snapshots(),
            "generated_at": datetime.now().isoformat(),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get worker runs: {str(e)}")


# Instrument Management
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
        instruments = await data_manager.db_ops.get_instruments_with_filters(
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


@router.get("/instruments/{instrument_id}", response_model=InstrumentResponse, tags=["Instruments"])
async def get_instrument_by_id(instrument_id: str):
    """根据ID获取交易品种信息"""
    try:
        instrument = await data_manager.db_ops.get_instrument_by_id(instrument_id)
        if not instrument:
            raise HTTPException(status_code=404, detail="Instrument not found")

        return InstrumentResponse(**instrument)

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get instrument: {str(e)}")


@router.get("/instruments/symbol/{symbol}", response_model=InstrumentResponse, tags=["Instruments"])
async def get_instrument_by_symbol(symbol: str):
    """根据交易代码获取交易品种信息"""
    try:
        instrument = await data_manager.db_ops.get_instrument_by_symbol(symbol)
        if not instrument:
            raise HTTPException(status_code=404, detail="Instrument not found")

        return InstrumentResponse(**instrument)

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get instrument: {str(e)}")


def _ca_read_service():
    from corporate_actions import CorporateActionReadService
    if isinstance(data_manager, DataManager) and hasattr(type(data_manager), "corporate_action_read_service"):
        return data_manager.corporate_action_read_service
    return CorporateActionReadService(getattr(data_manager, "db_ops", None))

def _ca_review_target(method_name: str):
    inst = getattr(data_manager, "__dict__", {})
    if isinstance(data_manager, DataManager) and hasattr(type(data_manager), "corporate_action_review_service") and method_name not in inst:
        return getattr(data_manager.corporate_action_review_service, method_name)
    return getattr(data_manager, method_name)
def _research_service_target(service_prop: str, method_name: str):
    inst = getattr(data_manager, "__dict__", {})
    if isinstance(data_manager, DataManager) and hasattr(type(data_manager), service_prop) and method_name not in inst:
        return getattr(getattr(data_manager, service_prop), method_name)
    return getattr(data_manager, method_name)

def _resolve_adjustment_factor_series_version(requested: Optional[str]) -> str:
    """Resolve the active canonical version and fail on invalid activation."""
    explicit = _normalize_optional_query(requested)
    if explicit:
        return str(explicit)
    if isinstance(data_manager, DataManager) and hasattr(type(data_manager), "corporate_action_read_service") and "_effective_adjustment_factor_governance" not in getattr(data_manager, "__dict__", {}):
        governance, activation = _ca_read_service().effective_adjustment_factor_governance()
    else:
        governance, activation = data_manager._effective_adjustment_factor_governance()
    if activation.get("error"):
        raise HTTPException(status_code=503, detail="canonical factor activation is invalid: " + str(activation["error"]))
    return str(governance.get("canonical_series_version") or "a_share_cninfo_primary_v1")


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


# Research Data
@router.get(
    "/research/company/{instrument_id}/overview",
    response_model=ResearchCompanyOverviewResponse,
    tags=["Research"],
)
async def get_research_company_overview(
    instrument_id: str,
    include_profile_snapshot: bool = Query(False, description="是否包含公司档案详情"),
    include_industry_snapshot: bool = Query(False, description="是否包含行业归属详情"),
    include_financial_snapshot: bool = Query(False, description="是否包含财务摘要详情"),
):
    """获取研究域公司概览。"""
    try:
        overview = await _research_service_target("company_and_analytics_read_service", "get_research_company_overview")(
            instrument_id,
            include_profile_snapshot=include_profile_snapshot,
            include_industry_snapshot=include_industry_snapshot,
            include_financial_snapshot=include_financial_snapshot,
        )
        if not overview:
            raise HTTPException(status_code=404, detail="Research company overview not found")

        return ResearchCompanyOverviewResponse(**overview)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company overview: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/industry",
    response_model=ResearchIndustryMembershipResponse,
    tags=["Research"],
)
async def get_research_company_industry(
    instrument_id: str,
    include_snapshot: bool = Query(True, description="是否包含标准化归属详情"),
):
    """获取研究域行业归属快照。"""
    try:
        industry = await _research_service_target("industry_read_service", "get_research_industry")(
            instrument_id,
            include_snapshot=include_snapshot,
        )
        if not industry:
            raise HTTPException(status_code=404, detail="Research industry snapshot not found")

        return ResearchIndustryMembershipResponse(**industry)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research industry snapshot: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/industry/as-of",
    response_model=ResearchIndustryMembershipAsOfResponse,
    tags=["Research"],
)
async def get_research_company_industry_as_of(
    instrument_id: str,
    as_of_date: date = Query(..., description="查询时点 (YYYY-MM-DD), 返回当日生效的行业归属"),
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识 (可选过滤)"),
    include_snapshot: bool = Query(True, description="是否包含官方分类详情"),
):
    """时点化行业归属 (REQ-07.2)。

    基于官方分类变更留痕, 返回 as_of_date 当日生效的行业归属及其 effective_date/expiry_date 区间。
    该日之前无已知分类时返回 404。此端点不影响既有 /research/company/{id}/industry 当前态查询。
    """
    try:
        industry = await _research_service_target("industry_read_service", "get_research_industry_as_of")(
            instrument_id,
            as_of_date.isoformat(),
            taxonomy_system=taxonomy_system,
            include_snapshot=include_snapshot,
        )
        if not industry:
            raise HTTPException(
                status_code=404,
                detail="No industry classification known as of the given date",
            )
        return ResearchIndustryMembershipAsOfResponse(**industry)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research industry as-of snapshot: {str(e)}",
        )


@router.get(
    "/research/risk-free-rate/series",
    response_model=RiskFreeRateSeriesListResponse,
    tags=["Research"],
)
async def list_research_risk_free_rate_series():
    """列出无风险利率序列定义 (REQ-13)。"""
    try:
        series = await _research_service_target("industry_read_service", "list_research_risk_free_rate_series")()
        return RiskFreeRateSeriesListResponse(total=len(series), series=series)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list risk-free-rate series: {str(e)}",
        )


@router.get(
    "/research/risk-free-rate",
    response_model=RiskFreeRateResponse,
    tags=["Research"],
)
async def get_research_risk_free_rate(
    series_id: str = Query(..., description="序列标识, 如 china_treasury_10y"),
    start_date: Optional[date] = Query(None, description="起始日期 (含)"),
    end_date: Optional[date] = Query(None, description="结束日期 (含)"),
    order: str = Query("desc", pattern="^(asc|desc)$"),
    limit: int = Query(100, ge=1, le=2000),
    offset: int = Query(0, ge=0),
):
    """按日期过滤后分页，默认返回最新100条。抓取时间未知的历史明确标记。"""
    try:
        payload = await _research_service_target("industry_read_service", "get_research_risk_free_rate")(
            series_id,
            start_date=start_date.isoformat() if isinstance(start_date, date) else None,
            end_date=end_date.isoformat() if isinstance(end_date, date) else None,
            order=_query_default(order, "desc"), limit=_query_default(limit, 100), offset=_query_default(offset, 0),
        )
        return RiskFreeRateResponse(**payload)
    except ValueError as e:
        raise invalid_query("start_date/end_date", str(e)) from e
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get risk-free-rate series: {str(e)}",
        )


@router.get(
    "/research/industry/standard-readiness",
    response_model=ResearchIndustryStandardReadinessResponse,
    tags=["Research"],
)
async def get_research_industry_standard_readiness(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
):
    """读取 strict Shenwan 标准层与相对估值 rollout readiness。"""
    try:
        payload = await _research_service_target("industry_read_service", "get_research_industry_standard_readiness")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
        )
        return ResearchIndustryStandardReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research industry standard readiness: {str(e)}",
        )


@router.get(
    "/research/industry/taxonomy",
    response_model=ResearchIndustryTaxonomyResponse,
    tags=["Research"],
)
async def list_research_industry_taxonomy(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    industry_level: Optional[int] = Query(None, description="行业层级", ge=1, le=3),
    parent_code: Optional[str] = Query(None, description="父级行业编码"),
    industry_code: Optional[str] = Query(None, description="行业编码"),
    sw_index_code: Optional[str] = Query(None, description="申万指数代码"),
    active_only: bool = Query(True, description="是否只返回有效节点"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=1000),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """读取研究域标准行业 taxonomy。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_industry_taxonomy")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            industry_level=industry_level,
            parent_code=parent_code,
            industry_code=industry_code,
            sw_index_code=sw_index_code,
            active_only=active_only,
            limit=limit,
            offset=offset,
        )
        return ResearchIndustryTaxonomyResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list research industry taxonomy: {str(e)}",
        )


@router.get(
    "/research/industry/component-sets",
    response_model=ResearchIndustryComponentSetsResponse,
    tags=["Research"],
)
async def list_research_industry_component_sets(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    industry_code: Optional[str] = Query(None, description="行业编码"),
    sw_index_code: Optional[str] = Query(None, description="申万指数代码"),
    max_age_days: Optional[int] = Query(None, description="最大缓存年龄（天）", ge=0),
    include_symbols: bool = Query(True, description="是否包含成分股票列表"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=1000),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """读取研究域标准行业成分集缓存。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_industry_component_sets")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            industry_code=industry_code,
            sw_index_code=sw_index_code,
            max_age_days=max_age_days,
            include_symbols=include_symbols,
            limit=limit,
            offset=offset,
        )
        return ResearchIndustryComponentSetsResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list research industry component sets: {str(e)}",
        )


@router.get(
    "/research/industry/index-analysis",
    response_model=ResearchIndustryIndexAnalysisResponse,
    tags=["Research"],
)
async def list_research_industry_index_analysis(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    sw_index_code: Optional[str] = Query(None, description="申万指数代码"),
    index_type: Optional[str] = Query(None, description="指数分类"),
    trade_date: Optional[date] = Query(None, description="交易日期"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    include_payload: bool = Query(True, description="是否包含原始载荷"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=1000),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """读取申万行业指数分析日度数据。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_industry_index_analysis")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            sw_index_code=sw_index_code,
            index_type=index_type,
            trade_date=trade_date.isoformat() if trade_date else None,
            start_date=start_date.isoformat() if start_date else None,
            end_date=end_date.isoformat() if end_date else None,
            include_payload=include_payload,
            limit=limit,
            offset=offset,
        )
        return ResearchIndustryIndexAnalysisResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list research industry index analysis: {str(e)}",
        )


@router.get(
    "/research/industry/index-analysis/{sw_index_code}/latest",
    response_model=ResearchIndustryIndexAnalysisItemResponse,
    tags=["Research"],
)
async def get_research_industry_index_analysis_latest(
    sw_index_code: str,
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    include_payload: bool = Query(True, description="是否包含原始载荷"),
):
    """读取单个申万指数代码的最新行业指数分析数据。"""
    try:
        payload = await _research_service_target("industry_read_service", "get_research_industry_index_analysis_latest")(
            sw_index_code,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            include_payload=include_payload,
        )
        if not payload:
            raise HTTPException(
                status_code=404,
                detail="Research industry index analysis not found",
            )
        return ResearchIndustryIndexAnalysisItemResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research industry index analysis: {str(e)}",
        )


@router.get(
    "/research/industry/taxonomy/{industry_code}/index-analysis/latest",
    response_model=ResearchIndustryIndexAnalysisBenchmarkResponse,
    tags=["Research"],
)
async def get_research_industry_index_analysis_latest_by_taxonomy(
    industry_code: str,
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    include_payload: bool = Query(True, description="是否包含原始载荷"),
):
    """通过 taxonomy 节点显式 index alias 读取最新申万指数分析 benchmark。"""
    try:
        payload = await _research_service_target("industry_read_service", "get_research_industry_index_analysis_latest_by_taxonomy")(
            industry_code,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            include_payload=include_payload,
        )
        if not payload:
            raise HTTPException(
                status_code=404,
                detail="Research industry taxonomy node not found",
            )
        return ResearchIndustryIndexAnalysisBenchmarkResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=(
                "Failed to get research industry index analysis benchmark: "
                f"{str(e)}"
            ),
        )


@router.get(
    "/research/industry/official-mappings",
    response_model=ResearchOfficialIndustryCodeMappingsResponse,
    tags=["Research"],
)
async def list_research_official_industry_mappings(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    mapping_status: Optional[str] = Query(None, description="映射状态过滤"),
    source: Optional[str] = Query(None, description="来源过滤"),
    source_mode: Optional[str] = Query(None, description="来源模式过滤"),
    max_age_days: Optional[int] = Query(None, description="最大缓存年龄（天）", ge=0),
    include_mapping: bool = Query(True, description="是否包含映射详情载荷"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=500),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """列出 official Shenwan six-digit code 映射缓存。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_official_industry_code_mappings")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            mapping_status=mapping_status,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
        )
        return ResearchOfficialIndustryCodeMappingsResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list official industry code mappings: {str(e)}",
        )


@router.get(
    "/research/industry/official-mappings/{official_industry_code}",
    response_model=ResearchOfficialIndustryCodeMappingResponse,
    tags=["Research"],
)
async def get_research_official_industry_mapping(
    official_industry_code: str,
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    include_mapping: bool = Query(True, description="是否包含映射详情载荷"),
):
    """读取单条 official Shenwan six-digit code 映射缓存。"""
    try:
        mapping = await _research_service_target("industry_read_service", "get_research_official_industry_code_mapping")(
            official_industry_code,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            include_mapping=include_mapping,
        )
        if not mapping:
            raise HTTPException(status_code=404, detail="Official industry code mapping not found")
        return ResearchOfficialIndustryCodeMappingResponse(**mapping)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get official industry code mapping: {str(e)}",
        )


@router.get(
    "/research/industry/official-mapping-backlog",
    response_model=ResearchOfficialIndustryCodeBacklogResponse,
    tags=["Research"],
)
async def list_research_official_industry_mapping_backlog(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    source: Optional[str] = Query(None, description="来源过滤"),
    source_mode: Optional[str] = Query(None, description="来源模式过滤"),
    max_age_days: Optional[int] = Query(None, description="最大缓存年龄（天）", ge=0),
    include_mapping: bool = Query(True, description="是否包含映射详情载荷"),
    override_candidate_ready_only: bool = Query(
        False,
        description="是否仅返回值得优先人工核验的 override-ready backlog 行",
    ),
    limit: int = Query(100, description="返回数量限制", ge=1, le=500),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """列出 strict Shenwan 未映射 official code backlog。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_unmapped_official_industry_code_backlog")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
            override_candidate_ready_only=override_candidate_ready_only,
        )
        return ResearchOfficialIndustryCodeBacklogResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list official industry mapping backlog: {str(e)}",
        )


@router.get(
    "/research/industry/official-mapping-override-candidates",
    response_model=ResearchOfficialMappingOverrideCandidatesResponse,
    tags=["Research"],
)
async def list_research_official_mapping_override_candidates(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    source: Optional[str] = Query(None, description="来源过滤"),
    source_mode: Optional[str] = Query(None, description="来源模式过滤"),
    max_age_days: Optional[int] = Query(None, description="最大缓存年龄（天）", ge=0),
    include_mapping: bool = Query(True, description="是否包含映射详情载荷"),
    limit: int = Query(100, description="返回数量限制", ge=1, le=500),
    offset: int = Query(0, description="偏移量", ge=0),
):
    """导出已达到人工核验阈值的 official-code override 候选集合。"""
    try:
        payload = await _research_service_target("industry_read_service", "list_research_official_mapping_override_candidates")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
        )
        return ResearchOfficialMappingOverrideCandidatesResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to export official mapping override candidates: {str(e)}",
        )


@router.get(
    "/research/industry/official-mapping-override-review",
    response_model=ResearchOfficialMappingOverrideReviewResponse,
    tags=["Research"],
)
async def get_research_official_mapping_override_review(
    taxonomy_system: Optional[str] = Query(None, description="内部行业体系标识"),
    taxonomy_version: Optional[str] = Query(None, description="行业体系版本"),
    source: Optional[str] = Query(None, description="来源过滤"),
    source_mode: Optional[str] = Query(None, description="来源模式过滤"),
    max_age_days: Optional[int] = Query(None, description="最大缓存年龄（天）", ge=0),
    include_mapping: bool = Query(True, description="是否包含映射详情载荷"),
    attention_only: bool = Query(False, description="是否仅返回 attention 状态"),
    review_status: Optional[List[str]] = Query(
        None,
        description="按审阅状态过滤，可重复传参",
    ),
):
    """聚合 official override 的配置、候选与生效状态。"""
    try:
        payload = await _research_service_target("industry_read_service", "get_research_official_mapping_override_review")(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            include_mapping=include_mapping,
            attention_only=attention_only,
            review_status=review_status,
        )
        return ResearchOfficialMappingOverrideReviewResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to review official mapping overrides: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/profile",
    response_model=ResearchCompanyProfileResponse,
    tags=["Research"],
)
async def get_research_company_profile(
    instrument_id: str,
    include_snapshot: bool = Query(True, description="是否包含标准化快照详情"),
    as_of_date: Optional[date] = Query(None, description="股东本地数据可得日截止"),
):
    """获取研究域公司档案快照。"""
    try:
        target_date = _normalize_optional_query(as_of_date)
        profile = await _research_service_target("company_and_analytics_read_service", "get_research_company_profile")(
            instrument_id,
            include_snapshot=include_snapshot,
            as_of_date=(
                target_date.isoformat()
                if isinstance(target_date, date)
                else target_date
            ),
        )
        if not profile:
            raise HTTPException(status_code=404, detail="Research company profile not found")

        return ResearchCompanyProfileResponse(**profile)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company profile: {str(e)}",
        )


@router.get("/research/company/{instrument_id}/business-profile", response_model=ResearchCompanyBusinessProfileResponse, tags=["Research"])
@with_route_policy(BUSINESS_PROFILE_CANDIDATE_POLICY)
async def get_research_company_business_profile(
    instrument_id: str,
    as_of_date: Optional[date] = Query(None, description="估值日/数据可得日截止"),
    include_candidates: bool = Query(False, description="是否包含候选事实诊断"),
):
    """读取本地、时点化且可审计的公司业务画像。

    `status` 表示画像事实是否就绪；商品行情链接由
    `market_link_status` 单独表示，未链接不会隐藏已批准的画像事实。
    """
    try:
        include_candidates = bool(_query_default(include_candidates, False))
        target_date = _normalize_optional_query(as_of_date)
        payload = await _research_service_target("company_and_analytics_read_service", "get_research_company_business_profile")(
            instrument_id,
            as_of_date=(
                target_date.isoformat()
                if isinstance(target_date, date)
                else target_date
            ),
            include_candidates=include_candidates,
        )
        return ResearchCompanyBusinessProfileResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company business profile: {str(e)}",
        )


@router.get("/research/company/{instrument_id}/business-profile/history", response_model=ResearchCompanyBusinessProfileHistoryResponse, tags=["Research"])
@with_route_policy(BUSINESS_PROFILE_HISTORY_POLICY)
async def get_research_company_business_profile_history(
    instrument_id: str,
    limit: int = Query(5000, ge=1, le=10000),
):
    """读取本地公司业务画像全版本历史。"""
    try:
        payload = await _research_service_target("company_and_analytics_read_service", "get_research_company_business_profile_history")(
            instrument_id,
            limit=limit,
        )
        return ResearchCompanyBusinessProfileHistoryResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company business profile history: {str(e)}",
        )


@router.get("/research/company/{instrument_id}/commodity-exposures", response_model=ResearchCompanyCommodityExposureResponse, tags=["Research"])
@with_route_policy(COMMODITY_EXPOSURES_CANDIDATE_POLICY)
async def get_research_company_commodity_exposures(
    instrument_id: str,
    as_of_date: Optional[date] = Query(None, description="估值日/数据可得日截止"),
    include_candidates: bool = Query(False, description="是否包含候选暴露"),
):
    """读取公司商品暴露、可选行情链接、行业默认和 DCF 可执行映射。"""
    try:
        include_candidates = bool(_query_default(include_candidates, False))
        target_date = _normalize_optional_query(as_of_date)
        payload = await _research_service_target("company_and_analytics_read_service", "get_research_company_commodity_exposures")(
            instrument_id,
            as_of_date=(
                target_date.isoformat()
                if isinstance(target_date, date)
                else target_date
            ),
            include_candidates=include_candidates,
        )
        return ResearchCompanyCommodityExposureResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company commodity exposures: {str(e)}",
        )


@router.get(
    "/research/company-profiles/review-queue",
    response_model=ResearchBusinessProfileReviewQueueResponse,
    tags=["Research"],
)
async def get_research_business_profile_review_queue(
    instrument_id: Optional[str] = Query(None),
    record_type: Optional[str] = Query(None),
    limit: int = Query(200, ge=1, le=1000),
):
    """读取候选事实和分层异常，不触发同步、模型调用或审批。"""
    try:
        payload = await _research_service_target("company_and_analytics_read_service", "get_research_business_profile_review_queue")(
            instrument_id=_normalize_optional_query(instrument_id),
            record_type=_normalize_optional_query(record_type),
            limit=limit,
        )
        return ResearchBusinessProfileReviewQueueResponse(**payload)
    except (RuntimeError, ValueError) as e:
        raise HTTPException(
            status_code=503 if isinstance(e, RuntimeError) else 400,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get business profile review queue: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/financial-indicators",
    response_model=ResearchFinancialSummaryResponse,
    tags=["Research"],
)
async def get_research_financial_summary(
    instrument_id: str,
    include_snapshot: bool = Query(True, description="是否包含标准化摘要详情"),
):
    """获取研究域财务摘要快照。"""
    try:
        summary = await _research_service_target("financial_read_service", "get_research_financial_summary")(
            instrument_id,
            include_snapshot=include_snapshot,
        )
        if not summary:
            raise HTTPException(status_code=404, detail="Research financial summary not found")

        return ResearchFinancialSummaryResponse(**summary)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research financial summary: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/shareholders",
    response_model=ResearchShareholderSnapshotResponse,
    tags=["Research"],
)
async def get_research_shareholders(
    instrument_id: str,
    include_snapshot: bool = Query(True, description="是否包含股东摘要详情"),
):
    """获取研究域股东摘要快照。"""
    try:
        snapshot = await _research_service_target("financial_read_service", "get_research_shareholders")(
            instrument_id,
            include_snapshot=include_snapshot,
        )
        if not snapshot:
            raise HTTPException(status_code=404, detail="Research shareholder snapshot not found")

        return ResearchShareholderSnapshotResponse(**snapshot)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research shareholder snapshot: {str(e)}",
        )


@router.get(
    "/research/shareholders/readiness",
    response_model=ResearchShareholderReadinessResponse,
    tags=["Research"],
)
async def get_research_shareholder_readiness():
    """读取股东域 rollout readiness。"""
    try:
        payload = await _research_service_target("financial_read_service", "get_research_shareholder_readiness")()
        return ResearchShareholderReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research shareholder readiness: {str(e)}",
        )


@router.get(
    "/research/metadata/readiness",
    response_model=ResearchMetadataReadinessResponse,
    tags=["Research"],
)
async def get_research_metadata_readiness():
    """读取研究元数据 rollout readiness。"""
    try:
        payload = await _research_service_target("financial_read_service", "get_research_metadata_readiness")()
        return ResearchMetadataReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research metadata readiness: {str(e)}",
        )


@router.get(
    "/research/technical/readiness",
    response_model=ResearchTechnicalCacheReadinessResponse,
    tags=["Research"],
)
async def get_research_technical_cache_readiness():
    """读取技术指标最新快照缓存 rollout readiness。"""
    try:
        payload = await _research_service_target("financial_read_service", "get_research_technical_cache_readiness")()
        return ResearchTechnicalCacheReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research technical cache readiness: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/financial-statements",
    response_model=Union[ResearchFinancialProjectionResponse, ResearchFinancialStatementsResponse],
    response_model_exclude_unset=True,
    tags=["Research"],
)
async def get_research_financial_statements(
    instrument_id: str,
    include_statements: Optional[bool] = Query(None, description="full视图默认包含原始报表；summary不可开启"),
    view: str = Query("summary", pattern="^(summary|full)$", description="默认标量摘要；完整明细显式用full"),
    fields: Optional[str] = Query(None, description="规范化科目、indicators.<key>或ratios.<key>投影"),
    report_period: Optional[str] = Query(None, description="可选报告期过滤"),
    requested_canonical_facts: Optional[str] = Query(
        None,
        description="逗号分隔的 canonical 财务字段，仅用于 L1/L3 分层读取",
    ),
    profile: Optional[str] = Query(None, description="字段映射 profile，例如 nonbank/bank"),
    mapping_version: Optional[str] = Query(None, description="字段映射版本"),
    include_local_core: bool = Query(False, description="是否附加 L1 本地核心字段诊断"),
    include_industry_facts: bool = Query(False, description="是否附加 L1.5 行业专项字段诊断"),
    allow_remote_extension: bool = Query(
        False,
        description="是否显式允许 L3 东财远程扩展",
    ),
):
    """获取本地单期财务摘要，完整明细须显式选择full视图。"""
    try:
        from research.financial_read_projection import parse_financial_fields
        view = _query_default(view, "summary")
        fields = _query_default(fields)
        include_statements = _query_default(include_statements)
        try:
            selected = parse_financial_fields(fields)
        except ValueError as exc:
            raise invalid_query("fields", str(exc)) from exc
        if view not in {"summary", "full"}:
            raise invalid_query("view", "view must be summary or full")
        if include_statements is True and (view == "summary" or selected is not None):
            raise invalid_query("include_statements", "Raw statements conflict with summary or fields", "Use view=full without fields")
        include_statements = bool(include_statements) if include_statements is not None else view == "full" and selected is None
        report_period = report_period if isinstance(report_period, str) else None
        requested_canonical_facts = (
            requested_canonical_facts
            if isinstance(requested_canonical_facts, str)
            else None
        )
        profile = profile if isinstance(profile, str) else None
        mapping_version = mapping_version if isinstance(mapping_version, str) else None
        include_local_core = include_local_core if isinstance(include_local_core, bool) else False
        include_industry_facts = (
            include_industry_facts
            if isinstance(include_industry_facts, bool)
            else False
        )
        allow_remote_extension = (
            allow_remote_extension
            if isinstance(allow_remote_extension, bool)
            else False
        )
        requested = (
            [
                item.strip()
                for item in requested_canonical_facts.split(",")
                if item.strip()
            ]
            if requested_canonical_facts
            else None
        )
        manager_kwargs = {"include_statements": include_statements, "view": view}
        if selected is not None:
            manager_kwargs["fields"] = selected
        if report_period:
            manager_kwargs["report_period"] = report_period
        if requested is not None:
            manager_kwargs["requested_canonical_facts"] = requested
        if profile:
            manager_kwargs["profile"] = profile
        if mapping_version:
            manager_kwargs["mapping_version"] = mapping_version
        if include_local_core:
            manager_kwargs["include_local_core"] = include_local_core
        if include_industry_facts:
            manager_kwargs["include_industry_facts"] = include_industry_facts
        if allow_remote_extension:
            manager_kwargs["allow_remote_extension"] = allow_remote_extension
        bundle = await _research_service_target("financial_read_service", "get_research_financial_statements")(
            instrument_id,
            **manager_kwargs,
        )
        if not bundle:
            raise HTTPException(status_code=404, detail="Research financial statements not found")

        return ResearchFinancialProjectionResponse(**bundle) if view == "summary" or selected is not None else ResearchFinancialStatementsResponse(**bundle)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research financial statements: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/financial-statements/history",
    response_model=ResearchFinancialStatementsHistoryResponse,
    response_model_exclude_unset=True,
    tags=["Research"],
)
async def get_research_financial_statements_history(
    instrument_id: str,
    include_statements: bool = Query(False, description="是否包含原始报表详情"),
    view: str = Query("full", pattern="^(summary|full)$"),
    fields: Optional[str] = Query(None, description="规范化标量字段投影"),
    period_window: str = Query("latest", description="报告期窗口模式，目前支持 latest"),
    rolling_quarters: int = Query(12, description="最近报告期数量", ge=1, le=40),
    report_periods: Optional[str] = Query(None, description="逗号分隔的显式报告期列表"),
    requested_canonical_facts: Optional[str] = Query(
        None,
        description="逗号分隔的 canonical 财务字段，仅用于 L1/L3 分层读取",
    ),
    profile: Optional[str] = Query(None, description="字段映射 profile，例如 nonbank/bank"),
    mapping_version: Optional[str] = Query(None, description="字段映射版本"),
    include_local_core: bool = Query(False, description="是否附加 L1 本地核心字段诊断"),
    include_industry_facts: bool = Query(False, description="是否附加 L1.5 行业专项字段诊断"),
    allow_remote_extension: bool = Query(
        False,
        description="是否显式允许 L3 东财远程扩展",
    ),
):
    """获取研究域公司多报告期财务报表历史。"""
    try:
        from research.financial_read_projection import parse_financial_fields
        view = _query_default(view, "full")
        try:
            selected = parse_financial_fields(_query_default(fields))
        except ValueError as exc:
            raise invalid_query("fields", str(exc)) from exc
        include_statements = include_statements if isinstance(include_statements, bool) else False
        if include_statements and (view == "summary" or selected is not None):
            raise invalid_query("include_statements", "Raw statements conflict with summary or fields")
        period_window = period_window if isinstance(period_window, str) else "latest"
        rolling_quarters = rolling_quarters if isinstance(rolling_quarters, int) else 12
        report_periods = report_periods if isinstance(report_periods, str) else None
        requested_canonical_facts = (
            requested_canonical_facts
            if isinstance(requested_canonical_facts, str)
            else None
        )
        profile = profile if isinstance(profile, str) else None
        mapping_version = mapping_version if isinstance(mapping_version, str) else None
        include_local_core = include_local_core if isinstance(include_local_core, bool) else False
        include_industry_facts = (
            include_industry_facts
            if isinstance(include_industry_facts, bool)
            else False
        )
        allow_remote_extension = (
            allow_remote_extension
            if isinstance(allow_remote_extension, bool)
            else False
        )
        requested = (
            [
                item.strip()
                for item in requested_canonical_facts.split(",")
                if item.strip()
            ]
            if requested_canonical_facts
            else None
        )
        periods = (
            [item.strip() for item in report_periods.split(",") if item.strip()]
            if report_periods
            else None
        )
        manager_kwargs = {
            "include_statements": include_statements,
            "period_window": period_window,
            "rolling_quarters": rolling_quarters,
        }
        if view != "full":
            manager_kwargs["view"] = view
        if selected is not None:
            manager_kwargs["fields"] = selected
        if periods is not None:
            manager_kwargs["report_periods"] = periods
        if requested is not None:
            manager_kwargs["requested_canonical_facts"] = requested
        if profile:
            manager_kwargs["profile"] = profile
        if mapping_version:
            manager_kwargs["mapping_version"] = mapping_version
        if include_local_core:
            manager_kwargs["include_local_core"] = include_local_core
        if include_industry_facts:
            manager_kwargs["include_industry_facts"] = include_industry_facts
        if allow_remote_extension:
            manager_kwargs["allow_remote_extension"] = allow_remote_extension
        payload = await _research_service_target("financial_read_service", "get_research_financial_statements_history")(
            instrument_id,
            **manager_kwargs,
        )
        if not payload:
            raise HTTPException(status_code=404, detail="Research financial statements history not found")
        return ResearchFinancialStatementsHistoryResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research financial statements history: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/history",
    response_model=ResearchValuationHistoryResponse,
    tags=["Research"],
)
async def get_research_valuation_history(
    instrument_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: int = Query(120, description="最大返回点数", ge=1, le=1000),
    include_details: bool = Query(True, description="是否包含估值细节"),
):
    """获取研究域估值历史。"""
    try:
        history = await _research_service_target("dcf_orchestration_service", "get_research_valuation_history")(
            instrument_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            include_details=include_details,
        )
        if not history:
            raise HTTPException(status_code=404, detail="Research valuation history not found")

        return ResearchValuationHistoryResponse(**history)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research valuation history: {str(e)}",
        )


@router.get(
    "/research/financial-statements/readiness",
    response_model=ResearchFinancialStatementsReadinessResponse,
    tags=["Research"],
)
async def get_research_financial_statements_readiness():
    """读取财务报表仓库 rollout readiness。"""
    try:
        payload = await _research_service_target("financial_read_service", "get_research_financial_statements_readiness")()
        return ResearchFinancialStatementsReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research financial statements readiness: {str(e)}",
        )


@router.get(
    "/research/valuation/readiness",
    response_model=ResearchValuationReadinessResponse,
    tags=["Research"],
)
async def get_research_valuation_readiness():
    """读取估值域 rollout readiness。"""
    try:
        payload = await _research_service_target("financial_read_service", "get_research_valuation_readiness")()
        return ResearchValuationReadinessResponse(**payload)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research valuation readiness: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/relative",
    response_model=ResearchRelativeValuationResponse,
    tags=["Research"],
)
async def get_research_relative_valuation(
    instrument_id: str,
    max_pe: Optional[float] = Query(None, gt=0, allow_inf_nan=False),
    max_pb: Optional[float] = Query(None, gt=0, allow_inf_nan=False),
):
    """获取研究域相对估值。"""
    try:
        policy = {key: value for key, value in (("max_pe", _query_default(max_pe)), ("max_pb", _query_default(max_pb))) if value is not None}
        valuation = await _research_service_target("dcf_orchestration_service", "get_research_relative_valuation")(instrument_id, **policy)
        if not valuation:
            raise HTTPException(status_code=404, detail="Research relative valuation not found")

        return ResearchRelativeValuationResponse(**valuation)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research relative valuation: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/percentile",
    response_model=ResearchValuationPercentileResponse,
    tags=["Research"],
)
async def get_research_valuation_percentile(
    instrument_id: str,
    as_of_date: Optional[date] = Query(None, description="估值日期，默认使用最新可得日"),
    quarters: int = Query(12, description="历史窗口季度数", ge=1, le=40),
    metrics: str = Query("pe_ttm,pb_mrq,ps_ttm", description="逗号分隔的估值指标口径"),
    min_points: int = Query(60, description="最小有效样本数", ge=1, le=5000),
    negative_policy: str = Query(
        "flag",
        description="负值估值处理策略：flag/include/exclude",
    ),
    include_series: bool = Query(False, description="是否返回样本序列"),
):
    """获取研究域单品种估值历史分位。"""
    try:
        metric_list = [item.strip() for item in metrics.split(",") if item.strip()]
        valuation = await _research_service_target("dcf_orchestration_service", "get_research_valuation_percentile")(
            instrument_id,
            as_of_date=as_of_date,
            quarters=quarters,
            metrics=metric_list,
            min_points=min_points,
            negative_policy=negative_policy,
            include_series=include_series,
        )
        if not valuation:
            raise HTTPException(
                status_code=404,
                detail="Research valuation percentile not found",
            )

        return ResearchValuationPercentileResponse(**valuation)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research valuation percentile: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/dcf",
    response_model=ResearchDcfValuationResponse,
    tags=["Research"],
)
async def get_research_dcf_valuation(
    instrument_id: str,
    growth_rate: Optional[float] = Query(None, description="增长率覆盖"),
    discount_rate: Optional[float] = Query(None, description="折现率覆盖"),
    terminal_growth: Optional[float] = Query(None, description="永续增长率覆盖"),
    projection_years: Optional[int] = Query(None, description="投影年数覆盖", ge=1, le=20),
    model_profile: Optional[str] = Query(None, description="DCF 模型 profile 覆盖"),
    model_strategy: Optional[str] = Query(
        None,
        description="模型策略：auto / industry / characteristic / compare",
    ),
    valuation_date: Optional[date] = Query(None, description="估值日期"),
    scenario_set: Optional[str] = Query(None, description="情景集合"),
    terminal_method: Optional[str] = Query(None, description="终值方法"),
    cash_flow_model: Optional[str] = Query(None, description="现金流模型：fcff / fcfe"),
    include_forecast_rows: bool = Query(True, description="是否返回显式预测行"),
    include_sensitivity: bool = Query(True, description="是否返回敏感性"),
    include_lineage: bool = Query(True, description="是否返回 lineage"),
    include_model_comparison: bool = Query(False, description="是否返回模型对比"),
    include_workbook: bool = Query(False, description="是否生成 xlsx 底稿 artifact"),
    workbook_style: Optional[str] = Query(None, description="xlsx 底稿样式"),
    force_model: bool = Query(False, description="是否强制使用指定模型"),
    research_mode: bool = Query(False, description="是否允许研究模式降级结果"),
):
    """获取研究域 DCF 估值。"""
    try:
        valuation_date_value = _query_default(valuation_date)
        dcf_result = await _research_service_target("dcf_orchestration_service", "get_research_dcf_valuation")(
            instrument_id,
            growth_rate=_query_default(growth_rate),
            discount_rate=_query_default(discount_rate),
            terminal_growth=_query_default(terminal_growth),
            projection_years=_query_default(projection_years),
            model_profile=_query_default(model_profile),
            model_strategy=_query_default(model_strategy),
            valuation_date=valuation_date_value.isoformat() if valuation_date_value else None,
            scenario_set=_query_default(scenario_set),
            terminal_method=_query_default(terminal_method),
            cash_flow_model=_query_default(cash_flow_model),
            include_forecast_rows=_query_default(include_forecast_rows, True),
            include_sensitivity=_query_default(include_sensitivity, True),
            include_lineage=_query_default(include_lineage, True),
            include_model_comparison=_query_default(include_model_comparison, False),
            include_workbook=_query_default(include_workbook, False),
            workbook_style=_query_default(workbook_style),
            force_model=_query_default(force_model, False),
            research_mode=_query_default(research_mode, False),
        )
        if not dcf_result:
            raise HTTPException(status_code=404, detail="Research DCF valuation not found")

        return ResearchDcfValuationResponse(**dcf_result)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research DCF valuation: {str(e)}",
        )


@router.get(
    "/research/valuation/dcf/model-profiles",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_dcf_model_profiles():
    """获取专业 DCF 模型 profile 注册表。"""
    try:
        return await _research_service_target("dcf_orchestration_service", "get_research_dcf_model_profiles")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research DCF model profiles: {str(e)}",
        )


@router.get(
    "/research/valuation/dcf/assumptions",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_dcf_assumptions(
    market: str = Query("SSE", description="市场或交易所"),
    currency: str = Query("CNY", description="估值币种"),
):
    """获取专业 DCF 本地假设参数。"""
    try:
        return await _research_service_target("dcf_orchestration_service", "get_research_dcf_assumptions")(
            market=_query_default(market, "SSE"),
            currency=_query_default(currency, "CNY"),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research DCF assumptions: {str(e)}",
        )


@router.post(
    "/research/valuation/dcf/assumptions/refresh",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def refresh_research_dcf_assumptions(
    source_profile: str = Query("manual_config", description="假设源 profile"),
    timeout_seconds: Optional[int] = Query(None, description="刷新超时秒数", ge=0, le=120),
    dry_run: bool = Query(True, description="是否只返回刷新计划和诊断"),
):
    """显式刷新专业 DCF 假设参数。"""
    try:
        return await _research_service_target("dcf_orchestration_service", "refresh_research_dcf_assumptions")(
            source_profile=_query_default(source_profile, "manual_config"),
            timeout_seconds=_query_default(timeout_seconds),
            dry_run=_query_default(dry_run, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to refresh research DCF assumptions: {str(e)}",
        )


@router.get(
    "/research/valuation/dcf/workbooks/{artifact_id}",
    tags=["Research"],
)
async def download_research_dcf_workbook(artifact_id: str):
    """下载专业 DCF xlsx 底稿。"""
    try:
        artifact_path = await _research_service_target("dcf_orchestration_service", "get_research_dcf_workbook_artifact")(artifact_id)
        if not artifact_path:
            raise HTTPException(status_code=404, detail="Research DCF workbook artifact not found")
        return FileResponse(
            artifact_path,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            filename=f"{artifact_id}.xlsx",
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to download research DCF workbook: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/dcf/readiness",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_dcf_readiness(instrument_id: str):
    """获取专业 DCF profile readiness。"""
    try:
        result = await _research_service_target("dcf_orchestration_service", "get_research_dcf_readiness")(instrument_id)
        if not result:
            raise HTTPException(status_code=404, detail="Research DCF readiness not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research DCF readiness: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/valuation/dcf/input-gaps",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_dcf_input_gaps(
    instrument_id: str,
    model_profile: str = Query("nonfinancial_fcff.v1", description="DCF 模型 profile"),
):
    """获取专业 DCF 输入缺口。"""
    try:
        result = await _research_service_target("dcf_orchestration_service", "get_research_dcf_input_gaps")(
            instrument_id,
            model_profile=_query_default(model_profile, "nonfinancial_fcff.v1"),
        )
        if not result:
            raise HTTPException(status_code=404, detail="Research DCF input gaps not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research DCF input gaps: {str(e)}",
        )


@router.get(
    "/research/fx/readiness",
    response_model=ResearchFxReadinessResponse,
    tags=["Research"],
)
async def get_research_fx_readiness(
    as_of_date: Optional[str] = Query(None, description="readiness 日期，YYYY-MM-DD"),
):
    """读取外汇数据域 readiness。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_readiness")(
            as_of_date=_query_default(as_of_date),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX readiness: {str(e)}",
        )


@router.get(
    "/research/fx/dictionary",
    response_model=ResearchFxDictionaryResponse,
    tags=["Research"],
)
async def get_research_fx_dictionary():
    """读取外汇数据字典、来源和派生规则。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_dictionary")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX dictionary: {str(e)}",
        )


@router.get(
    "/research/fx/series",
    response_model=ResearchFxSeriesResponse,
    tags=["Research"],
)
async def get_research_fx_series(
    active_only: bool = Query(True, description="是否只返回启用序列"),
):
    """读取外汇序列元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_series")(
            active_only=bool(_query_default(active_only, True)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX series: {str(e)}",
        )


@router.get(
    "/research/fx/rates",
    response_model=ResearchFxRatesResponse,
    tags=["Research"],
)
async def get_research_fx_rates(
    series_id: str = Query(..., description="FX series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=10000),
):
    """读取本地外汇观测值。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_rates")(
            series_id=str(_query_default(series_id)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
            limit=_query_default(limit),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX rates: {str(e)}",
        )


@router.get(
    "/research/fx/convert",
    response_model=ResearchFxConversionResponse,
    tags=["Research"],
)
async def convert_research_fx_rate(
    from_currency: str = Query(..., description="源币种"),
    to_currency: str = Query(..., description="目标币种"),
    date: Optional[str] = Query(None, description="换算日期 YYYY-MM-DD"),
    amount: float = Query(1.0, description="源币种金额"),
    max_lag_days: Optional[int] = Query(None, description="最大允许滞后自然日"),
):
    """使用本地外汇数据进行币种换算。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "convert_research_fx_rate")(
            from_currency=str(_query_default(from_currency)),
            to_currency=str(_query_default(to_currency)),
            amount=float(_query_default(amount, 1.0)),
            observation_date=_query_default(date),
            max_lag_days=_query_default(max_lag_days),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to convert research FX rate: {str(e)}",
        )


@router.get(
    "/research/fx/indices",
    response_model=ResearchFxIndicesResponse,
    tags=["Research"],
)
async def get_research_fx_indices(
    index_id: Optional[str] = Query(None, description="FX index instrument_id"),
):
    """读取外汇指数元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_indices")(
            index_id=_query_default(index_id),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX indices: {str(e)}",
        )


@router.get(
    "/research/fx/index-observations",
    response_model=ResearchFxIndexObservationsResponse,
    tags=["Research"],
)
async def get_research_fx_index_observations(
    series_id: str = Query(..., description="FX currency-index series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=10000),
):
    """读取本地外汇指数观测值。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_research_fx_index_observations")(
            series_id=str(_query_default(series_id)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
            limit=_query_default(limit),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research FX index observations: {str(e)}",
        )


@router.get(
    "/research/commodities/dictionary",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_dictionary():
    """读取特殊商品数据字典和序列元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_dictionary")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity dictionary: {str(e)}",
        )


@router.get(
    "/research/commodities/series",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_series(
    active_only: bool = Query(True, description="是否只返回启用序列"),
):
    """读取特殊商品序列元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_series")(
            active_only=bool(_query_default(active_only, True)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity series: {str(e)}",
        )


@router.get(
    "/research/commodities/observations",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_observations(
    series_id: str = Query(..., description="商品价格 series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
):
    """读取特殊商品本地观测值。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_observations")(
            series_id=str(_query_default(series_id)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity observations: {str(e)}",
        )


@router.get(
    "/research/commodities/diagnostics",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_diagnostics(
    target_currency: Optional[str] = Query(None, description="目标币种，例如 CNY"),
    max_fx_lag_days: Optional[int] = Query(None, description="最大允许 FX 滞后自然日", ge=0),
):
    """读取特殊商品本地诊断和可选 FX 依赖状态。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_diagnostics")(
            target_currency=_query_default(target_currency),
            max_fx_lag_days=_query_default(max_fx_lag_days),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity diagnostics: {str(e)}",
        )


@router.get(
    "/research/commodities/policy-events",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_policy_events(
    commodity_id: Optional[str] = Query(None, description="commodity_id"),
):
    """读取特殊商品政策/长协事件。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_policy_events")(
            commodity_id=_query_default(commodity_id),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity policy events: {str(e)}",
        )


@router.get(
    "/research/commodities/policy-candidates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_policy_candidates(
    review_status: Optional[str] = Query(None, description="pending_review/ready_for_promotion"),
):
    """读取本地政策解析候选，不触发远程发现。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_policy_candidates")(
            review_status=_query_default(review_status),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get policy candidates: {str(e)}")


@router.post(
    "/research/commodities/policy-candidates/{candidate_id}/review",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def review_research_special_commodity_policy_candidate(
    candidate_id: str,
    decision: str = Query(..., description="approved/rejected"),
    reviewer: str = Query("api_operator", description="审核人标识"),
    notes: str = Query("", description="审核说明"),
):
    """审核政策候选；批准不会绕过正式政策事件 validator。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "review_special_commodity_policy_candidate")(
            candidate_ref=candidate_id,
            decision=str(_query_default(decision) or ""),
            reviewer=str(_query_default(reviewer) or "api_operator"),
            notes=str(_query_default(notes) or ""),
            promote=True,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to review policy candidate: {str(e)}")


@router.post(
    "/research/commodities/policy-candidates/review",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def review_research_special_commodity_policy_candidate_by_ref(
    candidate_ref: str = Query(..., description="报告中的8位 review_code、完整ID或文号"),
    decision: str = Query(..., description="approved/rejected"),
    reviewer: str = Query("api_operator", description="审核人标识"),
    notes: str = Query("", description="审核说明"),
    promote: bool = Query(True, description="批准后立即通过统一 validator 提升"),
):
    """使用短审核码完成候选审核，可一步批准并正式提升。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "review_special_commodity_policy_candidate")(
            candidate_ref=str(_query_default(candidate_ref) or ""),
            decision=str(_query_default(decision) or ""),
            reviewer=str(_query_default(reviewer) or "api_operator"),
            notes=str(_query_default(notes) or ""),
            promote=bool(_query_default(promote)),
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to review policy candidate: {str(e)}")


@router.get(
    "/research/commodities/source-documents",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_source_documents(
    source_profile: Optional[str] = Query(None, description="来源 profile"),
):
    """读取本地官方文档证据，不触发远程发现。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_source_documents")(
            source_profile=_query_default(source_profile),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get source documents: {str(e)}")


@router.get(
    "/research/commodities/indicators",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_indicators(
    category: Optional[str] = Query(None, description="商品分类"),
    series_id: Optional[str] = Query(None, description="产业指标 series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
):
    """读取本地产业指标，当前无已治理序列时返回空集合。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_indicators")(
            category=_query_default(category),
            series_id=_query_default(series_id),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get commodity indicators: {str(e)}")


@router.get(
    "/research/commodities/series-candidates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_series_candidates(
    rollout_state: Optional[str] = Query(None, description="扩品上线状态"),
    category: Optional[str] = Query(None, description="商品分类"),
):
    """读取扩品候选及上线状态，不触发远程探测。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_series_candidates")(
            rollout_state=_query_default(rollout_state),
            category=_query_default(category),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get commodity series candidates: {str(e)}")


@router.post(
    "/research/commodities/series-catalog-sync",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def run_research_special_commodity_series_catalog_sync(
    dry_run: bool = Query(True, description="默认只演练"),
):
    """同步配置化扩品候选目录，默认 dry-run。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "run_special_commodity_series_catalog_sync")(
            dry_run=bool(_query_default(dry_run)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to sync commodity series catalog: {str(e)}")


@router.post(
    "/research/commodities/policy-discovery",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def run_research_special_commodity_policy_discovery(
    adapter_id: str = Query("ndrc", description="政策目录 adapter"),
    start_date: Optional[str] = Query(None, description="发布日期开始 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="发布日期结束 YYYY-MM-DD"),
    dry_run: bool = Query(True, description="默认只演练"),
):
    """执行官方政策目录发现，默认 dry-run。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "run_special_commodity_policy_discovery")(
            adapter_id=str(_query_default(adapter_id) or "ndrc"),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
            dry_run=bool(_query_default(dry_run)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to discover commodity policies: {str(e)}")


@router.post(
    "/research/commodities/price-sync",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def run_research_special_commodity_price_sync(
    scope_id: Optional[str] = Query(None, description="特殊商品下载范围 ID"),
    venues: Optional[str] = Query(None, description="逗号分隔 venue"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    commodity_ids: Optional[str] = Query(None, description="逗号分隔 commodity_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    frequencies: Optional[str] = Query(None, description="逗号分隔频率"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
):
    """执行特殊商品价格同步。"""
    def _csv(value: Optional[str]) -> Optional[List[str]]:
        if not value:
            return None
        items = [item.strip() for item in str(value).split(",") if item.strip()]
        return items or None

    try:
        return await _run_data_task_workload(
            _research_service_target("fx_and_commodity_orchestration_service", "run_special_commodity_price_sync"),
            scope_id=_query_default(scope_id),
            venues=_csv(_query_default(venues)),
            categories=_csv(_query_default(categories)),
            commodity_ids=_csv(_query_default(commodity_ids)),
            series_ids=_csv(_query_default(series_ids)),
            frequencies=_csv(_query_default(frequencies)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
            dry_run=dry_run,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research commodity price sync: {str(e)}",
        )


@router.post(
    "/research/commodities/calendar-governance",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def run_research_special_commodity_calendar_governance(
    scope_id: Optional[str] = Query(None, description="特殊商品下载范围 ID"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    start_date: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end_date: str = Query(..., description="结束日期 YYYY-MM-DD"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
):
    """执行特殊商品观测日/发布期治理。"""
    def _csv(value: Optional[str]) -> Optional[List[str]]:
        if not value:
            return None
        items = [item.strip() for item in str(value).split(",") if item.strip()]
        return items or None

    try:
        return await _run_data_task_workload(
            _research_service_target("fx_and_commodity_orchestration_service", "run_special_commodity_calendar_governance"),
            scope_id=_query_default(scope_id),
            series_ids=_csv(_query_default(series_ids)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
            dry_run=dry_run,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research commodity calendar governance: {str(e)}",
        )


@router.get(
    "/research/futures/readiness",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_readiness(
    scope_id: Optional[str] = Query(None, description="期货下载范围 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    instrument_ids: Optional[str] = Query(None, description="逗号分隔 instrument_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    series_types: Optional[str] = Query(None, description="逗号分隔序列类型"),
):
    """读取商品期货行情数据域 readiness。"""
    try:
        def _csv(value: Optional[str]) -> Optional[List[str]]:
            if not value:
                return None
            items = [item.strip() for item in str(value).split(",") if item.strip()]
            return items or None

        exchange_value = _query_default(exchange)
        kwargs: Dict[str, Any] = {}
        scope_value = _query_default(scope_id)
        if scope_value:
            kwargs["scope_id"] = scope_value
        if exchange_value:
            kwargs["exchanges"] = [exchange_value]
        categories_value = _csv(_query_default(categories))
        if categories_value:
            kwargs["categories"] = categories_value
        instrument_ids_value = _csv(_query_default(instrument_ids))
        if instrument_ids_value:
            kwargs["instrument_ids"] = instrument_ids_value
        series_ids_value = _csv(_query_default(series_ids))
        if series_ids_value:
            kwargs["series_ids"] = series_ids_value
        series_types_value = _csv(_query_default(series_types))
        if series_types_value:
            kwargs["series_types"] = series_types_value
        return await _research_service_target("futures_orchestration_service", "get_research_futures_readiness")(**kwargs)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures readiness: {str(e)}",
        )


@router.get(
    "/research/futures/instruments",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_instruments(
    active_only: bool = Query(True, description="是否只返回启用标的和序列"),
):
    """查询本地商品期货标的和连续序列注册表。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_instruments")(
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures instruments: {str(e)}",
        )


@router.get(
    "/research/futures/dictionary",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_dictionary():
    """查询商品期货本地数据字典，不触发远程同步。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_dictionary")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures dictionary: {str(e)}",
        )


@router.get(
    "/research/futures/instruments/{instrument_id}",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_instrument_detail(instrument_id: str):
    """查询单个商品期货根品种的主数据、序列和合约。"""
    try:
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_instrument_detail")(instrument_id)
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures instrument not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures instrument detail: {str(e)}",
        )


@router.get(
    "/research/futures/contracts",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_contracts(
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    contract_month: Optional[str] = Query(None, description="合约月份 YYYY-MM"),
    active_only: bool = Query(True, description="是否只返回活跃合约"),
):
    """查询真实期货合约主数据。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_contracts")(
            instrument_id=_query_default(instrument_id),
            exchange=_query_default(exchange),
            contract_month=_query_default(contract_month),
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures contracts: {str(e)}",
        )


@router.get(
    "/research/futures/contracts/{contract_id}/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_contract_prices(
    contract_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询真实期货合约日 K，不替换为连续序列。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_contract_prices")(
            contract_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures contract not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures contract prices: {str(e)}",
        )


@router.get(
    "/research/futures/series",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_series(
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    series_type: Optional[str] = Query(None, description="序列类型"),
    source_profile: Optional[str] = Query(None, description="来源 profile"),
    active_only: bool = Query(True, description="是否只返回启用序列"),
):
    """查询商品期货研究序列清单。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_series")(
            instrument_id=_query_default(instrument_id),
            series_type=_query_default(series_type),
            source_profile=_query_default(source_profile),
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures series: {str(e)}",
        )


@router.get(
    "/research/futures/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_default_prices(
    instrument_id: str = Query(..., description="商品根品种 ID"),
    series_type: Optional[str] = Query(None, description="默认 main_continuous"),
    source_profile: Optional[str] = Query(None, description="来源 profile"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
    include_lineage: bool = Query(False, description="是否包含连续映射 lineage"),
):
    """按商品根品种查询默认研究日 K，默认主力连续，不触发远程同步。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_default_prices")(
            instrument_id=instrument_id,
            series_type=_query_default(series_type),
            source_profile=_query_default(source_profile),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
            include_lineage=_query_default(include_lineage, False),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures default series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures default prices: {str(e)}",
        )


@router.get(
    "/research/futures/calendar",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_calendar(
    exchange: Optional[str] = Query(None, description="交易所"),
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    trading_only: bool = Query(False, description="是否只返回交易日"),
):
    """查询本地商品期货交易日历。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_calendar")(
            exchange=_query_default(exchange),
            instrument_id=_query_default(instrument_id),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            trading_only=_query_default(trading_only, False),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures instrument not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures calendar: {str(e)}",
        )


@router.get(
    "/research/futures/trading-day-governance",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_trading_day_governance(
    exchange: Optional[str] = Query(None, description="交易所"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
):
    """查询商品期货交易日治理准备度。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_trading_day_governance")(
            exchange=_query_default(exchange),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures trading-day governance: {str(e)}",
        )


@router.post(
    "/research/futures/calendar/official-backfill",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def run_research_futures_official_calendar_backfill(
    scope_id: Optional[str] = Query(None, description="期货下载范围 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    instrument_ids: Optional[str] = Query(None, description="逗号分隔 instrument_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    series_types: Optional[str] = Query(None, description="逗号分隔序列类型"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
    max_days: Optional[int] = Query(None, ge=1, description="最多探测自然日数量"),
):
    """执行官方商品期货交易日历回填，不下载行情价格。"""
    try:
        exchange_value = _query_default(exchange)
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        max_days_value = _query_default(max_days)
        def _csv(value: Optional[str]) -> Optional[List[str]]:
            if not value:
                return None
            items = [item.strip() for item in str(value).split(",") if item.strip()]
            return items or None

        return await _run_data_task_workload(
            _research_service_target("futures_orchestration_service", "run_futures_official_calendar_backfill"),
            scope_id=_query_default(scope_id),
            exchanges=[exchange_value] if exchange_value else None,
            categories=_csv(_query_default(categories)),
            instrument_ids=_csv(_query_default(instrument_ids)),
            series_ids=_csv(_query_default(series_ids)),
            series_types=_csv(_query_default(series_types)),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            dry_run=dry_run,
            max_days=max_days_value,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research futures official calendar backfill: {str(e)}",
        )


@router.get(
    "/research/futures/calendar/evidence",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_calendar_evidence(
    exchange: Optional[str] = Query(None, description="交易所"),
    parse_status: Optional[str] = Query(None, description="公告解析状态"),
    review_status: Optional[str] = Query("review_required", description="人工复核状态"),
    limit: int = Query(100, ge=1, le=1000, description="最大返回数量"),
):
    """查询商品期货交易日历公告证据和人工复核项。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_calendar_evidence")(
            exchange=_query_default(exchange),
            parse_status=_query_default(parse_status),
            review_status=_query_default(review_status),
            limit=_query_default(limit, 100),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures calendar evidence: {str(e)}",
        )


@router.get(
    "/research/futures/target-dates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_target_dates(
    exchange: Optional[str] = Query(None, description="交易所"),
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    purpose: str = Query("api", description="用途"),
    dry_run: bool = Query(True, description="是否按 dry-run 质量门禁解析"),
):
    """解析商品期货 governed target trading dates，不触发 provider 请求。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_target_dates")(
            exchange=_query_default(exchange),
            instrument_id=_query_default(instrument_id),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            purpose=_query_default(purpose, "api"),
            dry_run=_query_default(dry_run, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures target dates: {str(e)}",
        )


@router.get(
    "/research/futures/source-manifests",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_source_manifests(
    enabled_only: bool = Query(False, description="是否只返回启用来源"),
):
    """查询商品期货来源 manifest。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_source_manifests")(
            enabled_only=_query_default(enabled_only, False),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures source manifests: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/mapping",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_mapping(
    series_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询连续期货序列对应真实合约的映射。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_mapping")(
            series_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures mapping: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_prices(
    series_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询本地商品期货价格序列，不触发远程同步。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_prices")(
            series_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures prices: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/cycle-diagnostics",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_cycle_diagnostics(
    series_id: str,
    as_of_date: Optional[date] = Query(None, description="诊断日期"),
):
    """查询本地商品期货周期诊断。"""
    try:
        as_of_value = _query_default(as_of_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_cycle_diagnostics")(
            series_id,
            as_of_date=as_of_value.isoformat() if as_of_value else None,
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures diagnostics: {str(e)}",
        )


@router.get(
    "/research/futures/spreads",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_spreads(
    active_only: bool = Query(True, description="是否只返回启用价差定义"),
):
    """查询商品期货价差定义。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_spreads")(
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures spreads: {str(e)}",
        )


@router.get(
    "/research/futures/spreads/{spread_id}/values",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_spread_values(
    spread_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询商品期货价差时序。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_spread_values")(
            spread_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures spread values: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/futures-exposure",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_company_futures_exposure(instrument_id: str):
    """查询公司级商品期货暴露映射。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_company_futures_exposure")(instrument_id)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company futures exposure: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/analyst-coverage",
    response_model=ResearchAnalystCoverageResponse,
    tags=["Research"],
)
async def get_research_analyst_coverage(
    instrument_id: str,
    include_details: bool = Query(True, description="是否包含预测明细"),
):
    """获取研究域分析师覆盖与一致预期。"""
    try:
        coverage = await _research_service_target("company_and_analytics_read_service", "get_research_analyst_coverage")(
            instrument_id,
            include_details=include_details,
        )
        if not coverage:
            raise HTTPException(status_code=404, detail="Research analyst coverage not found")

        return ResearchAnalystCoverageResponse(**coverage)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research analyst coverage: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/research-reports",
    response_model=ResearchReportsResponse,
    tags=["Research"],
)
async def get_research_reports(
    instrument_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: int = Query(20, description="最大返回条数", ge=1, le=200),
    include_details: bool = Query(True, description="是否包含研报明细"),
):
    """获取研究域研报元数据。"""
    try:
        reports = await _research_service_target("company_and_analytics_read_service", "get_research_reports")(
            instrument_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            include_details=include_details,
        )
        if not reports:
            raise HTTPException(status_code=404, detail="Research reports not found")

        return ResearchReportsResponse(**reports)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research reports: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/events",
    response_model=ResearchSentimentEventsResponse,
    tags=["Research"],
)
async def get_research_sentiment_events(
    instrument_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    event_types: Optional[List[str]] = Query(None, description="事件类型过滤"),
    limit: int = Query(50, description="最大返回条数", ge=1, le=500),
    include_details: bool = Query(True, description="是否包含事件细节"),
):
    """获取研究域事件/情绪列表。"""
    try:
        events = await _research_service_target("company_and_analytics_read_service", "get_research_sentiment_events")(
            instrument_id,
            start_date=start_date,
            end_date=end_date,
            event_types=event_types,
            limit=limit,
            include_details=include_details,
        )
        if not events:
            raise HTTPException(status_code=404, detail="Research sentiment events not found")

        return ResearchSentimentEventsResponse(**events)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research sentiment events: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/beta",
    response_model=ResearchBetaResponse,
    tags=["Research"],
)
async def get_research_beta(
    instrument_id: str,
    benchmark_family: str = Query(
        "market_default",
        description="基准族: market_default, market_broad, board, industry_sw_l2, custom, all",
    ),
    benchmark_instrument_id: Optional[str] = Query(None, description="显式基准标的ID"),
    window_days: Optional[int] = Query(
        None,
        description="Beta窗口天数；为空时返回配置默认的60/120/252",
        ge=2,
    ),
    as_of_date: Optional[date] = Query(None, description="计算截止日期"),
    include_details: bool = Query(True, description="是否包含计算诊断"),
):
    """按需实时计算研究域 Beta。"""
    try:
        result = await _research_service_target("company_and_analytics_read_service", "get_research_beta")(
            instrument_id,
            benchmark_family=benchmark_family,
            benchmark_instrument_id=benchmark_instrument_id,
            window_days=window_days,
            as_of_date=as_of_date,
            include_details=include_details,
        )
        if not result:
            raise HTTPException(status_code=404, detail="Research beta result not found")

        return ResearchBetaResponse(**result)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to calculate research beta: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/risk",
    response_model=ResearchRiskSnapshotResponse,
    tags=["Research"],
)
async def get_research_risk(
    instrument_id: str,
    include_details: bool = Query(True, description="是否包含风险计算细节"),
):
    """获取研究域风险快照。"""
    try:
        snapshot = await _research_service_target("company_and_analytics_read_service", "get_research_risk")(
            instrument_id,
            include_details=include_details,
        )
        if not snapshot:
            raise HTTPException(status_code=404, detail="Research risk snapshot not found")

        return ResearchRiskSnapshotResponse(**snapshot)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research risk snapshot: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/technical/summary",
    response_model=ResearchTechnicalSummaryResponse,
    tags=["Research"],
)
async def get_research_technical_summary(
    instrument_id: str,
    adjust: str = Query("qfq", description="复权方式: qfq, hfq, none"),
):
    """获取研究域技术分析摘要。"""
    try:
        summary = await _research_service_target("company_and_analytics_read_service", "get_research_technical_summary")(
            instrument_id,
            adjust=adjust,
        )
        if not summary:
            raise HTTPException(status_code=404, detail="Research technical summary not found")

        return ResearchTechnicalSummaryResponse(**summary)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research technical summary: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/technical/indicators",
    response_model=ResearchTechnicalIndicatorsResponse,
    tags=["Research"],
)
async def get_research_technical_indicators(
    instrument_id: str,
    adjust: str = Query("qfq", description="复权方式: qfq, hfq, none"),
    start_date: Optional[datetime] = Query(None, description="开始时间"),
    end_date: Optional[datetime] = Query(None, description="结束时间"),
    limit: int = Query(120, ge=1, le=500, description="返回的指标点数量"),
):
    """获取研究域技术指标时间序列。"""
    try:
        indicators = await _research_service_target("company_and_analytics_read_service", "get_research_technical_indicators")(
            instrument_id,
            adjust=adjust,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        if not indicators:
            raise HTTPException(status_code=404, detail="Research technical indicators not found")

        return ResearchTechnicalIndicatorsResponse(**indicators)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research technical indicators: {str(e)}",
        )


# Quote Data
@router.get(
    "/changes/latest",
    response_model=ChangeWatermarkResponse,
    tags=["Changes"],
)
async def get_latest_change_watermark(
    domain: Optional[str] = Query(None, description="变更域, 如 quotes / adjustment_factor"),
    dataset: Optional[str] = Query(None, description="具体数据集"),
):
    """查询最新本地变更水位。"""
    try:
        domain = _normalize_optional_query(domain)
        dataset = _normalize_optional_query(dataset)
        payload = await data_manager.db_ops.get_change_watermark(
            domain=domain,
            dataset=dataset,
        )
        return ChangeWatermarkResponse(**payload)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get latest watermark: {str(e)}")


@router.get(
    "/changes",
    response_model=ChangeLogPageResponse,
    tags=["Changes"],
)
async def get_data_changes(
    since_sequence: int = Query(0, description="起始水位, 返回 sequence_id > since_sequence", ge=0),
    domain: Optional[str] = Query(None, description="变更域过滤"),
    dataset: Optional[str] = Query(None, description="数据集过滤"),
    instrument_id: Optional[str] = Query(None, description="证券/合约 ID 过滤"),
    series_id: Optional[str] = Query(None, description="序列 ID 过滤"),
    start_date: Optional[datetime] = Query(None, description="观测日起始"),
    end_date: Optional[datetime] = Query(None, description="观测日结束"),
    limit: Optional[int] = Query(None, description="返回数量限制; 省略时使用 change_watermark.default_limit", ge=1),
):
    """按水位查询本地已观测变更记录。"""
    try:
        since_sequence = _normalize_optional_query(since_sequence, 0)
        domain = _normalize_optional_query(domain)
        dataset = _normalize_optional_query(dataset)
        instrument_id = _normalize_optional_query(instrument_id)
        series_id = _normalize_optional_query(series_id)
        start_date = _normalize_optional_query(start_date)
        end_date = _normalize_optional_query(end_date)
        limit = _normalize_optional_query(limit)
        payload = await data_manager.db_ops.get_data_changes(
            since_sequence=since_sequence,
            domain=domain,
            dataset=dataset,
            instrument_id=instrument_id,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        return ChangeLogPageResponse(**payload)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get changes: {str(e)}")


@router.get(
    "/quotes/daily/changes",
    response_model=ChangeLogPageResponse,
    tags=["Changes", "Quotes"],
)
async def get_daily_quote_changes(
    since_sequence: int = Query(0, description="起始水位, 返回 sequence_id > since_sequence", ge=0),
    instrument_id: Optional[str] = Query(None, description="证券 ID 过滤"),
    start_date: Optional[datetime] = Query(None, description="交易日起始"),
    end_date: Optional[datetime] = Query(None, description="交易日结束"),
    limit: Optional[int] = Query(None, description="返回数量限制; 省略时使用 change_watermark.default_limit", ge=1),
):
    """查询日行情行的增量变更键; 完整行情仍通过 /quotes/daily 补拉。"""
    return await get_data_changes(
        since_sequence=since_sequence,
        domain="quotes",
        dataset="daily_quotes",
        instrument_id=instrument_id,
        series_id=None,
        start_date=start_date,
        end_date=end_date,
        limit=limit,
    )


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


@router.get(
    "/quotes/daily",
    tags=["Quotes"],
    responses={
        200: {
            "model": DailyQuotesEnvelopeResponse,
            "description": "日线行情外层结构; data 中每行字段见 DailyQuoteResponse",
        }
    },
)
async def get_daily_quotes(
    request: QuoteQueryRequest = Depends(),
    adjust: str = Query("qfq", description="复权类型: qfq=前复权, hfq=后复权, none=不复权"),
    include_delisted: bool = Query(
        False,
        description="是否允许取回已退市证券的历史行情 (REQ-01.1); 默认 false 保持既有行为。"
        "按 instrument_id 精确查询本就不受 active 状态限制。",
    ),
    exclude_reference_price_adjustments: bool = Query(
        False,
        description=(
            "是否排除交易所非对称重整/特殊事项除权参考价调整（按 1.0 处理），"
            "用于量化回测还原原股东真实持仓收益率；默认 false 对齐外部行情软件。"
            "注意：该参数仅调整复权价格序列，pct_change / pct_change_pct / pct_change_ratio "
            "仍保留 return_basis='source_reference'（交易所参考涨跌幅），回测请基于复权 close 计算收益。"
        ),
    ),
):
    """获取日线行情数据

    复权语义 (REQ-04):
    - adjust=qfq: 前复权（默认）, 以查询区间最后一条行情为基准的前复权; 后复权价 = 原始价 × cumulative_factor(t),
      前复权价 = 原始价 × cumulative_factor(t) / cumulative_factor(latest)。
    - adjust=hfq: 后复权, 以上市日为基准。
    - adjust=none: 不复权, 返回原始价格 (factor=1.0, adjustment_type='none')。

    字段与单位 (REQ-04):
    - tradestatus: 1=正常交易, 0=停牌。
    - pre_close: 除权日为除权调整后的参考价 (非昨日原始收盘)。
    - pct_change / pct_change_pct / pct_change_ratio: 保留数据源/交易所参考涨跌幅 (return_basis='source_reference')；
      即使开启 exclude_reference_price_adjustments=true，回测计算原股东真实收益仍须基于复权后的 close 序列。
    - volume 单位为股, amount 为成交额 (人民币元); time 字段为 Asia/Shanghai 时区。

    分页 (REQ-11.1):
    - 显式传入 limit 时按稳定顺序 (time 升序) 返回 offset 之后至多 limit 行, 并在 pagination 中给出 total_available。
    - 不传 limit (默认) 时返回全量, 行为与既有一致。
    - start_date / end_date 双端包含。

    退市证券 (REQ-01.1):
    - include_delisted=true 时不因证券已退市而排除; 默认 false 保持既有行为。
    """
    try:
        # 归一化 include_delisted: 直接以函数方式调用(单测)时 FastAPI 默认值不会被解析,
        # 此处将 Query 默认对象回落为其 bool 默认, 保证既有调用路径与响应序列化不受影响。
        if not isinstance(include_delisted, bool):
            include_delisted = getattr(include_delisted, "default", False)
            if not isinstance(include_delisted, bool):
                include_delisted = False
        if not isinstance(exclude_reference_price_adjustments, bool):
            exclude_reference_price_adjustments = getattr(
                exclude_reference_price_adjustments, "default", False
            )
            if not isinstance(exclude_reference_price_adjustments, bool):
                exclude_reference_price_adjustments = False

        adjust = _query_default(adjust, "qfq")
        adjust_type = (adjust or "qfq").lower().strip()
        if adjust_type not in {"qfq", "hfq", "none", "forward", "backward"}:
            raise HTTPException(status_code=422, detail={
                "error_code": "invalid_query_parameter", "message": "adjust must be qfq, hfq or none",
                "field": "adjust", "hint": "Use qfq, hfq, none, forward or backward",
            })
        # 参数验证
        if not (request.instrument_id or request.symbol):
            raise HTTPException(status_code=400, detail="Either instrument_id or symbol must be provided")

        # 获取品种信息；symbol 查询先解析为单个品种，避免同代码股票/指数混读
        instrument_info = None
        query_instrument_id = None
        query_symbol = None
        if request.instrument_id:
            query_instrument_id = convert_to_database_format(request.instrument_id)
            instrument_info = await data_manager.db_ops.get_instrument_by_id(query_instrument_id)
        elif request.symbol:
            instrument_info = await data_manager.db_ops.get_instrument_by_symbol(request.symbol)
            if instrument_info:
                query_instrument_id = instrument_info['instrument_id']
            else:
                query_symbol = request.symbol

        if not instrument_info:
            raise HTTPException(status_code=404, detail="Instrument information not found")

        # 获取数据
        data_return_format = request.return_format
        if request.return_format == 'csv':
            data_return_format = 'pandas'

        data = await data_manager.get_quotes(
            instrument_id=query_instrument_id,
            symbol=query_symbol,
            start_date=request.start_date,
            end_date=request.end_date,
            include_quality=True,
            return_format=data_return_format
        )

        if data is None or (hasattr(data, 'empty') and data.empty):
            raise HTTPException(status_code=404, detail="No quote data found")

        data = preserve_raw_quote_fields(data)

        # 应用过滤器
        try:
            filtered_data = await data_manager._apply_quote_filters(data, request.__dict__)
        except ValueError as exc:
            raise HTTPException(status_code=503, detail={
                "error_code": "quote_filter_data_unavailable", "message": str(exc),
                "field": None, "hint": "Required quote filter inputs are unavailable",
            }) from exc

        # ---- 动态复权计算 ----
        adjust_type = (adjust or "qfq").lower().strip()
        actual_instrument_id = instrument_info['instrument_id']
        instrument_type = instrument_info.get('type', 'stock')

        # 仅股票类型品种需要复权；指数/ETF/期货不存在除权概念，直接返回原始数据
        needs_adjust = (
            adjust_type in ("qfq", "hfq", "forward", "backward")
            and instrument_type.lower() == 'stock'
        )

        factor_metadata = {
            "requested_dataset": "none",
            "actual_dataset": "none",
            "series_version": None,
            "fallback_used": False,
            "availability_error": None,
            "coverage_status": None,
        }
        if needs_adjust:
            # 从缓存或 DB 加载复权因子
            if isinstance(data_manager, DataManager) and hasattr(type(data_manager), "corporate_action_read_service") and "get_cached_adjustment_factor_bundle" not in getattr(data_manager, "__dict__", {}):
                factor_bundle = await _ca_read_service().get_cached_adjustment_factor_bundle(actual_instrument_id)
            elif hasattr(data_manager, "get_cached_adjustment_factor_bundle"):
                factor_bundle = await data_manager.get_cached_adjustment_factor_bundle(actual_instrument_id)
            else:
                factor_bundle = {
                    "factors": await data_manager.get_cached_adjustment_factors(
                        actual_instrument_id
                    ),
                    "requested_dataset": "legacy",
                    "actual_dataset": "legacy",
                    "series_version": None,
                    "fallback_used": False,
                    "availability_error": None,
                }
            factors = factor_bundle["factors"]
            factor_metadata = {
                key: factor_bundle.get(key)
                for key in (
                    "requested_dataset", "actual_dataset", "series_version",
                    "fallback_used", "availability_error", "activation",
                )
            }
            factor_metadata["coverage_status"] = (
                (factor_bundle.get("instrument_status") or {}).get("coverage_status")
            )
            if exclude_reference_price_adjustments:
                factor_metadata["exclude_reference_price_adjustments"] = True
            if factor_metadata.get("availability_error"):
                raise HTTPException(
                    status_code=409,
                    detail=factor_metadata["availability_error"],
                )

            if factors:
                from utils.adjustment import AdjustmentEngine

                if isinstance(filtered_data, pd.DataFrame):
                    records = filtered_data.to_dict('records')
                else:
                    records = list(filtered_data) if not isinstance(filtered_data, list) else filtered_data

                adjusted_records = AdjustmentEngine.apply_adjustment(
                    records,
                    factors,
                    adjust_type,
                    price_fields=("open", "high", "low", "close", "pre_close", "change"),
                    exclude_reference_price_adjustments=exclude_reference_price_adjustments,
                )

                if isinstance(filtered_data, pd.DataFrame):
                    filtered_data = pd.DataFrame(adjusted_records)
                else:
                    filtered_data = adjusted_records
            else:
                # 无复权因子（如新股未收录除权事件）：返回原始数据并标记
                adj_label = "forward" if adjust_type in ("qfq", "forward") else "backward"
                if isinstance(filtered_data, pd.DataFrame):
                    filtered_data = filtered_data.copy()
                    filtered_data['adjustment_type'] = adj_label
                    filtered_data['factor'] = 1.0
                else:
                    for record in (filtered_data if isinstance(filtered_data, list) else []):
                        if isinstance(record, dict):
                            record['adjustment_type'] = adj_label
                            record['factor'] = 1.0
        else:
            # adjust=none 或 指数/ETF/期货：返回原始数据
            if isinstance(filtered_data, pd.DataFrame):
                filtered_data = filtered_data.copy()
                filtered_data['adjustment_type'] = 'none'
                filtered_data['factor'] = 1.0
            elif isinstance(filtered_data, list):
                for record in filtered_data:
                    if isinstance(record, dict):
                        record['adjustment_type'] = 'none'
                        record['factor'] = 1.0

        filtered_data = project_quote_frame(filtered_data, instrument_info)
        units = quote_units(filtered_data["currency"].iloc[0] if not filtered_data.empty else instrument_info.get("currency"))

        # 生成统计信息
        stats = await data_manager._generate_quote_statistics(filtered_data)

        # 生成质量摘要
        quality_summary = None
        if request.include_quality:
            quality_scores = []
            if isinstance(filtered_data, pd.DataFrame):
                if not filtered_data.empty and 'quality_score' in filtered_data.columns:
                    quality_scores = filtered_data['quality_score'].dropna().tolist()
            elif isinstance(filtered_data, list):
                quality_scores = [
                    q.get('quality_score')
                    for q in filtered_data
                    if isinstance(q, dict) and q.get('quality_score') is not None
                ]

            if quality_scores:
                quality_summary = {
                    'average_quality': sum(quality_scores) / len(quality_scores),
                    'min_quality': min(quality_scores),
                    'max_quality': max(quality_scores),
                    'records_below_threshold': len([q for q in quality_scores if q < 0.7])
                }

        # ---- 分页 (REQ-11.1) ----
        # 仅当调用方显式传入 limit 时才切片; limit=None (默认) 保持全量返回, 行为与既有一致。
        # 切片前固定 time 升序以保证跨请求分页稳定。
        total_available = len(filtered_data) if isinstance(filtered_data, (list, pd.DataFrame)) else 0
        page_offset = request.offset or 0
        if request.limit is not None:
            if isinstance(filtered_data, pd.DataFrame):
                if 'time' in filtered_data.columns:
                    filtered_data = filtered_data.sort_values(
                        'time', kind='mergesort'
                    ).reset_index(drop=True)
                filtered_data = filtered_data.iloc[page_offset:page_offset + request.limit]
            elif isinstance(filtered_data, list):
                if filtered_data and isinstance(filtered_data[0], dict) and 'time' in filtered_data[0]:
                    filtered_data = sorted(
                        filtered_data, key=lambda r: (r.get('time') is None, r.get('time'))
                    )
                filtered_data = filtered_data[page_offset:page_offset + request.limit]
        pagination_meta = {
            "limit": request.limit,
            "offset": page_offset,
            "total_available": total_available,
            "returned_records": (
                len(filtered_data) if isinstance(filtered_data, (list, pd.DataFrame)) else 0
            ),
        }
        instrument_delisted = bool(instrument_info.get('delisted_date'))

        def _serialize_value(value):
            import math
            try:
                import numpy as np
            except Exception:
                np = None

            if isinstance(value, (datetime, date)):
                return value.isoformat()
            if isinstance(value, float):
                return value if math.isfinite(value) else None
            if np is not None:
                if isinstance(value, (np.integer,)):
                    return int(value)
                if isinstance(value, (np.floating,)):
                    float_value = float(value)
                    return float_value if math.isfinite(float_value) else None
                if isinstance(value, (np.bool_,)):
                    return bool(value)
            if isinstance(value, dict):
                return {k: _serialize_value(v) for k, v in value.items()}
            if isinstance(value, list):
                return [_serialize_value(v) for v in value]
            return value

        def _serialize_records(records):
            return _serialize_value(records)

        serialized_filters = _serialize_value(
            {k: v for k, v in request.__dict__.items() if v is not None}
        )
        serialized_stats = _serialize_value(stats)

        if not request.include_quality:
            hidden = [key for key in ("quality_score", "missing_fields", "missing_reason", "is_complete") if key in filtered_data]
            filtered_data = filtered_data.drop(columns=hidden)
            units = {key: unit for key, unit in units.items() if key not in hidden}

        # 根据格式返回数据
        if request.return_format == 'pandas':
            data_records = _serialize_records(filtered_data.to_dict('records'))
            response_payload = {
                "instrument_id": instrument_info['instrument_id'],
                "symbol": instrument_info['symbol'],
                "name": instrument_info['name'],
                "exchange": instrument_info['exchange'],
                "data": data_records,
                "total_records": len(filtered_data),
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "format": request.return_format,
                "adjust": adjust_type,
                "filters": serialized_filters,
                "stats": serialized_stats,
                "quality_summary": quality_summary,
                "pagination": pagination_meta,
                "include_delisted": include_delisted,
                "instrument_delisted": instrument_delisted,
                "factor_metadata": factor_metadata,
                "units": units,
            }
            return JSONResponse(content=_serialize_value(response_payload))

        elif request.return_format == 'json':
            if isinstance(filtered_data, list):
                data_records = _serialize_records(filtered_data)
            else:
                data_records = _serialize_records(filtered_data.to_dict('records'))
            response_payload = {
                "instrument_id": instrument_info['instrument_id'],
                "symbol": instrument_info['symbol'],
                "name": instrument_info['name'],
                "exchange": instrument_info['exchange'],
                "data": data_records,
                "total_records": len(filtered_data) if isinstance(filtered_data, list) else len(filtered_data),
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "format": request.return_format,
                "adjust": adjust_type,
                "filters": serialized_filters,
                "stats": serialized_stats,
                "quality_summary": quality_summary,
                "pagination": pagination_meta,
                "include_delisted": include_delisted,
                "instrument_delisted": instrument_delisted,
                "factor_metadata": factor_metadata,
                "units": units,
            }
            return JSONResponse(content=_serialize_value(response_payload))

        elif request.return_format == 'csv':
            if not isinstance(filtered_data, pd.DataFrame):
                filtered_data = pd.DataFrame(filtered_data)
            output = io.StringIO()
            filtered_data.to_csv(output, index=False)
            output.seek(0)
            return StreamingResponse(
                io.StringIO(output.getvalue()),
                media_type="text/csv",
                headers={"Content-Disposition": f"attachment; filename=quotes_{request.instrument_id or request.symbol}.csv"}
            )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get daily quotes: {str(e)}")


@router.get("/quotes/coverage", response_model=DailyCoverageResponse, tags=["Quotes"])
async def get_quotes_coverage(
    date: Optional[date] = Query(None, description="单个交易日 (与 start_date/end_date 二选一)"),
    start_date: Optional[date] = Query(None, description="区间起 (含)"),
    end_date: Optional[date] = Query(None, description="区间止 (含)"),
    exchange: Optional[str] = Query(None, description="交易所过滤 (可选)"),
    instrument_type: str = Query("stock", description="品种类型, 默认 stock"),
):
    """行情覆盖率: 当日上市证券数 vs 库内有行情证券数 (REQ-01.3)

    用于量化幸存者偏差残余。传单个 `date` 返回一行; 或传 `start_date`/`end_date`
    返回区间内每日 (区间上限 366 天)。
    """
    try:
        from datetime import timedelta
        if date is None and start_date is None:
            raise HTTPException(
                status_code=400,
                detail="Provide either 'date' or 'start_date'/'end_date'",
            )

        if date is not None:
            dates = [date]
        else:
            rng_end = end_date or start_date
            if rng_end < start_date:
                raise HTTPException(status_code=400, detail="end_date must be >= start_date")
            span = (rng_end - start_date).days
            if span > 366:
                raise HTTPException(status_code=400, detail="date range too large (max 366 days)")
            dates = [start_date + timedelta(days=i) for i in range(span + 1)]

        items = []
        for d in dates:
            cov = await data_manager.db_ops.get_daily_coverage(
                d, exchange=exchange, instrument_type=instrument_type
            )
            items.append(DailyCoverageItem(**cov))

        return DailyCoverageResponse(total=len(items), items=items)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get quotes coverage: {str(e)}")


@router.get("/quotes/latest", response_model=List[DailyQuoteResponse], response_model_exclude_unset=True, tags=["Quotes"])
async def get_latest_quotes(
    instrument_ids: List[str] = Query(..., description="交易品种ID列表"),
    include_quality: bool = Query(True, description="是否包含质量信息")
):
    """非实时，最新已入库日线收盘价。as_of是日线日期，computed_at是响应装配时间。"""
    include_quality = _query_default(include_quality, True)
    if not instrument_ids:
        raise HTTPException(status_code=400, detail="At least one instrument_id must be provided")
    latest_quotes = []
    for instrument_id in instrument_ids:
        db_id = convert_to_database_format(instrument_id)
        end_date = get_shanghai_time()
        data = await data_manager.get_quotes(
            instrument_id=db_id, start_date=end_date - timedelta(days=5),
            end_date=end_date, include_quality=True, return_format="pandas",
        )
        db_ops = getattr(data_manager, "db_ops", None)
        if (data is None or data.empty) and callable(getattr(db_ops, "get_daily_data", None)):
            data = await db_ops.get_daily_data(instrument_id=db_id, end_date=end_date, limit=1)
        if data is None or data.empty:
            continue
        times = pd.to_datetime(data["time"], errors="coerce")
        if not times.notna().any():
            raise HTTPException(status_code=503, detail="Stored quote date is unavailable")
        row = data.loc[times.idxmax()].to_dict()
        instrument = {}
        if callable(getattr(db_ops, "get_instrument_by_id", None)):
            instrument = await db_ops.get_instrument_by_id(db_id) or {}
        instrument.setdefault("instrument_id", db_id)
        instrument.setdefault("symbol", row.get("symbol") or db_id.split(".")[0])
        instrument.setdefault("exchange", {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE", "HK": "HKEX"}.get(db_id.rsplit(".", 1)[-1]))
        normalized = preserve_raw_quote_fields([row])
        normalized["adjustment_type"] = "none"
        normalized["factor"] = 1.0
        projected = project_quote_frame(normalized, instrument).to_dict("records")[0]
        projected["symbol"] = row.get("symbol") or instrument["symbol"]
        projected["batch_id_kind"] = batch_identity_kind(row)
        projected["units"] = quote_units(projected["currency"])
        projected.update(await eod_timing(row, instrument, db_ops))
        for key in ("created_at", "updated_at", "turnover", "pre_close", "change", "raw_pre_close", "raw_change", "pct_change", "pct_change_pct", "pct_change_ratio"):
            if key in projected and not isinstance(projected[key], (dict, list)) and pd.isna(projected[key]):
                projected[key] = None
        if not include_quality:
            for key in ("quality_score", "missing_fields", "missing_reason", "is_complete"):
                projected.pop(key, None)
                projected["units"].pop(key, None)
        latest_quotes.append(DailyQuoteResponse(**projected))
    return latest_quotes


# Data Management
@router.post("/data/update", response_model=TaskStartResponse, tags=["Data Management"])
async def update_data(request: QuoteQueryRequest, background_tasks: BackgroundTasks):
    """数据更新"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            data_manager.update_daily_data,
            request.exchanges,
            request.start_date
        )

        return {
            "success": True,
            "message": "data update task started",
            "data": {"task_type": "daily_update", "exchanges": request.exchanges},
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start data update: {str(e)}")


@router.post("/data/download/historical", response_model=TaskStartResponse, tags=["Data Management"])
async def download_historical_data(request: BatchDownloadRequest, background_tasks: BackgroundTasks):
    """历史数据下载"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            data_manager.download_all_historical_data,
            request.exchanges,
            request.start_date,
            request.end_date,
            request.precise_mode,
            request.resume,
            request.quality_threshold
        )

        return {
            "success": True,
            "message": "historical data download started",
            "data": {
                "task_type": "historical_download",
                "exchanges": request.exchanges,
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "precise_mode": request.precise_mode,
                "quality_threshold": request.quality_threshold,
                "batch_size": request.batch_size
            },
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start historical download: {str(e)}")


@router.get("/data/download/progress", response_model=DownloadProgressResponse, tags=["Data Management"])
async def get_download_progress():
    """获取下载进度"""
    try:
        progress = data_manager.progress

        # 计算预计剩余时间
        elapsed = progress.get_elapsed_time()
        progress_pct = progress.get_progress_percentage()
        if progress_pct > 0:
            estimated_total = elapsed.total_seconds() / (progress_pct / 100)
            remaining_seconds = estimated_total - elapsed.total_seconds()
            estimated_remaining = str(timedelta(seconds=int(remaining_seconds)))
        else:
            estimated_remaining = None

        return DownloadProgressResponse(
            batch_id=progress.batch_id,
            total_instruments=progress.total_instruments,
            processed_instruments=progress.processed_instruments,
            successful_downloads=progress.successful_downloads,
            failed_downloads=progress.failed_downloads,
            total_quotes=progress.total_quotes,
            trading_days_processed=progress.trading_days_processed,
            total_trading_days=progress.total_trading_days,
            data_gaps_detected=progress.data_gaps_detected,
            quality_issues=progress.quality_issues,
            progress_percentage=progress.get_progress_percentage(),
            success_rate=progress.get_success_rate(),
            quality_score=progress.get_data_quality_score(),
            elapsed_time=str(elapsed),
            estimated_remaining_time=estimated_remaining,
            current_exchange=progress.current_exchange,
            current_batch=progress.current_batch,
            total_batches=progress.total_batches,
            recent_errors=progress.errors[-10:]
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get download progress: {str(e)}")


# Data Gap Management
@router.get("/gaps", response_model=List[DataGapResponse], tags=["Data Gaps"])
async def get_data_gaps(
    exchange: Optional[str] = Query(None, description="交易所代码"),
    instrument_id: Optional[str] = Query(None, description="交易品种ID"),
    severity: Optional[str] = Query(None, description="严重程度过滤"),
    gap_type: Optional[str] = Query(None, description="缺口类型过滤"),
    start_date: date = Query(..., description="开始日期"),
    end_date: date = Query(..., description="结束日期")
):
    """获取数据缺口信息"""
    try:
        gaps = await data_manager.detect_data_gaps(
            [exchange] if exchange else None,
            start_date,
            end_date
        )

        # 应用过滤器
        if severity:
            gaps = [g for g in gaps if g.severity == severity]
        if gap_type:
            gaps = [g for g in gaps if g.gap_type == gap_type]
        if instrument_id:
            gaps = [g for g in gaps if g.instrument_id == instrument_id]

        return [
            DataGapResponse(
                instrument_id=gap.instrument_id,
                symbol=gap.symbol,
                exchange=gap.exchange,
                gap_start=gap.gap_start,
                gap_end=gap.gap_end,
                gap_days=gap.gap_days,
                gap_type=gap.gap_type,
                severity=gap.severity,
                recommendation=gap.recommendation
            )
            for gap in gaps
        ]

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get data gaps: {str(e)}")


@router.post("/gaps/fill", response_model=TaskStartResponse, tags=["Data Gaps"])
async def fill_data_gaps(request: DataGapFillRequest, background_tasks: BackgroundTasks):
    """填补数据缺口"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            data_manager.fill_data_gaps,
            exchange=request.exchange,
            severity_filter=request.severity_filter,
            instrument_ids=request.instrument_ids,
            gap_type_filter=request.gap_type_filter,
            max_gap_days=request.max_gap_days,
            dry_run=request.dry_run,
        )

        return {
            "success": True,
            "message": "Data gap filling task started",
            "data": {
                "task_type": "gap_filling",
                "exchange": request.exchange,
                "severity_filter": request.severity_filter,
                "instrument_ids": request.instrument_ids,
                "gap_type_filter": request.gap_type_filter,
                "max_gap_days": request.max_gap_days,
                "dry_run": request.dry_run
            },
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start gap filling: {str(e)}")


@router.get("/gaps/report", response_model=DataQualityReportResponse, tags=["Data Gaps"])
async def get_data_quality_report(
    batch_id: Optional[str] = Query(None, description="批次ID"),
    exchange: Optional[str] = Query(None, description="交易所代码")
):
    """获取数据质量报告"""
    try:
        # 这里应该从报告文件或数据库中读取分析报告
        # 简化实现，返回基本信息
        return DataQualityReportResponse(
            batch_id=batch_id or "latest",
            generated_at=get_shanghai_time(),
            total_instruments=0,
            total_quotes=0,
            quality_score=0.0,
            data_gaps_count=0,
            quality_issues_count=0,
            gaps_by_severity={},
            gaps_by_exchange={},
            gaps=[]
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get data quality report: {str(e)}")


# Trading Calendar
@router.get("/calendar/trading", response_model=List[TradingCalendarResponse], tags=["Calendar"])
async def get_trading_calendar(
    request: TradingCalendarQueryRequest = Depends()
):
    """获取交易日历"""
    try:
        trading_days = await data_manager.source_factory.get_trading_days(
            request.exchange,
            request.start_date,
            request.end_date
        )

        # 获取该日期范围的所有日期
        calendar_days = []
        current_date = request.start_date
        while current_date <= request.end_date:
            is_trading = current_date in trading_days
            if request.include_weekends or current_date.weekday() < 5 or is_trading:
                calendar_days.append(TradingCalendarResponse(
                    id=0,  # 暂时设为0
                    instrument_id="",  # 暂时设为空
                    exchange=request.exchange,
                    date=datetime.combine(current_date, datetime.min.time()),
                    is_trading_day=is_trading,
                    reason=None,
                    session_type=request.session_type,
                    source=None,
                    created_at=get_shanghai_time(),
                    updated_at=get_shanghai_time()
                ))
            current_date += timedelta(days=1)

        return calendar_days

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get trading calendar: {str(e)}")


@router.get("/calendar/trading/next", tags=["Calendar"])
async def get_next_trading_day(
    exchange: str = Query(..., description="交易所代码"),
    date: date = Query(..., description="参考日期")
):
    """获取下一个交易日"""
    try:
        next_trading_day = await data_manager.source_factory.get_next_trading_day(
            exchange, date
        )

        if not next_trading_day:
            raise HTTPException(status_code=404, detail="No next trading day found")

        return JSONResponse(content={
            "exchange": exchange,
            "reference_date": date,
            "next_trading_day": next_trading_day,
            "days_until": (next_trading_day - date).days
        })

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get next trading day: {str(e)}")


@router.get("/calendar/trading/previous", tags=["Calendar"])
async def get_previous_trading_day(
    exchange: str = Query(..., description="交易所代码"),
    date: date = Query(..., description="参考日期")
):
    """获取上一个交易日"""
    try:
        previous_trading_day = await data_manager.source_factory.get_previous_trading_day(
            exchange, date
        )

        if not previous_trading_day:
            raise HTTPException(status_code=404, detail="No previous trading day found")

        return JSONResponse(content={
            "exchange": exchange,
            "reference_date": date,
            "previous_trading_day": previous_trading_day,
            "days_since": (date - previous_trading_day).days
        })

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get previous trading day: {str(e)}")


# Statistics and Information
@router.get("/stats", response_model=DataStatsResponse, tags=["Statistics"])
async def get_data_statistics():
    """获取数据统计信息"""
    try:
        # get_database_statistics() 返回嵌套结构 (与 /system/status 同源); 此前按扁平键读取
        # 导致全部静默落空值 (A3)，此处改为按实际嵌套路径读取。
        # fast_mode=True: 跳过 daily_quotes 的 by_trading_status/by_source group-by ——
        # 在当前 2900万+ 行规模下这两项合计耗时 ~35s 且 /stats 从不消费, 与 /system/status
        # 的既有用法一致 (data_manager.py 对 /system/status 同样传 fast_mode=True)。
        stats = await data_manager.db_ops.get_database_statistics(fast_mode=True)
        instruments = stats.get('instruments') or {}
        daily_quotes = stats.get('daily_quotes') or {}
        trading_calendar = stats.get('trading_calendar') or {}
        data_updates = stats.get('data_updates') or {}

        supplement = await data_manager.db_ops.get_stats_supplement()

        quotes_date_range: Dict[str, Any] = {}
        if supplement.get('quotes_earliest') and supplement.get('quotes_latest'):
            quotes_date_range = {
                'start': supplement['quotes_earliest'],
                'end': supplement['quotes_latest'],
            }

        trading_calendar_range: Dict[str, Any] = {}
        if supplement.get('trading_calendar_earliest') and supplement.get('trading_calendar_latest'):
            trading_calendar_range = {
                'start': supplement['trading_calendar_earliest'],
                'end': supplement['trading_calendar_latest'],
            }

        # 计算质量摘要
        quality_summary = {
            'overall_score': 1.0,
            'total_records': daily_quotes.get('total', 0),
            'quality_issues': 0,
            'completeness_rate': 1.0
        }

        # 计算缺口摘要 (当前无缺口聚合接入此端点, 保持默认值)
        gap_summary = {
            'total_gaps': 0,
            'critical_gaps': 0,
            'high_gaps': 0,
            'medium_gaps': 0,
            'low_gaps': 0
        }

        return DataStatsResponse(
            instruments_count=instruments.get('total', 0) or 0,
            quotes_count=daily_quotes.get('total', 0) or 0,
            trading_days_count=trading_calendar.get('trading_days', 0) or 0,
            quotes_date_range=quotes_date_range,
            trading_calendar_range=trading_calendar_range,
            instruments_by_exchange=instruments.get('by_exchange', {}),
            instruments_by_type=instruments.get('by_type', {}),
            instruments_by_industry=supplement.get('by_industry', {}),
            data_quality_summary=quality_summary,
            gap_summary=gap_summary,
            recent_updates=[],
            last_data_update=(data_updates.get('latest') or {}).get('created_at')
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get statistics: {str(e)}")


# Data Validation
@router.post("/data/validate", response_model=DataValidationResponse, tags=["Data Validation"])
async def validate_data(request: DataValidationRequest):
    """验证数据质量"""
    try:
        # 这里应该实现数据验证逻辑
        # 简化实现，返回基本结果
        return DataValidationResponse(
            validation_type=request.validation_type,
            total_instruments_checked=0,
            passed_validations=0,
            failed_validations=0,
            validation_details=[],
            quality_scores={},
            processing_time=0.0,
            validation_timestamp=get_shanghai_time()
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to validate data: {str(e)}")
