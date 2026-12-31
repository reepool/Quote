"""Company profile, overview, analyst, report, event, beta, risk, technical, and FX routes."""

from datetime import date, datetime
from fastapi import APIRouter, HTTPException, Query
from typing import List, Optional
from ..data_query_contract import DataQueryRoute
from ..route_profiles import (
    BUSINESS_PROFILE_CANDIDATE_POLICY,
    BUSINESS_PROFILE_HISTORY_POLICY,
    COMMODITY_EXPOSURES_CANDIDATE_POLICY,
    with_route_policy,
)
from ..schemas import (
    ResearchAnalystCoverageResponse,
    ResearchBetaResponse,
    ResearchBusinessProfileReviewQueueResponse,
    ResearchCompanyBusinessProfileHistoryResponse,
    ResearchCompanyBusinessProfileResponse,
    ResearchCompanyCommodityExposureResponse,
    ResearchCompanyOverviewResponse,
    ResearchCompanyProfileResponse,
    ResearchFxConversionResponse,
    ResearchFxDictionaryResponse,
    ResearchFxIndexObservationsResponse,
    ResearchFxIndicesResponse,
    ResearchFxRatesResponse,
    ResearchFxReadinessResponse,
    ResearchFxSeriesResponse,
    ResearchMetadataReadinessResponse,
    ResearchReportsResponse,
    ResearchRiskSnapshotResponse,
    ResearchSentimentEventsResponse,
    ResearchTechnicalCacheReadinessResponse,
    ResearchTechnicalIndicatorsResponse,
    ResearchTechnicalSummaryResponse,
)
from .common import _normalize_optional_query, _query_default, _research_service_target

router = APIRouter(route_class=DataQueryRoute)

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
