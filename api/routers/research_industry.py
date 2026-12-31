"""Industry taxonomy, mapping, index analysis, and risk-free rate API routes."""

from datetime import date
from fastapi import APIRouter, HTTPException, Query
from typing import List, Optional
from ..data_query_contract import DataQueryRoute, invalid_query
from ..schemas import (
    ResearchIndustryComponentSetsResponse,
    ResearchIndustryIndexAnalysisBenchmarkResponse,
    ResearchIndustryIndexAnalysisItemResponse,
    ResearchIndustryIndexAnalysisResponse,
    ResearchIndustryMembershipAsOfResponse,
    ResearchIndustryMembershipResponse,
    ResearchIndustryStandardReadinessResponse,
    ResearchIndustryTaxonomyResponse,
    ResearchOfficialIndustryCodeBacklogResponse,
    ResearchOfficialIndustryCodeMappingResponse,
    ResearchOfficialIndustryCodeMappingsResponse,
    ResearchOfficialMappingOverrideCandidatesResponse,
    ResearchOfficialMappingOverrideReviewResponse,
    RiskFreeRateResponse,
    RiskFreeRateSeriesListResponse,
)
from .common import _query_default, _research_service_target

router = APIRouter(route_class=DataQueryRoute)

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
