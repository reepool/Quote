"""Financial statements, PIT panel, shareholders, valuation, and DCF API routes."""

from datetime import date
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import FileResponse
from typing import (
    Any,
    Dict,
    Optional,
    Union,
)
from ..data_query_contract import DataQueryRoute, invalid_query
from ..security import require_scopes
from ..schemas import (
    FinancialPitCrossSectionResponse,
    ResearchDcfValuationResponse,
    ResearchFinancialProjectionResponse,
    ResearchFinancialStatementsHistoryResponse,
    ResearchFinancialStatementsReadinessResponse,
    ResearchFinancialStatementsResponse,
    ResearchFinancialSummaryResponse,
    ResearchRelativeValuationResponse,
    ResearchShareholderReadinessResponse,
    ResearchShareholderSnapshotResponse,
    ResearchValuationHistoryResponse,
    ResearchValuationPercentileResponse,
    ResearchValuationReadinessResponse,
)
from .common import _normalize_optional_query, _query_default, _research_service_target, resolve_pit_panel_store

router = APIRouter(route_class=DataQueryRoute)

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
        return resolve_pit_panel_store().query_cross_section(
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
        return resolve_pit_panel_store().query_panel(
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
        return resolve_pit_panel_store().coverage(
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
        return resolve_pit_panel_store().changes(cursor=cursor, limit=limit)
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
    as_of_date: Optional[str] = Query(None, description="PIT 截止日期 YYYY-MM-DD"),
):
    """获取研究域相对估值。"""
    try:
        policy = {
            key: value
            for key, value in (
                ("max_pe", _query_default(max_pe)),
                ("max_pb", _query_default(max_pb)),
                ("as_of_date", _normalize_optional_query(as_of_date)),
            )
            if value is not None
        }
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
    dependencies=[Depends(require_scopes("write"))],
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
async def get_research_dcf_readiness(
    instrument_id: str,
    valuation_date: Optional[str] = Query(None, description="估值日期 YYYY-MM-DD"),
):
    """获取专业 DCF profile readiness。"""
    try:
        vdate = _normalize_optional_query(valuation_date)
        target = _research_service_target("dcf_orchestration_service", "get_research_dcf_readiness")
        result = await (target(instrument_id, valuation_date=vdate) if vdate is not None else target(instrument_id))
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
