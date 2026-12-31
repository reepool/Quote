"""Company profile, overview, analyst, report, event, beta, risk, technical, and FX API schemas."""

from datetime import datetime
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field
from .financials import ResearchFinancialSummaryResponse
from .research_industry import ResearchIndustryMembershipResponse


class ResearchCompanyProfileResponse(BaseModel):
    """研究域公司档案响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    company_name: str = Field(..., description="公司全称")
    short_name: str = Field(..., description="公司简称")
    exchange: str = Field(..., description="交易所")
    market: Optional[str] = Field(None, description="市场标识")
    listed_date: Optional[str] = Field(None, description="上市日期")
    industry_raw: Optional[str] = Field(None, description="原始行业字段")
    sector_raw: Optional[str] = Field(None, description="原始板块字段")
    status: Optional[str] = Field(None, description="上市状态")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    profile: Optional[Dict[str, Any]] = Field(None, description="标准化快照详情")
    shareholder_context: Optional[Dict[str, Any]] = Field(
        None, description="本地股东快照与控制权历史的时点投影"
    )


class ResearchAnnualReportAssetLineage(BaseModel):
    """Nullable shared annual-report lineage exposed by company-profile reads."""

    asset_id: Optional[str] = None
    asset_availability: Literal[
        "local_valid",
        "metadata_only",
        "missing",
        "ambiguous",
        "corrupt",
        "superseded",
        "blocked",
    ]
    effective_decision_state: Optional[
        Literal["current", "provisional", "ambiguous", "blocked", "withdrawn"]
    ] = None
    source: Optional[str] = None
    source_announcement_id: Optional[str] = None
    filing_id: Optional[str] = None
    attachment_id: Optional[str] = None
    observation_version: Optional[str] = None
    version_available_at: Optional[str] = None
    fiscal_year: Optional[int] = None
    report_period: Optional[str] = None
    published_at: Optional[str] = None
    variant: Optional[Literal["original", "correction"]] = None
    content_hash: Optional[str] = None
    content_length: Optional[int] = None
    content_url: Optional[str] = None
    integrity: Optional[str] = None
    canonical_source_filing: Optional[Dict[str, Any]] = None
    equivalent_source_filings: List[Dict[str, Any]] = Field(default_factory=list)
    canonical_projection_policy_version: Optional[str] = None
    evidence_set_hash: Optional[str] = None


class ResearchBusinessProfileSourceAssets(BaseModel):
    annual_report_asset: Optional[ResearchAnnualReportAssetLineage] = None


class ResearchBusinessProfileConsumerProcessingStatus(BaseModel):
    consumer: Literal["business_profile"] = "business_profile"
    processing_status: Literal[
        "not_started", "queued", "processing", "current", "stale", "failed"
    ]
    consumer_result_state: Literal["current", "stale", "reprocessing"]
    parser_version: Optional[str] = None
    reason_code: Optional[str] = None
    updated_at: Optional[str] = None


class ResearchCompanySpecificBusinessProfile(BaseModel):
    """Company-specific facts currently exposed by the governed profile."""

    business_regime: Optional[Dict[str, Any]] = None
    segments: List[Dict[str, Any]] = Field(default_factory=list)
    operating_facts: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="Authoritative complete collection of disclosed measurements",
    )
    activities: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="Business actions; value/unit are compatibility projections only",
    )
    value_chain_roles: List[Dict[str, Any]] = Field(default_factory=list)
    supply_chain_relationships: List[Dict[str, Any]] = Field(default_factory=list)
    commodity_exposure_facts: List[Dict[str, Any]] = Field(default_factory=list)
    commodity_exposures: List[Dict[str, Any]] = Field(default_factory=list)

    class Config:
        extra = "allow"


class ResearchBusinessProfileMeasurementContract(BaseModel):
    """Measurement authority and activity-link compatibility contract."""

    contract_version: Literal["business_profile_measurements.v1"] = (
        "business_profile_measurements.v1"
    )
    authoritative_measurements_path: Literal[
        "company_specific_profile.operating_facts"
    ] = "company_specific_profile.operating_facts"
    activity_measurement_role: Literal["compatibility_projection"] = (
        "compatibility_projection"
    )
    operating_fact_activity_link_field: Literal["metadata.source_activity_id"] = (
        "metadata.source_activity_id"
    )
    operating_fact_count: int = Field(0, ge=0)
    activity_derived_operating_fact_count: int = Field(0, ge=0)
    linked_activity_derived_operating_fact_count: int = Field(0, ge=0)
    standalone_operating_fact_count: int = Field(0, ge=0)
    linkage_status: Literal[
        "not_applicable", "linked", "partially_linked", "unlinked"
    ] = "not_applicable"


class ResearchCompanyBusinessProfileResponse(BaseModel):
    """公司业务画像治理上下文。"""

    schema_version: str = Field(..., description="画像结构版本")
    status: str = Field(..., description="画像就绪状态")
    market_link_status: str = Field(
        "not_applicable",
        description="商品暴露行情链接状态，不决定画像是否就绪",
    )
    instrument_id: str = Field(..., description="交易品种ID")
    data_available_cutoff: str = Field(..., description="数据可得日截止")
    industry_default_profile: Dict[str, Any] = Field(default_factory=dict)
    company_specific_profile: ResearchCompanySpecificBusinessProfile = Field(
        default_factory=ResearchCompanySpecificBusinessProfile
    )
    measurement_contract: ResearchBusinessProfileMeasurementContract = Field(
        default_factory=ResearchBusinessProfileMeasurementContract,
        description="Operating-fact authority and activity compatibility linkage",
    )
    segment_profiles: List[Dict[str, Any]] = Field(default_factory=list)
    approved_exposures: List[Dict[str, Any]] = Field(default_factory=list)
    candidate_exposures: List[Dict[str, Any]] = Field(default_factory=list)
    candidate_facts: Dict[str, List[Dict[str, Any]]] = Field(default_factory=dict)
    exceptions: List[Dict[str, Any]] = Field(default_factory=list)
    profile_lifecycle: Dict[str, Any] = Field(
        default_factory=dict,
        description="业务 regime、画像变更事件及双时点历史",
    )
    executable_exposure_mappings: List[Dict[str, Any]] = Field(default_factory=list)
    model_scores: Dict[str, Any] = Field(default_factory=dict)
    model_recommendation: str = Field(..., description="行业/公司/双模型建议")
    conflicts: List[Dict[str, Any]] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    profile_version: str = Field(..., description="画像版本")
    lineage_hash: str = Field(..., description="画像血缘哈希")
    readiness: Dict[str, Any] = Field(default_factory=dict)
    source_assets: Optional[ResearchBusinessProfileSourceAssets] = None
    consumer_processing_status: Optional[
        ResearchBusinessProfileConsumerProcessingStatus
    ] = None
    deprecation_notice: Optional[str] = None
    replacement_endpoint: Optional[str] = None


class ResearchCompanyBusinessProfileHistoryResponse(BaseModel):
    """公司业务画像历史事实。"""

    status: str
    instrument_id: str
    history: Dict[str, List[Dict[str, Any]]] = Field(default_factory=dict)
    deprecation_notice: Optional[str] = None
    replacement_endpoint: Optional[str] = None


class ResearchCompanyCommodityExposureResponse(BaseModel):
    """公司商品暴露与可执行映射。"""

    status: str
    market_link_status: str = Field(
        "not_applicable",
        description="商品暴露行情链接状态，不决定画像是否就绪",
    )
    instrument_id: str
    data_available_cutoff: str
    approved_exposures: List[Dict[str, Any]] = Field(default_factory=list)
    candidate_exposures: List[Dict[str, Any]] = Field(default_factory=list)
    approved_exposure_facts: List[Dict[str, Any]] = Field(default_factory=list)
    candidate_exposure_facts: List[Dict[str, Any]] = Field(default_factory=list)
    exceptions: List[Dict[str, Any]] = Field(default_factory=list)
    executable_exposure_mappings: List[Dict[str, Any]] = Field(default_factory=list)
    industry_default_profile: Dict[str, Any] = Field(default_factory=dict)
    conflicts: List[Dict[str, Any]] = Field(default_factory=list)
    readiness: Dict[str, Any] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)
    profile_version: Optional[str] = None
    lineage_hash: Optional[str] = None
    deprecation_notice: Optional[str] = None
    replacement_endpoint: Optional[str] = None


class ResearchBusinessProfileReviewQueueResponse(BaseModel):
    """待复核业务画像事实清单。"""

    status: str
    row_count: int
    candidate_count: int = 0
    machine_rework_count: int = 0
    quick_review_count: int = 0
    deep_review_count: int = 0
    rows: List[Dict[str, Any]] = Field(default_factory=list)
    deprecation_notice: Optional[str] = None
    replacement_endpoint: Optional[str] = None


class ResearchMetadataExchangeCoverageResponse(BaseModel):
    """研究元数据按交易所覆盖情况。"""

    exchange: str = Field(..., description="交易所")
    target_instruments: int = Field(..., description="目标股票数量")
    instrument_count: int = Field(..., description="已覆盖股票数量")
    coverage_ratio: float = Field(..., description="覆盖率")
    ready: bool = Field(..., description="该交易所是否满足覆盖要求")


class ResearchMetadataDomainReadinessResponse(BaseModel):
    """单个研究元数据域 rollout readiness。"""

    domain: str = Field(..., description="研究元数据域")
    module_enabled: bool = Field(..., description="模块是否启用")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    instrument_total: int = Field(..., description="已覆盖股票数量")
    row_total: int = Field(..., description="已落库记录总数")
    missing_instrument_count: int = Field(..., description="仍缺失的股票数量")
    source_counts: Dict[str, int] = Field(default_factory=dict, description="按 source 统计")
    source_mode_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 source_mode 统计",
    )
    extra_counts: Dict[str, Dict[str, int]] = Field(
        default_factory=dict,
        description="域内额外分布统计",
    )
    latest_item_date: Optional[str] = Field(None, description="最近业务日期")
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    latest_data_as_of: Optional[datetime] = Field(None, description="最近数据时间")
    exchange_coverage: List[ResearchMetadataExchangeCoverageResponse] = Field(
        default_factory=list,
        description="按交易所统计的覆盖情况",
    )
    ready_for_rollout: bool = Field(..., description="该域是否满足 rollout 条件")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchMetadataReadinessResponse(BaseModel):
    """研究元数据 rollout readiness 响应模型。"""

    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    domain_count: int = Field(..., description="元数据域数量")
    ready_domain_count: int = Field(..., description="已 ready 的元数据域数量")
    ready_for_rollout: bool = Field(..., description="研究元数据是否整体 ready")
    blockers: List[str] = Field(default_factory=list, description="整体阻塞原因")
    domains: List[ResearchMetadataDomainReadinessResponse] = Field(
        default_factory=list,
        description="逐域 readiness 明细",
    )


class ResearchAnalystCoverageResponse(BaseModel):
    """研究域分析师覆盖与一致预期响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    status: str = Field(..., description="状态")
    missing_reason: Optional[str] = Field(None, description="缺失原因")
    as_of_date: str = Field(..., description="快照日期")
    rating_summary: Optional[str] = Field(None, description="评级摘要")
    report_count: Optional[int] = Field(None, description="研报数")
    institution_count: Optional[int] = Field(None, description="覆盖机构数")
    buy_count: Optional[int] = Field(None, description="买入评级数")
    overweight_count: Optional[int] = Field(None, description="增持/推荐评级数")
    neutral_count: Optional[int] = Field(None, description="中性/持有评级数")
    underperform_count: Optional[int] = Field(None, description="减持/回避评级数")
    sell_count: Optional[int] = Field(None, description="卖出评级数")
    eps_fy1: Optional[float] = Field(None, description="FY1 每股收益预测")
    eps_fy2: Optional[float] = Field(None, description="FY2 每股收益预测")
    net_profit_fy1: Optional[float] = Field(None, description="FY1 净利润预测")
    net_profit_fy2: Optional[float] = Field(None, description="FY2 净利润预测")
    pe_fy1: Optional[float] = Field(None, description="FY1 市盈率预测")
    pe_fy2: Optional[float] = Field(None, description="FY2 市盈率预测")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    data_as_of: datetime = Field(..., description="数据时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    forecast: Optional[Dict[str, Any]] = Field(None, description="预测明细")


class ResearchReportItemResponse(BaseModel):
    """研究域研报元数据单条响应模型。"""

    report_id: str = Field(..., description="研报唯一ID")
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    publish_date: str = Field(..., description="发布日期")
    report_title: str = Field(..., description="研报标题")
    institution_name: Optional[str] = Field(None, description="机构名称")
    analyst_name: Optional[str] = Field(None, description="分析师")
    rating: Optional[str] = Field(None, description="评级")
    rating_change: Optional[str] = Field(None, description="评级变化")
    target_price: Optional[float] = Field(None, description="目标价")
    report_url: Optional[str] = Field(None, description="研报链接")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    data_as_of: datetime = Field(..., description="数据时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    report: Optional[Dict[str, Any]] = Field(None, description="研报明细")


class ResearchReportsResponse(BaseModel):
    """研究域研报元数据列表响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    data_points: int = Field(..., description="数据条数")
    window_start: Optional[str] = Field(None, description="窗口开始日期")
    window_end: Optional[str] = Field(None, description="窗口结束日期")
    items: List[ResearchReportItemResponse] = Field(
        default_factory=list,
        description="研报元数据列表",
    )


class ResearchSentimentEventItemResponse(BaseModel):
    """研究域事件/情绪单条响应模型。"""

    event_id: str = Field(..., description="事件唯一ID")
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    event_date: str = Field(..., description="事件日期")
    event_type: str = Field(..., description="事件类型")
    event_subtype: Optional[str] = Field(None, description="事件子类型")
    title: Optional[str] = Field(None, description="事件标题")
    sentiment_score: Optional[float] = Field(None, description="情绪分数")
    severity: Optional[str] = Field(None, description="严重程度")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    data_as_of: datetime = Field(..., description="数据时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    details: Optional[Dict[str, Any]] = Field(None, description="事件详情")


class ResearchSentimentEventsResponse(BaseModel):
    """研究域事件/情绪列表响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    data_points: int = Field(..., description="数据条数")
    window_start: Optional[str] = Field(None, description="窗口开始日期")
    window_end: Optional[str] = Field(None, description="窗口结束日期")
    items: List[ResearchSentimentEventItemResponse] = Field(
        default_factory=list,
        description="事件/情绪列表",
    )


class ResearchBetaResultResponse(BaseModel):
    """研究域 Beta 单条计算结果。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    as_of_date: Optional[str] = Field(None, description="计算截止日期")
    benchmark_family: str = Field(..., description="基准族")
    benchmark_instrument_id: str = Field(..., description="基准标的ID")
    benchmark_name: Optional[str] = Field(None, description="基准名称")
    window_days: int = Field(..., description="Beta窗口天数")
    status: str = Field(..., description="计算状态")
    missing_reason: Optional[str] = Field(None, description="不可用原因")
    beta: Optional[float] = Field(None, description="Beta")
    alpha: Optional[float] = Field(None, description="日频Alpha")
    correlation: Optional[float] = Field(None, description="相关系数")
    r_squared: Optional[float] = Field(None, description="R平方")
    stock_volatility: Optional[float] = Field(None, description="股票年化波动率")
    benchmark_volatility: Optional[float] = Field(None, description="基准年化波动率")
    residual_volatility: Optional[float] = Field(None, description="残差年化波动率")
    tracking_error: Optional[float] = Field(None, description="相对基准主动波动")
    standard_error_beta: Optional[float] = Field(None, description="Beta标准误")
    t_stat_beta: Optional[float] = Field(None, description="Beta t统计量")
    p_value_beta: Optional[float] = Field(None, description="Beta显著性p值")
    quality_flag: Optional[str] = Field(None, description="Beta质量标记")
    interpretation_flags: List[str] = Field(
        default_factory=list,
        description="解释性标记",
    )
    observation_count: int = Field(..., description="有效对齐观测数")
    min_observation_count: int = Field(..., description="最小观测数要求")
    window_start: Optional[str] = Field(None, description="窗口开始日期")
    window_end: Optional[str] = Field(None, description="窗口结束日期")
    stock_adjustment: str = Field(..., description="股票复权口径")
    benchmark_adjustment: str = Field(..., description="基准复权口径")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    diagnostics: Optional[Dict[str, Any]] = Field(None, description="计算诊断")


class ResearchBetaResponse(BaseModel):
    """研究域 Beta 实时计算响应。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    benchmark_family: str = Field(..., description="请求基准族")
    benchmark_instrument_id: Optional[str] = Field(None, description="请求基准标的ID")
    window_days: Optional[int] = Field(None, description="请求窗口；为空时返回默认窗口")
    windows: List[int] = Field(default_factory=list, description="实际计算窗口")
    as_of_date: Optional[str] = Field(None, description="请求计算截止日期")
    data_points: int = Field(..., description="返回结果条数")
    items: List[ResearchBetaResultResponse] = Field(
        default_factory=list,
        description="Beta计算结果",
    )


class ResearchRiskSnapshotResponse(BaseModel):
    """研究域风险快照响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    status: str = Field(..., description="状态")
    missing_reason: Optional[str] = Field(None, description="缺失原因")
    as_of_date: str = Field(..., description="风险日期")
    benchmark_instrument_id: Optional[str] = Field(None, description="基准标的ID")
    volatility_20d: Optional[float] = Field(None, description="20日年化波动率")
    volatility_60d: Optional[float] = Field(None, description="60日年化波动率")
    beta_60d: Optional[float] = Field(None, description="60日 Beta")
    max_drawdown_252d: Optional[float] = Field(None, description="252日最大回撤")
    average_turnover_20d: Optional[float] = Field(None, description="20日平均换手率")
    average_amount_20d: Optional[float] = Field(None, description="20日平均成交额")
    liability_to_asset: Optional[float] = Field(None, description="资产负债率")
    current_ratio: Optional[float] = Field(None, description="流动比率")
    operating_cf_to_net_income: Optional[float] = Field(None, description="经营现金流/净利润")
    negative_event_count_30d: Optional[int] = Field(None, description="30日负面事件数")
    risk_score: Optional[float] = Field(None, description="综合风险分数")
    risk_level: Optional[str] = Field(None, description="风险等级")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    data_as_of: datetime = Field(..., description="数据时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    details: Optional[Dict[str, Any]] = Field(None, description="风险计算细节")


class ResearchSourceSummaryItemResponse(BaseModel):
    """研究域分段来源摘要。"""

    available: bool = Field(..., description="该数据分段是否可用")
    source: Optional[str] = Field(None, description="命中的数据源")
    source_mode: Optional[str] = Field(None, description="命中的来源模式")
    data_as_of: Optional[datetime] = Field(None, description="该分段数据时间")
    missing_reason: Optional[str] = Field(None, description="缺失原因")


class ResearchCompanyOverviewResponse(BaseModel):
    """研究域公司概览响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    market: Optional[str] = Field(None, description="市场标识")
    company_name: Optional[str] = Field(None, description="公司全称")
    short_name: Optional[str] = Field(None, description="公司简称")
    listed_date: Optional[str] = Field(None, description="上市日期")
    industry_raw: Optional[str] = Field(None, description="原始行业字段")
    sector_raw: Optional[str] = Field(None, description="原始板块字段")
    industry_system: Optional[str] = Field(None, description="内部行业体系标识")
    industry_taxonomy_version: Optional[str] = Field(None, description="内部行业体系版本")
    industry_code: Optional[str] = Field(None, description="行业编码")
    industry_name: Optional[str] = Field(None, description="行业名称")
    industry_level: Optional[int] = Field(None, description="行业层级")
    industry_mapping_status: Optional[str] = Field(None, description="行业映射状态")
    sw_l1_code: Optional[str] = Field(None, description="申万一级行业编码")
    sw_l1_name: Optional[str] = Field(None, description="申万一级行业名称")
    sw_l2_code: Optional[str] = Field(None, description="申万二级行业编码")
    sw_l2_name: Optional[str] = Field(None, description="申万二级行业名称")
    sw_l3_code: Optional[str] = Field(None, description="申万三级行业编码")
    sw_l3_name: Optional[str] = Field(None, description="申万三级行业名称")
    status: Optional[str] = Field(None, description="上市状态")
    report_date: Optional[str] = Field(None, description="最新报告期")
    pub_date: Optional[str] = Field(None, description="最新披露日期")
    fiscal_year: Optional[int] = Field(None, description="最新财年")
    fiscal_quarter: Optional[int] = Field(None, description="最新财季")
    currency: Optional[str] = Field(None, description="货币")
    schema_version: Optional[str] = Field(None, description="财务摘要schema版本")
    roe: Optional[float] = Field(None, description="净资产收益率")
    gross_margin: Optional[float] = Field(None, description="毛利率")
    net_margin: Optional[float] = Field(None, description="净利率")
    current_ratio: Optional[float] = Field(None, description="流动比率")
    quick_ratio: Optional[float] = Field(None, description="速动比率")
    liability_to_asset: Optional[float] = Field(None, description="资产负债率")
    yoy_asset: Optional[float] = Field(None, description="总资产同比")
    yoy_equity: Optional[float] = Field(None, description="净资产同比")
    yoy_net_profit: Optional[float] = Field(None, description="净利润同比")
    cfo_to_revenue: Optional[float] = Field(None, description="经营现金流/营业收入")
    cfo_to_net_profit: Optional[float] = Field(None, description="经营现金流/净利润")
    asset_turnover: Optional[float] = Field(None, description="总资产周转率")
    eps: Optional[float] = Field(None, description="每股收益")
    data_as_of: datetime = Field(..., description="概览数据时间")
    source_summary: Dict[str, ResearchSourceSummaryItemResponse] = Field(
        ...,
        description="各分段来源摘要",
    )
    missing_sections: List[str] = Field(
        default_factory=list,
        description="缺失的数据分段",
    )
    company_profile: Optional[ResearchCompanyProfileResponse] = Field(
        None,
        description="公司档案分段详情",
    )
    industry: Optional[ResearchIndustryMembershipResponse] = Field(
        None,
        description="行业归属分段详情",
    )
    financial_summary: Optional[ResearchFinancialSummaryResponse] = Field(
        None,
        description="财务摘要分段详情",
    )


class ResearchTechnicalQuoteSummaryResponse(BaseModel):
    """技术分析所用行情窗口摘要。"""

    quote_source: str = Field(..., description="行情来源")
    data_points: int = Field(..., description="参与计算的K线数量")
    window_start: datetime = Field(..., description="计算窗口开始时间")
    window_end: datetime = Field(..., description="计算窗口结束时间")
    requested_adjustment: str = Field(..., description="请求的复权方式")
    applied_adjustment: str = Field(..., description="实际应用的复权方式")
    latest_quality_score: Optional[float] = Field(None, description="最新质量评分")


class ResearchTechnicalCacheExchangeCoverageResponse(BaseModel):
    """技术指标最新快照按交易所覆盖情况。"""

    exchange: str = Field(..., description="交易所")
    target_instruments: int = Field(..., description="目标股票数量")
    snapshot_count: int = Field(..., description="已覆盖快照股票数量")
    coverage_ratio: float = Field(..., description="覆盖率")
    ready: bool = Field(..., description="该交易所是否满足覆盖要求")


class ResearchTechnicalCacheReadinessResponse(BaseModel):
    """技术指标最新快照缓存 rollout readiness。"""

    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    module_enabled: bool = Field(..., description="技术分析模块是否启用")
    cache_enabled: bool = Field(..., description="最新快照缓存是否启用")
    period: str = Field(..., description="快照周期")
    adjustment: str = Field(..., description="快照复权口径")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    snapshot_total: int = Field(..., description="已覆盖股票数量")
    row_total: int = Field(..., description="已落库快照行数")
    missing_snapshot_count: int = Field(..., description="仍缺失快照的股票数量")
    source_counts: Dict[str, int] = Field(default_factory=dict, description="按 source 统计")
    source_mode_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 source_mode 统计",
    )
    calc_method_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按计算方法统计",
    )
    calc_version_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按计算版本统计",
    )
    status_counts: Dict[str, int] = Field(default_factory=dict, description="按计算状态统计")
    signal_counts: Dict[str, int] = Field(default_factory=dict, description="按信号统计")
    latest_as_of_date: Optional[str] = Field(None, description="最近快照日期")
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    latest_data_as_of: Optional[datetime] = Field(None, description="最近数据时间")
    exchange_coverage: List[ResearchTechnicalCacheExchangeCoverageResponse] = Field(
        default_factory=list,
        description="按交易所统计的覆盖情况",
    )
    ready_for_rollout: bool = Field(..., description="技术快照缓存是否满足 rollout 条件")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchTechnicalSummaryResponse(BaseModel):
    """研究域技术分析摘要响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    data_as_of: datetime = Field(..., description="技术摘要对应时间")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    status: str = Field(..., description="计算状态")
    missing_reason: Optional[str] = Field(None, description="缺失原因")
    signal: str = Field(..., description="技术信号")
    trend_score: Optional[float] = Field(None, description="趋势评分")
    close: Optional[float] = Field(None, description="最新收盘价")
    pct_change_1d: Optional[float] = Field(None, description="1日收益率")
    pct_change_ratio: Optional[float] = Field(None, description="1日收益率，小数比例")
    return_basis: str = Field("adjusted_close_to_close")
    units: Dict[str, Optional[str]] = Field(default_factory=dict)
    pct_change_20d: Optional[float] = Field(None, description="20日收益率")
    sma20: Optional[float] = Field(None, description="20日均线")
    sma60: Optional[float] = Field(None, description="60日均线")
    ema12: Optional[float] = Field(None, description="12日EMA")
    ema26: Optional[float] = Field(None, description="26日EMA")
    macd: Optional[float] = Field(None, description="MACD DIF")
    macd_signal: Optional[float] = Field(None, description="MACD DEA")
    macd_hist: Optional[float] = Field(None, description="MACD柱")
    rsi14: Optional[float] = Field(None, description="14日RSI")
    adx: Optional[float] = Field(None, description="ADX 趋势强度")
    plus_di: Optional[float] = Field(None, description="+DI")
    minus_di: Optional[float] = Field(None, description="-DI")
    stoch_k: Optional[float] = Field(None, description="随机指标 K")
    stoch_d: Optional[float] = Field(None, description="随机指标 D")
    cci: Optional[float] = Field(None, description="CCI")
    williams_r: Optional[float] = Field(None, description="Williams %R")
    boll_upper: Optional[float] = Field(None, description="布林上轨")
    boll_middle: Optional[float] = Field(None, description="布林中轨")
    boll_lower: Optional[float] = Field(None, description="布林下轨")
    atr14: Optional[float] = Field(None, description="14日ATR")
    volume_ratio: Optional[float] = Field(None, description="量比")
    distance_to_sma20: Optional[float] = Field(None, description="相对20日均线偏离")
    distance_to_sma60: Optional[float] = Field(None, description="相对60日均线偏离")
    quote_summary: ResearchTechnicalQuoteSummaryResponse = Field(
        ...,
        description="计算所用行情窗口摘要",
    )


class ResearchTechnicalIndicatorPointResponse(BaseModel):
    """技术指标时间序列点。"""

    time: datetime = Field(..., description="K线时间")
    close: Optional[float] = Field(None, description="收盘价")
    sma20: Optional[float] = Field(None, description="20日均线")
    sma60: Optional[float] = Field(None, description="60日均线")
    ema12: Optional[float] = Field(None, description="12日EMA")
    ema26: Optional[float] = Field(None, description="26日EMA")
    macd: Optional[float] = Field(None, description="MACD DIF")
    macd_signal: Optional[float] = Field(None, description="MACD DEA")
    macd_hist: Optional[float] = Field(None, description="MACD柱")
    rsi14: Optional[float] = Field(None, description="14日RSI")
    adx: Optional[float] = Field(None, description="ADX 趋势强度")
    plus_di: Optional[float] = Field(None, description="+DI")
    minus_di: Optional[float] = Field(None, description="-DI")
    stoch_k: Optional[float] = Field(None, description="随机指标 K")
    stoch_d: Optional[float] = Field(None, description="随机指标 D")
    cci: Optional[float] = Field(None, description="CCI")
    williams_r: Optional[float] = Field(None, description="Williams %R")
    boll_upper: Optional[float] = Field(None, description="布林上轨")
    boll_middle: Optional[float] = Field(None, description="布林中轨")
    boll_lower: Optional[float] = Field(None, description="布林下轨")
    atr14: Optional[float] = Field(None, description="14日ATR")
    volume_ratio: Optional[float] = Field(None, description="量比")
    trend_score: Optional[float] = Field(None, description="趋势评分")
    signal: str = Field(..., description="该时点技术信号")


class ResearchTechnicalIndicatorsResponse(BaseModel):
    """研究域技术指标时间序列响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    requested_adjustment: str = Field(..., description="请求的复权方式")
    applied_adjustment: str = Field(..., description="实际应用的复权方式")
    data_points: int = Field(..., description="返回的序列点数量")
    window_start: datetime = Field(..., description="序列起始时间")
    window_end: datetime = Field(..., description="序列结束时间")
    items: List[ResearchTechnicalIndicatorPointResponse] = Field(
        ...,
        description="技术指标时间序列",
    )


class ResearchFxDictionaryResponse(BaseModel):
    """研究域外汇数据字典响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    currencies: List[Dict[str, Any]] = Field(default_factory=list, description="货币主数据")
    instruments: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="货币对、指数等外汇工具主数据，包含报价方向和 quote_multiplier",
    )
    series: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="外汇序列元数据，包含 source_profile、rate_type 和频率",
    )
    source_manifests: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="来源清单、质量标签和门禁状态",
    )
    derivations: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="交叉汇率、反向汇率等派生规则和 lineage",
    )
    storage: Optional[Dict[str, Any]] = Field(None, description="本地存储信息")

    class Config:
        extra = "allow"


class ResearchFxSeriesResponse(BaseModel):
    """研究域外汇序列响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    active_only: bool = Field(..., description="是否只返回启用序列")
    series: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="外汇序列列表，包含 quote_direction、source_profile 和质量策略",
    )

    class Config:
        extra = "allow"


class ResearchFxRatesResponse(BaseModel):
    """研究域外汇观测值响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    series_id: str = Field(..., description="外汇序列ID")
    observations: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="观测值，包含 observation_date、value、source_profile、quality_flag 和 lineage",
    )
    count: int = Field(..., description="返回观测值数量")
    start_date: Optional[str] = Field(None, description="请求起始日期")
    end_date: Optional[str] = Field(None, description="请求结束日期")
    limit: Optional[int] = Field(None, description="请求返回上限")

    class Config:
        extra = "allow"


class ResearchFxConversionResponse(BaseModel):
    """研究域本地外汇换算响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    success: bool = Field(..., description="是否成功换算")
    from_currency: str = Field(..., description="源币种")
    to_currency: str = Field(..., description="目标币种")
    amount: float = Field(..., description="源币种金额")
    converted_amount: Optional[float] = Field(None, description="目标币种金额")
    rate: Optional[float] = Field(None, description="换算汇率")
    fx_date: Optional[str] = Field(None, description="使用的外汇观测日期")
    conversion_policy: Optional[str] = Field(None, description="直接、反向或派生换算策略")
    source_profile: Optional[str] = Field(None, description="来源口径")
    quality_flag: Optional[str] = Field(None, description="质量标记")
    lineage_hash: Optional[str] = Field(None, description="来源或派生 lineage 哈希")
    blockers: List[str] = Field(default_factory=list, description="阻断原因")
    warnings: List[str] = Field(default_factory=list, description="结构化告警")

    class Config:
        extra = "allow"


class ResearchFxIndicesResponse(BaseModel):
    """研究域外汇指数响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    indices: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="美元指数、贸易加权美元等 currency_index 元数据",
    )
    index_id: Optional[str] = Field(None, description="请求的指数ID")

    class Config:
        extra = "allow"


class ResearchFxIndexObservationsResponse(BaseModel):
    """研究域外汇指数观测值响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    index_id: Optional[str] = Field(None, description="外汇指数 instrument_id")
    series_id: str = Field(..., description="外汇指数序列ID")
    series: Optional[Dict[str, Any]] = Field(None, description="外汇指数序列元数据")
    observations: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="指数观测值，包含 observation_date、value、source_profile、quality_flag 和 lineage",
    )
    count: int = Field(..., description="返回观测值数量")
    start_date: Optional[str] = Field(None, description="请求起始日期")
    end_date: Optional[str] = Field(None, description="请求结束日期")
    limit: Optional[int] = Field(None, description="请求返回上限")
    blockers: List[str] = Field(default_factory=list, description="阻断原因")

    class Config:
        extra = "allow"


class ResearchFxReadinessResponse(BaseModel):
    """研究域外汇数据 readiness 响应模型。"""

    enabled: bool = Field(..., description="外汇数据域是否启用")
    as_of_date: str = Field(..., description="readiness 评估日期")
    status: str = Field(..., description="readiness 状态")
    blockers: List[str] = Field(default_factory=list, description="阻断原因")
    warnings: List[str] = Field(default_factory=list, description="告警")
    coverage: Dict[str, Any] = Field(default_factory=dict, description="覆盖度摘要")
    source_profiles: Dict[str, Any] = Field(default_factory=dict, description="来源状态")
    quality_issues: List[Dict[str, Any]] = Field(default_factory=list, description="质量问题")

    class Config:
        extra = "allow"
