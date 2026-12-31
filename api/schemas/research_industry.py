"""Industry taxonomy, mapping, index analysis, and risk-free rate API schemas."""

from datetime import date, datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class ResearchIndustryMembershipResponse(BaseModel):
    """研究域行业归属响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_code: str = Field(..., description="行业编码")
    industry_name: str = Field(..., description="行业名称")
    industry_level: int = Field(..., description="行业层级")
    parent_code: Optional[str] = Field(None, description="父级行业编码")
    mapping_status: str = Field(..., description="行业映射状态")
    effective_date: Optional[str] = Field(None, description="行业纳入生效日期")
    source_classification: Optional[str] = Field(None, description="来源分类口径")
    source_industry_name: Optional[str] = Field(None, description="来源行业名称")
    sw_l1_code: Optional[str] = Field(None, description="申万一级行业编码")
    sw_l1_name: Optional[str] = Field(None, description="申万一级行业名称")
    sw_l2_code: Optional[str] = Field(None, description="申万二级行业编码")
    sw_l2_name: Optional[str] = Field(None, description="申万二级行业名称")
    sw_l3_code: Optional[str] = Field(None, description="申万三级行业编码")
    sw_l3_name: Optional[str] = Field(None, description="申万三级行业名称")
    sw_l1_index_code: Optional[str] = Field(None, description="申万一级指数代码")
    sw_l2_index_code: Optional[str] = Field(None, description="申万二级指数代码")
    sw_l3_index_code: Optional[str] = Field(None, description="申万三级指数代码")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    membership: Optional[Dict[str, Any]] = Field(None, description="标准化归属详情")


class RiskFreeRateSeriesMeta(BaseModel):
    """无风险利率序列定义 (REQ-13)。"""
    series_id: str = Field(..., description="序列标识")
    name: Optional[str] = Field(None, description="序列名称")
    rate_type: Optional[str] = Field(None, description="利率类型, 如 china_treasury_yield / shibor")
    tenor: Optional[str] = Field(None, description="期限, 如 10Y/3M/ON")
    currency: Optional[str] = Field(None, description="币种")
    unit: Optional[str] = Field(None, description="单位, 如 percent_annual")
    frequency: Optional[str] = Field(None, description="频率")
    timezone: Optional[str] = Field(None, description="时区")
    source_profile: Optional[str] = Field(None, description="来源画像")
    source: Optional[str] = Field(None, description="数据来源")
    data_as_of: Optional[str] = Field(None, description="数据截止")
    data_as_of_quality: Optional[str] = Field(None, description="observed_fetch_time或unknown_historical")
    last_observation_date: Optional[str] = Field(None, description="不受查询区间影响的最新观测日")


class RiskFreeRateObservation(BaseModel):
    """无风险利率观测值 (REQ-13)。"""
    observation_date: str = Field(..., description="观测日 (YYYY-MM-DD)")
    value: Optional[float] = Field(None, description="利率值")
    source: Optional[str] = Field(None, description="数据来源")
    data_as_of: Optional[str] = Field(None, description="数据截止")
    revision_id: Optional[str] = Field("latest", description="修订标识")
    source_profile: Optional[str] = Field(None, description="来源身份，与日期共同区分观测")
    data_as_of_quality: Optional[str] = Field(None)
    revision_kind: str = Field("overwrite_slot", description="latest是覆盖槽位，不承诺历史vintage")


class RiskFreeRateResponse(BaseModel):
    """无风险利率序列响应 (REQ-13)。无数据时 observations 为空。"""
    series_id: str = Field(..., description="序列标识")
    series: Optional[RiskFreeRateSeriesMeta] = Field(None, description="序列定义 (可能为 null)")
    total: int = Field(0, description="观测值数量")
    returned_records: int = Field(0)
    total_available: int = Field(0, description="日期过滤后、分页前数量")
    first_date: Optional[str] = None
    last_date: Optional[str] = None
    order: str = "desc"
    limit: int = 100
    offset: int = 0
    truncated: bool = False
    next_offset: Optional[int] = None
    observations: List[RiskFreeRateObservation] = Field(
        default_factory=list, description="按order稳定排列的当前页观测值"
    )


class RiskFreeRateSeriesListResponse(BaseModel):
    """无风险利率序列列表响应 (REQ-13)。"""
    total: int = Field(0, description="序列数量")
    series: List[RiskFreeRateSeriesMeta] = Field(default_factory=list, description="序列定义列表")


class ResearchIndustryMembershipAsOfResponse(BaseModel):
    """研究域行业归属时点化响应 (REQ-07.2)。

    基于官方分类变更留痕, 返回 as_of_date 当日生效的分类与区间。
    """
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[str] = Field(None, description="交易所")
    taxonomy_system: Optional[str] = Field(None, description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    official_industry_code: Optional[str] = Field(None, description="官方行业编码")
    as_of_date: str = Field(..., description="查询时点 (YYYY-MM-DD)")
    effective_date: Optional[str] = Field(None, description="该分类区间起 (生效日)")
    expiry_date: Optional[str] = Field(None, description="该分类区间止 (下一次变更日; null=至今)")
    source: Optional[str] = Field(None, description="数据来源")
    source_mode: Optional[str] = Field(None, description="命中模式")
    official_update_time: Optional[str] = Field(None, description="官方更新时间")
    created_at: Optional[str] = Field(None, description="创建时间")
    updated_at: Optional[str] = Field(None, description="更新时间")
    classification: Optional[Dict[str, Any]] = Field(None, description="官方分类详情")


class ResearchIndustryTaxonomyNodeResponse(BaseModel):
    """研究域行业 taxonomy 节点响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_code: str = Field(..., description="行业编码")
    industry_name: str = Field(..., description="行业名称")
    industry_level: int = Field(..., description="行业层级")
    parent_code: Optional[str] = Field(None, description="父级行业编码")
    sw_index_code: Optional[str] = Field(None, description="申万指数代码")
    aliases: Dict[str, Any] = Field(default_factory=dict, description="行业别名与源代码")
    source_classification: Optional[str] = Field(None, description="来源分类口径")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    is_active: bool = Field(..., description="节点是否有效")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")


class ResearchIndustryTaxonomyResponse(BaseModel):
    """研究域行业 taxonomy 列表响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_level: Optional[int] = Field(None, description="行业层级过滤")
    parent_code: Optional[str] = Field(None, description="父级行业编码过滤")
    industry_code: Optional[str] = Field(None, description="行业编码过滤")
    sw_index_code: Optional[str] = Field(None, description="申万指数代码过滤")
    active_only: bool = Field(..., description="是否只返回有效节点")
    limit: int = Field(..., description="返回数量限制")
    offset: int = Field(..., description="偏移量")
    total: int = Field(..., description="符合条件的总记录数")
    items: List[ResearchIndustryTaxonomyNodeResponse] = Field(
        default_factory=list,
        description="行业 taxonomy 节点列表",
    )


class ResearchIndustryComponentSetResponse(BaseModel):
    """研究域行业成分集响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_code: str = Field(..., description="行业编码")
    component_count: int = Field(..., description="成分数量")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    built_at: datetime = Field(..., description="缓存构建时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    symbols: Optional[List[str]] = Field(None, description="成分股票代码列表")


class ResearchIndustryComponentSetsResponse(BaseModel):
    """研究域行业成分集列表响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_code: Optional[str] = Field(None, description="行业编码过滤")
    sw_index_code: Optional[str] = Field(None, description="申万指数代码过滤")
    resolved_industry_code: Optional[str] = Field(None, description="解析后的行业编码")
    missing_reason: Optional[str] = Field(None, description="空结果原因")
    max_age_days: Optional[int] = Field(None, description="最大缓存年龄（天）")
    include_symbols: bool = Field(..., description="是否包含成分股票列表")
    limit: int = Field(..., description="返回数量限制")
    offset: int = Field(..., description="偏移量")
    total: int = Field(..., description="符合条件的总记录数")
    items: List[ResearchIndustryComponentSetResponse] = Field(
        default_factory=list,
        description="行业成分集列表",
    )


class ResearchIndustryIndexAnalysisItemResponse(BaseModel):
    """申万行业指数分析日度记录响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    sw_index_code: str = Field(..., description="申万指数代码")
    trade_date: date = Field(..., description="交易日期")
    sw_index_name: str = Field(..., description="申万指数名称")
    index_type: Optional[str] = Field(None, description="指数分类")
    close_index: Optional[float] = Field(None, description="收盘指数")
    bargain_volume: Optional[float] = Field(None, description="成交量，单位：亿股")
    markup: Optional[float] = Field(None, description="涨跌幅，单位：百分数值")
    turnover_rate: Optional[float] = Field(None, description="换手率，单位：百分数值")
    pe: Optional[float] = Field(None, description="市盈率")
    pb: Optional[float] = Field(None, description="市净率")
    mean_price: Optional[float] = Field(None, description="均价")
    bargain_sum_rate: Optional[float] = Field(None, description="成交额占比，单位：百分数值")
    negotiable_share_sum: Optional[float] = Field(None, description="流通市值合计，单位：亿元")
    average_negotiable_share_sum: Optional[float] = Field(None, description="平均流通市值，单位：亿元")
    dividend_yield: Optional[float] = Field(None, description="股息率，单位：百分数值")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    raw_payload: Optional[Dict[str, Any]] = Field(None, description="原始载荷")


class ResearchIndustryIndexAnalysisResponse(BaseModel):
    """申万行业指数分析列表响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    sw_index_code: Optional[str] = Field(None, description="申万指数代码过滤")
    index_type: Optional[str] = Field(None, description="指数分类过滤")
    trade_date: Optional[date] = Field(None, description="交易日期过滤")
    start_date: Optional[date] = Field(None, description="开始日期过滤")
    end_date: Optional[date] = Field(None, description="结束日期过滤")
    include_payload: bool = Field(..., description="是否包含原始载荷")
    limit: int = Field(..., description="返回数量限制")
    offset: int = Field(..., description="偏移量")
    total: int = Field(..., description="符合条件的总记录数")
    summary: Dict[str, Any] = Field(default_factory=dict, description="全表摘要")
    field_units: Dict[str, Any] = Field(
        default_factory=dict,
        description="申万指数分析数值字段单位说明",
    )
    items: List[ResearchIndustryIndexAnalysisItemResponse] = Field(
        default_factory=list,
        description="申万行业指数分析记录",
    )


class ResearchIndustryIndexAnalysisBenchmarkResponse(BaseModel):
    """通过 taxonomy alias 查询的申万行业指数分析 benchmark 响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    industry_code: str = Field(..., description="行业编码")
    sw_index_code: Optional[str] = Field(None, description="申万指数代码")
    missing_reason: Optional[str] = Field(None, description="未返回 benchmark 的原因")
    taxonomy_node: ResearchIndustryTaxonomyNodeResponse = Field(
        ...,
        description="taxonomy 节点",
    )
    index_analysis: Optional[ResearchIndustryIndexAnalysisItemResponse] = Field(
        None,
        description="最新申万指数分析记录",
    )


class ResearchIndustryStandardMappingCacheReadinessResponse(BaseModel):
    """严格申万官方映射缓存 readiness 摘要。"""

    total: int = Field(..., description="缓存总行数")
    mapped: int = Field(..., description="已映射官方行业码数量")
    unmapped: int = Field(..., description="未映射官方行业码数量")
    latest_built_at: Optional[datetime] = Field(None, description="最近一次缓存构建时间")
    latest_updated_at: Optional[datetime] = Field(None, description="最近一次缓存更新时间")
    source: Optional[str] = Field(None, description="最近一次缓存构建来源")
    source_mode: Optional[str] = Field(None, description="最近一次缓存构建模式")
    cache_max_age_days: int = Field(..., description="允许的最大缓存年龄（天）")
    minimum_mapping_rows: int = Field(..., description="最小缓存行数阈值")
    minimum_mapped_rows: int = Field(..., description="最小已映射行数阈值")
    fresh: bool = Field(..., description="缓存是否在允许年龄范围内")
    meets_minimum_rows: bool = Field(..., description="是否满足最小缓存行数阈值")
    meets_minimum_mapped_rows: bool = Field(..., description="是否满足最小已映射行数阈值")


class ResearchIndustryStandardCoverageResponse(BaseModel):
    """严格申万层覆盖摘要。"""

    total: int = Field(..., description="总记录数")
    counts: Dict[str, int] = Field(default_factory=dict, description="按状态统计")
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    latest_data_as_of: Optional[datetime] = Field(None, description="最近业务时间")
    meets_target_universe: bool = Field(..., description="是否覆盖当前目标股票池")


class ResearchIndustryStandardExchangeCoverageResponse(BaseModel):
    """按交易所统计的 authoritative 覆盖率。"""

    exchange: str = Field(..., description="交易所")
    target_instruments: int = Field(..., description="目标股票数量")
    authoritative_memberships: int = Field(..., description="authoritative 归属数量")
    coverage_ratio: float = Field(..., description="authoritative 覆盖率")
    ready: bool = Field(..., description="该交易所是否已满足覆盖要求")


class ResearchRelativeValuationReadinessResponse(BaseModel):
    """相对估值 rollout readiness 摘要。"""

    require_authoritative: bool = Field(..., description="是否要求 authoritative 行业归属")
    benchmark_level: int = Field(..., description="相对估值比较层级")
    ready: bool = Field(..., description="是否可进入 rollout")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchIndustryIndexAnalysisReadinessResponse(BaseModel):
    """申万指数分析缓存 readiness 摘要。"""

    enabled: bool = Field(..., description="申万指数分析同步是否启用")
    total: int = Field(..., description="已落库指数分析记录数")
    distinct_index_codes: int = Field(..., description="已覆盖指数代码数量")
    latest_trade_date: Optional[date] = Field(None, description="最新交易日")
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    index_type_counts: Dict[str, Any] = Field(
        default_factory=dict,
        description="按指数分类统计的行数和代码数",
    )


class ResearchIndustryStandardUnmappedBacklogItemResponse(BaseModel):
    """严格申万 readiness 中的未映射 backlog 摘要项。"""

    official_industry_code: str = Field(..., description="官方行业六码")
    best_taxonomy_industry_code: Optional[str] = Field(
        None,
        description="当前最佳候选标准行业编码",
    )
    current_classification_count: int = Field(
        ...,
        description="当前 latest classifications 中受影响的股票数量",
    )
    impacted_exchange_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的当前受影响股票数量",
    )
    sample_instruments: List[str] = Field(
        default_factory=list,
        description="当前受影响标的样本",
    )


class ResearchIndustryStandardUnmappedBacklogSummaryResponse(BaseModel):
    """严格申万 readiness 中的未映射 backlog 汇总。"""

    official_code_total: int = Field(..., description="未映射 official code 总数")
    current_classification_total: int = Field(
        ...,
        description="当前 latest classifications 中受影响的股票总数",
    )
    top_items: List[ResearchIndustryStandardUnmappedBacklogItemResponse] = Field(
        default_factory=list,
        description="高 impact 未映射 official code 样本",
    )


class ResearchIndustryStandardOverrideReviewItemResponse(BaseModel):
    """严格申万 readiness 中的 override review 摘要项。"""

    official_industry_code: str = Field(..., description="官方行业六码")
    review_status: str = Field(..., description="override 审阅状态")
    status_reason: str = Field(..., description="override 审阅状态说明")


class ResearchIndustryStandardOverrideReviewSummaryResponse(BaseModel):
    """严格申万 readiness 中的 override review 汇总。"""

    requires_attention: bool = Field(..., description="override review 是否仍需人工关注")
    configured_override_total: int = Field(..., description="当前配置 override 数量")
    ready_candidate_total: int = Field(..., description="当前 ready candidate 数量")
    applied_override_total: int = Field(..., description="当前已生效 override 数量")
    pending_manual_override_total: int = Field(
        ...,
        description="当前 ready 但未配置的 override 数量",
    )
    status_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="override 审阅状态分布",
    )
    top_items: List[ResearchIndustryStandardOverrideReviewItemResponse] = Field(
        default_factory=list,
        description="需要关注的 override 审阅样本",
    )


class ResearchIndustryStandardReadinessResponse(BaseModel):
    """严格申万标准层与相对估值 rollout readiness 响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    official_mapping_cache: ResearchIndustryStandardMappingCacheReadinessResponse = Field(
        ...,
        description="官方映射缓存状态",
    )
    official_classifications: ResearchIndustryStandardCoverageResponse = Field(
        ...,
        description="official classification 覆盖情况",
    )
    memberships: ResearchIndustryStandardCoverageResponse = Field(
        ...,
        description="标准行业归属覆盖情况",
    )
    unmapped_backlog: ResearchIndustryStandardUnmappedBacklogSummaryResponse = Field(
        ...,
        description="未映射 official-code backlog 摘要",
    )
    override_review: ResearchIndustryStandardOverrideReviewSummaryResponse = Field(
        ...,
        description="official override review 摘要",
    )
    exchange_coverage: List[ResearchIndustryStandardExchangeCoverageResponse] = Field(
        default_factory=list,
        description="按交易所统计的 authoritative 覆盖率",
    )
    industry_standard_ready: bool = Field(..., description="严格申万标准层是否 ready")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")
    relative_valuation: ResearchRelativeValuationReadinessResponse = Field(
        ...,
        description="相对估值 rollout readiness",
    )
    index_analysis: Optional[ResearchIndustryIndexAnalysisReadinessResponse] = Field(
        None,
        description="申万指数分析缓存状态",
    )


class ResearchOfficialIndustryCodeMappingResponse(BaseModel):
    """官方行业码到研究 taxonomy 的映射缓存响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    official_industry_code: str = Field(..., description="官方行业六码")
    best_taxonomy_industry_code: Optional[str] = Field(
        None,
        description="自动推断阶段的最佳候选行业编码",
    )
    mapped_industry_code: Optional[str] = Field(
        None,
        description="最终采用的标准行业编码",
    )
    mapping_status: str = Field(..., description="映射状态")
    mapping_confidence: str = Field(..., description="映射置信度")
    overlap_count: Optional[int] = Field(None, description="成分重叠数量")
    official_symbol_count: Optional[int] = Field(
        None,
        description="官方行业样本股票数量",
    )
    taxonomy_symbol_count: Optional[int] = Field(
        None,
        description="taxonomy 节点样本股票数量",
    )
    precision: Optional[float] = Field(None, description="映射精确率")
    recall: Optional[float] = Field(None, description="映射召回率")
    source: str = Field(..., description="映射来源")
    source_mode: str = Field(..., description="映射来源模式")
    built_at: datetime = Field(..., description="映射构建时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    mapping: Optional[Dict[str, Any]] = Field(None, description="映射详情与审计载荷")


class ResearchOfficialIndustryCodeMappingsResponse(BaseModel):
    """官方行业码映射缓存列表响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    mapping_status: Optional[str] = Field(None, description="映射状态过滤条件")
    source: Optional[str] = Field(None, description="来源过滤条件")
    source_mode: Optional[str] = Field(None, description="来源模式过滤条件")
    max_age_days: Optional[int] = Field(None, description="缓存年龄过滤条件")
    limit: int = Field(..., description="分页大小")
    offset: int = Field(..., description="分页偏移")
    total: int = Field(..., description="过滤后总记录数")
    mapping_status_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="当前 taxonomy/source 维度下的状态汇总",
    )
    items: List[ResearchOfficialIndustryCodeMappingResponse] = Field(
        default_factory=list,
        description="映射缓存行",
    )


class ResearchOfficialIndustryCodeBacklogItemResponse(
    ResearchOfficialIndustryCodeMappingResponse
):
    """官方行业码未映射 backlog 行响应模型。"""

    current_classification_count: int = Field(
        ...,
        description="当前 latest classifications 中受影响的股票数量",
    )
    impacted_exchange_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的当前受影响股票数量",
    )
    sample_instruments: List[str] = Field(
        default_factory=list,
        description="当前受影响标的样本",
    )
    review_priority: str = Field(..., description="人工回修优先级")
    override_candidate_ready: bool = Field(
        ...,
        description="是否值得优先进入 manual override 人工核验",
    )
    override_candidate_reason: str = Field(
        ...,
        description="override-review 信号说明",
    )
    candidate_count: int = Field(..., description="候选数量")
    top_candidate_overlap_gap: Optional[int] = Field(
        None,
        description="top candidate 与第二候选的 overlap 差值",
    )
    manual_override_suggestion: Optional[Dict[str, Any]] = Field(
        None,
        description="可直接转译为 manual_overrides 条目的建议载荷",
    )


class ResearchOfficialIndustryCodeBacklogResponse(BaseModel):
    """官方行业码未映射 backlog 列表响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    source: Optional[str] = Field(None, description="来源过滤条件")
    source_mode: Optional[str] = Field(None, description="来源模式过滤条件")
    max_age_days: Optional[int] = Field(None, description="缓存年龄过滤条件")
    limit: int = Field(..., description="分页大小")
    offset: int = Field(..., description="分页偏移")
    total: int = Field(..., description="过滤后 backlog 总行数")
    current_classification_total: int = Field(
        ...,
        description="过滤后 backlog 当前影响的股票总数",
    )
    override_candidate_total: int = Field(
        ...,
        description="过滤后值得优先人工核验的 backlog 行数量",
    )
    review_priority_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="过滤后 backlog 的优先级分布",
    )
    items: List[ResearchOfficialIndustryCodeBacklogItemResponse] = Field(
        default_factory=list,
        description="未映射 backlog 行",
    )


class ResearchOfficialMappingOverrideCandidatesResponse(BaseModel):
    """official manual-override 候选导出响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    source: Optional[str] = Field(None, description="来源过滤条件")
    source_mode: Optional[str] = Field(None, description="来源模式过滤条件")
    max_age_days: Optional[int] = Field(None, description="缓存年龄过滤条件")
    limit: int = Field(..., description="分页大小")
    offset: int = Field(..., description="分页偏移")
    total: int = Field(..., description="导出的 override-ready 候选总数")
    current_classification_total: int = Field(
        ...,
        description="导出的 override-ready 候选当前影响的股票总数",
    )
    override_candidate_total: int = Field(
        ...,
        description="导出的 ready candidate 数量",
    )
    review_priority_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="导出结果的优先级分布",
    )
    manual_overrides: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="可直接转译为 official_mapping.manual_overrides 的配置片段",
    )
    items: List[ResearchOfficialIndustryCodeBacklogItemResponse] = Field(
        default_factory=list,
        description="ready candidate 明细行",
    )


class ResearchOfficialMappingOverrideReviewItemResponse(BaseModel):
    """official override 审阅行响应模型。"""

    official_industry_code: str = Field(..., description="官方六位行业码")
    review_status: str = Field(..., description="审阅状态")
    status_reason: str = Field(..., description="审阅状态说明")
    configured_override: Optional[Dict[str, Any]] = Field(
        None,
        description="当前配置中的 manual_override 条目",
    )
    ready_candidate: Optional[Dict[str, Any]] = Field(
        None,
        description="当前 ready candidate 导出的 override 建议",
    )
    applied_override: Optional[Dict[str, Any]] = Field(
        None,
        description="当前 mapping cache 中实际生效的 manual_override 记录",
    )


class ResearchOfficialMappingOverrideReviewResponse(BaseModel):
    """official override 审阅视图响应模型。"""

    taxonomy_system: str = Field(..., description="内部行业体系标识")
    taxonomy_version: Optional[str] = Field(None, description="行业体系版本")
    source: Optional[str] = Field(None, description="来源过滤条件")
    source_mode: Optional[str] = Field(None, description="来源模式过滤条件")
    max_age_days: Optional[int] = Field(None, description="缓存年龄过滤条件")
    attention_only: bool = Field(False, description="是否仅返回 attention 状态")
    review_status: List[str] = Field(
        default_factory=list,
        description="当前应用的 review_status 过滤条件",
    )
    configured_override_total: int = Field(
        ...,
        description="当前配置中的 manual_override 条目数",
    )
    ready_candidate_total: int = Field(
        ...,
        description="当前 ready candidate 数量",
    )
    applied_override_total: int = Field(
        ...,
        description="当前 mapping cache 中已生效 manual_override 数量",
    )
    pending_manual_override_total: int = Field(
        ...,
        description="当前 ready 但尚未配置的 manual_override 数量",
    )
    status_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="审阅状态分布",
    )
    pending_manual_overrides: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="ready but not configured 的 manual_overrides 配置片段",
    )
    items: List[ResearchOfficialMappingOverrideReviewItemResponse] = Field(
        default_factory=list,
        description="审阅行明细",
    )
