"""Financial statement, shareholder, valuation, and DCF API schemas."""

from datetime import datetime
from typing import Any, Dict, List, Literal, Optional, Union
from pydantic import BaseModel, ConfigDict, Field


class ResearchFinancialSummaryResponse(BaseModel):
    """研究域财务摘要响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    report_date: Optional[str] = Field(None, description="报告期")
    pub_date: Optional[str] = Field(None, description="披露日期")
    fiscal_year: Optional[int] = Field(None, description="财年")
    fiscal_quarter: Optional[int] = Field(None, description="财季")
    currency: str = Field(..., description="货币")
    schema_version: str = Field(..., description="摘要schema版本")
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
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    summary: Optional[Dict[str, Any]] = Field(None, description="标准化摘要详情")


class ResearchShareholderSnapshotResponse(BaseModel):
    """研究域股东摘要快照响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    coverage_status: str = Field(..., description="覆盖语义")
    holder_count: Optional[int] = Field(None, description="最新股东户数")
    holder_count_report_date: Optional[str] = Field(None, description="股东户数对应日期")
    top_holders_report_date: Optional[str] = Field(None, description="前十大股东对应日期")
    top_holders_count: Optional[int] = Field(None, description="已入库的前十大股东数量")
    top_holders_total_ratio: Optional[float] = Field(None, description="前十大合计持股比例")
    control_owner_name: Optional[str] = Field(None, description="控股线索名称")
    control_owner_ratio: Optional[float] = Field(None, description="控股线索持股比例")
    schema_version: str = Field(..., description="schema版本")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    snapshot: Optional[Dict[str, Any]] = Field(None, description="股东摘要详情")


class ResearchShareholderExchangeCoverageResponse(BaseModel):
    """股东域按交易所覆盖情况。"""

    exchange: str = Field(..., description="交易所")
    target_instruments: int = Field(..., description="目标股票数量")
    snapshot_count: int = Field(..., description="已落库股东快照数量")
    coverage_ratio: float = Field(..., description="覆盖率")
    ready: bool = Field(..., description="该交易所是否满足覆盖要求")


class ResearchShareholderScopeCoverageResponse(BaseModel):
    """股东域按 required scope 的覆盖情况。"""

    scope: str = Field(..., description="股东摘要字段范围")
    target_instruments: int = Field(..., description="目标股票数量")
    snapshot_count: int = Field(..., description="该 scope 已覆盖的股票数量")
    coverage_ratio: float = Field(..., description="scope 覆盖率")
    ready: bool = Field(..., description="该 scope 是否满足覆盖要求")


class ResearchShareholderReadinessResponse(BaseModel):
    """研究域股东域 rollout readiness 响应模型。"""

    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    module_enabled: bool = Field(..., description="股东模块是否启用")
    delivery_mode: str = Field(..., description="当前交付模式")
    snapshot_api_requires_mode: Optional[str] = Field(
        None,
        description="开放正式 snapshot API 所需模式",
    )
    snapshot_api_enabled: bool = Field(..., description="当前 snapshot API 门禁是否满足")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    snapshot_total: int = Field(..., description="已落库股东快照总量")
    missing_snapshot_count: int = Field(..., description="仍缺失的股东快照数量")
    complete_required_scope_instrument_count: int = Field(
        0, description="同时满足全部 required scope 的标的数"
    )
    missing_required_scope_count: int = Field(
        0, description="未同时满足全部 required scope 的标的数"
    )
    missing_required_scope_instrument_ids: List[str] = Field(
        default_factory=list, description="未满足完整 required scope 的标的"
    )
    required_scope: List[str] = Field(
        default_factory=list,
        description="rollout 期望覆盖的股东摘要字段范围",
    )
    coverage_status_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 coverage_status 统计",
    )
    source_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 source 统计",
    )
    source_mode_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 source_mode 统计",
    )
    scope_counts: Dict[str, int] = Field(
        default_factory=dict,
        description="按 coverage_scope 统计",
    )
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    latest_data_as_of: Optional[datetime] = Field(None, description="最近数据时间")
    exchange_coverage: List[ResearchShareholderExchangeCoverageResponse] = Field(
        default_factory=list,
        description="按交易所统计的覆盖情况",
    )
    scope_coverage: List[ResearchShareholderScopeCoverageResponse] = Field(
        default_factory=list,
        description="按 required scope 统计的覆盖情况",
    )
    ready_for_paid_high_availability_rollout: bool = Field(
        ...,
        description="是否满足 paid_high_availability rollout 条件",
    )
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchFinancialStatementRawResponse(BaseModel):
    """研究域原始财务报表响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    statement_type: str = Field(..., description="报表类型")
    report_period: str = Field(..., description="报告期")
    publish_date: Optional[str] = Field(None, description="披露日期")
    fiscal_year: Optional[int] = Field(None, description="财年")
    fiscal_quarter: Optional[int] = Field(None, description="财季")
    currency: str = Field(..., description="货币")
    schema_version: str = Field(..., description="原始报表schema版本")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    statement: Optional[Dict[str, Any]] = Field(None, description="原始报表详情")


class ResearchFinancialIndicatorSnapshotResponse(BaseModel):
    """研究域财务指标快照响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    report_period: str = Field(..., description="报告期")
    gross_margin: Optional[float] = Field(None, description="毛利率")
    operating_margin: Optional[float] = Field(None, description="营业利润率")
    net_margin: Optional[float] = Field(None, description="净利率")
    roe: Optional[float] = Field(None, description="净资产收益率")
    roa: Optional[float] = Field(None, description="总资产收益率")
    current_ratio: Optional[float] = Field(None, description="流动比率")
    quick_ratio: Optional[float] = Field(None, description="速动比率")
    asset_liability_ratio: Optional[float] = Field(None, description="资产负债率")
    revenue_per_share: Optional[float] = Field(None, description="每股营业收入")
    operating_cf_to_revenue: Optional[float] = Field(None, description="经营现金流/营业收入")
    operating_cf_to_net_income: Optional[float] = Field(None, description="经营现金流/净利润")
    book_value_per_share: Optional[float] = Field(None, description="每股净资产")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    details: Optional[Dict[str, Any]] = Field(None, description="指标计算详情")


class ResearchFinancialStatementsResponse(BaseModel):
    """研究域完整财务报表组合读模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    report_period: str = Field(..., description="报告期")
    publish_date: Optional[str] = Field(None, description="披露日期")
    fiscal_year: Optional[int] = Field(None, description="财年")
    fiscal_quarter: Optional[int] = Field(None, description="财季")
    currency: str = Field(..., description="货币")
    schema_version: str = Field(..., description="规范化事实schema版本")
    ratios: Dict[str, Optional[float]] = Field(default_factory=dict, description="小数比例")
    units: Dict[str, Optional[str]] = Field(default_factory=dict)
    revenue: Optional[float] = Field(None, description="营业收入")
    gross_profit: Optional[float] = Field(None, description="毛利润")
    operating_profit: Optional[float] = Field(None, description="营业利润")
    pre_tax_profit: Optional[float] = Field(None, description="利润总额")
    net_income: Optional[float] = Field(None, description="净利润")
    operating_cf: Optional[float] = Field(None, description="经营活动现金流净额")
    total_cf: Optional[float] = Field(None, description="现金及现金等价物净增加额")
    total_assets: Optional[float] = Field(None, description="总资产")
    total_liabilities: Optional[float] = Field(None, description="总负债")
    equity: Optional[float] = Field(None, description="净资产")
    current_assets: Optional[float] = Field(None, description="流动资产")
    current_liabilities: Optional[float] = Field(None, description="流动负债")
    inventory: Optional[float] = Field(None, description="存货")
    receivables: Optional[float] = Field(None, description="应收账款")
    fixed_assets: Optional[float] = Field(None, description="固定资产")
    intangible_assets: Optional[float] = Field(None, description="无形资产")
    shares_outstanding: Optional[float] = Field(None, description="总股本")
    source: str = Field(..., description="命中数据源")
    source_mode: str = Field(..., description="命中模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    facts: Optional[Dict[str, Any]] = Field(None, description="财务事实明细")
    indicators: Optional[ResearchFinancialIndicatorSnapshotResponse] = Field(
        None,
        description="派生财务指标快照",
    )
    statements: List[ResearchFinancialStatementRawResponse] = Field(
        default_factory=list,
        description="原始报表分项",
    )
    service_layers: Optional[Dict[str, Any]] = Field(
        None,
        description="可选财务服务分层结果，包括 L1 本地核心、L1.5 行业专项和显式 L3 远程扩展诊断",
    )


class ResearchFinancialProjectionResponse(BaseModel):
    """Sparse scalar summary/projection; extra keys are selected canonical facts."""

    model_config = ConfigDict(extra="allow")
    view: Literal["summary", "full"]
    instrument_id: str
    symbol: str
    exchange: str
    report_period: str
    currency: str
    source: str
    data_available_date: Optional[str] = None
    publish_date: Optional[str] = None
    data_as_of: Optional[datetime] = None
    revenue: Optional[float] = None
    gross_profit: Optional[float] = None
    operating_profit: Optional[float] = None
    pre_tax_profit: Optional[float] = None
    net_income: Optional[float] = None
    operating_cf: Optional[float] = None
    total_cf: Optional[float] = None
    total_assets: Optional[float] = None
    total_liabilities: Optional[float] = None
    equity: Optional[float] = None
    current_assets: Optional[float] = None
    current_liabilities: Optional[float] = None
    inventory: Optional[float] = None
    receivables: Optional[float] = None
    fixed_assets: Optional[float] = None
    intangible_assets: Optional[float] = None
    shares_outstanding: Optional[float] = None
    indicators: Optional[Dict[str, Any]] = None
    ratios: Optional[Dict[str, Optional[float]]] = None
    units: Dict[str, Optional[str]] = Field(default_factory=dict)


class ResearchFinancialStatementsHistoryResponse(BaseModel):
    """研究域多报告期财务报表读模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    period_window: str = Field(..., description="报告期窗口模式")
    rolling_quarters: int = Field(..., description="最近报告期数量上限")
    requested_report_periods: List[str] = Field(
        default_factory=list,
        description="显式请求的报告期",
    )
    report_periods: List[str] = Field(
        default_factory=list,
        description="实际返回的报告期",
    )
    period_count: int = Field(..., description="返回报告期数量")
    items: List[Union[ResearchFinancialProjectionResponse, ResearchFinancialStatementsResponse]] = Field(
        default_factory=list,
        description="逐报告期财务报表数据",
    )


class ResearchValuationHistoryItemResponse(BaseModel):
    """研究域估值历史单点响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    as_of_date: str = Field(..., description="估值日期")
    currency: str = Field(..., description="货币")
    close_price: Optional[float] = Field(None, description="收盘价")
    market_cap: Optional[float] = Field(None, description="估算总市值")
    float_market_cap: Optional[float] = Field(None, description="估算流通市值")
    pe_ratio: Optional[float] = Field(None, description="市盈率")
    pb_ratio: Optional[float] = Field(None, description="市净率")
    ps_ratio: Optional[float] = Field(None, description="市销率")
    pe_static: Optional[float] = Field(None, description="静态市盈率")
    pe_ttm: Optional[float] = Field(None, description="TTM 市盈率")
    pe_forward: Optional[float] = Field(None, description="前瞻市盈率")
    pb_mrq: Optional[float] = Field(None, description="最近报告期市净率")
    ps_static: Optional[float] = Field(None, description="静态市销率")
    ps_ttm: Optional[float] = Field(None, description="TTM 市销率")
    ps_forward: Optional[float] = Field(None, description="前瞻市销率")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    source: str = Field(..., description="来源标识")
    source_mode: str = Field(..., description="来源模式")
    data_as_of: datetime = Field(..., description="数据快照时间")
    ingestion_run_id: Optional[int] = Field(None, description="采集运行ID")
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    details: Optional[Dict[str, Any]] = Field(None, description="估值计算详情")


class ResearchValuationHistoryResponse(BaseModel):
    """研究域估值历史响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    data_points: int = Field(..., description="时间序列点数")
    window_start: str = Field(..., description="窗口起点")
    window_end: str = Field(..., description="窗口终点")
    items: List[ResearchValuationHistoryItemResponse] = Field(
        default_factory=list,
        description="估值历史序列",
    )


class ResearchValuationPercentileMetricResponse(BaseModel):
    """研究域估值历史分位单指标响应模型。"""

    metric: str = Field(..., description="估值指标口径")
    status: str = Field(..., description="指标计算状态")
    current_value: Optional[float] = Field(None, description="当前估值值")
    sample_count: int = Field(..., description="有效样本数")
    required_min_points: int = Field(..., description="最小样本数要求")
    percentile_rank: Optional[float] = Field(None, description="历史分位排名")
    positive_only_percentile_rank: Optional[float] = Field(
        None,
        description="正值样本历史分位排名",
    )
    metric_min: Optional[float] = Field(None, description="样本最小值")
    metric_max: Optional[float] = Field(None, description="样本最大值")
    metric_median: Optional[float] = Field(None, description="样本中位数")
    metric_p25: Optional[float] = Field(None, description="样本 25 分位")
    metric_p75: Optional[float] = Field(None, description="样本 75 分位")
    window_start: str = Field(..., description="窗口起点")
    window_end: str = Field(..., description="窗口终点")
    negative_sample_count: int = Field(..., description="负值样本数")
    zero_sample_count: int = Field(..., description="零值样本数")
    excluded_count: int = Field(..., description="被排除样本数")
    warnings: List[str] = Field(default_factory=list, description="解释风险提示")
    series: Optional[List[Dict[str, Any]]] = Field(None, description="可选样本序列")


class ResearchValuationPercentileResponse(BaseModel):
    """研究域估值历史分位响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    status: str = Field(..., description="整体计算状态")
    calc_method: str = Field(..., description="分位计算方法")
    calc_version: str = Field(..., description="分位计算版本")
    parameter_hash: str = Field(..., description="分位参数哈希")
    valuation_calc_method: str = Field(..., description="底层估值历史计算方法")
    valuation_calc_version: str = Field(..., description="底层估值历史计算版本")
    valuation_parameter_hash: str = Field(..., description="底层估值历史参数哈希")
    as_of_date: str = Field(..., description="实际使用的估值日期")
    requested_as_of_date: Optional[str] = Field(None, description="请求估值日期")
    quarters: int = Field(..., description="历史窗口季度数")
    window_start: str = Field(..., description="窗口起点")
    window_end: str = Field(..., description="窗口终点")
    min_points: int = Field(..., description="最小样本数要求")
    negative_policy: str = Field(..., description="负值估值处理策略")
    metric_variants: List[str] = Field(
        default_factory=list,
        description="本次计算使用的估值指标口径",
    )
    metrics: Dict[str, ResearchValuationPercentileMetricResponse] = Field(
        default_factory=dict,
        description="分指标历史分位结果",
    )
    warnings: List[str] = Field(default_factory=list, description="整体解释风险提示")


class ResearchRelativeValuationPeerResponse(BaseModel):
    """研究域同行估值行响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    as_of_date: Optional[str] = Field(None, description="估值日期")
    close_price: Optional[float] = Field(None, description="收盘价")
    market_cap: Optional[float] = Field(None, description="估算总市值")
    float_market_cap: Optional[float] = Field(None, description="估算流通市值")
    pe_ratio: Optional[float] = Field(None, description="市盈率")
    pb_ratio: Optional[float] = Field(None, description="市净率")
    ps_ratio: Optional[float] = Field(None, description="市销率")
    pe_static: Optional[float] = Field(None, description="静态市盈率")
    pe_ttm: Optional[float] = Field(None, description="TTM 市盈率")
    pe_forward: Optional[float] = Field(None, description="前瞻市盈率")
    pb_mrq: Optional[float] = Field(None, description="最近报告期市净率")
    ps_static: Optional[float] = Field(None, description="静态市销率")
    ps_ttm: Optional[float] = Field(None, description="TTM 市销率")
    ps_forward: Optional[float] = Field(None, description="前瞻市销率")
    data_as_of: Optional[datetime] = Field(None, description="数据快照时间")


class ResearchRelativeValuationMetricResponse(BaseModel):
    """研究域相对估值单指标摘要。"""

    subject_value: Optional[float] = Field(None, description="标的当前值")
    peer_mean: Optional[float] = Field(None, description="同行均值")
    peer_raw_mean: Optional[float] = Field(None, description="有限原始样本均值，包括负数")
    raw_peer_count: Optional[int] = None
    policy: Dict[str, Any] = Field(default_factory=dict)
    subject_missing_reason: Optional[str] = None
    peer_median: Optional[float] = Field(None, description="同行中位数")
    peer_min: Optional[float] = Field(None, description="同行最小值")
    peer_max: Optional[float] = Field(None, description="同行最大值")
    peer_p25: Optional[float] = Field(None, description="同行 25 分位")
    peer_p75: Optional[float] = Field(None, description="同行 75 分位")
    valid_peer_count: Optional[int] = Field(None, description="有效同行样本数")
    excluded_peer_count: Optional[int] = Field(None, description="被排除同行样本数")
    percentile_rank: Optional[float] = Field(None, description="标的在同行中的分位排名")
    premium_to_median: Optional[float] = Field(None, description="相对中位数溢价率")


class ResearchRelativeValuationResponse(BaseModel):
    """研究域相对估值响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    status: str = Field(..., description="计算状态")
    missing_reason: Optional[str] = Field(None, description="缺失原因")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    benchmark_taxonomy_system: Optional[str] = Field(None, description="基准行业体系")
    benchmark_taxonomy_version: Optional[str] = Field(None, description="基准行业版本")
    benchmark_level: Optional[int] = Field(None, description="基准行业层级")
    benchmark_field: Optional[str] = Field(None, description="基准行业字段")
    benchmark_code: Optional[str] = Field(None, description="基准行业编码")
    benchmark_name: Optional[str] = Field(None, description="基准行业名称")
    benchmark_sw_l2_code: Optional[str] = Field(None, description="申万二级行业编码")
    benchmark_sw_l2_name: Optional[str] = Field(None, description="申万二级行业名称")
    peer_count: int = Field(..., description="同行数量")
    subject_valuation: Optional[ResearchRelativeValuationPeerResponse] = Field(
        None,
        description="标的当前估值",
    )
    benchmark_summary: Dict[str, Optional[ResearchRelativeValuationMetricResponse]] = Field(
        default_factory=dict,
        description="同行基准摘要",
    )
    metric_variants: List[str] = Field(
        default_factory=list,
        description="本次计算使用的估值指标口径",
    )
    diagnostics: Dict[str, Any] = Field(
        default_factory=dict,
        description="相对估值诊断信息",
    )
    industry_index_benchmark: Optional[Dict[str, Any]] = Field(
        None,
        description="申万官方指数分析 benchmark，不参与同行估值分布计算",
    )
    peers: List[ResearchRelativeValuationPeerResponse] = Field(
        default_factory=list,
        description="同行样本",
    )
    as_of_date: Optional[str] = Field(None, description="请求估值时点")
    valuation_date: Optional[str] = Field(None, description="实际估值日期")
    data_available_cutoff: Optional[str] = Field(None, description="数据可得截止日")
    extended_multiples: Dict[str, Any] = Field(
        default_factory=dict,
        description="扩展相对估值指标（EV/EBITDA、EV/EBIT、PCF、P/FCF、股息率、3Y PEG）",
    )
    data_as_of: Optional[datetime] = Field(None, description="数据快照时间")


class ResearchValuationExchangeCoverageResponse(BaseModel):
    """估值历史按交易所覆盖情况。"""

    exchange: str = Field(..., description="交易所")
    target_instruments: int = Field(..., description="目标股票数量")
    valuation_history_count: int = Field(..., description="已有估值历史的股票数量")
    coverage_ratio: float = Field(..., description="覆盖率")
    ready: bool = Field(..., description="该交易所是否满足覆盖要求")


class ResearchValuationRelativeReadinessResponse(BaseModel):
    """估值域内相对估值 readiness 摘要。"""

    require_authoritative: bool = Field(..., description="是否要求 authoritative 行业归属")
    benchmark_level: int = Field(..., description="相对估值比较层级")
    benchmark_field: str = Field(..., description="相对估值比较字段")
    ready: bool = Field(..., description="是否满足相对估值 rollout 条件")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")
    industry_standard_ready: bool = Field(..., description="行业标准层是否满足要求")
    industry_standard_error: Optional[str] = Field(
        None,
        description="行业 readiness 聚合失败原因",
    )


class ResearchValuationReadinessResponse(BaseModel):
    """研究域估值 rollout readiness 响应模型。"""

    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    module_enabled: bool = Field(..., description="估值模块是否启用")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    valuation_history_total: int = Field(..., description="已有估值历史的股票总量")
    missing_valuation_history_count: int = Field(
        ...,
        description="仍缺失估值历史的股票数量",
    )
    valuation_input_total: int = Field(0, description="已有可用估值输入的股票数量")
    missing_valuation_input_count: int = Field(
        0,
        description="仍缺失估值输入的股票数量",
    )
    valuation_inputs: Dict[str, Any] = Field(
        default_factory=dict,
        description="估值输入覆盖与来源摘要",
    )
    valuation_storage: Dict[str, Any] = Field(
        default_factory=dict,
        description="估值域物理存储摘要",
    )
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
    metric_coverage: Dict[str, Any] = Field(
        default_factory=dict,
        description="估值指标口径覆盖情况",
    )
    latest_as_of_date: Optional[str] = Field(None, description="最近估值日期")
    latest_updated_at: Optional[datetime] = Field(None, description="最近更新时间")
    latest_data_as_of: Optional[datetime] = Field(None, description="最近数据时间")
    exchange_coverage: List[ResearchValuationExchangeCoverageResponse] = Field(
        default_factory=list,
        description="按交易所统计的估值历史覆盖情况",
    )
    relative_valuation: ResearchValuationRelativeReadinessResponse = Field(
        ...,
        description="相对估值 rollout readiness",
    )
    financial_statements: Optional[Dict[str, Any]] = Field(
        None,
        description="财务报表 readiness 摘要",
    )
    ready_for_rollout: bool = Field(..., description="估值模块是否满足 rollout 条件")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchFinancialStatementsReadinessResponse(BaseModel):
    """研究域财务报表 rollout readiness 响应模型。"""

    generated_at: datetime = Field(..., description="状态生成时间")
    markets: List[str] = Field(default_factory=list, description="目标市场列表")
    module_enabled: bool = Field(..., description="财务报表模块是否启用")
    target_instrument_count: int = Field(..., description="目标股票池总量")
    target_instruments_by_exchange: Dict[str, int] = Field(
        default_factory=dict,
        description="按交易所统计的目标股票池数量",
    )
    expected_report_periods: List[str] = Field(
        default_factory=list,
        description="应覆盖的报告期",
    )
    readiness: Dict[str, Any] = Field(
        default_factory=dict,
        description="存储层 readiness 明细",
    )
    ready_for_rollout: bool = Field(..., description="是否满足 rollout 条件")
    blockers: List[str] = Field(default_factory=list, description="阻塞原因")


class ResearchDcfScenarioResponse(BaseModel):
    """研究域 DCF 场景响应模型。"""

    model_config = ConfigDict(extra="allow")

    scenario: str = Field(..., description="场景名称")
    growth_rate: Optional[float] = Field(None, description="增长率")
    discount_rate: Optional[float] = Field(None, description="折现率")
    terminal_growth: Optional[float] = Field(None, description="永续增长率")
    equity_value: Optional[float] = Field(None, description="股权价值")
    roe: Optional[float] = Field(None, description="净资产收益率（银行/券商场景）")
    cost_of_equity: Optional[float] = Field(None, description="股权成本（金融场景）")
    implied_pb: Optional[float] = Field(None, description="隐含市净率（金融场景）")
    excess_capital: Optional[float] = Field(None, description="超额资本（券商场景）")
    model_profile: Optional[str] = Field(None, description="场景模型 Profile")
    intrinsic_value_per_share: Optional[float] = Field(None, description="每股内在价值")
    upside_to_last_close: Optional[float] = Field(None, description="相对现价空间")
    projected_cash_flows: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="投影现金流",
    )


class ResearchDcfSensitivityPointResponse(BaseModel):
    """研究域 DCF 敏感性点响应模型。"""

    model_config = ConfigDict(extra="allow")

    growth_rate: Optional[float] = Field(None, description="增长率")
    discount_rate: Optional[float] = Field(None, description="折现率")
    roe: Optional[float] = Field(None, description="净资产收益率（金融场景）")
    cost_of_equity: Optional[float] = Field(None, description="股权成本（金融场景）")
    intrinsic_value_per_share: Optional[float] = Field(None, description="每股内在价值")


class ResearchDcfValuationResponse(BaseModel):
    """研究域 DCF 估值响应模型。"""

    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: str = Field(..., description="交易所")
    calc_method: str = Field(..., description="计算方法")
    calc_version: str = Field(..., description="计算版本")
    parameter_hash: str = Field(..., description="参数哈希")
    input_hash: Optional[str] = Field(None, description="输入哈希")
    status: str = Field(..., description="计算状态")
    missing_reason: Optional[str] = Field(None, description="缺失原因")
    model_profile: Optional[str] = Field(None, description="DCF 模型 Profile")
    model_strategy: Optional[str] = Field(None, description="模型选择策略")
    recommended_model: Optional[str] = Field(None, description="推荐模型")
    selection_confidence: Optional[float] = Field(None, description="模型选择置信度")
    selection_policy: Optional[str] = Field(None, description="模型选择策略说明")
    score_gap: Optional[float] = Field(None, description="候选模型分数差")
    model_suitability_candidates: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="模型适配候选及评分",
    )
    selected_cash_flow_model: Optional[str] = Field(None, description="选择的现金流模型")
    cash_flow_model_selection: Optional[Dict[str, Any]] = Field(
        None,
        description="FCFE/FCFF 选择诊断",
    )
    readiness: Optional[Dict[str, Any]] = Field(None, description="DCF readiness")
    assumptions: Optional[Dict[str, Any]] = Field(None, description="DCF 假设参数")
    valuation_date: Optional[str] = Field(None, description="估值日期")
    data_available_cutoff: Optional[str] = Field(None, description="数据可得日上限")
    base_cash_flow: Optional[float] = Field(None, description="基准现金流")
    base_cash_flow_source: str = Field(..., description="基准现金流来源")
    projection_years: int = Field(..., description="投影年数")
    shares_outstanding: Optional[float] = Field(None, description="总股本")
    latest_close: Optional[float] = Field(None, description="最新收盘价")
    beta: Optional[float] = Field(None, description="DCF 使用的 Beta")
    beta_source: Optional[str] = Field(None, description="Beta 来源")
    beta_benchmark: Optional[Dict[str, Any]] = Field(None, description="Beta 基准信息")
    enterprise_value: Optional[float] = Field(None, description="企业价值")
    equity_value: Optional[float] = Field(None, description="股权价值")
    terminal_value: Optional[float] = Field(None, description="终值现值")
    terminal_value_pct: Optional[float] = Field(None, description="终值占比")
    net_debt_adjustment: Optional[Dict[str, Any]] = Field(None, description="净债务调整")
    cyclical_model_diagnostics: Optional[Dict[str, Any]] = Field(
        None,
        description="周期行业 DCF 商品、利润率和期货诊断",
    )
    business_profile_context: Optional[Dict[str, Any]] = Field(
        None,
        description="时点化公司业务画像、行业默认、商品暴露及模型评分",
    )
    forecast_rows: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="显式预测行",
    )
    scenarios: List[ResearchDcfScenarioResponse] = Field(
        default_factory=list,
        description="DCF 场景结果",
    )
    sensitivity: List[ResearchDcfSensitivityPointResponse] = Field(
        default_factory=list,
        description="DCF 敏感性矩阵点集",
    )
    diagnostics: Optional[Dict[str, Any]] = Field(None, description="诊断信息")
    warnings: List[str] = Field(default_factory=list, description="风险提示")
    lineage: Optional[Dict[str, Any]] = Field(None, description="输入与参数 lineage")
    model_comparison: Optional[Dict[str, Any]] = Field(None, description="模型对比结果")
    workbook: Optional[Dict[str, Any]] = Field(None, description="工作簿 artifact 信息")
    cache_info: Optional[Dict[str, Any]] = Field(None, description="bounded DCF run cache 信息")
    research_mode: Optional[bool] = Field(None, description="是否研究模式")
