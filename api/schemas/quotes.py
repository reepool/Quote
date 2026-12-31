"""Daily quote, coverage, change-log, and query API schemas."""

from datetime import date, datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from .common import AdjustmentTypeEnum, ExchangeEnum, ReturnFormatEnum


class DailyQuoteResponse(BaseModel):
    """增强日线行情响应模型"""
    time: datetime = Field(..., description="时间")
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")

    # 基本价格数据
    open: float = Field(..., description="开盘价", ge=0)
    high: float = Field(..., description="最高价", ge=0)
    low: float = Field(..., description="最低价", ge=0)
    close: float = Field(..., description="收盘价", ge=0)

    # 成交量和金额
    volume: int = Field(..., description="真实成交股数；兼容别名，请改用volume_raw", ge=0, deprecated=True)
    volume_raw: Optional[int] = Field(None, description="真实成交股数，与复权无关")
    volume_adj: Optional[int] = Field(None, description="按价格复权乘数反向调整的股数")
    currency: Optional[str] = Field(None, description="实际交易币种")
    amount: float = Field(..., description="成交额", ge=0)
    turnover: Optional[float] = Field(None, description="换手率", ge=0)

    # 价格变动
    pre_close: Optional[float] = Field(None, description="前收盘价")
    change: Optional[float] = Field(None, description="涨跌额")
    pct_change: Optional[float] = Field(None, description="百分数；请用pct_change_pct或pct_change_ratio", deprecated=True)
    pct_change_pct: Optional[float] = Field(None, description="涨跌幅，百分数")
    pct_change_ratio: Optional[float] = Field(None, description="涨跌幅，小数比例")
    raw_pre_close: Optional[float] = Field(None, description="原始参考前收价")
    raw_change: Optional[float] = Field(None, description="原始涨跌额")
    price_basis: Optional[str] = Field(None, description="实际价格基准：qfq/hfq/none")
    volume_basis: Optional[str] = Field(None, description="volume的基准：raw")
    return_basis: Optional[str] = Field(None, description="source_reference")
    units: Dict[str, Optional[str]] = Field(default_factory=dict, description="字段路径到实际单位")
    missing_fields: List[str] = Field(default_factory=list)
    missing_reason: Dict[str, str] = Field(default_factory=dict)
    quote_type: Optional[str] = Field(None, description="eod表示最新日线，非实时")
    is_intraday: Optional[bool] = Field(None)
    as_of: Optional[datetime] = Field(None, description="带时区的日线日期标签")
    computed_at: Optional[datetime] = Field(None, description="响应装配时刻")
    created_at: Optional[datetime] = Field(None, description="库内记录创建时刻，不是tick时间")
    updated_at: Optional[datetime] = Field(None)
    staleness_trading_days: Optional[int] = Field(None)
    staleness_reason: Optional[str] = Field(None)
    batch_id_kind: Optional[str] = Field(None, description="已知来源身份或unknown")

    # 交易状态
    tradestatus: int = Field(1, description="交易状态 1=正常 0=停牌")

    # 复权信息
    factor: float = Field(1.0, description="复权因子", ge=0)
    adjustment_type: Optional[AdjustmentTypeEnum] = Field(None, description="复权类型")

    # 数据质量
    is_complete: bool = Field(True, description="数据是否完整")
    quality_score: float = Field(1.0, description="数据质量评分", ge=0, le=1)

    # 源信息
    source: Optional[str] = Field(None, description="数据来源")
    batch_id: Optional[str] = Field(None, description="批次ID")

    class Config:
        from_attributes = True


class DailyQuotePaginationMeta(BaseModel):
    """日线行情分页元数据 (REQ-11.1)"""
    limit: Optional[int] = Field(None, description="本次请求的限制数; None 表示未分页, 返回全量")
    offset: int = Field(0, description="偏移量")
    total_available: int = Field(0, description="过滤后可用总记录数 (分页前)")
    returned_records: int = Field(0, description="本次响应实际返回的记录数")


class DailyQuotesEnvelopeResponse(BaseModel):
    """/quotes/daily 200 响应外层结构 (REQ-04.6 契约化)

    说明:
    - `data` 中每行的字段语义见 `DailyQuoteResponse`。
    - 后复权价 = 原始价 × cumulative_factor(t); 前复权价 = 原始价 × cumulative_factor(t)/cumulative_factor(latest)。
    - `time` 使用 Asia/Shanghai 时区; `volume` 单位为股, `amount` 为成交额(人民币元)。
    - `start_date`/`end_date` 双端包含。
    """
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    name: Optional[str] = Field(None, description="品种名称")
    exchange: Optional[str] = Field(None, description="交易所")
    data: List[DailyQuoteResponse] = Field(default_factory=list, description="日线行情行")
    units: Dict[str, Optional[str]] = Field(default_factory=dict, description="data行字段单位")
    total_records: int = Field(0, description="本次响应返回的记录数")
    start_date: Optional[str] = Field(None, description="查询开始日期 (含)")
    end_date: Optional[str] = Field(None, description="查询结束日期 (含)")
    format: str = Field("json", description="返回格式: pandas/json/csv")
    adjust: str = Field("qfq", description="复权类型: qfq=前复权, hfq=后复权, none=不复权")
    filters: Dict[str, Any] = Field(default_factory=dict, description="生效的过滤条件")
    stats: Optional[Dict[str, Any]] = Field(None, description="统计摘要")
    quality_summary: Optional[Dict[str, Any]] = Field(None, description="质量摘要")
    pagination: Optional[DailyQuotePaginationMeta] = Field(None, description="分页元数据 (REQ-11.1)")
    include_delisted: bool = Field(False, description="本次请求是否允许退市证券 (REQ-01.1)")
    instrument_delisted: bool = Field(False, description="该证券是否已退市 (delisted_date 非空)")
    factor_metadata: Optional[Dict[str, Any]] = Field(
        None, description="复权因子数据集、版本和 fallback 元数据"
    )


class ChangeLogRecordResponse(BaseModel):
    """本地已观测增量变更记录。"""
    sequence_id: int = Field(..., description="单库内只增不减水位")
    domain: str = Field(..., description="变更域, 如 quotes / adjustment_factor")
    dataset: str = Field(..., description="具体数据集")
    change_type: str = Field(..., description="insert / update / delete_marker / invalidate 等")
    business_key: Dict[str, Any] = Field(default_factory=dict, description="域特定业务键")
    instrument_id: Optional[str] = Field(None, description="证券或合约标识")
    series_id: Optional[str] = Field(None, description="序列标识")
    observation_date: Optional[datetime] = Field(None, description="交易日/观测日/as-of date")
    period: Optional[str] = Field(None, description="财报期/月频期等")
    old_hash: Optional[str] = Field(None, description="变更前语义 hash")
    new_hash: Optional[str] = Field(None, description="变更后语义 hash")
    row_version: Optional[int] = Field(None, description="目标业务行版本")
    source: Optional[str] = Field(None, description="数据来源")
    source_mode: Optional[str] = Field(None, description="来源模式")
    source_profile: Optional[str] = Field(None, description="来源口径")
    ingestion_run_id: Optional[str] = Field(None, description="写入运行 ID")
    batch_id: Optional[str] = Field(None, description="批次 ID")
    changed_at: datetime = Field(..., description="平台本地发现变化的时间")


class ChangeLogPageResponse(BaseModel):
    """增量变更分页响应。"""
    since_sequence: int = Field(0, description="请求起始水位, 返回 sequence_id > 该值")
    latest_sequence: int = Field(0, description="当前库最新水位")
    latest_returned_sequence: int = Field(0, description="本页返回的最高水位")
    next_sequence: int = Field(0, description="下一次续拉可使用的水位")
    has_more: bool = Field(False, description="是否还有后续记录")
    limit: int = Field(1000, description="本页限制")
    count: int = Field(0, description="本页记录数")
    changes: List[ChangeLogRecordResponse] = Field(default_factory=list)


class ChangeWatermarkResponse(BaseModel):
    """最新增量水位响应。"""
    domain: Optional[str] = Field(None, description="过滤域")
    dataset: Optional[str] = Field(None, description="过滤数据集")
    latest_sequence: int = Field(0, description="最新水位; 无记录时为 0")
    is_empty: bool = Field(True, description="是否没有任何匹配变更记录")


class DailyCoverageItem(BaseModel):
    """单日行情覆盖率 (REQ-01.3)"""
    date: str = Field(..., description="交易日 (YYYY-MM-DD)")
    exchange: Optional[str] = Field(None, description="交易所过滤")
    instrument_type: Optional[str] = Field(None, description="品种类型过滤")
    listed_count: int = Field(0, description="当日已上市且未退市的证券数 (要求 listed_date 已知)")
    quoted_count: int = Field(0, description="当日库内有行情且 listed_date 已知的证券数 (与 listed_count 同口径)")
    unknown_listed_date_quoted_count: int = Field(
        0, description="当日有行情但 listed_date 未知的证券数 (不计入 coverage_ratio, 单独暴露, 如港股)"
    )
    coverage_ratio: Optional[float] = Field(None, description="quoted_count / listed_count (理论上限 1.0)")


class DailyCoverageResponse(BaseModel):
    """行情覆盖率响应 (REQ-01.3)"""
    total: int = Field(0, description="返回的日期数")
    items: List[DailyCoverageItem] = Field(default_factory=list, description="按日期升序的覆盖率")


class QuoteQueryRequest(BaseModel):
    """增强行情查询请求模型"""
    instrument_id: Optional[str] = Field(None, description="交易品种ID")
    symbol: Optional[str] = Field(None, description="交易代码")
    exchange: Optional[ExchangeEnum] = Field(None, description="交易所")

    # 日期范围
    start_date: datetime = Field(..., description="开始日期")
    end_date: datetime = Field(..., description="结束日期")

    # 过滤器
    tradestatus: Optional[int] = Field(None, description="交易状态过滤")
    is_complete: Optional[bool] = Field(None, description="数据完整性过滤")
    min_volume: Optional[int] = Field(None, description="最小成交量过滤")
    min_quality_score: Optional[float] = Field(None, description="最小质量评分", ge=0, le=1)
    include_suspended: bool = Field(False, description="是否包含停牌数据")

    # 响应格式
    return_format: ReturnFormatEnum = Field(ReturnFormatEnum.PANDAS, description="返回格式: pandas, json, csv")
    include_metadata: bool = Field(False, description="是否包含元数据")
    include_quality: bool = Field(True, description="是否包含质量信息")

    # 分页
    limit: Optional[int] = Field(None, description="限制返回记录数")
    offset: int = Field(0, description="偏移量")

    @model_validator(mode='after')
    def validate_date_range(self) -> 'QuoteQueryRequest':
        if self.start_date and self.end_date and self.end_date < self.start_date:
            raise ValueError("End date must be after start date")
        return self

    @field_validator('start_date', mode='before')
    @classmethod
    def parse_start_date(cls, v):
        if isinstance(v, str) and len(v) == 10:
            return datetime.fromisoformat(v)
        return v

    @field_validator('end_date', mode='before')
    @classmethod
    def parse_end_date(cls, v):
        if isinstance(v, str) and len(v) == 10:
            return datetime.fromisoformat(v)
        return v

    @field_validator('min_quality_score')
    @classmethod
    def validate_quality_score(cls, v):
        if v is not None and (v < 0 or v > 1):
            raise ValueError("Quality score must be between 0 and 1")
        return v


class QuoteQueryResponse(BaseModel):
    """增强行情查询响应模型"""
    instrument_id: str
    symbol: str
    name: Optional[str] = None
    exchange: Optional[str] = None

    # 数据
    data: List[Dict[str, Any]]
    total_records: int

    # 查询参数
    start_date: datetime
    end_date: datetime
    filters: Dict[str, Any] = {}

    # 响应信息
    format: str
    query_time: float = 0.0

    # 统计信息
    stats: Optional[Dict[str, Any]] = None
    metadata: Optional[Dict[str, Any]] = None

    # 质量信息
    quality_summary: Optional[Dict[str, Any]] = None
