"""Instrument and HKEX manual-review API schemas."""

from datetime import date, datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator
from .common import ExchangeEnum, InstrumentStatusEnum, InstrumentTypeEnum


class InstrumentResponse(BaseModel):
    """增强交易品种信息响应模型"""
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    name: str = Field(..., description="品种名称")
    exchange: ExchangeEnum = Field(..., description="交易所")
    type: InstrumentTypeEnum = Field(..., description="品种类型")
    currency: str = Field(..., description="交易货币")

    # 日期信息
    listed_date: Optional[datetime] = Field(None, description="上市日期")
    delisted_date: Optional[datetime] = Field(None, description="退市日期")
    issue_date: Optional[datetime] = Field(None, description="发行日期")

    # 股票特定信息
    industry: Optional[str] = Field(None, description="行业")
    sector: Optional[str] = Field(None, description="板块")
    market: Optional[str] = Field(None, description="市场")

    # 交易规格 (REQ-12) - 主要用于港股; A股/未知时为 null
    lot_size: Optional[int] = Field(None, description="每手股数 (board lot); 未知为 null")
    tick_size: Optional[float] = Field(None, description="最小价位 (tick size); 未知为 null")

    # 交易状态
    status: InstrumentStatusEnum = Field(InstrumentStatusEnum.ACTIVE, description="交易状态")
    is_active: bool = Field(True, description="是否活跃")
    is_st: bool = Field(False, description="是否ST股")
    trading_status: int = Field(1, description="交易状态码")

    
    # 源信息
    source: Optional[str] = Field(None, description="数据来源")
    source_symbol: Optional[str] = Field(None, description="数据源代码")

    # 元数据
    created_at: datetime = Field(..., description="创建时间")
    updated_at: datetime = Field(..., description="更新时间")
    data_version: int = Field(1, description="数据版本")

    @field_validator('type', mode='before')
    @classmethod
    def normalize_instrument_type(cls, v):
        if isinstance(v, str):
            return v.upper()
        return v

    class Config:
        from_attributes = True


class HKEXManualReviewRequest(BaseModel):
    """HKEX manual lifecycle review evidence request."""
    instrument_id: str = Field(..., description="HKEX instrument id or stock code, e.g. 02934.HK or 2934")
    action: str = Field(..., description="Lifecycle conclusion: active, suspended, or delisted")
    effective_date: Optional[date] = Field(None, description="Effective date for the reviewed conclusion")
    reason: str = Field("", description="Short operator review reason")
    evidence_url: str = Field("", description="Official evidence URL")
    reviewed_by: str = Field("", description="Reviewer identifier")
    run_audit_after: bool = Field(False, description="Run audit-only HKEX master sync after appending evidence")


class HKEXManualReviewResponse(BaseModel):
    """HKEX manual review operation response."""
    status: str
    path: str
    entry: Optional[Dict[str, Any]] = None
    total: int = 0
    audit: Optional[Dict[str, Any]] = None


class HKEXManualReviewListResponse(BaseModel):
    """Stored HKEX manual review evidence list."""
    status: str
    path: str
    total: int
    entries: List[Dict[str, Any]]


class HKEXReviewRequiredResponse(BaseModel):
    """Current HKEX master review-required samples."""
    status: str
    mode: str
    review_required: int
    samples: List[Dict[str, Any]]
    warnings: List[str] = Field(default_factory=list)
    errors: List[str] = Field(default_factory=list)


class InstrumentQueryRequest(BaseModel):
    """增强交易品种查询请求模型"""
    exchange: Optional[ExchangeEnum] = Field(None, description="交易所代码")
    type: Optional[InstrumentTypeEnum] = Field(None, description="品种类型")
    industry: Optional[str] = Field(None, description="行业")
    sector: Optional[str] = Field(None, description="板块")
    market: Optional[str] = Field(None, description="市场")
    status: Optional[InstrumentStatusEnum] = Field(None, description="状态")

    # 状态过滤
    is_active: Optional[bool] = Field(None, description="是否活跃")
    is_st: Optional[bool] = Field(None, description="是否ST股")
    trading_status: Optional[int] = Field(None, description="交易状态码")

    # 日期过滤
    listed_after: Optional[date] = Field(None, description="上市日期晚于")
    listed_before: Optional[date] = Field(None, description="上市日期早于")
    delisted_after: Optional[date] = Field(None, description="退市日期晚于")
    delisted_before: Optional[date] = Field(None, description="退市日期早于")

    # 分页和排序
    limit: int = Field(100, description="返回数量限制", ge=1, le=1000)
    offset: int = Field(0, description="偏移量")
    sort_by: str = Field("symbol", description="排序字段")
    sort_order: str = Field("asc", description="排序方向")

    @field_validator('sort_order')
    @classmethod
    def validate_sort_order(cls, v):
        if v not in ['asc', 'desc']:
            raise ValueError("Sort order must be 'asc' or 'desc'")
        return v
