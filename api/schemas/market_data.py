"""Market data management, calendar, gaps, stats, and validation API schemas."""

from datetime import date, datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from .common import ExchangeEnum


class TradingCalendarResponse(BaseModel):
    """交易日历响应模型"""
    id: int
    instrument_id: str
    exchange: str
    date: datetime
    is_trading_day: bool
    reason: Optional[str] = None
    session_type: Optional[str] = None
    source: Optional[str] = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class DataGapResponse(BaseModel):
    """数据缺口响应模型"""
    instrument_id: str = Field(..., description="交易品种ID")
    symbol: str = Field(..., description="交易代码")
    exchange: ExchangeEnum = Field(..., description="交易所")
    gap_start: date = Field(..., description="缺口开始日期")
    gap_end: date = Field(..., description="缺口结束日期")
    gap_days: int = Field(..., description="缺口天数")
    gap_type: str = Field(..., description="缺口类型")
    severity: str = Field(..., description="严重程度")
    recommendation: str = Field(..., description="处理建议")


class DataQualityReportResponse(BaseModel):
    """数据质量报告响应模型"""
    batch_id: str = Field(..., description="批次ID")
    generated_at: datetime = Field(..., description="生成时间")
    total_instruments: int = Field(..., description="总品种数")
    total_quotes: int = Field(..., description="总行情数")
    quality_score: float = Field(..., description="整体质量评分")
    data_gaps_count: int = Field(..., description="数据缺口数量")
    quality_issues_count: int = Field(..., description="质量问题数量")

    # 按严重程度统计
    gaps_by_severity: Dict[str, int] = Field(..., description="按严重程度统计的缺口")

    # 按交易所统计
    gaps_by_exchange: Dict[str, int] = Field(..., description="按交易所统计的缺口")

    # 详细缺口列表
    gaps: List[DataGapResponse] = Field(..., description="详细缺口列表")


class DownloadProgressResponse(BaseModel):
    """增强下载进度响应模型"""
    batch_id: str = Field(..., description="批次ID")
    total_instruments: int = Field(..., description="总品种数")
    processed_instruments: int = Field(..., description="已处理品种数")
    successful_downloads: int = Field(..., description="成功下载数")
    failed_downloads: int = Field(..., description="失败下载数")
    total_quotes: int = Field(..., description="总行情数")

    # 新增字段
    trading_days_processed: int = Field(..., description="已处理交易日数")
    total_trading_days: int = Field(..., description="总交易日数")
    data_gaps_detected: int = Field(..., description="检测到的数据缺口数")
    quality_issues: int = Field(..., description="质量问题数")

    # 进度指标
    progress_percentage: float = Field(..., description="进度百分比")
    success_rate: float = Field(..., description="成功率")
    quality_score: float = Field(..., description="数据质量评分")

    # 时间信息
    elapsed_time: str = Field(..., description="已用时间")
    estimated_remaining_time: Optional[str] = Field(None, description="预计剩余时间")

    # 当前状态
    current_exchange: str = Field(..., description="当前交易所")
    current_batch: int = Field(..., description="当前批次")
    total_batches: int = Field(..., description="总批次数")

    # 错误信息
    recent_errors: List[str] = Field(..., description="最近错误")


class BatchDownloadRequest(BaseModel):
    """增强批量下载请求模型"""
    exchanges: List[ExchangeEnum] = Field(..., description="交易所列表")

    # 日期范围选择
    start_date: Optional[date] = Field(None, description="开始日期")
    end_date: Optional[date] = Field(None, description="结束日期")
    years: Optional[List[int]] = Field(None, description="年份列表")

    # 下载选项
    precise_mode: bool = Field(True, description="精确模式（基于上市日期）")
    resume: bool = Field(True, description="续传模式")
    quality_threshold: float = Field(0.7, description="数据质量阈值", ge=0, le=1)

    # 批处理配置
    batch_size: int = Field(50, description="批次大小", ge=1, le=200)
    max_concurrent: int = Field(3, description="最大并发数", ge=1, le=10)

    # 交易状态过滤
    include_suspended: bool = Field(False, description="包含停牌股票")
    include_delisted: bool = Field(False, description="包含退市股票")

    @field_validator('years')
    @classmethod
    def validate_years(cls, v):
        if v is not None:
            current_year = datetime.now().year
            for year in v:
                if year < 1990 or year > current_year + 1:
                    raise ValueError(f"Year {year} is out of valid range (1990-{current_year + 1})")
        return v

    @model_validator(mode='after')
    def validate_date_range(self) -> 'BatchDownloadRequest':
        if self.start_date and self.end_date and self.end_date < self.start_date:
            raise ValueError("End date must be after start date")
        return self


class DataGapFillRequest(BaseModel):
    """数据缺口填补请求模型"""
    exchange: Optional[ExchangeEnum] = Field(None, description="交易所代码")
    instrument_ids: Optional[List[str]] = Field(None, description="指定股票ID列表")
    severity_filter: Optional[List[str]] = Field(None, description="严重程度过滤")
    gap_type_filter: Optional[List[str]] = Field(None, description="缺口类型过滤")
    max_gap_days: Optional[int] = Field(None, description="最大缺口天数")
    dry_run: bool = Field(False, description="试运行模式")

    @field_validator('severity_filter')
    @classmethod
    def validate_severity_filter(cls, v):
        if v is not None:
            valid_severities = ['low', 'medium', 'high', 'critical']
            invalid_severities = [s for s in v if s not in valid_severities]
            if invalid_severities:
                raise ValueError(f"Invalid severities: {invalid_severities}. Valid: {valid_severities}")
        return v


class DataGapFillResponse(BaseModel):
    """数据缺口填补响应模型"""
    total_gaps_found: int = Field(..., description="发现的总缺口数")
    gaps_to_fill: int = Field(..., description="将要填补的缺口数")
    successfully_filled: int = Field(..., description="成功填补的缺口数")
    failed_to_fill: int = Field(..., description="填补失败的缺口数")
    dry_run: bool = Field(..., description="是否为试运行")
    processing_time: float = Field(..., description="处理时间（秒）")
    details: List[Dict[str, Any]] = Field(..., description="详细处理信息")


class TradingCalendarQueryRequest(BaseModel):
    """交易日历查询请求模型"""
    exchange: ExchangeEnum = Field(..., description="交易所代码")
    start_date: date = Field(..., description="开始日期")
    end_date: date = Field(..., description="结束日期")
    include_weekends: bool = Field(False, description="是否包含周末")
    session_type: Optional[str] = Field(None, description="交易时段类型")

    @model_validator(mode='after')
    def validate_date_range(self) -> 'TradingCalendarQueryRequest':
        if self.start_date and self.end_date and self.end_date < self.start_date:
            raise ValueError("End date must be after start date")
        return self


class DataStatsResponse(BaseModel):
    """增强数据统计响应模型"""
    instruments_count: int = Field(..., description="交易品种总数")
    quotes_count: int = Field(..., description="行情记录总数")
    trading_days_count: int = Field(..., description="交易日总数")

    # 日期范围
    quotes_date_range: Dict[str, datetime] = Field(..., description="行情日期范围")
    trading_calendar_range: Dict[str, datetime] = Field(..., description="交易日历范围")

    # 统计信息
    instruments_by_exchange: Dict[str, int] = Field(..., description="按交易所统计")
    instruments_by_type: Dict[str, int] = Field(..., description="按品种类型统计")
    instruments_by_industry: Dict[str, int] = Field(..., description="按行业统计")

    # 质量统计
    data_quality_summary: Dict[str, Any] = Field(..., description="数据质量摘要")
    gap_summary: Dict[str, Any] = Field(..., description="缺口摘要")

    # 更新信息
    recent_updates: List[Dict[str, Any]] = Field(..., description="最近更新记录")
    last_data_update: Optional[datetime] = Field(None, description="最后数据更新时间")


class DataValidationRequest(BaseModel):
    """数据验证请求模型"""
    exchange: Optional[ExchangeEnum] = Field(None, description="交易所代码")
    instrument_ids: Optional[List[str]] = Field(None, description="指定股票ID列表")
    start_date: date = Field(..., description="开始日期")
    end_date: date = Field(..., description="结束日期")
    validation_type: str = Field("completeness", description="验证类型")
    strict_mode: bool = Field(False, description="严格模式")

    @field_validator('validation_type')
    @classmethod
    def validate_validation_type(cls, v):
        valid_types = ['completeness', 'quality', 'consistency', 'all']
        if v not in valid_types:
            raise ValueError(f"Validation type must be one of {valid_types}")
        return v


class DataValidationResponse(BaseModel):
    """数据验证响应模型"""
    validation_type: str = Field(..., description="验证类型")
    total_instruments_checked: int = Field(..., description="检查的总品种数")
    passed_validations: int = Field(..., description="通过验证的品种数")
    failed_validations: int = Field(..., description="未通过验证的品种数")

    # 详细结果
    validation_details: List[Dict[str, Any]] = Field(..., description="详细验证结果")
    quality_scores: Dict[str, float] = Field(..., description="质量评分")

    # 处理信息
    processing_time: float = Field(..., description="处理时间（秒）")
    validation_timestamp: datetime = Field(..., description="验证时间")
