"""Point-in-time backtest financial panel API schemas."""

from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field


class FinancialPitItemResponse(BaseModel):
    """PIT item with explicit legacy percentage fields; sparse projections stay sparse."""

    model_config = ConfigDict(extra="allow")
    instrument_id: str
    report_period: str
    gross_margin: Optional[float] = Field(None, deprecated=True, description="百分数；请用gross_margin_pct或ratios.gross_margin")
    operating_margin: Optional[float] = Field(None, deprecated=True)
    net_margin: Optional[float] = Field(None, deprecated=True)
    roe: Optional[float] = Field(None, deprecated=True)
    roa: Optional[float] = Field(None, deprecated=True)
    asset_liability_ratio: Optional[float] = Field(None, deprecated=True)
    gross_margin_pct: Optional[float] = None
    operating_margin_pct: Optional[float] = None
    net_margin_pct: Optional[float] = None
    roe_pct: Optional[float] = None
    roa_pct: Optional[float] = None
    asset_liability_ratio_pct: Optional[float] = None
    ratios: Dict[str, Optional[float]] = Field(default_factory=dict)
    units: Dict[str, Optional[str]] = Field(default_factory=dict)


class FinancialPitCrossSectionResponse(BaseModel):
    as_of: str
    report_period: Optional[str] = None
    guard: str
    total: int
    limit: int
    offset: int
    universe_note: str
    stats: Dict[str, Any]
    filter_stats: Dict[str, Any]
    units: Dict[str, Optional[str]] = Field(default_factory=dict)
    items: List[FinancialPitItemResponse]
