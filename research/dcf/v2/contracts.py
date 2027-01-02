"""Pydantic v2 contracts for Institutional DCF v2."""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class MultiStageAssumptions(BaseModel):
    """Multi-stage projection, fade, and discounting configuration."""

    model_config = ConfigDict(extra="forbid")

    explicit_years: int = Field(default=5, ge=1, le=15)
    fade_years: int = Field(default=5, ge=0, le=15)
    explicit_growth_rates: Optional[List[float]] = None
    initial_growth_rate: Optional[float] = None
    terminal_growth: float = Field(default=0.025, gt=-0.05, lt=0.15)
    explicit_operating_margins: Optional[List[float]] = None
    initial_operating_margin: Optional[float] = None
    target_operating_margin: Optional[float] = None
    tax_rate: Optional[float] = Field(default=None, ge=0.0, le=0.55)
    depreciation_to_sales: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    capex_to_sales: Optional[float] = Field(default=None, ge=0.0, le=2.0)
    working_capital_to_sales: Optional[float] = Field(default=None, ge=-0.5, le=1.0)
    target_reinvestment_rate: Optional[float] = Field(default=None, ge=0.0, le=2.0)
    implied_terminal_roic: Optional[float] = Field(default=None, ge=-1.0, le=2.0)
    discounting_convention: Literal["mid_year", "end_of_year"] = "mid_year"
    fade_shape: Literal["linear", "s_curve"] = "linear"


class TerminalValueConfig(BaseModel):
    """Dual terminal value method and weighting configuration."""

    model_config = ConfigDict(extra="forbid")

    method: Literal["gordon_growth", "exit_multiple", "both"] = "both"
    exit_ev_ebitda: Optional[float] = Field(default=None, gt=0.0, le=200.0)
    exit_ev_ebit: Optional[float] = Field(default=None, gt=0.0, le=200.0)
    gordon_weight: float = Field(default=0.5, ge=0.0, le=1.0)


class ReverseDcfConfig(BaseModel):
    """Deterministic Reverse DCF bisection solver settings."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    target_price: Optional[float] = Field(default=None, gt=0.0)
    lower_bound: Optional[float] = None
    upper_bound: Optional[float] = None
    tolerance: float = Field(default=1e-4, gt=0.0)
    max_iterations: int = Field(default=60, ge=5, le=200)


class MonteCarloConfig(BaseModel):
    """Seeded deterministic Monte Carlo simulation configuration."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    num_trials: int = Field(default=1000, ge=100, le=50000)
    seed: int = 42
    growth_std: float = Field(default=0.03, ge=0.0, le=0.5)
    margin_std: float = Field(default=0.02, ge=0.0, le=0.3)
    wacc_std: float = Field(default=0.01, ge=0.0, le=0.1)
    terminal_growth_std: float = Field(default=0.005, ge=0.0, le=0.05)
    exit_multiple_std: float = Field(default=1.0, ge=0.0, le=20.0)
    roe_std: float = Field(default=0.015, ge=0.0, le=0.2)


class HoldcoSegmentInput(BaseModel):
    """Single business segment valuation input for holdco SOTP."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    metric_type: Literal["ebitda", "ebit", "revenue", "book_equity", "standalone_pv"]
    metric_value: float
    multiple: Optional[float] = Field(default=None, ge=0.0)
    ownership_pct: float = Field(default=1.0, ge=0.0, le=1.0)


class SectorOverrides(BaseModel):
    """Sector-specific domain parameters across all 12 DCF v2 profiles."""

    model_config = ConfigDict(extra="forbid")

    rd_amortization_years: int = Field(default=5, ge=1, le=10)
    research_and_development: Optional[float] = Field(default=None, ge=0.0)
    rd_history: Optional[List[float]] = None
    sbc_expense: Optional[float] = Field(default=None, ge=0.0)
    cet1_min_ratio: float = Field(default=0.085, gt=0.0, lt=0.30)
    cet1_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    capital_adequacy_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    target_roe: Optional[float] = Field(default=None, ge=-0.5, le=0.8)
    risk_weighted_assets: Optional[float] = Field(default=None, gt=0.0)
    rwa_to_equity_ratio: Optional[float] = Field(default=None, gt=0.0)
    rwa_growth_rate: Optional[float] = Field(default=None, ge=-0.20, le=0.50)
    embedded_value: Optional[float] = Field(default=None, gt=0.0)
    new_business_value: Optional[float] = Field(default=None, ge=0.0)
    vnb_multiple: float = Field(default=8.0, ge=0.0, le=50.0)
    inventory: Optional[float] = Field(default=None, ge=0.0)
    inventory_haircut: float = Field(default=0.15, ge=0.0, le=0.9)
    investment_property: Optional[float] = Field(default=None, ge=0.0)
    ip_reval_factor: float = Field(default=1.0, ge=0.1, le=3.0)
    contract_liabilities: Optional[float] = Field(default=None, ge=0.0)
    midcycle_operating_margin: Optional[float] = Field(default=None, ge=-0.5, le=0.9)
    commodity_price_change_pct: Optional[float] = Field(default=None, ge=-0.9, le=5.0)
    allow_derived_commodity_exposures: bool = False
    commodity_margin_pass_through: float = Field(default=0.35, ge=0.0, le=1.0)
    cycle_reversion_strength: float = Field(default=0.16, ge=0.0, le=0.5)
    dividend_payout_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.5)
    segments: Optional[List[HoldcoSegmentInput]] = None
    corporate_overhead_annual: Optional[float] = Field(default=None, ge=0.0)
    corporate_overhead_pv: Optional[float] = Field(default=None, ge=0.0)
    holding_company_discount: float = Field(default=0.20, ge=0.0, le=0.80)


class DcfV2Request(BaseModel):
    """Structured request contract for Institutional DCF v2."""

    model_config = ConfigDict(extra="forbid")

    instrument_id: str = Field(min_length=1)
    valuation_date: Optional[str] = None
    model_profile: Optional[str] = None
    model_strategy: str = "auto"
    scenario_set: Literal["standard", "downside_only"] = "standard"
    discount_rate: Optional[float] = Field(default=None, gt=0.0, lt=1.0)
    cost_of_equity: Optional[float] = Field(default=None, gt=0.0, lt=0.5)
    risk_free_rate: Optional[float] = Field(default=None, ge=-0.05, lt=0.5)
    beta: Optional[float] = Field(default=None, gt=-5.0, lt=10.0)
    equity_risk_premium: Optional[float] = Field(default=None, gt=0.0, lt=0.5)
    cost_of_debt: Optional[float] = Field(default=None, ge=0.0, lt=0.5)
    debt_weight: Optional[float] = Field(default=None, ge=0.0, le=0.95)
    assumptions: MultiStageAssumptions = Field(default_factory=MultiStageAssumptions)
    terminal_value: TerminalValueConfig = Field(default_factory=TerminalValueConfig)
    reverse_dcf: ReverseDcfConfig = Field(default_factory=ReverseDcfConfig)
    monte_carlo: MonteCarloConfig = Field(default_factory=MonteCarloConfig)
    sector_overrides: SectorOverrides = Field(default_factory=SectorOverrides)
    include_forecast_rows: bool = True
    include_sensitivity: bool = True
    include_lineage: bool = True
    include_model_comparison: bool = False
    include_workbook: bool = False
    workbook_style: Optional[str] = None
    research_mode: bool = False
    force_model: bool = False


class DcfV2Result(BaseModel):
    """Structured result envelope returned by Institutional DCF v2."""

    model_config = ConfigDict(extra="allow")

    instrument_id: Optional[str] = None
    symbol: Optional[str] = None
    exchange: Optional[str] = None
    calc_method: str = "institutional_dcf_v2"
    calc_version: str = "professional_dcf.v2"
    status: str = "success"
    missing_reason: Optional[str] = None
    model_profile: Optional[str] = None
    valuation_date: Optional[str] = None
    data_available_cutoff: Optional[str] = None
    discounting_convention: str = "mid_year"
    enterprise_value: Optional[float] = None
    equity_value: Optional[float] = None
    terminal_value: Optional[float] = None
    terminal_value_pct: Optional[float] = None
    terminal_value_detail: Optional[Dict[str, Any]] = None
    roic_consistency: Optional[Dict[str, Any]] = None
    reverse_dcf: Optional[Dict[str, Any]] = None
    monte_carlo: Optional[Dict[str, Any]] = None
    shares_outstanding: Optional[float] = None
    latest_close: Optional[float] = None
    forecast_rows: List[Dict[str, Any]] = Field(default_factory=list)
    scenarios: List[Dict[str, Any]] = Field(default_factory=list)
    sensitivity: List[Dict[str, Any]] = Field(default_factory=list)
    sensitivity_exit_multiple: List[Dict[str, Any]] = Field(default_factory=list)
    readiness: Dict[str, Any] = Field(default_factory=dict)
    diagnostics: Dict[str, Any] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)
    lineage: Optional[Dict[str, Any]] = None
    workbook: Optional[Dict[str, Any]] = None
    input_hash: str = ""
    parameter_hash: str = ""


__all__ = [
    "DcfV2Request",
    "DcfV2Result",
    "HoldcoSegmentInput",
    "MonteCarloConfig",
    "MultiStageAssumptions",
    "ReverseDcfConfig",
    "SectorOverrides",
    "TerminalValueConfig",
]
