"""Pydantic v2 contracts for institutional position sizing and risk controls."""

from __future__ import annotations

from typing import Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class AssetSignalInput(BaseModel):
    """Per-asset alpha, risk, metadata, and tradability inputs for position sizing."""

    model_config = ConfigDict(extra="allow")

    asset_id: str = Field(min_length=1)
    sector: Optional[str] = None
    win_probability: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    win_loss_ratio: Optional[float] = Field(default=None, gt=0.0)
    probability_ci_width: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    expected_return: Optional[float] = None
    volatility: Optional[float] = Field(default=None, gt=0.0)
    market_weight: Optional[float] = Field(default=None, ge=0.0)
    current_weight: Optional[float] = None
    is_st: bool = False
    limit_locked: bool = False


class BlackLittermanView(BaseModel):
    """Structured absolute or relative investor view for Black-Litterman updating."""

    model_config = ConfigDict(extra="forbid")

    name: Optional[str] = None
    pick_vector: Optional[List[float]] = None
    weights: Optional[Dict[str, float]] = None
    expected_return: float
    confidence: float = Field(default=0.5, gt=0.0, le=1.0)


class RiskConstraints(BaseModel):
    """Deterministic hard portfolio risk-control limits applied post-sizing."""

    model_config = ConfigDict(extra="forbid")

    long_only: bool = True
    max_single_weight: float = Field(default=0.25, gt=0.0, le=5.0)
    max_sector_weight: float = Field(default=0.40, gt=0.0, le=5.0)
    max_gross_exposure: float = Field(default=1.0, ge=0.0, le=5.0)
    max_net_exposure: Optional[float] = Field(default=None, ge=0.0, le=5.0)
    current_drawdown: float = Field(default=0.0, ge=0.0, le=1.0)
    drawdown_soft_limit: float = Field(default=0.10, ge=0.0, le=1.0)
    drawdown_hard_limit: float = Field(default=0.25, ge=0.0, le=1.0)
    min_exposure_floor: float = Field(default=0.0, ge=0.0, le=1.0)
    min_trade_threshold: float = Field(default=0.0, ge=0.0, le=1.0)
    block_st_positions: bool = True


class PositionSizingRequest(BaseModel):
    """Request payload for multi-method institutional position sizing."""

    model_config = ConfigDict(extra="forbid")

    method: Literal[
        "fractional_kelly",
        "volatility_target",
        "risk_parity",
        "black_litterman",
    ] = "fractional_kelly"
    assets: List[AssetSignalInput] = Field(min_length=1)
    covariance_matrix: Optional[List[List[float]]] = None
    current_weights: Optional[Dict[str, float]] = None
    kelly_fraction: float = Field(default=0.25, gt=0.0, le=1.0)
    uncertainty_aversion: float = Field(default=1.0, ge=0.0)
    target_annual_vol: float = Field(default=0.12, gt=0.0, le=2.0)
    risk_aversion: float = Field(default=2.5, gt=0.0)
    tau: float = Field(default=0.05, gt=0.0, le=1.0)
    bl_views: List[BlackLittermanView] = Field(default_factory=list)
    constraints: RiskConstraints = Field(default_factory=RiskConstraints)


class PositionSizingResult(BaseModel):
    """Output weights, risk decomposition, and binding constraint diagnostics."""

    model_config = ConfigDict(extra="allow")

    method: str
    signal_mode: Optional[str] = None
    target_weights: Dict[str, float]
    raw_weights: Dict[str, float]
    cash_weight: float
    gross_exposure: float
    net_exposure: float
    drawdown_scale_factor: float
    binding_constraints: List[str] = Field(default_factory=list)
    sector_exposures: Dict[str, float] = Field(default_factory=dict)
    turnover: Optional[float] = None
    one_way_buy_turnover: Optional[float] = None
    portfolio_ex_ante_vol: Optional[float] = None
    marginal_risk_contribution: Dict[str, float] = Field(default_factory=dict)
    risk_contribution_pct: Dict[str, float] = Field(default_factory=dict)
    equilibrium_returns: Dict[str, float] = Field(default_factory=dict)
    posterior_returns: Dict[str, float] = Field(default_factory=dict)
    uncertainty_shrinkage: Dict[str, float] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)


__all__ = [
    "AssetSignalInput",
    "BlackLittermanView",
    "PositionSizingRequest",
    "PositionSizingResult",
    "RiskConstraints",
]
