"""Pydantic v2 contracts for conditional probability and Bayesian updating."""

from __future__ import annotations

from typing import Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class EventObservation(BaseModel):
    """Single historical event observation for PIT conditional probability analysis."""

    model_config = ConfigDict(extra="allow")

    event_date: str = Field(min_length=8)
    outcome_date: Optional[str] = None
    condition_met: bool
    target_occurred: bool
    forward_return: Optional[float] = None
    regime: Optional[str] = None
    label: Optional[str] = None


class ConditionalEventRequest(BaseModel):
    """Request payload for empirical conditional probability estimation."""

    model_config = ConfigDict(extra="forbid")

    as_of_date: str = Field(min_length=8)
    observations: List[EventObservation] = Field(default_factory=list)
    horizon_days: int = Field(default=20, ge=1)
    horizon_unit: Literal["trading_days", "calendar_days"] = "trading_days"
    trading_dates: Optional[List[str]] = None
    quotes_db_path: Optional[str] = None
    exchange: str = "SSE"
    min_separation_days: Optional[int] = Field(default=None, ge=0)
    confidence_level: float = Field(default=0.95, gt=0.5, lt=0.99999)
    min_samples: int = Field(default=20, ge=1)
    include_regime_breakdown: bool = True


class ConditionalStatsSummary(BaseModel):
    """Core conditional probability statistics for the full sample or one regime."""

    model_config = ConfigDict(extra="allow")

    total_observations: int = 0
    raw_condition_count: int = 0
    effective_sample_size: int = 0
    dropped_overlapping_events: int = 0
    condition_success_count: int = 0
    base_rate: Optional[float] = None
    conditional_probability: Optional[float] = None
    lift: Optional[float] = None
    ci_lower: Optional[float] = None
    ci_upper: Optional[float] = None
    z_statistic: Optional[float] = None
    p_value: Optional[float] = None
    avg_win: Optional[float] = None
    avg_loss: Optional[float] = None
    payoff_ratio: Optional[float] = None
    expectancy: Optional[float] = None
    statistically_reliable: bool = False


class ConditionalEventResult(ConditionalStatsSummary):
    """Full result envelope returned by ``estimate_conditional_probability``."""

    as_of_date: str
    horizon_days: int
    min_separation_days: int
    confidence_level: float
    min_samples: int
    z_critical: float
    excluded_future_events: int = 0
    excluded_missing_outcome_date: int = 0
    data_available_cutoff: Optional[str] = None
    by_regime: Dict[str, ConditionalStatsSummary] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)


class BayesianEvidenceItem(BaseModel):
    """One ordered piece of evidence for binary or multi-hypothesis updating."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    p_e_given_h: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    p_e_given_not_h: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    likelihood_ratio: Optional[float] = Field(default=None, gt=0.0)
    hypothesis_likelihoods: Optional[Dict[str, float]] = None
    weight: float = Field(default=1.0, ge=0.0, le=1.0)
    note: Optional[str] = None


class BayesianAuditStep(BaseModel):
    """Step-by-step audit trail record for one Bayesian update."""

    model_config = ConfigDict(extra="allow")

    step: int
    name: str
    weight: float
    raw_lr: Optional[float] = None
    effective_lr: Optional[float] = None
    log_odds_delta: Optional[float] = None
    prior_before: Optional[float] = None
    posterior_after: Optional[float] = None
    likelihoods: Optional[Dict[str, float]] = None
    priors_before: Optional[Dict[str, float]] = None
    posteriors_after: Optional[Dict[str, float]] = None


class BayesianUpdateRequest(BaseModel):
    """Request payload for binary log-odds or multi-hypothesis Bayesian updating."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["binary", "multi_hypothesis"] = "binary"
    prior: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    priors: Optional[Dict[str, float]] = None
    evidence: List[BayesianEvidenceItem] = Field(default_factory=list)
    clamp_eps: float = Field(default=1e-6, gt=0.0, lt=0.1)

    @model_validator(mode="after")
    def _validate_mode_inputs(self) -> "BayesianUpdateRequest":
        if self.mode == "binary":
            if self.prior is None:
                raise ValueError("binary mode requires 'prior'")
        else:
            if not self.priors:
                raise ValueError("multi_hypothesis mode requires non-empty 'priors'")
        return self


class BayesianUpdateResult(BaseModel):
    """Structured posterior distribution and audit trail for Bayesian updating."""

    model_config = ConfigDict(extra="allow")

    mode: Literal["binary", "multi_hypothesis"]
    prior: Optional[float] = None
    posterior: Optional[float] = None
    total_bayes_factor: Optional[float] = None
    log_odds_delta: Optional[float] = None
    priors: Optional[Dict[str, float]] = None
    posteriors: Optional[Dict[str, float]] = None
    audit_trail: List[BayesianAuditStep] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)


__all__ = [
    "BayesianAuditStep",
    "BayesianEvidenceItem",
    "BayesianUpdateRequest",
    "BayesianUpdateResult",
    "ConditionalEventRequest",
    "ConditionalEventResult",
    "ConditionalStatsSummary",
    "EventObservation",
]
