"""Phase 3 ResearchModule wrappers for probability, sizing, and market regime."""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from research.market_regime import (
    MacroObservation,
    evaluate_macro_regime,
    resolve_st_and_price_limits,
)
from research.portfolio import (
    AssetSignalInput,
    BlackLittermanView,
    PositionSizingRequest,
    RiskConstraints,
    size_portfolio,
)
from research.probability import (
    BayesianEvidenceItem,
    BayesianUpdateRequest,
    ConditionalEventRequest,
    EventObservation,
    estimate_conditional_probability,
    update_bayesian_beliefs,
)

from .contracts import (
    ModuleCategory,
    ModuleExecutionResult,
    ModuleReadiness,
    ResearchExecutionContext,
    ResearchModule,
    stable_payload_hash,
)


class _GenericOutput(BaseModel):
    model_config = ConfigDict(extra="allow")
    payload: Dict[str, Any] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# 1. prob.conditional_event.v1
# ---------------------------------------------------------------------------


class ConditionalEventModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    observations: List[EventObservation] = Field(default_factory=list)


class ConditionalEventModuleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    horizon_days: int = Field(default=20, ge=1)
    horizon_unit: Literal["trading_days", "calendar_days"] = "trading_days"
    trading_dates: Optional[List[str]] = None
    exchange: str = "SSE"
    min_separation_days: Optional[int] = Field(default=None, ge=0)
    confidence_level: float = Field(default=0.95, gt=0.5, lt=0.99999)
    min_samples: int = Field(default=20, ge=1)
    include_regime_breakdown: bool = True


class ConditionalEventProbabilityModule(ResearchModule):
    module_id = "prob.conditional_event.v1"
    version = "1.0.0"
    category = ModuleCategory.DECISION_LOGIC
    display_name = "Empirical Conditional Event Probability"
    description = (
        "PIT conditional event probability P(Target|Condition) with non-overlapping "
        "window de-duplication, exact Wilson score CI, lift z-test, and regime splits."
    )
    requires_storage = False
    tags = ("probability", "conditional", "wilson_ci", "decision_logic", "pit")
    input_model = ConditionalEventModuleInput
    config_model = ConditionalEventModuleConfig
    output_model = _GenericOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, ConditionalEventModuleInput)
        assert isinstance(config, ConditionalEventModuleConfig)
        quotes_db_path = (services or {}).get("quotes_db_path")
        req = ConditionalEventRequest(
            as_of_date=context.as_of_date[:10],
            observations=inputs.observations,
            horizon_days=config.horizon_days,
            horizon_unit=config.horizon_unit,
            trading_dates=config.trading_dates,
            quotes_db_path=str(quotes_db_path) if quotes_db_path else None,
            exchange=config.exchange,
            min_separation_days=config.min_separation_days,
            confidence_level=config.confidence_level,
            min_samples=config.min_samples,
            include_regime_breakdown=config.include_regime_breakdown,
        )
        result = await asyncio.to_thread(estimate_conditional_probability, req)
        payload = result.model_dump(mode="json")
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status="success",
            data=payload,
            readiness=ModuleReadiness(
                status="production_ready" if result.statistically_reliable else "low_sample_warning",
                ready=True,
                warnings=list(result.warnings),
            ),
            assumptions=config.model_dump(mode="json"),
            warnings=list(result.warnings),
            input_hash=stable_payload_hash(req.model_dump(mode="json")),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=result.data_available_cutoff,
            lineage={"engine": "research.probability.conditional_probability"},
        )


# ---------------------------------------------------------------------------
# 2. prob.bayesian_update.v1
# ---------------------------------------------------------------------------


class BayesianUpdateModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    prior: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    priors: Optional[Dict[str, float]] = None
    evidence: List[BayesianEvidenceItem] = Field(default_factory=list)


class BayesianUpdateModuleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["binary", "multi_hypothesis"] = "binary"
    clamp_eps: float = Field(default=1e-6, gt=0.0, lt=0.1)


class BayesianUpdateModule(ResearchModule):
    module_id = "prob.bayesian_update.v1"
    version = "1.0.0"
    category = ModuleCategory.DECISION_LOGIC
    display_name = "Bayesian Belief Updating Engine"
    description = (
        "Sequential binary log-odds updating with correlation-dampening evidence weights "
        "and normalized multi-hypothesis discrete posterior updating."
    )
    requires_storage = False
    tags = ("probability", "bayesian", "decision_logic")
    input_model = BayesianUpdateModuleInput
    config_model = BayesianUpdateModuleConfig
    output_model = _GenericOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        del services
        assert isinstance(inputs, BayesianUpdateModuleInput)
        assert isinstance(config, BayesianUpdateModuleConfig)
        req = BayesianUpdateRequest(
            mode=config.mode,
            prior=inputs.prior,
            priors=inputs.priors,
            evidence=inputs.evidence,
            clamp_eps=config.clamp_eps,
        )
        result = await asyncio.to_thread(update_bayesian_beliefs, req)
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status="success",
            data=result.model_dump(mode="json"),
            readiness=ModuleReadiness(
                status="production_ready",
                ready=True,
                warnings=list(result.warnings),
            ),
            assumptions=config.model_dump(mode="json"),
            warnings=list(result.warnings),
            input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=context.as_of_date[:10],
            lineage={"engine": "research.probability.bayesian"},
        )


# ---------------------------------------------------------------------------
# 3. portfolio.position_sizing.v1
# ---------------------------------------------------------------------------


class PositionSizingModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    assets: List[AssetSignalInput] = Field(min_length=1)
    covariance_matrix: Optional[List[List[float]]] = None
    current_weights: Optional[Dict[str, float]] = None
    bl_views: List[BlackLittermanView] = Field(default_factory=list)


class PositionSizingModuleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    method: Literal[
        "fractional_kelly",
        "volatility_target",
        "risk_parity",
        "black_litterman",
    ] = "fractional_kelly"
    kelly_fraction: float = Field(default=0.25, gt=0.0, le=1.0)
    uncertainty_aversion: float = Field(default=1.0, ge=0.0)
    target_annual_vol: float = Field(default=0.12, gt=0.0, le=2.0)
    risk_aversion: float = Field(default=2.5, gt=0.0)
    tau: float = Field(default=0.05, gt=0.0, le=1.0)
    constraints: RiskConstraints = Field(default_factory=RiskConstraints)


class PositionSizingModule(ResearchModule):
    module_id = "portfolio.position_sizing.v1"
    version = "1.0.0"
    category = ModuleCategory.DECISION_LOGIC
    display_name = "Institutional Position Sizing & Risk Control"
    description = (
        "Fractional Kelly, Volatility Targeting, Equal Risk Contribution (Risk Parity), "
        "and Black-Litterman sizing projected through deterministic hard risk constraints."
    )
    requires_storage = False
    tags = ("portfolio", "position_sizing", "risk_control", "decision_logic")
    input_model = PositionSizingModuleInput
    config_model = PositionSizingModuleConfig
    output_model = _GenericOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        del services
        assert isinstance(inputs, PositionSizingModuleInput)
        assert isinstance(config, PositionSizingModuleConfig)
        req = PositionSizingRequest(
            method=config.method,
            assets=inputs.assets,
            covariance_matrix=inputs.covariance_matrix,
            current_weights=inputs.current_weights,
            kelly_fraction=config.kelly_fraction,
            uncertainty_aversion=config.uncertainty_aversion,
            target_annual_vol=config.target_annual_vol,
            risk_aversion=config.risk_aversion,
            tau=config.tau,
            bl_views=inputs.bl_views,
            constraints=config.constraints,
        )
        result = await asyncio.to_thread(size_portfolio, req)
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status="success",
            data=result.model_dump(mode="json"),
            readiness=ModuleReadiness(
                status="production_ready",
                ready=True,
                warnings=list(result.warnings),
            ),
            assumptions=config.model_dump(mode="json"),
            warnings=list(result.warnings),
            input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=context.as_of_date[:10],
            lineage={"engine": "research.portfolio.sizing_engine"},
        )


# ---------------------------------------------------------------------------
# 4. market_regime.macro_st_limit.v1
# ---------------------------------------------------------------------------


class MacroAndMarketRegimeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: Optional[str] = None
    trade_date: Optional[str] = None
    pre_close: Optional[float] = Field(default=None, gt=0.0)
    exchange: Optional[str] = None
    board: Optional[str] = None
    is_st: Optional[bool] = None
    ohlc: Optional[Dict[str, Any]] = None
    macro_observations: List[MacroObservation] = Field(default_factory=list)


class MacroAndMarketRegimeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    include_macro_regime: bool = True
    include_price_limits: bool = True
    quotes_db_path: Optional[str] = None
    interests_db_path: Optional[str] = None


class MacroAndMarketRegimeModule(ResearchModule):
    module_id = "market_regime.macro_st_limit.v1"
    version = "1.0.0"
    category = ModuleCategory.DATA_VIEW
    display_name = "Macro Prosperity & ST/Price-Limit View"
    description = (
        "Strict PIT macro-regime quadrant evaluation and historical A-share ST / daily "
        "price-limit tradability resolution reusing BacktestQuoteStore."
    )
    requires_storage = False
    tags = ("macro", "regime", "st", "price_limit", "data_view", "pit")
    input_model = MacroAndMarketRegimeInput
    config_model = MacroAndMarketRegimeConfig
    output_model = _GenericOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, MacroAndMarketRegimeInput)
        assert isinstance(config, MacroAndMarketRegimeConfig)
        svc_map = services or {}
        quotes_db_path = config.quotes_db_path or svc_map.get("quotes_db_path")
        interests_db_path = config.interests_db_path or svc_map.get("interests_db_path")
        as_of = context.as_of_date[:10]

        warnings: List[str] = []
        blockers: List[str] = []
        payload: Dict[str, Any] = {}
        cutoff: Optional[str] = None
        limit_res = None

        if config.include_macro_regime:
            macro_res = await asyncio.to_thread(
                evaluate_macro_regime,
                inputs.macro_observations,
                as_of_date=as_of,
                research_mode=context.research_mode,
                interests_db_path=interests_db_path,
            )
            payload["macro_regime"] = macro_res.model_dump(mode="json")
            warnings.extend(macro_res.warnings)
            cutoff = macro_res.data_available_cutoff

        if config.include_price_limits and (inputs.instrument_id or context.instrument_id):
            inst_id = str(inputs.instrument_id or context.instrument_id)
            tdate = str(inputs.trade_date or as_of)[:10]
            limit_res = await asyncio.to_thread(
                resolve_st_and_price_limits,
                inst_id,
                trade_date=tdate,
                as_of_date=as_of,
                quotes_db_path=quotes_db_path,
                pre_close=inputs.pre_close,
                exchange=inputs.exchange,
                board=inputs.board,
                is_st=inputs.is_st,
                ohlc=inputs.ohlc,
            )
            payload["price_limit"] = limit_res.model_dump(mode="json")
            warnings.extend(limit_res.warnings)

        status = "success"
        readiness_status = "production_ready"
        is_ready = True
        if limit_res is not None:
            has_macro = bool((payload.get("macro_regime") or {}).get("snapshots"))
            if "trade_date_after_as_of_date" in limit_res.warnings:
                status = "unavailable"
                blockers.append("trade_date_after_as_of_date")
                readiness_status = "unavailable"
                is_ready = False
            elif "ohlc_violates_computed_price_limit" in limit_res.warnings:
                blockers.append("ohlc_violates_computed_price_limit")
                status = "partial" if has_macro else "unavailable"
                readiness_status = "research_ready" if status == "partial" else "unavailable"
                is_ready = False
            elif "historical_st_state_unavailable" in limit_res.warnings:
                blockers.append("historical_st_state_unavailable")
                status = "partial" if has_macro else "unavailable"
                readiness_status = "research_ready" if status == "partial" else "unavailable"
                is_ready = False
            elif limit_res.status == "unavailable":
                blockers.append("price_limit_unavailable")
                status = "partial" if has_macro else "unavailable"
                readiness_status = "research_ready" if status == "partial" else "unavailable"
                is_ready = False
            elif (
                limit_res.availability_quality != "authoritative_revision"
                and any(
                    w in limit_res.warnings
                    for w in (
                        "st_status_from_current_instrument_master",
                        "historical_st_unverified",
                        "security_state_revision_missing_fallback_used",
                    )
                )
            ):
                readiness_status = "research_ready"

        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status=status,
            data=payload,
            readiness=ModuleReadiness(
                status=readiness_status,
                ready=is_ready,
                blockers=blockers,
                warnings=warnings,
            ),
            assumptions=config.model_dump(mode="json"),
            warnings=warnings,
            blockers=blockers,
            input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=cutoff or as_of,
            lineage={"engine": "research.market_regime"},
        )


__all__ = [
    "BayesianUpdateModule",
    "ConditionalEventProbabilityModule",
    "MacroAndMarketRegimeModule",
    "PositionSizingModule",
]
