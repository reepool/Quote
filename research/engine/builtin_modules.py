"""Four built-in production research modules wired to authoritative Quote services."""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from research.knowledge.company_profile_adapter import CompanyProfileKnowledgeAdapter

from .contracts import (
    ModuleCategory,
    ModuleExecutionResult,
    ModuleReadiness,
    ResearchExecutionContext,
    ResearchModule,
    stable_payload_hash,
)
from .registry import ResearchModuleRegistry


# ---------------------------------------------------------------------------
# Shared lightweight output schema wrapper
# ---------------------------------------------------------------------------


class GenericModuleOutput(BaseModel):
    model_config = ConfigDict(extra="allow")
    payload: Dict[str, Any] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# 1. beta.multi_benchmark.v2
# ---------------------------------------------------------------------------


class BetaModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class BetaModuleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    benchmark_family: str = "market_default"
    benchmark_instrument_id: Optional[str] = None
    window_days: Optional[int] = Field(default=None, ge=2)
    include_details: bool = True
    adjustment_method: str = "raw"


class BetaMultiBenchmarkModule(ResearchModule):
    module_id = "beta.multi_benchmark.v2"
    version = "2.0.0"
    category = ModuleCategory.PRIMITIVE
    display_name = "Multi-Benchmark Beta v2"
    description = (
        "Benchmark-aware on-demand beta with exchange guardrails, PIT Shenwan L2 "
        "membership, Blume/Vasicek adjustment, downside beta, and Student-t significance."
    )
    requires_storage = True
    tags = ("beta", "risk", "primitive", "pit")
    input_model = BetaModuleInput
    config_model = BetaModuleConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, BetaModuleInput) and isinstance(config, BetaModuleConfig)
        svc = (services or {}).get("company_and_analytics_read_service")
        if svc is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="unavailable",
                readiness=ModuleReadiness(
                    status="unavailable",
                    ready=False,
                    blockers=["company_and_analytics_read_service_unavailable"],
                ),
                blockers=["company_and_analytics_read_service_unavailable"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "company_and_analytics_read_service"},
            )
        as_of = date.fromisoformat(context.as_of_date[:10])
        try:
            payload = await svc.get_research_beta(
                inputs.instrument_id,
                benchmark_family=config.benchmark_family,
                benchmark_instrument_id=config.benchmark_instrument_id,
                window_days=config.window_days,
                as_of_date=as_of,
                include_details=config.include_details,
                adjustment_method=config.adjustment_method,
            )
        except TypeError:
            payload = await svc.get_research_beta(
                inputs.instrument_id,
                benchmark_family=config.benchmark_family,
                benchmark_instrument_id=config.benchmark_instrument_id,
                window_days=config.window_days,
                as_of_date=as_of,
                include_details=config.include_details,
            )
        if payload is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="not_found",
                readiness=ModuleReadiness(status="not_ready", ready=False, blockers=["instrument_not_found"]),
                blockers=["instrument_not_found"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "company_and_analytics_read_service.get_research_beta"},
            )
        items = payload.get("items") or []
        has_success = any(item.get("status") == "success" for item in items)
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status="success" if has_success else "unavailable",
            data=payload,
            readiness=ModuleReadiness(
                status="production_ready" if has_success else "unavailable",
                ready=has_success,
                blockers=[] if has_success else ["beta_calculation_unavailable"],
            ),
            input_hash=stable_payload_hash({"as_of_date": context.as_of_date, **inputs.model_dump(mode="json")}),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=context.as_of_date,
            lineage={"service": "company_and_analytics_read_service.get_research_beta"},
        )


_UNBYPASSABLE_PIT_BLOCKERS = frozenset(
    {
        "financial_fact_after_valuation_date",
        "no_pit_financial_data_before_valuation_date",
        "future_data_leakage",
    }
)


def _build_dcf_module_readiness(
    payload: Dict[str, Any],
) -> tuple[str, ModuleReadiness, List[str], List[str]]:
    status = str(payload.get("status") or "success")
    readiness_raw = payload.get("readiness") if isinstance(payload.get("readiness"), dict) else {}
    blockers = list(readiness_raw.get("blockers") or (payload.get("diagnostics") or {}).get("blockers") or [])
    warnings = list(payload.get("warnings") or [])
    anomaly_flags = list(payload.get("anomaly_flags") or [])
    for flag in anomaly_flags:
        if flag not in warnings:
            warnings.append(flag)
    val_conf = str(payload.get("valuation_confidence") or "").strip().lower()
    readiness_level = str(readiness_raw.get("level") or readiness_raw.get("status") or status or "unavailable")
    if val_conf == "anomalous" and readiness_level not in {"unavailable", "not_ready", "anomalous"}:
        readiness_level = "anomalous"
    has_pit_blocker = any(b in _UNBYPASSABLE_PIT_BLOCKERS for b in blockers)
    is_ready = (
        status == "success"
        and val_conf != "anomalous"
        and readiness_raw.get("ready") is not False
        and readiness_level not in {"unavailable", "not_ready", "anomalous", "low_confidence"}
        and not has_pit_blocker
        and not blockers
    )
    return (
        status,
        ModuleReadiness(
            status=readiness_level,
            ready=is_ready,
            blockers=blockers,
            warnings=warnings,
        ),
        blockers,
        warnings,
    )


# ---------------------------------------------------------------------------
# 2. valuation.dcf.v1
# ---------------------------------------------------------------------------


class DcfModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class DcfModuleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model_profile: Optional[str] = None
    model_strategy: Optional[str] = None
    growth_rate: Optional[float] = None
    discount_rate: Optional[float] = None
    terminal_growth: Optional[float] = None
    projection_years: Optional[int] = Field(default=None, ge=1, le=20)
    scenario_set: Optional[str] = None
    terminal_method: Optional[str] = None
    cash_flow_model: Optional[str] = None
    include_forecast_rows: bool = True
    include_sensitivity: bool = True
    include_lineage: bool = True
    include_model_comparison: bool = False
    research_mode: bool = False


class DcfValuationModule(ResearchModule):
    module_id = "valuation.dcf.v1"
    version = "1.0.0"
    category = ModuleCategory.VALUATION_MODEL
    display_name = "Professional DCF Valuation Engine"
    description = (
        "Authoritative multi-model professional DCF with TTM flow bridging, Tier 0 local "
        "field extraction, dynamic WACC, PIT company profile bridge, and broker PIT cutoff."
    )
    requires_storage = True
    tags = ("valuation", "dcf", "pit")
    input_model = DcfModuleInput
    config_model = DcfModuleConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, DcfModuleInput) and isinstance(config, DcfModuleConfig)
        ctx_as_of = str(context.as_of_date)[:10]
        config_dump = config.model_dump(mode="json")
        if config_dump.get("valuation_date") is not None:
            cfg_vdate = str(config_dump["valuation_date"])[:10]
            if cfg_vdate != ctx_as_of:
                return ModuleExecutionResult(
                    module_id=self.module_id,
                    version=self.version,
                    status="invalid_parameters",
                    readiness=ModuleReadiness(
                        status="not_ready",
                        ready=False,
                        blockers=["conflicting_valuation_date"],
                        warnings=[f"config_valuation_date({cfg_vdate})!=context_as_of_date({ctx_as_of})"],
                    ),
                    blockers=["conflicting_valuation_date"],
                    warnings=[f"config_valuation_date({cfg_vdate})!=context_as_of_date({ctx_as_of})"],
                    input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                    parameter_hash=stable_payload_hash(config_dump),
                    data_available_cutoff=ctx_as_of,
                    lineage={"service": "dcf_orchestration_service"},
                )
        svc = (services or {}).get("dcf_orchestration_service")
        if svc is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="unavailable",
                readiness=ModuleReadiness(
                    status="unavailable",
                    ready=False,
                    blockers=["dcf_orchestration_service_unavailable"],
                ),
                blockers=["dcf_orchestration_service_unavailable"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config_dump),
                data_available_cutoff=ctx_as_of,
                lineage={"service": "dcf_orchestration_service"},
            )
        payload = await svc.get_research_dcf_valuation(
            inputs.instrument_id,
            valuation_date=ctx_as_of,
            model_profile=config.model_profile,
            model_strategy=config.model_strategy,
            growth_rate=config.growth_rate,
            discount_rate=config.discount_rate,
            terminal_growth=config.terminal_growth,
            projection_years=config.projection_years,
            scenario_set=config.scenario_set,
            terminal_method=config.terminal_method,
            cash_flow_model=config.cash_flow_model,
            include_forecast_rows=config.include_forecast_rows,
            include_sensitivity=config.include_sensitivity,
            include_lineage=config.include_lineage,
            include_model_comparison=config.include_model_comparison,
            research_mode=config.research_mode or context.research_mode,
        )
        if payload is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="not_found",
                readiness=ModuleReadiness(status="not_ready", ready=False, blockers=["dcf_inputs_not_found"]),
                blockers=["dcf_inputs_not_found"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service.get_research_dcf_valuation"},
            )
        status, readiness, blockers, warnings = _build_dcf_module_readiness(payload)
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status=status,
            data=payload,
            readiness=readiness,
            assumptions=payload.get("assumptions") if isinstance(payload.get("assumptions"), dict) else {},
            warnings=warnings,
            blockers=blockers,
            input_hash=str(payload.get("input_hash") or stable_payload_hash(inputs.model_dump(mode="json"))),
            parameter_hash=str(payload.get("parameter_hash") or stable_payload_hash(config.model_dump(mode="json"))),
            data_available_cutoff=payload.get("data_available_cutoff") or context.as_of_date,
            lineage=payload.get("lineage") if isinstance(payload.get("lineage"), dict) else {},
        )


# ---------------------------------------------------------------------------
# 3. valuation.relative.v1
# ---------------------------------------------------------------------------


class RelativeValuationInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class RelativeValuationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    max_pe: Optional[float] = Field(default=None, gt=0)
    max_pb: Optional[float] = Field(default=None, gt=0)


class RelativeValuationModule(ResearchModule):
    module_id = "valuation.relative.v1"
    version = "1.0.0"
    category = ModuleCategory.VALUATION_MODEL
    display_name = "Relative Peer Valuation"
    description = "Authoritative Shenwan peer-group relative valuation (PE/PB/PS)."
    requires_storage = True
    tags = ("valuation", "relative", "peers")
    input_model = RelativeValuationInput
    config_model = RelativeValuationConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, RelativeValuationInput) and isinstance(config, RelativeValuationConfig)
        svc = (services or {}).get("dcf_orchestration_service")
        if svc is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="unavailable",
                readiness=ModuleReadiness(
                    status="unavailable",
                    ready=False,
                    blockers=["dcf_orchestration_service_unavailable"],
                ),
                blockers=["dcf_orchestration_service_unavailable"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service"},
            )
        payload = await svc.get_research_relative_valuation(
            inputs.instrument_id,
            max_pe=config.max_pe,
            max_pb=config.max_pb,
            as_of_date=context.as_of_date[:10] if context.as_of_date else None,
        )
        if payload is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="not_found",
                readiness=ModuleReadiness(status="not_ready", ready=False, blockers=["instrument_not_found"]),
                blockers=["instrument_not_found"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service.get_research_relative_valuation"},
            )
        status = str(payload.get("status") or "success")
        ready = status == "success"
        cutoff = (
            payload.get("data_available_cutoff")
            or payload.get("valuation_date")
            or (payload.get("subject_valuation") or {}).get("as_of_date")
            or context.as_of_date
        )
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status=status,
            data=payload,
            readiness=ModuleReadiness(
                status="production_ready" if ready else "unavailable",
                ready=ready,
                blockers=[] if ready else [str(payload.get("missing_reason") or "benchmark_unavailable")],
            ),
            blockers=[] if ready else [str(payload.get("missing_reason") or "benchmark_unavailable")],
            input_hash=stable_payload_hash({"as_of_date": context.as_of_date, **inputs.model_dump(mode="json")}),
            parameter_hash=str(payload.get("parameter_hash") or stable_payload_hash(config.model_dump(mode="json"))),
            data_available_cutoff=cutoff,
            lineage={"service": "dcf_orchestration_service.get_research_relative_valuation"},
        )


# ---------------------------------------------------------------------------
# 4. kb.company_profile_annual.v1
# ---------------------------------------------------------------------------


class CompanyProfileKnowledgeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class CompanyProfileKnowledgeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    corpus_root: Optional[str] = None
    include_evidence: bool = True


class CompanyProfileAnnualKnowledgeModule(ResearchModule):
    module_id = "kb.company_profile_annual.v1"
    version = "1.0.0"
    category = ModuleCategory.DATA_VIEW
    display_name = "Phase 1 Annual Company Profile Knowledge Adapter"
    description = (
        "Read-only PIT adapter over the LLM-verified Phase 1 annual company profile "
        "SQLite index and V3 JSON artifacts."
    )
    requires_storage = False
    tags = ("knowledge", "company_profile", "annual_report", "pit")
    input_model = CompanyProfileKnowledgeInput
    config_model = CompanyProfileKnowledgeConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, CompanyProfileKnowledgeInput) and isinstance(
            config, CompanyProfileKnowledgeConfig
        )
        adapter = (services or {}).get("company_profile_adapter")
        if adapter is None:
            adapter = CompanyProfileKnowledgeAdapter(corpus_root=config.corpus_root)
        payload = await asyncio.to_thread(
            adapter.get_profile_context,
            inputs.instrument_id,
            as_of_date=context.as_of_date[:10],
            include_evidence=config.include_evidence,
        )
        status = str(payload.get("status") or "not_ready")
        warnings: List[str] = list(payload.get("warnings") or [])
        ready = status == "ready"
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status="success" if ready else "not_ready",
            data=payload,
            readiness=ModuleReadiness(
                status="production_ready" if ready else "not_ready",
                ready=ready,
                warnings=warnings,
                missing_fields=[] if ready else warnings,
            ),
            warnings=warnings,
            input_hash=stable_payload_hash({"as_of_date": context.as_of_date, **inputs.model_dump(mode="json")}),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=payload.get("data_available_cutoff") or context.as_of_date,
            lineage=payload.get("source_lineage") if isinstance(payload.get("source_lineage"), dict) else {},
        )


# ---------------------------------------------------------------------------
# 5. valuation.dcf.v2
# ---------------------------------------------------------------------------


class DcfV2ModuleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class DcfV2ModuleConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    model_profile: Optional[str] = None
    model_strategy: str = "auto"
    scenario_set: str = "standard"
    discount_rate: Optional[float] = None
    cost_of_equity: Optional[float] = Field(default=None, gt=0.0, lt=0.5)
    assumptions: Dict[str, Any] = Field(default_factory=dict)
    terminal_value: Dict[str, Any] = Field(default_factory=dict)
    reverse_dcf: Dict[str, Any] = Field(default_factory=dict)
    monte_carlo: Dict[str, Any] = Field(default_factory=dict)
    sector_overrides: Dict[str, Any] = Field(default_factory=dict)
    include_forecast_rows: bool = True
    include_sensitivity: bool = True
    include_lineage: bool = True
    include_workbook: bool = False
    research_mode: bool = False


class DcfV2ValuationModule(ResearchModule):
    module_id = "valuation.dcf.v2"
    version = "2.0.0"
    category = ModuleCategory.VALUATION_MODEL
    display_name = "Institutional DCF Valuation Engine v2"
    description = (
        "Multi-stage fade DCF engine with mid-year/end-of-year discounting, dual terminal "
        "value cross-checks, all 12 sector models, Reverse DCF, and seeded Monte Carlo."
    )
    requires_storage = True
    tags = ("valuation", "dcf", "v2", "multistage", "monte_carlo", "pit")
    input_model = DcfV2ModuleInput
    config_model = DcfV2ModuleConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, DcfV2ModuleInput) and isinstance(config, DcfV2ModuleConfig)
        ctx_as_of = str(context.as_of_date)[:10]
        config_dump = config.model_dump(mode="json")
        if config_dump.get("valuation_date") is not None:
            cfg_vdate = str(config_dump["valuation_date"])[:10]
            if cfg_vdate != ctx_as_of:
                return ModuleExecutionResult(
                    module_id=self.module_id,
                    version=self.version,
                    status="invalid_parameters",
                    readiness=ModuleReadiness(
                        status="not_ready",
                        ready=False,
                        blockers=["conflicting_valuation_date"],
                        warnings=[f"config_valuation_date({cfg_vdate})!=context_as_of_date({ctx_as_of})"],
                    ),
                    blockers=["conflicting_valuation_date"],
                    warnings=[f"config_valuation_date({cfg_vdate})!=context_as_of_date({ctx_as_of})"],
                    input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                    parameter_hash=stable_payload_hash(config_dump),
                    data_available_cutoff=ctx_as_of,
                    lineage={"service": "dcf_orchestration_service"},
                )
        svc = (services or {}).get("dcf_orchestration_service")
        if svc is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="unavailable",
                readiness=ModuleReadiness(
                    status="unavailable",
                    ready=False,
                    blockers=["dcf_orchestration_service_unavailable"],
                ),
                blockers=["dcf_orchestration_service_unavailable"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config_dump),
                data_available_cutoff=ctx_as_of,
                lineage={"service": "dcf_orchestration_service"},
            )
        req_payload = {
            "instrument_id": inputs.instrument_id,
            **config_dump,
        }
        req_payload["valuation_date"] = ctx_as_of
        req_payload["research_mode"] = bool(config.research_mode or context.research_mode)
        payload = await svc.get_research_dcf_v2_valuation(
            inputs.instrument_id,
            valuation_date=ctx_as_of,
            request_payload=req_payload,
        )
        if payload is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="not_found",
                readiness=ModuleReadiness(status="not_ready", ready=False, blockers=["dcf_inputs_not_found"]),
                blockers=["dcf_inputs_not_found"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service.get_research_dcf_v2_valuation"},
            )
        status, readiness, blockers, warnings = _build_dcf_module_readiness(payload)
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status=status,
            data=payload,
            readiness=readiness,
            assumptions=payload.get("assumptions") if isinstance(payload.get("assumptions"), dict) else {},
            warnings=warnings,
            blockers=blockers,
            input_hash=str(payload.get("input_hash") or stable_payload_hash(inputs.model_dump(mode="json"))),
            parameter_hash=str(payload.get("parameter_hash") or stable_payload_hash(config.model_dump(mode="json"))),
            data_available_cutoff=payload.get("data_available_cutoff") or context.as_of_date,
            lineage=payload.get("lineage") if isinstance(payload.get("lineage"), dict) else {},
        )


# ---------------------------------------------------------------------------
# 6. financial_quality.v1
# ---------------------------------------------------------------------------


class FinancialQualityInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_id: str = Field(min_length=1)


class FinancialQualityConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    is_financial: Optional[bool] = None


class FinancialQualityModule(ResearchModule):
    module_id = "financial_quality.v1"
    version = "1.0.0"
    category = ModuleCategory.PRIMITIVE
    display_name = "Financial Quality Diagnostics"
    description = (
        "PIT earnings quality, 3/5-factor DuPont decomposition, ROIC, working capital cycle "
        "(DSO/DIO/DPO/CCC), solvency, Beneish M-Score, Altman Z-Score, and red flags."
    )
    requires_storage = True
    tags = ("financials", "quality", "primitive", "pit")
    input_model = FinancialQualityInput
    config_model = FinancialQualityConfig
    output_model = GenericModuleOutput

    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        assert isinstance(inputs, FinancialQualityInput) and isinstance(config, FinancialQualityConfig)
        svc = (services or {}).get("dcf_orchestration_service")
        if svc is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="unavailable",
                readiness=ModuleReadiness(
                    status="unavailable",
                    ready=False,
                    blockers=["dcf_orchestration_service_unavailable"],
                ),
                blockers=["dcf_orchestration_service_unavailable"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service"},
            )
        payload = await svc.get_research_financial_quality(
            inputs.instrument_id,
            as_of_date=context.as_of_date[:10],
            is_financial=config.is_financial,
        )
        if payload is None:
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="not_found",
                readiness=ModuleReadiness(status="not_ready", ready=False, blockers=["instrument_not_found"]),
                blockers=["instrument_not_found"],
                input_hash=stable_payload_hash(inputs.model_dump(mode="json")),
                parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
                data_available_cutoff=context.as_of_date,
                lineage={"service": "dcf_orchestration_service.get_research_financial_quality"},
            )
        status = str(payload.get("status") or "success")
        ready = status == "success"
        return ModuleExecutionResult(
            module_id=self.module_id,
            version=self.version,
            status=status,
            data=payload,
            readiness=ModuleReadiness(
                status="production_ready" if ready else "unavailable",
                ready=ready,
                blockers=[] if ready else [str(payload.get("missing_reason") or "financial_quality_unavailable")],
            ),
            input_hash=stable_payload_hash({"as_of_date": context.as_of_date, **inputs.model_dump(mode="json")}),
            parameter_hash=stable_payload_hash(config.model_dump(mode="json")),
            data_available_cutoff=payload.get("data_available_cutoff") or context.as_of_date,
            lineage={"service": "dcf_orchestration_service.get_research_financial_quality"},
        )


def build_default_registry() -> ResearchModuleRegistry:
    """Create the default registry populated with Phase 1–3 built-in modules."""
    from .decision_modules import (
        BayesianUpdateModule,
        ConditionalEventProbabilityModule,
        MacroAndMarketRegimeModule,
        PositionSizingModule,
    )

    registry = ResearchModuleRegistry()
    registry.register(BetaMultiBenchmarkModule())
    registry.register(FinancialQualityModule())
    registry.register(CompanyProfileAnnualKnowledgeModule())
    registry.register(MacroAndMarketRegimeModule())
    registry.register(DcfValuationModule())
    registry.register(DcfV2ValuationModule())
    registry.register(RelativeValuationModule())
    registry.register(ConditionalEventProbabilityModule())
    registry.register(BayesianUpdateModule())
    registry.register(PositionSizingModule())
    return registry


__all__ = [
    "BetaMultiBenchmarkModule",
    "CompanyProfileAnnualKnowledgeModule",
    "DcfV2ValuationModule",
    "DcfValuationModule",
    "FinancialQualityModule",
    "RelativeValuationModule",
    "build_default_registry",
]
