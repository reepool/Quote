"""Pydantic v2 API schemas for pluggable research engine discovery and execution."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field


class ResearchEngineModuleListResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    count: int
    modules: List[Dict[str, Any]] = Field(default_factory=list)


class ResearchEngineModuleSchemaResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    module_id: str
    version: str
    category: str
    display_name: str
    description: str = ""
    enabled: bool = True
    pit_enforced: bool = True
    requires_storage: bool = False
    tags: List[str] = Field(default_factory=list)
    input_schema: Dict[str, Any] = Field(default_factory=dict)
    config_schema: Dict[str, Any] = Field(default_factory=dict)
    output_schema: Dict[str, Any] = Field(default_factory=dict)


class ResearchEngineModuleRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    inputs: Dict[str, Any] = Field(default_factory=dict)
    config: Dict[str, Any] = Field(default_factory=dict)
    as_of_date: Optional[str] = None
    instrument_id: Optional[str] = None
    research_mode: bool = False


class ResearchEngineModuleRunResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    module_id: str
    version: str
    status: str
    data: Dict[str, Any] = Field(default_factory=dict)
    readiness: Dict[str, Any] = Field(default_factory=dict)
    assumptions: Dict[str, Any] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)
    blockers: List[str] = Field(default_factory=list)
    input_hash: str
    parameter_hash: str
    data_available_cutoff: Optional[str] = None
    lineage: Dict[str, Any] = Field(default_factory=dict)
    elapsed_ms: float = 0.0


class ResearchDcfV2RunRequest(BaseModel):
    """Structured POST body for /api/v1/research/dcf/run."""

    model_config = ConfigDict(extra="forbid")

    instrument_id: str = Field(min_length=1)
    valuation_date: Optional[str] = None
    model_profile: Optional[str] = None
    model_strategy: str = "auto"
    scenario_set: str = "standard"
    discount_rate: Optional[float] = None
    risk_free_rate: Optional[float] = None
    beta: Optional[float] = None
    equity_risk_premium: Optional[float] = None
    cost_of_debt: Optional[float] = None
    debt_weight: Optional[float] = None
    assumptions: Dict[str, Any] = Field(default_factory=dict)
    terminal_value: Dict[str, Any] = Field(default_factory=dict)
    reverse_dcf: Dict[str, Any] = Field(default_factory=dict)
    monte_carlo: Dict[str, Any] = Field(default_factory=dict)
    sector_overrides: Dict[str, Any] = Field(default_factory=dict)
    include_forecast_rows: bool = True
    include_sensitivity: bool = True
    include_lineage: bool = True
    include_model_comparison: bool = False
    include_workbook: bool = False
    workbook_style: Optional[str] = None
    research_mode: bool = False
    force_model: bool = False


class ResearchDcfV2RunResponse(BaseModel):
    """Structured response envelope for /api/v1/research/dcf/run."""

    model_config = ConfigDict(extra="allow")

    instrument_id: Optional[str] = None
    calc_method: str = "institutional_dcf_v2"
    calc_version: str = "professional_dcf.v2"
    status: str = "success"
    model_profile: Optional[str] = None
    valuation_date: Optional[str] = None
    data_available_cutoff: Optional[str] = None
    enterprise_value: Optional[float] = None
    equity_value: Optional[float] = None
    terminal_value: Optional[float] = None
    terminal_value_pct: Optional[float] = None
    terminal_value_detail: Optional[Dict[str, Any]] = None
    roic_consistency: Optional[Dict[str, Any]] = None
    reverse_dcf: Optional[Dict[str, Any]] = None
    monte_carlo: Optional[Dict[str, Any]] = None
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


class ResearchPipelineStepRequest(BaseModel):
    """One declarative step inside POST /api/v1/research/engine/pipelines/run."""

    model_config = ConfigDict(extra="forbid")

    step_id: str = Field(min_length=1)
    module_id: str = Field(min_length=1)
    depends_on: List[str] = Field(default_factory=list)
    inputs: Dict[str, Any] = Field(default_factory=dict)
    config: Dict[str, Any] = Field(default_factory=dict)
    input_bindings: Dict[str, str] = Field(default_factory=dict)
    optional: bool = False


class ResearchPipelineRunRequest(BaseModel):
    """Structured POST body for /api/v1/research/engine/pipelines/run."""

    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(default="research_pipeline", min_length=1)
    name: str = ""
    as_of_date: Optional[str] = None
    instrument_id: Optional[str] = None
    research_mode: bool = False
    fail_fast: bool = True
    steps: List[ResearchPipelineStepRequest] = Field(min_length=1)


class ResearchPipelineRunResponse(BaseModel):
    """Structured response envelope for /api/v1/research/engine/pipelines/run."""

    model_config = ConfigDict(extra="allow")

    pipeline_id: str
    status: str
    as_of_date: str
    execution_order: List[str] = Field(default_factory=list)
    steps: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    pipeline_hash: str
    data_available_cutoff: Optional[str] = None
    warnings: List[str] = Field(default_factory=list)
    blockers: List[str] = Field(default_factory=list)
    elapsed_ms: float = 0.0
