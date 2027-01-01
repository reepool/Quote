"""Pluggable Research Support Engine v2 module protocol, registry, and service."""

from .builtin_modules import (
    BetaMultiBenchmarkModule,
    CompanyProfileAnnualKnowledgeModule,
    DcfV2ValuationModule,
    DcfValuationModule,
    FinancialQualityModule,
    RelativeValuationModule,
    build_default_registry,
)
from .contracts import (
    ModuleCategory,
    ModuleExecutionResult,
    ModuleReadiness,
    ResearchExecutionContext,
    ResearchModule,
    ResearchModuleSpec,
    stable_payload_hash,
)
from .decision_modules import (
    BayesianUpdateModule,
    ConditionalEventProbabilityModule,
    MacroAndMarketRegimeModule,
    PositionSizingModule,
)
from .pipeline import (
    BindingResolutionError,
    PipelineExecutionResult,
    PipelineStepResult,
    PipelineStepSpec,
    PipelineValidationError,
    ResearchPipelineRunner,
    ResearchPipelineSpec,
    resolve_binding_path,
    validate_and_sort_pipeline,
)
from .registry import ResearchModuleRegistry, UnknownResearchModuleError
from .service import ResearchEngineService

__all__ = [
    "BayesianUpdateModule",
    "BetaMultiBenchmarkModule",
    "BindingResolutionError",
    "CompanyProfileAnnualKnowledgeModule",
    "ConditionalEventProbabilityModule",
    "DcfV2ValuationModule",
    "DcfValuationModule",
    "FinancialQualityModule",
    "MacroAndMarketRegimeModule",
    "ModuleCategory",
    "ModuleExecutionResult",
    "ModuleReadiness",
    "PipelineExecutionResult",
    "PipelineStepResult",
    "PipelineStepSpec",
    "PipelineValidationError",
    "PositionSizingModule",
    "RelativeValuationModule",
    "ResearchEngineService",
    "ResearchExecutionContext",
    "ResearchModule",
    "ResearchModuleRegistry",
    "ResearchModuleSpec",
    "ResearchPipelineRunner",
    "ResearchPipelineSpec",
    "UnknownResearchModuleError",
    "build_default_registry",
    "resolve_binding_path",
    "stable_payload_hash",
    "validate_and_sort_pipeline",
]
