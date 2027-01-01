"""Pluggable Research Support Engine v2 module protocol, registry, and service."""

from .builtin_modules import (
    BetaMultiBenchmarkModule,
    CompanyProfileAnnualKnowledgeModule,
    DcfValuationModule,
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
from .registry import ResearchModuleRegistry, UnknownResearchModuleError
from .service import ResearchEngineService

__all__ = [
    "BetaMultiBenchmarkModule",
    "CompanyProfileAnnualKnowledgeModule",
    "DcfValuationModule",
    "ModuleCategory",
    "ModuleExecutionResult",
    "ModuleReadiness",
    "RelativeValuationModule",
    "ResearchEngineService",
    "ResearchExecutionContext",
    "ResearchModule",
    "ResearchModuleRegistry",
    "ResearchModuleSpec",
    "UnknownResearchModuleError",
    "build_default_registry",
    "stable_payload_hash",
]
