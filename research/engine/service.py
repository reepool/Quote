"""Service facade for listing, inspecting, and executing pluggable research modules."""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Optional

from .builtin_modules import build_default_registry
from .contracts import (
    ModuleCategory,
    ModuleExecutionResult,
    ResearchExecutionContext,
    ResearchModuleSpec,
)
from .pipeline import (
    PipelineExecutionResult,
    ResearchPipelineRunner,
    ResearchPipelineSpec,
)
from .registry import ResearchModuleRegistry


class ResearchEngineService:
    """Thin Layer 3 orchestration facade over ``ResearchModuleRegistry``."""

    def __init__(self, registry: Optional[ResearchModuleRegistry] = None) -> None:
        self.registry = registry if registry is not None else build_default_registry()
        self.pipeline_runner = ResearchPipelineRunner(self.registry)

    def list_modules(
        self,
        *,
        category: Optional[ModuleCategory | str] = None,
        enabled_only: bool = False,
    ) -> List[ResearchModuleSpec]:
        return self.registry.list_specs(category=category, enabled_only=enabled_only)

    def get_module_schema(self, module_id: str) -> Dict[str, Any]:
        return self.registry.get_schema(module_id)

    async def run_module(
        self,
        module_id: str,
        *,
        inputs: Optional[Dict[str, Any]] = None,
        config: Optional[Dict[str, Any]] = None,
        as_of_date: Optional[str] = None,
        instrument_id: Optional[str] = None,
        research_mode: bool = False,
        caller: str = "api",
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        resolved_date = str(as_of_date or date.today().isoformat())[:10]
        resolved_instrument = instrument_id or (inputs or {}).get("instrument_id")
        context = ResearchExecutionContext(
            as_of_date=resolved_date,
            instrument_id=resolved_instrument,
            research_mode=research_mode,
            caller=caller,
        )
        return await self.registry.execute(
            module_id,
            context=context,
            inputs=inputs,
            config=config,
            services=services,
        )

    async def run_pipeline(
        self,
        spec: ResearchPipelineSpec | Dict[str, Any],
        *,
        services: Optional[Dict[str, Any]] = None,
        caller: str = "api",
    ) -> PipelineExecutionResult:
        validated = (
            spec
            if isinstance(spec, ResearchPipelineSpec)
            else ResearchPipelineSpec.model_validate(spec)
        )
        return await self.pipeline_runner.run(
            validated,
            services=services,
            caller=caller,
        )


__all__ = ["ResearchEngineService"]
