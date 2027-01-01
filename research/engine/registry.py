"""Central in-process registry for pluggable research modules."""

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional

from .contracts import (
    ModuleCategory,
    ModuleExecutionResult,
    ModuleReadiness,
    ResearchExecutionContext,
    ResearchModule,
    ResearchModuleSpec,
    stable_payload_hash,
)


class UnknownResearchModuleError(KeyError):
    """Raised when an unregistered module_id is requested."""


class ResearchModuleRegistry:
    """Thread-safe lightweight registry managing discoverable research modules."""

    def __init__(self) -> None:
        self._modules: Dict[str, ResearchModule] = {}

    def register(self, module: ResearchModule, *, replace: bool = False) -> None:
        module_id = str(module.module_id).strip()
        if not module_id:
            raise ValueError("module_id must be non-empty")
        if module_id in self._modules and not replace:
            raise ValueError(f"research module already registered: {module_id}")
        self._modules[module_id] = module

    def unregister(self, module_id: str) -> None:
        self._modules.pop(module_id, None)

    def has(self, module_id: str) -> bool:
        return module_id in self._modules

    def get(self, module_id: str) -> ResearchModule:
        module = self._modules.get(module_id)
        if module is None:
            raise UnknownResearchModuleError(f"Unknown research module: {module_id}")
        return module

    def list_specs(
        self,
        *,
        category: Optional[ModuleCategory | str] = None,
        enabled_only: bool = False,
    ) -> List[ResearchModuleSpec]:
        category_filter = (
            category.value if isinstance(category, ModuleCategory) else (str(category).strip() if category else None)
        )
        specs: List[ResearchModuleSpec] = []
        for module in self._modules.values():
            if enabled_only and not module.enabled:
                continue
            spec = module.spec()
            if category_filter and spec.category.value != category_filter:
                continue
            specs.append(spec)
        return sorted(specs, key=lambda item: item.module_id)

    def get_schema(self, module_id: str) -> Dict[str, Any]:
        spec = self.get(module_id).spec()
        return spec.model_dump(mode="json")

    def check_readiness(
        self,
        module_id: str,
        context: ResearchExecutionContext,
        config: Optional[Dict[str, Any]] = None,
    ) -> ModuleReadiness:
        module = self.get(module_id)
        return module.check_readiness(context, dict(config or {}))

    async def execute(
        self,
        module_id: str,
        *,
        context: ResearchExecutionContext,
        inputs: Optional[Dict[str, Any]] = None,
        config: Optional[Dict[str, Any]] = None,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        module = self.get(module_id)
        raw_inputs = dict(inputs or {})
        raw_config = dict(config or {})
        if context.instrument_id and "instrument_id" not in raw_inputs:
            if "instrument_id" in module.input_model.model_fields:
                raw_inputs["instrument_id"] = context.instrument_id
        validated_inputs = module.input_model.model_validate(raw_inputs)
        validated_config = module.config_model.model_validate(raw_config)
        started = time.perf_counter()
        result = await module.execute(
            context,
            validated_inputs,
            validated_config,
            services=services,
        )
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
        if not result.input_hash:
            result.input_hash = stable_payload_hash(
                {"context": context.model_dump(mode="json", exclude={"extra"}), "inputs": validated_inputs.model_dump(mode="json")}
            )
        if not result.parameter_hash:
            result.parameter_hash = stable_payload_hash(validated_config.model_dump(mode="json"))
        result.elapsed_ms = elapsed_ms
        return result


__all__ = [
    "ResearchModuleRegistry",
    "UnknownResearchModuleError",
]
