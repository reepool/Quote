"""Typed contracts for pluggable Quote research engine modules."""

from __future__ import annotations

import hashlib
import json
from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, List, Optional, Type

from pydantic import BaseModel, ConfigDict, Field


class ModuleCategory(str, Enum):
    """Canonical category taxonomy for pluggable research modules."""

    DATA_VIEW = "data_view"
    PRIMITIVE = "primitive"
    VALUATION_MODEL = "valuation_model"
    DECISION_LOGIC = "decision_logic"


class ResearchModuleSpec(BaseModel):
    """Declarative metadata and JSON-Schema contract for one research module."""

    model_config = ConfigDict(extra="forbid")

    module_id: str = Field(min_length=1)
    version: str = Field(min_length=1)
    category: ModuleCategory
    display_name: str = Field(min_length=1)
    description: str = Field(default="")
    enabled: bool = True
    pit_enforced: bool = True
    requires_storage: bool = False
    tags: List[str] = Field(default_factory=list)
    input_schema: Dict[str, Any] = Field(default_factory=dict)
    config_schema: Dict[str, Any] = Field(default_factory=dict)
    output_schema: Dict[str, Any] = Field(default_factory=dict)


class ModuleReadiness(BaseModel):
    """Uniform pre- or post-execution readiness evaluation."""

    model_config = ConfigDict(extra="allow")

    status: str = "production_ready"
    ready: bool = True
    blockers: List[str] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    missing_fields: List[str] = Field(default_factory=list)


class ResearchExecutionContext(BaseModel):
    """Point-in-time execution context passed to every research module."""

    model_config = ConfigDict(extra="allow", arbitrary_types_allowed=True)

    as_of_date: str = Field(min_length=8)
    instrument_id: Optional[str] = None
    research_mode: bool = False
    caller: str = "api"
    extra: Dict[str, Any] = Field(default_factory=dict)


class ModuleExecutionResult(BaseModel):
    """Standardized output envelope emitted by every research module execution."""

    model_config = ConfigDict(extra="allow")

    module_id: str
    version: str
    status: str
    data: Dict[str, Any] = Field(default_factory=dict)
    readiness: ModuleReadiness = Field(default_factory=ModuleReadiness)
    assumptions: Dict[str, Any] = Field(default_factory=dict)
    warnings: List[str] = Field(default_factory=list)
    blockers: List[str] = Field(default_factory=list)
    input_hash: str
    parameter_hash: str
    data_available_cutoff: Optional[str] = None
    lineage: Dict[str, Any] = Field(default_factory=dict)
    elapsed_ms: float = 0.0


def stable_payload_hash(payload: Any) -> str:
    """Compute a deterministic short SHA-256 hash for module inputs or configs."""
    encoded = json.dumps(
        payload if payload is not None else {},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


class ResearchModule(ABC):
    """Base interface implemented by all pluggable Quote research modules."""

    module_id: str
    version: str
    category: ModuleCategory
    display_name: str
    description: str = ""
    enabled: bool = True
    pit_enforced: bool = True
    requires_storage: bool = False
    tags: tuple[str, ...] = ()

    input_model: Type[BaseModel]
    config_model: Type[BaseModel]
    output_model: Type[BaseModel]

    def spec(self) -> ResearchModuleSpec:
        """Build the discoverable spec including Pydantic JSON Schemas."""
        return ResearchModuleSpec(
            module_id=self.module_id,
            version=self.version,
            category=self.category,
            display_name=self.display_name,
            description=self.description,
            enabled=self.enabled,
            pit_enforced=self.pit_enforced,
            requires_storage=self.requires_storage,
            tags=list(self.tags),
            input_schema=self.input_model.model_json_schema(),
            config_schema=self.config_model.model_json_schema(),
            output_schema=self.output_model.model_json_schema(),
        )

    def check_readiness(
        self,
        context: ResearchExecutionContext,
        config: Dict[str, Any],
    ) -> ModuleReadiness:
        """Check whether the module can execute under the given context/config."""
        del context, config
        return ModuleReadiness(status="production_ready", ready=self.enabled)

    @abstractmethod
    async def execute(
        self,
        context: ResearchExecutionContext,
        inputs: BaseModel,
        config: BaseModel,
        *,
        services: Optional[Dict[str, Any]] = None,
    ) -> ModuleExecutionResult:
        """Execute the module with validated input and configuration models."""


__all__ = [
    "ModuleCategory",
    "ModuleExecutionResult",
    "ModuleReadiness",
    "ResearchExecutionContext",
    "ResearchModule",
    "ResearchModuleSpec",
    "stable_payload_hash",
]
