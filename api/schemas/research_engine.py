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
