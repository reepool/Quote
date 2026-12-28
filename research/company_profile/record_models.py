"""Runtime persistence models and core assessment schemas for company profiles.

Extracted from ``core_assessment_projection.py``, ``core_skeleton.py``, and
``runtime.py`` (ARCH-17) with zero legacy rule-engine or V2 dependencies.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from .execution import COMMON_CORE_MAPPING_VERSION, CompanyProfileExecutionRecord
from .models import PRODUCTION_AUTHORIZATION, ChapterTask, ReportIdentity
from .workpaper import CompanyProfileWorkpaper

CORE_DIMENSION_IDS = (
    "principal_business",
    "products_services",
    "revenue_model",
)
COMMON_CORE_RUNTIME_SCHEMA = "company_profile_common_core_runtime.v1"
COMMON_CORE_STORAGE_NAMESPACE = "company_profile_common_core.v1"
COMMON_CORE_WRITER_NAME = "company_profile_research_writer.v1"


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class CoreDimensionAssessment(_StrictModel):
    dimension_id: Literal["principal_business", "products_services", "revenue_model"]
    answered: bool
    supporting_record_ids: tuple[str, ...] = ()
    evidence_ids: tuple[str, ...] = ()
    excerpt: str | None = None
    anchor: dict[str, Any] | None = None
    missing_reason: (
        Literal[
            "no_accepted_evidence",
            "overview_lacks_dimension",
            "numeric_total_only",
            "no_qualifying_source",
        ]
        | None
    ) = None


class CompanyProfileCoreAssessment(_StrictModel):
    mapping_version: Literal["company_profile_common_core_mapping.v1"] = (
        COMMON_CORE_MAPPING_VERSION
    )
    production_authorization: Literal["not_authorized"] = PRODUCTION_AUTHORIZATION
    report: ReportIdentity
    principal_business: CoreDimensionAssessment
    products_services: CoreDimensionAssessment
    revenue_model: CoreDimensionAssessment
    core_complete: bool

    @property
    def dimensions(self) -> tuple[CoreDimensionAssessment, ...]:
        return (
            self.principal_business,
            self.products_services,
            self.revenue_model,
        )


class ActivatedChapter(_StrictModel):
    chapter_task: ChapterTask
    role: Literal["common_core", "enhancement"]
    status: Literal["activated", "not_applicable", "not_activated"]
    reason: Literal[
        "common_core_overview",
        "owned_heading",
        "no_owned_heading",
        "explicit_negation",
        "not_enabled_in_this_slice",
    ]


class CompanyProfileRuntimeRecord(_StrictModel):
    schema_version: Literal["company_profile_common_core_runtime.v1"] = (
        COMMON_CORE_RUNTIME_SCHEMA
    )
    storage_namespace: Literal["company_profile_common_core.v1"] = (
        COMMON_CORE_STORAGE_NAMESPACE
    )
    writer: Literal["company_profile_research_writer.v1"] = COMMON_CORE_WRITER_NAME
    production_authorization: Literal["not_authorized"] = PRODUCTION_AUTHORIZATION
    work_id: str = Field(min_length=1)
    report: ReportIdentity
    assessment: CompanyProfileCoreAssessment
    activated_chapters: tuple[ActivatedChapter, ...]
    evidence_gap_codes: tuple[str, ...]
    provider_calls: tuple[str, ...]
    provider_blocked: bool
    execution: CompanyProfileExecutionRecord
    legacy_writers_invoked: tuple[str, ...] = ()


class CompanyProfileRuntimeRecordV3(CompanyProfileRuntimeRecord):
    schema_version: Literal["company_profile_common_core_runtime.v3"] = (
        "company_profile_common_core_runtime.v3"
    )
    workpaper: CompanyProfileWorkpaper
    workpaper_receipts: tuple[dict[str, Any], ...] = ()


def json_compatible(model: BaseModel) -> dict[str, Any]:
    """Serialize any Pydantic model to JSON-compatible primitive objects."""
    return model.model_dump(mode="json")
