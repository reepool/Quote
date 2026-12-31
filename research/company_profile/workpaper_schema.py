"""Workpaper metadata, review/repair/source/use Pydantic models, and CompanyProfileWorkpaper."""

from __future__ import annotations

import hashlib
import json
import re
from .models import ReportIdentity
from collections.abc import Mapping, Sequence
from pydantic import Field, model_serializer, model_validator
from typing import Any, Literal

from .workpaper_validation import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    CONTEXT_EVIDENCE_REVIEW_POLICIES,
    ELEMENT_LABELS,
    FEATURE_ELEMENT,
    STAGE_BOUND_REVIEW_POLICIES,
    SUPPLY_CHAIN_LABELS,
    WORKPAPER_CONTEXT_EVIDENCE_POLICY,
    WORKPAPER_SCHEMA,
    WORKPAPER_STAGE_PROMPT_VERSION,
    WorkpaperElement,
    WorkpaperElements,
    WorkpaperEvidence,
    WorkpaperFact,
    WorkpaperSupplyChain,
    _Model,
    _check_fact_source,
    _source_spelling_enabled,
    workpaper_elements,
)


class WorkpaperSection(_Model):
    section_id: str = Field(min_length=1)
    section_path: tuple[str, ...] = Field(min_length=1)
    start_page: int = Field(ge=1)
    end_page: int = Field(ge=1)
    rationale: str = Field(min_length=1)

    @model_validator(mode="after")
    def ordered_pages(self):
        if self.end_page < self.start_page:
            raise ValueError("section end precedes its start")
        return self

class WorkpaperReadingScope(_Model):
    sections: tuple[WorkpaperSection, ...] = Field(min_length=1)
    unread_or_deferred: tuple[str, ...] = ()
    selection_rationale: str = Field(min_length=1)
    stop_reason: str = Field(min_length=1)
    transcription_version: str = "source_page_text.v1"

class WorkpaperModelUsage(_Model):
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    total_tokens: int | None = Field(default=None, ge=0)

class WorkpaperModelCall(_Model):
    purpose: Literal[
        "select_profile_sections", "extract_profile_workpaper",
        "review_profile_workpaper", "repair_profile_workpaper",
        "verify_profile_workpaper_repair",
    ]
    request_id: str = Field(min_length=1)
    request_hash: str | None = None
    response_hash: str | None = None
    source_label: str | None = None
    model: str | None = None
    reported_model: str | None = None
    selected_profile: str | None = None
    logical_profile: str | None = None
    route_fingerprint: str | None = None
    finish_reason: str | None = None
    reasoning_effort: str | None = None
    contract_status: Literal["accepted", "rejected", "unknown"] = "unknown"
    usage: WorkpaperModelUsage = Field(default_factory=WorkpaperModelUsage)
    scope_kind: Literal["report_heading_index", "selected_source_sections"]
    heading_count: int | None = Field(default=None, ge=0)
    section_ids: tuple[str, ...] = ()
    physical_pages: tuple[int, ...] = ()

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.reported_model is None:
            payload.pop("reported_model", None)
        return payload

class WorkpaperFormatNormalization(_Model):
    policy: Literal["terminal_object_and_root_fields.v1"] = "terminal_object_and_root_fields.v1"
    original_content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    normalized_object_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    operations: tuple[str, ...] = Field(min_length=1)

class WorkpaperUnreadNormalization(_Model):
    policy: Literal["enrichment_empty_unread_status.v1"] = "enrichment_empty_unread_status.v1"
    original_content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    normalized_object_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    target_elements: tuple[str, ...] = Field(min_length=1)
    normalized_elements: tuple[str, ...] = Field(min_length=1)

class WorkpaperCompleteConsumption(_Model):
    """Local consumption of original complete JSON, never a new supplier success."""

    policy: Literal["complete_saved_response.v1"] = "complete_saved_response.v1"
    original_content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    normalized_object_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    original_contract_status: Literal["rejected", "accepted"] = "rejected"

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.original_contract_status == "rejected":
            payload.pop("original_contract_status", None)
        return payload

class WorkpaperGenerationMetadata(_Model):
    prompt_version: str = Field(min_length=1)
    preprocessing_version: str = Field(min_length=1)
    section_guide_version: str | None = None
    selection: WorkpaperModelCall
    extraction: WorkpaperModelCall
    extraction_phases: tuple[WorkpaperModelCall, ...] = ()
    local_format_normalization: WorkpaperFormatNormalization | None = None
    local_schema_normalization: WorkpaperUnreadNormalization | None = None
    local_complete_consumption: WorkpaperCompleteConsumption | None = None
    local_metric_format_policy: Literal[
        "source_metric_unparsed_value_null.v4.local-preservation",
        "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling",
    ] | None = None

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if not self.extraction_phases:
            payload.pop("extraction_phases", None)
        if self.local_format_normalization is None:
            payload.pop("local_format_normalization", None)
        if self.local_schema_normalization is None:
            payload.pop("local_schema_normalization", None)
        if self.local_complete_consumption is None:
            payload.pop("local_complete_consumption", None)
        if self.local_metric_format_policy is None:
            payload.pop("local_metric_format_policy", None)
        return payload

    @model_validator(mode="after")
    def stages_match(self):
        if self.selection.purpose != "select_profile_sections":
            raise ValueError("selection model attribution has wrong purpose")
        if self.extraction.purpose != "extract_profile_workpaper":
            raise ValueError("extraction model attribution has wrong purpose")
        if self.extraction_phases:
            if len(self.extraction_phases) < 2:
                raise ValueError("extraction_phases requires at least two extraction phases")
            if any(call.purpose != "extract_profile_workpaper" for call in self.extraction_phases):
                raise ValueError("extraction_phases attribution has wrong purpose")
            if self.extraction_phases[0] != self.extraction:
                raise ValueError("extraction must match Phase A of extraction_phases")
        if self.local_format_normalization is not None and (
            self.extraction.contract_status != "rejected"
            or self.extraction.response_hash != self.local_format_normalization.original_content_sha256
        ):
            raise ValueError("local format normalization must retain the rejected original hash")
        if self.local_schema_normalization is not None and (
            self.local_format_normalization is not None
            or self.extraction.contract_status != "rejected"
            or self.extraction.response_hash != self.local_schema_normalization.original_content_sha256
        ):
            raise ValueError("local schema normalization must retain its rejected original hash")
        if self.local_complete_consumption is not None and (
            self.local_format_normalization is not None or self.local_schema_normalization is not None
            or self.extraction.contract_status != self.local_complete_consumption.original_contract_status
            or self.extraction.response_hash != self.local_complete_consumption.original_content_sha256
        ):
            raise ValueError("local complete consumption must retain its original contract status and hash")
        return self

def extraction_calls(generation: WorkpaperGenerationMetadata) -> tuple[WorkpaperModelCall, ...]:
    """Return authoritative extraction calls without duplicating Phase A."""
    return generation.extraction_phases if generation.extraction_phases else (generation.extraction,)

class WorkpaperReviewMetricLimit(_Model):
    """Model source-review limit on exact original positions, not a corrected metric."""

    fact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    narrative_supported: Literal[True]
    metric_indices: tuple[int, ...] = Field(min_length=1)

    @model_validator(mode="before")
    @classmethod
    def strict_positions(cls, value):
        if isinstance(value, Mapping):
            indices = value.get("metric_indices")
            if (value.get("narrative_supported") is not True or not isinstance(indices, (list, tuple))
                or any(type(index) is not int or index < 0 for index in indices)):
                raise ValueError("metric limit requires explicit narrative support and nonnegative integer indices")
        return value

class WorkpaperReviewFindingDraft(_Model):
    finding_id: str = Field(min_length=1)
    element: str = Field(min_length=1)
    severity: Literal["material", "minor"]
    issue_type: Literal[
        "unsupported_claim", "contradicts_source", "wrong_subject", "wrong_period",
        "wrong_column", "wrong_unit_or_denominator", "unsupported_causality",
        "material_omission", "other",
    ]
    action: Literal["quarantine", "correct", "possible_omission", "human_review", "limit_metrics"]
    affected_fact_id: str | None = None
    evidence_ids: tuple[str, ...] = Field(min_length=1)
    explanation: str = Field(min_length=1)
    metric_limit: WorkpaperReviewMetricLimit | None = None

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.metric_limit is None:
            payload.pop("metric_limit", None)
        return payload

class WorkpaperReviewResponse(_Model):
    reviewed_fact_ids: tuple[str, ...]
    findings: tuple[WorkpaperReviewFindingDraft, ...] = ()

class WorkpaperReviewSubjectScopeLimit(_Model):
    """Support for the original assertion, without asserting its scope enum."""

    fact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    narrative_supported: Literal[True]
    period_supported: Literal[True]
    evidence_supported: Literal[True]

    @model_validator(mode="before")
    @classmethod
    def strict_support(cls, value):
        if isinstance(value, Mapping) and any(value.get(key) is not True for key in (
            "narrative_supported", "period_supported", "evidence_supported",
        )):
            raise ValueError("subject scope limit requires explicit true narrative/period/evidence support")
        return value

class WorkpaperSubjectReviewFindingDraft(WorkpaperReviewFindingDraft):
    """Only the opted-in wire advertises the new action and support payload."""

    action: Literal["quarantine", "correct", "possible_omission", "human_review", "limit_metrics", "limit_subject_scope"]
    subject_scope_limit: WorkpaperReviewSubjectScopeLimit | None = None

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        for key in ("metric_limit", "subject_scope_limit"):
            if getattr(self, key) is None:
                payload.pop(key, None)
        return payload

class WorkpaperSubjectReviewResponse(WorkpaperReviewResponse):
    findings: tuple[WorkpaperSubjectReviewFindingDraft, ...] = ()

class WorkpaperRepairResponse(_Model):
    """Raw candidates: identities first, then each full fact is validated locally."""

    repaired_facts: tuple[dict[str, Any], ...]

class WorkpaperIndependentRepairResponse(WorkpaperRepairResponse):
    """V3 wire only; keep groups until identity and per-candidate checks run."""

    narrative_facts: tuple[dict[str, Any], ...] = ()

def _independent_fact_schema(schema):
    schema["$defs"]["WorkpaperNarrativeFact"] = {
        **schema["$defs"]["WorkpaperFact"],
        "properties": {**schema["$defs"]["WorkpaperFact"]["properties"],
                       "metrics": {"type": "array", "items": {"$ref": "#/$defs/WorkpaperMetric"}, "maxItems": 0}},
        "required": list(dict.fromkeys([*schema["$defs"]["WorkpaperFact"].get("required", ()), "metrics"])),
    }

def workpaper_repair_wire_schema(*, business_role_policy=None, prompt_version=None) -> dict:
    """Request full typed facts even though local consumption isolates bad ones."""
    independent = (business_role_policy == BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
                   and prompt_version != WORKPAPER_STAGE_PROMPT_VERSION)
    schema = (WorkpaperIndependentRepairResponse if independent else WorkpaperRepairResponse).model_json_schema()
    fact_schema = WorkpaperFact.model_json_schema()
    schema["$defs"] = fact_schema.pop("$defs", {})
    schema["$defs"]["WorkpaperFact"] = fact_schema
    schema["properties"]["repaired_facts"]["items"] = {"$ref": "#/$defs/WorkpaperFact"}
    if independent:
        _independent_fact_schema(schema)
        schema["properties"]["narrative_facts"]["items"] = {"$ref": "#/$defs/WorkpaperNarrativeFact"}
        schema["required"] = ["repaired_facts", "narrative_facts"]
    return schema

class WorkpaperRepairCheck(_Model):
    fact_id: str = Field(min_length=1)
    accepted: bool
    evidence_ids: tuple[str, ...] = Field(min_length=1)
    explanation: str = Field(min_length=1)

class WorkpaperRepairVerificationResponse(_Model):
    checked_fact_ids: tuple[str, ...]
    checks: tuple[WorkpaperRepairCheck, ...]

class WorkpaperReviewFinding(_Model):
    finding_id: str = Field(min_length=1)
    element: str = Field(min_length=1)
    severity: Literal["material", "minor"]
    issue_type: Literal[
        "unsupported_claim", "contradicts_source", "wrong_subject", "wrong_period",
        "wrong_column", "wrong_unit_or_denominator", "unsupported_causality",
        "material_omission", "other",
    ]
    affected_fact_id: str | None = None
    related_fact_id: str | None = None
    evidence_ids: tuple[str, ...]
    explanation: str = Field(min_length=1)
    resolution: Literal[
        "quarantined", "corrected_pending_trust", "unresolved",
        "omission_candidate", "repair_rejected", "verification_failed", "metrics_limited",
        "subject_scope_limited",
    ]
    original_fact: WorkpaperFact | None = None
    revised_fact: WorkpaperFact | None = None
    metric_limit: WorkpaperReviewMetricLimit | None = None
    subject_scope_limit: WorkpaperReviewSubjectScopeLimit | None = None
    # Local consumer marker, never advertised as a model-authored opinion field.
    subject_scope_evidence_policy: Literal["source_review_known_context_evidence.v1"] | None = None

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.metric_limit is None:
            payload.pop("metric_limit", None)
        if self.subject_scope_limit is None:
            payload.pop("subject_scope_limit", None)
        if self.subject_scope_evidence_policy is None:
            payload.pop("subject_scope_evidence_policy", None)
        return payload

    @model_validator(mode="after")
    def metric_limit_is_bound(self):
        if self.resolution == "metrics_limited":
            limit = self.metric_limit
            fact = self.original_fact
            if (limit is None or fact is None or self.affected_fact_id != fact.fact_id
                or limit.fact_sha256 != workpaper_fact_hash(fact)
                or len(set(limit.metric_indices)) != len(limit.metric_indices)
                or any(i >= len(fact.metrics) for i in limit.metric_indices)):
                raise ValueError("metric-only review requires exact original fact/hash and unique valid indices")
        elif self.metric_limit is not None:
            raise ValueError("metric-only support cannot accompany a whole-fact resolution")
        if self.resolution == "subject_scope_limited":
            limit, fact = self.subject_scope_limit, self.original_fact
            if (limit is None or fact is None or self.affected_fact_id != fact.fact_id
                or self.revised_fact is not None or limit.fact_sha256 != workpaper_fact_hash(fact)
                or (not set(fact.evidence_ids) <= set(self.evidence_ids)
                    if self.subject_scope_evidence_policy == WORKPAPER_CONTEXT_EVIDENCE_POLICY
                    else set(self.evidence_ids) != set(fact.evidence_ids))
                or len(self.evidence_ids) != len(set(self.evidence_ids))
                or self.issue_type not in {"wrong_subject", "other"} or not self.explanation.strip()):
                raise ValueError("subject scope review requires exact fact/hash, all evidence and specific scope reason")
        elif self.subject_scope_limit is not None:
            raise ValueError("subject scope support cannot accompany another resolution")
        if self.subject_scope_evidence_policy is not None and self.resolution != "subject_scope_limited":
            raise ValueError("context evidence policy requires a subject scope limit")
        return self

class WorkpaperReviewExecutionFailure(_Model):
    """Local execution diagnostics; never a model-authored quality decision."""

    purpose: Literal["review_profile_workpaper", "repair_profile_workpaper", "verify_profile_workpaper_repair"]
    kind: Literal["empty_response", "gateway_error", "contract_error"]
    code: str = Field(min_length=1)
    requested_profile: str | None = None
    selected_profile: str | None = None
    source_label: str | None = None
    model: str | None = None

class WorkpaperSourceRequest(_Model):
    """A concrete missing-source question, not an assertion about unread text."""

    request_id: str = Field(min_length=1)
    element: str
    question: str = Field(min_length=1, max_length=1200)
    reason: str = Field(min_length=1)
    priority: Literal["core", "supplementary"]

    @model_validator(mode="after")
    def concrete_question(self):
        if self.element not in {*ELEMENT_LABELS, *SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT}:
            raise ValueError("unknown source-request element")
        if any(not value.strip() for value in (self.request_id, self.question, self.reason)):
            raise ValueError("source request requires a concrete question and reason")
        return self

class WorkpaperSourceOutcome(_Model):
    """Model judgment bound by the program to exact current reviewed facts."""

    request_id: str = Field(min_length=1)
    status: Literal["resolved", "partial", "unresolved"]
    supporting_fact_ids: tuple[str, ...] = ()
    supporting_fact_hashes: dict[str, str] = Field(default_factory=dict)
    judgment_request_id: str | None = None
    reason: str = Field(min_length=1)
    remaining_question: str | None = Field(default=None, min_length=1, max_length=1200)

    @model_validator(mode="after")
    def current_support(self):
        ids = self.supporting_fact_ids
        if (not self.request_id.strip() or not self.reason.strip()
            or any(not fid.strip() for fid in ids) or len(set(ids)) != len(ids)
            or set(ids) != self.supporting_fact_hashes.keys()
            or any(not re.fullmatch(r"[0-9a-f]{64}", h) for h in self.supporting_fact_hashes.values())):
            raise ValueError("source outcome requires unique IDs and exact fact hashes")
        if self.status in {"resolved", "partial"} and not ids:
            raise ValueError("source progress requires reviewed supporting facts")
        if self.status == "resolved" and not (self.judgment_request_id or "").strip():
            raise ValueError("resolved source outcome requires its actual judgment call")
        if self.status == "partial" and not (self.remaining_question or "").strip():
            raise ValueError("partial source progress requires a remaining question")
        if self.status == "resolved" and self.remaining_question is not None:
            raise ValueError("resolved source outcome cannot retain a remaining question")
        return self

class WorkpaperQualityReview(_Model):
    status: Literal["completed", "completed_with_open_findings", "incomplete", "failed"]
    policy_version: str = "company_profile_workpaper_review.v1"
    original_draft_hash: str
    findings: tuple[WorkpaperReviewFinding, ...] = ()
    checked_fact_ids: tuple[str, ...] = ()
    calls: tuple[WorkpaperModelCall, ...] = ()
    retained_request_ids: tuple[str, ...] = ()
    locally_revalidated_request_ids: tuple[str, ...] = ()
    error: str | None = None
    checked_fact_hashes: dict[str, str] | None = None
    execution_failure: WorkpaperReviewExecutionFailure | None = None
    metric_limit_policy: Literal["source_review_exact_metric_limits.v1"] | None = None
    subject_scope_limit_policy: Literal["source_review_exact_subject_limits.v1"] | None = None
    # A new repair may use v4 even when its immutable author generation is old.
    local_metric_format_policy: Literal[
        "source_metric_unparsed_value_null.v4.local-preservation",
        "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling",
    ] | None = None
    source_acquisition_policy: Literal["source_acquisition.v1"] | None = None
    source_requests: tuple[WorkpaperSourceRequest, ...] = ()
    source_request_outcomes: tuple[WorkpaperSourceOutcome, ...] = ()
    source_request_notes: tuple[str, ...] = ()

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.checked_fact_hashes is None:
            payload.pop("checked_fact_hashes", None)
        if self.execution_failure is None:
            payload.pop("execution_failure", None)
        if self.metric_limit_policy is None:
            payload.pop("metric_limit_policy", None)
        if self.subject_scope_limit_policy is None:
            payload.pop("subject_scope_limit_policy", None)
        if self.local_metric_format_policy is None:
            payload.pop("local_metric_format_policy", None)
        for key in ("source_acquisition_policy", "source_requests", "source_request_outcomes", "source_request_notes"):
            if self.source_acquisition_policy is None or not getattr(self, key):
                payload.pop(key, None)
        return payload

def workpaper_fact_hash(fact: WorkpaperFact) -> str:
    """Bind a use/review decision to exact current text, metrics and references."""
    return hashlib.sha256(json.dumps(fact.model_dump(mode="json"), ensure_ascii=False, sort_keys=True).encode()).hexdigest()

class WorkpaperMetricRestriction(_Model):
    """An independent restriction on an original metric position, never a repair."""

    metric_index: int = Field(ge=0, strict=True)
    reason: str = Field(min_length=1)

class WorkpaperUseDecision(_Model):
    fact_id: str = Field(min_length=1)
    fact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    disposition: Literal["source_checked", "source_only", "withheld", "duplicate"]
    evidence_ids: tuple[str, ...] = Field(min_length=1)
    reason: str = Field(min_length=1)
    limitation: str | None = None
    metric_restrictions: tuple[WorkpaperMetricRestriction, ...] = ()
    subject_scope_restriction: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def source_checked_subject_restriction(self):
        if self.subject_scope_restriction is not None:
            if self.disposition != "source_checked":
                raise ValueError("subject scope restriction requires source_checked narrative")
            if not self.subject_scope_restriction.strip():
                raise ValueError("subject scope restriction requires a reason")
        return self

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if not self.metric_restrictions:
            payload.pop("metric_restrictions", None)
        if self.subject_scope_restriction is None:
            payload.pop("subject_scope_restriction", None)
        return payload

class WorkpaperGapDecision(_Model):
    """Local source judgment about one immutable prior reading gap."""

    parent_report: ReportIdentity
    parent_work_id: str = Field(min_length=1)
    parent_workpaper_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    parent_gap_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    status: Literal["resolved", "partial", "unresolved"]
    supporting_fact_ids: tuple[str, ...] = ()
    reason: str = Field(min_length=1)
    remaining_questions: tuple[str, ...] = ()

    @model_validator(mode="after")
    def explicit_outcome(self):
        if len(set(self.supporting_fact_ids)) != len(self.supporting_fact_ids):
            raise ValueError("duplicate supporting gap fact")
        if self.status in {"resolved", "partial"} and not self.supporting_fact_ids:
            raise ValueError("gap progress requires source-checked supporting facts")
        if self.status == "partial" and not self.remaining_questions:
            raise ValueError("partial gap progress requires remaining questions")
        if self.status == "resolved" and self.remaining_questions:
            raise ValueError("resolved gap cannot retain unanswered questions")
        return self

class WorkpaperUseReview(_Model):
    """Locally bound independent source review, never authored by extraction."""
    report: ReportIdentity
    reviewer: str = Field(min_length=1)
    reference: str = Field(min_length=1)
    reference_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    decisions: tuple[WorkpaperUseDecision, ...]
    gap_decisions: tuple[WorkpaperGapDecision, ...] = ()

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if not self.gap_decisions:
            payload.pop("gap_decisions", None)
        return payload

class WorkpaperAddendumSource(_Model):
    """Metadata binding one standalone S4b correction notice PDF to a primary V3 snapshot."""

    announcement_id: str = Field(min_length=1)
    source_announcement_id: str | None = None
    attachment_id: str | None = None
    content_hash: str = Field(min_length=1)
    title: str = Field(min_length=1)
    published_at: str = Field(min_length=1)
    affected_fact_ids: tuple[str, ...] = ()


class CompanyProfileWorkpaper(_Model):
    schema_version: Literal["company_profile_workpaper.v1"] = WORKPAPER_SCHEMA
    origin: Literal["human_reference", "llm_generated", "controlled_fixture"]
    report: ReportIdentity
    reading_scope: WorkpaperReadingScope
    elements: WorkpaperElements
    evidence: tuple[WorkpaperEvidence, ...]
    limitations: tuple[str, ...] = ()
    supply_chain: WorkpaperSupplyChain | None = None
    generation: WorkpaperGenerationMetadata | None = None
    quality_review: WorkpaperQualityReview | None = None
    standardization_notes: tuple[str, ...] = ()
    company_features: WorkpaperElement | None = None
    use_review: WorkpaperUseReview | None = None
    addendum_sources: tuple[WorkpaperAddendumSource, ...] | None = None

    @model_validator(mode="before")
    @classmethod
    def versioned_source_spelling(cls, data):
        # The existing author/reviewer version restores context on disk reads.
        if isinstance(data, Mapping):
            generation, review = data.get("generation") or {}, data.get("quality_review") or {}
            get = lambda value, key: value.get(key) if isinstance(value, Mapping) else getattr(value, key, None)
            enabled = (get(generation, "prompt_version") == WORKPAPER_STAGE_PROMPT_VERSION
                       or get(review, "policy_version") in STAGE_BOUND_REVIEW_POLICIES)
            local_policy = get(review, "local_metric_format_policy") or get(generation, "local_metric_format_policy")
            if enabled or local_policy:
                data = dict(data)
                context = {"source_spelling_v24": enabled, "workpaper_metric_format_policy": local_policy,
                           "local_metric_preservation_readback": True}
                for key, model in (("elements", WorkpaperElements), ("supply_chain", WorkpaperSupplyChain),
                                   ("company_features", WorkpaperElement), ("quality_review", WorkpaperQualityReview)):
                    if isinstance(data.get(key), Mapping):
                        data[key] = model.model_validate(data[key], context=context)
        return data

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if self.company_features is None:
            payload.pop(FEATURE_ELEMENT, None)
        if self.use_review is None:
            payload.pop("use_review", None)
        if not self.addendum_sources:
            payload.pop("addendum_sources", None)
        return payload

    @model_validator(mode="after")
    def source_integrity(self):
        sources = {item.evidence_id: item for item in self.evidence}
        if len(sources) != len(self.evidence):
            raise ValueError("duplicate evidence identity")
        addendum_hashes = {src.content_hash for src in (self.addendum_sources or ())}
        for item in self.evidence:
            if item.evidence_source_kind == "correction_addendum":
                if not addendum_hashes or item.document_version not in addendum_hashes:
                    raise ValueError("correction_addendum evidence document version not in addendum_sources")
            elif item.document_version != self.report.document_version:
                raise ValueError("evidence document version mismatch")
        if self.generation is not None:
            selected_ids = {item.section_id for item in self.reading_scope.sections}
            primary_source_pages = {
                span.page
                for item in self.evidence
                if item.evidence_source_kind != "correction_addendum"
                for span in item.source_spans
            }
            for call in extraction_calls(self.generation):
                if set(call.section_ids) != selected_ids:
                    raise ValueError("model extraction attribution does not match selected sections")
                if set(call.physical_pages) != primary_source_pages:
                    raise ValueError("model extraction attribution does not match supplied pages")
        if self.quality_review is not None:
            sources_set = set(sources)
            for finding in self.quality_review.findings:
                if set(finding.evidence_ids) - sources_set:
                    raise ValueError("review finding cites unknown source evidence")
        ids: set[str] = set()
        facts, fact_elements = {}, {}
        for name, section in workpaper_elements(self).items():
            for fact in section.facts:
                if fact.fact_id in ids:
                    raise ValueError("duplicate fact identity")
                ids.add(fact.fact_id)
                facts[fact.fact_id] = fact
                fact_elements[fact.fact_id] = name
                _check_fact_source(fact, sources, source_spelling=_source_spelling_enabled(self))
        if self.quality_review is not None:
            for finding in self.quality_review.findings:
                if finding.resolution == "subject_scope_limited":
                    if (finding.subject_scope_evidence_policy is not None
                        and self.quality_review.policy_version not in CONTEXT_EVIDENCE_REVIEW_POLICIES):
                        raise ValueError("context evidence requires its explicit new review policy")
                    if self.quality_review.subject_scope_limit_policy != "source_review_exact_subject_limits.v1":
                        raise ValueError("subject scope source review requires its explicit policy")
                    current = facts.get(finding.affected_fact_id)
                    if current is not None and (
                        workpaper_fact_hash(current) != finding.subject_scope_limit.fact_sha256
                        or fact_elements[current.fact_id] != finding.element
                    ):
                        raise ValueError("subject scope source review content/element is stale")
                if finding.resolution != "metrics_limited":
                    continue
                if self.quality_review.metric_limit_policy != "source_review_exact_metric_limits.v1":
                    raise ValueError("metric-only source review requires its explicit policy")
                current = facts.get(finding.affected_fact_id)
                if current is not None and workpaper_fact_hash(current) != finding.metric_limit.fact_sha256:
                    raise ValueError("metric-only source review content is stale")
        if self.use_review is not None:
            if self.use_review.report != self.report:
                raise ValueError("independent use review belongs to another report")
            seen = set()
            for decision in self.use_review.decisions:
                if decision.fact_id in seen or decision.fact_id not in facts:
                    raise ValueError("unknown or duplicate independent use-review fact")
                seen.add(decision.fact_id)
                if workpaper_fact_hash(facts[decision.fact_id]) != decision.fact_sha256:
                    raise ValueError("independent use-review fact content is stale")
                indices = [item.metric_index for item in decision.metric_restrictions]
                if len(indices) != len(set(indices)) or any(
                    index >= len(facts[decision.fact_id].metrics) for index in indices
                ):
                    raise ValueError("unknown, duplicate or out-of-range independent metric restriction")
                if set(decision.evidence_ids) - sources.keys():
                    raise ValueError("independent use review cites unknown evidence")
                if decision.subject_scope_restriction is not None and (
                    set(facts[decision.fact_id].evidence_ids) - set(decision.evidence_ids)
                ):
                    raise ValueError("subject scope restriction must cover all fact evidence")
            if self.use_review.gap_decisions:
                from .workpaper_delivery import project_workpaper_delivery

                # An independent judgment cannot promote an unverified repair
                # candidate into evidence that closes an acquisition gap.
                automatic = project_workpaper_delivery(self.model_copy(update={"use_review": None}))
                checked = {d.fact_id: d for d in self.use_review.decisions}
                supported = {entry["fact_id"] for entry in automatic["facts"]
                             if entry["fact"] is not None and entry["state"] in {"reviewed", "limited"}
                             and entry["review_basis"] == "model_source_check"}
                seen_gaps = set()
                for gap in self.use_review.gap_decisions:
                    key = (gap.parent_work_id, gap.parent_gap_sha256)
                    if gap.parent_report != self.report or key in seen_gaps:
                        raise ValueError("gap decision has a different report or duplicate parent gap")
                    seen_gaps.add(key)
                    for fid in gap.supporting_fact_ids:
                        decision = checked.get(fid)
                        if (fid not in supported or decision is None or decision.disposition != "source_checked"
                            or set(facts[fid].evidence_ids) - set(decision.evidence_ids)):
                            raise ValueError("gap support requires independent source check and valid model verification")
        return self

    def validate_pages(
        self,
        pages: Sequence[Mapping],
        *,
        addendum_pages: Mapping[str, Sequence[Mapping]] | None = None,
    ) -> None:
        """Check immutable source coordinates, not semantic truth or completeness."""
        by_page = {
            int(page.get("page", page.get("page_number"))): str(page["text"])
            for page in pages
        }
        addendum_by_hash: dict[str, dict[int, str]] = {}
        if addendum_pages:
            for doc_hash, doc_pages in addendum_pages.items():
                addendum_by_hash[str(doc_hash)] = {
                    int(page.get("page", page.get("page_number"))): str(page["text"])
                    for page in doc_pages
                }
        for item in self.evidence:
            if item.evidence_source_kind == "correction_addendum":
                target_pages = addendum_by_hash.get(item.document_version)
                if target_pages is None:
                    raise ValueError(
                        f"missing addendum_pages for correction_addendum evidence: {item.evidence_id}"
                    )
            else:
                target_pages = by_page
            for span in item.source_spans:
                if target_pages.get(span.page, "")[span.start:span.end] != span.quote:
                    raise ValueError(f"source span does not match supplied page: {item.evidence_id}")
