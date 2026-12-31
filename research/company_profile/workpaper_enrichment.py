"""Stock-specific supplemental reading plans; execution stays in TaskService."""
from __future__ import annotations

import hashlib
import json
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .models import ReportIdentity
from .workpaper import ELEMENT_LABELS, SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT, CompanyProfileWorkpaper


class EnrichmentTarget(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    element: str
    question: str = Field(min_length=1, max_length=1200)

    @model_validator(mode="after")
    def known_element(self):
        if self.element not in {*ELEMENT_LABELS, *SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT}:
            raise ValueError("unknown company-profile element")
        if not self.question.strip():
            raise ValueError("a concrete reading question is required")
        return self


class WorkpaperEnrichmentPlan(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["company_profile_enrichment.v1"] = "company_profile_enrichment.v1"
    request_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    base_work_id: str = Field(min_length=1)
    base_workpaper_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    report: ReportIdentity
    targets: tuple[EnrichmentTarget, ...] = Field(min_length=1, max_length=12)


def enrichment_plan_from_record(record, *, request_id: str, targets) -> WorkpaperEnrichmentPlan:
    from .runtime import CompanyProfileRuntimeRecordV3
    from .workpaper_review import workpaper_hash

    if not isinstance(record, CompanyProfileRuntimeRecordV3):
        raise ValueError("enrichment requires an existing annual-report workpaper")
    return WorkpaperEnrichmentPlan(request_id=request_id, base_work_id=record.work_id,
        base_workpaper_sha256=workpaper_hash(record.workpaper), report=record.report, targets=targets)


def matches_enrichment_read_parent(paper: CompanyProfileWorkpaper, expected_hash: str | None) -> bool:
    """Read an old supplement after adding independent use restrictions.

    A no-UseReview original must match byte-for-byte after removing only that
    independent annotation. Authored content, evidence and model review remain
    bound; task execution still requires the exact current full-paper hash.
    """
    from .workpaper_review import workpaper_hash

    return expected_hash == workpaper_hash(paper) or (
        paper.use_review is not None
        and expected_hash == workpaper_hash(paper.model_copy(update={"use_review": None}))
    )


def workpaper_gap_hash(gap: dict) -> str:
    """Hash the original gap declaration, excluding aggregate follow-up state."""
    aggregate = {"reading_work_id", "active", "superseded_by_review_work_id",
                 "supplemental_reading_work_ids", "follow_up_state", "gap_resolution"}
    declaration = {key: value for key, value in gap.items() if key not in aggregate}
    return hashlib.sha256(json.dumps(declaration, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def apply_enrichment_gap_decisions(records, facts, gaps, suggestions, superseded) -> list[dict]:
    """Apply exact local judgments; stale bindings stay visible and never close gaps."""
    errors = []
    for record in records.values():
        review = record.workpaper.use_review
        if review is None or not review.gap_decisions or record.work_id in superseded:
            continue
        raw_plan = record.execution.input_identity.processing_identity.get("workpaper_enrichment")
        plan = WorkpaperEnrichmentPlan.model_validate(raw_plan) if raw_plan else None
        for decision in review.gap_decisions:
            parent = records.get(decision.parent_work_id)
            matching = [gap for gap in gaps if gap["reading_work_id"] == decision.parent_work_id
                        and workpaper_gap_hash(gap) == decision.parent_gap_sha256]
            valid = (plan is not None and parent is not None
                and plan.report == decision.parent_report == parent.report == record.report
                and plan.base_work_id == decision.parent_work_id
                and plan.base_workpaper_sha256 == decision.parent_workpaper_sha256
                and matches_enrichment_read_parent(parent.workpaper, decision.parent_workpaper_sha256)
                and len(matching) == 1 and decision.parent_work_id not in superseded)
            if valid:
                gap = matching[0]
                supported = {entry["fact_id"] for entry in facts
                    if entry["reading_work_id"] == record.work_id and entry["element"] == gap["element"]
                    and entry["fact"] is not None and entry["state"] in {"reviewed", "limited"}
                    and entry["review_basis"] == "independent_source_check"}
                valid = (gap["element"] in {target.element for target in plan.targets}
                         and set(decision.supporting_fact_ids) <= supported)
            if not valid:
                errors.append({"reading_work_id": record.work_id, "parent_work_id": decision.parent_work_id,
                    "parent_gap_sha256": decision.parent_gap_sha256,
                    "reason": "缺口判定的父报告、底稿、原缺项或已核补充绑定不匹配，未关闭缺项。"})
                continue
            resolution = {**decision.model_dump(mode="json"), "reading_work_id": record.work_id,
                          "reviewer": review.reviewer, "reference": review.reference,
                          "reference_sha256": review.reference_sha256}
            gap.update(active=decision.status != "resolved", gap_resolution=resolution,
                       follow_up_state={"resolved": "resolved_by_source_checked_enrichment",
                                        "partial": "partially_resolved_by_source_checked_enrichment",
                                        "unresolved": "unresolved_after_source_checked_enrichment"}[decision.status])
            # Only suggestions explicitly carrying the original declaration are
            # related; a same-element or same-fact match alone is insufficient.
            for suggestion in suggestions:
                if (suggestion["reading_work_id"] == decision.parent_work_id
                    and suggestion["element"] == gap["element"]
                    and suggestion.get("fact_id") == gap.get("fact_id")
                    and suggestion.get("reason") in gap.get("reasons", ())):
                    suggestion.update(active=decision.status != "resolved", gap_resolution=resolution)
    return errors


def apply_source_request_outcomes(records, facts, gaps, suggestions, superseded) -> list[dict]:
    """Close only a model request with exact parent, call and supported-content links."""
    from .workpaper_source_requests import validated_source_request_outcomes
    errors = []
    for record in records.values():
        paper = record.workpaper
        review = paper.quality_review
        outcomes = getattr(review, "source_request_outcomes", ()) if review else ()
        if (not outcomes or getattr(review, "source_acquisition_policy", None) != "source_acquisition.v1"
            or record.work_id in superseded):
            continue
        identity = record.execution.input_identity.processing_identity
        context = identity.get("workpaper_source_request_context")
        try:
            plan = WorkpaperEnrichmentPlan.model_validate(identity.get("workpaper_enrichment"))
        except (ValueError, TypeError):
            plan = None
        base = records.get(plan.base_work_id) if plan else None
        parent = records.get(context.get("parent_work_id")) if isinstance(context, dict) else None
        valid_parent = (plan is not None and base is not None and parent is not None
            and plan.report == parent.report == base.report == record.report
            and matches_enrichment_read_parent(base.workpaper, plan.base_workpaper_sha256)
            and matches_enrichment_read_parent(parent.workpaper, context.get("parent_workpaper_sha256"))
            and context.get("report") == record.report.model_dump(mode="json")
            and parent.work_id not in superseded)
        parent_review = parent.workpaper.quality_review if valid_parent else None
        questions_by_id = {q.request_id: q for q in getattr(parent_review, "source_requests", ())}
        requested = {q.get("request_id"): q for q in context.get("requests", ())
                     if isinstance(q, dict)} if valid_parent else {}
        supported = {entry["fact_id"] for entry in facts if entry["reading_work_id"] == record.work_id
            and entry["fact"] is not None and entry["state"] in {"reviewed", "limited"}
            and entry["review_basis"] in {"model_source_check", "independent_source_check"}}
        current_judgments = {item.request_id for item in validated_source_request_outcomes(paper)}
        for outcome in outcomes:
            question = questions_by_id.get(outcome.request_id)
            matching = [gap for gap in gaps if valid_parent and gap["reading_work_id"] == parent.work_id
                        and gap.get("source_request_id") == outcome.request_id]
            valid = (valid_parent and question is not None and len(matching) == 1
                and outcome.request_id in current_judgments
                and requested.get(outcome.request_id) == question.model_dump(mode="json")
                and any(t.element == question.element and t.question == question.question for t in plan.targets))
            ids = set(outcome.supporting_fact_ids)
            if outcome.status in {"resolved", "partial"}:
                valid = valid and bool(ids) and ids <= supported
            if not valid:
                errors.append({"reading_work_id": record.work_id, "source_request_id": outcome.request_id,
                    "reason": "补源判定未匹配父报告、原问题、有效判定调用或当前已核内容，保留原缺项。"})
                continue
            gap = matching[0]
            if (gap.get("gap_resolution", {}).get("status") == "resolved"
                and outcome.status != "resolved"):
                continue  # A later limited packet does not erase earlier acquired support.
            resolution = {**outcome.model_dump(mode="json"), "reading_work_id": record.work_id,
                "review_basis": "model_source_acquisition", "parent_work_id": parent.work_id,
                "parent_workpaper_sha256": context["parent_workpaper_sha256"],
                "remaining_questions": [outcome.remaining_question] if outcome.remaining_question else []}
            state = {"resolved": "resolved_by_model_source_acquisition",
                     "partial": "partially_resolved_by_model_source_acquisition",
                     "unresolved": "unresolved_after_model_source_acquisition"}[outcome.status]
            gap.update(active=outcome.status != "resolved", gap_resolution=resolution, follow_up_state=state)
            for suggestion in suggestions:
                if (suggestion["reading_work_id"] == parent.work_id
                    and suggestion.get("source_request_id") == outcome.request_id):
                    suggestion.update(active=outcome.status != "resolved", gap_resolution=resolution,
                                      follow_up_state=state)
    return errors
