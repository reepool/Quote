"""Local source-question normalization and current-content outcome binding.

Execution, parent-record lookup and enrichment remain with their existing owners.
Nothing here infers whether a business question has been answered.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping
from typing import Any

from pydantic import create_model

from .models import ReportIdentity
from .workpaper import (
    SOURCE_ACQUISITION_POLICY, SOURCE_REQUEST_CONTEXT_FLAG,
    WorkpaperSourceOutcome, WorkpaperSourceRequest, workpaper_elements, workpaper_fact_hash,
)

SOURCE_ACQUISITION_INSTRUCTIONS = """Within this EXISTING source review, assess whether the CURRENT supplied material
is sufficient to explain (1) the company's actual role/responsibilities, (2) what it
delivers as products/services, and (3) the consideration/earning mechanism. Read their
substance, not populated fields, company/industry names or keyword matches.
When insufficient, either initial review or final verification may suggest at most
six concrete standalone reading questions in source_requests:
{element, question (at most 1200 characters), reason, priority
(core or supplementary)}. The program assigns request_id. Ask specifically what
information is needed to understand the business; do not prescribe an answer.
These are acquisition metadata, not economic facts: no evidence from unread pages
is required. Unread/unfound is unknown, not 'not disclosed'. A few useful autonomous
company features are welcome; ordinary numbers and supply-chain detail need not be
complete. Do not request repairs for immaterial synonyms or directory wording.
If source_request_context is supplied, report progress on its ORIGINAL questions with
source_request_outcomes using their request_id values, without repeating those same
element/question pairs in source_requests. Different new questions, including useful
autonomous company features, may still be kept as readable source_requests suggestions
in this initial review or its own final. A new suggestion does not trigger a second
acquisition, another model call or a new stage; execution limits remain with the task owner.
Each outcome has request_id, status (resolved/partial/unresolved), supporting_fact_ids,
reason, remaining_question (required for partial). Do not generate fact hashes or
judgment_request_id: the program binds both hashes and the actual judging call.
Judge progress semantically against the actual original question and current facts.
Resolved/partial require supporting facts genuinely checked in this stage or already
source-checked unchanged facts supplied with it. A candidate still needs its OWN
accepted final check. Same field/element or fact ID does not prove an answer.
At final verification, judge the CURRENT candidate content again; an earlier resolved
judgment cannot approve changed text. Missing/invalid outcomes remain unconfirmed.
These optional source fields extend only this stage's existing response contract;
all original findings, fact/metric scope, source and final-check requirements remain.
"""


def source_response_type(base):
    """Extend only an opted-in stage's existing response, preserving all base fields."""
    return create_model(base.__name__ + "SourceAcquisition", __base__=base,
        source_requests=(Any, None), source_request_outcomes=(Any, None))


def _question_key(element, question):
    return element, " ".join(question.split())


def _request_id(report, work_id, element, question):
    key = [report.model_dump(mode="json"), work_id, *_question_key(element, question)]
    digest = hashlib.sha256(json.dumps(key, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    return "source-request-" + digest[:24]


def normalize_source_requests(raw, *, report, work_id, exclude_requests=()):
    """Normalize up to six stage suggestions, excluding exact prior question pairs.

    Existing context questions use outcomes; distinct new questions remain readable
    suggestions. Normalization never schedules acquisition or a model call.
    """
    if raw is None:
        return (), ()
    if not isinstance(raw, (list, tuple)):
        return (), ("source_requests隔离：应为问题列表。",)
    requests, notes, seen = [], [], set()
    excluded = {_question_key(r.element, r.question) for r in exclude_requests}
    for index, item in enumerate(raw):
        try:
            if not isinstance(item, Mapping):
                raise ValueError("request must be an object")
            value = WorkpaperSourceRequest.model_validate({**item, "request_id": "pending"})
            key = _question_key(value.element, value.question)
            if key in excluded:
                raise ValueError("existing element/question pair; keep it once, using outcomes for original context progress")
            if key in seen:
                raise ValueError("duplicate concrete source question")
            seen.add(key)
            if len(requests) == 6:
                raise ValueError("stage permits at most six source suggestions")
            requests.append(value.model_copy(update={"request_id": _request_id(
                report, work_id, value.element, value.question)}))
        except (ValueError, TypeError) as exc:
            notes.append(f"source_requests[{index}]隔离：{exc}")
    return tuple(requests), tuple(notes)


def source_request_context(identity, *, report):
    """Validate origin context structure, report and current enrichment targets.

    The request origin may be an ancestor of the plan's immediate base. B2 and the
    reader verify the actual same-report origin record/hash and the direct base
    separately. This local check does not open a store or reconstruct that chain.
    """
    raw = identity.get(SOURCE_REQUEST_CONTEXT_FLAG)
    if raw is None:
        return (), ()
    try:
        if not isinstance(raw, Mapping) or set(raw) != {
            "parent_work_id", "parent_workpaper_sha256", "report", "requests",
        }:
            raise ValueError("original parent/report/requests context is required")
        from .workpaper_enrichment import WorkpaperEnrichmentPlan

        plan = WorkpaperEnrichmentPlan.model_validate(identity.get("workpaper_enrichment"))
        if not isinstance(raw["parent_work_id"], str) or not raw["parent_work_id"].strip():
            raise ValueError("source context requires a nonempty origin reading ID")
        if (not isinstance(raw["parent_workpaper_sha256"], str)
            or not re.fullmatch(r"[0-9a-fA-F]{64}", raw["parent_workpaper_sha256"])):
            raise ValueError("source context origin hash must contain 64 hex characters")
        if ReportIdentity.model_validate(raw["report"]) != report or plan.report != report:
            raise ValueError("source context and enrichment must match the current report")
        if not isinstance(raw["requests"], (list, tuple)) or not raw["requests"]:
            raise ValueError("original parent requests are required")
    except (ValueError, TypeError) as exc:
        return (), (f"source_request_context隔离：{exc}",)
    requests, notes, seen, questions = [], [], set(), set()
    targets = {_question_key(t.element, t.question) for t in plan.targets}
    for index, item in enumerate(raw["requests"]):
        try:
            value = WorkpaperSourceRequest.model_validate(item)
            key = _question_key(value.element, value.question)
            if value.request_id in seen or key in questions or key not in targets or len(requests) == 6:
                raise ValueError("unknown target or duplicate/excess original request")
            seen.add(value.request_id)
            questions.add(key)
            requests.append(value)
        except (ValueError, TypeError) as exc:
            notes.append(f"source_request_context.requests[{index}]隔离：{exc}")
    return tuple(requests), tuple(notes)


def bind_source_request_outcomes(raw, *, requests, checked_fact_hashes, judgment_request_id=None):
    """Consume model judgments individually; hashes come only from reviewed content.

    Callers pass hashes of facts both supplied to this stage and still currently
    usable. An old resolved judgment cannot approve different repaired content.
    """
    if raw is None:
        return (), ()
    if not isinstance(raw, (list, tuple)):
        return (), ("source_request_outcomes隔离：应为结果列表。",)
    known = {r.request_id for r in requests}
    counts = Counter(item.get("request_id") for item in raw
                     if isinstance(item, Mapping) and isinstance(item.get("request_id"), str))
    outcomes, notes = [], []
    for index, item in enumerate(raw):
        try:
            if not isinstance(item, Mapping):
                raise ValueError("outcome must be an object")
            rid = item.get("request_id")
            if not isinstance(rid, str) or rid not in known or counts[rid] != 1:
                raise ValueError("unknown or duplicate original request ID")
            ids = item.get("supporting_fact_ids", ())
            if (not isinstance(ids, (list, tuple)) or any(not isinstance(fid, str) for fid in ids)
                or any(fid not in checked_fact_hashes for fid in ids)):
                raise ValueError("supporting fact is absent, withheld, stale or lacks its own source check/final")
            outcomes.append(WorkpaperSourceOutcome.model_validate({**item,
                "supporting_fact_hashes": {fid: checked_fact_hashes[fid] for fid in ids},
                "judgment_request_id": judgment_request_id}))
        except (ValueError, TypeError) as exc:
            notes.append(f"source_request_outcomes[{index}]隔离：{exc}")
    return tuple(outcomes), tuple(notes)


def source_checked_fact_hashes(paper):
    """Current independently usable initial/final facts, including faithful limits.

    A partial review failure cannot erase another fact's valid check. Independent
    use restrictions take precedence over model judgments.
    """
    review = paper.quality_review
    if review is None:
        return {}
    sections = {s.section_id for s in paper.reading_scope.sections}
    pages = {s.page for e in paper.evidence for s in e.source_spans}

    def valid_call(purpose):
        return paper.origin == "llm_generated" and any(
            c.purpose == purpose and c.contract_status == "accepted" and c.finish_reason == "stop"
            and c.model and c.source_label and c.request_hash and c.response_hash
            and c.scope_kind == "selected_source_sections" and sections and pages
            and set(c.section_ids) == sections and set(c.physical_pages) == pages
            for c in review.calls)

    from .workpaper_review import initial_review_calls_valid

    initial = initial_review_calls_valid(paper, require_request_hash=True)
    final = valid_call("verify_profile_workpaper_repair")
    checked = Counter(review.checked_fact_ids)
    decisions = {d.fact_id: d for d in paper.use_review.decisions} if paper.use_review else {}
    hashes = {}
    for element in workpaper_elements(paper).values():
        for fact in element.facts:
            fid, digest = fact.fact_id, workpaper_fact_hash(fact)
            decision = decisions.get(fid)
            if decision is not None:
                if decision.disposition == "source_checked" and decision.fact_sha256 == digest:
                    hashes[fid] = digest
                continue
            issues = [f for f in review.findings if f.affected_fact_id == fid and f.original_fact is not None]
            if any(f.resolution not in {"corrected_pending_trust", "metrics_limited", "subject_scope_limited"}
                   for f in issues):
                continue
            corrected = [f for f in review.findings if f.resolution == "corrected_pending_trust"
                         and f.revised_fact is not None and f.revised_fact.fact_id == fid]
            if corrected:
                if final and all(workpaper_fact_hash(f.revised_fact) == digest for f in corrected):
                    hashes[fid] = digest
            elif initial and checked[fid] == 1 and (review.checked_fact_hashes or {}).get(fid) == digest:
                hashes[fid] = digest
    return hashes


def validated_source_request_outcomes(paper, *, checked_fact_hashes=None):
    """Return only still-bound saved judgments for A's original read projection.

    Parent/report/enrichment and request membership must additionally be checked
    against the actual parent record by the caller. No parent state is written here.
    """
    review = paper.quality_review
    if review is None or review.source_acquisition_policy != SOURCE_ACQUISITION_POLICY:
        return ()
    current = source_checked_fact_hashes(paper) if checked_fact_hashes is None else checked_fact_hashes
    facts = {f.fact_id: workpaper_fact_hash(f) for e in workpaper_elements(paper).values() for f in e.facts}
    counts = Counter(o.request_id for o in review.source_request_outcomes)
    sections = {s.section_id for s in paper.reading_scope.sections}
    pages = {s.page for e in paper.evidence for s in e.source_spans}

    def judged(outcome):
        calls = [c for c in review.calls if c.request_id == outcome.judgment_request_id]
        if len(calls) != 1:
            return False
        call = calls[0]
        if not (call.purpose in {"review_profile_workpaper", "verify_profile_workpaper_repair"}
                and call.contract_status == "accepted" and call.finish_reason == "stop"
                and call.model and call.source_label and call.request_hash and call.response_hash
                and call.scope_kind == "selected_source_sections" and sections and pages
                and set(call.section_ids) == sections and set(call.physical_pages) == pages):
            return False
        # An initial call never read a subsequently changed candidate.
        return call.purpose != "review_profile_workpaper" or all(
            (review.checked_fact_hashes or {}).get(fid) == digest
            for fid, digest in outcome.supporting_fact_hashes.items())

    return tuple(o for o in review.source_request_outcomes if counts[o.request_id] == 1 and judged(o) and all(
        current.get(fid) == digest == facts.get(fid) for fid, digest in o.supporting_fact_hashes.items()))
