"""Main workpaper review orchestration loop."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from .contracts import SemanticProviderError
from .workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    BUSINESS_ROLE_QUALITATIVE_CORE_POLICY,
    BUSINESS_ROLE_REVIEW_FLAG,
    BUSINESS_ROLE_REVIEW_POLICY,
    CONTEXT_EVIDENCE_REVIEW_POLICIES,
    ELEMENT_LABELS,
    FEATURE_ELEMENT,
    SOURCE_ACQUISITION_FLAG,
    SOURCE_ACQUISITION_POLICY,
    SOURCE_FOLLOW_UP_FLAG,
    SOURCE_REQUEST_CONTEXT_FLAG,
    STAGE_BOUND_REVIEW_POLICIES,
    SUPPLY_CHAIN_LABELS,
    WORKPAPER_BUSINESS_ROLE_INSTRUCTIONS,
    WORKPAPER_COMPACT_CORE_INSTRUCTIONS,
    WORKPAPER_COMPACT_PROMPT_VERSION,
    WORKPAPER_CONTEXT_EVIDENCE_POLICY,
    WORKPAPER_FOCUSED_REVIEW_POLICY,
    WORKPAPER_INDEPENDENT_CORE_INSTRUCTIONS,
    WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS,
    WORKPAPER_SOURCE_CHECK_INSTRUCTIONS,
    WORKPAPER_STAGE_PROMPT_VERSION,
    WorkpaperFact,
    WorkpaperIndependentRepairResponse,
    WorkpaperQualityReview,
    WorkpaperRepairResponse,
    WorkpaperRepairVerificationResponse,
    WorkpaperReviewExecutionFailure,
    WorkpaperReviewFinding,
    _check_fact_source,
    qualify_workpaper_display,
    standardize_workpaper_metrics,
    workpaper_element_payloads,
    workpaper_fact_hash,
    workpaper_validation_context,
)
from .workpaper_metric_format import (
    EXACT_DECIMAL_METRIC_FORMAT_POLICY,
    LOCAL_PRESERVATION_POLICIES,
    METRIC_FORMAT_FLAG,
    normalize_directional_metric_format,
)
from .workpaper_sections import SectionPacket
from .workpaper_source_requests import (
    SOURCE_ACQUISITION_INSTRUCTIONS,
    bind_source_request_outcomes,
    normalize_source_requests,
    source_checked_fact_hashes,
    source_request_context,
    validated_source_request_outcomes,
)
from collections import Counter
from collections.abc import Mapping
from typing import Any
from utils.llm.errors import LlmError

from .workpaper_review_policy import (
    COMPACT_REPAIR_INSTRUCTIONS,
    COMPACT_REVIEW_INSTRUCTIONS,
    COMPACT_VERIFY_INSTRUCTIONS,
    CURRENT_DRAFT_REVIEW_POLICY,
    DEFAULT_FOCUSED_REVIEW_SHARD_SIZE,
    EVIDENCE_REPAIR_INSTRUCTIONS,
    EVIDENCE_REVIEW_INSTRUCTIONS,
    EVIDENCE_VERIFY_INSTRUCTIONS,
    FOCUSED_MACRO_ENRICH_REVIEW_INSTRUCTIONS,
    FOCUSED_MACRO_REVIEW_INSTRUCTIONS,
    FOCUSED_REPAIR_INSTRUCTIONS,
    FOCUSED_SHARD_REVIEW_INSTRUCTIONS,
    FOCUSED_VERIFY_INSTRUCTIONS,
    METRIC_LIMIT_INSTRUCTIONS,
    METRIC_LIMIT_POLICY,
    REPAIR_INSTRUCTIONS,
    REVIEW_INSTRUCTIONS,
    REVIEW_LOCAL_ADDITIONS_POLICY,
    REVIEW_OWNER_BINDING_FLAG,
    REVIEW_OWNER_BINDING_POLICIES,
    REVIEW_OWNER_BINDING_POLICY,
    REVIEW_POLICY,
    SAVED_REVIEW_RESUME_POLICY,
    SAVED_WIRE_FOLLOWUP_POLICY,
    SCOPE_REVIEW_INDEX_INSTRUCTIONS,
    STAGE_REPAIR_INSTRUCTIONS,
    SUBJECT_LIMIT_FLAG,
    SUBJECT_LIMIT_INSTRUCTIONS,
    SUBJECT_LIMIT_POLICY,
    SUBJECT_METRIC_LIMIT_INSTRUCTIONS,
    SUBJECT_REVIEW_POLICIES,
    SUBJECT_REVIEW_POLICY,
    VERIFY_INSTRUCTIONS,
    _definition_evidence_ids,
    _fact_map,
    _macro_draft_summary,
    _merge_focused_initial_responses,
    _partition_facts_for_focused_review,
    _scope_review_index,
    _shard_draft_payload,
    _shard_packet_and_scope,
    _source_validation_feedback,
    current_review_draft,
    workpaper_hash,
)
from .workpaper_review_recovery import _project, _reconsume_saved_review

def _facade():
    mod = sys.modules.get('research.company_profile.workpaper_review')
    if mod is not None:
        return mod
    from . import workpaper_review
    return workpaper_review


def review_workpaper(
    paper, *, packet: SectionPacket, provider, work_id: str, identity: Mapping,
    resume: Mapping | None = None, _retained_only: bool = False,
):
    """Bounded local correction; any failure leaves a queryable limited projection."""
    from .workpaper_llm import (_model_call, METRIC_FORMAT_INSTRUCTIONS,
        EXACT_DECIMAL_METRIC_INSTRUCTIONS,
        EARNING_FIRST_SECTION_GUIDE_VERSION, EARNING_FIRST_INSTRUCTIONS,
        EARNING_CONSIDERATION_SECTION_GUIDE_VERSION, EARNING_CONSIDERATION_INSTRUCTIONS,
        EVIDENCE_REVIEW_SECTION_GUIDES)
    from .workpaper_semantic_policy import (
        SEMANTIC_BOUNDARY_FLAG, SEMANTIC_BOUNDARY_INSTRUCTIONS,
        PRIOR_READING_SCOPES_FLAG, COMPLEMENTARY_READING_INSTRUCTIONS,
        resolve_semantic_boundary_policy,
    )

    boundary_policy = resolve_semantic_boundary_policy(identity.get(SEMANTIC_BOUNDARY_FLAG))

    wire_resume = resume if (resume or {}).get("mode") == SAVED_WIRE_FOLLOWUP_POLICY else None
    if wire_resume is not None and identity.get(REVIEW_OWNER_BINDING_FLAG) == REVIEW_LOCAL_ADDITIONS_POLICY:
        raise ValueError("saved-wire continuation requires the original v1 owner binding policy")
    wire_receipts = tuple((wire_resume or {}).get("receipts") or ())
    wire_index = 0
    if wire_resume is not None:
        if (wire_resume.get("original_draft_hash") != workpaper_hash(paper)
            or wire_resume.get("document_version") != paper.report.document_version):
            raise ValueError("saved-wire continuation draft/source changed")
        resume = None  # Legacy resume decoding and historical policies are unchanged.

    def stage_id(suffix):
        original_id = (wire_resume or {}).get("original_work_id", "") + suffix
        return original_id if any(r["request_id"] == original_id for r in wire_receipts) else work_id + suffix

    facts = _fact_map(paper)
    sources = {item.evidence_id: item for item in paper.evidence}
    original_hash = workpaper_hash(paper)
    findings, replacements, calls = [], {}, []
    target_notes = []
    scope_note_ids = set()
    evidence_review = identity.get("section_guide_version") in EVIDENCE_REVIEW_SECTION_GUIDES
    scope_limitations = {} if evidence_review else None
    recovery = identity.get("workpaper_review_recovery") or {}
    author_notes = (evidence_review and paper.quality_review is None and paper.use_review is None
                    and identity.get("source_recheck_policy") != CURRENT_DRAFT_REVIEW_POLICY
                    and not recovery.get("prior_use_review") and not recovery.get("prior_quality_review"))
    draft = current_review_draft(paper, include_limitations=author_notes)
    supplied_limitations = tuple(note for element in [draft, *workpaper_element_payloads(draft).values()]
                                 for note in element["limitations"])
    checked = ()
    error = None
    status = "failed"
    initial_contract_valid = False
    active_purpose = "review_profile_workpaper"
    execution_failure = None
    review_id = stage_id(":workpaper:review")
    repair_id = stage_id(":workpaper:repair")
    verify_id = stage_id(":workpaper:repair-verify")
    call_ids = {review_id, repair_id, verify_id}
    real = identity.get("execution_mode") == "provider"
    role_policy = identity.get(BUSINESS_ROLE_REVIEW_FLAG)
    if role_policy not in (None, BUSINESS_ROLE_REVIEW_POLICY, BUSINESS_ROLE_QUALITATIVE_CORE_POLICY, BUSINESS_ROLE_INDEPENDENT_CORE_POLICY):
        raise ValueError("unknown workpaper business role review policy")
    independent = role_policy == BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    stage_bound = independent and identity.get("prompt_version") == WORKPAPER_STAGE_PROMPT_VERSION
    compact_core = independent and identity.get("prompt_version") in {WORKPAPER_COMPACT_PROMPT_VERSION, WORKPAPER_STAGE_PROMPT_VERSION}
    repair_response_type = WorkpaperIndependentRepairResponse if independent and not stage_bound else WorkpaperRepairResponse
    metric_limits_enabled = identity.get("workpaper_metric_limit_policy") == METRIC_LIMIT_POLICY
    subject_policy = (resume or identity).get(SUBJECT_LIMIT_FLAG)
    subject_limits_enabled = subject_policy == SUBJECT_LIMIT_POLICY
    if subject_policy is not None and not subject_limits_enabled:
        raise ValueError("unknown subject scope limit policy")
    review_policy = ((resume or {}).get("review_policy_version")
                     or identity.get("workpaper_review_policy") or (SUBJECT_REVIEW_POLICY if subject_limits_enabled else REVIEW_POLICY))
    if subject_limits_enabled != (review_policy in SUBJECT_REVIEW_POLICIES):
        raise ValueError("subject scope limits require the explicit v16 review policy")
    context_evidence = review_policy in CONTEXT_EVIDENCE_REVIEW_POLICIES
    focused_review = review_policy == WORKPAPER_FOCUSED_REVIEW_POLICY
    owner_binding = identity.get(REVIEW_OWNER_BINDING_FLAG)
    if owner_binding is not None and (
        owner_binding not in REVIEW_OWNER_BINDING_POLICIES
        or not stage_bound or review_policy not in STAGE_BOUND_REVIEW_POLICIES
    ):
        raise ValueError("review owner binding requires the explicit stage-bound review policy")
    response_type = _facade()._review_response_type(subject_policy)
    source_policy = identity.get(SOURCE_ACQUISITION_FLAG)
    if source_policy not in (None, SOURCE_ACQUISITION_POLICY):
        raise ValueError("unknown source acquisition policy")
    source_enabled = source_policy == SOURCE_ACQUISITION_POLICY
    source_requests, source_notes, source_phases = (), [], []
    context_requests, context_notes = source_request_context(identity, report=paper.report) if source_enabled else ((), ())
    source_notes.extend(context_notes)
    source_follow_up = SOURCE_REQUEST_CONTEXT_FLAG in identity or bool(identity.get(SOURCE_FOLLOW_UP_FLAG))
    verify_response_type = WorkpaperRepairVerificationResponse
    if source_enabled:
        response_type = _facade().source_response_type(response_type)
        verify_response_type = _facade().source_response_type(verify_response_type)
    metric_instructions = SUBJECT_METRIC_LIMIT_INSTRUCTIONS if subject_limits_enabled else METRIC_LIMIT_INSTRUCTIONS

    prior_receipts = tuple((resume or {}).get("receipts") or ())
    retained_quality = None
    historical_receipts = ()
    if (resume or {}).get("saved_response_policy") is not None:
        if (resume["saved_response_policy"] != SAVED_REVIEW_RESUME_POLICY
            or owner_binding != REVIEW_OWNER_BINDING_POLICY):
            raise ValueError("saved response continuation requires explicit owner binding")
        # Re-derive outcomes from the unchanged historical bytes on every fresh
        # runtime, rather than trusting caller-provided completed facts/verdicts.
        reconsumed = _reconsume_saved_review(paper, prior_receipts, identity)
        if workpaper_hash(reconsumed) != resume.get("reconsumed_workpaper_sha256"):
            raise ValueError("saved review input or reconsumed outcomes changed")
        retained_quality = reconsumed.quality_review
        historical_receipts = prior_receipts[1:]
        prior_receipts = prior_receipts[:1]
    prior_by_purpose = {item.get("purpose"): item for item in prior_receipts}
    prior_macro_receipt = None
    prior_shard_receipts: list[tuple[int, Mapping]] = []
    locally_revalidated = []
    resume_mode = (resume or {}).get("mode", "verify_only")
    full_section_ids = tuple(item.section_id for item in paper.reading_scope.sections)
    full_pages = tuple(sorted({span.page for item in paper.evidence for span in item.source_spans}))
    if resume is not None:
        if resume.get("original_draft_hash") != original_hash:
            raise ValueError("review continuation belongs to a different original draft")
        if resume.get("document_version") != paper.report.document_version:
            raise ValueError("review continuation belongs to a different source version")
        if resume_mode not in {"verify_only", "repair_and_verify"}:
            raise ValueError("unknown review continuation mode")
        expected = {"review_profile_workpaper"}
        if resume_mode == "verify_only":
            expected.add("repair_profile_workpaper")
        if focused_review:
            prior_review_receipts = tuple(item for item in prior_receipts if item.get("purpose") == "review_profile_workpaper")
            prior_repair_receipts = tuple(item for item in prior_receipts if item.get("purpose") == "repair_profile_workpaper")
            if (any(item.get("purpose") not in expected for item in prior_receipts)
                or not prior_review_receipts
                or len(prior_repair_receipts) != (1 if resume_mode == "verify_only" else 0)):
                raise ValueError("focused review continuation requires complete shard+macro receipts and matching repair stage")
            if resume_mode == "repair_and_verify" and resume.get("repair_response") is not None:
                raise ValueError("review-only continuation must not contain an existing repair")
            macros = [r for r in prior_review_receipts if str(r.get("request_id", "")).endswith(":workpaper:review:macro")]
            shards = [r for r in prior_review_receipts if ":workpaper:review:shard-" in str(r.get("request_id", ""))]
            if len(macros) != 1 or len(macros) + len(shards) != len(prior_review_receipts) or (facts and not shards):
                raise ValueError("focused review continuation requires exactly one macro receipt and matching shard receipts")
            prior_macro_receipt = macros[0]
            indexed_shards_map: dict[int, tuple[int, Mapping]] = {}
            for r in shards:
                m = re.search(r":workpaper:review:shard-(\d+)(?::retry-(\d+))?$", str(r.get("request_id", "")))
                if m is None or int(m.group(1)) < 1:
                    raise ValueError("invalid focused review shard request_id")
                idx_num = int(m.group(1))
                retry_num = int(m.group(2) or 0)
                existing = indexed_shards_map.get(idx_num)
                if existing is not None and existing[0] == retry_num:
                    raise ValueError("duplicate focused review shard index")
                if existing is None or retry_num > existing[0]:
                    indexed_shards_map[idx_num] = (retry_num, r)
            prior_shard_receipts = [(idx_num, pair[1]) for idx_num, pair in sorted(indexed_shards_map.items())]
            responses_by_id = resume.get("review_responses_by_request_id")
            if not isinstance(responses_by_id, Mapping) or set(responses_by_id) != {r["request_id"] for r in prior_review_receipts}:
                raise ValueError("focused review continuation requires review_responses_by_request_id matching retained receipts")
            for receipt in prior_review_receipts:
                if resume_mode == "repair_and_verify" and receipt.get("finish_reason") != "stop":
                    raise ValueError("review-only continuation requires complete stopped shard+macro responses")
                raw = receipt.get("raw_content")
                if (not receipt.get("response_payload") or receipt.get("contract_status") != "accepted"
                    or receipt["response_payload"] != responses_by_id.get(receipt["request_id"])
                    or not isinstance(raw, str)
                    or hashlib.sha256(raw.encode()).hexdigest() != receipt.get("response_hash")
                    or json.loads(raw) != receipt["response_payload"]):
                    raise ValueError("retained focused review responses must match their original receipt hashes")
            if resume_mode == "verify_only":
                repair_receipt = prior_repair_receipts[0]
                eligible_repair = (
                    resume.get("revalidate_rejected_repair") is True
                    and repair_receipt.get("contract_status") == "rejected"
                    and repair_receipt.get("contract_error") == "schema_validation_error"
                    and repair_receipt.get("finish_reason") == "stop"
                )
                raw = repair_receipt.get("raw_content")
                if (not repair_receipt.get("response_payload")
                    or (repair_receipt.get("contract_status") != "accepted" and not eligible_repair)
                    or repair_receipt["response_payload"] != resume.get("repair_response")
                    or not isinstance(raw, str)
                    or hashlib.sha256(raw.encode()).hexdigest() != repair_receipt.get("response_hash")
                    or json.loads(raw) != repair_receipt["response_payload"]):
                    raise ValueError("retained repair response must match its original receipt hash")
                if eligible_repair:
                    locally_revalidated.append(repair_receipt["request_id"])
                    repair_response_type.model_validate(resume["repair_response"])
            call_scopes = resume.get("call_scopes") if isinstance(resume.get("call_scopes"), Mapping) else {}
            for receipt in (*prior_review_receipts, *prior_repair_receipts):
                scope = call_scopes.get(receipt["request_id"], {})
                sec_ids = tuple(scope.get("section_ids")) if scope.get("section_ids") else full_section_ids
                pgs = tuple(scope.get("physical_pages")) if scope.get("physical_pages") else full_pages
                calls.append(_model_call(
                    (receipt,), purpose=receipt["purpose"], request_id=receipt["request_id"],
                    section_ids=sec_ids, pages=pgs,
                    include_rejected=receipt["request_id"] in locally_revalidated,
                ))
        else:
            if len(prior_receipts) != len(expected) or set(prior_by_purpose) != expected:
                raise ValueError("review continuation requires exactly its original stage receipts; do not repeat a completed repair")
            if resume_mode == "repair_and_verify" and resume.get("repair_response") is not None:
                raise ValueError("review-only continuation must not contain an existing repair")
            if resume_mode == "repair_and_verify" and prior_by_purpose["review_profile_workpaper"].get("finish_reason") != "stop":
                raise ValueError("review-only continuation requires a complete stopped review response")
            for purpose, receipt in prior_by_purpose.items():
                eligible_repair = (
                    purpose == "repair_profile_workpaper"
                    and resume.get("revalidate_rejected_repair") is True
                    and receipt.get("contract_status") == "rejected"
                    and receipt.get("contract_error") == "schema_validation_error"
                    and receipt.get("finish_reason") == "stop"
                )
                if not receipt.get("response_payload") or (
                    receipt.get("contract_status") != "accepted" and not eligible_repair
                ):
                    raise ValueError("review continuation receipts require accepted responses or explicit schema repair revalidation")
                if eligible_repair:
                    locally_revalidated.append(receipt["request_id"])
            for purpose, key in (("review_profile_workpaper", "review_response"),
                                 ("repair_profile_workpaper", "repair_response")):
                if purpose not in expected:
                    continue
                receipt = prior_by_purpose[purpose]
                raw = receipt.get("raw_content")
                if (
                    receipt["response_payload"] != resume.get(key)
                    or not isinstance(raw, str)
                    or hashlib.sha256(raw.encode()).hexdigest() != receipt.get("response_hash")
                    or json.loads(raw) != receipt["response_payload"]
                ):
                    raise ValueError("retained review responses must match their original receipt hashes")
            if locally_revalidated:
                # Validate unchanged original bytes under the current decoder, not
                # a caller-rewritten accepted payload. Target/source checks below
                # still run before the sole final-verification request.
                repair_response_type.model_validate(resume["repair_response"])
            for purpose, receipt in prior_by_purpose.items():
                calls.append(_model_call(
                    (receipt,), purpose=purpose, request_id=receipt["request_id"],
                    section_ids=full_section_ids, pages=full_pages,
                    include_rejected=receipt["request_id"] in locally_revalidated,
                ))
        for receipt in historical_receipts:
            calls.append(_model_call((receipt,), purpose=receipt["purpose"], request_id=receipt["request_id"],
                section_ids=full_section_ids, pages=full_pages))

    def request(
        request_id, purpose, response_model, instructions, content, *,
        packet_override=None, section_ids_override=None, pages_override=None,
        focused_mode=None, shard_fact_ids=None, stable_source_prefix=False,
        extra_instructions: str = "",
    ):
        nonlocal active_purpose, wire_index
        active_purpose = purpose
        call_ids.add(request_id)
        if focused_mode is not None:
            enrichment_flag = bool(identity.get("workpaper_enrichment"))
            instructions = {
                "shard": FOCUSED_SHARD_REVIEW_INSTRUCTIONS,
                "macro": FOCUSED_MACRO_ENRICH_REVIEW_INSTRUCTIONS if enrichment_flag else FOCUSED_MACRO_REVIEW_INSTRUCTIONS,
                "repair": FOCUSED_REPAIR_INSTRUCTIONS,
                "verify": FOCUSED_VERIFY_INSTRUCTIONS,
            }[focused_mode]
            if stage_bound:
                content = {**content, "workpaper_prompt_version": WORKPAPER_STAGE_PROMPT_VERSION}
            if focused_mode == "shard":
                if metric_limits_enabled:
                    instructions += "\n" + metric_instructions
                if subject_limits_enabled:
                    instructions += "\n" + (SUBJECT_LIMIT_INSTRUCTIONS.replace(
                        "exactly once. Explain specifically",
                        "exactly once; additional context evidence is allowed only from this supplied packet. Explain specifically",
                    ) if context_evidence else SUBJECT_LIMIT_INSTRUCTIONS)
        else:
            if compact_core:
                stage_instructions = {
                    "review_profile_workpaper": COMPACT_REVIEW_INSTRUCTIONS,
                    "repair_profile_workpaper": STAGE_REPAIR_INSTRUCTIONS if stage_bound else COMPACT_REPAIR_INSTRUCTIONS,
                    "verify_profile_workpaper_repair": COMPACT_VERIFY_INSTRUCTIONS,
                }[purpose]
                instructions = (WORKPAPER_SOURCE_CHECK_INSTRUCTIONS if stage_bound else WORKPAPER_COMPACT_CORE_INSTRUCTIONS) + "\n" + stage_instructions
                if stage_bound:
                    content = {**content, "workpaper_prompt_version": WORKPAPER_STAGE_PROMPT_VERSION}
                if purpose == "review_profile_workpaper":
                    if metric_limits_enabled:
                        instructions += "\n" + metric_instructions
                    if subject_limits_enabled:
                        instructions += "\n" + (SUBJECT_LIMIT_INSTRUCTIONS.replace(
                            "exactly once. Explain specifically",
                            "exactly once; additional context evidence is allowed only from this supplied packet. Explain specifically",
                        ) if context_evidence else SUBJECT_LIMIT_INSTRUCTIONS)
            if purpose == "review_profile_workpaper" and review_policy == REVIEW_POLICY:
                content = {**content, "scope_review_index": _scope_review_index(paper)}
                instructions = SCOPE_REVIEW_INDEX_INSTRUCTIONS + "\n" + instructions
            if evidence_review:
                instructions = WORKPAPER_SOURCE_CHECK_INSTRUCTIONS + "\n" + {
                    "review_profile_workpaper": EVIDENCE_REVIEW_INSTRUCTIONS,
                    "repair_profile_workpaper": EVIDENCE_REPAIR_INSTRUCTIONS,
                    "verify_profile_workpaper_repair": EVIDENCE_VERIFY_INSTRUCTIONS,
                }[purpose]
                if purpose == "review_profile_workpaper":
                    if metric_limits_enabled:
                        instructions += "\n" + metric_instructions
                    if subject_limits_enabled:
                        instructions += "\n" + (SUBJECT_LIMIT_INSTRUCTIONS.replace(
                            "exactly once. Explain specifically",
                            "exactly once; additional context evidence is allowed only from this supplied packet. Explain specifically",
                        ) if context_evidence else SUBJECT_LIMIT_INSTRUCTIONS)
            if (purpose == "review_profile_workpaper"
                and identity.get("section_guide_version") == EARNING_FIRST_SECTION_GUIDE_VERSION):
                instructions += "\n" + EARNING_FIRST_INSTRUCTIONS
            if identity.get("section_guide_version") == EARNING_CONSIDERATION_SECTION_GUIDE_VERSION:
                instructions += "\n" + EARNING_CONSIDERATION_INSTRUCTIONS
        profile = identity.get("repair_profile" if purpose == "repair_profile_workpaper" else "quality_review_profile")
        options = {"profile_override": profile} if profile else {}
        if focused_review and stable_source_prefix:
            options["stable_source_prefix"] = True
        enrichment = identity.get("workpaper_enrichment")
        if not compact_core and focused_mode is None and purpose == "repair_profile_workpaper" and identity.get(METRIC_FORMAT_FLAG):
            instructions += "\n" + METRIC_FORMAT_INSTRUCTIONS
        if purpose == "repair_profile_workpaper" and identity.get(METRIC_FORMAT_FLAG) == EXACT_DECIMAL_METRIC_FORMAT_POLICY:
            instructions += "\n" + EXACT_DECIMAL_METRIC_INSTRUCTIONS
        if enrichment:
            content = {**content, "targeted_reading": {"targets": enrichment["targets"]}}
            if boundary_policy:
                content["targeted_reading"]["prior_reading_scopes"] = identity.get(PRIOR_READING_SCOPES_FLAG, [])
            instructions += ("\nThis is a supplemental reading, not a new whole-company profile. "
                "Assess omissions only against targeted_reading questions. Deliberately unread "
                "non-target elements are not omissions to repair. Check every asserted fact for "
                "source correctness; preserve honest uncertainty and remaining target gaps.")
        if not compact_core and focused_mode is None and role_policy is not None:
            instructions += "\n" + WORKPAPER_BUSINESS_ROLE_INSTRUCTIONS
        if role_policy in (BUSINESS_ROLE_QUALITATIVE_CORE_POLICY, BUSINESS_ROLE_INDEPENDENT_CORE_POLICY):
            if not compact_core and focused_mode is None:
                instructions += "\n" + WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS
            if purpose in {"review_profile_workpaper", "repair_profile_workpaper"}:
                if focused_mode in {"shard", "repair"}:
                    feedback = _source_validation_feedback(
                        paper, include_literal_advisories=True, fact_ids=shard_fact_ids,
                    )
                else:
                    feedback = _source_validation_feedback(paper)
                if feedback:
                    content = {**content, "source_validation_feedback": feedback}
        if independent:
            content = {**content, BUSINESS_ROLE_REVIEW_FLAG: role_policy}
            if not compact_core and focused_mode is None:
                instructions += "\n" + WORKPAPER_INDEPENDENT_CORE_INSTRUCTIONS
        if source_enabled and purpose != "repair_profile_workpaper" and focused_mode != "shard":
            instructions += "\n" + SOURCE_ACQUISITION_INSTRUCTIONS
            content = {**content, SOURCE_ACQUISITION_FLAG: SOURCE_ACQUISITION_POLICY}
            if SOURCE_REQUEST_CONTEXT_FLAG in identity:
                # Only validated original questions and binding metadata enter the
                # model payload; malformed source metadata never breaks findings.
                if context_requests:
                    raw_context = identity[SOURCE_REQUEST_CONTEXT_FLAG]
                    content["source_request_context"] = {
                        key: raw_context[key] for key in ("parent_work_id", "parent_workpaper_sha256", "report")}
                    content["source_request_context"]["requests"] = [r.model_dump(mode="json") for r in context_requests]
                else:
                    instructions += ("\nOriginal source context is invalid; do not judge its outcomes. "
                        "New source suggestions may remain readable without another acquisition.")
            elif source_follow_up:
                instructions += ("\nThis is a follow-up: new source suggestions may remain readable; "
                    "they do not trigger a second acquisition or another model call.")
        if boundary_policy:
            instructions += "\n" + SEMANTIC_BOUNDARY_INSTRUCTIONS
            content = {**content, SEMANTIC_BOUNDARY_FLAG: boundary_policy}
            if enrichment:
                instructions += "\n" + COMPLEMENTARY_READING_INSTRUCTIONS
        if extra_instructions:
            instructions += "\n" + extra_instructions
        active_packet = packet_override if packet_override is not None else packet
        request_payload = {"report": paper.report.model_dump(mode="json"),
                           "source_text": active_packet.model_text(), **content}
        if wire_index < len(wire_receipts):
            receipt = wire_receipts[wire_index]
            encoded = json.dumps(request_payload, ensure_ascii=False, sort_keys=True)
            binding = {"payload_sha256": hashlib.sha256(encoded.encode()).hexdigest(),
                "instructions_sha256": hashlib.sha256(instructions.encode()).hexdigest()}
            if (receipt["request_id"] != request_id or receipt["purpose"] != purpose
                or receipt.get("saved_wire_request_binding") != binding
                or hashlib.sha256(receipt["raw_content"].encode()).hexdigest() != receipt["response_hash"]
                or json.loads(receipt["raw_content"]) != receipt["response_payload"]):
                raise ValueError("saved-wire retained request/response binding changed")
            result = response_model.model_validate(receipt["response_payload"])
            calls.append(_model_call((receipt,), purpose=purpose, request_id=request_id,
                section_ids=section_ids_override if section_ids_override is not None else full_section_ids,
                pages=pages_override if pages_override is not None else full_pages))
            wire_index += 1
            return result
        actual_request_id = (
            next(r["request_id"] for r in provider.workpaper_receipts if r["purpose"] == purpose)
            if _retained_only else request_id
        )
        result = provider.workpaper_request(
            request_id=actual_request_id, purpose=purpose, report=paper.report,
            payload=request_payload,
            instructions=instructions, response_model=response_model,
            max_output_tokens=int(identity.get("review_max_output_tokens", 12000)),
            timeout_seconds=float(identity.get("logical_request_timeout_seconds", 620)),
            **options,
        )
        call = _model_call(
            getattr(provider, "workpaper_receipts", ()), purpose=purpose,
            request_id=actual_request_id,
            section_ids=section_ids_override if section_ids_override is not None else full_section_ids,
            pages=pages_override if pages_override is not None else full_pages,
        )
        if real and (call.contract_status != "accepted" or not call.model or not call.source_label):
            raise ValueError("successful review-call model attribution is missing")
        calls.append(call)
        return response_model.model_validate(result)

    try:
        shard_finding_facts: dict[str, set[str]] = {}
        shard_finding_eids: dict[str, set[str]] = {}
        shard_coverage_errors: list[str] = []
        macro_id = stage_id(":workpaper:review:macro")
        if focused_review:
            shard_response_type = _facade()._review_response_type(subject_policy)
            if resume is not None:
                responses_by_id = resume["review_responses_by_request_id"]
                resumed_shards = [
                    (shard_idx, shard_response_type.model_validate(responses_by_id[receipt["request_id"]]))
                    for shard_idx, receipt in prior_shard_receipts
                ]
                resumed_macro = response_type.model_validate(responses_by_id[prior_macro_receipt["request_id"]])
                initial = _merge_focused_initial_responses(
                    resumed_shards, resumed_macro, response_type=response_type, source_enabled=source_enabled,
                )
            else:
                shard_size = int(identity.get("focused_review_shard_size") or DEFAULT_FOCUSED_REVIEW_SHARD_SIZE)
                definition_eids = _definition_evidence_ids(paper)
                cy_cfg = identity.get("cross_year_strategy") if isinstance(identity.get("cross_year_strategy"), Mapping) else {}
                if (
                    identity.get("update_mode") == "I1"
                    or cy_cfg.get("mode") == "I1"
                    or identity.get("cross_year_diff_weighted_review")
                ):
                    from .cross_year_strategy import partition_facts_diff_weighted

                    shards = partition_facts_diff_weighted(
                        paper,
                        prior_fact_texts=cy_cfg.get("prior_fact_texts"),
                        default_shard_size=shard_size,
                    )
                else:
                    shards = _partition_facts_for_focused_review(paper, shard_size=shard_size)
                shard_responses: list[tuple[int, Any]] = []
                for shard_idx, shard_facts in enumerate(shards, start=1):
                    shard_id = stage_id(f":workpaper:review:shard-{shard_idx:02d}")
                    shard_packet, shard_section_ids, shard_pages = _shard_packet_and_scope(
                        paper, shard_facts, definition_eids,
                    )
                    shard_fact_id_set = {fact.fact_id for _, fact in shard_facts}
                    shard_eid_set = {item.evidence_id for item in shard_packet.evidence}
                    shard_payload = {
                        "draft": _shard_draft_payload(paper, shard_facts),
                        **({"fact_hashes": {fact.fact_id: workpaper_fact_hash(fact) for _, fact in shard_facts},
                            "metric_index_base": 0} if metric_limits_enabled or subject_limits_enabled else {}),
                    }
                    shard_resp = request(
                        shard_id, "review_profile_workpaper", shard_response_type,
                        FOCUSED_SHARD_REVIEW_INSTRUCTIONS,
                        shard_payload,
                        packet_override=shard_packet,
                        section_ids_override=shard_section_ids,
                        pages_override=shard_pages,
                        focused_mode="shard",
                        shard_fact_ids=shard_fact_id_set,
                        stable_source_prefix=False,
                    )
                    missing_limit_findings = [
                        (f.finding_id, f.action)
                        for f in shard_resp.findings
                        if (metric_limits_enabled and f.action == "limit_metrics" and getattr(f, "metric_limit", None) is None)
                        or (subject_limits_enabled and f.action == "limit_subject_scope" and getattr(f, "subject_scope_limit", None) is None)
                    ]
                    if missing_limit_findings and not _retained_only and wire_index >= len(wire_receipts):
                        missing_desc = ", ".join(f"{fid}({act})" for fid, act in missing_limit_findings)
                        retry_note = (
                            f"Your previous reply for this shard omitted the required nested limit object on: {missing_desc}. "
                            "Re-emit the COMPLETE shard review response now: every action=limit_metrics MUST include "
                            "metric_limit {fact_sha256, metric_indices, narrative_supported: true}; every action=limit_subject_scope "
                            "MUST include subject_scope_limit {fact_sha256, narrative_supported: true, period_supported: true, "
                            "evidence_supported: true}; otherwise use whole-fact action=correct, quarantine, or human_review."
                        )
                        try:
                            shard_resp = request(
                                f"{shard_id}:retry-1", "review_profile_workpaper", shard_response_type,
                                FOCUSED_SHARD_REVIEW_INSTRUCTIONS,
                                shard_payload,
                                packet_override=shard_packet,
                                section_ids_override=shard_section_ids,
                                pages_override=shard_pages,
                                focused_mode="shard",
                                shard_fact_ids=shard_fact_id_set,
                                stable_source_prefix=False,
                                extra_instructions=retry_note,
                            )
                        except (SemanticProviderError, LlmError, ValueError, TypeError):
                            pass  # Preserve original shard response for safe local quarantine fallback.
                    shard_counts = Counter(shard_resp.reviewed_fact_ids)
                    out_of_shard = sorted(
                        fid for fid, n in shard_counts.items()
                        if fid not in shard_fact_id_set or n > 1
                    )
                    if out_of_shard:
                        shard_coverage_errors.append(
                            f"分片S{shard_idx:02d}越界或重复核查编号=" + ",".join(out_of_shard)
                        )
                        valid_ids = tuple(
                            fid for fid in shard_resp.reviewed_fact_ids
                            if fid in shard_fact_id_set and shard_counts[fid] == 1
                        )
                        shard_resp = shard_resp.model_copy(update={"reviewed_fact_ids": valid_ids})
                    prefix = f"S{shard_idx:02d}:"
                    for finding in shard_resp.findings:
                        shard_finding_facts[prefix + finding.finding_id] = shard_fact_id_set
                        shard_finding_eids[prefix + finding.finding_id] = shard_eid_set
                    shard_responses.append((shard_idx, shard_resp))
                macro_resp = request(
                    macro_id, "review_profile_workpaper", response_type,
                    FOCUSED_MACRO_REVIEW_INSTRUCTIONS,
                    {"draft": _macro_draft_summary(paper, include_limitations=author_notes)},
                    focused_mode="macro",
                    stable_source_prefix=True,
                )
                initial = _merge_focused_initial_responses(
                    shard_responses, macro_resp, response_type=response_type, source_enabled=source_enabled,
                )
        else:
            initial = (
                response_type.model_validate(resume["review_response"])
                if resume is not None else request(review_id, "review_profile_workpaper", response_type,
                              REVIEW_INSTRUCTIONS + ("\n" + metric_instructions if metric_limits_enabled else "")
                              + ("\n" + SUBJECT_LIMIT_INSTRUCTIONS if subject_limits_enabled else ""), {"draft": draft if evidence_review or role_policy in (BUSINESS_ROLE_QUALITATIVE_CORE_POLICY, BUSINESS_ROLE_INDEPENDENT_CORE_POLICY) or identity.get("source_recheck_policy") == CURRENT_DRAFT_REVIEW_POLICY else {
                                  "elements": paper.elements.model_dump(mode="json"),
                                  "supply_chain": paper.supply_chain.model_dump(mode="json") if paper.supply_chain else None,
                                  "company_features": paper.company_features.model_dump(mode="json") if paper.company_features else None,
                                  "limitations": paper.limitations,
                              }, **({"fact_hashes": {fid: workpaper_fact_hash(fact) for fid, (_, fact) in facts.items()},
                                     "metric_index_base": 0} if metric_limits_enabled or subject_limits_enabled else {})})
            )
        if source_enabled:
            if focused_review:
                source_owner = (prior_macro_receipt["request_id"].removesuffix(":workpaper:review:macro")
                                if resume is not None else macro_id.removesuffix(":workpaper:review:macro"))
            else:
                source_owner = (prior_by_purpose["review_profile_workpaper"]["request_id"].removesuffix(":workpaper:review")
                                if resume is not None else work_id)
            source_requests, notes = normalize_source_requests(initial.source_requests,
                report=paper.report, work_id=source_owner, exclude_requests=context_requests)
            source_notes.extend(notes)
        counts = Counter(initial.reviewed_fact_ids)
        checked = tuple(fid for fid in initial.reviewed_fact_ids if fid in facts and counts[fid] == 1)
        contract_errors = list(shard_coverage_errors)
        if set(checked) != facts.keys() or set(counts) - facts.keys():
            contract_errors.append(
                "复核覆盖不完整：未核编号=" + ",".join(sorted(facts.keys() - set(checked)))
                + "；未知或重复编号=" + ",".join(sorted(fid for fid, n in counts.items() if fid not in facts or n > 1))
            )
        finding_counts = Counter(item.finding_id for item in initial.findings)
        targets = {}
        addition_targets = {}
        reserved_additions = {f"review-add:{item.finding_id}" for item in initial.findings}

        def target_id(finding):
            return finding.affected_fact_id or addition_targets.get(
                finding.finding_id, f"review-add:{finding.finding_id}")

        supplement_origins = {}
        validated_findings = []
        bound_findings = []
        limited_positions = {}
        unbound_metric_limit = False
        unreviewed_elements = set()
        for finding in initial.findings:
            reason = None
            scope_targets = tuple(note for note in supplied_limitations if note in finding.explanation)
            if (not evidence_review and compact_core and finding.element == "limitations" and finding.affected_fact_id is None
                and finding.action == "possible_omission" and finding.severity == "minor"
                and not set(finding.evidence_ids) - sources.keys()
                and finding.metric_limit is None and getattr(finding, "subject_scope_limit", None) is None):
                target_notes.append(f"复核范围提示标准化：{finding.finding_id}仅保留为未决阅读限定，不新增事实、不扩大已核范围；原回复未改。")
                scope_note_ids.add(finding.finding_id)
                finding = finding.model_copy(update={"action": "human_review"})
            # The opt-in consumption policy treats every element spelling as a
            # hint for an existing unique ID. Legacy consumption only normalizes
            # registered hints. Neither path changes hashes, evidence or actions.
            if finding.affected_fact_id in facts and (owner_binding in REVIEW_OWNER_BINDING_POLICIES or (
                compact_core and not (evidence_review and finding.element == "limitations")
                and finding.element in {*ELEMENT_LABELS, *SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT, "limitations"}
            )):
                actual_element, original = facts[finding.affected_fact_id]
                if finding.element != actual_element:
                    target_notes.append(f"复核目标标准化：{finding.finding_id}/{original.fact_id}的要素提示{finding.element}按已有唯一编号绑定为{actual_element}；原回复未改。")
                    finding = finding.model_copy(update={"element": actual_element})
            subject_limit = getattr(finding, "subject_scope_limit", None)
            subject_action = finding.action == "limit_subject_scope" or subject_limit is not None
            local_action = subject_action or finding.action == "limit_metrics" or finding.metric_limit is not None
            if finding_counts[finding.finding_id] > 1 or set(finding.evidence_ids) - sources.keys():
                reason = "review finding identity/evidence is unknown or duplicated"
            elif (finding.finding_id in shard_finding_facts
                  and finding.affected_fact_id is not None
                  and finding.affected_fact_id not in shard_finding_facts[finding.finding_id]):
                reason = "shard finding targets a fact outside its assigned shard"
            elif (finding.finding_id in shard_finding_eids
                  and set(finding.evidence_ids) - shard_finding_eids[finding.finding_id]):
                reason = "shard finding cites evidence outside its assigned shard packet"
            elif (focused_review and finding.finding_id.startswith("M:")
                  and finding.affected_fact_id is not None
                  and finding.action != "possible_omission"):
                reason = "macro review cannot modify or locally limit an existing fact without metrics/fact_hashes"
            elif finding.element not in {*ELEMENT_LABELS, *SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT, "limitations"}:
                reason = "review finding names unknown element"
            elif finding.affected_fact_id is not None and finding.affected_fact_id not in facts:
                reason = "review finding targets a different/unknown element fact"
            elif finding.element in SUPPLY_CHAIN_LABELS and paper.supply_chain is None:
                reason = "review cannot invent an absent optional supply-chain element"
            elif finding.action == "quarantine" and finding.affected_fact_id is None:
                reason = "fact-level review action requires an existing fact ID"
            elif finding.element == "limitations" and finding.action == "possible_omission":
                reason = "scope issue cannot add a fact to limitations"
            elif evidence_review and finding.element == "limitations" and (
                finding.action != "human_review" or finding.affected_fact_id is not None
                or not scope_targets or local_action
            ):
                reason = "scope finding must quote a supplied complete limitation and only suspend that note"
            elif subject_action:
                old_entry = facts.get(finding.affected_fact_id)
                if (not subject_limits_enabled or finding.action != "limit_subject_scope" or subject_limit is None
                    or old_entry is None or finding.metric_limit is not None):
                    reason = "explicit subject policy, fact target and subject-only support are required"
                elif (finding.element != old_entry[0] or subject_limit.fact_sha256 != workpaper_fact_hash(old_entry[1])
                    or (not set(old_entry[1].evidence_ids) <= set(finding.evidence_ids)
                        if context_evidence else set(finding.evidence_ids) != set(old_entry[1].evidence_ids))
                    or len(finding.evidence_ids) != len(set(finding.evidence_ids))
                    or finding.issue_type not in {"wrong_subject", "other"} or not finding.explanation.strip()):
                    reason = "subject scope finding has stale hash, wrong element, incomplete evidence or incompatible issue"
            elif finding.action == "limit_metrics" or finding.metric_limit is not None:
                limit = finding.metric_limit
                old_entry = facts.get(finding.affected_fact_id)
                if not metric_limits_enabled or finding.action != "limit_metrics" or limit is None or old_entry is None:
                    reason = "explicit new policy, fact target and metric-only support are required"
                elif (finding.element != old_entry[0] or limit.fact_sha256 != workpaper_fact_hash(old_entry[1])
                    or len(set(limit.metric_indices)) != len(limit.metric_indices)
                    or any(i >= len(old_entry[1].metrics) for i in limit.metric_indices)
                    or set(limit.metric_indices) & limited_positions.get(finding.affected_fact_id, set())):
                    reason = "metric-only finding has stale fact hash, wrong element or unknown/duplicate positions"
            if reason:
                contract_errors.append(f"复核意见隔离：{finding.finding_id}；{reason}；原回复保留。")
                if local_action and finding.affected_fact_id not in facts:
                    if compact_core and finding.element in {*ELEMENT_LABELS, *SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT}:
                        unreviewed_elements.add(finding.element)
                        target_notes.append(f"复核未核范围：{finding.element}的局部意见{finding.finding_id}含未知事实编号；该要素保留待核，其他独立核查不撤回。")
                    else:
                        unbound_metric_limit = True
                if (local_action or compact_core) and finding.affected_fact_id in facts:
                    name, original = facts[finding.affected_fact_id]
                    validated_findings.append(WorkpaperReviewFinding(
                        finding_id=finding.finding_id, element=name, severity=finding.severity,
                        issue_type=finding.issue_type, affected_fact_id=original.fact_id,
                        evidence_ids=tuple(eid for eid in finding.evidence_ids if eid in sources),
                        explanation="复核意见绑定失败，暂隔离整条事实；" + reason,
                        original_fact=original, resolution="quarantined"))
                continue
            if evidence_review and finding.element == "limitations":
                scope_limitations.update({note: finding.finding_id for note in scope_targets})
            old = None
            related_fact_id = None
            if finding.affected_fact_id is not None:
                actual_element, old = facts[finding.affected_fact_id]
                if finding.element != actual_element:
                    target_notes.append(f"复核目标标准化：{finding.finding_id}/{old.fact_id}的要素提示{finding.element}按已有唯一编号绑定为{actual_element}；原回复未改。")
                    finding = finding.model_copy(update={"element": actual_element})
                if finding.action == "possible_omission":
                    related_fact_id = old.fact_id
                    target_notes.append(f"复核目标标准化：{finding.finding_id}关联已有事实{old.fact_id}的补充遗漏单列；不撤回或替换原事实，重要补充仍须原文再核。")
                    finding = finding.model_copy(update={"affected_fact_id": None})
                    old = None
            target = target_id(finding)
            if (owner_binding == REVIEW_LOCAL_ADDITIONS_POLICY and old is None
                and finding.action == "possible_omission" and finding.severity == "material"
                and target in facts):
                # A finding ID is local to this review, not an identity for a
                # previous review's addition. Bind the namespace to the exact
                # seed so ordinary resume derives the same target as fresh.
                namespace = hashlib.sha256((original_hash + "\0" + finding.finding_id).encode()).hexdigest()[:16]
                candidate = f"{target}:local-{namespace}"
                ordinal = 1
                while candidate in facts or candidate in targets or candidate in reserved_additions:
                    ordinal += 1
                    candidate = f"{target}:local-{namespace}:{ordinal}"
                addition_targets[finding.finding_id] = target = candidate
                target_notes.append(f"复核新增编号分配：{finding.finding_id}使用当前底稿绑定的新编号{target}；既有同名事实保留，不作语义合并。")
            if related_fact_id is not None:
                supplement_origins[target] = facts[related_fact_id][1]
            if finding.action == "limit_metrics":
                limited_positions.setdefault(target, set()).update(finding.metric_limit.metric_indices)
            repairable = finding.action == "correct" and old is not None or (
                finding.action == "possible_omission" and finding.severity == "material")
            if repairable:
                if old is None and target in facts:
                    contract_errors.append(f"复核意见隔离：{finding.finding_id}；omission repair target collides with an existing fact")
                    continue
                # A fact may have several independent source problems (e.g.
                # subject AND revenue attribution). Preserve every finding,
                # but request one replacement that must resolve them all.
                targets.setdefault(target, []).append(finding)
            validated_findings.append(WorkpaperReviewFinding(
                finding_id=finding.finding_id, element=finding.element,
                severity=finding.severity, issue_type=finding.issue_type,
                affected_fact_id=finding.affected_fact_id, evidence_ids=finding.evidence_ids,
                related_fact_id=related_fact_id,
                explanation=finding.explanation, original_fact=old,
                metric_limit=finding.metric_limit,
                subject_scope_limit=subject_limit,
                subject_scope_evidence_policy=(WORKPAPER_CONTEXT_EVIDENCE_POLICY
                    if context_evidence and finding.action == "limit_subject_scope" else None),
                resolution=("subject_scope_limited" if finding.action == "limit_subject_scope" else "metrics_limited" if finding.action == "limit_metrics" else "omission_candidate" if finding.action == "possible_omission"
                            else "unresolved" if old is None else "quarantined"),
            ))
            bound_findings.append(finding)
        initial = initial.model_copy(update={"findings": tuple(bound_findings)})
        whole_targets = {item.affected_fact_id for item in validated_findings
                         if item.original_fact is not None and item.resolution not in {"metrics_limited", "subject_scope_limited"}}
        validated_findings = [item.model_copy(update={"resolution": "quarantined", "metric_limit": None, "subject_scope_limit": None,
                                                     "subject_scope_evidence_policy": None})
                              if item.resolution in {"metrics_limited", "subject_scope_limited"} and item.affected_fact_id in whole_targets
                              else item for item in validated_findings]
        findings = validated_findings
        if unbound_metric_limit:
            checked = ()  # Unknown target cannot silently approve all known numeric facts.
        elif unreviewed_elements:
            checked = tuple(fid for fid in checked if facts[fid][0] not in unreviewed_elements)
        if source_enabled:
            initial_judgment_id = (
                (prior_macro_receipt["request_id"] if resume is not None else macro_id)
                if focused_review
                else (prior_by_purpose["review_profile_workpaper"]["request_id"] if resume is not None else review_id)
            )
            source_phases.append((initial.source_request_outcomes,
                {fid: workpaper_fact_hash(facts[fid][1]) for fid in checked if fid not in whole_targets},
                initial_judgment_id))
        initial_contract_valid = True
        target_notes.extend(contract_errors)
        error = "; ".join(contract_errors)[:800] or None
        status = "incomplete" if contract_errors else "completed"
        if retained_quality is not None:
            completed = {f.finding_id: f for f in retained_quality.findings
                if f.revised_fact is not None and f.resolution in {"corrected_pending_trust", "repair_rejected"}}
            for index, finding in enumerate(findings):
                old = completed.get(finding.finding_id)
                if old is None:
                    continue
                findings[index] = old
                target = target_id(old)
                targets.pop(target, None)
                if old.resolution == "corrected_pending_trust" and old.original_fact is not None:
                    replacements[target] = old.revised_fact.model_dump(mode="json")
        if targets:
            repaired = (repair_response_type.model_validate({"repaired_facts": []})
                        if _retained_only and resume_mode == "repair_and_verify" else
                        repair_response_type.model_validate(resume["repair_response"])
                        if resume is not None and resume_mode == "verify_only" else request(repair_id, "repair_profile_workpaper", repair_response_type,
                               REPAIR_INSTRUCTIONS, {"repair_targets": [
                                   {"target_fact_id": target, "finding": issues[0].model_dump(mode="json"),
                                    **({"additional_findings": [issue.model_dump(mode="json") for issue in issues[1:]]} if len(issues) > 1 else {}),
                                    **({"related_fact": supplement_origins[target].model_dump(mode="json")} if target in supplement_origins else {}),
                                    "original_fact": facts[target][1].model_dump(mode="json") if target in facts else None}
                                   for target, issues in targets.items()]},
                               focused_mode="repair" if focused_review else None,
                               shard_fact_ids=(set(targets) & facts.keys()) if focused_review else None,
                               stable_source_prefix=focused_review))
            raw_candidates = [(fact, False) for fact in repaired.repaired_facts]
            if independent and not stage_bound:
                raw_candidates.extend((fact, True) for fact in repaired.narrative_facts)
                if not repaired.narrative_facts:
                    target_notes.append("独立业务叙述缺项：修订narrative_facts未提供或为空；不冒充主干完整。")
            candidate_ids = [fact.get("fact_id") for fact, _ in raw_candidates]
            if len(set(candidate_ids)) != len(candidate_ids) or set(candidate_ids) - targets.keys():
                raise ValueError("repair changed unflagged or duplicate fact ID")
            candidates, rejected = {}, {}
            for raw_fact, narrative in raw_candidates:
                fact_id = raw_fact["fact_id"]
                fact = None
                try:
                    if narrative and raw_fact.get("metrics") not in ([], ()):
                        raise ValueError("narrative_facts requires explicit empty metrics=[]; original metrics not cleared")
                    consumed_fact, format_notes = normalize_directional_metric_format(
                        raw_fact, policy=identity.get(METRIC_FORMAT_FLAG))
                    fact = WorkpaperFact.model_validate(consumed_fact, context=workpaper_validation_context(identity.get("prompt_version"), identity.get(METRIC_FORMAT_FLAG)))
                    display_notes = _check_fact_source(fact, sources, check_units=True, source_spelling=stage_bound)
                    target_notes.extend(format_notes)
                    if display_notes:
                        fact = qualify_workpaper_display(fact, display_notes)
                        target_notes.extend(display_notes)
                except (ValueError, TypeError) as exc:
                    rejected[fact_id] = fact
                    target_notes.append(f"修订源检查隔离：{fact_id}未进入最终再核或正文；{type(exc).__name__}: {exc}")
                else:
                    candidates[fact.fact_id] = fact
            for index, finding in enumerate(findings):
                target = target_id(finding)
                if target in rejected:
                    findings[index] = finding.model_copy(update={
                        "revised_fact": rejected[target], "resolution": "repair_rejected",
                        "metric_limit": None, "subject_scope_limit": None,
                        "subject_scope_evidence_policy": None,
                    })
            if candidates:
                # Keep proposed edits auditable even when the final call times out.
                for index, finding in enumerate(findings):
                    target = target_id(finding)
                    if target in candidates:
                        findings[index] = finding.model_copy(update={
                            "revised_fact": candidates[target], "resolution": "verification_failed",
                            "metric_limit": None, "subject_scope_limit": None,
                        })
                verification = request(
                    verify_id, "verify_profile_workpaper_repair", verify_response_type,
                    VERIFY_INSTRUCTIONS, {"initial_findings": [item.model_dump(mode="json") for item in initial.findings
                                                              if target_id(item) in candidates],
                                          "candidates": [item.model_dump(mode="json") for item in candidates.values()],
                                          **({"source_outcome_facts": [fact.model_dump(mode="json")
                                              for fid, (_, fact) in facts.items() if fid in checked and fid not in whole_targets]}
                                             if source_enabled and context_requests else {})},
                    focused_mode="verify" if focused_review else None,
                    stable_source_prefix=focused_review,
                )
                if source_enabled:
                    suggestions, notes = normalize_source_requests(verification.source_requests,
                        report=paper.report, work_id=source_owner,
                        exclude_requests=(*context_requests, *source_requests))
                    source_requests = (*source_requests, *suggestions)
                    source_notes.extend(notes)
                    source_phases.append((verification.source_request_outcomes, {
                        **{fid: workpaper_fact_hash(facts[fid][1]) for fid in checked if fid not in whole_targets},
                        **{fid: workpaper_fact_hash(fact) for fid, fact in candidates.items()},
                    }, verify_id))
                if source_enabled:
                    verified_counts = Counter(verification.checked_fact_ids)
                    check_counts = Counter(c.fact_id for c in verification.checks)
                    checks = {c.fact_id: c for c in verification.checks if c.fact_id in candidates
                              and verified_counts[c.fact_id] == check_counts[c.fact_id] == 1
                              and not set(c.evidence_ids) - sources.keys()}
                    if set(checks) != set(candidates) or set(verified_counts) - candidates.keys() or set(check_counts) - candidates.keys():
                        target_notes.append("修订终核局部隔离：缺失、重复或引用未知来源的候选保未核，独立有效候选保留。")
                else:
                    if set(verification.checked_fact_ids) != set(candidates) or len(verification.checked_fact_ids) != len(candidates):
                        raise ValueError("repair verification omitted candidate targets")
                    checks = {item.fact_id: item for item in verification.checks}
                    if set(checks) != set(candidates) or len(checks) != len(verification.checks):
                        raise ValueError("repair verification checks are incomplete or duplicated")
                    for check in checks.values():
                        if set(check.evidence_ids) - sources.keys():
                            raise ValueError("repair verification cites unknown evidence")
                for index, finding in enumerate(findings):
                    target = target_id(finding)
                    if target not in candidates:
                        continue
                    candidate = candidates[target]
                    check = checks.get(target)
                    binding_failed = check is None or (evidence_review or source_enabled) and check.accepted and not (
                        set(candidate.evidence_ids) <= set(check.evidence_ids))
                    accepted = check is not None and check.accepted and not binding_failed
                    if binding_failed:
                        target_notes.append(f"修订终核引文绑定失败：{target}未覆盖候选自身全部引文，仅该候选保持待核；其他独立终核结果保留。")
                    findings[index] = finding.model_copy(update={
                        "revised_fact": candidate,
                        "resolution": "verification_failed" if binding_failed else "corrected_pending_trust" if accepted else "repair_rejected",
                        "metric_limit": None, "subject_scope_limit": None,
                    })
                    if accepted and finding.original_fact is not None:
                        replacements[target] = candidate.model_dump(mode="json")
        if findings and any(item.resolution != "corrected_pending_trust" for item in findings) and status == "completed":
            status = "completed_with_open_findings"
    except (SemanticProviderError, LlmError, ValueError, TypeError) as exc:
        if not initial_contract_valid:
            findings.clear()
            replacements.clear()
            target_notes.clear()
            if scope_limitations is not None:
                scope_limitations.clear()
        error = f"{type(exc).__name__}: {exc}"[:800]
        status = "incomplete" if checked else "failed"
        gateway = exc if isinstance(exc, LlmError) else exc.__cause__
        if isinstance(gateway, LlmError):
            lineage = dict(gateway.lineage or {})
            execution_failure = WorkpaperReviewExecutionFailure(
                purpose=active_purpose, code=gateway.code,
                kind=("empty_response" if gateway.code == "response_parse_error"
                      and "message content" in gateway.message
                      and ("empty" in gateway.message or "missing" in gateway.message)
                      else "gateway_error"),
                requested_profile=identity.get(
                    "repair_profile" if active_purpose == "repair_profile_workpaper" else "quality_review_profile"),
                selected_profile=lineage.get("selected_profile"),
                source_label=lineage.get("source_label"), model=lineage.get("model"),
            )
        else:
            code = getattr(exc, "code", "review_contract_invalid")
            execution_failure = WorkpaperReviewExecutionFailure(
                purpose=active_purpose, kind="contract_error", code=getattr(code, "value", code),
                requested_profile=identity.get(
                    "repair_profile" if active_purpose == "repair_profile_workpaper" else "quality_review_profile"),
            )
    quality = WorkpaperQualityReview(
        status=status, policy_version=review_policy, original_draft_hash=original_hash,
        checked_fact_ids=checked, findings=tuple(findings), calls=tuple(calls), error=error,
        retained_request_ids=tuple(item["request_id"] for item in (*prior_receipts, *historical_receipts, *wire_receipts)),
        locally_revalidated_request_ids=tuple(locally_revalidated),
        # Ordinary legacy resumes cannot rebind an initial opinion. The explicit
        # saved-response path proves the exact original seed/source hash first.
        checked_fact_hashes=({fid: workpaper_fact_hash(facts[fid][1]) for fid in checked}
            if resume is None or retained_quality is not None or _retained_only else None),
        execution_failure=execution_failure,
        metric_limit_policy=METRIC_LIMIT_POLICY if metric_limits_enabled else None,
        subject_scope_limit_policy=SUBJECT_LIMIT_POLICY if subject_limits_enabled else None,
        local_metric_format_policy=(identity.get(METRIC_FORMAT_FLAG)
            if identity.get(METRIC_FORMAT_FLAG) in LOCAL_PRESERVATION_POLICIES else None),
    )
    safe = standardize_workpaper_metrics(_project(paper, review=quality, findings=findings,
        replacements=replacements, scope_note_ids=scope_note_ids, scope_limitations=scope_limitations))
    if source_enabled:
        current_hashes = source_checked_fact_hashes(safe)
        outcomes = {}
        for raw, supplied_hashes, judgment_request_id in source_phases:
            # A later explicit but invalid judgment must not revive an earlier one.
            if isinstance(raw, (list, tuple)):
                for item in raw:
                    if isinstance(item, Mapping) and isinstance(item.get("request_id"), str):
                        outcomes.pop(item["request_id"], None)
            bound, notes = bind_source_request_outcomes(raw, requests=context_requests,
                judgment_request_id=judgment_request_id,
                checked_fact_hashes={fid: digest for fid, digest in supplied_hashes.items()
                                     if current_hashes.get(fid) == digest})
            source_notes.extend(notes)
            outcomes.update({o.request_id: o for o in bound})
        quality = safe.quality_review.model_copy(update={
            "source_acquisition_policy": SOURCE_ACQUISITION_POLICY,
            "source_requests": source_requests,
            "source_request_outcomes": tuple(outcomes.values()),
            "source_request_notes": tuple(source_notes),
        })
        safe = safe.model_copy(update={"quality_review": quality})
        valid_outcomes = validated_source_request_outcomes(safe)
        if len(valid_outcomes) != len(quality.source_request_outcomes):
            safe = safe.model_copy(update={"quality_review": quality.model_copy(update={
                "source_request_outcomes": valid_outcomes,
                "source_request_notes": (*quality.source_request_notes,
                    "source_request_outcomes隔离：未匹配实际成功判定call或当前已核内容，问题保未确认。"),
            })})
    if target_notes:
        safe = safe.model_copy(update={"standardization_notes": (*safe.standardization_notes, *target_notes)})
    receipts = (*(dict(item, receipt_origin="retained_receipt") for item in (*prior_receipts, *historical_receipts, *wire_receipts)),
                *(item for item in getattr(provider, "workpaper_receipts", ())
                  if item.get("request_id") in call_ids))
    return safe, receipts
