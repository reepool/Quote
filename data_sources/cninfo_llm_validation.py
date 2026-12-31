"""Deterministic validation gates and auto-promotion review classification for CNInfo LLM resolution."""

from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import date
from decimal import Decimal
from typing import Any, Mapping, Optional, Sequence

from utils.llm import stable_hash
from .cninfo_corporate_action_documents import CorporateActionPageText, normalize_page_text
from .cninfo_llm_parser import (
    _canonicalize_effective_date_semantics,
    _contains_uncertain_language,
    _date_in_text,
    _date_semantic_binding_supported,
    _decimal,
    _decimal_close,
    _derive_economic_terms,
    _economic_semantic_binding_supported,
    _economic_terms_valid,
    _economic_value_in_quote,
    _effective_date_type_compatible,
    _event_type_compatible,
    _has_same_role_date_conflict,
    _normalize_primitive_value,
    _normalize_term_per_share,
    _select_canonical_date_fact,
    _validated_date_facts,
    _validated_economic_primitives,
    canonical_supported_economic_fields,
    normalize_analysis_result,
    official_quote_supports_date,
)
from .cninfo_llm_schemas import (
    AUTO_PROMOTION_MIN_CONFIDENCE,
    AUTO_PROMOTION_POLICY_VERSION,
    FACT_SCHEMA_VERSION,
    LEGACY_SCHEMA_VERSION,
    PARSER_VERSION,
    SCHEMA_VERSION,
    SEMANTIC_VERIFICATION_SCHEMA_VERSION,
    _ECONOMIC_TERM_FIELDS,
    _semantic_assertion_claim,
    _semantic_event_claim,
)

def _validated_v2_evidence(
    evidence: Any,
    pages: Sequence[CorporateActionPageText],
) -> tuple[dict[str, Any], dict[str, str], str]:
    page_map = {(page.announcement_id, page.page_number): page for page in pages}
    flags = {
        "evidence_page": bool(evidence),
        "evidence_section": bool(evidence),
        "exact_quote": bool(evidence),
        "evidence_quality": bool(evidence),
        "evidence_ids_unique": bool(evidence),
    }
    quotes_by_id: dict[str, str] = {}
    cited_text: list[str] = []
    for item in evidence if isinstance(evidence, list) else []:
        if not isinstance(item, Mapping):
            for name in flags:
                flags[name] = False
            continue
        evidence_id = str(item.get("evidence_id") or "").strip()
        if not evidence_id or evidence_id in quotes_by_id:
            flags["evidence_ids_unique"] = False
        announcement_id = str(item.get("announcement_id") or "").strip()
        try:
            page = page_map.get((announcement_id, int(item.get("page_number") or 0)))
        except (TypeError, ValueError):
            page = None
        quote = normalize_page_text(str(item.get("exact_quote") or ""))
        if page is None:
            flags["evidence_page"] = False
            flags["evidence_section"] = False
            flags["exact_quote"] = False
            flags["evidence_quality"] = False
            continue
        section_ok = str(item.get("section_id") or "") == (
            f"{announcement_id}:p{page.page_number}"
        )
        quote_ok = bool(
            quote and quote in page.text and item.get("text_hash") == page.text_hash
        )
        quality_ok = page.quality_status in {"usable", "ocr_usable"}
        flags["evidence_section"] = flags["evidence_section"] and section_ok
        flags["exact_quote"] = flags["exact_quote"] and quote_ok
        flags["evidence_quality"] = flags["evidence_quality"] and quality_ok
        if evidence_id and section_ok and quote_ok and quality_ok:
            quotes_by_id[evidence_id] = quote
            cited_text.append(quote)
    return flags, quotes_by_id, " ".join(cited_text)


def _semantic_verification_state(
    result: Mapping[str, Any],
    *,
    instrument_id: str,
    source_event_key: str,
    event_claim_hash: str,
    expected_assertions: Mapping[str, tuple[str, str]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], bool]:
    event_verification = result.get("semantic_event_verification")
    event_state = (
        dict(event_verification) if isinstance(event_verification, Mapping) else {}
    )
    identity_valid = bool(
        event_state.get("schema_version") == SEMANTIC_VERIFICATION_SCHEMA_VERSION
        and event_state.get("instrument_id") == instrument_id
        and event_state.get("source_event_key") == source_event_key
        and event_state.get("event_claim_hash") == event_claim_hash
    )
    decisions = result.get("semantic_verifications")
    decisions_by_id: dict[str, dict[str, Any]] = {}
    decisions_valid = isinstance(decisions, list)
    extra_assertion_ids: list[str] = []
    for item in decisions if isinstance(decisions, list) else []:
        if not isinstance(item, Mapping):
            decisions_valid = False
            continue
        decision = dict(item)
        assertion_id = str(decision.get("assertion_id") or "").strip()
        expected = expected_assertions.get(assertion_id)
        if expected is None and assertion_id:
            # Older verifier responses occasionally carried a decision for an
            # assertion that the extraction did not retain. It cannot support
            # a resolved field, so ignore it while preserving an audit note.
            extra_assertion_ids.append(assertion_id)
            continue
        if (
            not assertion_id
            or assertion_id in decisions_by_id
            or expected is None
            or decision.get("assertion_kind") != expected[0]
            or decision.get("assertion_hash") != expected[1]
        ):
            decisions_valid = False
            continue
        decisions_by_id[assertion_id] = decision
    if extra_assertion_ids:
        result["_semantic_verifier_warnings"] = list(dict.fromkeys([
            *(result.get("_semantic_verifier_warnings") or []),
            *(
                f"ignored_extra_semantic_assertion:{assertion_id}"
                for assertion_id in extra_assertion_ids
            ),
        ]))
    decisions_valid = bool(
        decisions_valid
        and set(decisions_by_id) == set(expected_assertions)
        and not result.get("semantic_verifier_conflicts")
    )
    return event_state, decisions_by_id, identity_valid and decisions_valid


def _semantic_decision_supported(
    decision: Optional[Mapping[str, Any]], *, require_scope: bool,
) -> bool:
    return bool(
        decision
        and decision.get("semantic_supported") is True
        and decision.get("type_or_role_supported") is True
        and (not require_scope or decision.get("scope_supported") is True)
    )


def _validated_v3_date_facts(
    value: Any,
    quotes_by_id: Mapping[str, str],
    decisions_by_id: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], bool]:
    if not isinstance(value, list):
        return [], False
    validated_by_identity: dict[tuple[str, str], dict[str, Any]] = {}
    all_valid = True
    seen_fact_ids: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping):
            all_valid = False
            continue
        fact = dict(item)
        fact_id = str(fact.get("fact_id") or "").strip()
        bindings = fact.get("semantic_evidence")
        binding_rows = [
            binding for binding in bindings if isinstance(binding, Mapping)
        ] if isinstance(bindings, list) else []
        supported_bindings = [
            dict(binding) for binding in binding_rows
            if _date_semantic_binding_supported(fact, binding, quotes_by_id)
        ]
        identity = (
            str(fact.get("date") or "").strip(),
            str(fact.get("date_type") or "").strip(),
        )
        if (
            not fact_id
            or fact_id in seen_fact_ids
            or identity[1] == "unknown"
            or not supported_bindings
            or len(supported_bindings) != len(binding_rows)
            or not _semantic_decision_supported(
                decisions_by_id.get(fact_id), require_scope=False
            )
        ):
            all_valid = False
            continue
        seen_fact_ids.add(fact_id)
        fact["semantic_evidence"] = supported_bindings
        fact["evidence_ids"] = list(dict.fromkeys(
            str(binding["evidence_id"]) for binding in supported_bindings
        ))
        existing = validated_by_identity.get(identity)
        if existing is None:
            validated_by_identity[identity] = fact
            continue
    return list(validated_by_identity.values()), all_valid


def _validated_v3_economic_primitives(
    value: Any,
    quotes_by_id: Mapping[str, str],
    decisions_by_id: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], bool]:
    if not isinstance(value, list):
        return [], False
    validated_by_signature: dict[tuple[str, Decimal, str, str], dict[str, Any]] = {}
    all_valid = True
    seen_fact_ids: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping):
            all_valid = False
            continue
        primitive = dict(item)
        fact_id = str(primitive.get("fact_id") or "").strip()
        normalized_value = _normalize_primitive_value(primitive)
        bindings = primitive.get("semantic_evidence")
        binding_rows = [
            binding for binding in bindings if isinstance(binding, Mapping)
        ] if isinstance(bindings, list) else []
        supported_bindings = [
            dict(binding) for binding in binding_rows
            if _economic_semantic_binding_supported(
                primitive, binding, quotes_by_id
            )
        ]
        if (
            not fact_id
            or fact_id in seen_fact_ids
            or normalized_value is None
            or str(primitive.get("beneficiary_scope") or "") == "unknown"
            or not supported_bindings
            or len(supported_bindings) != len(binding_rows)
            or not _semantic_decision_supported(
                decisions_by_id.get(fact_id), require_scope=True
            )
        ):
            all_valid = False
            continue
        seen_fact_ids.add(fact_id)
        normalized_number, normalized_unit = normalized_value
        signature = (
            str(primitive.get("fact_type") or ""),
            normalized_number,
            normalized_unit,
            str(primitive.get("beneficiary_scope") or ""),
        )
        primitive["semantic_evidence"] = supported_bindings
        primitive["evidence_ids"] = list(dict.fromkeys(
            str(binding["evidence_id"]) for binding in supported_bindings
        ))
        primitive["_normalized_value"] = normalized_number
        primitive["_normalized_unit"] = normalized_unit
        existing = validated_by_signature.get(signature)
        if existing is not None:
            continue
        validated_by_signature[signature] = primitive
    return list(validated_by_signature.values()), all_valid


def _derive_review_classification(
    *,
    status: str,
    gates: Mapping[str, Any],
    event_stage: Any,
) -> dict[str, Any]:
    failed = sorted(name for name, passed in gates.items() if not bool(passed))
    gate_signature = "|".join(failed) if failed else "all_gates_passed"
    machine_gates = {
        "schema_version",
        "instrument_identity",
        "event_identity",
        "economic_term_units",
        "event_type_compatible",
        "effective_date_type_compatible",
        "analysis_status_compatible",
    }
    deep_gates = {
        "evidence_page",
        "evidence_section",
        "exact_quote",
        "evidence_quality",
        "evidence_ids_unique",
        "date_in_evidence",
        "date_facts_in_evidence",
        "date_range",
        "no_unresolved_language",
        "no_conflict",
        "economic_primitives_in_evidence",
        "economic_terms_in_evidence",
        "context_complete",
        "resolved_fields",
    }
    stage = str(event_stage or "").strip()
    reason_codes: list[str] = []
    if "no_conflict" in failed:
        reason_codes.append("source_event_conflict")
    if any(
        name in failed
        for name in (
            "date_in_evidence",
            "date_facts_in_evidence",
            "date_range",
            "resolved_fields",
            "effective_date_type_compatible",
        )
    ):
        reason_codes.append("missing_effective_date_evidence")
    if any(
        name in failed
        for name in (
            "economic_primitives_in_evidence",
            "economic_terms_in_evidence",
            "economic_term_units",
        )
    ):
        reason_codes.append("economic_term_reconciliation_failed")
    if "context_complete" in failed:
        reason_codes.append("context_incomplete")
    if stage in {
        "approved", "proposal", "expected", "cancelled", "corrected", "ambiguous",
    }:
        reason_codes.append(
            "proposal_not_implemented"
            if stage in {"approved", "proposal", "expected"}
            else "semantic_event_ambiguous"
        )
    if any(
        name in failed
        for name in (
            "event_match_semantically_verified",
            "event_type_compatible",
            "event_stage_semantically_verified",
            "semantic_verification_complete",
            "semantic_verifier_no_conflict",
            "no_unresolved_language",
        )
    ):
        reason_codes.append("semantic_event_ambiguous")
    if status == "no_matching_evidence":
        reason_codes.append("missing_official_evidence")
    if not reason_codes and status == "validated_candidate":
        reason_codes.append("validated_candidate_requires_explicit_review")
    reason_codes = list(dict.fromkeys(reason_codes))
    summary_by_code = {
        "source_event_conflict": "Structured event and selected announcement disagree on dates or economic terms.",
        "missing_effective_date_evidence": "The official text does not support a usable effective-date role.",
        "economic_term_reconciliation_failed": "Economic terms are missing, unit-inconsistent, or not bound to official text.",
        "context_incomplete": "The LLM input omitted or truncated official context.",
        "proposal_not_implemented": "The notice is a proposal, approval, or expected stage rather than an implemented event.",
        "semantic_event_ambiguous": "Event identity, type, stage, or semantic verification is unresolved.",
        "missing_official_evidence": "No matching official announcement evidence was found.",
        "validated_candidate_requires_explicit_review": "All machine gates passed; an explicit review decision is still required.",
    }
    if status == "validated_candidate":
        tier = "quick_review"
        reasons = ["validated_candidate_requires_explicit_review"]
    elif failed and set(failed).issubset(machine_gates):
        tier = "machine_rework"
        reasons = [f"representation_gate:{name}" for name in failed]
    elif status == "no_matching_evidence" or set(failed) & deep_gates or stage in {
        "approved", "cancelled", "corrected", "ambiguous", "expected", "proposal",
    }:
        tier = "deep_review"
        reasons = [f"hard_gate:{name}" for name in failed]
        if stage in {
            "approved", "cancelled", "corrected", "ambiguous", "expected", "proposal",
        }:
            reasons.append(f"event_stage:{stage}")
    else:
        tier = "quick_review"
        reasons = [f"review_gate:{name}" for name in failed] or [
            "explicit_reviewer_confirmation_required"
        ]
    return {
        "review_tier": tier,
        "gate_signature": gate_signature,
        "review_reasons": reasons,
        "reason_codes": reason_codes,
        "operator_summary": [
            summary_by_code[code] for code in reason_codes if code in summary_by_code
        ],
    }


def classify_auto_promotion_eligibility(
    *,
    result: Mapping[str, Any],
    gate_results: Mapping[str, Any],
    validation_status: str,
    schema_version: str,
    parser_version: str,
    pages: Sequence[CorporateActionPageText],
    minimum_confidence: Decimal = AUTO_PROMOTION_MIN_CONFIDENCE,
) -> dict[str, Any]:
    """Return a fail-closed straight-through promotion decision."""
    reasons: list[str] = []
    if validation_status != "validated_candidate":
        reasons.append("validation_status_not_validated")
    if schema_version != SCHEMA_VERSION:
        reasons.append("stale_schema_version")
    if parser_version != PARSER_VERSION:
        reasons.append("stale_parser_version")
    if not gate_results or any(value is not True for value in gate_results.values()):
        reasons.append("not_all_gates_passed")

    classification = result.get("_review_classification")
    if not isinstance(classification, Mapping):
        reasons.append("review_classification_missing")
    else:
        if classification.get("review_tier") != "quick_review":
            reasons.append("review_tier_not_quick")
        if classification.get("gate_signature") != "all_gates_passed":
            reasons.append("gate_signature_not_clean")
    if result.get("analysis_status") != "resolved_candidate":
        reasons.append("analysis_status_not_resolved_candidate")
    if result.get("event_match") is not True:
        reasons.append("event_match_not_confirmed")
    if str(result.get("event_stage") or "").strip() != "implemented":
        reasons.append("event_stage_not_implemented")
    event_type = str(result.get("event_type") or "").strip()
    primitive_scopes = {
        str(item.get("beneficiary_scope") or "").strip()
        for item in (result.get("economic_primitives") or [])
        if isinstance(item, Mapping)
    }
    if (
        event_type == "restructuring_capitalization"
        or "restructuring_recipients" in primitive_scopes
    ):
        reasons.append("asymmetric_restructuring_requires_operator_factor_review")

    context = result.get("_input_context")
    if not isinstance(context, Mapping) or context.get("context_complete") is not True:
        reasons.append("context_incomplete")
    verifier = result.get("_semantic_verifier")
    if (
        result.get("_semantic_verification_complete") is not True
        or not isinstance(verifier, Mapping)
        or verifier.get("status") != "success"
    ):
        reasons.append("semantic_verification_incomplete")
    for field_name in (
        "conflicts",
        "_date_fact_conflicts",
        "semantic_verifier_conflicts",
        "economic_derivation_conflicts",
    ):
        conflicts = result.get(field_name)
        if isinstance(conflicts, list) and conflicts:
            reasons.append(f"conflicts_present:{field_name}")

    confidence = _decimal(result.get("confidence"))
    if confidence is None or confidence < minimum_confidence:
        reasons.append("confidence_below_threshold")
    if not pages:
        reasons.append("official_pages_missing")
    elif any(
        page.extraction_method != "native_text"
        or page.quality_status != "usable"
        for page in pages
    ):
        reasons.append("non_native_or_unusable_page")

    effective_date = str(result.get("effective_date") or "").strip()[:10]
    effective_date_type = str(result.get("effective_date_type") or "").strip()
    selected_date_fact = next((
        item for item in result.get("date_facts", [])
        if isinstance(item, Mapping)
        and str(item.get("date") or "")[:10] == effective_date
        and str(item.get("date_type") or "") == effective_date_type
    ), None)
    preferred_evidence_ids = {
        str(item).strip()
        for item in (selected_date_fact or {}).get("evidence_ids", [])
        if str(item).strip()
    }
    evidence_candidates = sorted(
        (
            item for item in result.get("evidence", [])
            if isinstance(item, Mapping)
            and str(item.get("evidence_id") or "") in preferred_evidence_ids
            and str(item.get("announcement_id") or "").strip()
            and int(item.get("page_number") or 0) > 0
            and str(item.get("text_hash") or "").strip()
            and official_quote_supports_date(
                effective_date,
                str(item.get("exact_quote") or ""),
            )
        ),
        key=lambda item: (
            str(item.get("announcement_id") or ""),
            int(item.get("page_number") or 0),
            str(item.get("evidence_id") or ""),
        ),
    )
    evidence_key = (
        str(evidence_candidates[0].get("announcement_id") or "").strip()
        if evidence_candidates else None
    )
    if not effective_date or not effective_date_type or selected_date_fact is None:
        reasons.append("effective_date_fact_missing")
    if not evidence_key:
        reasons.append("effective_date_evidence_missing")
    return {
        "policy_version": AUTO_PROMOTION_POLICY_VERSION,
        "eligible": not reasons,
        "reasons": list(dict.fromkeys(reasons)),
        "evidence_key": evidence_key,
        "minimum_confidence": str(minimum_confidence),
    }


def _validate_analysis_v1(
    result: Mapping[str, Any],
    *,
    instrument_id: str,
    source_event_key: str,
    pages: Sequence[CorporateActionPageText],
    allowed_start: Optional[date] = None,
    allowed_end: Optional[date] = None,
    source_profile: Optional[str] = None,
    action_type: Optional[str] = None,
    candidate_titles: Sequence[str] = (),
    context_complete: bool = True,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Return candidate-only status, gate details, and normalized result."""
    normalized = normalize_analysis_result(result)
    page_map = {(page.announcement_id, page.page_number): page for page in pages}
    gates: dict[str, Any] = {
        "schema_version": normalized.get("schema_version") == LEGACY_SCHEMA_VERSION,
        "instrument_identity": normalized.get("instrument_id") == instrument_id,
        "event_identity": normalized.get("source_event_key") == source_event_key,
    }
    evidence = normalized.get("evidence") if isinstance(normalized.get("evidence"), list) else []
    cited_text_parts: list[str] = []
    date_evidence_parts: list[str] = []
    economic_quotes: dict[str, list[str]] = defaultdict(list)
    valid_quotes = bool(evidence)
    valid_pages = bool(evidence)
    valid_sections = bool(evidence)
    valid_page_quality = bool(evidence)
    for item in evidence:
        if not isinstance(item, Mapping):
            valid_quotes = False
            valid_pages = False
            valid_sections = False
            valid_page_quality = False
            continue
        announcement_id = str(item.get("announcement_id") or "").strip() or None
        try:
            page = page_map.get((
                announcement_id,
                int(item.get("page_number") or 0),
            ))
        except (TypeError, ValueError):
            page = None
        quote = normalize_page_text(str(item.get("exact_quote") or ""))
        if page is None:
            valid_pages = False
            valid_quotes = False
            valid_sections = False
            valid_page_quality = False
            continue
        expected_section = f"{announcement_id}:p{page.page_number}"
        section_ok = str(item.get("section_id") or "") == expected_section
        quote_ok = bool(
            quote and quote in page.text and item.get("text_hash") == page.text_hash
        )
        quality_ok = page.quality_status in {"usable", "ocr_usable"}
        valid_sections = valid_sections and section_ok
        valid_quotes = valid_quotes and quote_ok
        valid_page_quality = valid_page_quality and quality_ok
        if quote_ok and section_ok and quality_ok:
            cited_text_parts.append(quote)
            supported_fields = {
                str(field).strip()
                for field in (item.get("supports_fields") or [])
                if str(field).strip()
            }
            if supported_fields & {
                "effective_date", "effective_date_type", "date_basis",
            }:
                date_evidence_parts.append(quote)
            for field_name in canonical_supported_economic_fields(
                item.get("supports_fields")
            ):
                economic_quotes[field_name].append(quote)
    cited_text = " ".join(cited_text_parts)
    date_evidence_text = " ".join(date_evidence_parts)
    normalized = _canonicalize_effective_date_semantics(
        normalized,
        source_profile=source_profile,
        action_type=action_type,
        official_date_text=date_evidence_text,
    )
    gates["evidence_page"] = valid_pages
    gates["evidence_section"] = valid_sections
    gates["exact_quote"] = valid_quotes
    gates["evidence_quality"] = valid_page_quality
    effective = normalized.get("effective_date")
    gates["date_in_evidence"] = bool(
        not effective or _date_in_text(str(effective), date_evidence_text)
    )
    date_ok = True
    if effective:
        try:
            parsed = date.fromisoformat(str(effective)[:10])
            date_ok = not (
                (allowed_start and parsed < allowed_start)
                or (allowed_end and parsed > allowed_end)
            )
        except ValueError:
            date_ok = False
    gates["date_range"] = date_ok
    gates["no_unresolved_language"] = not _contains_uncertain_language(cited_text)
    gates["no_conflict"] = not normalized.get(
        "conflicts"
    ) and not _has_same_role_date_conflict(
        normalized.get("effective_date"),
        normalized.get("effective_date_type"),
        normalized.get("alternative_dates"),
    )
    economic_terms = normalized.get("economic_terms")
    gates["economic_term_units"] = _economic_terms_valid(economic_terms)
    economic_evidence_valid = gates["economic_term_units"]
    if economic_evidence_valid:
        for field_name in _ECONOMIC_TERM_FIELDS:
            term = economic_terms.get(field_name)
            if term is None:
                continue
            quotes = economic_quotes.get(field_name, [])
            if not quotes or not any(
                _economic_value_in_quote(field_name, term, quote)
                for quote in quotes
            ):
                economic_evidence_valid = False
                break
    gates["economic_terms_in_evidence"] = economic_evidence_valid
    gates["event_type_compatible"] = _event_type_compatible(
        normalized.get("event_type"),
        source_profile=source_profile,
        action_type=action_type,
        official_text=cited_text,
        candidate_titles=candidate_titles,
    )
    gates["effective_date_type_compatible"] = _effective_date_type_compatible(
        normalized.get("event_type"),
        normalized.get("effective_date_type"),
        source_profile=source_profile,
        action_type=action_type,
    )
    gates["analysis_status_compatible"] = (
        normalized.get("analysis_status") == "resolved_candidate"
    )
    gates["context_complete"] = bool(context_complete)
    gates["resolved_fields"] = bool(effective and normalized.get("date_basis") and evidence)
    all_pass = all(gates.values())
    if not normalized.get("event_match"):
        status = "no_matching_evidence"
    elif normalized.get("event_stage") in {
        "proposal", "approved", "expected", "cancelled", "corrected", "ambiguous",
    }:
        status = "manual_required"
    elif not all_pass:
        status = "manual_required"
    else:
        status = "validated_candidate"
    normalized["analysis_status"] = "resolved_candidate" if status == "validated_candidate" else status
    normalized["_review_classification"] = _derive_review_classification(
        status=status,
        gates=gates,
        event_stage=normalized.get("event_stage"),
    )
    return status, gates, normalized


def _validate_analysis_v2(
    result: Mapping[str, Any],
    *,
    instrument_id: str,
    source_event_key: str,
    pages: Sequence[CorporateActionPageText],
    allowed_start: Optional[date] = None,
    allowed_end: Optional[date] = None,
    source_profile: Optional[str] = None,
    action_type: Optional[str] = None,
    candidate_titles: Sequence[str] = (),
    context_complete: bool = True,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Validate v2 facts and independently derive candidate business terms."""
    normalized = normalize_analysis_result(result)
    evidence = normalized.get("evidence")
    evidence_gates, quotes_by_id, cited_text = _validated_v2_evidence(
        evidence, pages
    )
    gates: dict[str, Any] = {
        "schema_version": normalized.get("schema_version") == FACT_SCHEMA_VERSION,
        "instrument_identity": normalized.get("instrument_id") == instrument_id,
        "event_identity": normalized.get("source_event_key") == source_event_key,
        **evidence_gates,
    }

    date_facts, all_date_facts_valid = _validated_date_facts(
        normalized.get("date_facts"), quotes_by_id
    )
    gates["date_facts_in_evidence"] = bool(date_facts) and all_date_facts_valid
    if all_date_facts_valid:
        normalized["date_facts"] = date_facts
    canonical_date, date_conflicts = _select_canonical_date_fact(
        date_facts,
        event_type=normalized.get("event_type"),
        source_profile=source_profile,
        action_type=action_type,
    )
    if canonical_date is None:
        normalized["effective_date"] = None
        normalized["effective_date_type"] = "unknown"
        normalized["date_basis"] = None
    else:
        normalized["effective_date"] = canonical_date["date"]
        normalized["effective_date_type"] = canonical_date["date_type"]
        normalized["date_basis"] = canonical_date["date_basis"]
    normalized["alternative_dates"] = [
        {
            "date": fact["date"],
            "date_type": fact["date_type"],
            "date_basis": fact["date_basis"],
            "reason": "validated official date fact",
        }
        for fact in date_facts
        if canonical_date is None or not (
            fact["date"] == canonical_date["date"]
            and fact["date_type"] == canonical_date["date_type"]
        )
    ]
    effective = normalized.get("effective_date")
    gates["date_in_evidence"] = bool(canonical_date)
    date_ok = True
    if effective:
        try:
            parsed = date.fromisoformat(str(effective)[:10])
            date_ok = not (
                (allowed_start and parsed < allowed_start)
                or (allowed_end and parsed > allowed_end)
            )
        except ValueError:
            date_ok = False
    else:
        date_ok = False
    gates["date_range"] = date_ok

    primitives, all_primitives_valid = _validated_economic_primitives(
        normalized.get("economic_primitives"), quotes_by_id
    )
    economic_terms = normalized.get("economic_terms")
    has_model_terms = isinstance(economic_terms, Mapping) and any(
        economic_terms.get(name) is not None for name in _ECONOMIC_TERM_FIELDS
    )
    gates["economic_primitives_in_evidence"] = all_primitives_valid and bool(
        primitives or not has_model_terms
    )
    if all_primitives_valid:
        normalized["economic_primitives"] = [
            {
                key: value for key, value in primitive.items()
                if not str(key).startswith("_")
            }
            for primitive in primitives
        ]
    derivations, derived_terms, derivation_conflicts = _derive_economic_terms(
        primitives
    )
    normalized["economic_derivations"] = derivations
    normalized["economic_derivation_conflicts"] = derivation_conflicts
    if isinstance(economic_terms, Mapping):
        canonical_terms = deepcopy(dict(economic_terms))
    else:
        canonical_terms = {name: None for name in _ECONOMIC_TERM_FIELDS}
    for name, derived_value in derived_terms.items():
        if canonical_terms.get(name) is None:
            canonical_terms[name] = {
                "value": float(derived_value),
                "unit": "currency_per_share" if name == "rights_price" else "per_share",
                "currency": "CNY" if name in {"cash_dividend", "rights_price"} else None,
            }
        elif (
            name in {"cash_dividend", "rights_price"}
            and isinstance(canonical_terms.get(name), Mapping)
            and canonical_terms[name].get("currency") is None
        ):
            canonical_terms[name] = {
                **canonical_terms[name],
                "currency": "CNY",
            }
    normalized["economic_terms"] = canonical_terms

    gates["economic_term_units"] = _economic_terms_valid(canonical_terms)
    economic_evidence_valid = bool(
        gates["economic_term_units"]
        and gates["economic_primitives_in_evidence"]
        and not derivation_conflicts
    )
    if economic_evidence_valid:
        for field_name in _ECONOMIC_TERM_FIELDS:
            term = canonical_terms.get(field_name)
            if term is None:
                continue
            normalized_term = _normalize_term_per_share(field_name, term)
            derived_term = derived_terms.get(field_name)
            if (
                normalized_term is None
                or derived_term is None
                or not _decimal_close(normalized_term, derived_term)
            ):
                economic_evidence_valid = False
                break
    gates["economic_terms_in_evidence"] = economic_evidence_valid
    gates["no_unresolved_language"] = not _contains_uncertain_language(cited_text)
    gates["no_conflict"] = bool(
        not normalized.get("conflicts")
        and not date_conflicts
        and not derivation_conflicts
    )
    gates["event_type_compatible"] = _event_type_compatible(
        normalized.get("event_type"),
        source_profile=source_profile,
        action_type=action_type,
        official_text=cited_text,
        candidate_titles=candidate_titles,
    )
    gates["effective_date_type_compatible"] = bool(
        canonical_date
        and _effective_date_type_compatible(
            normalized.get("event_type"),
            normalized.get("effective_date_type"),
            source_profile=source_profile,
            action_type=action_type,
        )
    )
    gates["analysis_status_compatible"] = (
        normalized.get("analysis_status") == "resolved_candidate"
    )
    gates["context_complete"] = bool(context_complete)
    gates["resolved_fields"] = bool(
        effective and normalized.get("date_basis") and evidence
    )
    all_pass = all(bool(value) for value in gates.values())
    if not normalized.get("event_match"):
        status = "no_matching_evidence"
    elif normalized.get("event_stage") in {
        "proposal", "approved", "expected", "cancelled", "corrected", "ambiguous",
    }:
        status = "manual_required"
    elif not all_pass:
        status = "manual_required"
    else:
        status = "validated_candidate"
    normalized["analysis_status"] = (
        "resolved_candidate" if status == "validated_candidate" else status
    )
    normalized["_date_fact_conflicts"] = date_conflicts
    normalized["_review_classification"] = _derive_review_classification(
        status=status,
        gates=gates,
        event_stage=normalized.get("event_stage"),
    )
    return status, gates, normalized


def _validate_analysis_v3(
    result: Mapping[str, Any],
    *,
    instrument_id: str,
    source_event_key: str,
    pages: Sequence[CorporateActionPageText],
    allowed_start: Optional[date] = None,
    allowed_end: Optional[date] = None,
    source_profile: Optional[str] = None,
    action_type: Optional[str] = None,
    candidate_titles: Sequence[str] = (),
    context_complete: bool = True,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Validate v3 semantic spans before deterministic financial derivation."""
    del candidate_titles
    normalized = normalize_analysis_result(result)
    evidence_gates, quotes_by_id, _ = _validated_v2_evidence(
        normalized.get("evidence"), pages
    )
    gates: dict[str, Any] = {
        "schema_version": normalized.get("schema_version") == SCHEMA_VERSION,
        "instrument_identity": normalized.get("instrument_id") == instrument_id,
        "event_identity": normalized.get("source_event_key") == source_event_key,
        **evidence_gates,
    }
    event_claim_hash = stable_hash(_semantic_event_claim(normalized))
    expected_assertions: dict[str, tuple[str, str]] = {}
    assertion_ids_unique = True
    for item in normalized.get("date_facts") or []:
        if isinstance(item, Mapping):
            fact_id = str(item.get("fact_id") or "").strip()
            if fact_id:
                if fact_id in expected_assertions:
                    assertion_ids_unique = False
                    continue
                claim = _semantic_assertion_claim(
                    item, assertion_kind="date_fact"
                )
                expected_assertions[fact_id] = (
                    "date_fact", stable_hash(claim),
                )
    for item in normalized.get("economic_primitives") or []:
        if isinstance(item, Mapping):
            fact_id = str(item.get("fact_id") or "").strip()
            if fact_id:
                if fact_id in expected_assertions:
                    assertion_ids_unique = False
                    continue
                claim = _semantic_assertion_claim(
                    item, assertion_kind="economic_primitive"
                )
                expected_assertions[fact_id] = (
                    "economic_primitive", stable_hash(claim),
                )
    event_verification, decisions_by_id, verification_complete = (
        _semantic_verification_state(
            normalized,
            instrument_id=instrument_id,
            source_event_key=source_event_key,
            event_claim_hash=event_claim_hash,
            expected_assertions=expected_assertions,
        )
    )
    gates["assertion_ids_unique"] = assertion_ids_unique
    semantic_complete = verification_complete and assertion_ids_unique
    gates["semantic_verification_complete"] = semantic_complete
    gates["event_match_semantically_verified"] = bool(
        semantic_complete
        and event_verification.get("event_match_supported") is True
    )
    gates["event_type_compatible"] = bool(
        semantic_complete
        and event_verification.get("event_type_supported") is True
    )
    gates["event_stage_semantically_verified"] = bool(
        semantic_complete
        and event_verification.get("event_stage_supported") is True
    )

    date_facts, all_date_facts_valid = _validated_v3_date_facts(
        normalized.get("date_facts"), quotes_by_id, decisions_by_id
    )
    gates["date_facts_in_evidence"] = bool(
        date_facts and all_date_facts_valid and semantic_complete
    )
    if all_date_facts_valid:
        normalized["date_facts"] = date_facts
    canonical_date, date_conflicts = _select_canonical_date_fact(
        date_facts,
        event_type=normalized.get("event_type"),
        source_profile=source_profile,
        action_type=action_type,
    )
    if canonical_date is None:
        normalized["effective_date"] = None
        normalized["effective_date_type"] = "unknown"
        normalized["date_basis"] = None
    else:
        normalized["effective_date"] = canonical_date["date"]
        normalized["effective_date_type"] = canonical_date["date_type"]
        normalized["date_basis"] = canonical_date["date_basis"]
    normalized["alternative_dates"] = [
        {
            "date": fact["date"],
            "date_type": fact["date_type"],
            "date_basis": fact["date_basis"],
            "reason": "validated official date fact",
        }
        for fact in date_facts
        if canonical_date is None or not (
            fact["date"] == canonical_date["date"]
            and fact["date_type"] == canonical_date["date_type"]
        )
    ]
    effective = normalized.get("effective_date")
    gates["date_in_evidence"] = bool(canonical_date)
    date_ok = False
    if effective:
        try:
            parsed = date.fromisoformat(str(effective)[:10])
            date_ok = not (
                (allowed_start and parsed < allowed_start)
                or (allowed_end and parsed > allowed_end)
            )
        except ValueError:
            date_ok = False
    gates["date_range"] = date_ok

    primitives, _all_primitives_valid = _validated_v3_economic_primitives(
        normalized.get("economic_primitives"), quotes_by_id, decisions_by_id
    )
    economic_terms = normalized.get("economic_terms")
    has_model_terms = isinstance(economic_terms, Mapping) and any(
        economic_terms.get(name) is not None for name in _ECONOMIC_TERM_FIELDS
    )
    input_primitives = normalized.get("economic_primitives")
    if isinstance(input_primitives, list):
        valid_fact_ids: set[str] = set()
        for primitive in input_primitives:
            if not isinstance(primitive, Mapping):
                continue
            fact_id = str(primitive.get("fact_id") or "").strip()
            bindings = primitive.get("semantic_evidence")
            binding_rows = [
                binding for binding in bindings if isinstance(binding, Mapping)
            ] if isinstance(bindings, list) else []
            if (
                fact_id
                and _normalize_primitive_value(primitive) is not None
                and binding_rows
                and all(
                    _economic_semantic_binding_supported(
                        primitive, binding, quotes_by_id
                    )
                    for binding in binding_rows
                )
                and _semantic_decision_supported(
                    decisions_by_id.get(fact_id), require_scope=True
                )
            ):
                valid_fact_ids.add(fact_id)
        invalid_fact_ids = [
            str(primitive.get("fact_id") or "").strip()
            for primitive in input_primitives
            if isinstance(primitive, Mapping)
            and str(primitive.get("fact_id") or "").strip()
            and str(primitive.get("fact_id") or "").strip() not in valid_fact_ids
        ]
    else:
        invalid_fact_ids = []
    # A document often contains redundant base-share and total-share facts.
    # Keep invalid auxiliary facts auditable, but do not let one malformed
    # optional span veto a term that has an independent valid derivation.
    normalized["economic_primitive_validation_warnings"] = [
        f"unusable_economic_primitive:{fact_id}"
        for fact_id in dict.fromkeys(invalid_fact_ids)
    ]
    gates["economic_primitives_in_evidence"] = bool(
        semantic_complete
        and (primitives or not has_model_terms)
    )
    if semantic_complete:
        normalized["economic_primitives"] = [
            {
                key: value for key, value in primitive.items()
                if not str(key).startswith("_")
            }
            for primitive in primitives
        ]
    if semantic_complete and all_date_facts_valid and primitives:
        retained_assertion_ids = [
            str(fact.get("fact_id") or "") for fact in date_facts
        ] + [
            str(primitive.get("fact_id") or "") for primitive in primitives
        ]
        normalized["semantic_verifications"] = [
            dict(decisions_by_id[assertion_id])
            for assertion_id in retained_assertion_ids
            if assertion_id in decisions_by_id
        ]
    derivations, derived_terms, derivation_conflicts = _derive_economic_terms(
        primitives
    )
    normalized["economic_derivations"] = derivations
    normalized["economic_derivation_conflicts"] = derivation_conflicts
    if isinstance(economic_terms, Mapping):
        canonical_terms = deepcopy(dict(economic_terms))
    else:
        canonical_terms = {name: None for name in _ECONOMIC_TERM_FIELDS}
    for name, derived_value in derived_terms.items():
        if canonical_terms.get(name) is None:
            canonical_terms[name] = {
                "value": float(derived_value),
                "unit": (
                    "currency_per_share" if name == "rights_price" else "per_share"
                ),
                "currency": "CNY" if name in {"cash_dividend", "rights_price"} else None,
            }
        elif (
            name in {"cash_dividend", "rights_price"}
            and isinstance(canonical_terms.get(name), Mapping)
            and canonical_terms[name].get("currency") is None
        ):
            canonical_terms[name] = {**canonical_terms[name], "currency": "CNY"}
    normalized["economic_terms"] = canonical_terms
    gates["economic_term_units"] = _economic_terms_valid(canonical_terms)
    economic_evidence_valid = bool(
        gates["economic_term_units"]
        and gates["economic_primitives_in_evidence"]
        and not derivation_conflicts
    )
    if economic_evidence_valid:
        for field_name in _ECONOMIC_TERM_FIELDS:
            term = canonical_terms.get(field_name)
            if term is None:
                continue
            normalized_term = _normalize_term_per_share(field_name, term)
            derived_term = derived_terms.get(field_name)
            if (
                normalized_term is None
                or derived_term is None
                or not _decimal_close(normalized_term, derived_term)
            ):
                economic_evidence_valid = False
                break
    gates["economic_terms_in_evidence"] = economic_evidence_valid
    gates["no_unresolved_language"] = bool(
        semantic_complete
        and event_verification.get("unresolved_language") is False
    )
    verifier_conflicts = normalized.get("semantic_verifier_conflicts") or []
    gates["semantic_verifier_no_conflict"] = not verifier_conflicts
    gates["no_conflict"] = bool(
        not normalized.get("conflicts")
        and not date_conflicts
        and not derivation_conflicts
        and not verifier_conflicts
    )
    gates["effective_date_type_compatible"] = bool(
        canonical_date
        and _effective_date_type_compatible(
            normalized.get("event_type"),
            normalized.get("effective_date_type"),
            source_profile=source_profile,
            action_type=action_type,
        )
    )
    gates["analysis_status_compatible"] = (
        normalized.get("analysis_status") == "resolved_candidate"
    )
    gates["context_complete"] = bool(context_complete)
    gates["resolved_fields"] = bool(
        effective and normalized.get("date_basis") and normalized.get("evidence")
    )
    all_pass = all(bool(value) for value in gates.values())
    if not normalized.get("event_match"):
        status = "no_matching_evidence"
    elif normalized.get("event_stage") in {
        "proposal", "approved", "expected", "cancelled", "corrected", "ambiguous",
    }:
        status = "manual_required"
    elif not all_pass:
        status = "manual_required"
    else:
        status = "validated_candidate"
    normalized["analysis_status"] = (
        "resolved_candidate" if status == "validated_candidate" else status
    )
    normalized["_date_fact_conflicts"] = date_conflicts
    normalized["_semantic_verification_complete"] = semantic_complete
    normalized["_review_classification"] = _derive_review_classification(
        status=status,
        gates=gates,
        event_stage=normalized.get("event_stage"),
    )
    return status, gates, normalized


def validate_analysis(
    result: Mapping[str, Any],
    *,
    instrument_id: str,
    source_event_key: str,
    pages: Sequence[CorporateActionPageText],
    allowed_start: Optional[date] = None,
    allowed_end: Optional[date] = None,
    source_profile: Optional[str] = None,
    action_type: Optional[str] = None,
    candidate_titles: Sequence[str] = (),
    context_complete: bool = True,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Dispatch deterministic validation using the persisted response version."""
    schema_version = str(result.get("schema_version") or "").strip()
    validators = {
        LEGACY_SCHEMA_VERSION: _validate_analysis_v1,
        FACT_SCHEMA_VERSION: _validate_analysis_v2,
        SCHEMA_VERSION: _validate_analysis_v3,
    }
    validator = validators.get(schema_version, _validate_analysis_v3)
    return validator(
        result,
        instrument_id=instrument_id,
        source_event_key=source_event_key,
        pages=pages,
        allowed_start=allowed_start,
        allowed_end=allowed_end,
        source_profile=source_profile,
        action_type=action_type,
        candidate_titles=candidate_titles,
        context_complete=context_complete,
    )


def _merge_semantic_verification(
    result: dict[str, Any], verification: Mapping[str, Any]
) -> None:
    result["semantic_event_verification"] = {
        name: verification.get(name)
        for name in (
            "schema_version", "instrument_id", "source_event_key", "event_claim_hash",
            "event_match_supported", "event_type_supported",
            "event_stage_supported", "unresolved_language",
        )
    }
    result["semantic_verifications"] = [
        dict(item) for item in (verification.get("decisions") or [])
        if isinstance(item, Mapping)
    ]
    result["semantic_verifier_conflicts"] = [
        str(item) for item in (verification.get("conflicts") or [])
        if str(item).strip()
    ]
