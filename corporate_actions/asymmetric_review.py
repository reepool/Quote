"""Operator asymmetric manual override and TDX date approval routines.

Migrates verbatim from ``data_manager.py``:
- ``review_cninfo_asymmetric_manual_override`` (L31497-32230)
- ``review_cninfo_tdx_asymmetric_operator_approval`` (L32232-32619)

Preserves 100% validation semantics, decision hashing, supersession logic,
return payloads, and state refresh while receiving identity/inventory hooks via
explicit parameters and recording ``RESOLUTION -> REVIEW`` state transitions.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date
from typing import Any, Callable, Dict, Mapping, Optional

from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import date_from_any, date_text
from corporate_actions.state_machine import CorporateActionStateMachine
from utils.code_utils import convert_to_database_format


async def review_cninfo_asymmetric_manual_override(
    db_ops: Any,
    payload: Dict[str, Any],
    *,
    assert_current_identity: Callable[..., Any],
    load_governance_inventory: Callable[..., Any],
    state_machine: Optional[CorporateActionStateMachine] = None,
) -> Dict[str, Any]:
    """Apply an operator-approved asymmetric CNInfo correction locally."""
    instrument_id = convert_to_database_format(
        str(payload.get("instrument_id") or "").strip()
    )
    source_event_key = str(payload.get("source_event_key") or "").strip()
    reviewer = str(payload.get("reviewer") or "").strip()
    effective_date = date_from_any(payload.get("effective_date"))
    date_basis = str(payload.get("date_basis") or "").strip()
    announcement_id = str(
        payload.get("announcement_id") or ""
    ).strip()
    notes = str(payload.get("notes") or "").strip()
    operator_attestation = payload.get("operator_attestation") or {}
    if not isinstance(operator_attestation, Mapping):
        raise ValueError("operator_attestation must be an object")
    normalized_operator_attestation: Dict[str, Any] = {}
    if operator_attestation:
        attestation_basis = str(
            operator_attestation.get("basis") or ""
        ).strip()
        supporting_facts = operator_attestation.get("supporting_facts")
        if not attestation_basis:
            raise ValueError("operator_attestation basis is required")
        if not isinstance(supporting_facts, Mapping) or not supporting_facts:
            raise ValueError(
                "operator_attestation supporting_facts must be a "
                "non-empty object"
            )
        normalized_operator_attestation = {
            "basis": attestation_basis,
            "supporting_facts": dict(supporting_facts),
        }
    factor_effect = str(payload.get("factor_effect") or "").strip().lower()
    factor_reference = payload.get("factor_reference") or {}
    if not isinstance(factor_reference, Mapping):
        raise ValueError("factor_reference must be an object")
    official_factor_override = None
    normalized_factor_reference: Dict[str, float] = {}
    if factor_effect == "official_reference_price":
        for field_name in (
            "pre_adjustment_reference_price",
            "adjusted_reference_price",
        ):
            try:
                value = float(factor_reference.get(field_name))
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"{field_name} must be a positive finite number"
                ) from exc
            if not math.isfinite(value) or value <= 0:
                raise ValueError(
                    f"{field_name} must be a positive finite number"
                )
            normalized_factor_reference[field_name] = value
        official_factor_override = round(
            normalized_factor_reference[
                "pre_adjustment_reference_price"
            ]
            / normalized_factor_reference["adjusted_reference_price"],
            12,
        )
        if (
            not math.isfinite(official_factor_override)
            or official_factor_override <= 0
        ):
            raise ValueError(
                "official reference prices produce an invalid factor"
            )
    elif factor_reference:
        raise ValueError(
            "factor_reference requires "
            "factor_effect=official_reference_price"
        )
    approval_classification = str(
        payload.get("approval_classification")
        or "approved_asymmetric"
    ).strip()
    if approval_classification not in {
        "approved_asymmetric",
        "approved_cninfo_operator",
    }:
        raise ValueError(
            "approval_classification must be approved_asymmetric "
            "or approved_cninfo_operator"
        )
    if (
        normalized_operator_attestation
        and approval_classification != "approved_cninfo_operator"
    ):
        raise ValueError(
            "operator_attestation requires "
            "approval_classification=approved_cninfo_operator"
        )
    if (
        normalized_operator_attestation
        and factor_effect == "official_reference_price"
    ):
        raise ValueError(
            "official_reference_price requires persisted official "
            "announcement evidence"
        )
    raw_tdx_record_id = payload.get("tdx_record_id")
    if raw_tdx_record_id is None:
        tdx_record_id = None
    elif isinstance(raw_tdx_record_id, bool):
        raise ValueError("tdx_record_id must be a positive integer")
    elif isinstance(raw_tdx_record_id, int):
        tdx_record_id = raw_tdx_record_id
    elif (
        isinstance(raw_tdx_record_id, str)
        and raw_tdx_record_id.strip().isdigit()
    ):
        tdx_record_id = int(raw_tdx_record_id.strip())
    else:
        raise ValueError("tdx_record_id must be a positive integer")
    if tdx_record_id is not None and tdx_record_id <= 0:
        raise ValueError("tdx_record_id must be a positive integer")
    expected_tdx_ex_date = date_from_any(
        payload.get("expected_tdx_ex_date")
    )
    if (tdx_record_id is None) != (expected_tdx_ex_date is None):
        raise ValueError(
            "tdx_record_id and expected_tdx_ex_date must be supplied "
            "together"
        )
    if (
        expected_tdx_ex_date is not None
        and expected_tdx_ex_date != effective_date
    ):
        raise ValueError(
            "effective_date must equal expected_tdx_ex_date"
        )
    if not all((
        instrument_id,
        source_event_key,
        reviewer,
        effective_date,
        date_basis,
    )):
        raise ValueError(
            "instrument_id, source_event_key, reviewer, effective_date, "
            "and date_basis are required"
        )
    if not announcement_id and not normalized_operator_attestation:
        raise ValueError(
            "announcement_id or operator_attestation is required"
        )
    if announcement_id and normalized_operator_attestation:
        raise ValueError(
            "announcement_id and operator_attestation are mutually "
            "exclusive"
        )
    if factor_effect not in {
        "normal",
        "none",
        "official_reference_price",
    }:
        raise ValueError(
            "factor_effect is required and must be normal, none, "
            "or official_reference_price"
        )
    if len(reviewer) > 128:
        raise ValueError("reviewer exceeds 128 characters")
    if len(notes) > 4000:
        raise ValueError("notes exceeds 4000 characters")
    exchange = {
        ".SH": "SSE",
        ".SZ": "SZSE",
        ".BJ": "BSE",
    }.get(instrument_id[-3:])
    if exchange is None:
        raise ValueError(
            "manual asymmetric review requires an A-share instrument"
        )

    allowed_fields = {
        "cash_dividend_per_share",
        "bonus_shares_per_share",
        "capitalization_shares_per_share",
        "rights_shares_per_share",
        "rights_price",
    }
    supplied_terms = payload.get("total_share_capital_terms")
    if not isinstance(supplied_terms, Mapping):
        raise ValueError("total_share_capital_terms must be an object")
    unexpected_fields = sorted(set(supplied_terms) - allowed_fields)
    if unexpected_fields:
        raise ValueError(
            "unsupported total-share-capital fields: "
            + ", ".join(unexpected_fields)
        )
    normalized_terms: Dict[str, Optional[float]] = {
        field_name: None for field_name in allowed_fields
    }
    resolved_fields = []
    for field_name, value in supplied_terms.items():
        if value is None:
            raise ValueError(
                f"{field_name} must be a finite non-negative number"
            )
        try:
            numeric_value = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"{field_name} must be numeric"
            ) from exc
        if not math.isfinite(numeric_value) or numeric_value < 0:
            raise ValueError(
                f"{field_name} must be a finite non-negative number"
            )
        normalized_terms[field_name] = numeric_value
        resolved_fields.append(field_name)
    if not resolved_fields:
        raise ValueError("at least one total-share-capital term is required")

    beneficiary_terms = payload.get("beneficiary_terms") or {}
    if not isinstance(beneficiary_terms, Mapping):
        raise ValueError("beneficiary_terms must be an object")
    beneficiary_scope = str(
        payload.get("beneficiary_scope") or ""
    ).strip()
    if not beneficiary_scope:
        raise ValueError("beneficiary_scope is required")

    await assert_current_identity(
        instrument_id=instrument_id,
        source_event_key=source_event_key,
    )
    observations = await db_ops.get_corporate_action_observations(
        instrument_id=instrument_id,
        source_event_key=source_event_key,
        source="cninfo",
        include_inactive=False,
        limit=2,
        offset=0,
    )
    observation_items = observations.get("items") or []
    if len(observation_items) != 1:
        raise ValueError("current CNInfo observation is missing or ambiguous")
    observation = observation_items[0]

    analyses = await db_ops.get_corporate_action_llm_analyses(
        instrument_id=instrument_id,
        source_event_key=source_event_key,
        limit=1000,
        offset=0,
    )
    requested_analysis_id = int(payload.get("analysis_id") or 0)
    if normalized_operator_attestation and requested_analysis_id > 0:
        raise ValueError(
            "operator_attestation cannot be combined with analysis_id"
        )
    analysis = (
        None
        if normalized_operator_attestation
        else next((
            item for item in analyses.get("items", [])
            if (
                requested_analysis_id <= 0
                or int(item.get("analysis_id") or 0)
                == requested_analysis_id
            )
        ), None)
    )
    if requested_analysis_id > 0 and analysis is None:
        raise ValueError(
            "requested analysis_id does not belong to the CNInfo event"
        )
    analysis_id = (
        int(analysis.get("analysis_id") or 0)
        if analysis is not None else None
    )
    if analysis is not None and not analysis_id:
        raise ValueError("persisted CNInfo analysis identity is invalid")

    candidate_page = (
        await db_ops.get_corporate_action_effective_date_evidence(
            source_event_key=source_event_key,
            evidence_source="cninfo_announcement_metadata",
            limit=1000,
            offset=0,
        )
    )
    candidates = candidate_page.get("items") or []
    selected_candidate = (
        next((
            item for item in candidates
            if str(item.get("announcement_id") or "").strip()
            == announcement_id
        ), None)
        if announcement_id else None
    )
    if announcement_id and selected_candidate is None:
        raise ValueError(
            "announcement_id is not a persisted CNInfo candidate"
        )
    if normalized_operator_attestation and tdx_record_id is not None:
        raise ValueError(
            "operator_attestation cannot be combined with TDX date evidence"
        )
    selected_tdx_date_evidence = None
    if tdx_record_id is not None:
        tdx_rows = await db_ops.execute_read_query(
            """
            SELECT id, instrument_id, ex_date, factor,
                   validation_result, fenhong, songzhuangu,
                   peigu, peigujia
            FROM adjustment_factors_tdx
            WHERE id = :manual_tdx_record_id
              AND instrument_id = :manual_tdx_instrument_id
            LIMIT 2
            """,
            {
                "manual_tdx_record_id": tdx_record_id,
                "manual_tdx_instrument_id": instrument_id,
            },
        )
        if len(tdx_rows) != 1:
            raise ValueError(
                "exact persisted TDX XDXR row is missing or ambiguous"
            )
        persisted_tdx_date = date_from_any(
            tdx_rows[0].get("ex_date")
        )
        if persisted_tdx_date != expected_tdx_ex_date:
            raise ValueError(
                "persisted TDX ex-date does not match the "
                "operator decision"
            )
        calendar_rows = await db_ops.get_trading_calendar_records(
            exchange,
            expected_tdx_ex_date,
            expected_tdx_ex_date,
        )
        if not any(
            row.get("is_trading_day")
            and date_from_any(row.get("date"))
            == expected_tdx_ex_date
            for row in calendar_rows
        ):
            raise ValueError(
                "operator-approved TDX ex-date is not an exchange "
                "trading session"
            )
        selected_tdx_date_evidence = {
            "tdx_id": tdx_record_id,
            "tdx_ex_date": expected_tdx_ex_date.isoformat(),
            "tdx_factor": tdx_rows[0].get("factor"),
            "tdx_validation_result": tdx_rows[0].get(
                "validation_result"
            ),
            "tdx_raw_fields": {
                "fenhong": tdx_rows[0].get("fenhong"),
                "songzhuangu": tdx_rows[0].get("songzhuangu"),
                "peigu": tdx_rows[0].get("peigu"),
                "peigujia": tdx_rows[0].get("peigujia"),
            },
        }

    prior_reviews = await db_ops.get_corporate_action_resolution_reviews(
        source_event_key=source_event_key,
        limit=1,
        offset=0,
    )
    prior_review = next(iter(prior_reviews.get("items") or []), None)
    original_terms = {
        field_name: observation.get(field_name)
        for field_name in allowed_fields
    }
    writes_terms_overlay = analysis_id is not None
    source_terms_unchanged = all(
        original_terms.get(field_name) is not None
        and math.isclose(
            float(original_terms[field_name]),
            float(normalized_terms[field_name]),
            rel_tol=0.0,
            abs_tol=1e-12,
        )
        for field_name in resolved_fields
    )
    if not writes_terms_overlay:
        if (
            factor_effect != "normal"
            and not (
                factor_effect == "none"
                and normalized_operator_attestation
            )
        ):
            raise ValueError(
                "analysis-free CNInfo passthrough requires "
                "factor_effect=normal unless an operator attestation "
                "explicitly declares factor_effect=none"
            )
        if not source_terms_unchanged:
            raise ValueError(
                "analysis-free CNInfo passthrough cannot change current "
                "CNInfo economic terms"
            )
    if writes_terms_overlay:
        resolution_policy = "cninfo_asymmetric_manual_override_v1"
    elif normalized_operator_attestation:
        resolution_policy = "cninfo_operator_attested_passthrough_v1"
    else:
        resolution_policy = "cninfo_asymmetric_manual_passthrough_v1"
    operator_instruction = str(
        payload.get("operator_instruction") or notes
    ).strip()
    decision_identity = {
        "policy": resolution_policy,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "analysis_id": analysis_id,
        "effective_date": effective_date.isoformat(),
        "date_basis": date_basis,
        "announcement_id": announcement_id,
        "operator_attestation": normalized_operator_attestation,
        "reviewer": reviewer,
        "notes": notes,
        "factor_effect": factor_effect,
        "factor_reference": normalized_factor_reference,
        "factor_override": official_factor_override,
        "approval_classification": approval_classification,
        "tdx_record_id": tdx_record_id,
        "expected_tdx_ex_date": (
            expected_tdx_ex_date.isoformat()
            if expected_tdx_ex_date else None
        ),
        "beneficiary_scope": beneficiary_scope,
        "beneficiary_terms": dict(beneficiary_terms),
        "total_share_capital_terms": normalized_terms,
        "operator_instruction": operator_instruction,
    }

    def _decision_key(identity: Mapping[str, Any]) -> str:
        return hashlib.sha256(json.dumps(
            identity,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        ).encode("utf-8")).hexdigest()

    operator_decision_key = _decision_key(decision_identity)
    legacy_operator_decision_key = None
    if (
        not normalized_factor_reference
        and official_factor_override is None
        and approval_classification == "approved_asymmetric"
        and tdx_record_id is None
        and expected_tdx_ex_date is None
    ):
        legacy_operator_decision_key = _decision_key({
            key: value
            for key, value in decision_identity.items()
            if key not in {
                "factor_reference",
                "factor_override",
                "approval_classification",
                "operator_attestation",
                "tdx_record_id",
                "expected_tdx_ex_date",
            }
        })
    policy_payload = {
        "resolution_policy": resolution_policy,
        "approval_classification": approval_classification,
        "operator_decision_key": operator_decision_key,
        "factor_effect": factor_effect,
        "factor_reference": normalized_factor_reference,
        "factor_override": official_factor_override,
        "authoritative_override": writes_terms_overlay,
        "source_terms_unchanged": source_terms_unchanged,
        "factor_terms_source": (
            "cninfo_reviewed_operator_terms"
            if writes_terms_overlay else "cninfo_observation"
        ),
        "tdx_date_used": selected_tdx_date_evidence is not None,
        "tdx_economic_terms_used": False,
        "tdx_factor_used": False,
        "tdx_date_evidence": selected_tdx_date_evidence,
        "beneficiary_scope": beneficiary_scope,
        "beneficiary_terms": dict(beneficiary_terms),
        "total_share_capital_terms": normalized_terms,
        "cninfo_observation_terms": original_terms,
        "operator_instruction": operator_instruction,
        "selected_announcement": selected_candidate,
        "operator_attestation": normalized_operator_attestation,
        "network_access": False,
        "llm_invocations": 0,
    }
    prior_decision_key = None
    prior_payload: Dict[str, Any] = {}
    if prior_review:
        prior_payload = prior_review.get("review_payload") or {}
        prior_decision_key = str(
            prior_payload.get("operator_decision_key") or ""
        ).strip() or None
        if (
            prior_decision_key is None
            and prior_payload.get("resolution_policy")
            == "cninfo_asymmetric_manual_override_v1"
        ):
            prior_effective_date = date_from_any(
                prior_review.get("effective_date")
            )
            prior_selected = (
                prior_payload.get("selected_announcement") or {}
            )
            prior_identity = {
                "policy": "cninfo_asymmetric_manual_override_v1",
                "instrument_id": instrument_id,
                "source_event_key": source_event_key,
                "analysis_id": int(
                    prior_review.get("analysis_id") or 0
                ),
                "effective_date": (
                    prior_effective_date.isoformat()
                    if prior_effective_date else None
                ),
                "date_basis": str(
                    prior_review.get("date_basis") or ""
                ).strip(),
                "announcement_id": str(
                    prior_selected.get("announcement_id")
                    or prior_review.get("evidence_key")
                    or ""
                ).strip(),
                "reviewer": str(
                    prior_review.get("reviewer") or ""
                ).strip(),
                "notes": str(prior_review.get("notes") or "").strip(),
                "factor_effect": str(
                    prior_payload.get("factor_effect") or "normal"
                ).strip().lower(),
                "beneficiary_scope": str(
                    prior_payload.get("beneficiary_scope") or ""
                ).strip(),
                "beneficiary_terms": dict(
                    prior_payload.get("beneficiary_terms") or {}
                ),
                "total_share_capital_terms": dict(
                    prior_payload.get("total_share_capital_terms") or {}
                ),
                "operator_instruction": str(
                    prior_payload.get("operator_instruction")
                    or prior_review.get("notes")
                    or ""
                ).strip(),
            }
            prior_decision_key = hashlib.sha256(json.dumps(
                prior_identity,
                ensure_ascii=False,
                sort_keys=True,
                default=str,
            ).encode("utf-8")).hexdigest()
    supersedes_review_id = None
    prior_matches_decision = (
        prior_decision_key == operator_decision_key
        or (
            legacy_operator_decision_key is not None
            and prior_decision_key == legacy_operator_decision_key
            and prior_payload.get("resolution_policy") == resolution_policy
        )
    )
    if prior_review and prior_matches_decision:
        review_key = str(prior_review.get("review_key") or "").strip()
        supersedes_review_id = prior_review.get("supersedes_review_id")
    else:
        if prior_review:
            supersedes_review_id = prior_review.get("review_id")
        review_key = hashlib.sha256(json.dumps({
            "policy": policy_payload["resolution_policy"],
            "operator_decision_key": operator_decision_key,
            "supersedes_review_id": supersedes_review_id,
        }, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )).hexdigest()
    if not review_key:
        raise ValueError("manual asymmetric review identity is invalid")
    evidence_key = (
        f"tdx_xdxr:{tdx_record_id}"
        if selected_tdx_date_evidence is not None
        else (
            announcement_id
            or f"operator_attestation:{operator_decision_key}"
        )
    )
    date_evidence_source = (
        "tdx_xdxr_operator_date"
        if selected_tdx_date_evidence is not None
        else (
            "cninfo_official_announcement"
            if selected_candidate is not None
            else "cninfo_operator_attestation"
        )
    )
    terms_evidence = {
        **policy_payload,
        "selected_date_evidence": {
            "source": date_evidence_source,
            "announcement_id": (
                announcement_id or None
            ),
            "announcement_title": (
                selected_candidate.get("announcement_title")
                if selected_candidate is not None else None
            ),
            "tdx_record_id": tdx_record_id,
            "effective_date": effective_date.isoformat(),
            "date_basis": date_basis,
        },
    }
    if state_machine is not None:
        state_machine.validate_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=True,
            reason=resolution_policy,
        )
    bundle = await db_ops.save_corporate_action_review_bundle(
        review_row={
            "review_key": review_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": analysis_id,
            "evidence_key": evidence_key,
            "decision": "resolved",
            "effective_date": effective_date.isoformat(),
            "date_basis": date_basis,
            "reviewer": reviewer,
            "notes": notes,
            "review_payload": policy_payload,
            "supersedes_review_id": supersedes_review_id,
        },
        terms_row=(
            {
                "instrument_id": instrument_id,
                "source_event_key": source_event_key,
                "analysis_id": analysis_id,
                **normalized_terms,
                "currency": observation.get("currency"),
                "resolved_fields": sorted(resolved_fields),
                "evidence": terms_evidence,
                "is_active": True,
            }
            if writes_terms_overlay else None
        ),
        evidence_row={
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "observation_source": "cninfo",
            "source_profile": observation.get("source_profile"),
            "evidence_source": (
                "cninfo_tdx_xdxr_operator_review"
                if selected_tdx_date_evidence is not None
                else (
                    "cninfo_reviewed_official_document"
                    if selected_candidate is not None
                    else "cninfo_operator_attestation"
                )
            ),
            "evidence_key": evidence_key,
            "resolution_status": "resolved",
            "effective_date": effective_date.isoformat(),
            "date_basis": date_basis,
            "announcement_id": (
                announcement_id or None
            ),
            "announcement_title": (
                selected_candidate.get("announcement_title")
                if selected_candidate is not None else None
            ),
            "announcement_time": (
                selected_candidate.get("announcement_time")
                if selected_candidate is not None else None
            ),
            "evidence_url": (
                selected_candidate.get("evidence_url")
                if selected_candidate is not None else None
            ),
            "confidence": 1.0,
            "raw_payload": {
                "review_key": review_key,
                **policy_payload,
            },
        },
        ingestion_run_id=(
            "cninfo_asymmetric_manual_" + review_key[:16]
        ),
    )
    if state_machine is not None:
        state_machine.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=True,
            reason=resolution_policy,
            metadata={"approval_classification": approval_classification},
        )
    refreshed_inventory = (
        await load_governance_inventory(
            start_date=date.min,
            end_date=date.max,
            exchanges=[exchange],
            instrument_ids=[instrument_id],
            source_event_keys=[source_event_key],
        )
    )
    if len(refreshed_inventory) != 1:
        raise RuntimeError(
            "manual asymmetric review state refresh did not resolve "
            "exactly one current CNInfo event"
        )
    state_write = await db_ops.upsert_corporate_action_resolution_states(
        refreshed_inventory,
        ingestion_run_id=(
            "cninfo_asymmetric_manual_" + review_key[:16]
        ),
    )
    if int(state_write.get("failed", 0) or 0) > 0:
        raise RuntimeError(
            "manual asymmetric review state refresh failed"
        )
    return {
        "status": "success",
        "review": bundle["review"],
        "terms_write": bundle["terms_write"],
        "evidence_write": bundle["evidence_write"],
        "resolution_state": refreshed_inventory[0],
        "state_write": state_write,
        "supersedes_review_id": supersedes_review_id,
        "factor_effect": factor_effect,
        "factor_override": official_factor_override,
        "approval_classification": approval_classification,
        "operator_attestation_used": bool(
            normalized_operator_attestation
        ),
        "tdx_date_used": selected_tdx_date_evidence is not None,
        "tdx_economic_terms_used": False,
        "tdx_factor_used": False,
        "analysis_id": analysis_id,
        "terms_overlay_written": writes_terms_overlay,
        "source_terms_unchanged": source_terms_unchanged,
        "raw_observation_modified": False,
        "production_factor_modified": False,
        "network_access": False,
        "llm_invocations": 0,
    }


async def review_cninfo_tdx_asymmetric_operator_approval(
    db_ops: Any,
    payload: Dict[str, Any],
    *,
    assert_current_identity: Callable[..., Any],
    load_governance_inventory: Callable[..., Any],
    state_machine: Optional[CorporateActionStateMachine] = None,
) -> Dict[str, Any]:
    """Approve an exact asymmetric event with a TDX date only."""
    from data_sources.cninfo_resolution_governance import (
        CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION,
        classify_cninfo_tdx_asymmetric_operator_approval,
    )

    instrument_id = convert_to_database_format(
        str(payload.get("instrument_id") or "").strip()
    )
    source_event_key = str(
        payload.get("source_event_key") or ""
    ).strip()
    reviewer = str(payload.get("reviewer") or "").strip()
    notes = str(payload.get("notes") or "").strip()
    expected_category = str(
        payload.get("source_event_category") or ""
    ).strip()
    expected_tdx_date = date_from_any(
        payload.get("expected_tdx_ex_date")
    )
    raw_tdx_record_id = payload.get("tdx_record_id")
    if isinstance(raw_tdx_record_id, bool):
        raise ValueError("tdx_record_id must be a positive integer")
    if isinstance(raw_tdx_record_id, int):
        tdx_record_id = raw_tdx_record_id
    elif (
        isinstance(raw_tdx_record_id, str)
        and raw_tdx_record_id.strip().isdigit()
    ):
        tdx_record_id = int(raw_tdx_record_id.strip())
    else:
        raise ValueError("tdx_record_id must be a positive integer")
    if not all((
        instrument_id,
        source_event_key,
        reviewer,
        expected_category,
        expected_tdx_date,
        tdx_record_id > 0,
    )):
        raise ValueError(
            "instrument_id, source_event_key, tdx_record_id, "
            "expected_tdx_ex_date, source_event_category, and reviewer "
            "are required"
        )
    if len(reviewer) > 128:
        raise ValueError("reviewer exceeds 128 characters")
    if len(notes) > 4000:
        raise ValueError("notes exceeds 4000 characters")
    exchange = {
        ".SH": "SSE",
        ".SZ": "SZSE",
        ".BJ": "BSE",
    }.get(instrument_id[-3:])
    if exchange not in {"SSE", "SZSE"}:
        raise ValueError(
            "operator-approved TDX date requires an SSE/SZSE instrument"
        )

    await assert_current_identity(
        instrument_id=instrument_id,
        source_event_key=source_event_key,
    )
    observations = await db_ops.get_corporate_action_observations(
        instrument_id=instrument_id,
        source_event_key=source_event_key,
        source="cninfo",
        include_inactive=False,
        limit=2,
        offset=0,
    )
    observation_items = observations.get("items") or []
    if len(observation_items) != 1:
        raise ValueError("current CNInfo observation is missing or ambiguous")
    observation = dict(observation_items[0])

    raw_rows = await db_ops.execute_read_query(
        """
        SELECT raw_payload_json
        FROM corporate_action_observations
        WHERE instrument_id = :operator_instrument_id
          AND source_event_key = :operator_source_event_key
          AND source = 'cninfo'
          AND is_current = 1
        ORDER BY id DESC
        LIMIT 2
        """,
        {
            "operator_instrument_id": instrument_id,
            "operator_source_event_key": source_event_key,
        },
    )
    if len(raw_rows) != 1:
        raise ValueError("current CNInfo raw lineage is missing or ambiguous")
    raw_payload = raw_rows[0].get("raw_payload_json")
    if isinstance(raw_payload, str):
        try:
            raw_payload = json.loads(raw_payload or "{}")
        except (TypeError, ValueError, json.JSONDecodeError):
            raw_payload = {}
    raw_payload = (
        raw_payload if isinstance(raw_payload, Mapping) else {}
    )
    source_category = str(
        raw_payload.get("分红类型") or ""
    ).strip()
    if source_category != expected_category:
        raise ValueError(
            "current CNInfo special-event category does not match "
            "the operator decision"
        )
    observation["source_event_category"] = source_category

    tdx_rows = await db_ops.execute_read_query(
        """
        SELECT id, instrument_id, ex_date, factor, validation_result,
               fenhong, songzhuangu, peigu, peigujia
        FROM adjustment_factors_tdx
        WHERE id = :operator_tdx_record_id
          AND instrument_id = :operator_instrument_id
        LIMIT 2
        """,
        {
            "operator_tdx_record_id": tdx_record_id,
            "operator_instrument_id": instrument_id,
        },
    )
    if len(tdx_rows) != 1:
        raise ValueError(
            "exact persisted TDX XDXR row is missing or ambiguous"
        )
    persisted_tdx_date = date_from_any(
        tdx_rows[0].get("ex_date")
    )
    if persisted_tdx_date != expected_tdx_date:
        raise ValueError(
            "persisted TDX ex-date does not match the operator decision"
        )
    relevant_dates = [
        parsed
        for field_name in (
            "record_date",
            "pay_date",
            "share_arrival_date",
            "ex_date",
        )
        if (
            parsed := date_from_any(
                observation.get(field_name)
            )
        ) is not None
    ]
    calendar_start = min([
        expected_tdx_date,
        *relevant_dates,
    ])
    calendar_end = max([
        expected_tdx_date,
        *relevant_dates,
    ])
    calendar_rows = await db_ops.get_trading_calendar_records(
        exchange,
        calendar_start,
        calendar_end,
    )
    trading_sessions = sorted({
        parsed
        for row in calendar_rows
        if row.get("is_trading_day")
        if (
            parsed := date_from_any(row.get("date"))
        ) is not None
    })
    classification = (
        classify_cninfo_tdx_asymmetric_operator_approval(
            observation=observation,
            tdx_events=tdx_rows,
            selected_tdx_id=tdx_record_id,
            trading_sessions=trading_sessions,
        )
    )
    if not classification.get("eligible"):
        raise ValueError(
            "operator-approved CNInfo/TDX date validation failed: "
            + str(classification.get("reason") or "unknown")
        )

    economic_fields = (
        "cash_dividend_per_share",
        "bonus_shares_per_share",
        "capitalization_shares_per_share",
        "rights_shares_per_share",
        "rights_price",
    )
    cninfo_terms = {
        field_name: observation.get(field_name)
        for field_name in economic_fields
    }
    selected_tdx = classification["selected_tdx_event"]
    prior_reviews = (
        await db_ops.get_corporate_action_resolution_reviews(
            source_event_key=source_event_key,
            limit=1,
            offset=0,
        )
    )
    prior_review = next(
        iter(prior_reviews.get("items") or []),
        None,
    )
    decision_identity = {
        "policy": (
            CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION
        ),
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "source_event_category": source_category,
        "tdx_record_id": tdx_record_id,
        "tdx_ex_date": expected_tdx_date.isoformat(),
        "cninfo_terms": cninfo_terms,
        "reviewer": reviewer,
        "notes": notes,
    }
    operator_decision_key = hashlib.sha256(json.dumps(
        decision_identity,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    ).encode("utf-8")).hexdigest()
    prior_payload = (
        prior_review.get("review_payload") or {}
        if prior_review else {}
    )
    prior_decision_key = str(
        prior_payload.get("operator_decision_key") or ""
    ).strip() or None
    if prior_review and prior_decision_key == operator_decision_key:
        review_key = str(
            prior_review.get("review_key") or ""
        ).strip()
        supersedes_review_id = prior_review.get(
            "supersedes_review_id"
        )
    else:
        supersedes_review_id = (
            prior_review.get("review_id")
            if prior_review else None
        )
        review_key = hashlib.sha256(json.dumps({
            "policy": (
                CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION
            ),
            "operator_decision_key": operator_decision_key,
            "supersedes_review_id": supersedes_review_id,
        }, ensure_ascii=False, sort_keys=True).encode(
            "utf-8"
        )).hexdigest()

    review_payload = {
        "approval_classification": "approved_asymmetric",
        "resolution_policy": (
            CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION
        ),
        "operator_decision_key": operator_decision_key,
        "source_event_category": source_category,
        "factor_effect": "normal",
        "factor_terms_source": "cninfo_observation",
        "cninfo_observation_terms": cninfo_terms,
        "tdx_date_used": True,
        "tdx_economic_terms_used": False,
        "tdx_factor_used": False,
        "tdx_date_evidence": selected_tdx,
        "date_alignment": {
            "effective_date": classification["effective_date"],
            "date_basis": classification["date_basis"],
            "cninfo_record_date": date_text(
                observation.get("record_date")
            ),
            "cninfo_pay_date": date_text(
                observation.get("pay_date")
            ),
            "cninfo_share_arrival_date": date_text(
                observation.get("share_arrival_date")
            ),
            "date_match": selected_tdx.get("date_match"),
        },
        "network_access": False,
        "llm_invocations": 0,
    }
    preview = {
        "status": "dry_run",
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "tdx_record_id": tdx_record_id,
        "effective_date": classification["effective_date"],
        "date_basis": classification["date_basis"],
        "source_event_category": source_category,
        "cninfo_terms": cninfo_terms,
        "tdx_comparison": selected_tdx,
        "supersedes_review_id": supersedes_review_id,
        "terms_overlay_written": False,
        "tdx_date_used": True,
        "tdx_economic_terms_used": False,
        "tdx_factor_used": False,
        "raw_observation_modified": False,
        "tdx_audit_modified": False,
        "production_factor_modified": False,
        "network_access": False,
        "llm_invocations": 0,
    }
    if bool(payload.get("dry_run", False)):
        return preview

    evidence_key = f"tdx_xdxr:{tdx_record_id}"
    if state_machine is not None:
        state_machine.validate_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=True,
            reason=CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION,
        )
    bundle = await db_ops.save_corporate_action_review_bundle(
        review_row={
            "review_key": review_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": None,
            "evidence_key": evidence_key,
            "decision": "resolved",
            "effective_date": classification["effective_date"],
            "date_basis": classification["date_basis"],
            "reviewer": reviewer,
            "notes": notes,
            "review_payload": review_payload,
            "supersedes_review_id": supersedes_review_id,
        },
        terms_row=None,
        evidence_row={
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "observation_source": "cninfo",
            "source_profile": observation.get("source_profile"),
            "evidence_source": (
                "cninfo_tdx_xdxr_operator_review"
            ),
            "evidence_key": evidence_key,
            "resolution_status": "resolved",
            "effective_date": classification["effective_date"],
            "date_basis": classification["date_basis"],
            "confidence": 1.0,
            "raw_payload": review_payload,
        },
        ingestion_run_id=(
            "cninfo_tdx_operator_" + review_key[:16]
        ),
    )
    if state_machine is not None:
        state_machine.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=True,
            reason=CNINFO_TDX_ASYMMETRIC_OPERATOR_POLICY_VERSION,
        )
    refreshed_inventory = (
        await load_governance_inventory(
            start_date=date.min,
            end_date=date.max,
            exchanges=[exchange],
            instrument_ids=[instrument_id],
            source_event_keys=[source_event_key],
        )
    )
    if len(refreshed_inventory) != 1:
        raise RuntimeError(
            "operator-approved CNInfo/TDX state refresh did not resolve "
            "exactly one current event"
        )
    state_write = (
        await db_ops.upsert_corporate_action_resolution_states(
            refreshed_inventory,
            ingestion_run_id=(
                "cninfo_tdx_operator_" + review_key[:16]
            ),
        )
    )
    if int(state_write.get("failed", 0) or 0) > 0:
        raise RuntimeError(
            "operator-approved CNInfo/TDX state refresh failed"
        )
    return {
        **preview,
        "status": "success",
        "review": bundle["review"],
        "terms_write": bundle["terms_write"],
        "evidence_write": bundle["evidence_write"],
        "resolution_state": refreshed_inventory[0],
        "state_write": state_write,
    }
