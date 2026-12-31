"""CNInfo corporate-action resolution governance inventory loader.

Migrated verbatim from ``data_manager.py``:
- ``_load_cninfo_resolution_governance_inventory`` (L25165-25642)
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence, Set

from corporate_actions.policies import date_from_any
from utils.date_utils import get_shanghai_time


def parse_master_updated_at(value: Optional[Any]) -> Optional[datetime]:
    """Parse an ISO timestamp into a naive datetime, or return ``None``."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            parsed = parsed.replace(tzinfo=None)
        return parsed
    except (TypeError, ValueError):
        return None


async def load_cninfo_resolution_governance_inventory(
    db_ops: Any,
    *,
    start_date: date,
    end_date: date,
    exchanges: List[str],
    instrument_ids: Optional[List[str]] = None,
    source_event_keys: Optional[List[str]] = None,
    scan_status_by_event: Optional[Dict[str, str]] = None,
    error_by_event: Optional[Dict[str, str]] = None,
    governed_evidence_sources: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    """Load authoritative layers and derive current unresolved event states."""
    from data_sources.cninfo_resolution_governance import (
        APPLICABILITY_POLICY_VERSION,
        derive_resolution_state,
    )
    from data_sources.cninfo_special_action_resolution import (
        best_structured_anchor,
        classify_special_action,
        deterministic_title_match,
        is_implementation_grade_decision,
    )

    if governed_evidence_sources is None:
        from database.operations import (
            GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
        )

        governed_sources: Sequence[str] = (
            GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
        )
    else:
        governed_sources = governed_evidence_sources

    suffixes = {"SSE": ".SH", "SZSE": ".SZ", "BSE": ".BJ"}
    params: Dict[str, Any] = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "start_year": start_date.year,
        "end_year": end_date.year,
    }
    governed_source_params: Dict[str, str] = {}
    governed_source_placeholders = []
    for index, evidence_source in enumerate(governed_sources):
        key = f"governed_evidence_source_{index}"
        governed_source_params[key] = evidence_source
        governed_source_placeholders.append(f":{key}")
    exchange_filters = []
    for index, exchange in enumerate(exchanges):
        key = f"governance_suffix_{index}"
        params[key] = f"%{suffixes[exchange]}"
        exchange_filters.append(f"instrument_id LIKE :{key}")
    if not exchange_filters:
        return []
    instrument_filter = ""
    normalized_ids = sorted({
        str(item).strip() for item in (instrument_ids or []) if str(item).strip()
    })
    if normalized_ids:
        placeholders = []
        for index, instrument_id in enumerate(normalized_ids):
            key = f"governance_instrument_{index}"
            params[key] = instrument_id
            placeholders.append(f":{key}")
        instrument_filter = f" AND instrument_id IN ({', '.join(placeholders)})"
    event_filter = ""
    normalized_event_keys = sorted({
        str(item).strip()
        for item in (source_event_keys or [])
        if str(item).strip()
    })
    if normalized_event_keys:
        placeholders = []
        for index, source_event_key in enumerate(normalized_event_keys):
            key = f"governance_event_{index}"
            params[key] = source_event_key
            placeholders.append(f":{key}")
        event_filter = f" AND source_event_key IN ({', '.join(placeholders)})"
    rows = await db_ops.execute_read_query(
        f"""
        SELECT instrument_id, source_profile, source_event_key, action_type,
               fiscal_period, announcement_date, record_date, ex_date,
               pay_date, share_arrival_date, cash_dividend_per_share,
               bonus_shares_per_share, capitalization_shares_per_share,
               rights_shares_per_share, rights_price, event_status,
               quality_status, description
        FROM corporate_action_observations
        WHERE source = 'cninfo'
          AND is_current = 1
          AND source_profile IN ('cninfo_dividend', 'cninfo_allotment')
          AND (
                ex_date IS NULL
                OR EXISTS (
                    SELECT 1
                    FROM corporate_action_resolution_states state
                    WHERE state.instrument_id =
                          corporate_action_observations.instrument_id
                      AND state.source_event_key =
                          corporate_action_observations.source_event_key
                )
                OR EXISTS (
                    SELECT 1
                    FROM corporate_action_resolution_reviews review
                    WHERE review.instrument_id =
                          corporate_action_observations.instrument_id
                      AND review.source_event_key =
                          corporate_action_observations.source_event_key
                )
              )
          AND ({' OR '.join(exchange_filters)})
          {instrument_filter}
          {event_filter}
          AND (
                date(announcement_date) BETWEEN :start_date AND :end_date
                OR date(record_date) BETWEEN :start_date AND :end_date
                OR date(share_arrival_date) BETWEEN :start_date AND :end_date
                OR CAST(substr(fiscal_period, 1, 4) AS INTEGER)
                   BETWEEN :start_year AND :end_year
                OR date(created_at) BETWEEN :start_date AND :end_date
                OR date(updated_at) BETWEEN :start_date AND :end_date
                OR (
                    announcement_date IS NULL
                    AND record_date IS NULL
                    AND share_arrival_date IS NULL
                    AND (
                        fiscal_period IS NULL
                        OR trim(fiscal_period) = ''
                    )
                )
              )
        ORDER BY instrument_id, source_event_key
        """,
        params,
    )
    event_keys = [
        str(row.get("source_event_key") or "").strip()
        for row in rows
        if row.get("source_event_key")
    ]
    row_by_event = {
        str(row.get("source_event_key") or "").strip(): row
        for row in rows
        if row.get("source_event_key")
    }
    candidate_counts: Dict[str, int] = {}
    resolved_by_event: Dict[str, Dict[str, Any]] = {}
    resolved_dates_by_event: Dict[str, Set[date]] = defaultdict(set)
    analysis_by_event: Dict[str, Dict[str, Any]] = {}
    review_by_event: Dict[str, Dict[str, Any]] = {}
    operator_attestation_review_events: Set[str] = set()
    prior_state_by_event: Dict[str, Dict[str, Any]] = {}
    title_applicability_by_event: Dict[str, Dict[str, Any]] = {}
    title_applicability_values_by_event: Dict[str, Set[str]] = defaultdict(set)
    for offset in range(0, len(event_keys), 400):
        chunk = event_keys[offset : offset + 400]
        chunk_params = dict(governed_source_params)
        chunk_params.update({
            f"event_{index}": value for index, value in enumerate(chunk)
        })
        placeholders = ", ".join(
            f":event_{index}" for index in range(len(chunk))
        )
        classified_evidence_rows = await db_ops.execute_read_query(
            f"""
            SELECT id, source_event_key, resolution_status,
                   announcement_title, raw_payload_json
            FROM corporate_action_effective_date_evidence
            WHERE source_event_key IN ({placeholders})
              AND observation_source = 'cninfo'
              AND evidence_source = 'cninfo_announcement_metadata'
            ORDER BY source_event_key, updated_at DESC, id DESC
            """,
            chunk_params,
        )
        for item in classified_evidence_rows:
            event_key = str(item.get("source_event_key") or "")
            payload = item.get("raw_payload_json")
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload or "{}")
                except json.JSONDecodeError:
                    payload = {}
            payload = payload if isinstance(payload, dict) else {}
            decision = payload.get("title_classification")
            lineage = payload.get("llm_lineage")
            if not isinstance(decision, dict) or not lineage:
                continue
            title_applicability = payload.get("event_applicability") or {}
            if isinstance(title_applicability, dict):
                title_applicability_by_event.setdefault(
                    event_key,
                    title_applicability,
                )
                applicability_value = str(
                    title_applicability.get("event_applicability") or ""
                ).strip()
                if applicability_value:
                    title_applicability_values_by_event[event_key].add(
                        applicability_value
                    )
            event_row = row_by_event.get(event_key) or {}
            event_class = str(
                payload.get("event_class")
                or classify_special_action(event_row)
                or ""
            )
            deterministic = payload.get("deterministic_match")
            if not isinstance(deterministic, dict):
                if item.get("announcement_title"):
                    deterministic = deterministic_title_match(
                        event_class,
                        event_row.get("fiscal_period"),
                        item.get("announcement_title"),
                        event_row.get("action_type"),
                    )
                else:
                    # Older fixtures/rows may not retain the title; keep
                    # their governed candidate count until discovery
                    # refreshes the metadata.
                    deterministic = {"status": "accepted"}
            elif (
                deterministic.get("status") == "accepted"
                and item.get("announcement_title")
            ):
                # Re-evaluate current hard gates so old accepted candidates
                # cannot keep an invalid period binding alive.
                current_deterministic = deterministic_title_match(
                    event_class,
                    event_row.get("fiscal_period"),
                    item.get("announcement_title"),
                    event_row.get("action_type"),
                )
                if current_deterministic.get("status") != "accepted":
                    deterministic = current_deterministic
            if (
                str(item.get("resolution_status") or "") == "candidate"
                and is_implementation_grade_decision(decision)
                and str(deterministic.get("status") or "") == "accepted"
            ):
                candidate_counts[event_key] = (
                    candidate_counts.get(event_key, 0) + 1
                )
        resolved_rows = await db_ops.execute_read_query(
            f"""
            SELECT id, source_event_key, effective_date, date_basis,
                   evidence_source, evidence_key
            FROM corporate_action_effective_date_evidence
            WHERE source_event_key IN ({placeholders})
              AND observation_source = 'cninfo'
              AND resolution_status = 'resolved'
              AND evidence_source IN (
                  {', '.join(governed_source_placeholders)}
              )
              AND effective_date IS NOT NULL
            ORDER BY source_event_key, updated_at DESC, id DESC
            """,
            chunk_params,
        )
        for item in resolved_rows:
            event_key = str(item["source_event_key"])
            resolved_by_event.setdefault(event_key, item)
            parsed_date = date_from_any(item.get("effective_date"))
            if parsed_date is not None:
                resolved_dates_by_event[event_key].add(parsed_date)
        analysis_rows = await db_ops.execute_read_query(
            f"""
            SELECT id AS analysis_id, source_event_key, validation_status,
                   result_json, gate_results_json, error_code, updated_at
            FROM corporate_action_llm_analyses
            WHERE source_event_key IN ({placeholders})
            ORDER BY source_event_key, updated_at DESC, id DESC
            """,
            chunk_params,
        )
        for item in analysis_rows:
            key = str(item["source_event_key"])
            if key in analysis_by_event:
                continue
            payload = item.get("result_json")
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload or "{}")
                except json.JSONDecodeError:
                    payload = {}
            gate_results = item.get("gate_results_json")
            if isinstance(gate_results, str):
                try:
                    gate_results = json.loads(gate_results or "{}")
                except json.JSONDecodeError:
                    gate_results = {}
            analysis_by_event[key] = {
                **item,
                "result": payload or {},
                "gate_results": gate_results or {},
            }
        review_rows = await db_ops.execute_read_query(
            f"""
            SELECT id AS review_id, source_event_key, decision,
                   effective_date, date_basis, notes, review_payload_json,
                   updated_at
            FROM corporate_action_resolution_reviews
            WHERE source_event_key IN ({placeholders})
            ORDER BY source_event_key, updated_at DESC, id DESC
            """,
            chunk_params,
        )
        for item in review_rows:
            key = str(item["source_event_key"])
            payload = item.get("review_payload_json")
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload or "{}")
                except json.JSONDecodeError:
                    payload = {}
            payload = payload if isinstance(payload, dict) else {}
            if (
                payload.get("resolution_policy")
                == "cninfo_operator_attested_passthrough_v1"
            ):
                operator_attestation_review_events.add(key)
            if key in review_by_event:
                continue
            review_by_event[key] = {**item, "review_payload": payload or {}}
        prior_state_rows = await db_ops.execute_read_query(
            f"""
            SELECT source_event_key, resolution_state, state_reason,
                   next_action, last_attempt_at
            FROM corporate_action_resolution_states
            WHERE source_event_key IN ({placeholders})
            """,
            chunk_params,
        )
        prior_state_by_event.update({
            str(item["source_event_key"]): item for item in prior_state_rows
        })

    if operator_attestation_review_events:
        current_dates = (
            await db_ops.get_resolved_corporate_action_effective_dates(
                sorted(operator_attestation_review_events)
            )
        )
        for event_key in operator_attestation_review_events:
            resolved_by_event.pop(event_key, None)
            resolved_dates_by_event.pop(event_key, None)
            current = current_dates.get(event_key)
            if current is None:
                continue
            resolved_by_event[event_key] = current
            parsed_date = date_from_any(current.get("effective_date"))
            if parsed_date is not None:
                resolved_dates_by_event[event_key].add(parsed_date)

    consistent_title_applicability = {
        event_key: title_applicability_by_event[event_key]
        for event_key, values in title_applicability_values_by_event.items()
        if len(values) == 1
        and next(iter(values)) in {"non_effective", "scope_mismatch"}
    }
    scan_status_by_event = scan_status_by_event or {}
    error_by_event = error_by_event or {}
    inventory = []
    now = get_shanghai_time().replace(tzinfo=None)
    for row in rows:
        event_key = str(row.get("source_event_key") or "")
        resolved = resolved_by_event.get(event_key)
        analysis = analysis_by_event.get(event_key)
        review = review_by_event.get(event_key)
        prior_state = prior_state_by_event.get(event_key) or {}
        scan_status = scan_status_by_event.get(event_key)
        if scan_status is None:
            if prior_state.get("resolution_state") in {
                "evidence_unavailable",
                "official_archive_unavailable",
            }:
                scan_status = (
                    "complete_no_candidates"
                    if prior_state.get("resolution_state")
                    == "official_archive_unavailable"
                    else "success"
                )
            elif (
                prior_state.get("resolution_state") == "manual_required"
                and prior_state.get("state_reason")
                == "no_bounded_announcement_search_anchor"
            ):
                scan_status = "unbounded_anchor"
        event_error = error_by_event.get(event_key)
        if (
            event_error is None
            and prior_state.get("resolution_state") == "retryable_error"
            and scan_status is None
            and candidate_counts.get(event_key, 0) == 0
            and analysis is None
        ):
            event_error = str(prior_state.get("state_reason") or "retryable_error")
        projection = derive_resolution_state(
            row,
            candidate_count=candidate_counts.get(event_key, 0),
            resolved_evidence=resolved,
            resolved_evidence_conflict=(
                len(resolved_dates_by_event.get(event_key, set())) > 1
            ),
            latest_analysis=analysis,
            latest_review=review,
            title_applicability=consistent_title_applicability.get(event_key),
            scan_status=scan_status,
            error_code=(
                event_error
                or (analysis or {}).get("error_code")
            ),
        )
        applicability = projection["applicability"]
        conflicting_dates = sorted(
            value.isoformat()
            for value in resolved_dates_by_event.get(event_key, set())
        )
        attempt_times = [
            parse_master_updated_at(prior_state.get("last_attempt_at")),
            parse_master_updated_at((analysis or {}).get("updated_at")),
        ]
        last_attempt_at = max(
            (value for value in attempt_times if value is not None),
            default=None,
        )
        if event_key in scan_status_by_event or event_key in error_by_event:
            last_attempt_at = now
        inventory.append({
            "instrument_id": row.get("instrument_id"),
            "source_event_key": event_key,
            "source_profile": row.get("source_profile"),
            "action_type": row.get("action_type"),
            "exchange": applicability["exchange"],
            "policy_version": APPLICABILITY_POLICY_VERSION,
            "state_version": projection["state_version"],
            "resolution_state": projection["resolution_state"],
            "is_terminal": projection["is_terminal"],
            "factor_blocking": projection["factor_blocking"],
            "state_reason": projection["state_reason"],
            "next_action": projection["next_action"],
            "candidate_count": candidate_counts.get(event_key, 0),
            "latest_analysis_id": (analysis or {}).get("analysis_id"),
            "latest_review_id": (review or {}).get("review_id"),
            "resolved_effective_date": (
                None
                if projection["resolution_state"] == "conflict"
                else (
                    (resolved or {}).get("effective_date")
                    or (review or {}).get("effective_date")
                )
            ),
            "last_attempt_at": last_attempt_at,
            "diagnostics": {
                "required_date_roles": applicability["required_date_roles"],
                "supporting_date_roles": applicability["supporting_date_roles"],
                "missing_required_date_roles": applicability[
                    "missing_required_date_roles"
                ],
                "event_status": row.get("event_status"),
                "quality_status": row.get("quality_status"),
                "scan_status": scan_status,
                "prior_resolution_state": prior_state.get("resolution_state"),
                "latest_validation_status": (
                    (analysis or {}).get("validation_status")
                ),
                "latest_review_decision": (review or {}).get("decision"),
                "title_event_applicability": (
                    title_applicability_by_event.get(event_key) or {}
                ),
                "title_event_applicability_values": sorted(
                    title_applicability_values_by_event.get(event_key, set())
                ),
                "best_anchor_date": (
                    None
                    if best_structured_anchor(row) is None
                    else best_structured_anchor(row).isoformat()
                ),
                "resolved_effective_date_count": len(
                    resolved_dates_by_event.get(event_key, set())
                ),
                "conflicting_resolved_effective_dates": (
                    conflicting_dates if len(conflicting_dates) > 1 else []
                ),
            },
        })
    return inventory
