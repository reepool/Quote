"""Batch asymmetric CNInfo and TDX review routines.

Migrates verbatim from ``data_manager.py``:
- ``_review_cninfo_asymmetric_passthrough_batch`` (L25644-26164)
- ``_review_cninfo_tdx_asymmetric_match_batch`` (L26166-26624)

Preserves 100% SQL predicates, hashing, ranking, error reporting, and return
dictionary structure while optionally recording ``RESOLUTION -> REVIEW`` state
machine transitions on persisted reviews.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter, defaultdict
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Set

from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import date_from_any, date_text
from corporate_actions.state_machine import CorporateActionStateMachine

logger = logging.getLogger("quote_system.corporate_actions.asymmetric_batch_review")


async def review_cninfo_asymmetric_passthrough_batch(
    db_ops: Any,
    *,
    items: List[Mapping[str, Any]],
    dry_run: bool,
    exclude_reviewed_events: bool,
    ingestion_run_id: str,
    sample_limit: int,
    state_machine: Optional[CorporateActionStateMachine] = None,
) -> Dict[str, Any]:
    """Review eligible asymmetric CNInfo events from persisted data only."""
    from data_sources.cninfo_corporate_action_llm import (
        official_quote_supports_date,
    )
    from data_sources.cninfo_resolution_governance import (
        classify_cninfo_asymmetric_passthrough,
        rank_cninfo_asymmetric_implementation_candidate,
    )

    event_keys = sorted({
        str(item.get("source_event_key") or "").strip()
        for item in items
        if str(item.get("source_event_key") or "").strip()
    })
    report: Dict[str, Any] = {
        "status": "dry_run" if dry_run else "success",
        "policy_version": "cninfo_asymmetric_passthrough_v1",
        "network_access": False,
        "llm_invocations": 0,
        "scanned": len(event_keys),
        "eligible": 0,
        "promoted": 0,
        "updated": 0,
        "unchanged": 0,
        "skipped": 0,
        "blocked": 0,
        "failed": 0,
        "blocked_reason_counts": {},
        "eligible_samples": [],
        "skipped_samples": [],
        "blocked_samples": [],
        "errors": [],
    }
    if not event_keys:
        return report

    placeholders = ", ".join(
        f":asymmetric_event_{index}"
        for index in range(len(event_keys))
    )
    params = {
        f"asymmetric_event_{index}": value
        for index, value in enumerate(event_keys)
    }
    observations = await db_ops.execute_read_query(
        f"""
        SELECT instrument_id, source_profile, source_event_key, action_type,
               cash_dividend_per_share, bonus_shares_per_share,
               capitalization_shares_per_share, rights_shares_per_share,
               rights_price, currency, description
        FROM corporate_action_observations
        WHERE source = 'cninfo'
          AND is_current = 1
          AND source_event_key IN ({placeholders})
        """,
        params,
    )
    observation_by_event = {
        str(row.get("source_event_key") or ""): row
        for row in observations
    }
    analysis_rows = await db_ops.execute_read_query(
        f"""
        SELECT id AS analysis_id, instrument_id, source_event_key,
               validation_status, result_json, updated_at
        FROM corporate_action_llm_analyses
        WHERE source_event_key IN ({placeholders})
        ORDER BY source_event_key, updated_at DESC, id DESC
        """,
        params,
    )
    analysis_by_event: Dict[str, Dict[str, Any]] = {}
    for row in analysis_rows:
        event_key = str(row.get("source_event_key") or "")
        if event_key in analysis_by_event:
            continue
        payload = row.get("result_json")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                payload = {}
        analysis_by_event[event_key] = {
            **row,
            "result": payload if isinstance(payload, dict) else {},
        }
    candidate_rows = await db_ops.execute_read_query(
        f"""
        SELECT source_event_key, source_profile, evidence_key,
               resolution_status, announcement_id, announcement_title,
               announcement_time, evidence_url, raw_payload_json
        FROM corporate_action_effective_date_evidence
        WHERE source_event_key IN ({placeholders})
          AND observation_source = 'cninfo'
          AND evidence_source = 'cninfo_announcement_metadata'
        ORDER BY source_event_key, updated_at DESC, id DESC
        """,
        params,
    )
    candidates_by_event: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in candidate_rows:
        candidate = dict(row)
        raw_payload = candidate.pop("raw_payload_json", None)
        if isinstance(raw_payload, str):
            try:
                raw_payload = json.loads(raw_payload or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                raw_payload = {}
        raw_payload = (
            raw_payload if isinstance(raw_payload, Mapping) else {}
        )
        title_classification = raw_payload.get("title_classification") or {}
        candidate["title_classification"] = (
            title_classification
            if isinstance(title_classification, Mapping)
            else {}
        )
        candidates_by_event[
            str(row.get("source_event_key") or "")
        ].append(candidate)
    review_rows = await db_ops.execute_read_query(
        f"""
        SELECT source_event_key, decision, review_payload_json
        FROM corporate_action_resolution_reviews
        WHERE source_event_key IN ({placeholders})
        ORDER BY source_event_key, updated_at DESC, id DESC
        """,
        params,
    )
    reviewed_events = {
        str(row.get("source_event_key") or "")
        for row in review_rows
        if str(row.get("source_event_key") or "")
    }

    for event_key in event_keys:
        def block(reason: str, sample: Optional[Dict[str, Any]] = None) -> None:
            report["blocked"] += 1
            counts = report["blocked_reason_counts"]
            counts[reason] = int(counts.get(reason, 0)) + 1
            if sample is not None and len(report["blocked_samples"]) < sample_limit:
                report["blocked_samples"].append(sample)

        observation = observation_by_event.get(event_key)
        analysis = analysis_by_event.get(event_key)
        candidates = candidates_by_event.get(event_key, [])
        if exclude_reviewed_events and event_key in reviewed_events:
            report["skipped"] += 1
            if len(report["skipped_samples"]) < sample_limit:
                report["skipped_samples"].append({
                    "source_event_key": event_key,
                    "reason": "already_reviewed",
                })
            continue
        if observation is None:
            block("current_cninfo_observation_missing", {
                "source_event_key": event_key,
                "reason": "current_cninfo_observation_missing",
            })
            continue
        if analysis is None:
            block("persisted_llm_analysis_missing", {
                "source_event_key": event_key,
                "reason": "persisted_llm_analysis_missing",
            })
            continue
        classification = classify_cninfo_asymmetric_passthrough(
            observation=observation,
            analysis=analysis,
            candidates=candidates,
        )
        if not classification.get("eligible"):
            reason = str(
                classification.get("reason")
                or "asymmetric_eligibility_failed"
            )
            block(reason, {
                "source_event_key": event_key,
                "reason": reason,
                "beneficiary_markers": classification.get(
                    "beneficiary_markers", []
                ),
                "special_event_markers": classification.get(
                    "special_event_markers", []
                ),
                "economic_differences": classification.get(
                    "economic_differences", {}
                ),
            })
            continue

        effective_date = classification["effective_date"]
        result = analysis.get("result") or {}
        evidence_by_announcement: Dict[
            str, List[Mapping[str, Any]]
        ] = defaultdict(list)
        for item in result.get("evidence", []):
            if not isinstance(item, Mapping):
                continue
            announcement_id = str(
                item.get("announcement_id") or ""
            ).strip()
            if announcement_id:
                evidence_by_announcement[announcement_id].append(item)
        candidate_by_announcement = {
            str(item.get("announcement_id") or ""): item
            for item in candidates
            if str(item.get("announcement_id") or "").strip()
            and str(item.get("resolution_status") or "").lower()
            == "candidate"
        }
        ranked_candidates = []
        date_supported = False
        cancellation_markers: Set[str] = set()
        scoped_failures: List[Dict[str, Any]] = []
        for candidate_index, candidate_item in enumerate(candidates):
            announcement_id = str(
                candidate_item.get("announcement_id") or ""
            ).strip()
            if (
                not announcement_id
                or announcement_id not in candidate_by_announcement
            ):
                continue
            announcement_evidence = evidence_by_announcement.get(
                announcement_id, []
            )
            supporting_evidence = [
                item for item in announcement_evidence
                if (
                    str(item.get("exact_quote") or "").strip()
                    and official_quote_supports_date(
                        effective_date.isoformat(),
                        str(item.get("exact_quote") or "").strip(),
                    )
                )
            ]
            if not supporting_evidence:
                continue
            date_supported = True
            priority = rank_cninfo_asymmetric_implementation_candidate(
                candidate_item,
                announcement_evidence,
            )
            if priority is None:
                continue
            ranked_candidates.extend(
                (
                    priority,
                    candidate_index,
                    evidence_index,
                    candidate_item,
                    evidence,
                )
                for evidence_index, evidence in enumerate(
                    supporting_evidence
                )
            )

        selected = None
        for _, _, _, candidate_item, evidence in sorted(
            ranked_candidates,
            key=lambda item: item[:3],
        ):
            selected_text = " ".join((
                str(candidate_item.get("announcement_title") or ""),
                str(evidence.get("exact_quote") or ""),
            ))
            selected_block_markers = {
                marker for marker in (
                    "取消", "终止", "不予实施", "不实施", "更正", "修订"
                )
                if marker in selected_text
            }
            if selected_block_markers:
                cancellation_markers.update(selected_block_markers)
                continue
            announcement_id = str(
                candidate_item.get("announcement_id") or ""
            ).strip()
            selected_classification = (
                classify_cninfo_asymmetric_passthrough(
                    observation=observation,
                    analysis=analysis,
                    candidates=[candidate_item],
                    selected_announcement_ids=[announcement_id],
                )
            )
            if not selected_classification.get("eligible"):
                scoped_failures.append(selected_classification)
                continue
            selected = (
                candidate_item,
                evidence,
                selected_classification,
            )
            break
        if selected is None:
            if cancellation_markers and not scoped_failures:
                reason = (
                    "selected_announcement_cancellation_or_correction"
                )
                sample = {
                    "source_event_key": event_key,
                    "reason": reason,
                    "markers": sorted(cancellation_markers),
                }
            elif scoped_failures:
                scoped_failure = scoped_failures[0]
                reason = str(
                    scoped_failure.get("reason")
                    or "selected_announcement_scope_not_supported"
                )
                sample = {
                    "source_event_key": event_key,
                    "reason": reason,
                    "beneficiary_markers": scoped_failure.get(
                        "beneficiary_markers", []
                    ),
                    "special_event_markers": scoped_failure.get(
                        "special_event_markers", []
                    ),
                }
            elif date_supported:
                reason = "implementation_grade_announcement_missing"
                sample = {
                    "source_event_key": event_key,
                    "reason": reason,
                }
            else:
                reason = "effective_date_not_supported_by_stored_quote"
                sample = {
                    "source_event_key": event_key,
                    "reason": reason,
                }
            block(reason, sample)
            continue
        candidate, selected_evidence, classification = selected
        if candidate is None:
            block("implementation_grade_announcement_missing", {
                "source_event_key": event_key,
                "reason": "implementation_grade_announcement_missing",
            })
            continue
        economic_fields = (
            "cash_dividend_per_share",
            "bonus_shares_per_share",
            "capitalization_shares_per_share",
            "rights_shares_per_share",
            "rights_price",
        )
        if not any(
            _value is not None and float(_value or 0) > 0
            for _value in (
                observation.get(field_name)
                for field_name in economic_fields
            )
        ):
            block("cninfo_observation_has_no_positive_economic_term", {
                "source_event_key": event_key,
                "reason": "cninfo_observation_has_no_positive_economic_term",
            })
            continue

        report["eligible"] += 1
        effective_date_value = effective_date.isoformat()
        date_basis = (
            str(classification.get("date_basis") or "").strip()
            or str(result.get("date_basis") or "").strip()
            or str(result.get("effective_date_type") or "").strip()
            or str(
                classification.get("effective_date_type") or ""
            ).strip()
            or "CNInfo已有实施日期"
        )
        selected_evidence_id = str(
            selected_evidence.get("evidence_id") or ""
        ).strip()
        selected_candidate_key = str(
            candidate.get("evidence_key") or ""
        ).strip()
        if len(report["eligible_samples"]) < sample_limit:
            report["eligible_samples"].append({
                "source_event_key": event_key,
                "instrument_id": observation.get("instrument_id"),
                "effective_date": effective_date_value,
                "date_basis": date_basis,
                "beneficiary_markers": classification.get(
                    "beneficiary_markers", []
                ),
                "special_event_markers": classification.get(
                    "special_event_markers", []
                ),
                "economic_differences": classification.get(
                    "economic_differences", {}
                ),
                "announcement_id": candidate.get("announcement_id"),
            })
        if dry_run:
            continue

        review_key = hashlib.sha256(json.dumps({
            "policy": "cninfo_asymmetric_passthrough_v1",
            "instrument_id": observation.get("instrument_id"),
            "source_event_key": event_key,
            "analysis_id": analysis.get("analysis_id"),
            "effective_date": effective_date_value,
            "evidence_key": selected_candidate_key,
        }, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        normalized_terms = {
            field_name: observation.get(field_name)
            for field_name in economic_fields
        }
        resolved_fields = [
            field_name for field_name in economic_fields
            if observation.get(field_name) is not None
        ]
        review_payload = {
            "resolution_policy": "cninfo_asymmetric_passthrough_v1",
            "beneficiary_markers": classification.get(
                "beneficiary_markers", []
            ),
            "special_event_markers": classification.get(
                "special_event_markers", []
            ),
            "economic_differences": classification.get(
                "economic_differences", {}
            ),
            "analysis_id": analysis.get("analysis_id"),
            "selected_evidence": selected_evidence,
            "selected_announcement": candidate,
            "cninfo_observation_terms": normalized_terms,
        }
        if state_machine is not None:
            state_machine.validate_transition(
                CorporateActionStage.RESOLUTION,
                CorporateActionStage.REVIEW,
                candidate_key=event_key,
                approved=True,
                reason="cninfo_asymmetric_passthrough_v1",
            )
        try:
            bundle = await db_ops.save_corporate_action_review_bundle(
                review_row={
                    "review_key": review_key,
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "analysis_id": analysis["analysis_id"],
                    "evidence_key": selected_candidate_key or event_key,
                    "decision": "resolved",
                    "effective_date": effective_date_value,
                    "date_basis": date_basis,
                    "reviewer": "cninfo_asymmetric_governance",
                    "notes": (
                        "CNInfo非对称事项按既有CNInfo记录旁路核准；"
                        "不套用全体股东送转公式。"
                    ),
                    "review_payload": review_payload,
                },
                terms_row={
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "analysis_id": analysis["analysis_id"],
                    **normalized_terms,
                    "currency": observation.get("currency"),
                    "resolved_fields": resolved_fields,
                    "evidence": {
                        "resolution_policy": (
                            "cninfo_asymmetric_passthrough_v1"
                        ),
                        "source": "cninfo_observation",
                        "selected_evidence_id": selected_evidence_id,
                    },
                    "is_active": True,
                },
                evidence_row={
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "observation_source": "cninfo",
                    "source_profile": (
                        candidate.get("source_profile")
                        or observation.get("source_profile")
                    ),
                    "evidence_source": (
                        "cninfo_reviewed_official_document"
                    ),
                    "evidence_key": selected_candidate_key or event_key,
                    "resolution_status": "resolved",
                    "effective_date": effective_date_value,
                    "date_basis": date_basis,
                    "announcement_id": candidate.get("announcement_id"),
                    "announcement_title": candidate.get("announcement_title"),
                    "announcement_time": candidate.get("announcement_time"),
                    "evidence_url": candidate.get("evidence_url"),
                    "confidence": result.get("confidence"),
                    "raw_payload": review_payload,
                },
                ingestion_run_id=ingestion_run_id,
                reject_if_prior_event_review=bool(exclude_reviewed_events),
            )
        except Exception as exc:
            report["failed"] += 1
            report["errors"].append({
                "source_event_key": event_key,
                "error": str(exc),
            })
            continue
        review_status = str(
            (bundle.get("review") or {}).get("status") or ""
        )
        if state_machine is not None:
            state_machine.record_transition(
                CorporateActionStage.RESOLUTION,
                CorporateActionStage.REVIEW,
                candidate_key=event_key,
                approved=True,
                reason="cninfo_asymmetric_passthrough_v1",
                metadata={"review_status": review_status},
            )
        if review_status == "inserted":
            report["promoted"] += 1
        elif review_status == "updated":
            report["updated"] += 1
        else:
            report["unchanged"] += 1

    if not dry_run and report["failed"]:
        report["status"] = "partial"
    return report


async def review_cninfo_tdx_asymmetric_match_batch(
    db_ops: Any,
    *,
    items: List[Mapping[str, Any]],
    start_date: date,
    end_date: date,
    exchanges: List[str],
    dry_run: bool,
    exclude_reviewed_events: bool,
    ingestion_run_id: str,
    sample_limit: int,
    state_machine: Optional[CorporateActionStateMachine] = None,
) -> Dict[str, Any]:
    """Approve only unique persisted CNInfo/TDX special-event matches."""
    from data_sources.cninfo_resolution_governance import (
        CNINFO_TDX_ASYMMETRIC_NEARBY_CALENDAR_DAYS,
        CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
        classify_cninfo_tdx_asymmetric_match,
    )

    event_keys = sorted({
        str(item.get("source_event_key") or "").strip()
        for item in items
        if str(item.get("source_event_key") or "").strip()
    })
    report: Dict[str, Any] = {
        "status": "dry_run" if dry_run else "success",
        "policy_version": CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
        "approval_classification": "approved_asymmetric",
        "network_access": False,
        "llm_invocations": 0,
        "scanned": len(event_keys),
        "special_events": 0,
        "eligible": 0,
        "promoted": 0,
        "updated": 0,
        "unchanged": 0,
        "skipped": 0,
        "blocked": 0,
        "failed": 0,
        "mismatch_reason_counts": {},
        "matches": [],
        "mismatches": [],
        "errors": [],
    }
    if not event_keys:
        return report

    placeholders = ", ".join(
        f":tdx_asymmetric_event_{index}"
        for index in range(len(event_keys))
    )
    params = {
        f"tdx_asymmetric_event_{index}": value
        for index, value in enumerate(event_keys)
    }
    observation_rows = await db_ops.execute_read_query(
        f"""
        SELECT observation.instrument_id, observation.source_profile,
               observation.source_event_key, observation.action_type,
               observation.announcement_date, observation.record_date,
               observation.ex_date, observation.pay_date,
               observation.share_arrival_date,
               observation.cash_dividend_per_share,
               observation.bonus_shares_per_share,
               observation.capitalization_shares_per_share,
               observation.rights_shares_per_share,
               observation.rights_price, observation.currency,
               observation.description, observation.raw_payload_json,
               (
                   SELECT analysis.id
                   FROM corporate_action_llm_analyses AS analysis
                   WHERE analysis.instrument_id = observation.instrument_id
                     AND analysis.source_event_key =
                         observation.source_event_key
                   ORDER BY analysis.updated_at DESC, analysis.id DESC
                   LIMIT 1
               ) AS latest_analysis_id
        FROM corporate_action_observations AS observation
        WHERE observation.source = 'cninfo'
          AND observation.is_current = 1
          AND observation.source_event_key IN ({placeholders})
        """,
        params,
    )
    observations: List[Dict[str, Any]] = []
    for raw_row in observation_rows:
        row = dict(raw_row)
        raw_payload = row.pop("raw_payload_json", None)
        if isinstance(raw_payload, str):
            try:
                raw_payload = json.loads(raw_payload or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                raw_payload = {}
        raw_payload = (
            raw_payload if isinstance(raw_payload, Mapping) else {}
        )
        row["source_event_category"] = str(
            raw_payload.get("分红类型") or ""
        ).strip()
        observations.append(row)
    observation_by_event = {
        str(row.get("source_event_key") or ""): row
        for row in observations
    }
    special_observations = [
        row for row in observations
        if row.get("source_event_category") in {
            "重整转增", "股改分红", "承诺补偿",
        }
    ]
    report["special_events"] = len(special_observations)
    logger.info(
        "[asymmetric_batch_review] CNInfo/TDX asymmetric review loaded observations: "
        "events=%s current_observations=%s special_events=%s",
        len(event_keys),
        len(observations),
        len(special_observations),
    )

    reviewed_rows = await db_ops.execute_read_query(
        f"""
        SELECT source_event_key
        FROM corporate_action_resolution_reviews
        WHERE source_event_key IN ({placeholders})
        """,
        params,
    )
    reviewed_events = {
        str(row.get("source_event_key") or "")
        for row in reviewed_rows
        if str(row.get("source_event_key") or "")
    }

    instrument_ids = sorted({
        str(row.get("instrument_id") or "").strip()
        for row in special_observations
        if str(row.get("instrument_id") or "").strip()
    })
    tdx_rows: List[Dict[str, Any]] = []
    for offset in range(0, len(instrument_ids), 400):
        chunk = instrument_ids[offset: offset + 400]
        instrument_placeholders = ", ".join(
            f":tdx_asymmetric_instrument_{index}"
            for index in range(len(chunk))
        )
        tdx_params = {
            f"tdx_asymmetric_instrument_{index}": value
            for index, value in enumerate(chunk)
        }
        tdx_params.update({
            "tdx_asymmetric_start": (
                start_date
                - timedelta(
                    days=CNINFO_TDX_ASYMMETRIC_NEARBY_CALENDAR_DAYS
                )
            ).isoformat(),
            "tdx_asymmetric_end": (
                end_date
                + timedelta(
                    days=CNINFO_TDX_ASYMMETRIC_NEARBY_CALENDAR_DAYS
                )
            ).isoformat(),
        })
        tdx_rows.extend(await db_ops.execute_read_query(
            f"""
            SELECT id, instrument_id, ex_date, factor,
                   validation_result, fenhong, songzhuangu,
                   peigu, peigujia
            FROM adjustment_factors_tdx
            WHERE instrument_id IN ({instrument_placeholders})
              AND date(ex_date) BETWEEN :tdx_asymmetric_start
                                    AND :tdx_asymmetric_end
            ORDER BY instrument_id, ex_date, id
            """,
            tdx_params,
        ))
    tdx_by_instrument: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in tdx_rows:
        tdx_by_instrument[
            str(row.get("instrument_id") or "")
        ].append(dict(row))
    logger.info(
        "[asymmetric_batch_review] CNInfo/TDX asymmetric review loaded TDX rows: "
        "instruments=%s rows=%s",
        len(instrument_ids),
        len(tdx_rows),
    )

    sessions_by_exchange: Dict[str, List[date]] = {}
    for exchange in sorted({
        value for value in exchanges if value in {"SSE", "SZSE"}
    }):
        calendar_rows = await db_ops.get_trading_calendar_records(
            exchange,
            start_date - timedelta(days=14),
            end_date + timedelta(days=14),
        )
        sessions_by_exchange[exchange] = sorted({
            parsed
            for row in calendar_rows
            if row.get("is_trading_day")
            if (parsed := date_from_any(row.get("date"))) is not None
        })
    logger.info(
        "[asymmetric_batch_review] CNInfo/TDX asymmetric review loaded calendars: %s",
        {
            exchange: len(sessions)
            for exchange, sessions in sessions_by_exchange.items()
        },
    )

    classifications: List[Dict[str, Any]] = []
    for event_key in event_keys:
        observation = observation_by_event.get(event_key)
        if observation is None:
            classifications.append({
                "source_event_key": event_key,
                "classification": {
                    "eligible": False,
                    "reason": "current_cninfo_observation_missing",
                },
            })
            continue
        if observation.get("source_event_category") not in {
            "重整转增", "股改分红", "承诺补偿",
        }:
            continue
        if exclude_reviewed_events and event_key in reviewed_events:
            report["skipped"] += 1
            continue
        instrument_id = str(observation.get("instrument_id") or "")
        exchange = (
            "SSE" if instrument_id.endswith(".SH")
            else "SZSE" if instrument_id.endswith(".SZ")
            else ""
        )
        classification = classify_cninfo_tdx_asymmetric_match(
            observation=observation,
            tdx_events=tdx_by_instrument.get(instrument_id, []),
            trading_sessions=sessions_by_exchange.get(exchange, []),
        )
        classifications.append({
            "source_event_key": event_key,
            "observation": observation,
            "classification": classification,
        })
    logger.info(
        "[asymmetric_batch_review] CNInfo/TDX asymmetric review classified events: "
        "classifications=%s skipped=%s",
        len(classifications),
        report["skipped"],
    )

    selected_id_counts = Counter(
        (
            str(item["observation"].get("instrument_id") or ""),
            str(
                item["classification"].get("selected_tdx_event", {}).get(
                    "tdx_id"
                )
                or ""
            ),
        )
        for item in classifications
        if item["classification"].get("eligible")
    )
    for item in classifications:
        classification = item["classification"]
        observation = item.get("observation") or {}
        event_key = item["source_event_key"]
        if classification.get("eligible"):
            selected_tdx = classification.get("selected_tdx_event") or {}
            selected_identity = (
                str(observation.get("instrument_id") or ""),
                str(selected_tdx.get("tdx_id") or ""),
            )
            if selected_id_counts[selected_identity] > 1:
                classification = {
                    **classification,
                    "eligible": False,
                    "reason": "tdx_event_matches_multiple_cninfo_events",
                }
                item["classification"] = classification

        if not classification.get("eligible"):
            reason = str(
                classification.get("reason")
                or "tdx_asymmetric_match_failed"
            )
            report["blocked"] += 1
            counts = report["mismatch_reason_counts"]
            counts[reason] = int(counts.get(reason, 0)) + 1
            report["mismatches"].append({
                "source_event_key": event_key,
                "instrument_id": observation.get("instrument_id"),
                "source_event_category": observation.get(
                    "source_event_category"
                ),
                "reason": reason,
                "comparison": classification,
            })
            continue

        report["eligible"] += 1
        match_payload = {
            "source_event_key": event_key,
            "instrument_id": observation.get("instrument_id"),
            "source_event_category": observation.get(
                "source_event_category"
            ),
            "effective_date": classification.get("effective_date"),
            "date_basis": classification.get("date_basis"),
            "selected_tdx_event": classification.get(
                "selected_tdx_event"
            ),
        }
        report["matches"].append(match_payload)
        if dry_run:
            continue

        analysis_id = int(observation.get("latest_analysis_id") or 0)
        if analysis_id <= 0:
            report["failed"] += 1
            report["errors"].append({
                "source_event_key": event_key,
                "error": "persisted_llm_analysis_missing",
            })
            continue
        selected_tdx = classification["selected_tdx_event"]
        tdx_id = str(selected_tdx.get("tdx_id") or "")
        evidence_key = f"tdx_xdxr:{tdx_id}"
        economic_fields = (
            "cash_dividend_per_share",
            "bonus_shares_per_share",
            "capitalization_shares_per_share",
            "rights_shares_per_share",
            "rights_price",
        )
        normalized_terms = {
            field_name: observation.get(field_name)
            for field_name in economic_fields
        }
        resolved_fields = [
            field_name for field_name in economic_fields
            if observation.get(field_name) is not None
        ]
        cninfo_lineage = {
            "announcement_date": date_text(
                observation.get("announcement_date")
            ),
            "record_date": date_text(
                observation.get("record_date")
            ),
            "ex_date": date_text(observation.get("ex_date")),
            "pay_date": date_text(observation.get("pay_date")),
            "share_arrival_date": date_text(
                observation.get("share_arrival_date")
            ),
            "description": observation.get("description"),
            "terms": normalized_terms,
        }
        review_payload = {
            "approval_classification": "approved_asymmetric",
            "resolution_policy": CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
            "source_event_category": observation.get(
                "source_event_category"
            ),
            "cninfo_observation": cninfo_lineage,
            "tdx_match": selected_tdx,
            "field_tolerance": classification.get("field_tolerance"),
            "max_session_shift": classification.get("max_session_shift"),
            "network_access": False,
            "llm_invocations": 0,
        }
        review_key = hashlib.sha256(json.dumps({
            "policy": CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
            "instrument_id": observation.get("instrument_id"),
            "source_event_key": event_key,
            "analysis_id": analysis_id,
            "tdx_id": tdx_id,
            "effective_date": classification.get("effective_date"),
        }, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        if state_machine is not None:
            state_machine.validate_transition(
                CorporateActionStage.RESOLUTION,
                CorporateActionStage.REVIEW,
                candidate_key=event_key,
                approved=True,
                reason=CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
            )
        try:
            bundle = await db_ops.save_corporate_action_review_bundle(
                review_row={
                    "review_key": review_key,
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "analysis_id": analysis_id,
                    "evidence_key": evidence_key,
                    "decision": "resolved",
                    "effective_date": classification["effective_date"],
                    "date_basis": classification["date_basis"],
                    "reviewer": "cninfo_tdx_asymmetric_governance",
                    "notes": (
                        "CNInfo特殊事项与TDX XDXR逐字段及日期窗口一致，"
                        "标记approved_asymmetric。"
                    ),
                    "review_payload": review_payload,
                },
                terms_row={
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "analysis_id": analysis_id,
                    **normalized_terms,
                    "currency": observation.get("currency"),
                    "resolved_fields": resolved_fields,
                    "evidence": {
                        "approval_classification": "approved_asymmetric",
                        "resolution_policy": (
                            CNINFO_TDX_ASYMMETRIC_POLICY_VERSION
                        ),
                        "source": "cninfo_observation",
                        "factor_effect": "normal",
                        "tdx_match": selected_tdx,
                    },
                    "is_active": True,
                },
                evidence_row={
                    "instrument_id": observation["instrument_id"],
                    "source_event_key": event_key,
                    "observation_source": "cninfo",
                    "source_profile": observation["source_profile"],
                    "evidence_source": "cninfo_tdx_xdxr_review",
                    "evidence_key": evidence_key,
                    "resolution_status": "resolved",
                    "effective_date": classification["effective_date"],
                    "date_basis": classification["date_basis"],
                    "confidence": 1.0,
                    "raw_payload": review_payload,
                },
                ingestion_run_id=ingestion_run_id,
                reject_if_prior_event_review=bool(
                    exclude_reviewed_events
                ),
            )
        except Exception as exc:
            report["failed"] += 1
            report["errors"].append({
                "source_event_key": event_key,
                "error": str(exc),
            })
            continue
        review_status = str(
            (bundle.get("review") or {}).get("status") or ""
        )
        if state_machine is not None:
            state_machine.record_transition(
                CorporateActionStage.RESOLUTION,
                CorporateActionStage.REVIEW,
                candidate_key=event_key,
                approved=True,
                reason=CNINFO_TDX_ASYMMETRIC_POLICY_VERSION,
                metadata={"review_status": review_status},
            )
        if review_status == "inserted":
            report["promoted"] += 1
        elif review_status == "updated":
            report["updated"] += 1
        else:
            report["unchanged"] += 1

    if report["failed"]:
        report["status"] = "partial"
    bounded_limit = max(0, int(sample_limit))
    report["match_samples"] = report["matches"][:bounded_limit]
    report["mismatch_samples"] = report["mismatches"][:bounded_limit]
    return report


_review_cninfo_asymmetric_passthrough_batch = (
    review_cninfo_asymmetric_passthrough_batch
)
_review_cninfo_tdx_asymmetric_match_batch = (
    review_cninfo_tdx_asymmetric_match_batch
)
