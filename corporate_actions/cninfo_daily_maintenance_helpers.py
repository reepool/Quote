"""Cohesive helpers for CNInfo-primary daily corporate-action maintenance.

Extracted from ``data_manager.py`` ``maintain_a_share_cninfo_primary_factors``
(L23024-24897) so the orchestrator and helper modules each stay well under 1,150 lines.
"""

from __future__ import annotations

import inspect
import logging
import time
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from corporate_actions.policies import date_from_any

logger = logging.getLogger(
    "quote_system.corporate_actions.cninfo_daily_maintenance_helpers"
)

_RECONCILIATION_LIST_KEYS = {
    "exact_matches": "exact_matches",
    "rounded_matches": "rounded_matches",
    "shifted_matches": "shifted_matches",
    "accepted_authoritative_overrides": "accepted_authoritative_overrides",
    "suppressed_reference_events": "suppressed_reference_events",
    "conflicts": "conflicts",
    "cninfo_only": "cninfo_only",
    "tdx_only": "tdx_only",
}


def phase_pending_instrument_ids(
    phase_result: Mapping[str, Any],
    phase_instrument_ids: Set[str],
) -> Set[str]:
    """Collect instruments still pending factor derivation in one rebuild phase."""
    if phase_result.get("status") == "failed":
        return set(phase_instrument_ids)
    phase_pending_ids: Set[str] = set()
    for path_name in ("cninfo_path", "tdx_path"):
        path = phase_result.get(path_name) or {}
        complete_ids = path.get("pending_instrument_ids")
        if complete_ids is not None:
            phase_pending_ids.update(
                str(item).strip()
                for item in complete_ids
                if str(item).strip()
            )
            continue
        phase_pending_ids.update(
            str(item.get("instrument_id") or "").strip()
            for item in path.get("pending", [])
            if item.get("instrument_id")
        )
    return phase_pending_ids


def readiness_phase_summary(
    phase_result: Optional[Mapping[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Summarize one factor rebuild phase for the maintenance report."""
    if phase_result is None:
        return None
    return {
        "status": phase_result.get("status"),
        "cninfo_pending_factor_events": int(
            (phase_result.get("cninfo_path") or {}).get("pending_count", 0) or 0
        ),
        "tdx_pending_factor_events": int(
            (phase_result.get("tdx_path") or {}).get("pending_count", 0) or 0
        ),
        "reconciliation": phase_result.get("reconciliation") or {},
        "overall_completeness": phase_result.get("overall_completeness") or {},
        "source_completeness": phase_result.get("source_completeness") or {},
    }


def remaining_count(
    section: Mapping[str, Any],
    *,
    count_key: str,
    instrument_ids_key: str,
    phase_scope: Set[str],
    superseded_ids: Set[str],
    count_is_instrument_count: bool = False,
) -> int:
    """Compute remaining count after removing instruments superseded by promotion."""
    count = int(section.get(count_key, 0) or 0)
    if count <= 0 or not superseded_ids:
        return count
    if phase_scope and phase_scope <= superseded_ids:
        return 0
    item_ids = {
        str(item).strip()
        for item in (section.get(instrument_ids_key) or [])
        if str(item).strip()
    }
    if count_is_instrument_count and instrument_ids_key in section:
        return max(0, count - len(item_ids & superseded_ids))
    if item_ids and item_ids <= superseded_ids:
        return 0
    return count


def remaining_pending_count(
    phase_result: Mapping[str, Any],
    path_name: str,
    phase_scope: Set[str],
    superseded_ids: Set[str],
) -> int:
    """Compute remaining pending event count for a source path."""
    path = phase_result.get(path_name) or {}
    count = remaining_count(
        path,
        count_key="pending_count",
        instrument_ids_key="pending_instrument_ids",
        phase_scope=phase_scope,
        superseded_ids=superseded_ids,
    )
    pending_rows = path.get("pending") or []
    original_count = int(path.get("pending_count", 0) or 0)
    if (
        superseded_ids
        and original_count == len(pending_rows)
        and original_count > 0
    ):
        return sum(
            1
            for item in pending_rows
            if str(item.get("instrument_id") or "").strip() not in superseded_ids
        )
    return count


def remaining_source_section(
    phase_result: Mapping[str, Any],
    source_name: str,
    phase_scope: Set[str],
    superseded_ids: Set[str],
) -> Dict[str, Any]:
    """Compute remaining source completeness section after promotion supersedes."""
    section = (
        (phase_result.get("source_completeness") or {}).get(source_name) or {}
    )
    incomplete_count = remaining_count(
        section,
        count_key="incomplete_instruments",
        instrument_ids_key="all_instrument_ids",
        phase_scope=phase_scope,
        superseded_ids=superseded_ids,
        count_is_instrument_count=True,
    )
    instrument_ids = sorted({
        str(item).strip()
        for item in (
            section.get("all_instrument_ids")
            or section.get("instrument_ids")
            or []
        )
        if str(item).strip() and str(item).strip() not in superseded_ids
    })[:100]
    raw_status = str(section.get("status") or "partial")
    if phase_scope and phase_scope <= superseded_ids:
        status = "success"
    elif incomplete_count > 0:
        status = "partial"
    elif "all_instrument_ids" in section:
        status = "success"
    elif raw_status in {"partial", "failed"}:
        status = "partial"
    else:
        status = "success"
    return {
        "status": status,
        "incomplete_instruments": incomplete_count,
        "instrument_ids": instrument_ids,
    }


def remaining_reconciliation_totals(
    phase_result: Mapping[str, Any],
    phase_scope: Set[str],
    superseded_ids: Set[str],
) -> Dict[str, int]:
    """Compute reconciliation category counts excluding superseded instruments."""
    reconciliation = phase_result.get("reconciliation") or {}
    totals = reconciliation.get("totals") or {}
    remaining: Dict[str, int] = {}
    for total_key, list_key in _RECONCILIATION_LIST_KEYS.items():
        rows = reconciliation.get(list_key)
        if rows is not None:
            remaining[total_key] = sum(
                1
                for item in rows
                if str(item.get("instrument_id") or "").strip()
                not in superseded_ids
            )
        elif phase_scope and phase_scope <= superseded_ids:
            remaining[total_key] = 0
        else:
            remaining[total_key] = int(totals.get(total_key, 0) or 0)
    return remaining


def remaining_overall_count(
    phase_result: Mapping[str, Any],
    phase_scope: Set[str],
    superseded_ids: Set[str],
) -> int:
    """Compute remaining overall incomplete instrument count."""
    return remaining_count(
        phase_result.get("overall_completeness") or {},
        count_key="overall_incomplete_instruments",
        instrument_ids_key="all_instrument_ids",
        phase_scope=phase_scope,
        superseded_ids=superseded_ids,
        count_is_instrument_count=True,
    )


def aggregate_maintenance_readiness(
    *,
    initial_rebuild_result: Mapping[str, Any],
    promotion_rebuild_result: Optional[Mapping[str, Any]],
    affected_ids: List[str],
    promoted_instrument_ids: Set[str],
) -> Dict[str, Any]:
    """Merge initial and post-promotion rebuild readiness into one summary."""
    initial_scope = set(affected_ids)
    promotion_scope = set(promoted_instrument_ids)
    initial_superseded_ids = initial_scope & promotion_scope
    cninfo_pending_factor_events = remaining_pending_count(
        initial_rebuild_result,
        "cninfo_path",
        initial_scope,
        initial_superseded_ids,
    )
    tdx_pending_factor_events = remaining_pending_count(
        initial_rebuild_result,
        "tdx_path",
        initial_scope,
        initial_superseded_ids,
    )
    initial_cninfo_readiness = remaining_source_section(
        initial_rebuild_result,
        "cninfo",
        initial_scope,
        initial_superseded_ids,
    )
    initial_tdx_readiness = remaining_source_section(
        initial_rebuild_result,
        "tdx_reference",
        initial_scope,
        initial_superseded_ids,
    )
    reconciliation_totals = remaining_reconciliation_totals(
        initial_rebuild_result,
        initial_scope,
        initial_superseded_ids,
    )
    overall_incomplete_instruments = remaining_overall_count(
        initial_rebuild_result,
        initial_scope,
        initial_superseded_ids,
    )

    cninfo_readiness = initial_cninfo_readiness
    tdx_readiness = initial_tdx_readiness
    if promotion_rebuild_result is not None:
        cninfo_pending_factor_events += remaining_pending_count(
            promotion_rebuild_result,
            "cninfo_path",
            promotion_scope,
            set(),
        )
        tdx_pending_factor_events += remaining_pending_count(
            promotion_rebuild_result,
            "tdx_path",
            promotion_scope,
            set(),
        )
        promotion_cninfo_readiness = remaining_source_section(
            promotion_rebuild_result,
            "cninfo",
            promotion_scope,
            set(),
        )
        promotion_tdx_readiness = remaining_source_section(
            promotion_rebuild_result,
            "tdx_reference",
            promotion_scope,
            set(),
        )
        cninfo_readiness = {
            "status": (
                "partial"
                if {
                    initial_cninfo_readiness["status"],
                    promotion_cninfo_readiness["status"],
                } & {"partial", "failed"}
                else "success"
            ),
            "incomplete_instruments": (
                initial_cninfo_readiness["incomplete_instruments"]
                + promotion_cninfo_readiness["incomplete_instruments"]
            ),
            "instrument_ids": sorted({
                *initial_cninfo_readiness["instrument_ids"],
                *promotion_cninfo_readiness["instrument_ids"],
            }),
        }
        tdx_readiness = {
            "status": (
                "partial"
                if {
                    initial_tdx_readiness["status"],
                    promotion_tdx_readiness["status"],
                } & {"partial", "failed"}
                else "success"
            ),
            "incomplete_instruments": (
                initial_tdx_readiness["incomplete_instruments"]
                + promotion_tdx_readiness["incomplete_instruments"]
            ),
            "instrument_ids": sorted({
                *initial_tdx_readiness["instrument_ids"],
                *promotion_tdx_readiness["instrument_ids"],
            }),
        }
        promotion_reconciliation_totals = remaining_reconciliation_totals(
            promotion_rebuild_result,
            promotion_scope,
            set(),
        )
        reconciliation_totals = {
            key: reconciliation_totals.get(key, 0)
            + promotion_reconciliation_totals.get(key, 0)
            for key in {
                *reconciliation_totals,
                *promotion_reconciliation_totals,
            }
        }
        overall_incomplete_instruments += remaining_overall_count(
            promotion_rebuild_result,
            promotion_scope,
            set(),
        )

    matched_event_count = sum(
        reconciliation_totals.get(key, 0)
        for key in (
            "exact_matches",
            "rounded_matches",
            "shifted_matches",
            "accepted_authoritative_overrides",
            "conflicts",
        )
    )
    reconciliation_totals["cninfo_events"] = (
        matched_event_count + reconciliation_totals.get("cninfo_only", 0)
    )
    reconciliation_totals["tdx_events"] = (
        matched_event_count
        + reconciliation_totals.get("tdx_only", 0)
        + reconciliation_totals.get("suppressed_reference_events", 0)
    )
    reconciliation_status = (
        "partial"
        if any(
            reconciliation_totals.get(key, 0)
            for key in ("conflicts", "cninfo_only", "tdx_only")
        )
        else "success"
    )
    reconciliation_readiness = {
        "status": reconciliation_status,
        "incomplete_instruments": len({
            str(item.get("instrument_id") or "").strip()
            for phase_result, excluded_ids in (
                (initial_rebuild_result, initial_superseded_ids),
                (promotion_rebuild_result or {}, set()),
            )
            for list_key in ("conflicts", "cninfo_only", "tdx_only")
            for item in (
                (phase_result.get("reconciliation") or {}).get(list_key) or []
            )
            if str(item.get("instrument_id") or "").strip()
            and str(item.get("instrument_id") or "").strip() not in excluded_ids
        }),
        "totals": reconciliation_totals,
    }
    overall_completeness = {
        "status": (
            "partial"
            if overall_incomplete_instruments > 0
            or reconciliation_status == "partial"
            or cninfo_readiness["status"] == "partial"
            or tdx_readiness["status"] == "partial"
            else "success"
        ),
        "overall_incomplete_instruments": overall_incomplete_instruments,
    }
    reconciliation = {
        "status": reconciliation_status,
        "totals": reconciliation_totals,
    }
    pending_factor_events = (
        cninfo_pending_factor_events + tdx_pending_factor_events
    )
    data_readiness_status = (
        "not_evaluated"
        if (
            initial_rebuild_result.get("status") == "skipped"
            and promotion_rebuild_result is None
        )
        else str(cninfo_readiness.get("status") or "partial")
    )
    return {
        "cninfo_pending_factor_events": cninfo_pending_factor_events,
        "tdx_pending_factor_events": tdx_pending_factor_events,
        "cninfo_readiness": cninfo_readiness,
        "tdx_readiness": tdx_readiness,
        "reconciliation_status": reconciliation_status,
        "reconciliation_readiness": reconciliation_readiness,
        "reconciliation": reconciliation,
        "reconciliation_totals": reconciliation_totals,
        "overall_completeness": overall_completeness,
        "pending_factor_events": pending_factor_events,
        "data_readiness_status": data_readiness_status,
    }


def collect_unresolved_asymmetric_blocked_ids(
    anomaly_governance: Mapping[str, Any],
    *,
    scope_id_set: Set[str],
    factor_end_date: date,
) -> Set[str]:
    """Identify instruments blocked by unresolved asymmetric events."""
    promoted_source_event_keys = {
        str(item).strip()
        for item in (anomaly_governance.get("promoted_source_event_keys") or [])
        if str(item).strip()
    }
    llm_auto_promotion = (
        (anomaly_governance.get("llm") or {}).get("auto_promotion") or {}
    )
    promoted_source_event_keys.update(
        str(item).strip()
        for item in (llm_auto_promotion.get("promoted_source_event_keys") or [])
        if str(item).strip()
    )
    promoted_source_event_keys.update(
        str(item.get("source_event_key") or "").strip()
        for item in (llm_auto_promotion.get("samples") or [])
        if isinstance(item, Mapping)
        and str(item.get("status") or "") == "promoted"
        and str(item.get("source_event_key") or "").strip()
    )
    blocked_ids: Set[str] = set()
    for item in (
        (anomaly_governance.get("llm") or {}).get("unresolved_asymmetric_events")
        or ()
    ):
        if not isinstance(item, Mapping):
            continue
        inst_id = str(item.get("instrument_id") or "").strip()
        event_key = str(item.get("source_event_key") or "").strip()
        if inst_id not in scope_id_set:
            continue
        if event_key and event_key in promoted_source_event_keys:
            continue
        eff_date = date_from_any(item.get("effective_date"))
        if eff_date is None or eff_date <= factor_end_date:
            blocked_ids.add(inst_id)
    return blocked_ids


async def run_canonical_incremental_maintenance(
    service: Any,
    *,
    maintain_promoted_canonical: bool,
    factor_activation: Dict[str, Any],
    active_canonical_version: str,
    canonical_activation_valid: bool,
    canonical_status_check_available: bool,
    canonical_missing_coverage_ids: List[str],
    factor_rebuild_scope_ids: List[str],
    cninfo_active_ids: List[str],
    active_ids_by_exchange: Dict[str, List[str]],
    cninfo_supported_exchanges: Any,
    factor_end_date: Optional[date],
    initial_rebuild_result: Mapping[str, Any],
    anomaly_governance: Mapping[str, Any],
    stage_durations: Dict[str, float],
) -> Tuple[Dict[str, Any], Set[str]]:
    """Run targeted canonical staging rebuild, gate isolation, and merge."""
    canonical_maintenance: Dict[str, Any] = {
        "enabled": bool(maintain_promoted_canonical),
        "activation": factor_activation,
        "active_series_version": active_canonical_version or None,
        "activation_valid": canonical_activation_valid,
        "activation_check_available": canonical_status_check_available,
        "status": "inactive",
        "scope_instrument_count": 0,
        "missing_coverage_count": len(canonical_missing_coverage_ids),
        "staging_series_version": None,
        "incremental_merge_eligible": False,
        "merge": None,
        "errors": [],
        "blocker_reason": None,
        "workflow_deferred": False,
        "actionable_retry_instrument_ids": [],
        "actionable_retry_count": 0,
    }
    canonical_retry_ids: Set[str] = set()
    if (
        active_canonical_version
        and canonical_status_check_available
        and not canonical_activation_valid
    ):
        canonical_maintenance.update({
            "status": "failed",
            "errors": [
                "runtime activation points to a canonical version that "
                "is not promoted and eligible"
            ],
        })
    elif canonical_activation_valid:
        canonical_scope_ids = sorted(
            (set(factor_rebuild_scope_ids) | set(canonical_missing_coverage_ids))
            & set(cninfo_active_ids)
        )
        canonical_maintenance["scope_instrument_count"] = len(canonical_scope_ids)
        canonical_maintenance["scope_instrument_ids"] = canonical_scope_ids[:100]
        predecessor_readiness = await service._canonical_predecessor_readiness(
            factor_end_date,
            exchanges=sorted({
                exchange
                for exchange, instrument_ids in active_ids_by_exchange.items()
                if set(instrument_ids) & set(canonical_scope_ids)
                and exchange in cninfo_supported_exchanges
            }),
            instrument_ids=canonical_scope_ids,
            source_completeness=(
                initial_rebuild_result.get("source_completeness") or {}
            ),
        )
        canonical_maintenance["predecessor"] = predecessor_readiness
        if canonical_scope_ids and factor_end_date is None:
            canonical_maintenance.update({
                "status": "partial",
                "blocker_reason": "factor_cutoff_unavailable",
                "workflow_deferred": True,
                "errors": [
                    "factor cutoff is unavailable for canonical "
                    "incremental maintenance"
                ],
            })
        elif canonical_scope_ids and not predecessor_readiness.get("eligible"):
            canonical_maintenance.update({
                "status": "partial",
                "blocker_reason": str(predecessor_readiness.get("reason")),
                "workflow_deferred": True,
                "errors": [
                    "promoted canonical merge deferred: "
                    + str(predecessor_readiness.get("reason"))
                ],
            })
        elif canonical_scope_ids:
            canonical_started_at = time.monotonic()
            try:
                canonical_rebuild = (
                    await service.rebuild_cninfo_primary_adjustment_factors(
                        start_date=date(1990, 12, 19),
                        end_date=factor_end_date,
                        exchanges=["SSE", "SZSE"],
                        instrument_ids=canonical_scope_ids,
                        dry_run=False,
                        build_canonical=True,
                        series_version=active_canonical_version,
                        source_selection_mode="three_source",
                    )
                )
                canonical_candidate = canonical_rebuild.get("candidate") or {}
                staging_version = str(
                    canonical_candidate.get("staging_series_version") or ""
                ).strip()
                merge_eligible = bool(
                    canonical_candidate.get("incremental_merge_eligible")
                )
                canonical_maintenance.update({
                    "status": canonical_rebuild.get("status"),
                    "staging_series_version": staging_version or None,
                    "incremental_merge_eligible": merge_eligible,
                    "candidate": {
                        "row_count": canonical_candidate.get("row_count", 0),
                        "blocked_segment_count": canonical_candidate.get(
                            "blocked_segment_count", 0
                        ),
                        "low_confidence_segment_count": canonical_candidate.get(
                            "low_confidence_segment_count", 0
                        ),
                        "blocked_instrument_ids": sorted({
                            str(item).strip()
                            for item in (
                                canonical_candidate.get("blocked_instrument_ids")
                                or []
                            )
                            if str(item).strip()
                        })[:100],
                    },
                })
                scope_id_set = set(canonical_scope_ids)
                unresolved_asymmetric_blocked_ids = (
                    collect_unresolved_asymmetric_blocked_ids(
                        anomaly_governance,
                        scope_id_set=scope_id_set,
                        factor_end_date=factor_end_date,
                    )
                )
                if (
                    not merge_eligible
                    or not staging_version
                    or unresolved_asymmetric_blocked_ids
                ):
                    blocked_scope_ids = {
                        str(item).strip()
                        for item in (
                            canonical_candidate.get("blocked_instrument_ids")
                            or []
                        )
                        if str(item).strip() in scope_id_set
                    }
                    blocked_scope_ids.update(
                        str(item).strip()
                        for item in (
                            canonical_rebuild.get("cninfo_path") or {}
                        ).get("pending_instrument_ids", [])
                        if str(item).strip() in scope_id_set
                    )
                    blocked_scope_ids.update(unresolved_asymmetric_blocked_ids)
                    blocking_gates = (
                        canonical_candidate.get("blocking_quality_gates") or {}
                    )
                    candidate_write_ok = (
                        blocking_gates.get("candidate_write_success") is not False
                    )
                    mergeable_scope_ids = sorted(scope_id_set - blocked_scope_ids)
                    isolated_merged = False
                    if (
                        blocked_scope_ids
                        and mergeable_scope_ids
                        and candidate_write_ok
                    ):
                        isolated_rebuild = (
                            await service.rebuild_cninfo_primary_adjustment_factors(
                                start_date=date(1990, 12, 19),
                                end_date=factor_end_date,
                                exchanges=["SSE", "SZSE"],
                                instrument_ids=mergeable_scope_ids,
                                dry_run=False,
                                build_canonical=True,
                                series_version=active_canonical_version,
                                source_selection_mode="three_source",
                            )
                        )
                        isolated_candidate = (
                            isolated_rebuild.get("candidate") or {}
                        )
                        isolated_staging_version = str(
                            isolated_candidate.get("staging_series_version") or ""
                        ).strip()
                        isolated_merge_eligible = bool(
                            isolated_candidate.get("incremental_merge_eligible")
                        )
                        if isolated_merge_eligible and isolated_staging_version:
                            merge_result = (
                                await service._merge_promoted_canonical_target(
                                    active_canonical_version=active_canonical_version,
                                    staging_version=isolated_staging_version,
                                    canonical_scope_ids=mergeable_scope_ids,
                                )
                            )
                            for instrument_id in mergeable_scope_ids:
                                service.invalidate_factor_cache(instrument_id)
                            canonical_retry_ids.update(blocked_scope_ids)
                            canonical_maintenance.update({
                                "status": "partial",
                                "staging_series_version": isolated_staging_version,
                                "incremental_merge_eligible": True,
                                "merge": merge_result,
                                "blocker_reason": None,
                                "merged_instrument_count": len(
                                    mergeable_scope_ids
                                ),
                                "isolated_blocked_instrument_count": len(
                                    blocked_scope_ids
                                ),
                                "isolated_blocked_instrument_ids": sorted(
                                    blocked_scope_ids
                                )[:100],
                                "candidate": {
                                    **(canonical_maintenance.get("candidate") or {}),
                                    "row_count": isolated_candidate.get(
                                        "row_count", 0
                                    ),
                                    "low_confidence_segment_count": isolated_candidate.get(
                                        "low_confidence_segment_count",
                                        0,
                                    ),
                                },
                            })
                            canonical_maintenance["errors"].append(
                                "isolated blocked instruments deferred from "
                                "canonical incremental merge: "
                                + ", ".join(sorted(blocked_scope_ids)[:20])
                            )
                            logger.warning(
                                "[CorporateActionObservationService] Daily canonical "
                                "incremental merge isolated %d blocked instrument(s) "
                                "and merged %d clean instrument(s): %s",
                                len(blocked_scope_ids),
                                len(mergeable_scope_ids),
                                sorted(blocked_scope_ids)[:20],
                            )
                            isolated_merged = True
                    if not isolated_merged:
                        canonical_retry_ids.update(canonical_scope_ids)
                        canonical_maintenance["status"] = "partial"
                        canonical_maintenance["blocker_reason"] = (
                            "canonical_candidate_gate_failed"
                        )
                        canonical_maintenance["errors"].append(
                            "targeted canonical candidate did not pass "
                            "incremental merge gates"
                        )
                else:
                    merge_result = await service._merge_promoted_canonical_target(
                        active_canonical_version=active_canonical_version,
                        staging_version=staging_version,
                        canonical_scope_ids=canonical_scope_ids,
                    )
                    canonical_maintenance.update({
                        "status": "success",
                        "merge": merge_result,
                    })
                    for instrument_id in canonical_scope_ids:
                        service.invalidate_factor_cache(instrument_id)
            except Exception as exc:
                logger.exception(
                    "[CorporateActionObservationService] Daily canonical incremental "
                    "maintenance failed: %s",
                    exc,
                )
                canonical_retry_ids.update(canonical_scope_ids)
                canonical_maintenance.update({
                    "status": "failed",
                    "blocker_reason": "canonical_maintenance_failed",
                    "errors": [str(exc)],
                })
            finally:
                stage_durations["canonical_maintenance_seconds"] = (
                    time.monotonic() - canonical_started_at
                )
        else:
            canonical_maintenance["status"] = "success"
    canonical_maintenance["actionable_retry_instrument_ids"] = sorted(
        canonical_retry_ids
    )[:100]
    canonical_maintenance["actionable_retry_count"] = len(canonical_retry_ids)
    return canonical_maintenance, canonical_retry_ids


async def persist_daily_factor_retry_queue(
    db_ops: Any,
    *,
    pending_factor_ids: Set[str],
    active_ids: List[str],
    factor_retry_load_error: Optional[str],
) -> Dict[str, Any]:
    """Persist the actionable daily factor retry queue when supported."""
    factor_retry_persister = getattr(
        db_ops,
        "replace_corporate_action_daily_factor_retry_instruments",
        None,
    )
    if factor_retry_load_error is not None:
        return {
            "status": "failed",
            "reason": "factor_retry_load_failed_queue_preserved",
            "error": factor_retry_load_error,
        }
    if not callable(factor_retry_persister):
        return {"status": "not_supported"}
    try:
        persisted_factor_retry_state = factor_retry_persister(
            sorted(pending_factor_ids),
            scope_instrument_ids=active_ids,
        )
        if inspect.isawaitable(persisted_factor_retry_state):
            persisted_factor_retry_state = await persisted_factor_retry_state
        return {
            "status": "success",
            **(
                dict(persisted_factor_retry_state)
                if isinstance(persisted_factor_retry_state, Mapping)
                else {}
            ),
            "actionable_retry_count": len(pending_factor_ids),
            "actionable_retry_instrument_ids": sorted(pending_factor_ids)[:100],
        }
    except Exception as exc:
        logger.exception(
            "[CorporateActionObservationService] Corporate-action daily factor "
            "retry persistence failed: %s",
            exc,
        )
        return {
            "status": "failed",
            "error": str(exc),
            "actionable_retry_count": len(pending_factor_ids),
            "actionable_retry_instrument_ids": sorted(pending_factor_ids)[:100],
        }


__all__ = [
    "phase_pending_instrument_ids",
    "readiness_phase_summary",
    "remaining_count",
    "remaining_pending_count",
    "remaining_source_section",
    "remaining_reconciliation_totals",
    "remaining_overall_count",
    "aggregate_maintenance_readiness",
    "collect_unresolved_asymmetric_blocked_ids",
    "run_canonical_incremental_maintenance",
    "persist_daily_factor_retry_queue",
]
