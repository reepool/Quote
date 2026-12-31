"""CNInfo-primary A-share adjustment-factor rebuild orchestrator.

Migrates ``data_manager.py::rebuild_cninfo_primary_adjustment_factors``
(L18745-20670) with helper extraction into
``corporate_actions.cninfo_primary_rebuild_helpers``. Preserves 100% numeric
parity, fallback order, SQL predicates, and return payload structure.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Union

from corporate_actions.cninfo_primary_rebuild_helpers import (
    build_cninfo_rebuild_result_payload,
    compute_endpoint_and_tdx_coverage,
    extract_special_event_dates,
    has_positive_legacy_values,
    load_archive_tdx_rows,
    load_cninfo_rebuild_source_rows,
    load_cninfo_rebuild_universe,
    prepare_factor_cninfo_rows,
    resolve_archive_candidate_windows,
    validate_cninfo_rebuild_params,
)
from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import date_from_any
from corporate_actions.state_machine import CorporateActionStateMachine
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.cninfo_primary_rebuild")


async def rebuild_cninfo_primary_adjustment_factors(
    db_ops: Any,
    *,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]] = None,
    instrument_ids: Optional[List[str]] = None,
    dry_run: bool = True,
    build_canonical: bool = False,
    series_version: str = "a_share_cninfo_primary_v1",
    source_selection_mode: str = "deferred",
    field_tolerance: float = 0.0001,
    factor_relative_tolerance: float = 0.001,
    max_session_shift: int = 3,
    sample_limit: int = 20,
    cache_invalidator: Optional[Callable[[Optional[str]], None]] = None,
    state_machine: Optional[CorporateActionStateMachine] = None,
) -> Dict[str, Any]:
    """Persist independent CNInfo/TDX paths and benchmark all references."""
    from data_sources.a_share_canonical_operations import (
        qualify_composite_paths,
        summarize_canonical_decisions,
    )
    from data_sources.a_share_factor_selection import (
        build_three_source_canonical_candidate,
        normalize_baostock_sina_composite_rows,
    )
    from data_sources.a_share_factor_source_overrides import (
        load_factor_source_override_catalog,
    )
    from data_sources.adjustment_factor_governance import (
        build_factor_source_benchmark,
        compare_normalized_cumulative_paths,
    )
    from data_sources.cninfo_corporate_actions import CNINFO_SUPPORTED_EXCHANGES
    from data_sources.cninfo_factor_governance import (
        CNINFO_FACTOR_PROFILE,
        build_cninfo_primary_candidate,
        build_quote_evidence_keys,
        derive_cninfo_factor_path,
        derive_tdx_factor_path,
        evaluate_coverage_intervals,
        match_cninfo_archive_tdx_date,
        partition_tdx_rows_by_lineage,
        reconcile_cninfo_tdx_events,
    )

    params = validate_cninfo_rebuild_params(
        start_date=start_date,
        end_date=end_date,
        exchanges=exchanges,
        instrument_ids=instrument_ids,
        series_version=series_version,
        source_selection_mode=source_selection_mode,
    )
    normalized_start: date = params["normalized_start"]
    normalized_end: date = params["normalized_end"]
    normalized_exchanges: List[str] = params["normalized_exchanges"]
    requested_ids: set[str] = params["requested_ids"]
    normalized_series_version: str = params["normalized_series_version"]
    normalized_selection_mode: str = params["normalized_selection_mode"]

    reviewed_source_overrides = (
        load_factor_source_override_catalog()
        if (normalized_selection_mode == "three_source" and build_canonical)
        else {}
    )

    universe_ctx = await load_cninfo_rebuild_universe(
        db_ops,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        normalized_exchanges=normalized_exchanges,
        requested_ids=requested_ids,
        reviewed_source_overrides=reviewed_source_overrides,
        cninfo_supported_exchanges=CNINFO_SUPPORTED_EXCHANGES,
    )
    target_ids: List[str] = universe_ctx["target_ids"]
    reviewed_source_overrides = universe_ctx["reviewed_source_overrides"]
    exchange_by_instrument = universe_ctx["exchange_by_instrument"]
    listed_date_by_instrument = universe_ctx["listed_date_by_instrument"]
    inferred_delisted_date_by_instrument = universe_ctx[
        "inferred_delisted_date_by_instrument"
    ]
    delisted_date_by_instrument = universe_ctx["delisted_date_by_instrument"]
    lifecycle_bounds_by_instrument = universe_ctx[
        "lifecycle_bounds_by_instrument"
    ]
    lineage_by_instrument = universe_ctx["lineage_by_instrument"]

    source_ctx = await load_cninfo_rebuild_source_rows(
        db_ops,
        target_ids=target_ids,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        exchange_by_instrument=exchange_by_instrument,
        cninfo_supported_exchanges=CNINFO_SUPPORTED_EXCHANGES,
    )
    cninfo_rows = source_ctx["cninfo_rows"]
    tdx_rows = source_ctx["tdx_rows"]
    legacy_rows = source_ctx["legacy_rows"]
    endpoint_status_rows = source_ctx["endpoint_status_rows"]
    tdx_endpoint_status_rows = source_ctx["tdx_endpoint_status_rows"]

    source_event_keys = [
        str(row.get("source_event_key") or "")
        for row in cninfo_rows
        if row.get("source_event_key")
    ]
    resolved_date_evidence = (
        await db_ops.get_resolved_corporate_action_effective_dates(
            source_event_keys
        )
    )
    resolved_term_overlays: Dict[str, Dict[str, Any]] = {}
    terms_loader = getattr(
        db_ops, "get_corporate_action_resolved_terms", None
    )
    if callable(terms_loader):
        terms_result = terms_loader(source_event_keys)
        if inspect.isawaitable(terms_result):
            resolved_term_overlays = await terms_result

    archive_candidate_windows = resolve_archive_candidate_windows(
        cninfo_rows,
        resolved_date_evidence,
    )
    archive_tdx_rows_by_instrument = await load_archive_tdx_rows(
        db_ops,
        archive_candidate_windows,
    )
    prepared_ctx = prepare_factor_cninfo_rows(
        cninfo_rows,
        resolved_date_evidence=resolved_date_evidence,
        resolved_term_overlays=resolved_term_overlays,
        archive_tdx_rows_by_instrument=archive_tdx_rows_by_instrument,
        listed_date_by_instrument=listed_date_by_instrument,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        field_tolerance=field_tolerance,
        match_cninfo_archive_tdx_date=match_cninfo_archive_tdx_date,
    )
    factor_cninfo_rows = prepared_ctx["factor_cninfo_rows"]
    cninfo_replacement_extra_keys = prepared_ctx[
        "cninfo_replacement_extra_keys"
    ]
    cninfo_cleanup_source_event_keys = prepared_ctx[
        "cninfo_cleanup_source_event_keys"
    ]
    resolved_outside_range = prepared_ctx["resolved_outside_range"]
    deferred_future_missing_ex_date = prepared_ctx[
        "deferred_future_missing_ex_date"
    ]

    lineage_partition = partition_tdx_rows_by_lineage(
        tdx_rows,
        lineage_by_instrument,
    )
    factor_tdx_rows = lineage_partition["included_rows"]
    effective_end_dates_by_instrument = {
        instrument_id: min(normalized_end, delisted_date)
        for instrument_id, delisted_date in delisted_date_by_instrument.items()
    }
    for instrument_id, lineage in lineage_by_instrument.items():
        current_regime_ends = [
            parsed
            for regime in lineage.get("issuer_regimes") or ()
            if isinstance(regime, Mapping)
            and str(regime.get("role") or "").strip().lower() == "current"
            if (parsed := date_from_any(regime.get("end_date"))) is not None
        ]
        if not current_regime_ends:
            continue
        regime_end = min(current_regime_ends)
        effective_end_dates_by_instrument[instrument_id] = min(
            effective_end_dates_by_instrument.get(
                instrument_id,
                normalized_end,
            ),
            regime_end,
        )

    quote_keys = build_quote_evidence_keys(factor_cninfo_rows, factor_tdx_rows)
    quote_evidence = await db_ops.get_quote_evidence_for_event_dates(
        quote_keys,
        effective_end_date=normalized_end,
        effective_end_dates_by_instrument=effective_end_dates_by_instrument,
        align_to_next_observed_trade=True,
    )
    cninfo_path = derive_cninfo_factor_path(factor_cninfo_rows, quote_evidence)
    tdx_path = derive_tdx_factor_path(
        factor_tdx_rows,
        quote_evidence,
        terminal_dates_by_instrument={
            instrument_id: delisted_date
            for instrument_id, delisted_date
            in delisted_date_by_instrument.items()
            if delisted_date <= normalized_end
        },
    )

    sessions_by_exchange: Dict[str, List[date]] = {}
    for exchange in normalized_exchanges:
        calendar_rows = await db_ops.get_trading_calendar_records(
            exchange,
            normalized_start - timedelta(days=14),
            normalized_end + timedelta(days=14),
        )
        sessions_by_exchange[exchange] = sorted(
            {
                parsed
                for row in calendar_rows
                if row.get("is_trading_day")
                if (parsed := date_from_any(row.get("date"))) is not None
            }
        )

    reconciliation = reconcile_cninfo_tdx_events(
        cninfo_path["events"],
        tdx_path["events"],
        excluded_cninfo_events=cninfo_path.get("excluded_no_effect") or (),
        pre_suppressed_reference_events=[
            *(lineage_partition.get("suppressed_reference_events") or ()),
            *(tdx_path.get("excluded_terminal") or ()),
        ],
        sessions_by_exchange=sessions_by_exchange,
        field_tolerance=max(0.0, float(field_tolerance)),
        factor_relative_tolerance=max(0.0, float(factor_relative_tolerance)),
        max_session_shift=max(0, int(max_session_shift)),
        sample_limit=max(0, int(sample_limit)),
    )

    identity = hashlib.sha256(
        json.dumps(
            {
                "start_date": normalized_start.isoformat(),
                "end_date": normalized_end.isoformat(),
                "exchanges": normalized_exchanges,
                "instrument_ids": sorted(requested_ids),
                "series_version": normalized_series_version,
                "source_selection_mode": normalized_selection_mode,
                "write_run": (
                    get_shanghai_time().strftime("%Y%m%d%H%M%S%f")
                    if not dry_run
                    else "preview"
                ),
            },
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()[:16]
    staging_suffix = f"__staging__{identity}"
    staging_version = (
        f"{normalized_series_version[:64 - len(staging_suffix)]}{staging_suffix}"
    )
    benchmark_suffix = f"__benchmark__{identity}"
    benchmark_version = (
        f"{normalized_series_version[:64 - len(benchmark_suffix)]}"
        f"{benchmark_suffix}"
    )
    candidate_rows: List[Dict[str, Any]] = []
    candidate_summary: Dict[str, Any] = {
        "series_version": None,
        "row_count": 0,
        "instrument_count": 0,
        "conflict_count": 0,
        "tdx_fallback_count": 0,
        "cninfo_no_effect_exclusion_count": 0,
        "candidate_built": False,
        "source_selection_status": "deferred",
        "promotion_eligible": False,
    }

    normalized_legacy_rows = normalize_baostock_sina_composite_rows(legacy_rows)
    legacy_invalid_rows = [
        row
        for row in normalized_legacy_rows
        if row.get("normalized_factor") is None
    ]
    composite_invalid_ids = {
        str(row.get("instrument_id") or "").strip()
        for row in legacy_invalid_rows
        if str(row.get("instrument_id") or "").strip()
    }
    legacy_selection_rows = [
        row
        for row in normalized_legacy_rows
        if (parsed := date_from_any(row.get("ex_date"))) is not None
        and normalized_start <= parsed <= normalized_end
    ]
    composite_path_diagnostics = qualify_composite_paths(normalized_legacy_rows)
    composite_path_eligible_ids = sorted(
        {
            str(row.get("instrument_id") or "").strip()
            for row in legacy_selection_rows
            if str(row.get("instrument_id") or "").strip()
            and has_positive_legacy_values(row)
            and composite_path_diagnostics.get(
                str(row.get("instrument_id") or "").strip(), {}
            ).get("path_eligible")
        }
        - composite_invalid_ids
    )
    special_event_dates_by_instrument = extract_special_event_dates(
        factor_cninfo_rows
    )

    cninfo_comparison_rows = [
        {
            "instrument_id": row["instrument_id"],
            "ex_date": row["effective_date"],
            "cumulative_factor": row["cumulative_factor"],
        }
        for row in cninfo_path["events"]
    ]
    tdx_comparison_rows = [
        {
            "instrument_id": row["instrument_id"],
            "ex_date": row["effective_date"],
            "cumulative_factor": row["cumulative_factor"],
        }
        for row in tdx_path["events"]
    ]
    comparisons = {
        "tdx": compare_normalized_cumulative_paths(
            cninfo_comparison_rows,
            tdx_comparison_rows,
            sample_limit=sample_limit,
        ),
        "baostock_sina_composite": compare_normalized_cumulative_paths(
            cninfo_comparison_rows,
            legacy_selection_rows,
            sample_limit=sample_limit,
        ),
    }

    coverage_ctx = compute_endpoint_and_tdx_coverage(
        target_ids=target_ids,
        exchange_by_instrument=exchange_by_instrument,
        lifecycle_bounds_by_instrument=lifecycle_bounds_by_instrument,
        endpoint_status_rows=endpoint_status_rows,
        tdx_endpoint_status_rows=tdx_endpoint_status_rows,
        cninfo_path=cninfo_path,
        tdx_path=tdx_path,
        cninfo_supported_exchanges=CNINFO_SUPPORTED_EXCHANGES,
        evaluate_coverage_intervals=evaluate_coverage_intervals,
        sample_limit=sample_limit,
    )
    cninfo_pending_ids = coverage_ctx["cninfo_pending_ids"]
    endpoint_incomplete_ids = coverage_ctx["endpoint_incomplete_ids"]
    cninfo_covered_ids = coverage_ctx["cninfo_covered_ids"]
    cninfo_lifecycle_anchor_covered_ids = coverage_ctx[
        "cninfo_lifecycle_anchor_covered_ids"
    ]
    missing_profile_samples = coverage_ctx["missing_profile_samples"]
    tdx_covered_ids = coverage_ctx["tdx_covered_ids"]
    tdx_coverage_gap_samples = coverage_ctx["tdx_coverage_gap_samples"]
    tdx_incomplete_ids = coverage_ctx["tdx_incomplete_ids"]

    reconciliation_incomplete_ids = {
        str(item.get("instrument_id"))
        for item in [
            *reconciliation.get("conflicts", []),
            *reconciliation.get("cninfo_only", []),
            *reconciliation.get("tdx_only", []),
        ]
        if item.get("instrument_id")
    }
    cninfo_incomplete_ids = cninfo_pending_ids
    unresolved_ids = (
        cninfo_incomplete_ids
        | tdx_incomplete_ids
        | reconciliation_incomplete_ids
    )
    overall_incomplete_ids = sorted(unresolved_ids | endpoint_incomplete_ids)
    source_completeness = {
        "cninfo": {
            "status": "partial" if cninfo_incomplete_ids else "success",
            "pending_factor_events": len(cninfo_path["pending"]),
            "historical_factor_gaps": len(
                cninfo_path.get("historical_gaps") or []
            ),
            "endpoint_incomplete_instruments": len(endpoint_incomplete_ids),
            "incomplete_instruments": len(cninfo_incomplete_ids),
            "all_instrument_ids": sorted(cninfo_incomplete_ids),
            "instrument_ids": sorted(cninfo_incomplete_ids)[:sample_limit],
        },
        "tdx_reference": {
            "status": "partial" if tdx_incomplete_ids else "success",
            "pending_factor_events": len(tdx_path["pending"]),
            "incomplete_instruments": len(tdx_incomplete_ids),
            "all_instrument_ids": sorted(tdx_incomplete_ids),
            "instrument_ids": sorted(tdx_incomplete_ids)[:sample_limit],
        },
        "reconciliation": {
            "status": reconciliation.get("status"),
            "incomplete_instruments": len(reconciliation_incomplete_ids),
            "all_instrument_ids": sorted(reconciliation_incomplete_ids),
            "instrument_ids": sorted(reconciliation_incomplete_ids)[
                :sample_limit
            ],
            "totals": reconciliation.get("totals") or {},
        },
        "baostock_sina_composite": {
            "status": (
                "success"
                if set(composite_path_eligible_ids) == set(target_ids)
                else "partial"
            ),
            "path_eligible_instruments": len(composite_path_eligible_ids),
            "eligible_instrument_ids": (
                composite_path_eligible_ids if requested_ids else []
            ),
            "eligible_instrument_ids_complete": bool(requested_ids),
            "incomplete_instruments": (
                len(target_ids) - len(composite_path_eligible_ids)
            ),
            "normalization_failure_instruments": len(composite_invalid_ids),
            "source_profile": "baostock_sina_composite",
            "qualification_basis": "factor_path_integrity",
            "event_completeness": "not_asserted",
        },
    }
    overall_completeness = {
        "status": "partial" if overall_incomplete_ids else "success",
        "endpoint_status_rows": len(endpoint_status_rows),
        "endpoint_incomplete_instruments": len(endpoint_incomplete_ids),
        "reconciliation_incomplete_instruments": len(unresolved_ids),
        "overall_incomplete_instruments": len(overall_incomplete_ids),
        "all_instrument_ids": overall_incomplete_ids,
        "instrument_ids": overall_incomplete_ids[:100],
        "missing_endpoint_profile_samples": missing_profile_samples,
        "source_completeness": source_completeness,
    }
    full_market_exchanges = (
        {"SSE", "SZSE"}
        if normalized_selection_mode == "three_source"
        else {"SSE", "SZSE", "BSE"}
    )
    full_market_scope = (
        not requested_ids
        and set(normalized_exchanges) == full_market_exchanges
        and normalized_start <= date(1990, 12, 19)
    )
    listing_boundary_candidate_ids = {
        instrument_id
        for instrument_id, lifecycle in lifecycle_bounds_by_instrument.items()
        if exchange_by_instrument.get(instrument_id)
        in CNINFO_SUPPORTED_EXCHANGES
        and listed_date_by_instrument.get(instrument_id) == normalized_end
        and lifecycle["start_date"] == normalized_end
        and lifecycle["end_date"] == normalized_end
    }
    cninfo_event_ids = {
        str(row.get("instrument_id") or "").strip()
        for row in cninfo_path["events"]
        if str(row.get("instrument_id") or "").strip()
    }
    tdx_event_ids = {
        str(row.get("instrument_id") or "").strip()
        for row in tdx_path["events"]
        if str(row.get("instrument_id") or "").strip()
    }
    listing_boundary_event_ids = {
        str(row.get("instrument_id") or "").strip()
        for row in [
            *cninfo_rows,
            *cninfo_path["events"],
            *tdx_rows,
            *tdx_path["events"],
            *legacy_selection_rows,
        ]
        if str(row.get("instrument_id") or "").strip()
        in listing_boundary_candidate_ids
        if date_from_any(row.get("effective_date") or row.get("ex_date"))
        == normalized_end
    }
    listing_boundary_zero_event_ids = (
        listing_boundary_candidate_ids - listing_boundary_event_ids
    )
    baseline_covered_ids = sorted(
        (
            cninfo_event_ids
            | cninfo_covered_ids
            | cninfo_lifecycle_anchor_covered_ids
            | listing_boundary_zero_event_ids
        )
        - cninfo_incomplete_ids
    )
    tdx_benchmark_covered_ids = sorted(
        (tdx_event_ids | tdx_covered_ids) - tdx_incomplete_ids
    )

    if build_canonical:
        if normalized_selection_mode == "three_source":
            candidate_rows, candidate_summary = (
                build_three_source_canonical_candidate(
                    cninfo_rows=cninfo_path["events"],
                    tdx_rows=tdx_path["events"],
                    baostock_sina_rows=legacy_selection_rows,
                    target_instruments=target_ids,
                    series_version=staging_version,
                    start_date=normalized_start,
                    end_date=normalized_end,
                    complete_instruments_by_source={
                        "cninfo": baseline_covered_ids,
                        "tdx": tdx_benchmark_covered_ids,
                        "baostock_sina_composite": composite_path_eligible_ids,
                    },
                    zero_event_complete_instruments_by_source={
                        "cninfo": sorted(
                            (
                                cninfo_covered_ids
                                | cninfo_lifecycle_anchor_covered_ids
                                | listing_boundary_zero_event_ids
                            )
                            - cninfo_incomplete_ids
                        ),
                        "tdx": sorted(tdx_covered_ids - tdx_incomplete_ids),
                        "baostock_sina_composite": [],
                    },
                    lineage_by_instrument=lineage_by_instrument,
                    lifecycle_bounds_by_instrument=(
                        lifecycle_bounds_by_instrument
                    ),
                    special_event_dates_by_instrument=(
                        special_event_dates_by_instrument
                    ),
                    sessions_by_exchange=sessions_by_exchange,
                    reviewed_source_overrides=reviewed_source_overrides,
                    factor_relative_tolerance=max(
                        0.0, float(factor_relative_tolerance)
                    ),
                    cumulative_relative_tolerance=max(
                        0.0, float(factor_relative_tolerance)
                    ),
                    max_session_shift=max(0, int(max_session_shift)),
                    sample_limit=max(0, int(sample_limit)),
                )
            )
            reviewed_tdx_override_count = sum(
                1
                for decision in candidate_summary.get("decisions", ())
                if (
                    decision.get("selected_source") == "tdx"
                    and decision.get("confidence") == "reviewed_source_override"
                )
            )
            candidate_summary.update(
                {
                    "conflict_count": int(
                        candidate_summary.get("blocked_segment_count", 0)
                    ),
                    "tdx_fallback_count": 0,
                    "tdx_historical_single_source_count": int(
                        candidate_summary.get(
                            "historical_single_source_segment_count", 0
                        )
                    ),
                    "tdx_consensus_selection_count": int(
                        candidate_summary.get("selection_counts", {}).get(
                            "tdx", 0
                        )
                    )
                    - int(
                        candidate_summary.get(
                            "historical_single_source_segment_count", 0
                        )
                    )
                    - reviewed_tdx_override_count,
                    "tdx_reviewed_source_override_count": (
                        reviewed_tdx_override_count
                    ),
                    "cninfo_no_effect_exclusion_count": len(
                        cninfo_path.get("excluded_no_effect") or ()
                    ),
                    "cninfo_zero_event_lifecycle_anchor_count": len(
                        (
                            cninfo_lifecycle_anchor_covered_ids
                            - cninfo_event_ids
                        )
                        - cninfo_incomplete_ids
                    ),
                    "listing_boundary_zero_event_count": len(
                        listing_boundary_zero_event_ids
                        - cninfo_event_ids
                        - cninfo_incomplete_ids
                    ),
                    "inferred_lifecycle_end_count": len(
                        inferred_delisted_date_by_instrument
                    ),
                }
            )
        else:
            candidate_rows, candidate_summary = build_cninfo_primary_candidate(
                cninfo_path["events"],
                tdx_path["events"],
                reconciliation,
                series_version=staging_version,
                excluded_cninfo_events=(
                    cninfo_path.get("excluded_no_effect") or ()
                ),
            )
        candidate_summary["candidate_built"] = True
        if normalized_selection_mode != "three_source":
            candidate_summary["source_selection_status"] = (
                normalized_selection_mode
            )

    benchmark = build_factor_source_benchmark(
        cninfo_comparison_rows,
        {
            "tdx_event_derived_v1": tdx_comparison_rows,
            "baostock_sina_composite": legacy_selection_rows,
        },
        target_instruments=target_ids,
        baseline_covered_instruments=baseline_covered_ids,
        reference_covered_instruments={
            "tdx_event_derived_v1": tdx_benchmark_covered_ids,
            "baostock_sina_composite": composite_path_eligible_ids,
        },
        full_market_scope=full_market_scope,
        sample_limit=sample_limit,
    )
    benchmark.update(
        {
            "benchmark_series_version": benchmark_version,
            "event_reconciliation": reconciliation.get("totals") or {},
            "pending_factor_events": (
                len(cninfo_path["pending"]) + len(tdx_path["pending"])
            ),
            "historical_factor_gaps": len(
                cninfo_path.get("historical_gaps", [])
            ),
            "endpoint_incomplete_instruments": len(endpoint_incomplete_ids),
            "tdx_coverage_status_rows": len(tdx_endpoint_status_rows),
            "tdx_coverage_gap_samples": tdx_coverage_gap_samples,
        }
    )
    blocking_quality_gates = {
        "full_market_scope": full_market_scope,
        "no_cninfo_pending_factor_events": not cninfo_path["pending"],
        "no_historical_factor_gaps": not cninfo_path.get("historical_gaps"),
        "no_unverified_tdx_fallback": (
            int(candidate_summary.get("tdx_fallback_count", 0) or 0) == 0
        ),
        "no_blocked_selection_segments": (
            int(candidate_summary.get("blocked_segment_count", 0) or 0) == 0
        ),
    }
    audit_checks = {
        "endpoint_completeness": not endpoint_incomplete_ids,
        "tdx_reference_completeness": not tdx_path["pending"],
        "event_reconciliation": reconciliation.get("status") == "success",
    }
    incremental_blocking_gates = {
        key: value
        for key, value in blocking_quality_gates.items()
        if key != "full_market_scope"
    }
    candidate_summary.update(
        {
            "quality_gates": blocking_quality_gates,
            "blocking_quality_gates": blocking_quality_gates,
            "audit_checks": audit_checks,
            "candidate_promotion_eligible": (
                bool(build_canonical) and all(blocking_quality_gates.values())
            ),
            "promotion_eligible": (
                bool(build_canonical) and all(blocking_quality_gates.values())
            ),
            "incremental_merge_eligible": (
                bool(build_canonical)
                and bool(requested_ids)
                and normalized_selection_mode == "three_source"
                and all(incremental_blocking_gates.values())
            ),
        }
    )

    run_id = f"a_share_cninfo_factor_{identity}"
    write_result: Dict[str, Any] = {
        "cninfo_observations": {},
        "tdx_observations": {},
        "canonical_saved_rows": 0,
        "benchmark_status_saved": False,
        "factor_retry_state": {"status": "not_run"},
        "write_checks": {},
    }
    retry_persistence_failed = False
    factor_path_write_failed = False
    candidate_write_failed = False
    if not dry_run:
        write_result["cninfo_observations"] = (
            await db_ops.replace_adjustment_factor_observations(
                cninfo_path["observations"],
                instrument_ids=target_ids,
                source="cninfo",
                source_profile=CNINFO_FACTOR_PROFILE,
                cleanup_source_event_keys=sorted(
                    cninfo_cleanup_source_event_keys
                ),
                additional_keys=sorted(cninfo_replacement_extra_keys),
                ingestion_run_id=run_id,
            )
        )
        write_result["tdx_observations"] = (
            await db_ops.save_adjustment_factor_observations(
                tdx_path["observations"],
                ingestion_run_id=run_id,
            )
        )
        write_result["write_checks"] = {
            "cninfo_observations": (
                int(write_result["cninfo_observations"].get("failed", 0) or 0)
                == 0
            ),
            "tdx_observations": (
                int(write_result["tdx_observations"].get("failed", 0) or 0) == 0
            ),
        }
        factor_path_write_failed = not all(
            write_result["write_checks"].values()
        )
        benchmark_errors = [
            report.get("max_adjusted_price_error_pct")
            for report in benchmark.get("reference_sources", {}).values()
            if report.get("max_adjusted_price_error_pct") is not None
        ]
        await db_ops.upsert_adjustment_factor_series_status(
            benchmark_version,
            {
                "status": (
                    "benchmarked"
                    if not cninfo_path["pending"]
                    and not tdx_path["pending"]
                    and not cninfo_path.get("historical_gaps")
                    and not factor_path_write_failed
                    else "partial"
                ),
                "source_priority": [],
                "source_selection_status": "deferred",
                "selected_primary_source": None,
                "start_date": normalized_start.isoformat(),
                "end_date": normalized_end.isoformat(),
                "instrument_count": len(target_ids),
                "row_count": len(cninfo_path["events"]),
                "coverage_ratio": benchmark.get("baseline_coverage_ratio", 0.0),
                "conflict_count": (
                    int(reconciliation.get("totals", {}).get("conflicts", 0))
                    + int(reconciliation.get("totals", {}).get("cninfo_only", 0))
                    + int(reconciliation.get("totals", {}).get("tdx_only", 0))
                ),
                "max_cumulative_error_pct": max(benchmark_errors, default=None),
                "promotion_eligible": False,
                "benchmark": benchmark,
                "reconciliation": reconciliation,
                "comparisons": comparisons,
                "overall_completeness": overall_completeness,
            },
        )
        write_result["benchmark_status_saved"] = True
        if build_canonical:
            write_result["canonical_saved_rows"] = (
                await db_ops.replace_canonical_adjustment_factors(
                    candidate_rows,
                    series_version=staging_version,
                    instrument_ids=target_ids,
                )
            )
            event_counts = Counter(row["instrument_id"] for row in candidate_rows)
            blocked_selection_ids = {
                str(item.get("instrument_id") or "").strip()
                for item in candidate_summary.get("decisions", [])
                if item.get("confidence") == "blocked"
                and str(item.get("instrument_id") or "").strip()
            }
            selected_sources_by_instrument: Dict[str, set[str]] = defaultdict(
                set
            )
            for item in candidate_summary.get("decisions", []):
                decision_instrument_id = str(
                    item.get("instrument_id") or ""
                ).strip()
                selected_source = str(item.get("selected_source") or "").strip()
                if decision_instrument_id and selected_source:
                    selected_sources_by_instrument[
                        decision_instrument_id
                    ].add(selected_source)
            status_rows = [
                {
                    "instrument_id": instrument_id,
                    "source": (
                        next(iter(selected_sources_by_instrument[instrument_id]))
                        if len(selected_sources_by_instrument[instrument_id])
                        == 1
                        else "multisource_selection"
                        if selected_sources_by_instrument[instrument_id]
                        else "cninfo_primary"
                    ),
                    "coverage_status": (
                        "incomplete"
                        if (
                            instrument_id in blocked_selection_ids
                            if normalized_selection_mode == "three_source"
                            else instrument_id in overall_incomplete_ids
                        )
                        else "complete_with_events"
                        if event_counts.get(instrument_id, 0) > 0
                        else "complete_no_events"
                    ),
                    "event_count": event_counts.get(instrument_id, 0),
                    "start_date": normalized_start,
                    "end_date": normalized_end,
                    "ingestion_run_id": run_id,
                }
                for instrument_id in target_ids
            ]
            candidate_summary.update(
                summarize_canonical_decisions(
                    candidate_summary.get("decisions") or [],
                    instrument_statuses=status_rows,
                    sample_limit=sample_limit,
                )
            )
            write_result["instrument_statuses"] = (
                await db_ops.replace_adjustment_factor_instrument_statuses(
                    status_rows,
                    series_version=staging_version,
                    instrument_ids=target_ids,
                )
            )
            write_result["write_checks"].update(
                {
                    "canonical_rows": (
                        write_result["canonical_saved_rows"]
                        == len(candidate_rows)
                    ),
                    "instrument_statuses": (
                        write_result["instrument_statuses"] == len(target_ids)
                    ),
                }
            )
            candidate_write_failed = not all(
                write_result["write_checks"].values()
            )
            candidate_blocking_gates = {
                **candidate_summary["blocking_quality_gates"],
                "candidate_write_success": not candidate_write_failed,
            }
            candidate_summary.update(
                {
                    "quality_gates": candidate_blocking_gates,
                    "blocking_quality_gates": candidate_blocking_gates,
                    "candidate_promotion_eligible": (
                        bool(candidate_summary["candidate_promotion_eligible"])
                        and not candidate_write_failed
                    ),
                    "promotion_eligible": (
                        bool(candidate_summary["promotion_eligible"])
                        and not candidate_write_failed
                    ),
                    "incremental_merge_eligible": (
                        bool(candidate_summary["incremental_merge_eligible"])
                        and not candidate_write_failed
                    ),
                }
            )
            await db_ops.upsert_adjustment_factor_series_status(
                staging_version,
                {
                    **candidate_summary,
                    "status": (
                        "validated_staging"
                        if candidate_summary["candidate_promotion_eligible"]
                        else "validated_incremental_staging"
                        if candidate_summary["incremental_merge_eligible"]
                        else "partial"
                    ),
                    "promotion_eligible": False,
                    "start_date": normalized_start.isoformat(),
                    "end_date": normalized_end.isoformat(),
                    "reconciliation": reconciliation,
                    "comparisons": comparisons,
                    "source_overall_completeness": overall_completeness,
                },
            )
        pending_retry_ids = sorted(
            {
                str(item.get("instrument_id") or "").strip()
                for item in [
                    *cninfo_path["pending"],
                    *cninfo_path.get("historical_gaps", []),
                    *tdx_path["pending"],
                ]
                if str(item.get("instrument_id") or "").strip()
            }
        )
        retry_reconciliation_eligible = normalized_start <= date(1990, 12, 19)
        if retry_reconciliation_eligible:
            try:
                retry_ids_to_persist = (
                    target_ids if factor_path_write_failed else pending_retry_ids
                )
                retry_result = (
                    await db_ops
                    .replace_corporate_action_daily_factor_retry_instruments(
                        retry_ids_to_persist,
                        scope_instrument_ids=target_ids,
                    )
                )
                write_result["factor_retry_state"] = {
                    "status": "success",
                    **(
                        {"reason": "factor_path_write_failed_all_scoped"}
                        if factor_path_write_failed
                        else {}
                    ),
                    **dict(retry_result or {}),
                }
            except Exception as exc:
                retry_persistence_failed = True
                logger.exception(
                    "[CninfoPrimaryFactorRebuilder] Corporate-action factor "
                    "rebuild could not reconcile the daily retry queue: %s",
                    exc,
                )
                write_result["factor_retry_state"] = {
                    "status": "failed",
                    "error": str(exc),
                }
        else:
            write_result["factor_retry_state"] = {
                "status": "skipped",
                "reason": "partial_history_scope",
            }
        if state_machine is not None:
            state_machine.record_transition(
                CorporateActionStage.FACTOR_REBUILD,
                CorporateActionStage.FACTOR_REBUILD,
                candidate_key=staging_version if build_canonical else run_id,
                reason="cninfo_primary_rebuild_completed",
                metadata={"build_canonical": bool(build_canonical)},
            )
        if cache_invalidator is not None:
            cache_invalidator(None)

    has_operational_issues = bool(
        cninfo_path["pending"]
        or cninfo_path.get("historical_gaps")
        or tdx_path["pending"]
        or factor_path_write_failed
        or candidate_write_failed
        or retry_persistence_failed
        or (
            build_canonical
            and int(candidate_summary.get("blocked_segment_count", 0) or 0) > 0
        )
    )
    result_status = (
        "dry_run" if dry_run else "partial" if has_operational_issues else "success"
    )
    return build_cninfo_rebuild_result_payload(
        result_status=result_status,
        dry_run=dry_run,
        normalized_start=normalized_start,
        normalized_end=normalized_end,
        normalized_exchanges=normalized_exchanges,
        requested_ids=requested_ids,
        build_canonical=build_canonical,
        normalized_series_version=normalized_series_version,
        normalized_selection_mode=normalized_selection_mode,
        field_tolerance=field_tolerance,
        factor_relative_tolerance=factor_relative_tolerance,
        sample_limit=sample_limit,
        target_ids=target_ids,
        cninfo_rows=cninfo_rows,
        tdx_rows=tdx_rows,
        legacy_selection_rows=legacy_selection_rows,
        legacy_rows=legacy_rows,
        composite_path_eligible_ids=composite_path_eligible_ids,
        composite_path_diagnostics=composite_path_diagnostics,
        legacy_invalid_rows=legacy_invalid_rows,
        reviewed_source_overrides=reviewed_source_overrides,
        resolved_date_evidence=resolved_date_evidence,
        resolved_outside_range=resolved_outside_range,
        deferred_future_missing_ex_date=deferred_future_missing_ex_date,
        cninfo_path=cninfo_path,
        tdx_path=tdx_path,
        reconciliation=reconciliation,
        comparisons=comparisons,
        benchmark=benchmark,
        candidate_summary=candidate_summary,
        overall_completeness=overall_completeness,
        source_completeness=source_completeness,
        staging_version=staging_version,
        write_result=write_result,
    )


class CninfoPrimaryFactorRebuilder:
    """Injectable facade for CNInfo-primary adjustment-factor rebuilds."""

    def __init__(
        self,
        *,
        db_ops: Any,
        cache_invalidator: Optional[Callable[[Optional[str]], None]] = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
    ) -> None:
        self.db_ops = db_ops
        self._cache_invalidator = cache_invalidator
        self._state_machine = state_machine

    async def rebuild(
        self,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Run ``rebuild_cninfo_primary_adjustment_factors`` with bound deps."""
        return await rebuild_cninfo_primary_adjustment_factors(
            self.db_ops,
            cache_invalidator=self._cache_invalidator,
            state_machine=self._state_machine,
            **kwargs,
        )
