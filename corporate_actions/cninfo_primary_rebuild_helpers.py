"""Pure and data-loading helpers for CNInfo-primary adjustment-factor rebuilds.

Split cleanly from ``data_manager.py::rebuild_cninfo_primary_adjustment_factors``
(L18745-20670) without altering any numeric formula, SQL predicate, fallback
order, or return-dict key.
"""

from __future__ import annotations

import inspect
import json
import math
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from corporate_actions.policies import date_from_any


def validate_cninfo_rebuild_params(
    *,
    start_date: Union[str, date, datetime],
    end_date: Union[str, date, datetime],
    exchanges: Optional[List[str]],
    instrument_ids: Optional[List[str]],
    series_version: str,
    source_selection_mode: str,
) -> Dict[str, Any]:
    """Validate and normalize inputs for CNInfo-primary factor rebuild."""
    from utils.a_share_historical_backfill import (
        coerce_date,
        normalize_string_list,
    )

    normalized_start = coerce_date(start_date, field_name="start_date")
    normalized_end = coerce_date(end_date, field_name="end_date")
    if normalized_end < normalized_start:
        raise ValueError("end_date must not be earlier than start_date")
    normalized_exchanges = [
        value.upper() for value in normalize_string_list(exchanges)
    ] or ["SSE", "SZSE", "BSE"]
    unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE", "BSE"})
    if unsupported:
        raise ValueError(f"unsupported A-share exchanges: {unsupported}")
    requested_ids = set(normalize_string_list(instrument_ids))
    normalized_series_version = str(series_version or "").strip()
    if not normalized_series_version or len(normalized_series_version) > 64:
        raise ValueError("series_version must contain 1 to 64 characters")
    normalized_selection_mode = str(
        source_selection_mode or "deferred"
    ).strip().lower()
    if normalized_selection_mode not in {"deferred", "three_source"}:
        raise ValueError(
            "source_selection_mode must be deferred or three_source"
        )
    return {
        "normalized_start": normalized_start,
        "normalized_end": normalized_end,
        "normalized_exchanges": normalized_exchanges,
        "requested_ids": requested_ids,
        "normalized_series_version": normalized_series_version,
        "normalized_selection_mode": normalized_selection_mode,
    }


async def load_cninfo_rebuild_universe(
    db_ops: Any,
    *,
    normalized_start: date,
    normalized_end: date,
    normalized_exchanges: List[str],
    requested_ids: set[str],
    reviewed_source_overrides: Dict[str, Any],
    cninfo_supported_exchanges: Any,
) -> Dict[str, Any]:
    """Load stock universe, lifecycle bounds, overrides, and master lineage."""
    from data_sources.a_share_factor_source_overrides import (
        FactorSourceOverrideCatalogError,
    )

    instruments_by_exchange: Dict[str, List[Dict[str, Any]]] = {}
    if reviewed_source_overrides:
        for exchange in sorted(cninfo_supported_exchanges):
            instruments_by_exchange[exchange] = (
                await db_ops.get_instruments_list(
                    exchange=exchange,
                    type="stock",
                    is_active=None,
                )
            )
        known_cninfo_instrument_ids = {
            str(instrument.get("instrument_id") or "").strip()
            for instruments in instruments_by_exchange.values()
            for instrument in instruments
            if str(instrument.get("instrument_id") or "").strip()
        }
        unknown_override_ids = sorted(
            set(reviewed_source_overrides) - known_cninfo_instrument_ids
        )
        if unknown_override_ids:
            raise FactorSourceOverrideCatalogError(
                "reviewed source override instruments are absent from "
                f"the SSE/SZSE stock master: {unknown_override_ids[:20]}"
            )

    universe: List[Dict[str, Any]] = []
    for exchange in normalized_exchanges:
        instruments = instruments_by_exchange.get(exchange)
        if instruments is None:
            instruments = await db_ops.get_instruments_list(
                exchange=exchange,
                type="stock",
                is_active=None,
            )
        for instrument in instruments:
            instrument_id = str(instrument.get("instrument_id") or "").strip()
            if requested_ids and instrument_id not in requested_ids:
                continue
            universe.append(
                {
                    "instrument_id": instrument_id,
                    "exchange": exchange,
                    "is_active": instrument.get("is_active"),
                    "status": instrument.get("status"),
                    "listed_date": instrument.get("listed_date"),
                    "delisted_date": instrument.get("delisted_date"),
                }
            )
    universe.sort(key=lambda item: (item["exchange"], item["instrument_id"]))
    target_ids = [item["instrument_id"] for item in universe]
    target_id_set = set(target_ids)
    filtered_overrides = {
        instrument_id: override
        for instrument_id, override in reviewed_source_overrides.items()
        if instrument_id in target_id_set
    }
    exchange_by_instrument = {
        item["instrument_id"]: item["exchange"] for item in universe
    }
    listed_date_by_instrument = {
        item["instrument_id"]: date_from_any(item.get("listed_date"))
        for item in universe
    }
    explicit_delisted_date_by_instrument = {
        item["instrument_id"]: parsed
        for item in universe
        if (parsed := date_from_any(item.get("delisted_date"))) is not None
    }
    confirmed_delisted_without_date_ids = sorted(
        {
            item["instrument_id"]
            for item in universe
            if item.get("is_active") in {False, 0}
            and str(item.get("status") or "").strip().lower() == "delisted"
            and item["instrument_id"]
            not in explicit_delisted_date_by_instrument
        }
    )
    inferred_delisted_date_by_instrument: Dict[str, date] = {}
    for offset in range(0, len(confirmed_delisted_without_date_ids), 400):
        chunk = confirmed_delisted_without_date_ids[offset : offset + 400]
        placeholders = ", ".join(
            f":inactive_instrument_{index}" for index in range(len(chunk))
        )
        params = {
            f"inactive_instrument_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        rows = await db_ops.execute_read_query(
            f"""
            SELECT instrument_id, MAX(time) AS last_quote_date
            FROM daily_quotes
            WHERE instrument_id IN ({placeholders})
            GROUP BY instrument_id
            """,
            params,
        )
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "").strip()
            last_quote_date = date_from_any(row.get("last_quote_date"))
            if instrument_id and last_quote_date is not None:
                inferred_delisted_date_by_instrument[instrument_id] = (
                    last_quote_date
                )
    delisted_date_by_instrument = {
        **inferred_delisted_date_by_instrument,
        **explicit_delisted_date_by_instrument,
    }
    lifecycle_bounds_by_instrument = {
        instrument_id: {
            "listed_date": listed_date_by_instrument.get(instrument_id),
            "delisted_date": delisted_date_by_instrument.get(instrument_id),
            "start_date": max(
                normalized_start,
                listed_date_by_instrument.get(instrument_id)
                or normalized_start,
            ),
            "end_date": min(
                normalized_end,
                delisted_date_by_instrument.get(instrument_id)
                or normalized_end,
            ),
            "lifecycle_ended": (
                delisted_date_by_instrument.get(instrument_id) is not None
                and delisted_date_by_instrument[instrument_id] <= normalized_end
            ),
            "lifecycle_end_source": (
                "instrument_delisted_date"
                if instrument_id in explicit_delisted_date_by_instrument
                else "confirmed_delisted_last_quote_date"
                if instrument_id in inferred_delisted_date_by_instrument
                else "requested_end_date"
            ),
        }
        for instrument_id in target_ids
    }
    missing_ids = sorted(requested_ids - set(target_ids))
    if missing_ids:
        raise ValueError(
            "requested instruments are absent from the selected universe: "
            f"{missing_ids[:20]}"
        )
    if not target_ids:
        raise ValueError("CNInfo factor rebuild universe is empty")

    lineage_by_instrument: Dict[str, Dict[str, Any]] = {}
    lineage_loader = getattr(
        db_ops,
        "get_instrument_master_lineage_metadata",
        None,
    )
    if callable(lineage_loader):
        loaded_lineage = lineage_loader(target_ids)
        if inspect.isawaitable(loaded_lineage):
            loaded_lineage = await loaded_lineage
        if isinstance(loaded_lineage, Mapping):
            lineage_by_instrument = {
                str(instrument_id): dict(lineage)
                for instrument_id, lineage in loaded_lineage.items()
                if isinstance(lineage, Mapping)
            }

    return {
        "universe": universe,
        "target_ids": target_ids,
        "reviewed_source_overrides": filtered_overrides,
        "exchange_by_instrument": exchange_by_instrument,
        "listed_date_by_instrument": listed_date_by_instrument,
        "inferred_delisted_date_by_instrument": (
            inferred_delisted_date_by_instrument
        ),
        "delisted_date_by_instrument": delisted_date_by_instrument,
        "lifecycle_bounds_by_instrument": lifecycle_bounds_by_instrument,
        "lineage_by_instrument": lineage_by_instrument,
    }


async def load_cninfo_rebuild_source_rows(
    db_ops: Any,
    *,
    target_ids: Sequence[str],
    normalized_start: date,
    normalized_end: date,
    exchange_by_instrument: Mapping[str, str],
    cninfo_supported_exchanges: Any,
) -> Dict[str, List[Dict[str, Any]]]:
    """Load CNInfo observations, TDX audit rows, legacy rows, and endpoint statuses."""
    cninfo_rows: List[Dict[str, Any]] = []
    tdx_rows: List[Dict[str, Any]] = []
    legacy_rows: List[Dict[str, Any]] = []
    endpoint_status_rows: List[Dict[str, Any]] = []
    tdx_endpoint_status_rows: List[Dict[str, Any]] = []

    for offset in range(0, len(target_ids), 400):
        chunk = target_ids[offset : offset + 400]
        placeholders = ", ".join(
            f":instrument_{index}" for index in range(len(chunk))
        )
        params: Dict[str, Any] = {
            f"instrument_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        params.update(
            {
                "start_date": normalized_start.isoformat(),
                "end_date": normalized_end.isoformat(),
            }
        )
        cninfo_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT instrument_id, source_profile, source_event_key,
                       action_type, fiscal_period, announcement_date,
                       record_date, ex_date, pay_date, share_arrival_date,
                       cash_dividend_per_share, bonus_shares_per_share,
                       capitalization_shares_per_share,
                       rights_shares_per_share, rights_price,
                       event_status, quality_status, is_current,
                       (
                           SELECT review.review_payload_json
                           FROM corporate_action_resolution_reviews AS review
                           WHERE review.source_event_key
                                 = corporate_action_observations.source_event_key
                           ORDER BY review.id DESC
                           LIMIT 1
                       ) AS review_payload_json,
                       (
                           SELECT state.resolution_state
                           FROM corporate_action_resolution_states AS state
                           WHERE state.source_event_key
                                 = corporate_action_observations.source_event_key
                           LIMIT 1
                       ) AS resolution_state
                FROM corporate_action_observations
                WHERE instrument_id IN ({placeholders})
                  AND source = 'cninfo'
                  AND is_current = 1
                  AND (
                        ex_date IS NULL
                        OR date(ex_date) BETWEEN :start_date AND :end_date
                        OR source_event_key IN (
                            SELECT terms.source_event_key
                            FROM corporate_action_resolved_terms AS terms
                            JOIN corporate_action_resolution_reviews AS review
                              ON review.id = terms.review_id
                            WHERE terms.is_active = 1
                              AND review.decision = 'resolved'
                              AND json_extract(
                                    terms.evidence_json,
                                    '$.authoritative_override'
                                  ) = 1
                              AND date(review.effective_date)
                                  BETWEEN :start_date AND :end_date
                        )
                        OR source_event_key IN (
                            SELECT review.source_event_key
                            FROM corporate_action_resolution_reviews AS review
                            WHERE review.id = (
                                      SELECT MAX(latest.id)
                                      FROM corporate_action_resolution_reviews
                                           AS latest
                                      WHERE latest.source_event_key
                                            = review.source_event_key
                                  )
                              AND review.decision = 'resolved'
                              AND json_extract(
                                    review.review_payload_json,
                                    '$.resolution_policy'
                                  )
                                  = 'cninfo_operator_attested_passthrough_v1'
                              AND date(review.effective_date)
                                  BETWEEN :start_date AND :end_date
                        )
                  )
                ORDER BY instrument_id, ex_date, source_profile
                """,
                params,
            )
        )
        tdx_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT id, instrument_id, ex_date, factor, cumulative_factor,
                       validation_result, pre_close,
                       fenhong, songzhuangu, peigu, peigujia
                FROM adjustment_factors_tdx
                WHERE instrument_id IN ({placeholders})
                  AND date(ex_date) BETWEEN :start_date AND :end_date
                ORDER BY instrument_id, ex_date
                """,
                params,
            )
        )
        legacy_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT instrument_id, ex_date, factor, cumulative_factor, source
                FROM adjustment_factors
                WHERE instrument_id IN ({placeholders})
                  AND date(ex_date) <= :end_date
                ORDER BY instrument_id, ex_date
                """,
                params,
            )
        )
        endpoint_status_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT instrument_id, source_profile, coverage_status,
                       event_count, missing_ex_date_count,
                       requested_start_date, requested_end_date, error_message
                FROM corporate_action_instrument_status
                WHERE instrument_id IN ({placeholders})
                  AND source = 'cninfo'
                  AND date(requested_end_date) >= :start_date
                  AND date(requested_start_date) <= :end_date
                ORDER BY instrument_id, source_profile, last_attempt_at DESC
                """,
                params,
            )
        )
        tdx_endpoint_status_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT instrument_id, source_profile, coverage_status,
                       event_count, missing_ex_date_count,
                       requested_start_date, requested_end_date, error_message
                FROM corporate_action_instrument_status
                WHERE instrument_id IN ({placeholders})
                  AND source = 'tdx'
                  AND source_profile = 'tdx_xdxr'
                  AND date(requested_end_date) >= :start_date
                  AND date(requested_start_date) <= :end_date
                ORDER BY instrument_id, last_attempt_at DESC
                """,
                params,
            )
        )

    cninfo_target_ids = {
        instrument_id
        for instrument_id in target_ids
        if exchange_by_instrument.get(instrument_id)
        in cninfo_supported_exchanges
    }
    cninfo_rows = [
        row
        for row in cninfo_rows
        if str(row.get("instrument_id") or "") in cninfo_target_ids
    ]
    endpoint_status_rows = [
        row
        for row in endpoint_status_rows
        if str(row.get("instrument_id") or "") in cninfo_target_ids
    ]
    return {
        "cninfo_rows": cninfo_rows,
        "tdx_rows": tdx_rows,
        "legacy_rows": legacy_rows,
        "endpoint_status_rows": endpoint_status_rows,
        "tdx_endpoint_status_rows": tdx_endpoint_status_rows,
    }


def resolve_archive_candidate_windows(
    cninfo_rows: Sequence[Mapping[str, Any]],
    resolved_date_evidence: Mapping[str, Mapping[str, Any]],
) -> Dict[str, Tuple[date, date]]:
    """Build per-instrument TDX search windows for archive-unavailable CNInfo rows."""
    archive_candidate_windows: Dict[str, Tuple[date, date]] = {}
    for row in cninfo_rows:
        event_key = str(row.get("source_event_key") or "")
        resolved = resolved_date_evidence.get(event_key)
        if (
            str(row.get("resolution_state") or "").strip().lower()
            != "official_archive_unavailable"
            or date_from_any(row.get("ex_date")) is not None
            or (
                resolved
                and date_from_any(resolved.get("effective_date")) is not None
            )
        ):
            continue
        instrument_id = str(row.get("instrument_id") or "").strip()
        operational_anchors = [
            parsed
            for field_name in ("record_date", "pay_date", "share_arrival_date")
            if (parsed := date_from_any(row.get(field_name))) is not None
        ]
        if operational_anchors:
            candidate_start = min(operational_anchors) - timedelta(days=31)
            candidate_end = max(operational_anchors) + timedelta(days=550)
        else:
            announcement_date = date_from_any(row.get("announcement_date"))
            if announcement_date is None:
                continue
            candidate_start = announcement_date
            candidate_end = announcement_date + timedelta(days=120)
        existing_window = archive_candidate_windows.get(instrument_id)
        archive_candidate_windows[instrument_id] = (
            min(existing_window[0], candidate_start)
            if existing_window
            else candidate_start,
            max(existing_window[1], candidate_end)
            if existing_window
            else candidate_end,
        )
    return archive_candidate_windows


async def load_archive_tdx_rows(
    db_ops: Any,
    archive_candidate_windows: Mapping[str, Tuple[date, date]],
) -> Dict[str, List[Dict[str, Any]]]:
    """Load TDX audit rows matching archive candidate windows grouped by instrument."""
    archive_tdx_rows: List[Dict[str, Any]] = []
    archive_candidate_items = sorted(archive_candidate_windows.items())
    for offset in range(0, len(archive_candidate_items), 150):
        chunk = archive_candidate_items[offset : offset + 150]
        clauses = []
        params: Dict[str, Any] = {}
        for index, (instrument_id, (candidate_start, candidate_end)) in (
            enumerate(chunk)
        ):
            clauses.append(
                "("
                f"instrument_id = :archive_instrument_{index} "
                f"AND date(ex_date) BETWEEN :archive_start_{index} "
                f"AND :archive_end_{index}"
                ")"
            )
            params.update(
                {
                    f"archive_instrument_{index}": instrument_id,
                    f"archive_start_{index}": candidate_start.isoformat(),
                    f"archive_end_{index}": candidate_end.isoformat(),
                }
            )
        archive_tdx_rows.extend(
            await db_ops.execute_read_query(
                f"""
                SELECT id, instrument_id, ex_date, factor, cumulative_factor,
                       validation_result, pre_close,
                       fenhong, songzhuangu, peigu, peigujia
                FROM adjustment_factors_tdx
                WHERE {" OR ".join(clauses)}
                ORDER BY instrument_id, ex_date
                """,
                params,
            )
        )
    archive_tdx_rows_by_instrument: Dict[str, List[Dict[str, Any]]] = (
        defaultdict(list)
    )
    for row in archive_tdx_rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        if instrument_id:
            archive_tdx_rows_by_instrument[instrument_id].append(row)
    return archive_tdx_rows_by_instrument


def prepare_factor_cninfo_rows(
    cninfo_rows: Sequence[Mapping[str, Any]],
    *,
    resolved_date_evidence: Mapping[str, Mapping[str, Any]],
    resolved_term_overlays: Mapping[str, Mapping[str, Any]],
    archive_tdx_rows_by_instrument: Mapping[str, Sequence[Mapping[str, Any]]],
    listed_date_by_instrument: Mapping[str, Optional[date]],
    normalized_start: date,
    normalized_end: date,
    field_tolerance: float,
    match_cninfo_archive_tdx_date: Any,
) -> Dict[str, Any]:
    """Merge resolved effective dates, economic terms, and exclusions into CNInfo rows."""
    factor_cninfo_rows: List[Dict[str, Any]] = []
    cninfo_replacement_extra_keys: set[Tuple[str, date]] = set()
    cninfo_cleanup_source_event_keys: set[str] = set()
    resolved_outside_range = 0
    deferred_future_missing_ex_date = 0

    economic_field_names = (
        "cash_dividend_per_share",
        "bonus_shares_per_share",
        "capitalization_shares_per_share",
        "rights_shares_per_share",
        "rights_price",
    )
    zero_placeholder_statuses = {
        "partial_missing_fields",
        "partial_missing_economic_fields",
        "partial_zero_effect",
    }

    for row in cninfo_rows:
        event_key = str(row.get("source_event_key") or "")
        resolved = resolved_date_evidence.get(event_key)
        resolved_terms = resolved_term_overlays.get(event_key) or {}
        resolved_date = (
            date_from_any(resolved.get("effective_date")) if resolved else None
        )
        merged_row = dict(row)
        instrument_id = str(row.get("instrument_id") or "")
        resolution_state = str(
            row.get("resolution_state") or ""
        ).strip().lower()
        raw_source_date = date_from_any(row.get("ex_date"))
        historical_date_match: Dict[str, Any] = {}
        archive_date_reference = False
        if (
            resolution_state == "official_archive_unavailable"
            and resolved_date is None
            and raw_source_date is None
        ):
            historical_date_match = match_cninfo_archive_tdx_date(
                row,
                archive_tdx_rows_by_instrument.get(instrument_id, ()),
                field_tolerance=max(0.0, float(field_tolerance)),
            )
            if historical_date_match.get("matched"):
                resolved_date = date_from_any(
                    historical_date_match.get("effective_date")
                )
                archive_date_reference = resolved_date is not None

        reviewed_fields = {
            str(item)
            for item in (resolved_terms.get("resolved_fields") or [])
            if str(item) in economic_field_names
        }
        quality_status = str(row.get("quality_status") or "")
        applied_economic_fields = []
        factor_effect = str(
            resolved_terms.get("factor_effect") or "normal"
        ).strip().lower()
        factor_exclusion_reason: Optional[str] = None
        if resolution_state in {
            "archive_gap_ignored",
            "non_effective",
            "pre_listing",
            "scope_mismatch",
            "superseded",
        }:
            factor_effect = "none"
            factor_exclusion_reason = (
                "pre_listing_corporate_action"
                if resolution_state == "pre_listing"
                else f"resolution_state:{resolution_state}"
            )
        factor_override = resolved_terms.get("factor_override")
        authoritative_override = bool(
            resolved_terms.get("authoritative_override")
        )
        operator_date_override = bool(
            resolved
            and resolved.get("evidence_source")
            in {
                "cninfo_tdx_xdxr_operator_review",
                "cninfo_operator_attestation",
            }
        )
        authoritative_effective_date = bool(
            resolved_date is not None
            and (
                authoritative_override
                or operator_date_override
                or archive_date_reference
            )
        )
        selected_source_date = (
            resolved_date
            if authoritative_effective_date
            else date_from_any(row.get("ex_date")) or resolved_date
        )
        listed_date = listed_date_by_instrument.get(instrument_id)
        if (
            selected_source_date is not None
            and listed_date is not None
            and selected_source_date < listed_date
        ):
            factor_effect = "none"
            factor_exclusion_reason = "pre_listing_corporate_action"
        historical_gap_reason: Optional[str] = None
        if (
            resolution_state == "official_archive_unavailable"
            and selected_source_date is None
        ):
            historical_gap_reason = str(
                historical_date_match.get("reason")
                or "official_archive_unavailable_without_date_match"
            )
        if (
            authoritative_effective_date
            and raw_source_date is not None
            and raw_source_date != selected_source_date
            and normalized_start <= raw_source_date <= normalized_end
        ):
            cninfo_replacement_extra_keys.add(
                (str(row.get("instrument_id") or ""), raw_source_date)
            )
        if (
            selected_source_date is not None
            and not normalized_start <= selected_source_date <= normalized_end
        ):
            resolved_outside_range += 1
            continue
        if selected_source_date is None and factor_effect != "none":
            record_date = date_from_any(row.get("record_date"))
            announcement_date = date_from_any(row.get("announcement_date"))
            future_anchor_date = (
                record_date if record_date is not None else announcement_date
            )
            if (
                future_anchor_date is not None
                and future_anchor_date > normalized_end
            ):
                deferred_future_missing_ex_date += 1
                continue
        if authoritative_effective_date or factor_effect == "none":
            cninfo_cleanup_source_event_keys.add(event_key)
        if factor_effect == "none":
            for excluded_date in (raw_source_date, selected_source_date):
                if excluded_date is not None:
                    cninfo_replacement_extra_keys.add(
                        (str(row.get("instrument_id") or ""), excluded_date)
                    )
        for field_name in economic_field_names:
            reviewed_value = resolved_terms.get(field_name)
            if field_name not in reviewed_fields or reviewed_value is None:
                continue
            current_value = merged_row.get(field_name)
            current_is_placeholder = False
            if quality_status in zero_placeholder_statuses:
                try:
                    current_is_placeholder = (
                        current_value is not None and float(current_value) <= 0
                    )
                except (TypeError, ValueError):
                    current_is_placeholder = True
            if (
                authoritative_override
                or current_value is None
                or current_is_placeholder
            ):
                merged_row[field_name] = reviewed_value
                applied_economic_fields.append(field_name)
        factor_cninfo_rows.append(
            {
                **merged_row,
                "resolved_effective_date": resolved_date,
                "resolved_date_basis": (
                    historical_date_match.get("date_basis")
                    if archive_date_reference
                    else resolved.get("date_basis") if resolved else None
                ),
                "resolved_evidence_source": (
                    "tdx_xdxr_archive_date_reference"
                    if archive_date_reference
                    else resolved.get("evidence_source") if resolved else None
                ),
                "resolved_evidence_key": (
                    (
                        "tdx_xdxr:"
                        + str(
                            (
                                historical_date_match.get("selected_tdx_event")
                                or {}
                            ).get("tdx_id")
                            or historical_date_match.get("effective_date")
                        )
                    )
                    if archive_date_reference
                    else resolved.get("evidence_key") if resolved else None
                ),
                "resolved_economic_terms": bool(applied_economic_fields),
                "resolved_economic_fields": applied_economic_fields,
                "resolved_factor_effect": factor_effect,
                "resolved_factor_override": factor_override,
                "resolved_date_authoritative": authoritative_effective_date,
                "resolved_authoritative_override": authoritative_override,
                "factor_exclusion_reason": factor_exclusion_reason,
                "historical_gap_reason": historical_gap_reason,
                "historical_date_match": (historical_date_match or None),
                "resolution_state": resolution_state or None,
                "listed_date": listed_date,
            }
        )

    return {
        "factor_cninfo_rows": factor_cninfo_rows,
        "cninfo_replacement_extra_keys": cninfo_replacement_extra_keys,
        "cninfo_cleanup_source_event_keys": cninfo_cleanup_source_event_keys,
        "resolved_outside_range": resolved_outside_range,
        "deferred_future_missing_ex_date": deferred_future_missing_ex_date,
    }


def has_positive_legacy_values(row: Mapping[str, Any]) -> bool:
    """Return True if factor and cumulative_factor are finite and strictly positive."""
    try:
        factor = float(row.get("factor"))
        cumulative = float(row.get("cumulative_factor"))
    except (TypeError, ValueError):
        return False
    return (
        math.isfinite(factor)
        and factor > 0
        and math.isfinite(cumulative)
        and cumulative > 0
    )


def extract_special_event_dates(
    factor_cninfo_rows: Sequence[Mapping[str, Any]],
) -> Dict[str, List[date]]:
    """Collect effective dates of approved asymmetric/operator override events."""
    special_event_dates_by_instrument: Dict[str, List[date]] = defaultdict(list)
    for row in factor_cninfo_rows:
        raw_payload = row.get("review_payload_json")
        try:
            review_payload = (
                json.loads(raw_payload)
                if isinstance(raw_payload, str)
                else dict(raw_payload or {})
            )
        except (TypeError, ValueError, json.JSONDecodeError):
            review_payload = {}
        classification = str(
            review_payload.get("approval_classification") or ""
        ).strip().lower()
        resolution_policy = str(
            review_payload.get("resolution_policy") or ""
        ).strip().lower()
        if (
            classification != "approved_asymmetric"
            and not (
                classification == "approved_cninfo_operator"
                and resolution_policy
                == "cninfo_operator_attested_passthrough_v1"
            )
            and "asymmetric" not in resolution_policy
        ):
            continue
        effective_date = date_from_any(
            row.get("resolved_effective_date")
        ) or date_from_any(row.get("ex_date"))
        instrument_id = str(row.get("instrument_id") or "").strip()
        if instrument_id and effective_date is not None:
            special_event_dates_by_instrument[instrument_id].append(
                effective_date
            )
    return special_event_dates_by_instrument


def compute_endpoint_and_tdx_coverage(
    *,
    target_ids: Sequence[str],
    exchange_by_instrument: Mapping[str, str],
    lifecycle_bounds_by_instrument: Mapping[str, Mapping[str, Any]],
    endpoint_status_rows: Sequence[Mapping[str, Any]],
    tdx_endpoint_status_rows: Sequence[Mapping[str, Any]],
    cninfo_path: Mapping[str, Any],
    tdx_path: Mapping[str, Any],
    cninfo_supported_exchanges: Any,
    evaluate_coverage_intervals: Any,
    sample_limit: int,
) -> Dict[str, Any]:
    """Evaluate per-instrument CNInfo endpoint and TDX coverage intervals."""
    endpoint_rows_by_profile: Dict[Tuple[str, str], List[Dict[str, Any]]] = (
        defaultdict(list)
    )
    for row in endpoint_status_rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        source_profile = str(row.get("source_profile") or "").strip()
        if not instrument_id or not source_profile:
            continue
        endpoint_rows_by_profile[(instrument_id, source_profile)].append(
            dict(row)
        )

    required_profiles = {"cninfo_dividend", "cninfo_allotment"}
    endpoint_incomplete_ids: set[str] = set()
    cninfo_covered_ids: set[str] = set()
    cninfo_lifecycle_anchor_covered_ids: set[str] = set()
    missing_profile_samples: List[Dict[str, Any]] = []
    cninfo_pending_ids = {
        str(item.get("instrument_id"))
        for item in [
            *cninfo_path["pending"],
            *cninfo_path.get("historical_gaps", []),
        ]
        if item.get("instrument_id")
    }
    for instrument_id in target_ids:
        if (
            exchange_by_instrument.get(instrument_id)
            not in cninfo_supported_exchanges
        ):
            continue
        lifecycle = lifecycle_bounds_by_instrument[instrument_id]
        lifecycle_start = lifecycle["start_date"]
        lifecycle_end = lifecycle["end_date"]
        if lifecycle_end < lifecycle_start:
            cninfo_covered_ids.add(instrument_id)
            continue
        incomplete_profiles = []
        lifecycle_anchor_covered = True
        for source_profile in sorted(required_profiles):
            rows = endpoint_rows_by_profile.get(
                (instrument_id, source_profile), []
            )
            accepted_statuses = {
                "complete_with_events",
                "complete_no_events",
            }
            if instrument_id not in cninfo_pending_ids:
                accepted_statuses.add("partial_missing_fields")
            anchor_coverage = evaluate_coverage_intervals(
                rows,
                start_date=lifecycle_start,
                end_date=lifecycle_start,
                accepted_statuses=accepted_statuses,
            )
            if not anchor_coverage["covered"]:
                lifecycle_anchor_covered = False
            coverage = evaluate_coverage_intervals(
                rows,
                start_date=lifecycle_start,
                end_date=lifecycle_end,
                accepted_statuses=accepted_statuses,
            )
            if coverage["covered"]:
                continue
            incomplete_profiles.append(source_profile)
            if len(missing_profile_samples) < sample_limit:
                missing_profile_samples.append(
                    {
                        "instrument_id": instrument_id,
                        "source_profile": source_profile,
                        "lifecycle_start_date": lifecycle_start.isoformat(),
                        "lifecycle_end_date": lifecycle_end.isoformat(),
                        "reason": (
                            "missing_cninfo_endpoint_status"
                            if not rows
                            else "incomplete_cninfo_endpoint_coverage"
                        ),
                        "status_rows": len(rows),
                        "coverage_gaps": [
                            {
                                "start_date": item["start_date"].isoformat(),
                                "end_date": item["end_date"].isoformat(),
                            }
                            for item in coverage["gaps"]
                        ],
                    }
                )
        if lifecycle_anchor_covered:
            cninfo_lifecycle_anchor_covered_ids.add(instrument_id)
        if incomplete_profiles:
            endpoint_incomplete_ids.add(instrument_id)
        else:
            cninfo_covered_ids.add(instrument_id)

    tdx_rows_by_instrument: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in tdx_endpoint_status_rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        if not instrument_id:
            continue
        tdx_rows_by_instrument[instrument_id].append(dict(row))
    tdx_covered_ids: set[str] = set()
    tdx_coverage_gap_samples: List[Dict[str, Any]] = []
    for instrument_id in target_ids:
        lifecycle = lifecycle_bounds_by_instrument[instrument_id]
        lifecycle_start = lifecycle["start_date"]
        lifecycle_end = lifecycle["end_date"]
        if lifecycle_end < lifecycle_start:
            tdx_covered_ids.add(instrument_id)
            continue
        coverage = evaluate_coverage_intervals(
            tdx_rows_by_instrument.get(instrument_id, []),
            start_date=lifecycle_start,
            end_date=lifecycle_end,
            accepted_statuses={
                "complete_with_events",
                "complete_no_events",
            },
        )
        if coverage["covered"]:
            tdx_covered_ids.add(instrument_id)
        elif len(tdx_coverage_gap_samples) < sample_limit:
            tdx_coverage_gap_samples.append(
                {
                    "instrument_id": instrument_id,
                    "lifecycle_start_date": lifecycle_start.isoformat(),
                    "lifecycle_end_date": lifecycle_end.isoformat(),
                    "coverage_gaps": [
                        {
                            "start_date": item["start_date"].isoformat(),
                            "end_date": item["end_date"].isoformat(),
                        }
                        for item in coverage["gaps"]
                    ],
                }
            )
    tdx_incomplete_ids = {
        str(item.get("instrument_id"))
        for item in tdx_path["pending"]
        if item.get("instrument_id")
    }
    return {
        "cninfo_pending_ids": cninfo_pending_ids,
        "endpoint_incomplete_ids": endpoint_incomplete_ids,
        "cninfo_covered_ids": cninfo_covered_ids,
        "cninfo_lifecycle_anchor_covered_ids": (
            cninfo_lifecycle_anchor_covered_ids
        ),
        "missing_profile_samples": missing_profile_samples,
        "tdx_covered_ids": tdx_covered_ids,
        "tdx_coverage_gap_samples": tdx_coverage_gap_samples,
        "tdx_incomplete_ids": tdx_incomplete_ids,
    }


def build_cninfo_rebuild_result_payload(
    *,
    result_status: str,
    dry_run: bool,
    normalized_start: date,
    normalized_end: date,
    normalized_exchanges: List[str],
    requested_ids: set[str],
    build_canonical: bool,
    normalized_series_version: str,
    normalized_selection_mode: str,
    field_tolerance: float,
    factor_relative_tolerance: float,
    sample_limit: int,
    target_ids: Sequence[str],
    cninfo_rows: Sequence[Mapping[str, Any]],
    tdx_rows: Sequence[Mapping[str, Any]],
    legacy_selection_rows: Sequence[Mapping[str, Any]],
    legacy_rows: Sequence[Mapping[str, Any]],
    composite_path_eligible_ids: Sequence[str],
    composite_path_diagnostics: Mapping[str, Mapping[str, Any]],
    legacy_invalid_rows: Sequence[Mapping[str, Any]],
    reviewed_source_overrides: Mapping[str, Any],
    resolved_date_evidence: Mapping[str, Any],
    resolved_outside_range: int,
    deferred_future_missing_ex_date: int,
    cninfo_path: Mapping[str, Any],
    tdx_path: Mapping[str, Any],
    reconciliation: Mapping[str, Any],
    comparisons: Mapping[str, Any],
    benchmark: Mapping[str, Any],
    candidate_summary: Mapping[str, Any],
    overall_completeness: Mapping[str, Any],
    source_completeness: Mapping[str, Any],
    staging_version: str,
    write_result: Mapping[str, Any],
) -> Dict[str, Any]:
    """Assemble the exact legacy return payload for CNInfo-primary rebuild."""
    return {
        "status": result_status,
        "operation": "a_share_cninfo_adjustment_factor_rebuild",
        "dry_run": bool(dry_run),
        "production_isolation": True,
        "parameters": {
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "exchanges": normalized_exchanges,
            "instrument_ids": sorted(requested_ids),
            "build_canonical": bool(build_canonical),
            "series_version": normalized_series_version,
            "source_selection_mode": normalized_selection_mode,
            "field_tolerance": max(0.0, float(field_tolerance)),
            "factor_relative_tolerance": max(
                0.0, float(factor_relative_tolerance)
            ),
        },
        "universe": {"instrument_count": len(target_ids)},
        "source_events": {
            "cninfo_rows": len(cninfo_rows),
            "tdx_rows": len(tdx_rows),
            "baostock_sina_factor_rows": len(legacy_selection_rows),
            "baostock_sina_raw_rows_through_end": len(legacy_rows),
            "baostock_sina_instruments": len(composite_path_eligible_ids),
            "baostock_sina_event_completeness": "not_asserted",
            "baostock_sina_path_qualification_samples": [
                {
                    "instrument_id": instrument_id,
                    **composite_path_diagnostics[instrument_id],
                }
                for instrument_id in sorted(composite_path_diagnostics)[
                    :sample_limit
                ]
            ],
            "baostock_sina_normalization_failure_rows": len(legacy_invalid_rows),
            "baostock_sina_normalization_failure_samples": [
                {
                    "instrument_id": row.get("instrument_id"),
                    "ex_date": (
                        parsed.isoformat()
                        if (parsed := date_from_any(row.get("ex_date")))
                        is not None
                        else None
                    ),
                    "upstream_source": row.get("upstream_source"),
                    "normalization_method": row.get(
                        "composite_normalization_method"
                    ),
                }
                for row in legacy_invalid_rows[:sample_limit]
            ],
            "baostock_sina_basis_conflict_rows": sum(
                bool(row.get("composite_basis_conflict"))
                for row in legacy_selection_rows
            ),
            "baostock_sina_basis_conflict_samples": [
                {
                    "instrument_id": row.get("instrument_id"),
                    "ex_date": (
                        parsed.isoformat()
                        if (parsed := date_from_any(row.get("ex_date")))
                        is not None
                        else None
                    ),
                    "upstream_source": row.get("upstream_source"),
                    "provider_cumulative_factor": row.get(
                        "provider_cumulative_factor"
                    ),
                    "cumulative_ratio": row.get("composite_cumulative_ratio"),
                    "stored_factor": row.get("composite_stored_factor"),
                    "selected_factor": row.get("normalized_factor"),
                }
                for row in legacy_selection_rows
                if row.get("composite_basis_conflict")
            ][:sample_limit],
            "reviewed_source_override_catalog_version": (
                next(iter(reviewed_source_overrides.values())).catalog_version
                if reviewed_source_overrides
                else None
            ),
            "reviewed_source_override_count": len(reviewed_source_overrides),
            "resolved_effective_date_events": len(resolved_date_evidence),
            "resolved_effective_dates_outside_range": resolved_outside_range,
            "deferred_future_missing_ex_date_events": (
                deferred_future_missing_ex_date
            ),
        },
        "cninfo_path": {
            "derived_events": len(cninfo_path["events"]),
            "pending_count": len(cninfo_path["pending"]),
            "pending_instrument_ids": sorted(
                {
                    str(item.get("instrument_id") or "").strip()
                    for item in [
                        *cninfo_path["pending"],
                        *cninfo_path.get("historical_gaps", []),
                    ]
                    if str(item.get("instrument_id") or "").strip()
                }
            ),
            "pending": cninfo_path["pending"][:sample_limit],
            "excluded_no_effect_count": len(
                cninfo_path.get("excluded_no_effect") or []
            ),
            "excluded_no_effect": (
                cninfo_path.get("excluded_no_effect") or []
            )[:sample_limit],
            "historical_gap_count": len(
                cninfo_path.get("historical_gaps") or []
            ),
            "historical_gaps": (cninfo_path.get("historical_gaps") or [])[
                :sample_limit
            ],
        },
        "tdx_path": {
            "derived_events": len(tdx_path["events"]),
            "pending_count": len(tdx_path["pending"]),
            "pending_instrument_ids": sorted(
                {
                    str(item.get("instrument_id") or "").strip()
                    for item in tdx_path["pending"]
                    if str(item.get("instrument_id") or "").strip()
                }
            ),
            "pending": tdx_path["pending"][:sample_limit],
            "excluded_terminal_count": len(
                tdx_path.get("excluded_terminal") or []
            ),
            "excluded_terminal": (tdx_path.get("excluded_terminal") or [])[
                :sample_limit
            ],
        },
        "reconciliation": reconciliation,
        "comparisons": comparisons,
        "benchmark": benchmark,
        "source_selection": {
            "status": candidate_summary.get(
                "source_selection_status",
                normalized_selection_mode,
            ),
            "selected_primary_source": (
                "per_continuity_segment"
                if normalized_selection_mode == "three_source"
                and build_canonical
                else None
            ),
            "selection_counts": candidate_summary.get("selection_counts", {}),
            "confidence_counts": candidate_summary.get("confidence_counts", {}),
            "agreement_counts": candidate_summary.get("agreement_counts", {}),
        },
        "overall_completeness": overall_completeness,
        "source_completeness": source_completeness,
        "candidate": {
            **candidate_summary,
            "staging_series_version": (
                staging_version if build_canonical else None
            ),
            "promotion_eligible": bool(
                candidate_summary.get("candidate_promotion_eligible")
            ),
            "promoted": False,
        },
        "write_result": write_result,
    }
