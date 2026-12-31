"""CNInfo daily candidate discovery and announcement scan governance.

Migrates verbatim from ``data_manager.py``:
- ``_load_cninfo_daily_retry_instrument_ids`` (L20672-20715)
- ``_load_cninfo_daily_event_instrument_ids`` (L20717-20766)
- ``_load_daily_factor_cutoff_deferred_instrument_ids`` (L20768-20926)
- ``_scan_cninfo_daily_announcement_activity`` (L20928-21475)
- ``_persist_cninfo_daily_announcement_activity`` (L21477-21616)
- ``discover_a_share_cninfo_daily_candidates`` (L21618-21803)
- ``_load_cninfo_daily_semantic_events`` (L21805-21844)
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter, defaultdict
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set

from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.cninfo_daily_discovery")


async def load_cninfo_daily_retry_instrument_ids(
    service: Any,
    instrument_ids: List[str],
) -> Dict[str, List[str]]:
    """Return active instruments and CNInfo profiles whose latest attempt failed."""
    retry_profiles: Dict[str, Set[str]] = defaultdict(set)
    for offset in range(0, len(instrument_ids), 400):
        chunk = instrument_ids[offset: offset + 400]
        if not chunk:
            continue
        placeholders = ", ".join(
            f":retry_instrument_{index}" for index in range(len(chunk))
        )
        params = {
            f"retry_instrument_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        rows = await service.db_ops.execute_read_query(
            f"""
            SELECT instrument_id, source_profile, coverage_status
            FROM (
                SELECT instrument_id, source_profile, coverage_status,
                       ROW_NUMBER() OVER (
                           PARTITION BY instrument_id, source_profile
                           ORDER BY last_attempt_at DESC
                       ) AS attempt_rank
                FROM corporate_action_instrument_status
                WHERE source = 'cninfo'
                  AND instrument_id IN ({placeholders})
            )
            WHERE attempt_rank = 1
              AND coverage_status = 'indeterminate'
            """,
            params,
        )
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "").strip()
            source_profile = str(row.get("source_profile") or "").strip()
            if instrument_id and source_profile:
                retry_profiles[instrument_id].add(source_profile)
    return {
        instrument_id: sorted(profiles)
        for instrument_id, profiles in sorted(retry_profiles.items())
    }


async def load_cninfo_daily_event_instrument_ids(
    service: Any,
    instrument_ids: List[str],
    *,
    start_date: date,
    end_date: date,
) -> Dict[str, List[str]]:
    """Return active instruments and profiles with action dates near this run."""
    event_profiles: Dict[str, Set[str]] = defaultdict(set)
    for offset in range(0, len(instrument_ids), 400):
        chunk = instrument_ids[offset: offset + 400]
        if not chunk:
            continue
        placeholders = ", ".join(
            f":event_instrument_{index}" for index in range(len(chunk))
        )
        params: Dict[str, Any] = {
            f"event_instrument_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        params.update({
            "event_start_date": start_date.isoformat(),
            "event_end_date": end_date.isoformat(),
        })
        rows = await service.db_ops.execute_read_query(
            f"""
            SELECT DISTINCT instrument_id, source_profile
            FROM corporate_action_observations
            WHERE source = 'cninfo'
              AND is_current = 1
              AND instrument_id IN ({placeholders})
              AND (
                    date(announcement_date) BETWEEN :event_start_date AND :event_end_date
                 OR date(record_date) BETWEEN :event_start_date AND :event_end_date
                 OR date(ex_date) BETWEEN :event_start_date AND :event_end_date
                 OR date(pay_date) BETWEEN :event_start_date AND :event_end_date
                 OR date(share_arrival_date) BETWEEN :event_start_date AND :event_end_date
              )
            """,
            params,
        )
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "").strip()
            source_profile = str(row.get("source_profile") or "").strip()
            if instrument_id and source_profile:
                event_profiles[instrument_id].add(source_profile)
    return {
        instrument_id: sorted(profiles)
        for instrument_id, profiles in sorted(event_profiles.items())
    }


async def load_daily_factor_cutoff_deferred_instrument_ids(
    service: Any,
    instrument_ids: List[str],
    *,
    cutoff_date: date,
    end_date: date,
) -> List[str]:
    """Return source events that are newer than the completed quote cutoff."""
    if cutoff_date >= end_date:
        return []
    from database.operations import (
        GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
    )
    deferred_ids: Set[str] = set()
    for offset in range(0, len(instrument_ids), 400):
        chunk = instrument_ids[offset: offset + 400]
        if not chunk:
            continue
        placeholders = ", ".join(
            f":cutoff_instrument_{index}" for index in range(len(chunk))
        )
        params: Dict[str, Any] = {
            f"cutoff_instrument_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        params.update({
            "cutoff_date": cutoff_date.isoformat(),
            "cutoff_end_date": end_date.isoformat(),
        })
        evidence_source_placeholders = ", ".join(
            f":cutoff_evidence_source_{index}"
            for index, _ in enumerate(
                GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
            )
        )
        params.update({
            f"cutoff_evidence_source_{index}": evidence_source
            for index, evidence_source in enumerate(
                GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
            )
        })
        rows = await service.db_ops.execute_read_query(
            f"""
            SELECT DISTINCT instrument_id
            FROM (
                SELECT instrument_id
                FROM corporate_action_observations
                WHERE source = 'cninfo'
                  AND is_current = 1
                  AND instrument_id IN ({placeholders})
                  AND date(ex_date) > :cutoff_date
                  AND date(ex_date) <= :cutoff_end_date
                UNION
                SELECT observation.instrument_id
                FROM corporate_action_observations AS observation
                LEFT JOIN corporate_action_resolution_states AS state
                  ON state.source_event_key = observation.source_event_key
                WHERE observation.source = 'cninfo'
                  AND observation.is_current = 1
                  AND observation.instrument_id IN ({placeholders})
                  AND observation.ex_date IS NULL
                  AND state.resolved_effective_date IS NULL
                  AND COALESCE(LOWER(state.resolution_state), '') NOT IN (
                      'archive_gap_ignored',
                      'non_effective',
                      'pre_listing',
                      'scope_mismatch',
                      'superseded'
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM corporate_action_resolved_terms AS terms
                      WHERE terms.source_event_key
                            = observation.source_event_key
                        AND terms.is_active = 1
                        AND LOWER(
                            COALESCE(
                                json_extract(
                                    terms.evidence_json,
                                    '$.factor_effect'
                                ),
                                ''
                            )
                        ) = 'none'
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM corporate_action_effective_date_evidence
                           AS resolved_ev
                      WHERE resolved_ev.instrument_id
                            = observation.instrument_id
                        AND resolved_ev.source_event_key
                            = observation.source_event_key
                        AND resolved_ev.observation_source = 'cninfo'
                        AND resolved_ev.resolution_status = 'resolved'
                        AND resolved_ev.effective_date IS NOT NULL
                        AND resolved_ev.evidence_source IN (
                            {evidence_source_placeholders}
                        )
                  )
                  AND (
                        (
                            observation.record_date IS NOT NULL
                            AND date(observation.record_date) > :cutoff_date
                        )
                        OR (
                            observation.record_date IS NULL
                            AND observation.announcement_date IS NOT NULL
                            AND date(observation.announcement_date)
                                > :cutoff_date
                        )
                  )
                  AND (
                        (
                            observation.announcement_date IS NOT NULL
                            AND date(observation.announcement_date)
                                <= :cutoff_end_date
                        )
                        OR (
                            observation.record_date IS NOT NULL
                            AND date(observation.record_date)
                                <= :cutoff_end_date
                        )
                  )
                UNION
                SELECT instrument_id
                FROM corporate_action_resolution_states
                WHERE instrument_id IN ({placeholders})
                  AND date(resolved_effective_date) > :cutoff_date
                  AND date(resolved_effective_date) <= :cutoff_end_date
                UNION
                SELECT evidence.instrument_id
                FROM corporate_action_effective_date_evidence AS evidence
                JOIN corporate_action_observations AS observation
                  ON observation.instrument_id = evidence.instrument_id
                 AND observation.source_event_key = evidence.source_event_key
                WHERE observation.source = 'cninfo'
                  AND observation.is_current = 1
                  AND evidence.observation_source = 'cninfo'
                  AND evidence.resolution_status = 'resolved'
                  AND evidence.evidence_source IN (
                      {evidence_source_placeholders}
                  )
                  AND evidence.instrument_id IN ({placeholders})
                  AND date(evidence.effective_date) > :cutoff_date
                  AND date(evidence.effective_date) <= :cutoff_end_date
                UNION
                SELECT instrument_id
                FROM adjustment_factors_tdx
                WHERE instrument_id IN ({placeholders})
                  AND date(ex_date) > :cutoff_date
                  AND date(ex_date) <= :cutoff_end_date
            )
            """,
            params,
        )
        deferred_ids.update(
            str(row.get("instrument_id") or "").strip()
            for row in rows
            if row.get("instrument_id")
        )
    return sorted(deferred_ids)


async def scan_cninfo_daily_announcement_activity(
    service: Any,
    *,
    active_instruments: Dict[str, Dict[str, str]],
    exchanges: List[str],
    start_date: date,
    end_date: date,
    run_at: Optional[datetime] = None,
    overlap_days: int,
    page_size: int,
    max_pages: int,
    request_interval_seconds: float,
    resume_from_watermark: bool = True,
) -> Dict[str, Any]:
    """Scan market-wide announcement activity without semantic blocking.

    Windows wider than ``MAX_ANNOUNCEMENT_SCAN_CHUNK_DAYS`` are replayed
    as consecutive pagination-safe chunks per exchange; pass
    ``resume_from_watermark=False`` for historical catch-up runs so
    chunks re-scan announcements already consumed by the watermark.
    """
    from data_sources.cninfo_corporate_action_incremental import (
        DAILY_TITLE_TRIGGER_POLICY_VERSION,
        build_symbol_index,
        classify_daily_corporate_action_title,
        iter_announcement_scan_chunks,
    )
    from data_sources.cninfo_non_xdxr_announcements import (
        POLICY_VERSION as NON_XDXR_DECISION_POLICY_VERSION,
        resolve_non_xdxr_announcement_decision,
    )
    from research.announcements import (
        AnnouncementQuery,
        AnnouncementScope,
        ProviderCursor,
    )

    storage = service._require_research_storage(initialize_if_missing=True)
    acquisition_service = service._build_official_announcement_acquisition_service(
        request_interval_seconds=request_interval_seconds,
    )
    symbol_index = build_symbol_index(active_instruments)
    announcement_ids: Set[str] = set()
    announcement_profiles_by_instrument: Dict[str, Set[str]] = defaultdict(set)
    deferred_announcement_ids: Set[str] = set()
    deferred_factor_ids: Set[str] = set()
    deferred_special_announcements_by_instrument: Dict[
        str, List[Dict[str, Any]]
    ] = defaultdict(list)
    deferred_semantic_event_keys_by_instrument: Dict[
        str, Set[str]
    ] = defaultdict(set)
    announcement_xdxr_cases_by_id: Dict[str, Dict[str, Any]] = {}
    matched_records_by_exchange: Dict[str, List[Any]] = defaultdict(list)
    matched_instruments_by_record: Dict[str, Set[str]] = defaultdict(set)
    seen_announcement_keys: Set[str] = set()
    route_results: Dict[str, Any] = {}
    errors: List[str] = []
    pages_scanned = 0
    announcements_seen = 0
    title_records_evaluated = 0
    title_records_selected = 0
    title_filter_reasons: Counter[str] = Counter()
    carryover_revalidation: Counter[str] = Counter()
    operator_decision_counts: Counter[str] = Counter()
    operator_decision_samples: List[Dict[str, Any]] = []
    normalized_run_at = run_at or get_shanghai_time()
    if normalized_run_at.tzinfo is None:
        normalized_run_at = normalized_run_at.replace(
            tzinfo=get_shanghai_time().tzinfo
        )

    # The span start folds the overlap in once at span level; individual
    # chunk scopes partition the span without re-applying it.
    scan_span_start = start_date - timedelta(days=max(0, int(overlap_days)))
    for exchange in exchanges:
        scan_chunks = iter_announcement_scan_chunks(
            scan_span_start,
            end_date,
        )
        stream_scope = AnnouncementScope(
            exchange=exchange,
            market=exchange,
            start_date=scan_span_start.isoformat(),
            end_date=end_date.isoformat(),
            page_size=max(1, int(page_size)),
            max_pages=max(1, int(max_pages)),
            overlap_days=max(0, int(overlap_days)),
            source_options={"adaptive_pagination": True},
        )
        state = storage.get_announcement_scan_state(
            purpose_key="a_share_cninfo_corporate_action_daily_sync",
            source="cninfo",
            scope_key=stream_scope.scope_key,
        )
        # scope_key is date-independent, so every chunk of one exchange
        # stream shares a single committed watermark. Nightly runs resume
        # from it; historical catch-up replays pass
        # resume_from_watermark=False so already-consumed announcements
        # inside the requested range are re-scanned, and yesterday's
        # pending carryover is left for the next nightly run.
        if resume_from_watermark and state and state.get("committed_cursor"):
            cursor = state["committed_cursor"]
            stream_scope = replace(
                stream_scope,
                cursor=ProviderCursor(
                    kind=str(cursor["kind"]),
                    value=str(cursor["value"]),
                ),
            )
        records_published_after_run_at = 0
        if resume_from_watermark and state:
            state_metadata = state.get("metadata") or {}
            for case in state_metadata.get("announcement_xdxr_cases") or ():
                if not isinstance(case, Mapping):
                    continue
                case_id = str(case.get("case_id") or "").strip()
                instrument_id = str(case.get("instrument_id") or "").strip()
                if (
                    case_id
                    and instrument_id in active_instruments
                ):
                    announcement_xdxr_cases_by_id[case_id] = dict(case)
            deferred_factor_ids.update(
                str(item).strip()
                for item in state_metadata.get(
                    "pending_factor_instrument_ids", []
                )
                if str(item).strip()
            )
            state_semantic_event_keys: Dict[str, Set[str]] = {}
            for instrument_id, event_keys in (
                state_metadata.get(
                    "pending_semantic_event_keys_by_instrument", {}
                )
                or {}
            ).items():
                normalized_instrument_id = str(
                    instrument_id or ""
                ).strip()
                if normalized_instrument_id not in active_instruments:
                    continue
                normalized_event_keys = {
                    str(item).strip()
                    for item in event_keys or ()
                    if str(item).strip()
                }
                state_semantic_event_keys[
                    normalized_instrument_id
                ] = normalized_event_keys
                deferred_semantic_event_keys_by_instrument[
                    normalized_instrument_id
                ].update(normalized_event_keys)
            special_instruments = set()
            retained_special_instruments = set()
            for instrument_id, announcements in (
                state_metadata.get(
                    "pending_special_announcements_by_instrument", {}
                ) or {}
            ).items():
                normalized_instrument_id = str(instrument_id or "").strip()
                if normalized_instrument_id not in active_instruments:
                    continue
                special_instruments.add(normalized_instrument_id)
                carried_announcements = list(announcements or ())
                if not carried_announcements:
                    carryover_revalidation[
                        "retained_missing_announcement"
                    ] += 1
                    retained_special_instruments.add(
                        normalized_instrument_id
                    )
                for item in carried_announcements:
                    if not isinstance(item, Mapping):
                        carryover_revalidation[
                            "retained_invalid_announcement"
                        ] += 1
                        retained_special_instruments.add(
                            normalized_instrument_id
                        )
                        continue
                    carried_item = dict(item)
                    title = str(carried_item.get("title") or "").strip()
                    carryover_revalidation["evaluated"] += 1
                    operator_decision = (
                        resolve_non_xdxr_announcement_decision(
                            announcement_key=carried_item.get(
                                "announcement_key"
                            ),
                            instrument_id=normalized_instrument_id,
                            title=title,
                        )
                    )
                    if operator_decision["matched"]:
                        carryover_revalidation["excluded"] += 1
                        carryover_revalidation[
                            "excluded:operator_verified_non_xdxr"
                        ] += 1
                        operator_decision_counts[
                            "carryover_excluded"
                        ] += 1
                        if len(operator_decision_samples) < 20:
                            operator_decision_samples.append({
                                "announcement_key": carried_item.get(
                                    "announcement_key"
                                ),
                                "instrument_id": normalized_instrument_id,
                                "reason": operator_decision["reason"],
                            })
                        continue
                    if operator_decision["decision_found"]:
                        operator_decision_counts[
                            "identity_mismatch"
                        ] += 1
                        if len(operator_decision_samples) < 20:
                            operator_decision_samples.append({
                                "announcement_key": carried_item.get(
                                    "announcement_key"
                                ),
                                "instrument_id": normalized_instrument_id,
                                "reason": operator_decision["reason"],
                                "mismatches": operator_decision[
                                    "mismatches"
                                ],
                            })
                    if not title:
                        carryover_revalidation["retained_missing_title"] += 1
                        retained_special_instruments.add(
                            normalized_instrument_id
                        )
                        deferred_special_announcements_by_instrument[
                            normalized_instrument_id
                        ].append(carried_item)
                        continue
                    decision = classify_daily_corporate_action_title(title)
                    reason = str(decision.get("reason") or "unknown")
                    if (
                        decision.get("selected")
                        and decision.get("requires_semantic_review")
                    ):
                        carryover_revalidation["retained_exceptional"] += 1
                        retained_special_instruments.add(
                            normalized_instrument_id
                        )
                        deferred_special_announcements_by_instrument[
                            normalized_instrument_id
                        ].append(carried_item)
                    elif decision.get("selected"):
                        carryover_revalidation[
                            "rerouted_structured"
                        ] += 1
                        announcement_ids.add(normalized_instrument_id)
                        announcement_profiles_by_instrument[
                            normalized_instrument_id
                        ].update(
                            str(profile).strip()
                            for profile in (
                                decision.get("source_profiles") or ()
                            )
                            if str(profile).strip()
                        )
                    elif (
                        reason.startswith("deterministic_exclusion:")
                        or bool(
                            (decision.get("prefilter") or {}).get(
                                "excluded"
                            )
                        )
                    ):
                        carryover_revalidation["excluded"] += 1
                        carryover_revalidation[f"excluded:{reason}"] += 1
                    else:
                        carryover_revalidation[
                            "retained_unclassified"
                        ] += 1
                        retained_special_instruments.add(
                            normalized_instrument_id
                        )
                        deferred_special_announcements_by_instrument[
                            normalized_instrument_id
                        ].append(carried_item)
            state_pending_reasons = {
                str(instrument_id).strip(): str(reason or "").strip()
                for instrument_id, reason in (
                    state_metadata.get("pending_candidate_reasons", {})
                    or {}
                ).items()
                if str(instrument_id).strip()
            }
            for item in state_metadata.get("pending_candidate_ids", []):
                instrument_id = str(item).strip()
                if instrument_id not in active_instruments:
                    continue
                reason = state_pending_reasons.get(instrument_id)
                obsolete_special_only = (
                    instrument_id in special_instruments
                    and instrument_id not in retained_special_instruments
                    and not state_semantic_event_keys.get(instrument_id)
                    and reason in {"", "unmatched_special_announcement"}
                )
                if obsolete_special_only:
                    carryover_revalidation[
                        "cleared_candidate_instruments"
                    ] += 1
                    continue
                deferred_announcement_ids.add(instrument_id)
        for chunk_start, chunk_end in scan_chunks:
            scope = replace(
                stream_scope,
                start_date=chunk_start.isoformat(),
                end_date=chunk_end.isoformat(),
            )
            # Single-chunk spans keep the plain exchange error labels;
            # chunked replays tag each label with its span for diagnosis.
            error_prefix = (
                exchange
                if len(scan_chunks) == 1
                else (
                    f"{exchange}"
                    f"[{chunk_start.isoformat()}..{chunk_end.isoformat()}]"
                )
            )
            route_result = await asyncio.to_thread(
                acquisition_service.acquire,
                AnnouncementQuery(
                    purpose_key="a_share_cninfo_corporate_action_daily_sync",
                    scope=scope,
                ),
            )
            route_results[exchange] = route_result
            scan_result = route_result.scan_result
            if scan_result is None:
                errors.append(f"{error_prefix}:announcement_route_returned_no_result")
                continue
            pages_scanned += int(scan_result.pages_scanned)
            announcements_seen += int(scan_result.announcements_seen)
            errors.extend(
                f"{error_prefix}:{error}" for error in scan_result.errors
            )
            if scan_result.status not in {"success", "success_empty"}:
                errors.append(
                    f"{error_prefix}:announcement_scan_{scan_result.status}"
                )
            for record in scan_result.records:
                # Chunk replays can overlap when a provider returns
                # records slightly outside the requested span; process
                # each announcement exactly once per run.
                if record.announcement_key in seen_announcement_keys:
                    continue
                seen_announcement_keys.add(record.announcement_key)
                published_at = None
                if record.published_at:
                    try:
                        published_at = datetime.fromisoformat(
                            str(record.published_at).replace("Z", "+00:00")
                        )
                    except ValueError:
                        published_at = None
                published_after_run_at = (
                    published_at is not None
                    and published_at.tzinfo is not None
                    and published_at > normalized_run_at.astimezone(timezone.utc)
                )
                if published_after_run_at:
                    records_published_after_run_at += 1
                matched_ids = {
                    symbol_index[symbol]
                    for symbol in tuple(record.symbols or ())
                    if symbol in symbol_index
                }
                if not matched_ids:
                    continue
                title_records_evaluated += 1
                if published_after_run_at:
                    title_filter_reasons["published_after_run_at"] += 1
                    continue
                eligible_ids = set()
                for instrument_id in matched_ids:
                    operator_decision = (
                        resolve_non_xdxr_announcement_decision(
                            announcement_key=record.announcement_key,
                            instrument_id=instrument_id,
                            title=record.title,
                        )
                    )
                    if operator_decision["matched"]:
                        operator_decision_counts["current_excluded"] += 1
                        if len(operator_decision_samples) < 20:
                            operator_decision_samples.append({
                                "announcement_key": record.announcement_key,
                                "instrument_id": instrument_id,
                                "reason": operator_decision["reason"],
                            })
                        continue
                    if operator_decision["decision_found"]:
                        operator_decision_counts["identity_mismatch"] += 1
                        if len(operator_decision_samples) < 20:
                            operator_decision_samples.append({
                                "announcement_key": record.announcement_key,
                                "instrument_id": instrument_id,
                                "reason": operator_decision["reason"],
                                "mismatches": operator_decision["mismatches"],
                            })
                    eligible_ids.add(instrument_id)
                if not eligible_ids:
                    title_filter_reasons[
                        "operator_verified_non_xdxr"
                    ] += 1
                    continue
                title_decision = classify_daily_corporate_action_title(record.title)
                title_filter_reasons[str(title_decision["reason"])] += 1
                if not title_decision["selected"]:
                    continue
                title_records_selected += 1
                announcement_ids.update(eligible_ids)
                for instrument_id in eligible_ids:
                    announcement_profiles_by_instrument[instrument_id].update(
                        str(item).strip()
                        for item in title_decision.get("source_profiles") or ()
                        if str(item).strip()
                    )
                matched_record = record.with_selection_reasons(
                    ["corporate_action_announcement"]
                )
                matched_records_by_exchange[exchange].append(matched_record)
                matched_instruments_by_record[
                    matched_record.announcement_key
                ].update(eligible_ids)
        # Bound the committed watermark once per exchange after all
        # chunks, using the run-level future-record count: a later
        # chunk without future records must not un-bound an earlier
        # bounded result (route_results keeps the last chunk).
        final_route_result = route_results.get(exchange)
        final_scan_result = getattr(
            final_route_result, "scan_result", None
        )
        if (
            final_scan_result is not None
            and records_published_after_run_at
            and final_scan_result.cursor_commit_allowed
            and final_scan_result.provider_cursor is not None
            and final_scan_result.provider_cursor.kind == "published_at"
        ):
            cursor_ceiling = normalized_run_at.astimezone(timezone.utc)
            committed_cursor = stream_scope.cursor
            if (
                committed_cursor is not None
                and committed_cursor.kind == "published_at"
            ):
                try:
                    committed_cursor_at = datetime.fromisoformat(
                        committed_cursor.value.replace("Z", "+00:00")
                    )
                except ValueError:
                    committed_cursor_at = None
                if (
                    committed_cursor_at is not None
                    and committed_cursor_at.tzinfo is not None
                    and committed_cursor_at > cursor_ceiling
                ):
                    cursor_ceiling = committed_cursor_at
            bounded_cursor_value = cursor_ceiling.isoformat()
            bounded_scan_result = replace(
                final_scan_result,
                max_published_at=bounded_cursor_value,
                provider_cursor=ProviderCursor(
                    kind="published_at",
                    value=bounded_cursor_value,
                ),
                diagnostics={
                    **final_scan_result.diagnostics,
                    "provider_cursor_bounded_by_run_at": True,
                    "observed_max_published_at": (
                        final_scan_result.max_published_at
                    ),
                    "records_published_after_run_at": (
                        records_published_after_run_at
                    ),
                },
            )
            route_results[exchange] = replace(
                final_route_result,
                scan_result=bounded_scan_result,
            )

    return {
        "status": "partial" if errors else "success",
        "announcement_instrument_ids": sorted(announcement_ids),
        "announcement_source_profiles": {
            instrument_id: sorted(profiles)
            for instrument_id, profiles in sorted(
                announcement_profiles_by_instrument.items()
            )
        },
        "deferred_announcement_instrument_ids": sorted(
            deferred_announcement_ids
        ),
        "deferred_factor_instrument_ids": sorted(deferred_factor_ids),
        "deferred_special_announcements_by_instrument": {
            instrument_id: list({
                str(item.get("announcement_key") or ""): item
                for item in announcements
                if str(item.get("announcement_key") or "").strip()
            }.values())
            for instrument_id, announcements in sorted(
                deferred_special_announcements_by_instrument.items()
            )
        },
        "deferred_semantic_event_keys_by_instrument": {
            instrument_id: sorted(event_keys)
            for instrument_id, event_keys in sorted(
                deferred_semantic_event_keys_by_instrument.items()
            )
            if event_keys
        },
        "announcement_xdxr_cases": list(
            announcement_xdxr_cases_by_id.values()
        ),
        "pages_scanned": pages_scanned,
        "announcements_seen": announcements_seen,
        "matched_announcements": sum(
            len(records) for records in matched_records_by_exchange.values()
        ),
        "title_filter": {
            "policy_version": DAILY_TITLE_TRIGGER_POLICY_VERSION,
            "evaluated_records": title_records_evaluated,
            "selected_records": title_records_selected,
            "excluded_records": (
                title_records_evaluated - title_records_selected
            ),
            "reason_counts": dict(sorted(title_filter_reasons.items())),
        },
        "carryover_revalidation": {
            "policy_version": DAILY_TITLE_TRIGGER_POLICY_VERSION,
            **dict(sorted(carryover_revalidation.items())),
        },
        "operator_non_xdxr_decisions": {
            "policy_version": NON_XDXR_DECISION_POLICY_VERSION,
            "counts": dict(sorted(operator_decision_counts.items())),
            "samples": operator_decision_samples,
        },
        "errors": errors[:50],
        "route_results": route_results,
        "matched_records_by_exchange": matched_records_by_exchange,
        "matched_instruments_by_record": matched_instruments_by_record,
    }


def persist_cninfo_daily_announcement_activity(
    service: Any,
    discovery: Dict[str, Any],
    *,
    pending_candidate_ids: List[str],
    pending_candidate_reasons: Optional[Mapping[str, str]] = None,
    pending_special_announcements_by_instrument: Optional[
        Mapping[str, Sequence[Mapping[str, Any]]]
    ] = None,
    pending_semantic_event_keys_by_instrument: Optional[
        Mapping[str, Sequence[str]]
    ] = None,
    announcement_xdxr_cases: Optional[
        Sequence[Mapping[str, Any]]
    ] = None,
    pending_factor_instrument_ids: Optional[List[str]] = None,
    active_instruments: Dict[str, Dict[str, str]],
) -> Dict[str, int]:
    """Persist shared announcement state and deferred candidate queues."""
    from data_sources.cninfo_corporate_action_incremental import (
        DAILY_TITLE_TRIGGER_POLICY_VERSION,
    )

    storage = service._require_research_storage()
    scan_states = 0
    audits = 0
    route_results = discovery.get("route_results") or {}
    matched_records_by_exchange = (
        discovery.get("matched_records_by_exchange") or {}
    )
    matched_instruments_by_record = (
        discovery.get("matched_instruments_by_record") or {}
    )
    pending_by_exchange: Dict[str, List[str]] = defaultdict(list)
    active_ids_by_exchange: Dict[str, Set[str]] = defaultdict(set)
    for instrument_id, instrument in active_instruments.items():
        exchange = str(instrument.get("exchange") or "")
        if exchange:
            active_ids_by_exchange[exchange].add(instrument_id)
    for instrument_id in pending_candidate_ids:
        exchange = str(
            (active_instruments.get(instrument_id) or {}).get("exchange") or ""
        )
        if exchange:
            pending_by_exchange[exchange].append(instrument_id)
    for exchange, route_result in route_results.items():
        scan_result = getattr(route_result, "scan_result", None)
        if scan_result is None:
            continue
        selected_records = tuple(matched_records_by_exchange.get(exchange) or ())
        governed_result = scan_result.with_selected_records(selected_records)
        storage.upsert_announcement_scan_state(
            scan_result=governed_result,
            selected_announcements=len(selected_records),
            attempts=[
                asdict(item)
                for item in tuple(getattr(route_result, "attempts", ()) or ())
            ],
            metadata={
                "business_domain": "corporate_action",
                "selection_mode": "instrument_activity_trigger",
                "selection_policy_version": (
                    (discovery.get("title_filter") or {}).get(
                        "policy_version"
                    )
                    or DAILY_TITLE_TRIGGER_POLICY_VERSION
                ),
                "carryover_revalidation": dict(
                    discovery.get("carryover_revalidation") or {}
                ),
                "pending_candidate_ids": sorted(
                    set(pending_by_exchange.get(exchange) or [])
                ),
                "pending_candidate_reasons": {
                    instrument_id: str(reason)
                    for instrument_id, reason in sorted(
                        (pending_candidate_reasons or {}).items()
                    )
                    if instrument_id in set(
                        pending_by_exchange.get(exchange) or []
                    )
                },
                "pending_special_announcements_by_instrument": {
                    instrument_id: [
                        dict(item) for item in announcements or ()
                    ]
                    for instrument_id, announcements in sorted(
                        (
                            pending_special_announcements_by_instrument
                            or {}
                        ).items()
                    )
                    if instrument_id in set(
                        pending_by_exchange.get(exchange) or []
                    )
                },
                "pending_semantic_event_keys_by_instrument": {
                    instrument_id: sorted({
                        str(item).strip()
                        for item in event_keys or ()
                        if str(item).strip()
                    })
                    for instrument_id, event_keys in sorted(
                        (
                            pending_semantic_event_keys_by_instrument
                            or {}
                        ).items()
                    )
                    if instrument_id in set(
                        pending_by_exchange.get(exchange) or []
                    )
                },
                "announcement_xdxr_cases": [
                    dict(case)
                    for case in announcement_xdxr_cases or ()
                    if str(case.get("instrument_id") or "").strip()
                    in active_ids_by_exchange.get(exchange, set())
                ],
                "pending_factor_instrument_ids": sorted(
                    set(pending_factor_instrument_ids or [])
                ),
            },
        )
        scan_states += 1
        for record in selected_records:
            for instrument_id in sorted(
                matched_instruments_by_record.get(record.announcement_key) or ()
            ):
                storage.store_announcement_audit(
                    purpose_key=governed_result.query.purpose_key,
                    record=record,
                    instrument_id=instrument_id,
                    symbol=instrument_id.split(".")[0],
                    ingestion_run_id=None,
                )
                audits += 1
    return {
        "scan_states_persisted": scan_states,
        "audits_persisted": audits,
    }


async def discover_a_share_cninfo_daily_candidates(
    service: Any,
    *,
    active_instruments: List[Dict[str, Any]],
    exchanges: List[str],
    start_date: date,
    end_date: date,
    explicit_instrument_ids: Optional[List[str]] = None,
    announcement_start_date: Optional[date] = None,
    announcement_run_at: Optional[datetime] = None,
    announcement_resume_from_watermark: bool = True,
    announcement_overlap_days: int = 3,
    announcement_page_size: int = 30,
    announcement_max_pages: int = 60,
    event_lookahead_days: int = 14,
    candidate_limit: int = 1000,
    safety_sweep_size: int = 100,
    request_interval_seconds: float = 0.5,
) -> Dict[str, Any]:
    """Build a bounded, auditable CNInfo daily refresh universe."""
    from data_sources.cninfo_corporate_action_incremental import (
        build_incremental_refresh_candidates,
        normalize_active_instruments,
        select_rotating_safety_targets,
    )

    active_index = normalize_active_instruments(active_instruments)
    active_ids = sorted(active_index)
    explicit_ids = sorted({
        str(item).strip()
        for item in (explicit_instrument_ids or [])
        if str(item).strip()
    })
    if explicit_ids:
        selection = build_incremental_refresh_candidates(
            active_instruments=active_index,
            explicit_ids=explicit_ids,
            max_candidates=candidate_limit,
        )
        return {
            "status": "success",
            "selection_mode": "explicit",
            **selection,
            "announcement_scan": {"status": "skipped", "reason": "explicit_scope"},
            "retry_instrument_count": 0,
            "recent_event_instrument_count": 0,
            "safety_sweep_instrument_count": 0,
            "governance": {},
        }

    logger.info(
        "[CorporateActionObservationService] CNInfo daily candidate discovery started: "
        "active=%d exchanges=%s range=%s..%s lookahead_days=%d safety=%d cap=%d",
        len(active_ids),
        exchanges,
        start_date,
        end_date,
        int(event_lookahead_days),
        int(safety_sweep_size),
        int(candidate_limit),
    )

    retry_result, recent_event_result = await asyncio.gather(
        service._load_cninfo_daily_retry_instrument_ids(active_ids),
        service._load_cninfo_daily_event_instrument_ids(
            active_ids,
            start_date=start_date,
            end_date=end_date + timedelta(days=max(0, int(event_lookahead_days))),
        ),
    )
    announcement_scan = await service._scan_cninfo_daily_announcement_activity(
        active_instruments=active_index,
        exchanges=exchanges,
        start_date=announcement_start_date or start_date,
        end_date=(
            announcement_run_at.date()
            if announcement_run_at is not None
            else end_date
        ),
        run_at=announcement_run_at,
        overlap_days=announcement_overlap_days,
        page_size=announcement_page_size,
        max_pages=announcement_max_pages,
        request_interval_seconds=request_interval_seconds,
        resume_from_watermark=announcement_resume_from_watermark,
    )
    safety_targets_by_profile = select_rotating_safety_targets(
        active_ids,
        as_of_date=end_date,
        sample_size=safety_sweep_size,
    )
    safety_profiles: Dict[str, Set[str]] = defaultdict(set)
    for source_profile, instrument_values in (
        safety_targets_by_profile.items()
    ):
        for instrument_id in instrument_values:
            safety_profiles[instrument_id].add(source_profile)
    safety_ids = sorted(safety_profiles)

    def _profile_result(
        value: Any,
    ) -> tuple[List[str], Dict[str, List[str]]]:
        if isinstance(value, Mapping):
            profile_map = {
                str(instrument_id): [
                    str(profile) for profile in profiles or ()
                ]
                for instrument_id, profiles in value.items()
            }
            return sorted(profile_map), profile_map
        instrument_values = sorted({
            str(item).strip() for item in value or () if str(item).strip()
        })
        return instrument_values, {}

    retry_ids, retry_profiles = _profile_result(retry_result)
    recent_event_ids, recent_event_profiles = _profile_result(
        recent_event_result
    )
    selection = build_incremental_refresh_candidates(
        active_instruments=active_index,
        retry_ids=retry_ids,
        deferred_announcement_ids=announcement_scan.get(
            "deferred_announcement_instrument_ids"
        ) or [],
        recent_event_ids=recent_event_ids,
        announcement_ids=announcement_scan.get("announcement_instrument_ids") or [],
        safety_ids=safety_ids,
        retry_profiles=retry_profiles,
        recent_event_profiles=recent_event_profiles,
        announcement_profiles=announcement_scan.get(
            "announcement_source_profiles"
        ) or {},
        safety_profiles={
            instrument_id: sorted(profiles)
            for instrument_id, profiles in safety_profiles.items()
        },
        max_candidates=candidate_limit,
    )
    deferred_by_reason = selection.get("deferred_by_reason") or {}
    deferred_announcement_ids = sorted(set(
        list(deferred_by_reason.get("deferred_announcement") or [])
        + list(deferred_by_reason.get("announcement_activity") or [])
    ))
    discovery_status = (
        "partial"
        if announcement_scan.get("status") != "success"
        or deferred_announcement_ids
        else "success"
    )
    logger.info(
        "[CorporateActionObservationService] CNInfo daily candidate discovery finished: "
        "status=%s selected=%d deferred=%d retry=%d recent_events=%d "
        "announcement_instruments=%d safety=%d announcements_seen=%d",
        discovery_status,
        int(selection.get("candidate_count", 0)),
        int(selection.get("deferred_count", 0)),
        len(retry_ids),
        len(recent_event_ids),
        len(announcement_scan.get("announcement_instrument_ids") or []),
        len(safety_ids),
        int(announcement_scan.get("announcements_seen", 0)),
    )
    return {
        "status": discovery_status,
        "selection_mode": "incremental",
        **selection,
        "announcement_scan": {
            key: value
            for key, value in announcement_scan.items()
            if key not in {
                "route_results",
                "matched_records_by_exchange",
                "matched_instruments_by_record",
            }
        },
        "retry_instrument_count": len(retry_ids),
        "recent_event_instrument_count": len(recent_event_ids),
        "safety_sweep_instrument_count": len(safety_ids),
        "governance": {"status": "pending_source_refresh"},
        "_announcement_governance_context": {
            "announcement_scan": announcement_scan,
            "pending_candidate_ids": deferred_announcement_ids,
            "active_instruments": active_index,
        },
    }


async def load_cninfo_daily_semantic_events(
    service: Any,
    source_event_keys: List[str],
) -> List[Dict[str, Any]]:
    """Load exact current CNInfo rows selected by the current daily run."""
    normalized_keys = sorted({
        str(item).strip() for item in source_event_keys if str(item).strip()
    })
    rows: List[Dict[str, Any]] = []
    for offset in range(0, len(normalized_keys), 300):
        chunk = normalized_keys[offset: offset + 300]
        params = {
            f"event_key_{index}": event_key
            for index, event_key in enumerate(chunk)
        }
        placeholders = ", ".join(
            f":event_key_{index}" for index in range(len(chunk))
        )
        chunk_rows = await service.db_ops.execute_read_query(
            f"""
            SELECT instrument_id, source_event_key, quality_status,
                   announcement_date, record_date, ex_date, pay_date,
                   share_arrival_date, event_status,
                   EXISTS (
                       SELECT 1
                       FROM corporate_action_resolution_states AS state
                       WHERE state.instrument_id = observation.instrument_id
                         AND state.source_event_key = observation.source_event_key
                         AND state.is_terminal = 1
                   ) AS resolution_is_terminal,
                   EXISTS (
                       SELECT 1
                       FROM corporate_action_resolution_reviews AS review
                       WHERE review.instrument_id = observation.instrument_id
                         AND review.source_event_key = observation.source_event_key
                         AND lower(review.decision) IN ('resolved', 'rejected')
                   ) AS has_manual_review
            FROM corporate_action_observations AS observation
            WHERE observation.source = 'cninfo'
              AND observation.is_current = 1
              AND observation.source_event_key IN ({placeholders})
            ORDER BY observation.instrument_id,
                     observation.source_event_key
            """,
            params,
        )
        linked_by_event: Dict[str, Set[str]] = defaultdict(set)
        if chunk_rows:
            try:
                evidence_rows = await service.db_ops.execute_read_query(
                    f"""
                    SELECT source_event_key, announcement_id
                    FROM corporate_action_effective_date_evidence
                    WHERE source_event_key IN ({placeholders})
                      AND announcement_id IS NOT NULL
                      AND TRIM(announcement_id) != ''
                    """,
                    params,
                )
                for ev_row in evidence_rows or ():
                    ev_key = str(ev_row.get("source_event_key") or "").strip()
                    ann_id = str(ev_row.get("announcement_id") or "").strip()
                    if ev_key and ann_id:
                        linked_by_event[ev_key].add(ann_id)
            except Exception as exc:
                logger.warning(
                    "[CorporateActionObservationService] Failed to load linked "
                    "announcement evidence ids for daily semantic events: %s",
                    exc,
                )
        for row in chunk_rows:
            row_copy = dict(row)
            ev_key = str(row_copy.get("source_event_key") or "").strip()
            linked_ids = sorted(linked_by_event.get(ev_key, ()))
            if linked_ids:
                row_copy["linked_announcement_ids"] = linked_ids
            rows.append(row_copy)
    return rows


__all__ = [
    "load_cninfo_daily_retry_instrument_ids",
    "load_cninfo_daily_event_instrument_ids",
    "load_daily_factor_cutoff_deferred_instrument_ids",
    "scan_cninfo_daily_announcement_activity",
    "persist_cninfo_daily_announcement_activity",
    "discover_a_share_cninfo_daily_candidates",
    "load_cninfo_daily_semantic_events",
]
