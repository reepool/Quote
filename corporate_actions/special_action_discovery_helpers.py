"""Cohesive helpers for CNInfo special-action effective-date discovery.

Extracted from ``data_manager.py`` ``discover_cninfo_special_action_effective_dates``
(L27431-28884) so the orchestrator and helper modules each stay well under 1,000 lines.
"""

from __future__ import annotations

import asyncio
import html
import inspect
import json
import logging
import re
import unicodedata
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Tuple

logger = logging.getLogger(
    "quote_system.corporate_actions.special_action_discovery_helpers"
)


def normalize_title_text(raw_title: Any) -> str:
    """Normalize announcement title HTML/Unicode for cache-reuse matching."""
    cleaned = re.sub(r"<[^>]+>", "", str(raw_title or ""))
    return unicodedata.normalize("NFKC", html.unescape(cleaned)).strip()


async def load_special_action_rows(
    db_ops: Any,
    *,
    scan_exchanges: List[str],
    requested_ids: List[str],
    requested_event_keys: List[str],
) -> List[Dict[str, Any]]:
    """Load current CNInfo dividend/allotment candidate rows for discovery."""
    suffixes = {
        "SSE": ".SH",
        "SZSE": ".SZ",
    }
    params: Dict[str, Any] = {}
    exchange_filters = []
    for index, exchange in enumerate(scan_exchanges):
        key = f"exchange_suffix_{index}"
        params[key] = f"%{suffixes[exchange]}"
        exchange_filters.append(f"instrument_id LIKE :{key}")
    if not exchange_filters:
        return []

    instrument_filter = ""
    if requested_ids:
        placeholders = []
        for index, instrument_id in enumerate(requested_ids):
            key = f"instrument_{index}"
            params[key] = instrument_id
            placeholders.append(f":{key}")
        instrument_filter = f" AND instrument_id IN ({', '.join(placeholders)})"

    event_filter = ""
    if requested_event_keys:
        event_placeholders = []
        for index, source_event_key in enumerate(requested_event_keys):
            key = f"source_event_key_{index}"
            params[key] = source_event_key
            event_placeholders.append(f":{key}")
        event_filter = (
            " AND source_event_key IN "
            f"({', '.join(event_placeholders)})"
        )

    quality_filter = (
        ""
        if requested_event_keys
        else """
                  AND quality_status LIKE 'partial_%'
                """
    )
    return await db_ops.execute_read_query(
        f"""
        SELECT instrument_id, source_profile, source_event_key,
               action_type, fiscal_period, announcement_date,
               record_date, ex_date, pay_date, share_arrival_date,
               cash_dividend_per_share, bonus_shares_per_share,
               capitalization_shares_per_share,
               rights_shares_per_share, rights_price, description,
               event_status, quality_status, raw_payload_json
        FROM corporate_action_observations
        WHERE source = 'cninfo'
          AND source_profile IN ('cninfo_dividend', 'cninfo_allotment')
          AND is_current = 1
          {quality_filter}
          AND ({' OR '.join(exchange_filters)})
          {instrument_filter}
          {event_filter}
        ORDER BY instrument_id, announcement_date, record_date,
                 source_event_key
        """,
        params,
    )


async def load_adjacent_event_dates(
    db_ops: Any,
    row_instrument_ids: List[str],
    *,
    parse_date: Callable[[Any], Optional[date]],
) -> Dict[str, List[date]]:
    """Load surrounding CNInfo action dates per instrument for unbounded rows."""
    event_dates_by_instrument: Dict[str, List[date]] = defaultdict(list)
    for offset in range(0, len(row_instrument_ids), 400):
        chunk = row_instrument_ids[offset: offset + 400]
        adjacent_params = {
            f"adjacent_{index}": instrument_id
            for index, instrument_id in enumerate(chunk)
        }
        placeholders = ", ".join(
            f":adjacent_{index}" for index in range(len(chunk))
        )
        adjacent_rows = await db_ops.execute_read_query(
            f"""
            SELECT instrument_id, ex_date, announcement_date, record_date,
                   share_arrival_date
            FROM corporate_action_observations
            WHERE source = 'cninfo'
              AND is_current = 1
              AND instrument_id IN ({placeholders})
            """,
            adjacent_params,
        )
        for item in adjacent_rows:
            instrument_id = str(item.get("instrument_id") or "").strip()
            for field_name in (
                "ex_date",
                "announcement_date",
                "record_date",
                "share_arrival_date",
            ):
                parsed = parse_date(item.get(field_name))
                if instrument_id and parsed is not None:
                    event_dates_by_instrument[instrument_id].append(parsed)
    return event_dates_by_instrument


def build_special_action_target_groups(
    rows: List[Dict[str, Any]],
    *,
    event_dates_by_instrument: Dict[str, List[date]],
    trading_days_by_exchange: Dict[str, List[date]],
    normalized_start: date,
    normalized_end: date,
    requested_event_keys: List[str],
    window_before_days: int,
    window_after_days: int,
    max_window_days: int,
    max_anchor_gap_days: int,
    build_search_targets: Callable[..., Any],
    parse_date: Callable[[Any], Optional[date]],
) -> Tuple[List[Dict[str, Any]], int, int, List[Dict[str, Any]]]:
    """Build bounded announcement search target groups from candidate rows."""
    target_groups: List[Dict[str, Any]] = []
    skipped_outside_range = 0
    skipped_without_bounded_anchor = 0
    skipped_target_results: List[Dict[str, Any]] = []
    for row in rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        structured_anchors = [
            parsed
            for field_name in (
                "announcement_date",
                "record_date",
                "share_arrival_date",
            )
            if (parsed := parse_date(row.get(field_name))) is not None
        ]
        if not requested_event_keys and structured_anchors and (
            max(structured_anchors) < normalized_start
            or min(structured_anchors) > normalized_end
        ):
            skipped_outside_range += 1
            continue
        adjacent_dates: List[date] = []
        if not structured_anchors:
            fiscal_match = re.search(
                r"(19|20)\d{2}", str(row.get("fiscal_period") or "")
            )
            if fiscal_match:
                pivot = date(int(fiscal_match.group(0)), 12, 31)
                dates = sorted(set(event_dates_by_instrument[instrument_id]))
                previous = [value for value in dates if value < pivot]
                following = [value for value in dates if value > pivot]
                if previous and following:
                    adjacent_dates = [previous[-1], following[0]]
        exchange = "SSE" if instrument_id.endswith(".SH") else "SZSE"
        row_targets = build_search_targets(
            row,
            adjacent_dates=adjacent_dates,
            trading_days=trading_days_by_exchange.get(exchange, []),
            window_before_days=window_before_days,
            window_after_days=window_after_days,
            max_window_days=max_window_days,
            max_anchor_gap_days=max_anchor_gap_days,
            allow_complete_event=bool(requested_event_keys),
        )
        if not row_targets:
            skipped_without_bounded_anchor += 1
            skipped_target_results.append({
                "instrument_id": instrument_id,
                "source_event_key": row.get("source_event_key"),
                "reason": "unbounded_anchor",
            })
            continue
        if not requested_event_keys:
            row_targets = [
                target for target in row_targets
                if not (
                    target.end_date < normalized_start
                    or target.start_date > normalized_end
                )
            ]
        if not row_targets:
            skipped_outside_range += 1
            skipped_target_results.append({
                "instrument_id": instrument_id,
                "source_event_key": row.get("source_event_key"),
                "reason": "outside_requested_range",
            })
            continue
        target_groups.append({"row": row, "targets": row_targets})
    return (
        target_groups,
        skipped_outside_range,
        skipped_without_bounded_anchor,
        skipped_target_results,
    )


def prefilter_special_action_scan_items(
    scan_items: List[Dict[str, Any]],
    *,
    sample_limit: int,
    classify_prefilter: Callable[[str], Dict[str, Any]],
) -> Tuple[int, Counter[str], List[Dict[str, Any]]]:
    """Apply deterministic title prefilter in place on scanned items."""
    title_prefilter_reason_counts: Counter[str] = Counter()
    title_prefilter_samples: List[Dict[str, Any]] = []
    prefiltered_title_count = 0
    for item in scan_items:
        all_records = list(item["records"])
        eligible_records = []
        filtered_records = []
        for record in all_records:
            decision = classify_prefilter(record.title)
            if decision["excluded"]:
                filtered_records.append((record, decision))
                prefiltered_title_count += 1
                reason = str(decision.get("reason") or "excluded")
                title_prefilter_reason_counts[reason] += 1
                if len(title_prefilter_samples) < max(0, int(sample_limit)):
                    title_prefilter_samples.append({
                        "instrument_id": item["primary_target"].instrument_id,
                        "source_event_key": item["primary_target"].source_event_key,
                        "announcement_id": str(record.source_announcement_id),
                        "title": record.title,
                        **decision,
                    })
            else:
                eligible_records.append(record)
        item["all_records"] = all_records
        item["records"] = eligible_records
        item["prefiltered_records"] = filtered_records
    return (
        prefiltered_title_count,
        title_prefilter_reason_counts,
        title_prefilter_samples,
    )


async def reuse_persisted_title_classifications(
    db_ops: Any,
    classification_items: List[Dict[str, Any]],
    *,
    title_classification_profile: str,
    prompt_version: str,
    schema_version: str,
    build_classified_announcement_evidence: Callable[..., List[Dict[str, Any]]],
    dry_run: bool,
    on_event_ready: Optional[Callable[[Dict[str, Any]], Any]],
    prepersisted_evidence_keys: Set[Tuple[str, str]],
) -> Tuple[Dict[str, Dict[str, Any]], int, List[Dict[str, Any]]]:
    """Reuse matching persisted LLM title classifications to avoid re-calls."""
    execute_read_query = getattr(db_ops, "execute_read_query", None)
    persisted_by_event: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
    if inspect.iscoroutinefunction(execute_read_query):
        event_keys_to_check = sorted({
            str(item["primary_target"].source_event_key or "").strip()
            for item in classification_items
            if str(item["primary_target"].source_event_key or "").strip()
        })
        for offset in range(0, len(event_keys_to_check), 400):
            chunk = event_keys_to_check[offset: offset + 400]
            if not chunk:
                continue
            placeholders = ", ".join(
                f":reuse_event_{idx}" for idx in range(len(chunk))
            )
            reuse_params = {
                f"reuse_event_{idx}": value
                for idx, value in enumerate(chunk)
            }
            try:
                persisted_rows = await execute_read_query(
                    f"""
                    SELECT source_event_key, evidence_key,
                           announcement_title, resolution_status,
                           raw_payload_json
                    FROM corporate_action_effective_date_evidence
                    WHERE observation_source = 'cninfo'
                      AND evidence_source = 'cninfo_announcement_metadata'
                      AND source_event_key IN ({placeholders})
                    """,
                    reuse_params,
                )
            except Exception as exc:
                logger.warning(
                    "[CorporateActionObservationService] CNInfo title classification "
                    "cache lookup failed; falling back to LLM: %s",
                    exc,
                )
                persisted_by_event.clear()
                break
            for persisted_row in persisted_rows or ():
                row_event_key = str(
                    persisted_row.get("source_event_key") or ""
                ).strip()
                row_evidence_key = str(
                    persisted_row.get("evidence_key") or ""
                ).strip()
                if row_event_key and row_evidence_key:
                    persisted_by_event[row_event_key][
                        row_evidence_key
                    ] = dict(persisted_row)

    reused_classification_events: Dict[str, Dict[str, Any]] = {}
    reused_title_count = 0
    remaining_to_classify: List[Dict[str, Any]] = []
    for item in classification_items:
        target = item["primary_target"]
        event_key = str(target.source_event_key or "").strip()
        existing_map = persisted_by_event.get(event_key) or {}
        reused_decisions: Dict[str, Dict[str, Any]] = {}
        reused_applicability: Dict[str, Any] = {}
        reused_lineage: List[Dict[str, Any]] = []
        can_reuse = bool(item["records"]) and bool(existing_map)
        if can_reuse:
            for record in item["records"]:
                announcement_id = str(
                    getattr(record, "source_announcement_id", "") or ""
                ).strip()
                persisted_row = existing_map.get(announcement_id)
                if not announcement_id or persisted_row is None:
                    can_reuse = False
                    break
                persisted_status = str(
                    persisted_row.get("resolution_status") or ""
                ).strip().lower()
                if persisted_status not in {"candidate", "rejected", "resolved"}:
                    can_reuse = False
                    break
                expected_title = normalize_title_text(getattr(record, "title", ""))
                persisted_title = normalize_title_text(
                    persisted_row.get("announcement_title")
                )
                if expected_title != persisted_title:
                    can_reuse = False
                    break
                raw_payload_value = persisted_row.get("raw_payload_json")
                try:
                    raw_payload = (
                        json.loads(raw_payload_value)
                        if isinstance(raw_payload_value, str)
                        else dict(raw_payload_value or {})
                    )
                except (TypeError, ValueError, json.JSONDecodeError):
                    can_reuse = False
                    break
                decision = raw_payload.get("title_classification")
                if (
                    not isinstance(decision, Mapping)
                    or str(decision.get("announcement_id") or "").strip()
                    != announcement_id
                    or not str(decision.get("relevance") or "").strip()
                    or not str(decision.get("announcement_role") or "").strip()
                ):
                    can_reuse = False
                    break
                lineage_entries = raw_payload.get("llm_lineage")
                if not isinstance(lineage_entries, list) or not any(
                    isinstance(entry, Mapping)
                    and entry.get("prompt_version") == prompt_version
                    and entry.get("schema_version") == schema_version
                    and (
                        not entry.get("profile")
                        or entry.get("profile") == title_classification_profile
                    )
                    for entry in lineage_entries
                ):
                    can_reuse = False
                    break
                reused_decisions[announcement_id] = dict(decision)
                if not reused_applicability and isinstance(
                    raw_payload.get("event_applicability"), Mapping
                ):
                    reused_applicability = dict(raw_payload["event_applicability"])
                if not reused_lineage:
                    reused_lineage = [
                        dict(entry)
                        for entry in lineage_entries
                        if isinstance(entry, Mapping)
                    ]
        if can_reuse:
            reused_evidence = build_classified_announcement_evidence(
                target,
                item["records"],
                decisions=reused_decisions,
                applicability=reused_applicability,
                lineage=reused_lineage,
                search_windows=item["search_windows"],
            )
            for row_ev in reused_evidence:
                ev_key = str(row_ev.get("evidence_key") or "").strip()
                persisted_status = str(
                    (existing_map.get(ev_key) or {}).get("resolution_status")
                    or ""
                ).strip().lower()
                if persisted_status in {"candidate", "rejected", "resolved"}:
                    row_ev["resolution_status"] = persisted_status
                if ev_key:
                    prepersisted_evidence_keys.add((event_key, ev_key))
            reused_classification_events[event_key] = {
                "decisions": reused_decisions,
                "applicability": reused_applicability,
                "lineage": reused_lineage,
                "event_evidence": reused_evidence,
            }
            reused_title_count += len(item["records"])
            if on_event_ready is not None and not dry_run:
                reused_candidate_count = sum(
                    row_ev.get("resolution_status") == "candidate"
                    for row_ev in reused_evidence
                )
                reused_app = str(
                    reused_applicability.get("event_applicability") or ""
                ).strip()
                if (
                    reused_candidate_count > 0
                    and reused_app not in {"non_effective", "scope_mismatch"}
                ):
                    callback_result = on_event_ready({
                        "instrument_id": target.instrument_id,
                        "source_event_key": event_key,
                        "candidate_count": reused_candidate_count,
                    })
                    if inspect.isawaitable(callback_result):
                        await callback_result
        else:
            remaining_to_classify.append(item)

    if reused_classification_events:
        logger.info(
            "[CorporateActionObservationService] CNInfo title classification reused "
            "persisted decisions: events=%d titles=%d remaining_events=%d",
            len(reused_classification_events),
            reused_title_count,
            len(remaining_to_classify),
        )
    return reused_classification_events, reused_title_count, remaining_to_classify


def build_classification_events_payload(
    pending_classification_items: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Build LLM input payloads for pending announcement title classification."""
    classification_events = []
    for item in pending_classification_items:
        row = item["row"]
        target = item["primary_target"]
        classification_events.append({
            "instrument_id": target.instrument_id,
            "source_event_key": target.source_event_key,
            "source_profile": target.source_profile,
            "action_type": row.get("action_type"),
            "fiscal_period": row.get("fiscal_period"),
            "announcement_date": row.get("announcement_date"),
            "record_date": row.get("record_date"),
            "share_arrival_date": row.get("share_arrival_date"),
            "description": row.get("description"),
            "economic_terms": {
                field_name: row.get(field_name)
                for field_name in (
                    "cash_dividend_per_share",
                    "bonus_shares_per_share",
                    "capitalization_shares_per_share",
                    "rights_shares_per_share",
                    "rights_price",
                )
            },
            "candidate_effective_dates": [
                value.isoformat()
                for value in target.candidate_effective_dates
            ],
            "search_windows": item["search_windows"],
            "announcements": [
                {
                    "announcement_id": record.source_announcement_id,
                    "published_at": record.published_at,
                    "title": record.title,
                }
                for record in item["records"]
            ],
        })
    return classification_events


async def persist_window_announcement_governance(
    service: Any,
    *,
    item: Dict[str, Any],
    target: Any,
    event_key: str,
    run_id: str,
    ingestion_run_id: int,
    classify_titles_with_llm: bool,
    decisions: Dict[str, Dict[str, Any]],
    selected_ids: Set[str],
    applicability: Dict[str, Any],
    lineage: List[Dict[str, Any]],
    announcement_governance: Dict[str, Any],
    errors: List[Dict[str, str]],
) -> None:
    """Persist announcement governance lineage for every scanned window."""
    for _window_target, route_result in item["route_results"]:
        try:
            governed_route_result = route_result
            if classify_titles_with_llm and route_result.scan_result:
                selected_records = []
                for record in route_result.scan_result.records:
                    announcement_id = str(record.source_announcement_id)
                    if announcement_id not in selected_ids:
                        continue
                    decision = decisions[announcement_id]
                    selected_records.append(
                        record.with_selection_reasons((
                            "llm_relevance:" + str(decision.get("relevance")),
                            "llm_role:" + str(decision.get("announcement_role")),
                        ))
                    )
                governed_scan = route_result.scan_result.with_selected_records(
                    selected_records
                )
                attempts = list(route_result.attempts)
                if attempts:
                    attempts[-1] = replace(
                        attempts[-1],
                        selected_count=len(selected_records),
                    )
                governed_route_result = replace(
                    route_result,
                    scan_result=governed_scan,
                    attempts=tuple(attempts),
                )
            persisted = await asyncio.to_thread(
                service._persist_corporate_action_announcement_governance,
                route_result=governed_route_result,
                instrument_id=target.instrument_id,
                symbol=item["symbol"],
                ingestion_run_id=int(ingestion_run_id),
                business_run_id=run_id,
                selection_metadata={
                    "source_event_key": event_key,
                    "title_classification_enabled": bool(classify_titles_with_llm),
                    "event_applicability": applicability,
                    "classifications": [
                        decision for announcement_id, decision in decisions.items()
                        if any(
                            str(record.source_announcement_id) == announcement_id
                            for record in (
                                route_result.scan_result.records
                                if route_result.scan_result else ()
                            )
                        )
                    ],
                    "llm_lineage": lineage,
                    "title_prefilter": [
                        {
                            "announcement_id": str(record.source_announcement_id),
                            **dict(decision),
                        }
                        for record, decision in item["prefiltered_records"]
                        if any(
                            str(route_record.source_announcement_id)
                            == str(record.source_announcement_id)
                            for route_record in (
                                route_result.scan_result.records
                                if route_result.scan_result else ()
                            )
                        )
                    ],
                },
            )
            announcement_governance["scan_states_persisted"] += int(
                persisted["scan_states_persisted"]
            )
            announcement_governance["audits_persisted"] += int(
                persisted["audits_persisted"]
            )
        except Exception as exc:
            announcement_governance["errors"] += 1
            logger.warning(
                "[CorporateActionObservationService] CNInfo special-action "
                "announcement governance persistence failed: instrument_id=%s "
                "source_event_key=%s error=%s",
                target.instrument_id,
                event_key,
                exc,
            )
            errors.append({
                "instrument_id": target.instrument_id,
                "source_event_key": event_key,
                "error": f"announcement_governance_persistence_failed: {exc}",
            })


def compute_calendar_bounds(
    rows: List[Dict[str, Any]],
    *,
    normalized_start: date,
    normalized_end: date,
    parse_date: Callable[[Any], Optional[date]],
) -> Tuple[date, date]:
    """Compute padded trading-calendar date bounds covering candidate anchors."""
    all_anchor_dates = [
        parsed
        for row in rows
        for field_name in (
            "announcement_date", "record_date", "share_arrival_date", "ex_date"
        )
        if (parsed := parse_date(row.get(field_name))) is not None
    ]
    calendar_start = (
        min(all_anchor_dates) - timedelta(days=10)
        if all_anchor_dates else normalized_start
    )
    calendar_end = (
        max(all_anchor_dates) + timedelta(days=10)
        if all_anchor_dates else normalized_end
    )
    return calendar_start, calendar_end


__all__ = [
    "normalize_title_text",
    "load_special_action_rows",
    "load_adjacent_event_dates",
    "compute_calendar_bounds",
    "build_special_action_target_groups",
    "prefilter_special_action_scan_items",
    "reuse_persisted_title_classifications",
    "build_classification_events_payload",
    "persist_window_announcement_governance",
]
