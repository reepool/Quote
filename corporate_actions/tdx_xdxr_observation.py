"""TDX XDXR historical observation backfill and reconciliation services.

Migrates verbatim from ``data_manager.py``:
- ``_build_tdx_raw_event_row`` (L17711-17732, delegated to ``corporate_actions.policies``)
- ``reconcile_tdx_xdxr_history`` (L33792-34349)
- ``backfill_tdx_xdxr_history`` (L34351-34720)
"""

from __future__ import annotations

import asyncio
import logging
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Set

import pandas as pd

from corporate_actions.policies import (
    build_tdx_raw_event_row,
    date_from_any,
    date_text,
)

logger = logging.getLogger("quote_system.corporate_actions.tdx_xdxr_observation")


async def reconcile_tdx_xdxr_history(
    service: Any,
    *,
    start_date: date,
    end_date: date,
    instrument_ids: List[str],
    reference_sources: Optional[List[str]] = None,
    sample_limit: int = 20,
) -> Dict[str, Any]:
    """Reconcile TDX actions with independent cumulative-factor evidence."""
    normalized_ids = list(dict.fromkeys(
        str(item).strip() for item in (instrument_ids or []) if str(item).strip()
    ))
    sources = list(dict.fromkeys(
        str(item).strip().lower()
        for item in (reference_sources or ["baostock", "akshare"])
        if str(item).strip()
    ))
    tdx_rows: List[Dict[str, Any]] = []
    reference_rows: List[Dict[str, Any]] = []
    for offset in range(0, len(normalized_ids), 500):
        chunk = normalized_ids[offset: offset + 500]
        placeholders = ", ".join(f":id_{idx}" for idx in range(len(chunk)))
        source_placeholders = ", ".join(
            f":source_{idx}" for idx in range(len(sources))
        )
        params: Dict[str, Any] = {
            f"id_{idx}": instrument_id
            for idx, instrument_id in enumerate(chunk)
        }
        params.update({
            f"source_{idx}": source
            for idx, source in enumerate(sources)
        })
        params.update({
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        })
        tdx_rows.extend(await service.db_ops.execute_read_query(
            f"""
            SELECT instrument_id, date(ex_date) AS ex_date,
                   factor, cumulative_factor, validation_result,
                   pre_close, fenhong, songzhuangu, peigu, peigujia
            FROM adjustment_factors_tdx
            WHERE instrument_id IN ({placeholders})
              AND date(ex_date) BETWEEN :start_date AND :end_date
            ORDER BY instrument_id, ex_date
            """,
            params,
        ))
        reference_rows.extend(await service.db_ops.execute_read_query(
            f"""
            SELECT instrument_id, date(ex_date) AS ex_date, source,
                   factor, cumulative_factor
            FROM adjustment_factors
            WHERE instrument_id IN ({placeholders})
              AND date(ex_date) <= :end_date
              AND lower(source) IN ({source_placeholders})
            ORDER BY instrument_id, ex_date
            """,
            params,
        ))

    def _positive_float(value: Any) -> Optional[float]:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        if pd.isna(number) or number <= 0:
            return None
        return number

    def _exchange_for(instrument_id: str) -> Optional[str]:
        normalized = str(instrument_id or "").upper()
        if normalized.endswith(".SH"):
            return "SSE"
        if normalized.endswith(".SZ"):
            return "SZSE"
        if normalized.endswith((".BJ", ".BSE")):
            return "BSE"
        return None

    def _factor_diff(left: Optional[float], right: Optional[float]) -> Optional[float]:
        if left is None or right is None or right <= 0:
            return None
        return abs((left / right) - 1.0)

    def _action_bucket(item: Dict[str, Any]) -> str:
        cash = float(item.get("fenhong") or 0.0) > 0
        bonus = float(item.get("songzhuangu") or 0.0) > 0
        rights = float(item.get("peigu") or 0.0) > 0
        active = sum((cash, bonus, rights))
        if active > 1:
            return "mixed"
        if cash:
            return "cash_only"
        if bonus:
            return "bonus_only"
        if rights:
            return "rights_only"
        return "no_standard_action"

    def _decade_bucket(item: Dict[str, Any], key: str) -> str:
        value = item.get(key)
        parsed = value if isinstance(value, date) else date_from_any(value)
        return f"{parsed.year // 10 * 10}s" if parsed else "unknown"

    def _session_distance(left: date, right: date, sessions: List[date]) -> int:
        if left == right:
            return 0
        if right > left:
            return bisect_right(sessions, right) - bisect_right(sessions, left)
        return -(bisect_right(sessions, left) - bisect_right(sessions, right))

    tdx_events: List[Dict[str, Any]] = []
    seen_tdx: Set[tuple[str, date]] = set()
    for row in tdx_rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        ex_date = date_from_any(row.get("ex_date"))
        if not instrument_id or ex_date is None:
            continue
        key = (instrument_id, ex_date)
        if key in seen_tdx:
            continue
        seen_tdx.add(key)
        validation_result = str(row.get("validation_result") or "")
        comparable_factor = (
            None
            if (validation_result.startswith("pending_")
                and validation_result != "pending_cumulative_missing_pre_close")
            else _positive_float(row.get("factor"))
        )
        tdx_events.append({
            "instrument_id": instrument_id,
            "ex_date": ex_date,
            "factor": comparable_factor,
            "source": "tdx_xdxr",
            "validation_result": validation_result,
            "pre_close": float(row.get("pre_close") or 0.0),
            "fenhong": float(row.get("fenhong") or 0.0),
            "songzhuangu": float(row.get("songzhuangu") or 0.0),
            "peigu": float(row.get("peigu") or 0.0),
            "peigujia": float(row.get("peigujia") or 0.0),
        })

    reference_groups: Dict[tuple[str, str], List[Dict[str, Any]]] = {}
    for row in reference_rows:
        instrument_id = str(row.get("instrument_id") or "").strip()
        source = str(row.get("source") or "unknown").lower()
        ex_date = date_from_any(row.get("ex_date"))
        if not instrument_id or ex_date is None:
            continue
        reference_groups.setdefault((instrument_id, source), []).append({
            **row,
            "instrument_id": instrument_id,
            "source": source,
            "ex_date": ex_date,
        })

    reference_events: List[Dict[str, Any]] = []
    seen_reference: Set[tuple[str, str, date]] = set()
    for (instrument_id, source), rows in sorted(reference_groups.items()):
        previous_cumulative: Optional[float] = None
        for row in sorted(rows, key=lambda item: item["ex_date"]):
            cumulative = _positive_float(row.get("cumulative_factor"))
            stored_factor = _positive_float(row.get("factor"))
            if cumulative is not None and previous_cumulative is not None:
                comparable_factor = cumulative / previous_cumulative
                if abs(comparable_factor - 1.0) <= 1e-12:
                    previous_cumulative = cumulative
                    continue
            elif stored_factor is not None and abs(stored_factor - 1.0) > 1e-12:
                comparable_factor = stored_factor
            elif cumulative is not None and abs(cumulative - 1.0) > 1e-12:
                # A complete history starts from a unit baseline, but old
                # persisted BaoStock series can begin at their first event.
                comparable_factor = cumulative
            else:
                if cumulative is not None:
                    previous_cumulative = cumulative
                continue
            if cumulative is not None:
                previous_cumulative = cumulative
            ex_date = row["ex_date"]
            if ex_date < start_date or ex_date > end_date:
                continue
            key = (instrument_id, source, ex_date)
            if key in seen_reference:
                continue
            seen_reference.add(key)
            reference_events.append({
                "instrument_id": instrument_id,
                "ex_date": ex_date,
                "factor": comparable_factor,
                "cumulative_factor": cumulative,
                "source": source,
            })

    calendar_start = start_date - timedelta(days=14)
    calendar_end = end_date + timedelta(days=14)
    sessions_by_exchange: Dict[str, List[date]] = {}
    warnings: List[str] = []
    requested_exchanges = sorted({
        exchange
        for instrument_id in normalized_ids
        if (exchange := _exchange_for(instrument_id)) is not None
    })
    for exchange in requested_exchanges:
        records = await service.db_ops.get_trading_calendar_records(
            exchange,
            calendar_start,
            calendar_end,
        )
        sessions = sorted({
            parsed
            for record in records
            if record.get("is_trading_day")
            if (parsed := date_from_any(record.get("date"))) is not None
        })
        sessions_by_exchange[exchange] = sessions
        if not sessions:
            warnings.append(
                f"trading calendar evidence unavailable for {exchange}"
            )

    tdx_by_instrument: Dict[str, List[Dict[str, Any]]] = {}
    reference_by_instrument: Dict[str, List[Dict[str, Any]]] = {}
    for event in tdx_events:
        tdx_by_instrument.setdefault(event["instrument_id"], []).append(event)
    for event in reference_events:
        reference_by_instrument.setdefault(event["instrument_id"], []).append(event)

    exact_matches: List[Dict[str, Any]] = []
    shifted_matches: List[Dict[str, Any]] = []
    factor_conflicts: List[Dict[str, Any]] = []
    reference_only: List[Dict[str, Any]] = []
    tdx_only: List[Dict[str, Any]] = []
    calendar_unavailable_instruments: Set[str] = set()
    max_session_distance = 3
    factor_tolerance = 0.05

    for instrument_id in sorted(set(tdx_by_instrument) | set(reference_by_instrument)):
        tdx_items = sorted(
            tdx_by_instrument.get(instrument_id, []),
            key=lambda item: item["ex_date"],
        )
        reference_items = sorted(
            reference_by_instrument.get(instrument_id, []),
            key=lambda item: (item["ex_date"], item["source"]),
        )
        used_tdx: Set[int] = set()
        used_reference: Set[int] = set()

        exact_candidates = []
        for tdx_idx, tdx_event in enumerate(tdx_items):
            for ref_idx, reference_event in enumerate(reference_items):
                if tdx_event["ex_date"] != reference_event["ex_date"]:
                    continue
                difference = _factor_diff(
                    tdx_event.get("factor"), reference_event.get("factor")
                )
                if difference is not None and difference <= factor_tolerance:
                    exact_candidates.append((
                        difference,
                        tdx_event["ex_date"],
                        reference_event["source"],
                        tdx_idx,
                        ref_idx,
                    ))
        for difference, _, _, tdx_idx, ref_idx in sorted(exact_candidates):
            if tdx_idx in used_tdx or ref_idx in used_reference:
                continue
            used_tdx.add(tdx_idx)
            used_reference.add(ref_idx)
            exact_matches.append({
                "instrument_id": instrument_id,
                "tdx_ex_date": tdx_items[tdx_idx]["ex_date"],
                "reference_ex_date": reference_items[ref_idx]["ex_date"],
                "tdx_factor": tdx_items[tdx_idx].get("factor"),
                "reference_factor": reference_items[ref_idx].get("factor"),
                "factor_diff_pct": difference * 100.0,
                "trading_session_distance": 0,
                "source": reference_items[ref_idx]["source"],
                "reason": "exact_factor_match",
            })

        exchange = _exchange_for(instrument_id)
        sessions = sessions_by_exchange.get(exchange or "", [])
        remaining_tdx = [idx for idx in range(len(tdx_items)) if idx not in used_tdx]
        remaining_reference = [
            idx for idx in range(len(reference_items))
            if idx not in used_reference
        ]
        if remaining_tdx and remaining_reference and not sessions:
            if any(
                tdx_items[tdx_idx]["ex_date"] != reference_items[ref_idx]["ex_date"]
                for tdx_idx in remaining_tdx
                for ref_idx in remaining_reference
            ):
                calendar_unavailable_instruments.add(instrument_id)

        shifted_candidates = []
        if sessions:
            for tdx_idx in remaining_tdx:
                for ref_idx in remaining_reference:
                    tdx_event = tdx_items[tdx_idx]
                    reference_event = reference_items[ref_idx]
                    if tdx_event["ex_date"] == reference_event["ex_date"]:
                        continue
                    session_distance = _session_distance(
                        tdx_event["ex_date"], reference_event["ex_date"], sessions
                    )
                    if abs(session_distance) > max_session_distance:
                        continue
                    difference = _factor_diff(
                        tdx_event.get("factor"), reference_event.get("factor")
                    )
                    if difference is None or difference > factor_tolerance:
                        continue
                    shifted_candidates.append((
                        abs(session_distance),
                        difference,
                        abs((reference_event["ex_date"] - tdx_event["ex_date"]).days),
                        tdx_event["ex_date"],
                        reference_event["ex_date"],
                        reference_event["source"],
                        session_distance,
                        tdx_idx,
                        ref_idx,
                    ))
        for candidate in sorted(shifted_candidates):
            *_, session_distance, tdx_idx, ref_idx = candidate
            if tdx_idx in used_tdx or ref_idx in used_reference:
                continue
            used_tdx.add(tdx_idx)
            used_reference.add(ref_idx)
            tdx_event = tdx_items[tdx_idx]
            reference_event = reference_items[ref_idx]
            shifted_matches.append({
                "instrument_id": instrument_id,
                "tdx_ex_date": tdx_event["ex_date"],
                "reference_ex_date": reference_event["ex_date"],
                "tdx_factor": tdx_event.get("factor"),
                "reference_factor": reference_event.get("factor"),
                "factor_diff_pct": (
                    _factor_diff(
                        tdx_event.get("factor"), reference_event.get("factor")
                    ) or 0.0
                ) * 100.0,
                "trading_session_distance": session_distance,
                "calendar_day_distance": (
                    reference_event["ex_date"] - tdx_event["ex_date"]
                ).days,
                "source": reference_event["source"],
                "reason": "provider_date_shift_factor_match",
            })

        conflict_candidates = []
        for tdx_idx, tdx_event in enumerate(tdx_items):
            if tdx_idx in used_tdx:
                continue
            for ref_idx, reference_event in enumerate(reference_items):
                if ref_idx in used_reference:
                    continue
                if tdx_event["ex_date"] == reference_event["ex_date"]:
                    session_distance = 0
                elif sessions:
                    session_distance = _session_distance(
                        tdx_event["ex_date"], reference_event["ex_date"], sessions
                    )
                    if abs(session_distance) > max_session_distance:
                        continue
                else:
                    continue
                difference = _factor_diff(
                    tdx_event.get("factor"), reference_event.get("factor")
                )
                if difference is None or difference <= factor_tolerance:
                    continue
                conflict_candidates.append((
                    abs(session_distance),
                    abs((reference_event["ex_date"] - tdx_event["ex_date"]).days),
                    difference,
                    tdx_event["ex_date"],
                    reference_event["ex_date"],
                    reference_event["source"],
                    session_distance,
                    tdx_idx,
                    ref_idx,
                ))
        for candidate in sorted(conflict_candidates):
            *_, session_distance, tdx_idx, ref_idx = candidate
            if tdx_idx in used_tdx or ref_idx in used_reference:
                continue
            used_tdx.add(tdx_idx)
            used_reference.add(ref_idx)
            tdx_event = tdx_items[tdx_idx]
            reference_event = reference_items[ref_idx]
            factor_conflicts.append({
                "instrument_id": instrument_id,
                "tdx_ex_date": tdx_event["ex_date"],
                "reference_ex_date": reference_event["ex_date"],
                "tdx_factor": tdx_event.get("factor"),
                "reference_factor": reference_event.get("factor"),
                "factor_diff_pct": (
                    _factor_diff(
                        tdx_event.get("factor"), reference_event.get("factor")
                    ) or 0.0
                ) * 100.0,
                "trading_session_distance": session_distance,
                "source": reference_event["source"],
                "pre_close": tdx_event.get("pre_close", 0.0),
                "fenhong": tdx_event.get("fenhong", 0.0),
                "songzhuangu": tdx_event.get("songzhuangu", 0.0),
                "peigu": tdx_event.get("peigu", 0.0),
                "peigujia": tdx_event.get("peigujia", 0.0),
                "validation_result": tdx_event.get("validation_result"),
                "reason": "nearby_factor_conflict",
            })

        tdx_only.extend(
            event for idx, event in enumerate(tdx_items) if idx not in used_tdx
        )
        reference_only.extend(
            event
            for idx, event in enumerate(reference_items)
            if idx not in used_reference
        )

    bounded_limit = max(0, int(sample_limit or 0))
    source_distribution = dict(Counter(
        event["source"] for event in reference_events
    ))
    if not reference_events:
        status = "unavailable"
        warnings.append("independent production factor evidence unavailable")
    elif calendar_unavailable_instruments:
        status = "unavailable"
        warnings.append(
            "trading calendar evidence unavailable for shifted-date reconciliation"
        )
    elif reference_only or factor_conflicts:
        status = "partial"
    else:
        status = "success"

    def _serialize_match(item: Dict[str, Any]) -> Dict[str, Any]:
        return {
            **item,
            "tdx_ex_date": date_text(item.get("tdx_ex_date")),
            "reference_ex_date": date_text(item.get("reference_ex_date")),
        }

    reference_only_samples = [
        {
            "instrument_id": item["instrument_id"],
            "ex_date": date_text(item["ex_date"]),
            "factor": item.get("factor"),
            "source": item["source"],
            "reason": "reference_factor_change_unmatched",
        }
        for item in reference_only[:bounded_limit]
    ]
    tdx_only_samples = [
        {
            "instrument_id": item["instrument_id"],
            "ex_date": date_text(item["ex_date"]),
            "factor": item.get("factor"),
            "pre_close": item.get("pre_close", 0.0),
            "fenhong": item.get("fenhong", 0.0),
            "songzhuangu": item.get("songzhuangu", 0.0),
            "peigu": item.get("peigu", 0.0),
            "peigujia": item.get("peigujia", 0.0),
            "validation_result": item.get("validation_result"),
            "source": "tdx_xdxr",
            "reason": "tdx_event_unmatched_by_reference_factor",
        }
        for item in tdx_only[:bounded_limit]
    ]

    totals = {
        "tdx_events": len(tdx_events),
        "reference_factor_changes": len(reference_events),
        "reference_events": len(reference_events),
        "exact_factor_matches": len(exact_matches),
        "shifted_factor_matches": len(shifted_matches),
        "factor_conflicts": len(factor_conflicts),
        "reference_factor_change_only": len(reference_only),
        "reference_factor_change_only_instruments": len({
            item["instrument_id"] for item in reference_only
        }),
        "tdx_event_only": len(tdx_only),
        "tdx_event_only_instruments": len({
            item["instrument_id"] for item in tdx_only
        }),
        "calendar_unavailable_instruments": len(calendar_unavailable_instruments),
        # Compatibility aliases for existing result consumers.
        "overlap_events": len(exact_matches),
        "reference_only_events": len(reference_only),
        "reference_only_instruments": len({
            item["instrument_id"] for item in reference_only
        }),
        "tdx_only_events": len(tdx_only),
        "tdx_only_instruments": len({
            item["instrument_id"] for item in tdx_only
        }),
    }
    return {
        "status": status,
        "reference_sources": sources,
        "reference_source_distribution": source_distribution,
        "matching_policy": {
            "max_trading_session_distance": max_session_distance,
            "factor_tolerance_pct": factor_tolerance * 100.0,
        },
        "totals": totals,
        "exact_match_samples": [
            _serialize_match(item) for item in exact_matches[:bounded_limit]
        ],
        "shifted_match_samples": [
            _serialize_match(item) for item in shifted_matches[:bounded_limit]
        ],
        "factor_conflict_samples": [
            _serialize_match(item) for item in factor_conflicts[:bounded_limit]
        ],
        "reference_factor_change_only_samples": reference_only_samples,
        "tdx_event_only_samples": tdx_only_samples,
        "reference_only_samples": reference_only_samples,
        "tdx_only_samples": tdx_only_samples,
        "calendar_unavailable_instrument_ids": sorted(
            calendar_unavailable_instruments
        )[:bounded_limit],
        "distributions": {
            "factor_conflicts_by_action": dict(Counter(
                _action_bucket(item) for item in factor_conflicts
            )),
            "factor_conflicts_by_decade": dict(Counter(
                _decade_bucket(item, "tdx_ex_date")
                for item in factor_conflicts
            )),
            "reference_factor_change_only_by_source": dict(Counter(
                item["source"] for item in reference_only
            )),
            "reference_factor_change_only_by_decade": dict(Counter(
                _decade_bucket(item, "ex_date") for item in reference_only
            )),
            "tdx_event_only_by_action": dict(Counter(
                _action_bucket(item) for item in tdx_only
            )),
            "tdx_event_only_by_decade": dict(Counter(
                _decade_bucket(item, "ex_date") for item in tdx_only
            )),
        },
        "warnings": list(dict.fromkeys(warnings)),
    }


async def backfill_tdx_xdxr_history(
    service: Any,
    exchanges: Optional[List[str]] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instrument_ids: Optional[List[str]] = None,
    instrument_date_ranges: Optional[Dict[str, Dict[str, Any]]] = None,
    limit: Optional[int] = None,
    derive_factors: bool = True,
    repair_universe_mode: str = "historical_backfill",
    override_lifecycle_filter: bool = False,
    per_instrument_timeout_sec: Optional[int] = 30,
    progress_log_every: int = 200,
    dry_run: bool = False,
    *,
    xdxr_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """Backfill raw TDX XDXR history without dropping uncomputable events.

    Raw events are always isolated in ``adjustment_factors_tdx``. When a
    prior close is available, the optional derivation pass updates the same
    row with computed audit factors. Existing computed fields are preserved
    by the raw-event upsert pass.
    """
    if start_date is None:
        start_date = date(1990, 1, 1)
    if end_date is None:
        end_date = date.today()
    if end_date < start_date:
        raise ValueError(f"end_date {end_date} is earlier than start_date {start_date}")

    exchanges = [str(item).upper() for item in (exchanges or ["SSE", "SZSE", "BSE"])]
    exchanges = list(dict.fromkeys(exchanges))
    unsupported = sorted(set(exchanges) - {"SSE", "SZSE", "BSE"})
    if unsupported:
        raise ValueError(f"Unsupported A-share exchanges: {unsupported}")

    tdx_source = xdxr_client
    if tdx_source is None:
        source_factory = await service._ensure_source_factory()
        tdx_source = source_factory._find_source_by_base_name("pytdx") or (
            await source_factory.ensure_source_ready("pytdx")
            if hasattr(source_factory, "ensure_source_ready")
            else None
        )
    if not tdx_source or not hasattr(tdx_source, "get_xdxr_events"):
        return {
            "status": "failed",
            "operation": "tdx_xdxr_history_backfill",
            "dry_run": bool(dry_run),
            "error": "pytdx XDXR source unavailable",
            "totals": {"errors": 1},
            "by_exchange": {},
        }

    result: Dict[str, Any] = {
        "status": "dry_run" if dry_run else "success",
        "operation": "tdx_xdxr_history_backfill",
        "dry_run": bool(dry_run),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "exchanges": exchanges,
        "derive_factors": bool(derive_factors),
        "by_exchange": {},
        "totals": {
            "input_instruments": 0,
            "eligible_instruments": 0,
            "processed_instruments": 0,
            "empty_instruments": 0,
            "raw_events": 0,
            "saved_events": 0,
            "existing_events_refreshed": 0,
            "derived_factors": 0,
            "pending_factors": 0,
            "lifecycle_filtered_events": 0,
            "timeouts": 0,
            "errors": 0,
        },
        "warnings": [],
        "errors": [],
        "samples": [],
        "event_instrument_ids": [],
        "event_dates_by_instrument": {},
        "pending_factor_instrument_ids": [],
    }
    event_instrument_ids: Set[str] = set()
    event_dates_by_instrument: Dict[str, Set[str]] = defaultdict(set)
    pending_factor_instrument_ids: Set[str] = set()

    for exchange in exchanges:
        if xdxr_client is not None:
            try:
                await xdxr_client.prepare_exchange(exchange)
            except ConnectionError as exc:
                reason = str(exc)
                result["by_exchange"][exchange] = {
                    "status": "source_unavailable",
                    "error": reason,
                    "processed_instruments": 0,
                    "errors": 1,
                    "timeouts": 0,
                }
                result["errors"].append(reason)
                result["totals"]["errors"] += 1
                continue
        raw_instruments = await service.db_ops.get_repair_universe_instruments(
            exchange,
            instrument_types=["stock"],
        )
        instruments, universe_diag = await service.filter_repair_universe(
            raw_instruments,
            start_date=start_date,
            end_date=end_date,
            mode=repair_universe_mode,
            instrument_ids=instrument_ids,
            override_lifecycle_filter=override_lifecycle_filter,
            limit=limit,
            dry_run=dry_run,
        )
        stats = {
            "input_instruments": len(raw_instruments),
            "eligible_instruments": len(instruments),
            "processed_instruments": 0,
            "empty_instruments": 0,
            "raw_events": 0,
            "saved_events": 0,
            "existing_events_refreshed": 0,
            "derived_factors": 0,
            "pending_factors": 0,
            "lifecycle_filtered_events": 0,
            "timeouts": 0,
            "errors": 0,
            "repair_universe": universe_diag,
        }

        for idx, instrument in enumerate(instruments, start=1):
            instrument_id = instrument["instrument_id"]
            symbol = instrument["symbol"]
            effective_start = date_from_any(
                instrument.get("_repair_start_date")
            ) or start_date
            effective_end = date_from_any(
                instrument.get("_repair_end_date")
            ) or end_date
            frozen_range = (instrument_date_ranges or {}).get(instrument_id) or {}
            effective_start = date_from_any(
                frozen_range.get("start_date")
            ) or effective_start
            effective_end = date_from_any(
                frozen_range.get("end_date")
            ) or effective_end
            coverage_start = effective_start if frozen_range else start_date
            coverage_end = effective_end if frozen_range else end_date
            try:
                event_coro = tdx_source.get_xdxr_events(instrument_id)
                events = (
                    await asyncio.wait_for(event_coro, timeout=per_instrument_timeout_sec)
                    if per_instrument_timeout_sec
                    else await event_coro
                )
                events = list(events or [])
                filtered_events = []
                missing_event_dates = 0
                for event in events:
                    event_date = date_from_any(event.get("date") or event.get("ex_date"))
                    if event_date is None:
                        missing_event_dates += 1
                        continue
                    if effective_start <= event_date <= effective_end:
                        filtered_events.append(event)
                stats["lifecycle_filtered_events"] += max(
                    0, len(events) - len(filtered_events)
                )

                if not filtered_events:
                    if not dry_run:
                        await service.db_ops.upsert_corporate_action_instrument_status({
                            "instrument_id": instrument_id,
                            "source": "tdx",
                            "source_profile": "tdx_xdxr",
                            "coverage_status": (
                                "partial_missing_fields"
                                if missing_event_dates else "complete_no_events"
                            ),
                            "event_count": 0,
                            "missing_ex_date_count": missing_event_dates,
                            "requested_start_date": coverage_start,
                            "requested_end_date": coverage_end,
                            "earliest_event_date": None,
                            "latest_event_date": None,
                            "ingestion_run_id": (
                                f"tdx_xdxr_{start_date:%Y%m%d}_{end_date:%Y%m%d}"
                            ),
                        })
                    stats["empty_instruments"] += 1
                    stats["processed_instruments"] += 1
                    continue

                raw_rows = [
                    row
                    for row in (
                        build_tdx_raw_event_row(instrument_id, event)
                        for event in filtered_events
                    )
                    if row is not None
                ]
                if raw_rows:
                    event_instrument_ids.add(instrument_id)
                event_dates = {
                    date_from_any(row.get("ex_date"))
                    for row in raw_rows
                }
                event_dates_by_instrument[instrument_id].update(
                    event_date.isoformat()
                    for event_date in event_dates
                    if event_date is not None
                )
                existing_rows = await service.db_ops.execute_read_query(
                    """
                    SELECT ex_date, pre_close, validation_result
                    FROM adjustment_factors_tdx
                    WHERE instrument_id = :instrument_id
                    """,
                    {"instrument_id": instrument_id},
                )
                existing_dates = {
                    date_from_any(row.get("ex_date"))
                    for row in existing_rows
                }
                computed_dates = {
                    date_from_any(row.get("ex_date"))
                    for row in existing_rows
                    if float(row.get("pre_close") or 0.0) > 0
                }

                stats["raw_events"] += len(raw_rows)
                stats["existing_events_refreshed"] += len(event_dates & existing_dates)
                derived_dates = set()
                if not dry_run:
                    saved_events = await service.db_ops.save_tdx_audit_factors(
                        raw_rows,
                        preserve_computed_fields=True,
                    )
                    stats["saved_events"] += saved_events
                    if xdxr_client is not None and saved_events != len(raw_rows):
                        raise RuntimeError(
                            f"XDXR raw write incomplete: {saved_events}/{len(raw_rows)}"
                        )

                if derive_factors:
                    pre_close_overrides = await service.db_ops.get_xdxr_pre_close_overrides(
                        instrument_id,
                        [event_date for event_date in event_dates if event_date is not None],
                    )
                    logger.debug(
                        "[CorporateActionObservationService] XDXR prior-close evidence "
                        "%s: local=%d events=%d",
                        instrument_id,
                        len(pre_close_overrides),
                        len(event_dates),
                    )
                    factor_coro = tdx_source.get_adjustment_factors(
                        instrument_id,
                        symbol,
                        datetime.combine(effective_start, datetime.min.time()),
                        datetime.combine(effective_end, datetime.max.time()),
                        pre_close_overrides=pre_close_overrides,
                        **({"events": filtered_events} if xdxr_client is not None else {}),
                    )
                    factors = (
                        await asyncio.wait_for(factor_coro, timeout=per_instrument_timeout_sec)
                        if per_instrument_timeout_sec
                        else await factor_coro
                    )
                    for factor in factors or []:
                        factor.setdefault("validation_result", "computed_unvalidated")
                        factor.setdefault("source", "tdx_xdxr")
                        derived_date = date_from_any(factor.get("ex_date"))
                        if derived_date is not None and not factor.get("preserve_cumulative_factor"):
                            derived_dates.add(derived_date)
                    if factors:
                        if dry_run:
                            stats["derived_factors"] += len(factors)
                        else:
                            saved_factors = await service.db_ops.save_tdx_audit_factors(factors)
                            stats["derived_factors"] += saved_factors
                            if xdxr_client is not None and saved_factors != len(factors):
                                raise RuntimeError(
                                    f"XDXR factor write incomplete: {saved_factors}/{len(factors)}"
                                )

                pending_event_dates = event_dates - computed_dates - derived_dates
                if xdxr_client is not None and derive_factors:
                    pending_event_dates.update(
                        date_from_any(f.get("ex_date")) for f in factors or []
                        if f.get("preserve_cumulative_factor")
                    )
                stats["pending_factors"] += len(pending_event_dates)
                if pending_event_dates:
                    pending_factor_instrument_ids.add(instrument_id)
                if not dry_run:
                    valid_event_dates = sorted(
                        event_date
                        for event_date in event_dates
                        if event_date is not None
                    )
                    await service.db_ops.upsert_corporate_action_instrument_status({
                        "instrument_id": instrument_id,
                        "source": "tdx",
                        "source_profile": "tdx_xdxr",
                        "coverage_status": (
                            "partial_missing_fields"
                            if missing_event_dates else "complete_with_events"
                        ),
                        "event_count": len(raw_rows),
                        "missing_ex_date_count": missing_event_dates,
                        "requested_start_date": coverage_start,
                        "requested_end_date": coverage_end,
                        "earliest_event_date": (
                            valid_event_dates[0] if valid_event_dates else None
                        ),
                        "latest_event_date": (
                            valid_event_dates[-1] if valid_event_dates else None
                        ),
                        "ingestion_run_id": (
                            f"tdx_xdxr_{start_date:%Y%m%d}_{end_date:%Y%m%d}"
                        ),
                    })
                stats["processed_instruments"] += 1
            except asyncio.TimeoutError:
                stats["timeouts"] += 1
                result["samples"].append({
                    "instrument_id": instrument_id,
                    "exchange": exchange,
                    "reason": "timeout",
                })
            except Exception as exc:
                stats["errors"] += 1
                result["errors"].append(f"{instrument_id}: {exc}")
                if len(result["samples"]) < 20:
                    result["samples"].append({
                        "instrument_id": instrument_id,
                        "exchange": exchange,
                        "reason": str(exc),
                    })

            if progress_log_every and idx % progress_log_every == 0:
                logger.info(
                    "[CorporateActionObservationService] XDXR history progress "
                    "%s: %d/%d events=%d errors=%d timeouts=%d",
                    exchange,
                    idx,
                    len(instruments),
                    stats["raw_events"],
                    stats["errors"],
                    stats["timeouts"],
                )

        result["by_exchange"][exchange] = stats
        for key in result["totals"]:
            result["totals"][key] += int(stats.get(key, 0) or 0)

    result["samples"] = result["samples"][:20]
    result["errors"] = result["errors"][:50]
    result["event_instrument_ids"] = sorted(event_instrument_ids)
    result["event_dates_by_instrument"] = {
        instrument_id: sorted(event_dates)
        for instrument_id, event_dates in sorted(
            event_dates_by_instrument.items()
        )
        if event_dates
    }
    result["pending_factor_instrument_ids"] = sorted(
        pending_factor_instrument_ids
    )
    if result["totals"]["errors"] or result["totals"]["timeouts"]:
        result["status"] = (
            "failed"
            if xdxr_client is not None and not result["totals"]["processed_instruments"]
            else "partial"
        )
    return result


__all__ = [
    "build_tdx_raw_event_row",
    "reconcile_tdx_xdxr_history",
    "backfill_tdx_xdxr_history",
]
