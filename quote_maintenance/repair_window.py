"""Pure lifecycle repair-window resolution and summary formatting helpers."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, Optional

from utils.config_manager import config_manager

from .models import coerce_date


def resolve_repair_window(
    instrument: Dict[str, Any],
    *,
    start_date: Optional[date],
    end_date: date,
    mode: str,
    config: Dict[str, Any],
    lifecycle_evidence: Optional[Dict[str, Any]] = None,
    latest_quote_date: Optional[date] = None,
    first_quote_date: Optional[date] = None,
    override_lifecycle_filter: bool = False,
) -> Dict[str, Any]:
    """Return lifecycle-aware repair window for one local instrument row."""
    requested_start = start_date
    requested_end = end_date
    if override_lifecycle_filter:
        return {
            "eligible": True,
            "start_date": requested_start,
            "end_date": requested_end,
            "reason": "override",
            "clipped": False,
        }

    start = requested_start
    end = requested_end
    status = str(instrument.get("status") or "").strip().lower()
    instrument_type = str(instrument.get("type") or "").strip().lower()
    exchange = str(instrument.get("exchange") or "").strip().upper()
    is_active = instrument.get("is_active")
    trading_status = instrument.get("trading_status")
    listed = coerce_date(instrument.get("listed_date"))
    delisted = coerce_date(instrument.get("delisted_date"))

    if start is None:
        start = listed
    elif listed and start < listed:
        start = listed

    if start is None:
        return {
            "eligible": False,
            "reason": "missing_lifecycle_start",
            "start_date": None,
            "end_date": end,
            "clipped": False,
        }

    if listed and listed > requested_end:
        return {
            "eligible": False,
            "reason": "before_listed_date",
            "start_date": start,
            "end_date": end,
            "clipped": True,
        }

    if delisted and end > delisted:
        end = delisted

    index_states = set(config.get("skip_index_lifecycle_states") or set())
    evidence = lifecycle_evidence or {}
    evidence_state = str(evidence.get("lifecycle_state") or "").strip().lower()
    lifecycle_state = evidence_state or status
    index_lifecycle_boundary = (
        coerce_date(evidence.get("_terminal_boundary"))
        or coerce_date(evidence.get("last_quote_date"))
        or coerce_date(evidence.get("effective_date"))
        or delisted
    )
    index_lifecycle_boundary_reason = (
        str(evidence.get("_terminal_boundary_reason") or "").strip() if evidence else ""
    )
    index_lifecycle_evidence_detail = (
        {
            "source": evidence.get("source"),
            "confidence": evidence.get("confidence"),
            "boundary_date": (
                index_lifecycle_boundary.isoformat() if index_lifecycle_boundary else None
            ),
            "boundary_field": evidence.get("_terminal_boundary_field"),
        }
        if evidence
        else {}
    )
    index_lifecycle_boundary_degraded = bool(evidence.get("_terminal_boundary_degraded"))
    has_governed_index_boundary = bool(
        instrument_type == "index"
        and exchange in {"SSE", "SZSE"}
        and evidence
        and index_lifecycle_boundary
        and not index_lifecycle_boundary_degraded
    )

    if (
        instrument_type == "index"
        and exchange in {"SSE", "SZSE"}
        and status in {"delisted", "inactive", "calculation_terminated"}
        and delisted is not None
        and latest_quote_date is not None
        and latest_quote_date < delisted
        and delisted - latest_quote_date <= timedelta(days=7)
        and not has_governed_index_boundary
    ):
        if requested_start and requested_start > latest_quote_date:
            return {
                "eligible": False,
                "reason": "index_delisted_after_last_quote_fallback",
                "start_date": start,
                "end_date": latest_quote_date,
                "clipped": True,
                "degraded_fallback": True,
            }
        if end > latest_quote_date:
            end = latest_quote_date
            lifecycle_state = "index_delisted_last_quote_fallback"

    if (
        exchange == "HKEX"
        and instrument_type == "stock"
        and status == "active"
        and trading_status in (None, 1, True, "1")
        and listed is None
    ):
        if first_quote_date is None:
            return {
                "eligible": False,
                "reason": "hkex_missing_listed_date_no_local_quote",
                "start_date": start,
                "end_date": end,
                "clipped": False,
            }
        if first_quote_date > requested_end:
            return {
                "eligible": False,
                "reason": "hkex_before_local_first_quote",
                "start_date": start,
                "end_date": end,
                "clipped": True,
            }
        if start < first_quote_date:
            start = first_quote_date
            lifecycle_state = "hkex_missing_listed_date_local_first_quote"

    if instrument_type == "index" and lifecycle_state in index_states:
        if index_lifecycle_boundary:
            if end > index_lifecycle_boundary:
                end = index_lifecycle_boundary
            if index_lifecycle_boundary_reason:
                lifecycle_state = index_lifecycle_boundary_reason
        else:
            return {
                "eligible": False,
                "reason": f"index_lifecycle_{lifecycle_state}",
                "start_date": start,
                "end_date": end,
                "clipped": False,
                "evidence": index_lifecycle_evidence_detail,
            }

    if (
        instrument_type == "index"
        and exchange in {"SSE", "SZSE"}
        and lifecycle_state not in index_states
        and lifecycle_state != "index_delisted_last_quote_fallback"
        and not has_governed_index_boundary
        and config.get("enable_local_stale_no_quote", True)
    ):
        stale_days = int(config.get("stale_no_quote_trading_days", 10) or 10)
        if latest_quote_date is not None and requested_end > latest_quote_date + timedelta(
            days=stale_days
        ):
            if end > latest_quote_date:
                end = latest_quote_date
            lifecycle_state = "index_lifecycle_stale_no_quote_fallback"

    if (
        exchange == "HKEX"
        and instrument_type == "stock"
        and trading_status in (0, "0", False)
        and status == "suspended"
    ):
        if latest_quote_date is not None:
            if requested_start and requested_start > latest_quote_date:
                return {
                    "eligible": False,
                    "reason": "hkex_suspended_after_last_quote",
                    "start_date": start,
                    "end_date": end,
                    "clipped": True,
                }
            if end > latest_quote_date:
                end = latest_quote_date
                lifecycle_state = "hkex_suspended"
        else:
            return {
                "eligible": False,
                "reason": "hkex_suspended_no_local_quote",
                "start_date": start,
                "end_date": end,
                "clipped": False,
            }

    if (
        mode in {"historical_backfill", "dry_run"}
        and instrument_type == "stock"
        and exchange in set(config_manager.get_exchange_rules().a_share_exchanges)
        and is_active in (False, 0, "0")
        and not delisted
        and status not in {"active", "active_quote"}
        and config.get("enable_a_share_stock_last_quote_fallback", True)
        and latest_quote_date is not None
    ):
        if requested_start and requested_start > latest_quote_date:
            return {
                "eligible": False,
                "reason": "a_share_stock_after_last_quote_fallback",
                "start_date": start,
                "end_date": latest_quote_date,
                "clipped": True,
                "degraded_fallback": True,
            }
        if end > latest_quote_date:
            end = latest_quote_date
        lifecycle_state = "a_share_stock_delisted_last_quote_fallback"

    if mode == "current_repair":
        if is_active in (False, 0, "0"):
            return {
                "eligible": False,
                "reason": "inactive_master_status",
                "start_date": start,
                "end_date": end,
                "clipped": False,
            }
        if config.get("current_repair_requires_tradable", True) and trading_status not in (
            None,
            1,
            True,
            "1",
        ):
            return {
                "eligible": False,
                "reason": "non_tradable_master_status",
                "start_date": start,
                "end_date": end,
                "clipped": False,
            }

    if mode in {"historical_backfill", "dry_run"}:
        inactive_without_boundary = (
            is_active in (False, 0, "0")
            and not delisted
            and not index_lifecycle_boundary
            and lifecycle_state != "a_share_stock_delisted_last_quote_fallback"
            and status not in {"active", "active_quote"}
        )
        if inactive_without_boundary:
            return {
                "eligible": False,
                "reason": "inactive_without_lifecycle_boundary",
                "start_date": start,
                "end_date": end,
                "clipped": False,
            }

    if start > end:
        if listed and listed > requested_end:
            reason = "before_listed_date"
        elif instrument_type == "index" and str(lifecycle_state).startswith("index_lifecycle_"):
            reason = lifecycle_state
        elif instrument_type == "index" and lifecycle_state in index_states | {"stale_no_quote"}:
            reason = index_lifecycle_boundary_reason or f"index_lifecycle_{lifecycle_state}"
        elif lifecycle_state == "index_delisted_last_quote_fallback":
            reason = "index_delisted_after_last_quote_fallback"
        elif delisted and requested_start and requested_start > delisted:
            reason = "after_delisted_date"
        else:
            reason = "outside_lifecycle_window"
        return {
            "eligible": False,
            "reason": reason,
            "start_date": start,
            "end_date": end,
            "clipped": True,
            "evidence": index_lifecycle_evidence_detail,
            "degraded_fallback": (
                bool(index_lifecycle_boundary_degraded) or reason.endswith("_fallback")
            ),
        }

    return {
        "eligible": True,
        "start_date": start,
        "end_date": end,
        "reason": lifecycle_state if lifecycle_state else "eligible",
        "clipped": start != requested_start or end != requested_end,
        "evidence": index_lifecycle_evidence_detail,
        "degraded_fallback": (
            bool(index_lifecycle_boundary_degraded)
            or str(lifecycle_state).endswith("_fallback")
        ),
    }


def format_repair_universe_summary(diagnostics: Optional[Dict[str, Any]]) -> str:
    """Return a compact report summary for repair-universe lifecycle filtering."""
    if not isinstance(diagnostics, dict) or not diagnostics:
        return ""
    reasons = diagnostics.get("reason_distribution") or {}
    reason_text = "，".join(f"{r}={c}" for r, c in list(reasons.items())[:5]) or "无"
    clip_reasons = diagnostics.get("clip_reason_distribution") or {}
    clip_text = "，".join(f"{r}={c}" for r, c in list(clip_reasons.items())[:5])
    samples = diagnostics.get("samples") or []
    sample_text = "；".join(
        str(s.get("instrument_id") or s.get("symbol") or "unknown")
        + f"({s.get('reason', 'unknown')})"
        for s in samples[:5]
        if isinstance(s, dict)
    )
    lines = [
        f"模式: {diagnostics.get('mode', 'unknown')}",
        (
            "标的: "
            f"输入={diagnostics.get('input_instrument_count', 0)}，"
            f"可修复={diagnostics.get('eligible_instrument_count', 0)}，"
            f"裁剪={diagnostics.get('clipped_instrument_count', 0)}，"
            f"生命周期跳过={diagnostics.get('skipped_instrument_count', 0)}"
        ),
        (
            "缺口跳过: "
            f"segments={diagnostics.get('skipped_gap_segment_count', 0)}，"
            f"missing_days={diagnostics.get('skipped_missing_days', 0)}"
        ),
        f"原因: {reason_text}",
    ]
    if clip_text:
        lines.append(f"裁剪原因: {clip_text}")
    if diagnostics.get("degraded_fallback_count"):
        lines.append(f"降级兜底: {diagnostics.get('degraded_fallback_count')}")
    current_refresh = diagnostics.get("current_master_refresh")
    if isinstance(current_refresh, dict) and current_refresh.get("requested"):
        lines.append(
            "显式主数据刷新: "
            f"{current_refresh.get('status', 'unknown')} "
            f"{current_refresh.get('scopes', [])}"
        )
    if sample_text:
        lines.append(f"样例: {sample_text}")
    warnings = diagnostics.get("warnings") or []
    if warnings:
        lines.append("警告: " + "；".join(str(item) for item in warnings[:3]))
    return "\n".join(lines)

__all__ = ["format_repair_universe_summary", "resolve_repair_window"]
