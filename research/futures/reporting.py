"""Pure futures report formatters shared by scheduler and Telegram layers.

Lives under ``research.futures`` so both ``scheduler.report_projector`` and
``utils.task_manager`` can import these pure helpers with zero layer violations.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Sequence, Tuple

_SEMANTIC_KEYS = ("new_business_date_rows", "source_upgrade_rows", "same_source_correction_rows", "post_cutoff_verified_unchanged_rows")
_QUALITY_RANK = {"missing": 0, "estimated": 1, "estimated_unverified": 1, "manual_override": 2, "backfilled_verified": 3, "official": 4, "official_parsed": 4}
_DCE_PAIRS = (
    ("challenge_count", "challenge_count"), ("challenge_backoff_seconds", "challenge_backoff_seconds"),
    ("dce_proxy_leases", "dce_proxy_lease_count"), ("dce_proxy_rotations", "dce_proxy_rotation_count"),
    ("dce_proxy_successes", "dce_proxy_success_count"), ("dce_proxy_failures", "dce_proxy_failure_count"),
    ("dce_proxy_expired", "dce_proxy_expired_count"), ("dce_route_rate_limits", "dce_route_rate_limit_count"),
    ("dce_payload_requests", "dce_payload_request_count"), ("dce_payload_cache_hits", "dce_payload_cache_hit_count"),
    ("dce_browser_timeouts", "dce_browser_timeout_count"), ("dce_circuit_breaks", "dce_circuit_break_count"),
    ("dce_circuit_hits", "dce_circuit_break_hit_count"),
)
_MASTER_COUNT_KEYS = (
    "instruments", "series", "initial_instruments", "final_instruments", "refreshed_instruments",
    "initial_series", "final_series", "refreshed_series", "contracts_discovered", "contracts_written",
    "would_write_contracts", "official_request_count", "master_discovery_candidates",
    "master_discovery_pending_review", "master_discovery_auto_promoted",
)
_DISCOVERY_COUNT_KEYS = ("candidates_discovered", "candidates_written", "would_write_candidates", "pending_review", "auto_promoted", "official_request_count")
_CAL_TOTAL_KEYS = ("rows_written", "trading_days", "closed_days", "unresolved_dates", "truncated_dates", "request_count")
_CAL_OPS_KEYS = ("rate_limit_count", "rate_limit_backoff_seconds", "batch_pause_count", "batch_pause_seconds")
_MASTER_OPS_KEYS = ("batch_pause_count", "batch_pause_seconds", "retry_backoff_count", "retry_backoff_seconds", "task_retry_passes", "task_retry_resolved", "failed_trade_dates")


def _status_badge(status: Any) -> Tuple[str, str]:
    text = str(status or "unknown")
    norm = text.lower()
    if norm == "success":
        return "✅", "成功"
    if norm in {"degraded", "warning", "partial"}:
        return "⚠️", "部分完成"
    if norm in {"skipped", "disabled", "unavailable", "dry_run"}:
        return "ℹ️", "未执行"
    if norm in {"failed", "error", "blocked"}:
        return "❌", "失败"
    return "ℹ️", text


def _kv(data: Dict[str, Any], pairs: Sequence[Tuple[str, str]]) -> str:
    return "\n".join(f"{label}: `{data.get(key, 0)}`" for label, key in pairs)


def _block(title: str, lines: Sequence[str], *, lead: str = "\n\n") -> str:
    return f"{lead}{title}:\n```text\n" + "\n".join(lines) + "\n```" if lines else ""


def _csv(values: Any) -> str:
    return ",".join(map(str, values or [])) or "none"


def _futures_series_exchange(item: Dict[str, Any]) -> str:
    parts = [p for p in str(item.get("series_id") or "").split(".") if p]
    if len(parts) >= 4:
        return parts[-2].upper()
    parts = [p for p in str(item.get("instrument_id") or "").split(".") if p]
    return parts[-1].upper() if len(parts) >= 3 else "UNKNOWN"


def _futures_result_exchange_label(result: Dict[str, Any]) -> str:
    exchanges = (result.get("scope_selection") or {}).get("exchanges") or []
    gov = result.get("trading_day_governance") or result.get("target_date_expansion") or {}
    if not exchanges:
        exchanges = gov.get("exchanges") or [e.get("exchange") for e in gov.get("expansions") or [] if e.get("exchange")]
    if not exchanges:
        exchanges = sorted({_futures_series_exchange(it) for it in result.get("series") or [] if _futures_series_exchange(it) != "UNKNOWN"})
    return ",".join(str(x).upper() for x in exchanges if x) or "configured"


def _summarize_futures_master_governance_results(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    counts = {k: 0 for k in ("candidates", "pending", "auto_promoted", "contracts_discovered", "contracts_written")}
    summaries, statuses = [], []
    for item in results:
        status, c = str(item.get("status") or "unknown"), item.get("counts") or {}
        statuses.append(status)
        for dst, src in (("candidates", "master_discovery_candidates"), ("pending", "master_discovery_pending_review"), ("auto_promoted", "master_discovery_auto_promoted"), ("contracts_discovered", "contracts_discovered"), ("contracts_written", "contracts_written")):
            counts[dst] += int(c.get(src, 0) or 0)
        summaries.append({
            "exchange": item.get("exchange"), "status": status, "source_profile": item.get("source_profile"),
            "start_date": item.get("start_date"), "end_date": item.get("end_date"), "dry_run": item.get("dry_run"),
            "calendar": dict(item.get("calendar") or {}), "counts": dict(c),
            "blockers": item.get("blockers") or [], "warnings": item.get("warnings") or [], "reason": item.get("reason"),
        })
    agg = "blocked" if "blocked" in statuses else ("warning" if any(s in {"warning", "partial"} for s in statuses) else ("success" if statuses else "skipped"))
    return {"status": agg, "counts": counts, "results": summaries}


def _aggregate_series(items: List[Dict[str, Any]]) -> Dict[str, int]:
    agg = {k: 0 for k in ("inserted", "changed", "unchanged", *_SEMANTIC_KEYS, "failed", "calendar_skipped", "lifecycle_skipped", "provider_empty_on_trading_day", "fetched_rows", "would_write_price_bars")}
    for item in items:
        st, wr = str(item.get("status") or ""), item.get("write_result") or {}
        agg["failed"] += st == "failed"
        agg["calendar_skipped"] += st in {"calendar_skip", "lifecycle_skip"}
        agg["lifecycle_skipped"] += st == "lifecycle_skip"
        agg["fetched_rows"] += int(item.get("fetched_rows") or 0)
        for k in ("inserted", "changed", "unchanged", *_SEMANTIC_KEYS):
            agg[k] += int(wr.get(k) or 0)
        agg["would_write_price_bars"] += int(wr.get("would_write_rows") or 0)
        agg["provider_empty_on_trading_day"] += sum(1 for dr in (item.get("date_results") or []) if int(dr.get("fetched_rows") or 0) == 0)
    return agg


def _warn_lines(warnings: List[Any], limit: int = 10) -> List[str]:
    out: List[str] = []
    for item in warnings[:limit]:
        if not isinstance(item, dict):
            out.append(str(item))
            continue
        reason = item.get("reason") or "warning"
        if str(reason).startswith("unmapped_") and str(reason).endswith("_varieties"):
            samples = ", ".join(f"{sym}:{cnt}" for sym, cnt in (item.get("samples") or [])[:20])
            cands = [str(c) if not isinstance(c, dict) else f"{c.get('candidate_instrument_id') or c.get('discovery_id')}:{c.get('candidate_name') or 'N/A'}/{c.get('candidate_category') or 'N/A'}/{c.get('candidate_unit') or 'N/A'}" for c in (item.get("discovery_candidates") or [])[:20]]
            out.append(f"{reason}: samples=[{samples}], discovery_candidates=[{'; '.join(cands) or 'none'}]")
        else:
            out.append(str({k: v for k, v in item.items() if k != "discovery_candidates"}))
    return out


def _freshness_lines(result: Dict[str, Any], exchange_label: Optional[str]) -> List[str]:
    lines: List[str] = []
    for ex, it in sorted((result.get("exchange_completeness") or {}).items()):
        if exchange_label and str(ex).upper() != exchange_label.upper():
            continue
        sem, targets = it.get("write_semantics") or {}, it.get("required_target_dates") or it.get("governed_target_dates") or []
        lines.append(
            f"{ex}: range={it.get('requested_start_date') or 'N/A'}..{it.get('requested_end_date') or 'N/A'}, "
            f"cutoff={it.get('publication_cutoff') or 'N/A'}, targets={_csv(targets)}, "
            f"expected={it.get('expected_latest_trading_date') or 'N/A'}, actual={it.get('actual_latest_price_date') or 'N/A'}, "
            f"final={it.get('finalized_latest_price_date') or 'N/A'}, repaired={_csv(it.get('repaired_dates'))}, "
            f"missing={_csv(it.get('remaining_missing_dates'))}, provisional={_csv(it.get('remaining_provisional_dates'))}, "
            f"new={sem.get('new_business_date_rows', 0)}, new_dates={_csv(sem.get('new_business_dates'))}, "
            f"upgrade={sem.get('source_upgrade_rows', 0)}, upgrade_dates={_csv(sem.get('source_upgrade_dates'))}, "
            f"correction={sem.get('same_source_correction_rows', 0)}, verified={sem.get('post_cutoff_verified_unchanged_rows', 0)}, "
            f"blockers={';'.join(map(str, it.get('blockers') or [])) or 'none'}"
        )
    return lines


def _format_domain_report(result: Dict[str, Any], icon: str, label: str, status: str) -> Optional[str]:
    domain = result.get("domain")
    if domain == "futures_master_discovery_governance":
        c, details, cfgs = result.get("counts") or {}, [], []
        for it in (result.get("candidates") or [])[:12]:
            details.append(
                f"{it.get('discovery_id', 'unknown')}: name={it.get('candidate_name') or 'N/A'}, category={it.get('candidate_category') or 'N/A'}, "
                f"unit={it.get('candidate_unit') or 'N/A'}, quality={it.get('quality_flag') or 'N/A'}, review={it.get('review_status') or 'N/A'}, "
                f"missing={_csv(it.get('missing_required_fields'))}, first={it.get('first_seen_trade_date') or 'N/A'}, last={it.get('last_seen_trade_date') or 'N/A'}"
            )
            if cu := (it.get("config_update") or {}):
                cfgs.append(f"{it.get('discovery_id', 'unknown')}: update {cu.get('file', 'config/11_futures.json')} -> {cu.get('json_path', 'N/A')} = {json.dumps(cu.get('suggested_entry') or {}, ensure_ascii=False, sort_keys=True)}")
        promo = [f"{p.get('discovery_id', 'unknown')}: status={p.get('status')}, instrument={p.get('instrument_id', 'N/A')}, series={p.get('series_id', 'N/A')}" for p in (result.get("promotion_results") or [])[:12]]
        cfg_note = "\n\n配置维护提示:\n当前任务只写入 futures.db，不自动回写配置文件。若确认新增/变更品种应长期纳入治理，请按以下建议更新配置：\n```text\n" + "\n".join(cfgs[:8]) + "\n```" if cfgs else ""
        return (
            f"{icon} *商品期货主数据发现治理*\n\n结论: *{label}*\n状态: `{status}`\n"
            f"source_profile: `{result.get('source_profile', 'N/A')}`\nrange: `{result.get('start_date', 'N/A')}` 至 `{result.get('end_date', 'N/A')}`\n"
            f"dry_run: `{result.get('dry_run', True)}`\n\n{_kv(c, [(k, k) for k in _DISCOVERY_COUNT_KEYS])}"
            + _block("候选样本", details or [result.get("reason") or "无候选样本"]) + _block("Promotion", promo) + cfg_note
            + _block("阻塞项", [str(b) for b in (result.get("blockers") or [])[:10]]) + _block("警告", _warn_lines(result.get("warnings") or []))
        )
    if domain == "futures_master_governance":
        c, cal = result.get("counts") or {}, result.get("calendar") or {}
        c_def = {**c, "initial_instruments": c.get("initial_instruments", c.get("instruments", 0)), "final_instruments": c.get("final_instruments", c.get("instruments", 0)), "initial_series": c.get("initial_series", c.get("series", 0)), "final_series": c.get("final_series", c.get("series", 0))}
        details = [f"{it.get('contract_id', 'unknown')}: instrument={it.get('instrument_id', 'N/A')}, code={it.get('exchange_contract_code', 'N/A')}, month={it.get('contract_month', 'N/A')}, first={it.get('first_observed_trade_date', 'N/A')}, last={it.get('last_observed_trade_date', 'N/A')}" for it in (result.get("contracts") or [])[:10]] or [result.get("reason") or "无合约样本"]
        return (
            f"{icon} *商品期货主数据治理*\n\n结论: *{label}*\n状态: `{status}`\n"
            f"exchange: `{result.get('exchange', 'N/A')}`\nsource_profile: `{result.get('source_profile', 'N/A')}`\n"
            f"range: `{result.get('start_date', 'N/A')}` 至 `{result.get('end_date', 'N/A')}`\ndry_run: `{result.get('dry_run', True)}`\n\n"
            f"verified_trading_days: `{cal.get('verified_trading_days', 0)}`\ncalendar_first: `{cal.get('first_trade_date', 'N/A')}`\ncalendar_last: `{cal.get('last_trade_date', 'N/A')}`\n\n"
            f"{_kv(c_def, [(k, k) for k in _MASTER_COUNT_KEYS])}\n\n{_kv(c, [*_DCE_PAIRS, *((k, k) for k in _MASTER_OPS_KEYS)])}"
            + _block("合约样本", details) + _block("阻塞项", [str(b) for b in (result.get("blockers") or [])[:10]]) + _block("警告", _warn_lines(result.get("warnings") or []))
        )
    if domain == "futures_official_trading_calendar_backfill":
        totals = result.get("totals") or {}
        details = [
            f"{it.get('exchange', 'unknown')}: written={it.get('rows_written', 0)}, trading={it.get('trading_days', 0)}, closed={it.get('closed_days', 0)}, "
            f"unresolved={it.get('unresolved_dates', 0)}, truncated={it.get('truncated_dates', it.get('truncated_remaining_dates', 0))}, "
            f"future_unresolved={it.get('future_dates_unresolved', 0)}, retry_passes={it.get('retry_passes_attempted', 0)}, retry_resolved={it.get('retry_dates_resolved', 0)}, "
            f"challenges={it.get('challenge_count', 0)}, proxy_leases={it.get('dce_proxy_lease_count', 0)}, proxy_rotations={it.get('dce_proxy_rotation_count', 0)}, "
            f"proxy_successes={it.get('dce_proxy_success_count', 0)}, proxy_failures={it.get('dce_proxy_failure_count', 0)}, proxy_expired={it.get('dce_proxy_expired_count', 0)}, "
            f"route_rate_limits={it.get('dce_route_rate_limit_count', 0)}, payload_requests={it.get('dce_payload_request_count', 0)}, payload_cache_hits={it.get('dce_payload_cache_hit_count', 0)}, "
            f"browser_timeouts={it.get('dce_browser_timeout_count', 0)}, circuit_breaks={it.get('dce_circuit_break_count', 0)}, circuit_hits={it.get('dce_circuit_break_hit_count', 0)}, "
            f"challenge_sleep={it.get('challenge_backoff_seconds', 0)}, rate_limits={it.get('rate_limit_count', 0)}, rate_limit_sleep={it.get('rate_limit_backoff_seconds', 0)}, "
            f"batch_pauses={it.get('batch_pause_count', 0)}, batch_sleep={it.get('batch_pause_seconds', 0)}, latest={it.get('latest_verified_date') or 'N/A'}"
            for it in (result.get("exchanges") or [])[:10]
        ] or [result.get("reason") or "无交易所明细"]
        failures = [f"{it.get('exchange', 'unknown')} {s.get('trade_date', 'N/A')}: {s.get('reason', s.get('status', 'unresolved'))}" for it in (result.get("exchanges") or []) for s in (it.get("failure_samples") or [])[:5]][:10]
        return (
            f"{icon} *商品期货官方交易日历回填*\n\n结论: *{label}*\n状态: `{status}`\n"
            f"source_profile: `{result.get('source_profile', 'N/A')}`\nquality_flag: `{result.get('quality_flag', 'N/A')}`\n"
            f"range: `{result.get('start_date', 'N/A')}` 至 `{result.get('end_date', 'N/A')}`\nprobe_end: `{result.get('probe_end_date', 'N/A')}`\ndry_run: `{result.get('dry_run', False)}`\n\n"
            f"{_kv(totals, [(k, k) for k in _CAL_TOTAL_KEYS])}\n\n{_kv(totals, [*_DCE_PAIRS, *((k, k) for k in _CAL_OPS_KEYS)])}"
            + _block("交易所明细", details) + _block("公告提示", result.get("holiday_notice_warnings") or []) + _block("失败样本", failures)
        )
    return None


def _format_futures_market_data_scheduler_report(
    result: Dict[str, Any], *, series_override: Optional[List[Dict[str, Any]]] = None,
    exchange_label: Optional[str] = None, include_series_details: bool = True,
) -> str:
    """Build an operator-facing report for futures market-data maintenance."""
    series = series_override if series_override is not None else (result.get("series") or [])
    totals = _aggregate_series(series) if series_override is not None else (result.get("totals") or {})
    status = result.get("status", "unknown")
    if series_override is not None:
        comp_st = str(((result.get("exchange_completeness") or {}).get(str(exchange_label or "").upper()) or {}).get("status") or "")
        status = comp_st if (comp_st and comp_st != "success") else ("partial" if int(totals.get("failed", 0) or 0) > 0 else "success")
    icon, label = _status_badge(status)
    if (domain_report := _format_domain_report(result, icon, label, status)) is not None:
        return domain_report
    gov = dict(result.get("trading_day_governance") or result.get("target_date_expansion") or {})
    if series_override is not None:
        dates = {str(d) for it in series for d in (it.get("target_trade_dates") or [])}
        dates |= {str(dr.get("trade_date")) for it in series for dr in (it.get("date_results") or []) if dr.get("trade_date")}
        dates |= {str(lc.get("target_start")) for it in series if (lc := it.get("lifecycle") or {}).get("target_start") and lc.get("target_start") == lc.get("target_end")}
        if dates:
            gov["target_date_count"] = len(dates)
        if exchange_label and (matched := [e for e in gov.get("expansions") or [] if str(e.get("exchange") or "").upper() == exchange_label.upper()]):
            gov["expansions"] = matched
    quals = [str((e.get("quality_summary") or {}).get("lowest_quality")) for e in gov.get("expansions") or [] if (e.get("quality_summary") or {}).get("lowest_quality")]
    actual_q = gov.get("lowest_quality") or (min(quals, key=lambda q: _QUALITY_RANK.get(q, 0)) if quals else "N/A")
    mg = result.get("master_data_governance")
    mg_status, mc = (str(mg.get("status") or "unknown"), mg.get("counts") or {}) if isinstance(mg, dict) else ("not_requested", {})
    lc_skip = lc_clip = lc_filt = 0
    for it in series:
        lc = it.get("lifecycle") or {}
        lc_clip += lc.get("status") == "lifecycle_clipped"
        lc_skip += lc.get("status") == "lifecycle_skip" or it.get("status") == "lifecycle_skip"
        try:
            lc_filt += max(0, int(lc.get("original_target_dates") or 0) - int(lc.get("filtered_target_dates") or 0))
        except (TypeError, ValueError):
            pass
    if include_series_details:
        details = [
            f"{it.get('series_id', 'unknown')}: fetched={it.get('fetched_rows', 0)}, would_write={(wr := it.get('write_result') or {}).get('would_write_rows', 0)}, "
            f"inserted={wr.get('inserted', 0)}, changed={wr.get('changed', 0)}, unchanged={wr.get('unchanged', 0)}, "
            f"new={wr.get('new_business_date_rows', 0)}, upgrade={wr.get('source_upgrade_rows', 0)}, "
            f"correction={wr.get('same_source_correction_rows', 0)}, verified={wr.get('post_cutoff_verified_unchanged_rows', 0)}, status={it.get('status', 'ok')}"
            + (f", lifecycle={lc.get('status') or 'unknown'}({lc.get('original_target_dates')}->{lc.get('filtered_target_dates')})" if (lc := it.get("lifecycle") or {}) and lc.get("original_target_dates") is not None and lc.get("filtered_target_dates") is not None else (f", lifecycle={lc.get('status') or 'unknown'}" if lc else ""))
            for it in series[:10]
        ] + ([f"... {len(series) - 10} more series omitted"] if len(series) > 10 else [])
        details = details or [result.get("reason") or "无序列明细"]
    else:
        details = ["序列明细已按交易所拆分发送。"]
    fresh = _freshness_lines(result, exchange_label)
    fresh_text = _block("交易所目标与完整性", fresh, lead="\n") + "\n" if fresh else ""
    return (
        f"{icon} *商品期货行情数据维护*\n\n结论: *{label}*\n状态: `{status}`\n"
        f"run_id: `{result.get('run_id', 'N/A')}`\nexchange/scope: `{exchange_label or _futures_result_exchange_label(result)}`\n"
        f"{_kv(totals, [(k, k) for k in ('inserted', 'changed', 'unchanged', *_SEMANTIC_KEYS, 'failed')])}\ndry_run: `{result.get('dry_run', 'N/A')}`\n\n"
        f"calendar_skipped: `{totals.get('calendar_skipped', gov.get('skipped_date_count', 0))}`\nprovider_empty_on_trading_day: `{totals.get('provider_empty_on_trading_day', 0)}`\n"
        f"lifecycle_skipped_series: `{lc_skip}`\nlifecycle_clipped_series: `{lc_clip}`\nlifecycle_filtered_dates: `{lc_filt}`\n"
        f"trading_day_governance: `{gov.get('status', 'N/A')}`\nmaster_data_governance: `{mg_status}`\n"
        f"master_discovery_candidates: `{mc.get('candidates', 0)}`\nmaster_discovery_pending: `{mc.get('pending', 0)}`\n"
        f"master_discovery_auto_promoted: `{mc.get('auto_promoted', 0)}`\ntarget_trade_dates: `{gov.get('target_date_count', 0)}`\n"
        f"calendar_quality: `{actual_q}`\ncalendar_min_required: `{gov.get('minimum_quality', 'N/A')}`\n\n"
        + fresh_text + _block("序列明细", details, lead="")
    )


def _format_futures_market_data_scheduler_reports(result: Dict[str, Any]) -> List[str]:
    """Build Telegram-sized futures market-data reports, splitting details by exchange."""
    if result.get("domain") or not result.get("series"):
        return [_format_futures_market_data_scheduler_report(result)]
    series, totals, mg = result.get("series") or [], result.get("totals") or {}, result.get("master_data_governance") or {}
    mc = (mg.get("counts") if isinstance(mg, dict) else {}) or {}
    mg_blocked = any(bool((it or {}).get("blockers")) or str((it or {}).get("status") or "") in {"blocked", "failed"} for it in ((mg.get("results") if isinstance(mg, dict) else []) or []))
    ec = result.get("exchange_completeness") or {}
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for item in series:
        groups.setdefault(_futures_series_exchange(item), []).append(item)
    if (
        str(result.get("status") or "") == "success" and not bool(result.get("dry_run"))
        and int(totals.get("failed") or 0) == 0 and int(totals.get("provider_empty_on_trading_day") or 0) == 0
        and str((result.get("trading_day_governance") or {}).get("status") or "") == "success"
        and str(mg.get("status") or "success") in {"success", "warning", "skipped"} and not mg_blocked
        and int(mc.get("pending") or 0) == 0 and all(str(it.get("status") or "") == "success" for it in ec.values())
    ):
        lines, lc_skip_total = [], 0
        for ex in sorted(groups):
            et, comp = _aggregate_series(groups[ex]), ec.get(ex) or {}
            sem, lc_skip_total = comp.get("write_semantics") or {}, lc_skip_total + et["lifecycle_skipped"]
            lines.append(
                f"{ex}: 写入 {et['inserted']}，更新 {et['changed']}，不变 {et['unchanged']}，获取 {et['fetched_rows']}，跳过 {et['lifecycle_skipped']}，"
                f"新增日期 {et['new_business_date_rows']}，来源升级 {et['source_upgrade_rows']}，同源修正 {et['same_source_correction_rows']}，"
                f"最终验证 {et['post_cutoff_verified_unchanged_rows']}，新增日 {_csv(sem.get('new_business_dates'))}，升级日 {_csv(sem.get('source_upgrade_dates'))}，"
                f"目标 {_csv(comp.get('required_target_dates'))}，预期 {comp.get('expected_latest_trading_date') or 'N/A'}，"
                f"实际 {comp.get('actual_latest_price_date') or 'N/A'}，最终 {comp.get('finalized_latest_price_date') or 'N/A'}，暂存 {_csv(comp.get('remaining_provisional_dates'))}"
            )
        notice = _block("公告提示", result.get("holiday_notice_warnings") or [], lead="")
        return [(
            "✅ *商品期货行情日更*\n\n状态: `success`\n"
            f"run_id: `{result.get('run_id', 'N/A')}`\n交易所: `{_futures_result_exchange_label(result)}`\n"
            f"交易日: `{(result.get('trading_day_governance') or {}).get('target_date_count', 0)}`\n"
            f"写入: `{totals.get('inserted', 0)}`｜更新: `{totals.get('changed', 0)}`｜不变: `{totals.get('unchanged', 0)}`｜失败: `{totals.get('failed', 0)}`\n"
            f"新增日期行: `{totals.get('new_business_date_rows', 0)}`｜来源升级: `{totals.get('source_upgrade_rows', 0)}`｜"
            f"同源修正: `{totals.get('same_source_correction_rows', 0)}`｜最终验证不变: `{totals.get('post_cutoff_verified_unchanged_rows', 0)}`\n"
            f"新增品种: `{mc.get('auto_promoted', 0)}`｜待确认品种: `{mc.get('pending', 0)}`｜生命周期跳过: `{lc_skip_total}`\n\n"
            + (f"{notice}\n\n" if notice else "") + _block("交易所明细", lines or ["无交易所明细"], lead="")
        )]
    if len(groups) <= 1 and len(series) <= 10:
        return [_format_futures_market_data_scheduler_report(result)]
    return [_format_futures_market_data_scheduler_report(result, include_series_details=False), *(_format_futures_market_data_scheduler_report(result, series_override=groups[ex], exchange_label=ex, include_series_details=True) for ex in sorted(groups))]


__all__ = [
    "_futures_series_exchange",
    "_futures_result_exchange_label",
    "_summarize_futures_master_governance_results",
    "_format_futures_market_data_scheduler_report",
    "_format_futures_market_data_scheduler_reports",
]
