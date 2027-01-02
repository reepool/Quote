"""Pure market, governance, FX, commodity, and backup report formatters."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from scheduler.database_backup import (
    BACKUP_STATUS_SKIPPED,
    BACKUP_STATUS_SUCCESS,
    DatabaseBackupResult,
)


def _format_scheduler_status(status: Any) -> tuple[str, str]:
    """Return a Telegram icon and concise Chinese label for task status."""
    status_text = str(status or "unknown")
    normalized = status_text.lower()
    if normalized == "success":
        return "✅", "成功"
    if normalized in {"degraded", "warning", "partial"}:
        return "⚠️", "部分完成"
    if normalized in {"skipped", "disabled", "unavailable", "dry_run"}:
        return "ℹ️", "未执行"
    if normalized in {"failed", "error", "blocked"}:
        return "❌", "失败"
    return "ℹ️", status_text


def _format_seconds_for_report(value: Any) -> str:
    """Format elapsed seconds for compact operator reports."""
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return "N/A"
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, sec = divmod(int(round(seconds)), 60)
    if minutes < 60:
        return f"{minutes}m{sec:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m{sec:02d}s"


def _format_a_share_historical_backfill_report(result: Dict[str, Any]) -> str:
    """Build a bounded operator report for the unified A-share history task."""
    normalized_status = str(result.get('status') or '').lower()
    if normalized_status == 'dry_run':
        icon, label = 'ℹ️', '预演完成'
    elif normalized_status == 'scan_only':
        icon, label = 'ℹ️', '源扫描完成'
    else:
        icon, label = _format_scheduler_status(result.get('status'))
    parameters = result.get('parameters') or {}
    stages = result.get('stages') or {}
    lines = []
    stage_counter_keys = {
        'dividends': (
            'raw_events', 'saved_events', 'pending_factors',
            'empty_instruments', 'errors', 'timeouts',
        ),
        'factors': (
            'derived_factors', 'pending_factors_detected', 'pending_factors',
            'raw_events',
            'errors', 'timeouts',
        ),
        'pending_quote_repair': (
            'target_instruments', 'quote_rows_saved', 'quote_failures',
            'redriven_factors', 'remaining_pending_factors',
        ),
        'completeness': (
            'persisted_tdx_events', 'pending_factors', 'pending_instruments',
            'unresolved_lifecycle_instruments', 'degraded_lifecycle_fallbacks',
            'exact_factor_matches', 'shifted_factor_matches',
            'factor_conflicts', 'reference_factor_change_only',
            'tdx_event_only',
        ),
    }
    for stage_name in (
        'master', 'calendar', 'quotes', 'dividends', 'factors',
        'index_composition', 'security_state', 'price_limits', 'corporate_actions',
        'pending_quote_repair', 'completeness',
    ):
        stage = stages.get(stage_name) or {}
        counters = stage.get('totals') or stage.get('counters') or {}
        preferred_keys = stage_counter_keys.get(stage_name)
        counter_items = (
            ((key, counters.get(key)) for key in preferred_keys)
            if preferred_keys
            else list(counters.items())[:6]
        )
        detail = ', '.join(
            f"{key}={value}"
            for key, value in counter_items
            if key in counters
            if isinstance(value, (int, float, str))
        )
        lines.append(
            f"{stage_name}: {stage.get('status', 'skipped')}"
            + (f" ({detail})" if detail else "")
        )
    blocker_lines = [str(item) for item in (result.get('blockers') or [])[:10]]
    failure_samples = result.get('failure_samples') or []
    sample_lines = [
        f"{item.get('instrument_id', item.get('exchange', 'unknown'))}: {item.get('reason', 'failed')}"
        for item in failure_samples[:10]
        if isinstance(item, dict)
    ]
    completeness_samples = (stages.get('completeness') or {}).get('samples') or []
    remediation_lines = []
    for item in completeness_samples[:10]:
        if not isinstance(item, dict):
            continue
        date_text = item.get('ex_date', '')
        if not date_text and (item.get('tdx_ex_date') or item.get('reference_ex_date')):
            date_text = (
                f"tdx={item.get('tdx_ex_date', '?')} "
                f"reference={item.get('reference_ex_date', '?')}"
            )
        remediation_lines.append((
            f"{item.get('instrument_id', item.get('exchange', 'unknown'))}"
            f" {date_text}: {item.get('reason', 'review_required')}"
        ).strip())
    extras = ""
    if blocker_lines:
        extras += "\n\n阻断项:\n```text\n" + "\n".join(blocker_lines) + "\n```"
    if sample_lines:
        extras += "\n\n失败样本:\n```text\n" + "\n".join(sample_lines) + "\n```"
    if remediation_lines:
        extras += "\n\n完整性样本:\n```text\n" + "\n".join(remediation_lines) + "\n```"
    return (
        f"{icon} *A 股历史全量回补*\n\n"
        f"结论: *{label}*\n"
        f"状态: `{result.get('status')}`\n"
        f"dry_run: `{result.get('dry_run')}`\n"
        f"scan_sources: `{result.get('scan_sources', False)}`\n"
        f"repair_pending_factor_quotes: `{parameters.get('repair_pending_factor_quotes', False)}`\n"
        f"checkpoint: `{result.get('checkpoint_id')}`\n"
        f"范围: `{parameters.get('start_date')}` 至 `{parameters.get('end_date')}`\n"
        f"市场: `{','.join(parameters.get('exchanges') or [])}`\n"
        f"scopes: `{','.join(parameters.get('scopes') or [])}`\n\n"
        "阶段:\n```text\n"
        + "\n".join(lines)
        + "\n```"
        + extras
    )


def _format_instrument_master_governance_summary(governance: Optional[Dict[str, Any]]) -> str:
    """Return a compact operator summary for shared instrument master governance."""
    if not isinstance(governance, dict) or not governance:
        return ""

    status = governance.get("status", "unknown")
    action = governance.get("action") or governance.get("reason") or "unknown"
    lines = [f"状态: {status} ({action})"]

    summary = governance.get("summary")
    if isinstance(summary, dict):
        lines.append(
            "新增: "
            f"{summary.get('added_instruments', 0)}，"
            f"停用: {summary.get('deactivated_instruments', 0)}，"
            f"停牌: {summary.get('suspended_instruments', 0)}，"
            f"复活: {summary.get('reactivated_instruments', 0)}，"
            f"待复核: {summary.get('review_required', 0)}，"
            f"活跃合计: {summary.get('active_count', 0)}"
        )
        source_authority = summary.get("source_authority")
        if isinstance(source_authority, dict) and source_authority:
            lines.append(
                "权威来源: "
                + "；".join(
                    f"{authority}={count}"
                    for authority, count in list(source_authority.items())[:4]
                )
            )

    children = governance.get("children")
    if isinstance(children, list) and children:
        child_lines = []
        for child in children[:4]:
            if not isinstance(child, dict):
                continue
            child_summary = child.get("summary") or {}
            child_lines.append(
                f"{child.get('scope', 'unknown')}={child.get('status', 'unknown')}"
                f"/{child.get('action') or child.get('reason') or 'unknown'}"
                f"(active={child_summary.get('active_count', 0)})"
            )
        if child_lines:
            lines.append("策略: " + "；".join(child_lines))

    exchanges = governance.get("exchanges")
    if isinstance(exchanges, dict):
        stock_exchanges = exchanges
        for child in children if isinstance(children, list) else []:
            if isinstance(child, dict) and child.get("scope") == "a_share_stock":
                stock_exchanges = child.get("exchanges") or exchanges
                break
        a_share_lines = []
        for exchange in ("SSE", "SZSE", "BSE"):
            item = stock_exchanges.get(exchange)
            if not isinstance(item, dict):
                continue
            source_diag = item.get("source_diagnostics") if isinstance(item.get("source_diagnostics"), dict) else {}
            source_authority = item.get("source_authority") or source_diag.get("selected_source_authority")
            if source_authority:
                a_share_lines.append(f"{exchange}:{source_authority}")
            terminal = item.get("delisting_reconciliation")
            if isinstance(terminal, dict):
                lines.append(
                    f"{exchange} 退市核验: 确认={terminal.get('confirmed_count', 0)}，"
                    f"停用={terminal.get('deactivated_count', 0)}，"
                    f"待核={terminal.get('unconfirmed_count', 0)}，"
                    f"未来={terminal.get('future_effective_count', 0)}，"
                    f"冲突={terminal.get('conflict_count', 0)}，"
                    f"来源错误={terminal.get('source_error_count', 0)}，"
                    f"写入失败={terminal.get('write_failed_count', 0)}"
                )
        if a_share_lines:
            lines.append("A股股票源: " + "；".join(a_share_lines))
    if isinstance(exchanges, dict) and "HKEX" in exchanges:
        hkex = exchanges.get("HKEX") or {}
        lines.append(
            "HKEX: "
            f"mode={hkex.get('mode', 'unknown')}，"
            f"official_active={hkex.get('official_active_count', 0)}，"
            f"official_delisted={hkex.get('official_delisted_count', 0)}，"
            f"supplemental={hkex.get('supplemental_count', 0)}，"
            f"safe_write候选={hkex.get('safe_write_preview_count', 0)}"
        )
        if hkex.get("allowed_reactivation_count") or hkex.get("allowed_suspension_count"):
            lines.append(
                "HKEX生命周期候选: "
                f"可复活={hkex.get('allowed_reactivation_count', 0)}，"
                f"可停牌={hkex.get('allowed_suspension_count', 0)}"
            )
        source_usage = hkex.get("source_usage")
        if isinstance(source_usage, dict) and source_usage:
            source_text = "，".join(
                f"{source}:{count}" for source, count in list(source_usage.items())[:6]
            )
            lines.append(f"HKEX源: {source_text}")
        policy = hkex.get("source_evidence_policy") or {}
        markets = policy.get("prolonged_suspension_markets") if isinstance(policy, dict) else None
        if isinstance(markets, dict) and markets:
            market_text = "，".join(
                f"{name}={info.get('status', 'unknown')}/{info.get('row_count', 0)}"
                for name, info in markets.items()
                if isinstance(info, dict)
            )
            if market_text:
                lines.append(f"HKEX长期停牌月报: {market_text}")
        if str(hkex.get("status") or "") in {"warning", "error"}:
            lines.append("HKEX治理未完整，行情沿用库内生命周期")
        quote_availability = hkex.get("quote_availability")
        if isinstance(quote_availability, dict):
            lines.append(
                "HKEX行情诊断: "
                f"无本地行情={quote_availability.get('no_local_quote_count', 0)}，"
                f"过旧={quote_availability.get('stale_local_quote_count', 0)}"
            )

    warnings = governance.get("warnings") or []
    errors = governance.get("errors") or []
    if warnings:
        lines.append("警告: " + "；".join(str(item) for item in warnings[:3]))
    if errors:
        lines.append("错误: " + "；".join(str(item) for item in errors[:3]))
    return "\n".join(lines)


def _attach_instrument_master_governance_report(
    report_data: Dict[str, Any],
    result: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Attach shared master-governance diagnostics to scheduler reports."""
    if not isinstance(result, dict):
        return report_data
    governance = result.get("instrument_master_governance")
    if not isinstance(governance, dict):
        return report_data
    report_data["instrument_master_governance"] = governance
    report_data["instrument_master_governance_summary"] = (
        _format_instrument_master_governance_summary(governance)
    )
    return report_data


def _format_repair_universe_summary(diagnostics: Optional[Dict[str, Any]]) -> str:
    """Return a compact report summary for repair-universe lifecycle filtering."""
    if not isinstance(diagnostics, dict) or not diagnostics:
        return ""

    reasons = diagnostics.get("reason_distribution") or {}
    reason_text = "，".join(
        f"{reason}={count}" for reason, count in list(reasons.items())[:5]
    ) or "无"
    clip_reasons = diagnostics.get("clip_reason_distribution") or {}
    clip_reason_text = "，".join(
        f"{reason}={count}" for reason, count in list(clip_reasons.items())[:5]
    )
    samples = diagnostics.get("samples") or []
    sample_text = "；".join(
        str(sample.get("instrument_id") or sample.get("symbol") or "unknown")
        + f"({sample.get('reason', 'unknown')})"
        for sample in samples[:5]
        if isinstance(sample, dict)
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
    if clip_reason_text:
        lines.append(f"裁剪原因: {clip_reason_text}")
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


def _format_fx_market_data_scheduler_report(result: Dict[str, Any]) -> str:
    """Return a compact operator report for FX-domain tasks."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    scope = result.get("scope_selection") or {}
    totals = result.get("totals") or {}
    counts = result.get("counts") or {}
    source_results = result.get("source_results") or []
    blockers = result.get("blockers") or []
    warnings = result.get("warnings") or []
    lines = [
        f"{icon} *外汇数据维护*",
        "",
        f"状态: `{status}` ({label})",
    ]
    if result.get("domain"):
        lines.append(f"域: `{result.get('domain')}`")
    if result.get("run_id") is not None:
        lines.append(f"run_id: `{result.get('run_id')}`")
    if scope:
        resolved = scope.get("series_ids") or []
        lines.append(f"序列数: `{len(resolved)}`")
    if totals:
        lines.append(
            "写入统计: "
            f"新增 `{totals.get('inserted', 0)}`｜"
            f"更新 `{totals.get('updated', 0)}`｜"
            f"不变 `{totals.get('unchanged', 0)}`｜"
            f"缺口 `{totals.get('gaps', 0)}`｜"
            f"失败 `{totals.get('failed', 0)}`"
        )
    if counts:
        lines.append(
            "主数据: "
            + "｜".join(f"{key} `{value}`" for key, value in sorted(counts.items()))
        )
    if result.get("rows") is not None:
        lines.append(f"日历行: `{result.get('rows')}`")
    if source_results:
        source_lines = [
            f"{item.get('source_profile')}: {item.get('status')}"
            for item in source_results[:8]
        ]
        lines.extend(["", "来源:", "```text", "\n".join(source_lines), "```"])
    if blockers:
        lines.extend(["", "阻断:", "```text", "\n".join(str(item) for item in blockers[:12]), "```"])
        stale_lines = []
        coverage = ((result.get("coverage") or {}).get("series") or result.get("series") or {})
        if isinstance(coverage, dict):
            for sid, info in coverage.items():
                if not isinstance(info, dict) or info.get("status") != "missing_or_stale":
                    continue
                latest = info.get("latest_observation_date") or "none"
                configured = info.get("max_stale_observation_days")
                effective = info.get("effective_max_stale_observation_days") or configured
                stale_lines.append(f"{sid}: latest={latest} stale_days={configured}->{effective}")
        if stale_lines:
            lines.extend(["", "陈旧序列:", "```text", "\n".join(stale_lines[:12]), "```"])
    if warnings:
        lines.extend(["", "告警:", "```text", "\n".join(str(item) for item in warnings[:12]), "```"])
    return "\n".join(lines)


def _format_risk_free_rate_sync_report(result: Dict[str, Any]) -> str:
    """Return a compact operator report for the risk-free-rate series sync task."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status("success" if status == "ok" else status)
    lines = [
        f"{icon} *无风险利率序列同步*",
        "",
        f"状态: `{status}` ({label})",
    ]
    if result.get("series_id"):
        lines.append(f"序列: `{result.get('series_id')}`")
    lines.append(
        "写入统计: "
        f"拉取 `{result.get('fetched', 0)}`｜写入 `{result.get('written', 0)}`"
    )
    multi = result.get("multi_tenor_series")
    if isinstance(multi, dict) and multi:
        lines.append(
            "多期限曲线: "
            f"同步序列 `{len(multi)}`｜累计写入 `{result.get('total_written', 0)}`"
        )
    if result.get("earliest_date") or result.get("latest_date"):
        lines.append(
            f"覆盖区间: `{result.get('earliest_date') or 'N/A'}` 至 `{result.get('latest_date') or 'N/A'}`"
        )
    if result.get("latest_value") is not None:
        lines.append(f"最新值: `{result.get('latest_value')}`")
    if result.get("elapsed_seconds") is not None:
        lines.append(f"耗时: `{result.get('elapsed_seconds')}s`")
    if result.get("reason"):
        lines.extend(["", f"原因: `{result.get('reason')}`"])
    return "\n".join(lines)


def _format_macro_prosperity_sync_report(result: Dict[str, Any]) -> str:
    """Return a compact operator report for the weekly macro prosperity sync task."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status("success" if status == "ok" else status)
    lines = [
        f"{icon} *宏观景气度 PIT 序列同步*",
        "",
        f"状态: `{status}` ({label})",
        f"序列数: `{result.get('series_synced', 0)}`",
        (
            "写入统计: "
            f"拉取 `{result.get('total_fetched', 0)}`｜"
            f"新增 `{result.get('total_inserted', 0)}`｜"
            f"更新 `{result.get('total_updated', 0)}`｜"
            f"不变 `{result.get('total_unchanged', 0)}`"
        ),
    ]
    failed = result.get("failed_series") or []
    if failed:
        lines.append(f"失败序列: `{', '.join(str(x) for x in failed)}`")
    if result.get("elapsed_seconds") is not None:
        lines.append(f"耗时: `{result.get('elapsed_seconds')}s`")
    if result.get("reason"):
        lines.extend(["", f"原因: `{result.get('reason')}`"])
    return "\n".join(lines)


def _unmapped_100ppi_names(warnings: List[Any]) -> List[str]:
    """Return Chinese product names skipped because they have no formal series."""
    names: List[str] = []
    seen = set()
    for item in warnings:
        if not isinstance(item, dict) or item.get("reason") != "unmapped_100ppi_symbol_skipped":
            continue
        for name in item.get("names") or []:
            text = str(name or "").strip()
            if text and text not in seen:
                seen.add(text)
                names.append(text)
    return names


def _format_special_commodity_warning(item: Any) -> str:
    """Render one operator warning. Unmapped 100ppi names ask for a human decision."""
    if isinstance(item, dict) and item.get("reason") == "unmapped_100ppi_symbol_skipped":
        names = _unmapped_100ppi_names([item])
        listed = "、".join(names) if names else "未知"
        return f"出现未收录品种：{listed}。已跳过该行，其他品种继续入库。请人工干预。"
    return str(item)


def _format_special_commodity_scheduler_report(
    result: Dict[str, Any], *, title: str = "特殊商品数据维护"
) -> str:
    """Return a compact operator report for special commodity data tasks."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    warnings = result.get("warnings") or []
    blockers = result.get("blockers") or []
    per_source = result.get("per_source") or {}
    detailed = status not in {"success", "skipped", "disabled"} or bool(warnings or blockers)

    lines = [
        f"{icon} *{title}*",
        "",
        f"状态: `{status}` ({label})",
    ]
    unmapped_names = _unmapped_100ppi_names(warnings)
    if unmapped_names:
        lines.append(
            "未收录品种: `"
            + "、".join(unmapped_names)
            + "`。已跳过该行，其他品种继续入库。请人工干预。"
        )
    if result.get("run_id") is not None:
        lines.append(f"run_id: `{result.get('run_id')}`")
    elif result.get("run_ids"):
        lines.append(
            "run_ids: `"
            + ",".join(str(value) for value in result.get("run_ids", []))
            + "`"
        )
    if result.get("dry_run") is not None:
        lines.append(f"dry_run: `{bool(result.get('dry_run'))}`")
    if result.get("start_date") or result.get("end_date"):
        lines.append(f"range: `{result.get('start_date') or 'N/A'}` 至 `{result.get('end_date') or 'N/A'}`")
    if result.get("target_series") is not None:
        lines.append(f"序列数: `{result.get('target_series')}`")
    if result.get("venues"):
        lines.append(f"venues: `{','.join(result.get('venues') or [])}`")
    if result.get("master_data_governance") is not None:
        lines.append(
            "治理: "
            f"主数据 `{result.get('master_data_governance')}`｜"
            f"日期 `{result.get('date_governance')}`｜"
            f"主数据证据 `{result.get('master_governance_records', 0)}`｜"
            f"来源日期 `{result.get('source_date_count', 0)}`"
        )

    if "fetched_rows" in result:
        lines.append(
            "观测值: "
            f"获取 `{result.get('fetched_rows', 0)}`｜"
            f"新增 `{result.get('inserted', 0)}`｜"
            f"更新 `{result.get('changed', 0)}`｜"
            f"不变 `{result.get('unchanged', 0)}`｜"
            f"dry_run预计 `{result.get('would_write', 0)}`"
        )
        for scope in result.get("scope_results") or []:
            lines.append(
                "scope: "
                f"`{scope.get('scope_id')}`｜状态 `{scope.get('status')}`｜"
                f"获取 `{scope.get('fetched_rows', 0)}`｜新增 `{scope.get('inserted', 0)}`｜"
                f"更新 `{scope.get('changed', 0)}`｜不变 `{scope.get('unchanged', 0)}`"
            )
        for scope in result.get("skipped_scopes") or []:
            lines.append(
                f"scope: `{scope.get('scope_id')}`｜跳过 `{scope.get('reason', 'not_due')}`"
            )
    elif "calendar_rows" in result:
        lines.append(
            "发布日历: "
            f"行数 `{result.get('calendar_rows', 0)}`｜"
            f"缺失观测 `{result.get('missing_observations', 0)}`｜"
            f"写入 `{result.get('written', 0)}`｜"
            f"dry_run预计 `{result.get('would_write', 0)}`"
        )
    elif "policy_events" in result:
        lines.append(
            "政策事件: "
            f"事件 `{result.get('policy_events', 0)}`｜"
            f"新增 `{result.get('inserted', 0)}`｜"
            f"更新 `{result.get('changed', 0)}`｜"
            f"不变 `{result.get('unchanged', 0)}`｜"
            f"dry_run预计 `{result.get('would_write', 0)}`"
        )
        for event in (result.get("event_summaries") or [])[:5]:
            value_range = (
                f"{event.get('value_low')}-{event.get('value_high')}"
                if event.get("value_low") is not None and event.get("value_high") is not None
                else str(event.get("value_mid") if event.get("value_mid") is not None else "N/A")
            )
            lines.append(
                "事件明细: "
                f"`{event.get('commodity_id')}`｜"
                f"生效 `{event.get('effective_start')}` 至 `{event.get('effective_end') or '持续有效'}`｜"
                f"区间 `{value_range} {event.get('unit')}`｜非行情"
            )
    elif "documents" in result:
        lines.append(
            "政策发现: "
            f"文档 `{result.get('documents', 0)}`｜"
            f"候选 `{result.get('candidates', 0)}`｜"
            f"可提升 `{result.get('ready_for_promotion', 0)}`｜"
            f"待复核 `{result.get('pending_review', 0)}`"
        )
        for action in (result.get("review_actions") or [])[:5]:
            lines.extend(
                [
                    "",
                    f"待审核政策: `{action.get('document_number') or action.get('title') or action.get('review_code')}`",
                    f"类型: `{action.get('policy_type')}`｜生效: `{action.get('effective_start') or 'N/A'}`｜值: `{action.get('value')}`",
                    "批准并落库:",
                    f"`/run special_commodity_policy_candidate_review candidate_ref={action.get('review_code')} decision=approved notes=verified`",
                    "拒绝并永久忽略当前版本:",
                    f"`/run special_commodity_policy_candidate_review candidate_ref={action.get('review_code')} decision=rejected notes=not_applicable`",
                ]
            )
        if result.get("terminal_reviewed"):
            lines.append(f"已审核且不再提示: `{result.get('terminal_reviewed')}`")
        document_write = result.get("document_write") or {}
        candidate_write = result.get("candidate_write") or {}
        lines.append(
            "写入: "
            f"文档新增 `{document_write.get('inserted', 0)}`/预计 `{document_write.get('would_write', 0)}`｜"
            f"候选新增 `{candidate_write.get('inserted', 0)}`/预计 `{candidate_write.get('would_write', 0)}`"
        )
        event_reconciliation = result.get("event_reconciliation") or {}
        if event_reconciliation:
            lines.append(
                "正式事件对账: "
                f"新增 `{event_reconciliation.get('inserted', 0)}`｜"
                f"更新 `{event_reconciliation.get('changed', 0)}`｜"
                f"不变 `{event_reconciliation.get('unchanged', 0)}`｜"
                f"状态 `{event_reconciliation.get('status', 'unknown')}`"
            )
            already_represented = int(
                event_reconciliation.get("candidate_already_represented", 0) or 0
            )
            if already_represented:
                lines.append(f"已批准候选已由正式事件覆盖: `{already_represented}`")
    elif result.get("candidate_id") and result.get("decision"):
        lines.append(
            "政策候选审核: "
            f"候选 `{result.get('candidate_id')}`｜"
            f"决定 `{result.get('decision')}`｜"
            f"正式提升 `{'已完成' if result.get('promoted') else '不适用'}`"
        )
    elif "rollout_state_counts" in result:
        states = result.get("rollout_state_counts") or {}
        lines.append(
            "扩品候选: "
            f"总数 `{result.get('candidates', 0)}`｜"
            f"已发现 `{states.get('discovered', 0)}`｜"
            f"阻断 `{states.get('blocked', 0)}`｜"
            f"可调度 `{result.get('scheduler_eligible', 0)}`"
        )
    elif result.get("reason"):
        lines.append(f"原因: `{result.get('reason')}`")

    if per_source:
        source_lines = []
        for source_profile, item in sorted(per_source.items()):
            if isinstance(item, dict):
                cross_source = (
                    (item.get("quality_diagnostics") or {}).get("cross_source") or {}
                )
                diagnostics = item.get("quality_diagnostics") or {}
                observation_series = (
                    (diagnostics.get("observations") or {}).get("series") or {}
                )
                coverage_series = diagnostics.get("calendar_coverage") or {}
                first_dates = [
                    value.get("first_date")
                    for value in observation_series.values()
                    if isinstance(value, dict) and value.get("first_date")
                ]
                latest_dates = [
                    value.get("latest_date")
                    for value in observation_series.values()
                    if isinstance(value, dict) and value.get("latest_date")
                ]
                missing_dates = sum(
                    int(value.get("missing_dates", 0) or 0)
                    for value in coverage_series.values()
                    if isinstance(value, dict)
                )
                source_coverage = item.get("source_coverage") or {}
                coverage_suffix = ""
                if source_coverage:
                    reports_discovered = source_coverage.get(
                        "reports_discovered"
                    )
                    if reports_discovered is None:
                        reports_discovered = source_coverage.get(
                            "articles_discovered", 0
                        )
                    coverage_suffix = (
                        f", reports={reports_discovered}, "
                        f"metric_absent={source_coverage.get('reports_without_metric', 0)}, "
                        f"parse_failed={source_coverage.get('parse_failures', 0)}, "
                        f"field_reconciled={source_coverage.get('field_reconciliations', 0)}"
                    )
                    if "title_value_recoveries" in source_coverage:
                        coverage_suffix += (
                            ", title_recovered="
                            f"{source_coverage.get('title_value_recoveries', 0)}"
                        )
                source_lines.append(
                    f"{source_profile}: status={item.get('status', 'unknown')}, "
                    f"series={item.get('series', 0)}, master={item.get('master_records', 0)}, "
                    f"dates={item.get('calendar_rows', 0)}, fetched={item.get('fetched', 0)}, "
                    f"fallback_filled={(item.get('date_gap_fill') or {}).get('fallback_filled_dates', 0)}, "
                    f"fallback_unresolved={(item.get('date_gap_fill') or {}).get('unresolved_dates', 0)}, "
                    f"ohlc_outside={((item.get('quality_diagnostics') or {}).get('ohlc') or {}).get('close_outside_range', 0)}, "
                    f"source_conflicts={cross_source.get('conflict_count', 0)}, "
                    f"first={min(first_dates) if first_dates else 'N/A'}, "
                    f"latest={max(latest_dates) if latest_dates else 'N/A'}, "
                    f"calendar_missing={missing_dates}, "
                    f"notes={item.get('notes', 0)}, "
                    f"warnings={item.get('warnings', 0)}, "
                    f"blockers={item.get('blockers', 0)}"
                    f"{coverage_suffix}"
                )
            else:
                source_lines.append(f"{source_profile}: {item}")
        lines.extend(["", "来源:", "```text", "\n".join(source_lines[:12]), "```"])

    if detailed and blockers:
        lines.extend(["", "阻断:", "```text", "\n".join(str(item) for item in blockers[:12]), "```"])
    if detailed and warnings:
        lines.extend(
            [
                "",
                "告警:",
                "```text",
                "\n".join(_format_special_commodity_warning(item) for item in warnings[:12]),
                "```",
            ]
        )
    notes = result.get("notes") or []
    if notes:
        lines.extend(["", "说明:", "```text", "\n".join(str(item) for item in notes[:12]), "```"])
    return "\n".join(lines)


def _format_database_backup_notification(result: DatabaseBackupResult) -> str:
    """Format one database backup result for Telegram task notification."""
    if result.status == BACKUP_STATUS_SUCCESS:
        return (
            "数据库备份完成\n"
            f"数据库: `{result.name}`\n"
            f"源: `{result.source}`\n"
            f"备份: `{result.backup_path}`\n"
            f"大小: `{result.backup_size}` bytes\n"
            f"耗时: `{result.duration:.1f}s`\n"
            f"校验: `{result.validation_status}`\n"
            f"清理: 删除 `{len(result.cleanup.deleted_files)}` 个旧备份"
        )
    if result.status == BACKUP_STATUS_SKIPPED:
        return (
            "数据库备份跳过\n"
            f"数据库: `{result.name}`\n"
            f"源: `{result.source}`\n"
            f"原因: `{result.skipped_reason}`"
        )
    return (
        "数据库备份失败\n"
        f"数据库: `{result.name}`\n"
        f"源: `{result.source}`\n"
        f"错误: `{result.error}`\n"
        f"继续后续: `{result.continued_after_failure}`"
    )
