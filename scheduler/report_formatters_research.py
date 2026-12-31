"""Pure research, disclosure, shareholder, valuation, and industry report formatters."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from research.backtest_data.financial_store import FinancialVintageStore
from scheduler.report_formatters_market import (
    _format_instrument_master_governance_summary,
    _format_scheduler_status,
    _format_seconds_for_report,
)


def _annual_report_asset_report_data(
    job_name: str,
    result: Dict[str, Any],
) -> Dict[str, Any]:
    """Project an announcement-asset execution into a business-facing report."""
    progress = result.get("progress") if isinstance(result.get("progress"), dict) else {}
    execution = (
        progress.get("daily_result")
        if isinstance(progress.get("daily_result"), dict)
        else progress
    )
    diagnostics = (
        result.get("diagnostics")
        if isinstance(result.get("diagnostics"), dict)
        else {}
    )
    errors = list(execution.get("errors") or diagnostics.get("errors") or [])
    if diagnostics.get("error"):
        error_type = diagnostics.get("error_type") or "error"
        errors.append(f"{error_type}: {diagnostics['error']}")

    metrics = (
        execution.get("metrics")
        if isinstance(execution.get("metrics"), dict)
        else {}
    )
    timings = (
        execution.get("stage_timings_seconds")
        or metrics.get("stage_timings_seconds")
        or {}
    )
    duration = timings.get("total")
    if duration is None:
        duration = result.get("scheduler_elapsed_seconds")
    status = str(result.get("status") or "unknown")
    outcome = str(result.get("outcome") or status)
    downloaded = int(
        execution.get("attachments_downloaded") or execution.get("downloaded") or 0
    )
    unique_download_contents = int(
        metrics.get("unique_download_contents")
        if metrics.get("unique_download_contents") is not None
        else downloaded
    )
    reused = int(
        execution.get("attachments_reused") or execution.get("local_hits") or 0
    )
    attempted = int(
        execution.get("attachments_attempted") or downloaded + reused
    )
    failures = int(
        execution.get("attachment_failures") or execution.get("blocked") or 0
    )
    bounds = (
        progress.get("accepted_bounds")
        if isinstance(progress.get("accepted_bounds"), dict)
        else {}
    )
    result_headline, completion_summary = {
        "success": ("✅ 全部完成", "本轮计划工作已全部完成。"),
        "partial": (
            "⚠️ 本轮已结束，工作未全部完成",
            "已完成结果均已保存，未完成范围将在后续日更中续扫。",
        ),
        "blocked": ("⛔ 未完成，需要人工处理", "任务被阻塞，请根据原因处理。"),
        "failed": ("❌ 执行失败", "任务未正常完成，请检查错误原因。"),
    }.get(outcome, (f"ℹ️ 状态：{outcome}", "请检查任务详情。"))
    requests = int(metrics.get("discovery_requests") or 0)
    max_requests = int(bounds.get("max_requests") or 0)
    windows_completed = int(execution.get("windows_completed") or 0)
    windows_incomplete = int(execution.get("windows_incomplete") or 0)
    records_seen = int(execution.get("records_seen") or 0)
    newly_queued = int(
        execution.get("attachment_retries_queued")
        or execution.get("retryable")
        or 0
    )
    backlog_value = metrics.get("attachment_retry_backlog")
    queue_backlog = (
        newly_queued if backlog_value is None else int(backlog_value)
    )
    reason_lines = [
        f"• {_annual_report_asset_reason_text(str(item))}" for item in errors[:5]
    ]

    return {
        "name": (
            "年报公告日更报告"
            if job_name == "annual_report_asset_daily_update"
            else "年报公告历史回补报告"
        ),
        "status": status,
        "result_headline": result_headline,
        "completion_summary": completion_summary,
        "statistics_summary": (
            f"• 耗时：{'未知' if duration is None else f'{float(duration):.1f} 秒'}\n"
            f"• 公告发现：{requests} / {max_requests or '未设置'} 次请求，"
            f"完成 {windows_completed} 个窗口，未完成 {windows_incomplete} 个\n"
            f"• 公告记录：发现 {records_seen} 条，登记 "
            f"{int(execution.get('metadata_registered') or records_seen)} 条\n"
            f"• 附件处理：队列处理 {attempted}，网络下载 {downloaded}，"
            f"唯一内容 {unique_download_contents}，"
            f"本地或等价复用 {reused}，失败 {failures}\n"
            f"• 附件队列：本轮新增 {newly_queued}，当前积压 {queue_backlog}"
        ),
        "pending_summary": (
            "无，当前发现范围已全部完成。"
            if not errors and windows_incomplete == 0
            else "\n".join(reason_lines)
            or f"仍有 {windows_incomplete} 个发现窗口待续扫。"
        ),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def _annual_report_asset_reason_text(reason: str) -> str:
    if "max_pages_exhausted" in reason:
        return "公告分页尚未扫描完，已保存下一页位置，后续日更继续。"
    if "discovery_budget_exhausted" in reason:
        return "本轮公告发现请求达到上限，剩余范围已顺延到后续日更。"
    if "universe" in reason:
        return f"股票主数据刷新不完整：{reason}"
    return reason


def _financial_vintage_stage_report(
    db_path: str,
    *,
    inherited_scope: Dict[str, Any],
    dry_run: bool,
) -> Dict[str, Any]:
    """Report local filing-vintage state without starting acquisition."""
    base = {
        "stage": "financial_filing_vintages",
        "reuse_decision": "extend_existing",
        "inherited_scope": inherited_scope,
        "provider_usage": [],
        "network_requests": 0,
        "inserted": 0,
        "changed": 0,
        "unchanged": 0,
        "database_id": "financials",
    }
    if dry_run:
        return {
            **base,
            "status": "dry_run",
            "readiness": None,
            "watermark": None,
            "blockers": ["dry_run_no_write"],
        }
    try:
        store = FinancialVintageStore(db_path)
        store.initialize()
        readiness = store.readiness()
    except Exception as exc:
        return {
            **base,
            "status": "unavailable",
            "readiness": None,
            "watermark": None,
            "blockers": [f"financial_vintage_readiness_unavailable:{exc}"],
        }
    filings = readiness.get("filings") or {}
    facts = readiness.get("facts") or {}
    blockers = []
    if int(filings.get("missing_availability") or 0):
        blockers.append("filing_availability_missing")
    if int(filings.get("missing_artifact") or 0):
        blockers.append("filing_artifact_missing")
    if int(facts.get("unknown_semantic") or 0):
        blockers.append("financial_period_semantic_unknown")
    if int(readiness.get("unresolved_relationships") or 0):
        blockers.append("filing_relationship_unresolved")
    return {
        **base,
        "status": "degraded" if blockers else "success",
        "readiness": readiness,
        "watermark": readiness.get("latest_watermark"),
        "blockers": blockers,
    }


def _business_profile_completed_items(result: Dict[str, Any]) -> int:
    progress = dict(result.get("continuous_progress") or {})
    cumulative = dict(progress.get("cumulative_workers") or {})
    if cumulative:
        return int(dict(cumulative.get("publish") or {}).get("completed") or 0) + int(
            dict(cumulative.get("verify") or {}).get("finalized") or 0
        )
    return int((result.get("throughput") or {}).get("worker_completed") or 0)


def _format_valuation_input_scheduler_report(
    result: Dict[str, Any],
    *,
    title: str,
) -> str:
    """Build a detailed Telegram report for valuation input sync/backfill."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    exchanges = [
        item for item in (result.get("exchanges") or [])
        if isinstance(item, dict)
    ]
    attempted = int(result.get("attempted_exchanges", len(exchanges)) or 0)
    successful = int(result.get("successful_exchanges", 0) or 0)
    total_rows = int(result.get("total_snapshots_written", 0) or 0)
    total_requested = int(
        result.get("total_requested_instruments")
        or sum(int(item.get("requested_instruments", 0) or 0) for item in exchanges)
    )
    total_covered = int(
        result.get("total_covered_instruments")
        or sum(int(item.get("covered_instruments", 0) or 0) for item in exchanges)
    )
    total_missing = int(
        result.get("total_missing_instruments")
        or sum(int(item.get("missing_instruments", 0) or 0) for item in exchanges)
    )
    elapsed_seconds = result.get("elapsed_seconds")
    if elapsed_seconds is None:
        elapsed_seconds = sum(
            float(item.get("elapsed_seconds", 0) or 0) for item in exchanges
        ) or None

    start_date = result.get("start_date") or "未指定"
    end_date = result.get("end_date") or "latest"
    lines = [
        f"🔧 *{title}*",
        f"{icon} 状态: {label} ({status})",
        "",
        "*执行摘要*",
        f"• source: {result.get('source', 'unknown')} / {result.get('source_mode', 'unknown')}",
        f"• sync_mode: {result.get('sync_mode', 'unknown')}",
        f"• 日期范围: {start_date} ~ {end_date}",
        f"• 交易所: {successful}/{attempted}",
        f"• 请求标的: {total_requested}",
        f"• 覆盖标的: {total_covered}",
        f"• 缺失标的: {total_missing}",
        f"• 写入/更新: {total_rows}",
        f"• 耗时: {_format_seconds_for_report(elapsed_seconds)}",
    ]
    existing_covered_total = sum(
        int(item.get("existing_covered_instruments", 0) or 0)
        for item in exchanges
    )
    if existing_covered_total:
        lines.append(f"• 沿用既有输入: {existing_covered_total}")

    if exchanges:
        lines.extend(["", "*分交易所*"])
        for item in exchanges:
            ex_status = item.get("status", "unknown")
            ex_icon, ex_label = _format_scheduler_status(ex_status)
            existing_covered = int(item.get("existing_covered_instruments", 0) or 0)
            reuse_text = f", reused={existing_covered}" if existing_covered else ""
            lines.append(
                f"• {item.get('exchange', 'unknown')}: {ex_icon} {ex_label}, "
                f"rows={item.get('snapshots_written', 0)}, "
                f"requested={item.get('requested_instruments', 0)}, "
                f"covered={item.get('covered_instruments', 0)}, "
                f"missing={item.get('missing_instruments', 0)}{reuse_text}, "
                f"elapsed={_format_seconds_for_report(item.get('elapsed_seconds'))}"
            )
            missing_ids = item.get("missing_instrument_ids") or []
            if missing_ids:
                lines.append(
                    "  缺失样例: " + ", ".join(str(x) for x in missing_ids[:10])
                )

    governance_summary = _format_instrument_master_governance_summary(
        result.get("instrument_master_governance")
    )
    if governance_summary:
        lines.extend(["", "*证券主数据治理*", governance_summary])

    return "\n".join(lines)


def _format_valuation_history_scheduler_report(
    result: Dict[str, Any],
    *,
    title: str,
) -> str:
    """Build a detailed Telegram report for valuation history rebuild jobs."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    exchanges = [
        item for item in (result.get("exchanges") or [])
        if isinstance(item, dict)
    ]
    attempted = int(result.get("attempted_exchanges", len(exchanges)) or 0)
    successful = int(result.get("successful_exchanges", 0) or 0)
    total_rows = int(
        result.get("total_rows_written")
        or sum(int(item.get("rows_written", 0) or 0) for item in exchanges)
    )
    total_existing = int(
        result.get("total_existing_rows_skipped")
        or sum(int(item.get("existing_rows_skipped", 0) or 0) for item in exchanges)
    )
    total_processed = int(
        result.get("total_instruments_processed")
        or sum(int(item.get("instruments_processed", 0) or 0) for item in exchanges)
    )
    total_skipped = sum(int(item.get("skipped_instruments", 0) or 0) for item in exchanges)
    missing_financials = sum(len(item.get("missing_financials") or []) for item in exchanges)
    missing_inputs = sum(len(item.get("missing_valuation_inputs") or []) for item in exchanges)

    window_mode = result.get("window_mode") or "trading_days"
    if window_mode == "last_12_quarters":
        window_label = "过去12个季度"
    else:
        quote_limit_days = result.get("quote_limit_days")
        window_label = f"最近{quote_limit_days}个交易日" if quote_limit_days else "配置交易日窗口"

    lines = [
        f"🔧 *{title}*",
        f"{icon} 状态: {label} ({status})",
        "",
        "*执行摘要*",
        f"• 窗口: {window_label} ({window_mode})",
        f"• 写入策略: {result.get('write_policy', 'unknown')}",
        f"• 交易所: {successful}/{attempted}",
        f"• 处理标的: {total_processed}",
        f"• 跳过标的: {total_skipped}",
        f"• 写入/更新: {total_rows}",
        f"• 已存在跳过: {total_existing}",
        f"• 缺财务数据: {missing_financials}",
        f"• 缺估值输入: {missing_inputs}",
        f"• 耗时: {_format_seconds_for_report(result.get('elapsed_seconds'))}",
    ]

    if exchanges:
        lines.extend(["", "*分交易所*"])
        for item in exchanges:
            ex_status = item.get("status", "unknown")
            ex_icon, ex_label = _format_scheduler_status(ex_status)
            lines.append(
                f"• {item.get('exchange', 'unknown')}: {ex_icon} {ex_label}, "
                f"processed={item.get('instruments_processed', 0)}, "
                f"skipped={item.get('skipped_instruments', 0)}, "
                f"rows={item.get('rows_written', 0)}, "
                f"existing={item.get('existing_rows_skipped', 0)}, "
                f"missing_fin={len(item.get('missing_financials') or [])}, "
                f"missing_input={len(item.get('missing_valuation_inputs') or [])}"
            )
            missing_samples = (item.get("missing_financials") or [])[:5]
            if missing_samples:
                lines.append("  缺财务样例: " + ", ".join(str(x) for x in missing_samples))

    governance_summary = _format_instrument_master_governance_summary(
        result.get("instrument_master_governance")
    )
    if governance_summary:
        lines.extend(["", "*证券主数据治理*", governance_summary])

    return "\n".join(lines)


def _format_shareholder_shadow_scheduler_report(
    result: Dict[str, Any],
    readiness: Optional[Dict[str, Any]] = None,
) -> str:
    """Build a clear operator-facing report for shareholder shadow sync."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    exchanges = result.get("exchanges") or []
    successful_exchanges = int(result.get("successful_exchanges", 0) or 0)
    attempted_exchanges = int(result.get("attempted_exchanges", len(exchanges)) or 0)
    total_written = int(result.get("total_snapshots_written", 0) or 0)
    write_policy = str(result.get("write_policy") or "refresh_all")
    unchanged_total = sum(
        int(exchange.get("unchanged_instruments", 0) or 0)
        for exchange in exchanges
        if isinstance(exchange, dict)
    )
    missing_total = sum(
        int(exchange.get("missing_instruments", 0) or 0)
        for exchange in exchanges
        if isinstance(exchange, dict)
    )

    if status == "success" and missing_total == 0:
        conclusion = "成功 - 本次同步已覆盖全部目标标的，股东户数、前十大股东、实控线索均满足要求。"
    elif status in {"success", "degraded"}:
        conclusion = f"{label} - 本次仍有 {missing_total} 个标的未满足 required scope。"
    else:
        conclusion = f"{label} - 股东摘要同步失败或未完成。"

    lines = [
        f"{icon} *股东摘要影子同步*",
        "",
        "任务: `shareholder_shadow_sync`",
        f"结论: *{conclusion}*",
        "",
        f"状态: `{status}`",
        f"写入策略: `{write_policy}`",
        f"交易所: {successful_exchanges}/{attempted_exchanges} 成功",
        f"本次写入/刷新快照: {total_written}",
        f"本次无需改写快照: {unchanged_total}",
        f"本次未补齐标的: {missing_total}",
        f"实控人变动入库: {int(result.get('control_changes_written', 0) or 0)}",
        f"实控人线索回补: {int(result.get('control_clues_patched', 0) or 0)}",
    ]

    if isinstance(readiness, dict):
        ready = bool(readiness.get("ready_for_paid_high_availability_rollout"))
        blockers = readiness.get("blockers") or []
        target_count = int(readiness.get("target_instrument_count", 0) or 0)
        snapshot_total = int(readiness.get("snapshot_total", 0) or 0)
        missing_snapshot_count = int(readiness.get("missing_snapshot_count", 0) or 0)
        scope_counts = readiness.get("scope_counts") or {}
        lines.extend(
            [
                "",
                "当前覆盖:",
                f"readiness: {'ready' if ready else 'not_ready'}",
                f"目标标的: {target_count}",
                f"当前快照: {snapshot_total}",
                f"缺失快照: {missing_snapshot_count}",
                (
                    "required_scope: "
                    f"holder_count={scope_counts.get('holder_count', 0)}, "
                    f"top10={scope_counts.get('top10_holders', 0)}, "
                    f"ownership_clues={scope_counts.get('reference_only_ownership_clues', 0)}"
                ),
            ]
        )
        if blockers:
            lines.append("blockers: " + "；".join(str(item) for item in blockers[:5]))

    governance_summary = _format_instrument_master_governance_summary(
        result.get("instrument_master_governance")
    )
    if governance_summary:
        lines.extend(["", "证券主数据:", governance_summary])

    lines.extend(["", "交易所明细:"])
    for exchange_result in exchanges:
        if not isinstance(exchange_result, dict):
            continue
        exchange = exchange_result.get("exchange", "unknown")
        exchange_status = exchange_result.get("status", "unknown")
        requested = int(exchange_result.get("requested_instruments", 0) or 0)
        resolved = int(exchange_result.get("resolved_instruments", 0) or 0)
        written = int(exchange_result.get("snapshots_written", 0) or 0)
        unchanged = int(exchange_result.get("unchanged_instruments", 0) or 0)
        missing = int(exchange_result.get("missing_instruments", 0) or 0)
        attempted_sources = exchange_result.get("attempted_sources") or []
        successful_sources = exchange_result.get("successful_sources") or []
        source_text = (
            ", ".join(str(item) for item in successful_sources)
            or exchange_result.get("source")
            or "N/A"
        )
        lines.append(
            f"• {exchange}: {exchange_status}，覆盖 {resolved}/{requested}，写入 {written}，未变 {unchanged}，缺口 {missing}"
        )
        lines.append(f"  来源: {source_text}")
        if attempted_sources:
            lines.append(
                "  尝试: " + ", ".join(str(item) for item in attempted_sources)
            )
        missing_ids = exchange_result.get("missing_instrument_ids") or []
        if missing_ids:
            lines.append(
                "  未补齐样例: " + ", ".join(str(item) for item in missing_ids[:5])
            )

    return "\n".join(lines)


def _format_financial_l1_import_scheduler_report(result: Dict[str, Any]) -> str:
    """Build compact Telegram content for Financial L1 full import."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    review_batches = result.get("review_batches") or []
    failed_batches = result.get("failed_batches") or []
    lines = [
        f"结论: {icon} *{label}*",
        f"status: `{status}`",
        f"数据库: `{result.get('db_path', 'unknown')}`",
        f"日志目录: `{result.get('log_dir', 'unknown')}`",
        f"manifest: `{result.get('manifest_path', 'unknown')}`",
        f"progress: `{result.get('progress_path', 'unknown')}`",
        f"报告期: `{', '.join(result.get('report_periods') or [])}`",
        (
            "批次: "
            f"{result.get('completed_batch_count', 0)}/"
            f"{result.get('selected_batch_count', result.get('batch_count', 0))}"
        ),
        f"目标标的: `{result.get('target_count', 0)}`",
        f"需复核批次: `{len(review_batches)}`，失败批次: `{len(failed_batches)}`",
        f"耗时: `{result.get('elapsed_seconds', 0)}s`",
    ]
    lifecycle = result.get("report_period_lifecycle_summary")
    if isinstance(lifecycle, dict):
        lines.append(
            "生命周期排除: "
            f"上市前 {lifecycle.get('pre_listing', 0)}，"
            f"退市后 {lifecycle.get('post_delisting', 0)}，"
            f"公告解释 {lifecycle.get('disclosure_events', 0)}"
        )
    if review_batches:
        lines.append("后续动作: 查看 review batch 明细，属于公告/生命周期解释的继续记录，字段缺失 blocker 单独补处理。")
    return "\n".join(lines)


def _format_cninfo_access_report_line(result: Dict[str, Any]) -> Optional[str]:
    access = result.get("cninfo_access")
    if not isinstance(access, dict) or not access:
        return None
    seen = ",".join(str(item) for item in access.get("seen_access_modes") or []) or "none"
    sticky = access.get("www_sticky") or "none"
    return (
        "CNInfo hop: "
        f"preferred=`{access.get('preferred_mode') or 'unset'}` "
        f"seen=`{seen}` sticky=`{sticky}` "
        f"requests={int(access.get('www_request_count') or 0)}"
    )


def _format_financial_disclosure_scheduler_report(result: Dict[str, Any]) -> str:
    """Build compact Telegram content for financial disclosure maintenance."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    lines = [
        f"结论: {icon} *{label}*",
        f"status: `{status}`",
        f"数据库: `{result.get('db_path', 'unknown')}`",
        f"模式: `{'reconciliation' if result.get('reconciliation') else 'incremental'}`",
        f"报告期: `{', '.join(result.get('report_periods') or [])}`",
        f"公告扫描: {result.get('announcements_scanned', 0)}，命中 {result.get('selected_announcements', 0)}，页数 {result.get('pages_scanned', 0)}",
        *(
            [f"扫描速率: {result['scan_rate_per_sec']} 候选/秒（耗时 {result.get('elapsed_seconds', 0)}s）"]
            if result.get('scan_rate_per_sec')
            else []
        ),
        (
            "公告过滤: "
            f"财报相关 {result.get('financial_like_announcements', 0)}，"
            f"过滤噪声 {result.get('filtered_financial_like_announcements', 0)}，"
            f"命中未成事件 {result.get('selected_without_event_count', 0)}"
        ),
        f"候选: `{result.get('candidate_count', 0)}`",
        (
            "处理: "
            f"写入/修复 {result.get('changed_count', 0)}，"
            f"跳过未变 {result.get('unchanged_count', 0)}，"
            f"pending recheck {result.get('pending_recheck_count', 0)}，"
            f"待退市风险 {result.get('pending_delisting_risk_count', 0)}，"
            f"过期pending {result.get('expired_pending_count', 0)}"
        ),
        (
            "质量状态: "
            f"accepted gaps {result.get('accepted_gap_count', 0)}，"
            f"mapping policy gaps {result.get('mapping_policy_gap_count', 0)}，"
            f"source missing {result.get('source_missing_gap_count', 0)}，"
            f"blockers {result.get('blocking_gap_count', 0)}，"
            f"failed {result.get('failed_count', 0)}"
        ),
        f"历史异常运行: 本轮自动收敛 {result.get('stale_run_count', 0)}",
        f"耗时: `{result.get('elapsed_seconds', 0)}s`",
    ]
    degraded_reasons: list = []
    pending_recheck_count = int(result.get("pending_recheck_count", 0) or 0)
    pending_delisting_count = int(
        result.get("pending_delisting_risk_count", 0) or 0
    )
    failed_count = int(result.get("failed_count", 0) or 0)
    blocking_count = int(result.get("blocking_gap_count", 0) or 0)
    if pending_recheck_count:
        degraded_reasons.append(
            f"{pending_recheck_count} 个标的等待披露方数据，处于重试窗口内"
        )
    if pending_delisting_count:
        degraded_reasons.append(f"{pending_delisting_count} 个标的待退市风险复核")
    if failed_count:
        degraded_reasons.append(f"{failed_count} 个标的采集失败")
    if blocking_count:
        degraded_reasons.append(f"{blocking_count} 个阻断项待处理")
    if degraded_reasons:
        lines.append("本次⚠️原因: " + "；".join(degraded_reasons))
    pending_samples = result.get("pending_recheck_samples") or []
    for sample in pending_samples[:3]:
        until = str(sample.get("pending_recheck_until") or "")[:10]
        missing = sample.get("missing_fields") or []
        missing_text = (
            f"缺 {','.join(str(item) for item in missing[:3])}"
            + ("等" if len(missing) > 3 else "")
            if missing
            else ""
        )
        detail = "，".join(
            item
            for item in (
                missing_text,
                f"重试至 {until}" if until else "",
            )
            if item
        )
        sample_line = (
            f"待复核: {sample.get('instrument_id')}@{sample.get('report_period')}"
        )
        if detail:
            sample_line += f"（{detail}）"
        lines.append(sample_line)
    stale_local_gap_cleared = int(result.get("stale_local_gap_cleared") or 0)
    if stale_local_gap_cleared:
        lines.append(f"过期本地缺口书签已清理: {stale_local_gap_cleared}")
    cninfo_access_line = _format_cninfo_access_report_line(result)
    if cninfo_access_line:
        lines.append(cninfo_access_line)
    stale_run_samples = result.get("stale_run_samples") or []
    if stale_run_samples:
        rendered_stale_runs = [
            (
                f"run {item.get('run_id')} "
                f"({item.get('job_name')}，started {item.get('started_at')})"
            )
            for item in stale_run_samples[:5]
        ]
        lines.append("历史异常明细: " + "；".join(rendered_stale_runs))
    unlimited_candidates = int(result.get("candidate_unlimited_count", 0) or 0)
    candidate_limit = int(result.get("candidate_limit", 0) or 0)
    if candidate_limit > 0 and unlimited_candidates > result.get("candidate_count", 0):
        lines.append(
            "候选限制: "
            f"本轮选择 {result.get('candidate_count', 0)}/"
            f"{unlimited_candidates}，按交易所/profile/报告期均衡抽样"
        )
    source_routing = result.get("source_routing") or {}
    candidate_sources = result.get("candidate_sources") or {}
    if candidate_sources:
        lines.append(
            "候选来源: "
            f"新公告 {candidate_sources.get('new_event', 0)}，"
            f"历史pending {candidate_sources.get('pending_state', 0)}，"
            f"历史accepted {candidate_sources.get('accepted_state', 0)}，"
            f"本地缺口 {candidate_sources.get('local_gap', 0)}，"
            f"旧噪声过滤 {candidate_sources.get('filtered_stale_pending', 0)}，"
            f"过期pending {candidate_sources.get('expired_pending', 0)}"
        )
    if source_routing:
        lines.append(
            "补数源: "
            f"CNInfo请求 {source_routing.get('cninfo_attempts', 0)}，"
            f"解析成功 {source_routing.get('cninfo_parsed_instrument_periods', 0)}，"
            f"数值事实 {source_routing.get('cninfo_numeric_facts', 0)}，"
            f"完整ready {source_routing.get('cninfo_successes', 0)}，"
            f"待fallback {source_routing.get('cninfo_missing_or_ambiguous', 0)}，"
            f"源失败 {source_routing.get('cninfo_source_failures', 0)}；"
            f"Sina/THS fallback尝试 {source_routing.get('fallback_attempts', 0)}，"
            f"成功 {source_routing.get('fallback_successes', 0)}"
        )
        missing_official_facts = source_routing.get(
            "cninfo_missing_required_core_facts"
        ) or []
        fill_reconciliation = source_routing.get(
            "source_fact_reconciliation"
        ) or {}
        if missing_official_facts:
            present_counts = (
                fill_reconciliation.get("official_present_core_fact_counts")
                or {}
            )
            targets_with_official = int(
                fill_reconciliation.get("targets_with_official_rows") or 0
            )
            fact_samples = source_routing.get(
                "cninfo_missing_required_core_fact_samples"
            ) or {}
            systematic: list = []
            incidental: list = []
            if present_counts and targets_with_official > 0:
                for item in missing_official_facts:
                    fact = str(item)
                    present = int(present_counts.get(fact, 0) or 0)
                    missing_count = max(0, targets_with_official - present)
                    if missing_count * 2 > targets_with_official:
                        systematic.append(
                            f"{fact}（缺 {missing_count}/{targets_with_official}）"
                        )
                    else:
                        sample_instruments = [
                            str(instrument_id)
                            for instrument_id in (fact_samples.get(fact) or [])[:3]
                        ]
                        incidental.append(
                            f"{fact}（样例 {'、'.join(sample_instruments)}）"
                            if sample_instruments
                            else fact
                        )
            if systematic:
                lines.append(
                    "CNInfo系统性缺失字段: " + "，".join(systematic)
                )
            if incidental:
                lines.append(
                    "CNInfo个别缺失字段: " + "，".join(incidental)
                )
            if not systematic and not incidental:
                lines.append(
                    "CNInfo待补字段: "
                    + "，".join(str(item) for item in missing_official_facts)
                )
        fill_info = source_routing.get("official_core_fill") or {}
        if fill_info.get("enabled"):
            official_sources_text = (
                "、".join(
                    str(item) for item in fill_info.get("official_sources") or []
                )
                or "官方"
            )
            merged_fields = int(
                fill_reconciliation.get("merged_official_fields", 0) or 0
            )
            filled_fields = int(
                fill_reconciliation.get("filled_fallback_fields", 0) or 0
            )
            cleaned_facts = int(
                fill_reconciliation.get("cleaned_fallback_facts", 0) or 0
            )
            lines.append(
                f"字段级补缺: 官方优先来源（{official_sources_text}）保留官方值 "
                f"{merged_fields} 项，第三方补缺 {filled_fields} 项，"
                f"清理对照过程数据 {cleaned_facts} 项"
            )
            if fill_reconciliation.get("enabled"):
                compared = int(fill_reconciliation.get("compared_facts", 0) or 0)
                consistent = int(
                    fill_reconciliation.get("consistent_facts", 0) or 0
                )
                differences = int(
                    fill_reconciliation.get("source_differences", 0) or 0
                )
                sanity = int(fill_reconciliation.get("sanity_reviews", 0) or 0)
                comparison_line = (
                    f"来源对照: 比较 {compared} 项，一致 {consistent} 项，"
                    f"差异 {differences} 项"
                )
                if sanity:
                    comparison_line += f"，复核提示 {sanity} 项"
                lines.append(comparison_line)
                # Samples are already bounded by report_top_n at every
                # aggregation level; rendering takes what the summary carries.
                for sample in fill_reconciliation.get("samples") or []:
                    lines.append(
                        f"对照差异: {sample.get('instrument_id')}@"
                        f"{sample.get('report_period')} "
                        f"{sample.get('canonical_fact')}: "
                        f"官方 {sample.get('official_value')} "
                        f"({sample.get('official_source')}) vs "
                        f"第三方 {sample.get('fallback_value')} "
                        f"({sample.get('fallback_source')})"
                    )
                for sample in fill_reconciliation.get("sanity_samples") or []:
                    lines.append(
                        f"复核提示: {sample.get('instrument_id')}@"
                        f"{sample.get('report_period')} "
                        f"{sample.get('canonical_fact')} "
                        f"定义校验异常（参考官方值 "
                        f"{sample.get('official_value')}，"
                        f"补缺值 {sample.get('fallback_value')}），"
                        f"仅提示不阻断"
                    )
        final_source = str(source_routing.get("final_source") or "").lower()
        if not final_source:
            cninfo_successes = int(source_routing.get("cninfo_successes", 0) or 0)
            cninfo_parsed = int(
                source_routing.get("cninfo_parsed_instrument_periods", 0) or 0
            )
            fallback_successes = int(source_routing.get("fallback_successes", 0) or 0)
            if (cninfo_successes or cninfo_parsed) and fallback_successes:
                final_source = "mixed"
            elif cninfo_successes:
                final_source = "cninfo"
            elif fallback_successes:
                final_source = "fallback"
            else:
                final_source = "none"
        source_labels = {
            "cninfo": "CNInfo",
            "fallback": "fallback（Sina/THS，非 CNInfo）",
            "mixed": "CNInfo + fallback（Sina/THS）",
            "none": "未发生补数",
        }
        lines.append(f"数据来源: {source_labels.get(final_source, final_source)}")
        routing_errors = source_routing.get("errors") or []
        if routing_errors:
            lines.append(
                "补数源警告: " + "；".join(str(item) for item in routing_errors[:3])
            )
            if status == "success":
                lines.append(
                    "说明: 官方结构化源未完全就绪，但最终数据采集已完成；"
                    "本次结果以 fallback 数据为准，后续可对账官方数据。"
                )
            else:
                attempted = max(
                    int(source_routing.get("cninfo_attempts", 0) or 0),
                    int(source_routing.get("fallback_attempts", 0) or 0),
                )
                completed = int(
                    source_routing.get("cninfo_successes", 0) or 0
                ) + int(source_routing.get("fallback_successes", 0) or 0)
                unresolved = max(0, attempted - completed)
                if unresolved <= pending_recheck_count:
                    lines.append(
                        f"说明: 补数警告来自 {unresolved} 个等待披露数据的标的"
                        "（官方源对其返回空属预期），非官方源故障；"
                        "披露后自动补齐。"
                    )
                else:
                    lines.append(
                        "说明: 官方结构化源降级，已保留 fallback 结果，"
                        "后续对账需复核官方数据。"
                    )
    scan_errors = result.get("scan_errors") or []
    if scan_errors:
        lines.append("扫描警告: " + "；".join(str(item) for item in scan_errors[:3]))
    if result.get("pending_delisting_risk_count", 0):
        lines.append("说明: 待退市风险只是披露异常待补状态，不会改写股票主数据退市状态。")
    if result.get("mapping_policy_gap_count", 0):
        lines.append("说明: mapping policy gap 是字段标准或映射准入问题，不会反复调用 CNInfo/THS/Sina 补数。")
    if result.get("blocking_gap_count", 0):
        blocker_samples = result.get("blocker_samples") or []
        if blocker_samples:
            rendered_samples = []
            for item in blocker_samples[:5]:
                missing = item.get("missing_fields") or []
                missing_text = ",".join(str(field) for field in missing[:3])
                suffix = f":{missing_text}" if missing_text else ""
                rendered_samples.append(
                    f"{item.get('instrument_id')}@{item.get('report_period')}{suffix}"
                )
            lines.append("blocker样本: " + "；".join(rendered_samples))
        lines.append("后续动作: blocker 按 source missing 或其他数据质量问题补处理，不能并入 accepted gaps。")
    vintage_stage = (result.get("backtest_stages") or {}).get(
        "financial_filing_vintages"
    )
    if isinstance(vintage_stage, dict):
        lines.append(
            "Filing vintage: "
            f"{vintage_stage.get('status', 'unknown')}，"
            f"watermark {vintage_stage.get('watermark')}，"
            f"blockers {len(vintage_stage.get('blockers') or [])}"
        )
    broker_post = result.get("broker_risk_control_post_task")
    if isinstance(broker_post, dict):
        broker_status = broker_post.get("status", "unknown")
        broker_icon, broker_label = _format_scheduler_status(broker_status)
        backfill = broker_post.get("backfill") or {}
        announcement_scan = broker_post.get("announcement_scan") or {}
        window = broker_post.get("date_window") or {}
        lines.extend(
            [
                "",
                "*券商风控后置任务*",
                f"{broker_icon} 状态: {broker_label} ({broker_status})",
                f"窗口: `{window.get('start_date', 'unknown')}` ~ `{window.get('end_date', 'unknown')}`",
                f"tier: `{broker_post.get('tier', 'unknown')}`，dry_run: `{broker_post.get('dry_run')}`",
                (
                    "处理: "
                    f"目标券商 {len(broker_post.get('target_instruments') or [])}，"
                    f"公告 {announcement_scan.get('selected_announcements', 0)}，"
                    f"解析报告 {backfill.get('reports_parsed', 0)}，"
                    f"facts {backfill.get('facts_parsed', 0)}，"
                    f"写入 {backfill.get('facts_written', 0)}"
                ),
            ]
        )
    return "\n".join(lines)


def _format_broker_risk_control_scheduler_report(result: Dict[str, Any]) -> str:
    """Build compact Telegram content for broker regulatory fact maintenance."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    backfill = result.get("backfill") or {}
    announcement_scan = result.get("announcement_scan") or {}
    window = result.get("date_window") or {}
    per_instrument = announcement_scan.get("per_instrument_scan") or {}
    lines = [
        f"结论: {icon} *{label}*",
        f"status: `{status}`",
        f"模式: `{result.get('mode', 'incremental_update')}`",
        f"窗口: `{window.get('start_date', 'unknown')}` ~ `{window.get('end_date', 'unknown')}`",
        f"tier: `{result.get('tier', 'unknown')}`，dry_run: `{result.get('dry_run')}`",
        f"交易所: `{', '.join(result.get('exchanges') or [])}`",
        f"目标券商: `{len(result.get('target_instruments') or [])}`",
        (
            "公告扫描: "
            f"选中 {announcement_scan.get('selected_announcements', 0)}，"
            f"逐公司尝试 {per_instrument.get('attempted_instruments', 0)}，"
            f"命中公司 {per_instrument.get('instruments_with_matches', 0)}"
        ),
        (
            "解析写入: "
            f"reports {backfill.get('reports_parsed', 0)}/"
            f"{backfill.get('reports_discovered', 0)}，"
            f"facts parsed {backfill.get('facts_parsed', 0)}，"
            f"facts written {backfill.get('facts_written', 0)}"
        ),
        (
            "异常: "
            f"parse_failures {backfill.get('parse_failures', 0)}，"
            f"retryable_pending {backfill.get('retryable_pending_reports', 0)}"
        ),
        f"耗时: `{_format_seconds_for_report(result.get('elapsed_seconds'))}`",
    ]
    governance_summary = _format_instrument_master_governance_summary(
        result.get("instrument_master_governance")
    )
    if governance_summary:
        lines.extend(["", "*证券主数据治理*", governance_summary])
    return "\n".join(lines)


def _format_shareholder_incremental_scheduler_report(
    result: Dict[str, Any],
    readiness: Optional[Dict[str, Any]] = None,
) -> str:
    """Build a clear operator-facing report for shareholder incremental sync."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    changed = int(result.get("changed_instruments", 0) or 0)
    unchanged = int(result.get("unchanged_instruments", 0) or 0)
    pending = int(result.get("pending_rechecks", 0) or 0)
    failed = int(result.get("failed_instruments", 0) or 0)
    candidates = int(result.get("candidate_instruments", 0) or 0)
    written = int(result.get("snapshots_written", 0) or 0)
    would_write = int(result.get("would_write_snapshots", 0) or 0)
    dry_run = bool(result.get("dry_run", False))

    if status == "success" and changed == 0 and failed == 0:
        conclusion = "成功 - 已完成公告驱动增量检查，本次没有发现需要写入的股东快照变化。"
    elif status in {"success", "degraded"}:
        write_text = f"预计写入 {would_write}" if dry_run else f"写入 {written}"
        conclusion = f"{label} - 本次检查候选 {candidates} 个，{write_text} 个，失败 {failed} 个。"
    else:
        conclusion = f"{label} - 股东增量检查失败或未完成。"

    lines = [
        f"{icon} *股东摘要每日增量检查*",
        "",
        "任务: `shareholder_incremental_sync`",
        f"结论: *{conclusion}*",
        "",
        f"状态: `{status}`",
        f"运行模式: {'dry_run' if dry_run else 'write'}",
        f"公告扫描: pages={result.get('pages_scanned', 0)}，records={result.get('announcements_scanned', 0)}，selected={result.get('selected_announcements', 0)}",
        f"候选标的: {candidates}",
        f"变化写入: {written}",
        f"未变化: {unchanged}",
        f"待复查: {pending}",
        f"失败: {failed}",
        f"实控人变动入库: {int(result.get('control_changes_written', 0) or 0)}",
        f"实控人线索回补: {int(result.get('control_clues_patched', 0) or 0)}",
    ]
    if dry_run:
        lines.append(f"dry_run 预计写入: {would_write}")

    attempted_sources = result.get("attempted_sources") or []
    successful_sources = result.get("successful_sources") or []
    if attempted_sources or successful_sources:
        lines.extend(
            [
                "",
                "数据源:",
                "尝试: " + (", ".join(str(item) for item in attempted_sources) or "N/A"),
                "成功: " + (", ".join(str(item) for item in successful_sources) or "N/A"),
            ]
        )
    cninfo_access_line = _format_cninfo_access_report_line(result)
    if cninfo_access_line:
        lines.append(cninfo_access_line)

    if isinstance(readiness, dict):
        ready = bool(readiness.get("ready_for_paid_high_availability_rollout"))
        blockers = readiness.get("blockers") or []
        lines.extend(
            [
                "",
                f"readiness: {'ready' if ready else 'not_ready'}",
                f"缺失快照: {int(readiness.get('missing_snapshot_count', 0) or 0)}",
            ]
        )
        if blockers:
            lines.append("blockers: " + "；".join(str(item) for item in blockers[:5]))

    governance_summary = _format_instrument_master_governance_summary(
        result.get("instrument_master_governance")
    )
    if governance_summary:
        lines.extend(["", "证券主数据:", governance_summary])

    failed_ids = result.get("failed_instrument_ids") or []
    if failed_ids:
        lines.extend(["", "失败样例: " + ", ".join(str(item) for item in failed_ids[:10])])

    scan_errors = result.get("scan_errors") or []
    if scan_errors:
        lines.extend(["", "公告扫描异常: " + "；".join(str(item) for item in scan_errors[:3])])

    return "\n".join(lines)


def _format_source_mode(result: Dict[str, Any]) -> str:
    source = result.get("source") or "N/A"
    mode = result.get("mode") or "N/A"
    return f"`{source}` / `{mode}`"


def _format_industry_standard_scheduler_report(result: Dict[str, Any]) -> str:
    """Build an operator-facing report for the scheduled Shenwan standard sync."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    memberships_written = int(result.get("total_memberships_written", 0) or 0)
    history_rows = int(result.get("classification_history_rows_written", 0) or 0)
    taxonomy_nodes = int(result.get("taxonomy_nodes_written", 0) or 0)
    official_rows = int(result.get("total_official_classifications_written", 0) or 0)
    successful_exchanges = int(result.get("successful_exchanges", 0) or 0)
    attempted_exchanges = int(result.get("attempted_exchanges", 0) or 0)
    source_files_unchanged = bool(result.get("source_files_unchanged"))
    reason = result.get("reason")

    if status == "success" and source_files_unchanged:
        conclusion = "官方分类文件未变化，本地 authoritative coverage 已满足，本次无需重写。"
    elif status == "success":
        conclusion = (
            f"同步成功，本次写入 {memberships_written} 条股票行业归属、"
            f"{history_rows} 条分类历史。"
        )
    elif status == "degraded":
        conclusion = reason or "同步部分完成，至少存在交易所覆盖不足或上游/本地校验异常。"
    elif status in {"skipped", "disabled", "unavailable"}:
        conclusion = reason or "任务未执行，请查看原因和交易所明细。"
    else:
        conclusion = reason or "任务失败，请查看日志和交易所明细。"

    exchange_lines = []
    for item in result.get("exchanges", []) or []:
        diagnostics = item.get("diagnostics") or {}
        existing = diagnostics.get("existing_authoritative_memberships")
        target = diagnostics.get("target_instruments")
        coverage = f", existing={existing}/{target}" if existing is not None and target is not None else ""
        unchanged = ", source_files=unchanged" if diagnostics.get("source_files_unchanged") else ""
        error = f", reason={item.get('error_message')}" if item.get("error_message") else ""
        missing = diagnostics.get("missing_official_instrument_ids") or []
        pending = f", 待申万发布: {', '.join(missing)}" if missing else ""
        exchange_lines.append(
            f"{item.get('exchange', 'UNKNOWN')}: {item.get('status', 'unknown')}, "
            f"memberships={item.get('memberships_written', 0)}, "
            f"official={item.get('official_classifications_written', 0)}"
            f"{coverage}{unchanged}{error}{pending}"
        )
    if not exchange_lines:
        exchange_lines.append(reason or "无交易所明细")

    return (
        f"{icon} *研究域申万官方分类文件每日同步*\n\n"
        f"任务: `industry_standard_sync`\n"
        f"结论: *{label}* - {conclusion}\n\n"
        f"状态: `{status}`\n"
        f"数据源: {_format_source_mode(result)}\n"
        f"source_files: `{'unchanged' if source_files_unchanged else 'updated/checked'}`\n"
        f"交易所: `{successful_exchanges}/{attempted_exchanges}` 成功\n"
        f"taxonomy_nodes: `{taxonomy_nodes}`\n"
        f"history_rows: `{history_rows}`\n"
        f"memberships_written: `{memberships_written}`\n"
        f"official_classifications: `{official_rows}`\n\n"
        "交易所明细:\n"
        "```text\n"
        + "\n".join(exchange_lines[:10])
        + "\n```"
    )


def _format_industry_index_analysis_scheduler_report(result: Dict[str, Any]) -> str:
    """Build an operator-facing report for the scheduled Shenwan index-analysis sync."""
    status = result.get("status", "unknown")
    icon, label = _format_scheduler_status(status)
    rows_written = int(result.get("rows_written", 0) or 0)
    summary = result.get("summary") or {}
    coverage = result.get("coverage") or {}
    type_counts = summary.get("index_type_counts") or {}
    coverage_counts = coverage.get("index_type_counts") or {}
    latest_trade_date = summary.get("latest_trade_date") or coverage.get("end_date") or "N/A"
    distinct_codes = int(summary.get("distinct_index_codes", 0) or 0)
    reason = result.get("reason")

    if status == "success" and rows_written > 0:
        conclusion = (
            f"同步成功，本次写入 {rows_written} 行指数分析指标，"
            f"最新交易日 {latest_trade_date}。"
        )
    elif status == "success":
        conclusion = "任务成功结束，但本次没有写入指数分析指标；需结合上游返回和日志判断是否为合法空跑。"
    elif status in {"disabled", "unavailable", "skipped"}:
        conclusion = reason or "任务未执行，请查看配置或研究存储初始化状态。"
    else:
        conclusion = reason or "任务失败，请查看日志。"

    detail_lines = []
    detail_source = type_counts or coverage_counts
    for index_type, counts in detail_source.items():
        missing_metrics = counts.get("missing_metrics") or {}
        missing_text = f", missing={missing_metrics}" if missing_metrics else ""
        detail_lines.append(
            f"{index_type}: rows={counts.get('rows', 0)}, "
            f"codes={counts.get('codes', 0)}, "
            f"dates={counts.get('trade_dates', 0)}"
            f"{missing_text}"
        )
    if not detail_lines:
        detail_lines.append(reason or "无指数类型明细")

    return (
        f"{icon} *研究域申万行业指数分析日频指标同步*\n\n"
        f"任务: `industry_index_analysis_sync`\n"
        f"结论: *{label}* - {conclusion}\n\n"
        f"状态: `{status}`\n"
        f"operation: `{result.get('operation', 'latest')}`\n"
        f"数据源: {_format_source_mode(result)}\n"
        f"rows_written: `{rows_written}`\n"
        f"latest_trade_date: `{latest_trade_date}`\n"
        f"distinct_index_codes: `{distinct_codes}`\n"
        f"index_types: `{len(detail_source)}`\n"
        f"说明: 该任务只写 `industry_index_analysis_daily`，不改股票行业归属。\n\n"
        "指数类型明细:\n"
        "```text\n"
        + "\n".join(detail_lines[:10])
        + "\n```"
    )
