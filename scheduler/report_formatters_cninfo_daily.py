"""Pure CNInfo primary daily and canonical factor governance report formatters."""

from __future__ import annotations

from typing import Any, Dict, List

from scheduler.report_formatters_market import (
    _format_scheduler_status,
    _format_seconds_for_report,
)


_CNINFO_DAILY_STATUS_ZH = {
    "success": "完成",
    "partial": "部分完成",
    "failed": "失败",
    "error": "失败",
    "skipped": "未跑",
    "disabled": "未启用",
    "inactive": "未启用",
    "not_evaluated": "未评估",
    "not_run": "未跑",
    "dry_run": "预演完成",
    "unavailable": "不可用",
}


_CNINFO_DAILY_STATUS_MARK = {
    "success": "✅",
    "partial": "❗",
    "failed": "❌",
    "error": "❌",
}


_EXCHANGE_ZH = {
    "SSE": "上交所",
    "SZSE": "深交所",
    "BSE": "北交所",
}


_CANONICAL_BLOCKER_ZH = {
    "predecessor_watermark_stale": "前序水位未就绪",
    "factor_cutoff_unavailable": "行情截止日不可用",
    "canonical_candidate_gate_failed": "候选未通过合并门槛",
    "canonical_maintenance_failed": "增量合并失败",
}


def _daily_status_zh(value: Any, default: str = "未知") -> str:
    key = str(value or "").strip().lower()
    if not key:
        return default
    return _CNINFO_DAILY_STATUS_ZH.get(key, str(value))


def _daily_status_mark(value: Any) -> str:
    key = str(value or "").strip().lower()
    return _CNINFO_DAILY_STATUS_MARK.get(key, "ℹ️")


def _daily_count(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _daily_exchanges_zh(exchanges: Any) -> str:
    names = []
    for item in exchanges or []:
        code = str(item or "").strip().upper()
        if code:
            names.append(_EXCHANGE_ZH.get(code, code))
    return "/".join(names)


def _daily_short_date(value: Any) -> str:
    text = str(value or "").strip()
    if not text or text in {"N/A", "None"}:
        return ""
    return text[:10]


def _daily_short_datetime(value: Any) -> str:
    text = str(value or "").strip()
    if not text or text in {"N/A", "None"}:
        return ""
    if "T" in text:
        date_part, time_part = text.split("T", 1)
        return f"{date_part} {time_part[:5]}"
    return _daily_short_date(text)


def _join_zh(parts: List[str]) -> str:
    return " · ".join(part for part in parts if part)


def _format_cninfo_primary_daily_report(result: Dict[str, Any]) -> str:
    """Build a short Chinese operator report for the XDXR daily job."""
    parameters = result.get("parameters") or {}
    discovery = result.get("candidate_discovery") or {}
    cninfo_refresh = result.get("cninfo_refresh") or {}
    cninfo_counters = cninfo_refresh.get("counters") or {}
    endpoint_metrics = cninfo_refresh.get("endpoint_metrics") or {}
    throttle = cninfo_refresh.get("adaptive_throttle") or {}
    bse = result.get("bse_official_refresh") or {}
    tdx = result.get("tdx_refresh") or {}
    tdx_totals = tdx.get("totals") or {}
    tdx_scope = tdx.get("target_scope") or {}
    affected = result.get("affected_instruments") or {}
    rebuild = result.get("factor_rebuild") or {}
    readiness = result.get("data_readiness") or {}
    anomaly = result.get("anomaly_governance") or {}
    anomaly_llm = anomaly.get("llm") or {}
    triage = anomaly.get("announcement_only_triage") or {}
    routing = triage.get("routing_counts") or {}
    canonical = result.get("canonical_maintenance") or {}
    predecessor = canonical.get("predecessor") or {}
    retry_state = result.get("factor_retry_state") or {}
    durations = result.get("stage_durations") or {}
    announcement_scan = discovery.get("announcement_scan") or {}
    carryover = announcement_scan.get("carryover_revalidation") or {}
    rebuild_skipped = str(rebuild.get("status") or "").lower() == "skipped"
    cninfo_exchanges = parameters.get("cninfo_exchanges") or []
    excluded_exchanges = parameters.get("cninfo_excluded_exchanges") or []
    bse_events = _daily_count(bse.get("parsed_event_count"))
    bse_announcements = _daily_count(bse.get("matched_announcement_count"))
    bse_partial = _daily_count(bse.get("parse_partial_count"))
    recon = (readiness.get("reconciliation") or {})
    if not recon:
        recon = (rebuild.get("reconciliation") or {})
    recon_totals = recon.get("totals") or (
        (rebuild.get("reconciliation") or {}).get("totals") or {}
    )
    recon_incomplete = _daily_count(recon.get("incomplete_instruments"))

    issues: List[str] = []
    notes: List[str] = []
    if str(bse.get("status") or "").lower() == "failed":
        issues.append("北交所官方扫描失败")
    elif bse_partial > 0 or str(bse.get("status") or "").lower() == "partial":
        issues.append(f"北交所 {max(bse_partial, 1)} 条实施公告解析失败")
    error_count = len(cninfo_refresh.get("errors") or [])
    cninfo_status = str(cninfo_refresh.get("status") or "").lower()
    partial_missing = _daily_count(cninfo_counters.get("partial_missing_fields"))
    indeterminate_count = _daily_count(cninfo_counters.get("indeterminate"))
    final_retry_failed = _daily_count(endpoint_metrics.get("final_retry_failed"))
    universe_pending = _daily_count(
        (cninfo_refresh.get("universe") or {}).get("pending_count")
    )
    cninfo_missing_fields_only = (
        cninfo_status == "partial"
        and partial_missing > 0
        and error_count == 0
        and indeterminate_count == 0
        and final_retry_failed == 0
        and universe_pending == 0
    )
    cninfo_failed = cninfo_status in {"failed", "error"} or (
        cninfo_status == "partial" and not cninfo_missing_fields_only
    )
    throttled = bool(
        _daily_count(throttle.get("circuit_trip_count"))
        or _daily_count(throttle.get("http_403_count"))
        or _daily_count(throttle.get("http_429_count"))
    )
    if error_count:
        issues.append(f"巨潮刷新有 {error_count} 个错误")
    if throttled and (error_count or cninfo_failed):
        if _daily_count(throttle.get("circuit_trip_count")):
            issues.append("巨潮触发限流熔断")
        else:
            issues.append("巨潮出现限流")
    blocker = str(canonical.get("blocker_reason") or "").strip()
    isolated_blocked = _daily_count(
        canonical.get("isolated_blocked_instrument_count")
    )
    if canonical.get("merge"):
        if isolated_blocked:
            issues.append(
                f"生产复权表已定向更新，但隔离了 {isolated_blocked} 只受阻标的"
            )
        else:
            notes.append("生产复权表已定向更新")
    elif blocker:
        issues.append(
            "生产复权表未更新："
            + _CANONICAL_BLOCKER_ZH.get(blocker, blocker)
        )
    if str(rebuild.get("status") or "").lower() == "failed":
        issues.append("因子重建失败")
    deferred = _daily_count(anomaly.get("deferred_event_count"))
    unmatched = _daily_count(anomaly.get("unmatched_special_announcement_count"))
    manual = _daily_count(
        (anomaly_llm.get("review_workload") or {}).get("remaining_manual_review")
    )
    pending_bits = []
    if deferred:
        pending_bits.append(f"推迟 {deferred}")
    if unmatched:
        pending_bits.append(f"未匹配 {unmatched}")
    if manual:
        pending_bits.append(f"人工待审 {manual}")
    if pending_bits:
        issues.append("异常治理仍有待办（" + "、".join(pending_bits) + "）")
    tdx_ready = readiness.get("tdx_reference") or {}
    if (
        not rebuild_skipped
        and (
            _daily_count(tdx_ready.get("pending_factor_events"))
            or _daily_count(tdx_ready.get("incomplete_instruments"))
        )
    ):
        issues.append("通达信参考路径仍有缺口")
    if recon_incomplete > 0 and not rebuild_skipped:
        notes.append("对账还有历史不一致，不是本轮采集失败")
    if bse_events > 0 and not canonical.get("merge") and not blocker:
        notes.append("北交所官方证据已入库，未改沪深生产复权表")
    if cninfo_missing_fields_only:
        notes.append(f"巨潮 {partial_missing} 只标的缺除权字段")
    if throttled and not (error_count or cninfo_failed):
        notes.append("巨潮被限流后已降速跑完")

    status = result.get("status", "unknown")
    label = _daily_status_zh(status, str(status))
    mark = _daily_status_mark(status)
    if issues:
        judgment = "；".join(issues + notes) + "。"
    elif notes:
        judgment = "，".join(notes) + "。"
    else:
        judgment = "各采集阶段正常完成。"

    lines = [
        f"{mark} *A 股公司行动增量日更*",
        "",
        f"结论: {mark} *{label}*",
        f"判断: {judgment}",
    ]
    scope = (
        f"{parameters.get('start_date', 'N/A')} 至 "
        f"{parameters.get('end_date', 'N/A')}"
    )
    markets = _daily_exchanges_zh(parameters.get("exchanges"))
    if markets:
        scope = f"{scope} · {markets}"
    lines.append(f"范围: {scope}")
    window_parts = []
    announcement_start = _daily_short_date(
        parameters.get("announcement_start_date")
    )
    announcement_run = _daily_short_datetime(
        parameters.get("announcement_run_at")
    )
    if announcement_start and announcement_run:
        window_parts.append(f"公告窗 {announcement_start} 至 {announcement_run}")
    factor_end = _daily_short_date(
        (result.get("factor_cutoff") or {}).get("resolved_end_date")
    )
    if factor_end:
        window_parts.append(f"因子截止 {factor_end}")
    if window_parts:
        lines.append(_join_zh(window_parts))

    discovery_status = str(discovery.get("status") or cninfo_refresh.get("status") or "")
    if not cninfo_exchanges and excluded_exchanges:
        lines.append("巨潮主源: 未跑（北交所不走巨潮）")
    elif discovery_status in {"skipped", "disabled"}:
        lines.append(f"巨潮主源: {_daily_status_zh(discovery_status)}")
    else:
        cninfo_parts = [_daily_status_zh(cninfo_refresh.get("status") or discovery_status)]
        selected = _daily_count(discovery.get("candidate_count"))
        if selected:
            cninfo_parts.append(f"候选 {selected} 只")
        deferred_count = _daily_count(discovery.get("deferred_count"))
        if deferred_count:
            cninfo_parts.append(f"推迟 {deferred_count} 只")
        requested = _daily_count(cninfo_counters.get("requested_instruments"))
        if requested:
            change_bits = []
            for key, text in (
                ("observations_inserted", "新增"),
                ("observations_changed", "变更"),
                ("observations_unchanged", "不变"),
                ("observations_retired", "退役"),
            ):
                count = _daily_count(cninfo_counters.get(key))
                if count or key != "observations_retired":
                    change_bits.append(f"{text} {count}")
            cninfo_parts.append(
                f"刷新 {requested} 只（{' / '.join(change_bits)}）"
            )
        if error_count:
            cninfo_parts.append(f"{error_count} 个错误")
        if partial_missing:
            resolved_partial = len(
                cninfo_refresh.get("resolved_partial_instruments") or ()
            )
            unresolved_partial = cninfo_refresh.get(
                "unresolved_partial_instruments"
            )
            if (
                cninfo_status == "success"
                and resolved_partial > 0
                and isinstance(unresolved_partial, list)
                and len(unresolved_partial) == 0
            ):
                cninfo_parts.append(f"缺字段 {partial_missing} 只（已审结）")
            else:
                cninfo_parts.append(f"缺字段 {partial_missing} 只")
        retry_targets = _daily_count(endpoint_metrics.get("final_retry_targets"))
        retry_recovered = _daily_count(endpoint_metrics.get("final_retry_recovered"))
        if retry_targets:
            if retry_recovered == retry_targets:
                cninfo_parts.append(f"分红补拉 {retry_targets} 只已恢复")
            else:
                cninfo_parts.append(
                    f"分红补拉 {retry_recovered}/{retry_targets} 只恢复"
                )
        throttle_bits = []
        count_403 = _daily_count(throttle.get("http_403_count"))
        count_429 = _daily_count(throttle.get("http_429_count"))
        cooldowns = _daily_count(throttle.get("short_cooldown_count"))
        circuits = _daily_count(throttle.get("circuit_trip_count"))
        if count_403:
            throttle_bits.append(f"403×{count_403}")
        if count_429:
            throttle_bits.append(f"429×{count_429}")
        if cooldowns:
            throttle_bits.append(f"冷却 {cooldowns} 次")
        if circuits:
            wait = float(throttle.get("circuit_wait_seconds") or 0)
            throttle_bits.append(
                f"熔断 {circuits} 次（等候 {wait:.0f}s）"
                if wait
                else f"熔断 {circuits} 次"
            )
        if throttle_bits:
            cninfo_parts.append("限流 " + "，".join(throttle_bits))
        lines.append("巨潮主源: " + _join_zh(cninfo_parts))

    if bse:
        bse_parts = [_daily_status_zh(bse.get("status"))]
        window_start = _daily_short_date(bse.get("requested_start_date"))
        window_end = _daily_short_date(bse.get("requested_end_date"))
        if window_start and window_end:
            bse_parts.append(f"{window_start}～{window_end}")
        if bse_announcements and bse_partial and bse_events == 0:
            bse_parts.append(f"{bse_announcements} 条公告未能解析")
        elif bse_announcements:
            bse_parts.append(
                f"{bse_announcements} 条公告解析为 {bse_events} 条事件"
            )
        elif bse_announcements == 0:
            bse_parts.append("窗口内无实施公告")
        if bse_partial and bse_events:
            bse_parts.append(f"{bse_partial} 条解析失败")
        lines.append("北交所官方: " + _join_zh(bse_parts))

    if tdx:
        tdx_parts = [_daily_status_zh(tdx.get("status") or "success")]
        targets = _daily_count(tdx_scope.get("instrument_count"))
        rotation = _daily_count(tdx_scope.get("rotating_sample_count"))
        processed = _daily_count(tdx_totals.get("processed_instruments"))
        events = _daily_count(tdx_totals.get("raw_events"))
        if targets and rotation and targets == rotation:
            tdx_parts.append(f"定向抽检 {targets} 只")
        elif targets:
            tdx_parts.append(
                f"定向 {targets} 只（轮询 {rotation}）"
                if rotation
                else f"定向 {targets} 只"
            )
        if processed and processed != targets:
            tdx_parts.append(f"处理 {processed} 只")
        if events:
            tdx_parts.append(f"{events} 条事件")
        else:
            tdx_parts.append("无新事件")
        tdx_errors = _daily_count(tdx_totals.get("errors"))
        tdx_timeouts = _daily_count(tdx_totals.get("timeouts"))
        if tdx_errors or tdx_timeouts:
            tdx_parts.append(f"错误 {tdx_errors}、超时 {tdx_timeouts}")
        lines.append("通达信参考: " + _join_zh(tdx_parts))

    if canonical.get("merge"):
        merged_rows = _daily_count(
            (canonical.get("merge") or {}).get("canonical_rows")
        )
        coverage = _daily_count(canonical.get("missing_coverage_count"))
        canonical_line = f"生产复权表: 已定向更新 {merged_rows} 行"
        canonical_extra = []
        if coverage:
            canonical_extra.append(f"本轮补齐覆盖缺口 {coverage} 只")
        if isolated_blocked:
            isolated_ids = [
                str(item).strip()
                for item in (
                    canonical.get("isolated_blocked_instrument_ids") or []
                )
                if str(item).strip()
            ]
            if isolated_ids:
                preview = "、".join(isolated_ids[:5])
                if (
                    len(isolated_ids) > 5
                    or isolated_blocked > len(isolated_ids)
                ):
                    preview += " 等"
                canonical_extra.append(
                    f"隔离 {isolated_blocked} 只受阻标的未合入：{preview}"
                )
            else:
                canonical_extra.append(
                    f"隔离 {isolated_blocked} 只受阻标的未合入"
                )
        if canonical_extra:
            canonical_line += "（" + "；".join(canonical_extra) + "）"
        lines.append(canonical_line)
    elif blocker:
        cutoff_bits = [_CANONICAL_BLOCKER_ZH.get(blocker, blocker)]
        required = _daily_short_date(predecessor.get("required_through"))
        if required:
            cutoff_bits.append(f"要求到 {required}")
        seen = []
        for exchange, value in (
            predecessor.get("successful_through_by_exchange") or {}
        ).items():
            label_ex = _EXCHANGE_ZH.get(str(exchange).upper(), str(exchange))
            seen.append(f"{label_ex}已到 {_daily_short_date(value)}")
        if seen:
            cutoff_bits.append("，".join(seen))
        lines.append("生产复权表: 未更新（" + "，".join(cutoff_bits) + "）")
    else:
        lines.append("生产复权表: 未更新（本轮无沪深受影响标的）")

    affected_count = _daily_count(affected.get("count"))
    if affected_count:
        lines.append(
            "受影响标的: "
            + _join_zh([
                f"{affected_count} 只",
                f"巨潮 {_daily_count(affected.get('cninfo_count'))}",
                f"通达信 {_daily_count(affected.get('tdx_count'))}",
            ])
        )

    if not rebuild_skipped:
        tdx_pending = _daily_count(tdx_ready.get("pending_factor_events"))
        tdx_incomplete = _daily_count(tdx_ready.get("incomplete_instruments"))
        cninfo_ready = readiness.get("cninfo") or {}
        cninfo_pending = _daily_count(cninfo_ready.get("pending_factor_events"))
        cninfo_incomplete = _daily_count(cninfo_ready.get("incomplete_instruments"))
        ready_bits = []
        if cninfo_pending or cninfo_incomplete:
            ready_bits.append(
                f"巨潮 {cninfo_pending} 条待建、{cninfo_incomplete} 只不完整"
            )
        if tdx_pending or tdx_incomplete:
            ready_bits.append(
                f"通达信 {tdx_pending} 条待建、{tdx_incomplete} 只不完整"
            )
        if ready_bits:
            lines.append("因子就绪: " + "；".join(ready_bits))
        recon_bits = []
        incomplete_instruments = _daily_count(recon.get("incomplete_instruments"))
        conflicts = _daily_count(recon_totals.get("conflicts"))
        tdx_only = _daily_count(recon_totals.get("tdx_only"))
        cninfo_only = _daily_count(recon_totals.get("cninfo_only"))
        if incomplete_instruments:
            if conflicts or tdx_only or cninfo_only:
                recon_bits.append(f"对账 {incomplete_instruments} 只历史不一致")
            else:
                recon_bits.append(f"对账 {incomplete_instruments} 只不一致")
        if conflicts:
            recon_bits.append(f"冲突 {conflicts}")
        if tdx_only:
            recon_bits.append(f"仅通达信 {tdx_only}")
        if cninfo_only:
            recon_bits.append(f"仅巨潮 {cninfo_only}")
        if recon_bits:
            lines.append("跨源对账: " + "，".join(recon_bits))

    if any([
        _daily_count(anomaly.get("candidate_event_count")),
        deferred, unmatched,
        str(anomaly.get("execution_status") or "") in {"partial", "failed"},
    ]):
        lines.append(
            "异常治理: "
            + "，".join([
                f"候选 {_daily_count(anomaly.get('candidate_event_count'))}",
                f"入选 {_daily_count(anomaly.get('selected_event_count'))}",
                f"推迟 {deferred}",
                f"未匹配 {unmatched}",
            ])
        )
    llm_processed = _daily_count((anomaly_llm.get("counts") or {}).get("processed"))
    llm_promoted = _daily_count(
        (anomaly_llm.get("auto_promotion") or {}).get("promoted")
    )
    llm_errors = _daily_count((anomaly_llm.get("counts") or {}).get("errors"))
    if llm_processed or llm_promoted or manual or llm_errors:
        llm_bits = [f"处理 {llm_processed}", f"晋级 {llm_promoted}"]
        if manual:
            llm_bits.append(f"人工待审 {manual}")
        if llm_errors:
            llm_bits.append(f"错误 {llm_errors}")
        lines.append("异常语义: " + "，".join(llm_bits))

    case_count = _daily_count(triage.get("case_count"))
    if case_count:
        mode = str(triage.get("mode") or "")
        mode_zh = {
            "shadow": "观察模式",
            "active": "正式分流",
            "disabled": "未启用",
        }.get(mode, mode or "分流")
        triage_bits = [
            mode_zh,
            (
                f"{case_count} 案处理 "
                f"{_daily_count(triage.get('processed_case_count'))}"
            ),
        ]
        probable = _daily_count(routing.get("active_probable_xdxr"))
        uncertain = _daily_count(routing.get("active_uncertain"))
        pending = _daily_count(routing.get("active_pending"))
        inactive = _daily_count(routing.get("inactive_watch"))
        if probable:
            triage_bits.append(f"较可能除权 {probable}")
        if uncertain:
            triage_bits.append(f"待确认 {uncertain}")
        if pending:
            triage_bits.append(f"待决 {pending}")
        if inactive:
            triage_bits.append(f"非除权 {inactive}")
        reactivated = _daily_count(triage.get("reactivated_case_count"))
        if reactivated:
            triage_bits.append(f"复活 {reactivated}")
        triage_head = " · ".join(triage_bits[:2])
        triage_tail = "，".join(triage_bits[2:])
        lines.append(
            "公告分流: "
            + (f"{triage_head} · {triage_tail}" if triage_tail else triage_head)
        )

    retry_count = _daily_count(retry_state.get("actionable_retry_count"))
    if retry_count:
        lines.append(f"因子重试: {retry_count} 只留待下一日")

    unmatched_samples = []
    for instrument_id, items in sorted(
        (anomaly.get("deferred_special_announcements_by_instrument") or {}).items()
    ):
        for item in items or ():
            title = str(item.get("title") or "").strip()
            if title:
                unmatched_samples.append(f"{instrument_id}:{title[:80]}")
            if len(unmatched_samples) >= 5:
                break
        if len(unmatched_samples) >= 5:
            break
    if unmatched_samples:
        lines.append("待处理公告: " + "；".join(unmatched_samples))
    if _daily_count(carryover.get("evaluated")):
        lines.append(
            "公告待办重验: "
            f"评估 {_daily_count(carryover.get('evaluated'))}，"
            f"排除 {_daily_count(carryover.get('excluded'))}"
        )

    duration_bits = []
    for key, text in (
        ("candidate_discovery_seconds", "发现"),
        ("cninfo_refresh_seconds", "巨潮"),
        ("bse_official_refresh_seconds", "北交所"),
        ("tdx_refresh_seconds", "通达信"),
        ("factor_rebuild_seconds", "因子"),
        ("canonical_maintenance_seconds", "复权表"),
        ("anomaly_llm_seconds", "语义"),
    ):
        seconds = float(durations.get(key) or 0)
        if seconds:
            duration_bits.append(f"{text} {seconds:.1f}s")
    total = float(durations.get("total_seconds") or 0)
    if total:
        if total >= 60:
            duration_text = _format_seconds_for_report(total)
        elif total == int(total):
            duration_text = f"{int(total)}s"
        else:
            duration_text = f"{total:.1f}s"
        duration = f"耗时 {duration_text}"
        if duration_bits:
            duration += "（" + " · ".join(duration_bits) + "）"
        lines.append(duration)
    return "\n".join(lines)


def _format_cninfo_primary_factor_report(result: Dict[str, Any]) -> str:
    """Build a bounded report for the isolated multi-source factor workflow."""
    if result.get("operation") == "a_share_cninfo_primary_daily_maintenance":
        return _format_cninfo_primary_daily_report(result)
    status = result.get("status", "unknown")
    label = {"success": "完成", "partial": "部分完成", "dry_run": "预演完成"}.get(
        status, status
    )
    parameters = result.get("parameters") or {}
    reconciliation = result.get("reconciliation") or {}
    totals = reconciliation.get("totals") or {}
    matching_policy = reconciliation.get("matching_policy") or {}
    rounded_policy = matching_policy.get("rounded_precision_policy") or {}
    candidate = result.get("candidate") or {}
    benchmark = result.get("benchmark") or {}
    reference_sources = benchmark.get("reference_sources") or {}
    canonical_maintenance = result.get("canonical_maintenance") or {}
    lines = [
        "ℹ️ *A 股公司行动与复权因子多源基准*",
        "",
        f"结论: *{label}*",
        f"状态: `{status}`",
        "生产表影响: `"
        + (
            "promoted canonical 定向更新"
            if canonical_maintenance.get("merge")
            else "无"
        )
        + "`",
        f"范围: `{parameters.get('start_date', 'N/A')}` 至 `{parameters.get('end_date', 'N/A')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"CNInfo事件: `{(result.get('source_events') or {}).get('cninfo_rows', 0)}`",
        f"TDX事件: `{(result.get('source_events') or {}).get('tdx_rows', 0)}`",
        f"CNInfo因子: `{(result.get('cninfo_path') or {}).get('derived_events', 0)}`",
        f"TDX因子: `{(result.get('tdx_path') or {}).get('derived_events', 0)}`",
        "事件对账: `"
        + ", ".join(
            f"{key}={totals.get(key, 0)}"
            for key in (
                "exact_matches", "rounded_matches", "shifted_matches", "conflicts",
                "cninfo_only", "tdx_only",
            )
        )
        + "`",
        "舍入匹配: `"
        f"policy={rounded_policy.get('version', 'N/A')}, "
        "factor_relative_tolerance="
        f"{float(matching_policy.get('factor_relative_tolerance', 0.0)) * 100:.6f}%"
        "`",
        f"基准版本: `{benchmark.get('benchmark_series_version', 'N/A')}`",
        f"主源选择: `{benchmark.get('source_selection_status', 'deferred')}`",
        "来源覆盖: `"
        + ", ".join(
            f"{source}={details.get('available_instruments', 0)}"
            for source, details in sorted(reference_sources.items())
        )
        + "`",
    ]
    if candidate.get("candidate_built"):
        lines.extend([
            f"候选版本: `{candidate.get('staging_series_version', 'N/A')}`",
            f"候选行数: `{candidate.get('row_count', 0)}`",
            f"可晋级生产: `{candidate.get('promotion_eligible', False)}`",
        ])
    else:
        lines.append("候选构造: `未执行（需 build_canonical=true）`")
    return "\n".join(lines)


def _format_a_share_canonical_factor_selection_report(
    result: Dict[str, Any],
) -> str:
    """Build a bounded report for the manual three-source selection workflow."""
    def _source_label(value: Any) -> str:
        normalized = str(value or "")
        return normalized.replace(
            "baostock_sina_composite",
            "BaoStock_Sina composite",
        )

    status = str(result.get("status") or "unknown").lower()
    label = {
        "success": "完成",
        "partial": "部分完成",
        "dry_run": "预演完成",
        "failed": "失败",
    }.get(status, status)
    parameters = result.get("parameters") or {}
    selection = result.get("selection") or {}
    source_events = selection.get("source_events") or {}
    source_selection = selection.get("source_selection") or {}
    candidate = selection.get("candidate") or {}
    pairwise = candidate.get("pairwise_reconciliation") or {}
    lines = [
        "ℹ️ *A 股三源主复权因子候选选择*",
        "",
        f"结论: *{label}*",
        f"状态: `{status}`",
        "生产表影响: `无（仅独立观察层与 versioned staging）`",
        f"范围: `{parameters.get('start_date', 'N/A')}` 至 "
        f"`{parameters.get('end_date', 'N/A')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"定向标的: `{len(parameters.get('instrument_ids') or [])}`",
        "数据获取: `local_only`",
        "来源覆盖: `"
        f"cninfo_events={source_events.get('cninfo_rows', 0)}, "
        f"tdx_events={source_events.get('tdx_rows', 0)}, "
        "BaoStock_Sina composite events="
        f"{source_events.get('baostock_sina_factor_rows', 0)}, "
        "instruments="
        f"{source_events.get('baostock_sina_instruments', 0)}`",
        "路径选择: `"
        + ", ".join(
            f"{_source_label(source)}={count}"
            for source, count in sorted(
                (source_selection.get("selection_counts") or {}).items()
            )
        )
        + "`",
        "置信度: `"
        + ", ".join(
            f"{confidence}={count}"
            for confidence, count in sorted(
                (source_selection.get("confidence_counts") or {}).items()
            )
        )
        + "`",
        "一致模式: `"
        + ", ".join(
            f"{pattern}={count}"
            for pattern, count in sorted(
                (source_selection.get("agreement_counts") or {}).items()
            )
        )
        + "`",
        f"候选版本: `{candidate.get('staging_series_version', 'N/A')}`",
        f"候选行数: `{candidate.get('row_count', 0)}`",
        f"阻塞区间: `{candidate.get('blocked_segment_count', 0)}`",
        f"低置信区间: `{candidate.get('low_confidence_segment_count', 0)}`",
        "历史单源兜底: `"
        f"{candidate.get('historical_single_source_segment_count', 0)}`",
        f"可供独立晋级审核: `{candidate.get('promotion_eligible', False)}`",
        "自动晋级生产: `False`",
    ]
    if pairwise:
        lines.append(
            "事件对账: `"
            + "; ".join(
                (
                    f"{_source_label(name)}: "
                    f"exact={values.get('exact_matches', 0)}, "
                    f"shifted={values.get('shifted_matches', 0)}, "
                    f"conflicts={values.get('conflicts', 0)}, "
                    f"left_only={values.get('left_only', 0)}, "
                    f"right_only={values.get('right_only', 0)}"
                )
                for name, values in sorted(pairwise.items())
            )
            + "`"
        )
        factor_buckets = {
            label: sum(
                int(
                    values.get("factor_difference_buckets", {}).get(
                        label, 0
                    )
                )
                for values in pairwise.values()
            )
            for label in (
                "le_0_01_pct",
                "0_01_to_0_1_pct",
                "0_1_to_0_5_pct",
                "0_5_to_1_pct",
                "gt_1_pct",
            )
        }
        lines.append(
            "因子差异分桶: `"
            + ", ".join(
                f"{label}={count}"
                for label, count in factor_buckets.items()
            )
            + "`"
        )
    blocked_decisions = candidate.get("blocked_decisions") or []
    if blocked_decisions:
        lines.extend(["", "硬阻塞明细:", "```text"])
        for item in blocked_decisions[:20]:
            lines.append(
                f"{item.get('instrument_id', 'unknown')} "
                f"{item.get('start_date', '?')}..{item.get('end_date', '?')}: "
                f"{item.get('reason', 'blocked')}"
            )
        lines.append("```")
    override_samples = (
        candidate.get("reviewed_source_override_samples") or []
    )
    if override_samples:
        lines.extend(["", "人工全生命周期来源覆盖:", "```text"])
        for item in override_samples[:20]:
            evidence = item.get("reviewed_source_override") or {}
            lines.append(
                f"{item.get('instrument_id', 'unknown')} "
                f"{item.get('start_date', '?')}..{item.get('end_date', '?')}: "
                f"{_source_label(item.get('selected_source'))}; "
                f"{evidence.get('reason', item.get('reason', 'reviewed'))}; "
                f"catalog={evidence.get('catalog_version', 'unknown')}"
            )
        lines.append("```")
    samples = [
        item
        for item in (candidate.get("conflict_samples") or [])
        if item.get("confidence") != "blocked"
    ]
    if samples:
        lines.extend(["", "低置信与历史单源样本:", "```text"])
        for item in samples[:20]:
            lines.append(
                f"{item.get('instrument_id', 'unknown')} "
                f"{item.get('start_date', '?')}..{item.get('end_date', '?')}: "
                f"{item.get('reason', 'conflict')}"
            )
        lines.append("```")
    return "\n".join(lines)


def _format_a_share_canonical_factor_promotion_report(
    result: Dict[str, Any],
) -> str:
    """Build a bounded promotion, activation, or rollback report."""

    status = str(result.get("status") or "unknown").lower()
    label = {
        "success": "完成",
        "partial": "部分完成",
        "dry_run": "预演完成",
        "blocked": "阻塞",
        "failed": "失败",
    }.get(status, status)
    parameters = result.get("parameters") or {}
    preflight = result.get("preflight") or {}
    freshness = preflight.get("freshness") or {}
    promotion = result.get("promotion") or {}
    activation = result.get("activation") or {}
    lines = [
        "ℹ️ *A 股主复权因子发布与回滚*",
        "",
        f"结论: *{label}*",
        f"状态: `{status}`",
        f"操作: `{result.get('action', 'promote')}`",
        f"预演: `{bool(result.get('dry_run'))}`",
        f"人工确认: `{bool(result.get('confirmed'))}`",
        "staging: `"
        f"{parameters.get('staging_series_version') or 'N/A'}`",
        "稳定版本: `"
        f"{parameters.get('target_series_version') or 'N/A'}`",
        f"预检通过: `{bool(preflight.get('eligible'))}`",
        "持久化计数: `"
        f"rows={preflight.get('canonical_row_count', 0)}, "
        f"instruments={preflight.get('instrument_status_count', 0)}, "
        f"with_events={preflight.get('complete_with_events', 0)}, "
        f"no_events={preflight.get('complete_no_events', 0)}`",
    ]
    if freshness:
        lines.append(
            "最新交易日门禁: `"
            f"eligible={freshness.get('eligible', False)}, "
            f"candidate_end={freshness.get('candidate_end_date')}, "
            f"sessions={freshness.get('latest_completed_sessions')}`"
        )
    if promotion:
        lines.append(
            "原子晋级: `"
            f"rows={promotion.get('canonical_rows', 0)}, "
            f"instruments={promotion.get('instrument_statuses', 0)}`"
        )
    if activation:
        lines.append(
            "生产读取: `"
            f"dataset={activation.get('read_dataset')}, "
            "series="
            f"{activation.get('canonical_series_version') or 'N/A'}`"
        )
    errors = [
        *(preflight.get("errors") or []),
        *(result.get("errors") or []),
    ]
    if errors:
        lines.extend(["", "阻塞或错误:", "```text"])
        lines.extend(str(error) for error in errors[:20])
        lines.append("```")
    return "\n".join(lines)


def _format_a_share_canonical_storage_report(
    result: Dict[str, Any],
) -> str:
    """Build a bounded report for decision migration and retention."""

    icon, label = _format_scheduler_status(result.get("status"))
    counts = result.get("candidate_counts") or {}
    versions = result.get("versions") or []
    lines = [
        f"{icon} *A 股主复权因子存储维护*",
        "",
        f"结论: *{label}*",
        f"状态: `{result.get('status', 'unknown')}`",
        f"操作: `{result.get('maintenance_operation')}`",
        f"预演: `{bool(result.get('dry_run'))}`",
        f"人工确认: `{bool(result.get('confirmed'))}`",
        "活动版本: `"
        f"{result.get('active_series_version') or 'N/A'}`",
    ]
    if versions:
        lines.append(
            "决策迁移: `"
            f"versions={len(versions)}, "
            f"decisions={result.get('migrated_decisions', 0)}, "
            f"reports={result.get('compacted_reports', 0)}`"
        )
        lines.extend([
            "版本样本:",
            "```text",
            *[
                f"{item.get('series_version')}: "
                f"{item.get('status')} decisions="
                f"{item.get('report_decisions', 0)}"
                for item in versions[:20]
            ],
            "```",
        ])
    if counts:
        lines.append(
            "保留候选: `"
            + ", ".join(
                f"{key}={value}" for key, value in counts.items()
            )
            + "`"
        )
        candidates = result.get("candidate_versions") or []
        if candidates:
            lines.extend([
                "候选版本:",
                "```text",
                *[str(value) for value in candidates[:20]],
                "```",
            ])
    return "\n".join(lines)
