"""Pure corporate-action validation, CNInfo resolution, and factor report formatters."""

from __future__ import annotations

from typing import Any, Dict, List

from scheduler.report_formatters_market import _format_scheduler_status


def _format_a_share_corporate_action_validation_report(
    result: Dict[str, Any],
) -> str:
    """Build a bounded report for layered corporate-action validation."""
    icon, label = _format_scheduler_status(result.get('status'))
    parameters = result.get('parameters') or {}
    universe = result.get('universe') or {}
    coverage = result.get('source_coverage') or {}
    event_totals = (result.get('event_validation') or {}).get('totals') or {}
    official_totals = (result.get('official_validation') or {}).get('totals') or {}
    cumulative_totals = (result.get('cumulative_validation') or {}).get('totals') or {}
    lines = [
        f"{icon} *A 股公司行动多源验证*",
        "",
        f"结论: *{label}*",
        f"状态: `{result.get('status', 'unknown')}`",
        f"只读: `{result.get('read_only', True)}`",
        f"范围: `{parameters.get('start_date', 'N/A')}` 至 "
        f"`{parameters.get('end_date', 'N/A')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"股票: `{universe.get('instrument_count', 0)}`",
        "",
        "事件字段:",
        "`"
        + ", ".join(
            f"{key}={event_totals.get(key, 0)}"
            for key in (
                'tdx_comparable_events', 'eastmoney_implemented_events',
                'exact_event_field_matches', 'shifted_event_field_matches',
                'event_field_conflicts', 'tdx_event_only',
                'eastmoney_event_only', 'unsupported_rights_only_tdx_events',
            )
        )
        + "`",
        "",
        "累计因子:",
        "`"
        + ", ".join(
            f"{key}={cumulative_totals.get(key, 0)}"
            for key in (
                'instrument_source_paths_compared', 'latest_acceptable',
                'latest_warning', 'latest_conflict',
                'historical_conflict_anchors', 'reference_paths_unavailable',
                'latest_error_p95_pct',
                'latest_error_max_pct',
            )
        )
        + "`",
        "",
        "官方公告证据:",
        "`"
        + ", ".join(
            f"{key}={official_totals.get(key, 0)}"
            for key in (
                'events_checked', 'official_announcement_evidence_found',
                'official_announcement_evidence_not_found',
            )
        )
        + "`",
        "",
        "源覆盖:",
        f"`periods_requested={len(coverage.get('periods_requested') or [])}, "
        f"periods_succeeded={coverage.get('periods_succeeded', 0)}, "
        f"failed_periods={len(coverage.get('failed_periods') or [])}`",
    ]
    reasons = [str(item) for item in (result.get('reasons') or [])[:10]]
    if reasons:
        lines.extend(["", "待跟踪:", *[f"- `{item}`" for item in reasons]])
    samples = []
    for key in ('field_conflict_samples', 'tdx_only_samples', 'eastmoney_only_samples'):
        samples.extend((result.get('event_validation') or {}).get(key) or [])
    samples.extend(
        (result.get('cumulative_validation') or {}).get('anchor_conflict_samples') or []
    )
    samples.extend(
        (result.get('cumulative_validation') or {}).get('unavailable_samples') or []
    )
    if samples:
        lines.extend(["", "样本:"])
        for item in samples[:10]:
            event_date = (
                item.get('tdx_ex_date')
                or item.get('ex_date')
                or item.get('anchor_date')
            )
            lines.append(
                f"`{item.get('instrument_id', 'unknown')} {event_date}: "
                f"{item.get('reason') or item.get('classification') or 'conflict'}`"
            )
    return "\n".join(lines)


def _format_a_share_cninfo_corporate_action_report(
    result: Dict[str, Any],
) -> str:
    """Build a concise report for official CNInfo corporate-action backfill."""
    normalized_status = str(result.get("status") or "unknown").lower()
    if normalized_status == "dry_run":
        icon, label = "ℹ️", "预演完成"
    else:
        icon, label = _format_scheduler_status(normalized_status)
    parameters = result.get("parameters") or {}
    universe = result.get("universe") or {}
    counters = result.get("counters") or {}
    lines = [
        f"{icon} *A 股巨潮官方公司行动回补*",
        "",
        f"结论: *{label}*",
        f"状态: `{result.get('status')}`",
        f"dry_run: `{result.get('dry_run')}`",
        f"checkpoint: `{result.get('checkpoint_id')}`",
        f"范围: `{parameters.get('start_date')}` 至 `{parameters.get('end_date')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"scopes: `{','.join(parameters.get('scopes') or [])}`",
        "",
        "规划:",
        "`"
        f"instrument_count={universe.get('instrument_count', 0)}, "
        f"completed_count={universe.get('completed_count', 0)}, "
        f"pending_count={universe.get('pending_count', 0)}"
        "`",
    ]
    if normalized_status == "dry_run":
        lines.extend([
            "外部请求: `0`",
            "数据库写入: `0`",
            "生产因子影响: `无`",
        ])
        return "\n".join(lines)
    lines.extend([
        "",
        "处理:",
        "`"
        + ", ".join(
            f"{key}={counters.get(key, 0)}"
            for key in (
                "requested_instruments",
                "requested_endpoints",
                "observations_inserted",
                "observations_changed",
                "observations_unchanged",
                "observations_reactivated",
                "observations_retired",
            )
        )
        + "`",
        "覆盖:",
        "`"
        + ", ".join(
            f"{key}={counters.get(key, 0)}"
            for key in (
                "complete_with_events",
                "complete_no_events",
                "partial_missing_fields",
                "indeterminate",
                "missing_ex_date_events",
                "ignored_placeholders",
            )
        )
        + "`",
        f"需公告补证: `{result.get('announcement_recovery_required', 0)}`",
        f"生产因子影响: `{'无' if result.get('production_isolation', True) else '有'}`",
    ])
    error_lines = [
        f"{item.get('instrument_id')} {item.get('source_profile')}: "
        f"{item.get('reason')}"
        for item in (result.get("errors") or [])[:10]
        if isinstance(item, dict)
    ]
    if error_lines:
        lines.extend(["", "异常样本:", "```text", *error_lines, "```"])
    return "\n".join(lines)


def _format_canonical_corporate_action_history_report(
    result: Dict[str, Any],
) -> str:
    """Keep the Telegram summary bounded while the full result stays authoritative."""
    blocker_reasons = result.get("blocker_reasons") or {}
    blocker_summary = ", ".join(
        f"{name}={count}"
        for name, count in sorted(
            blocker_reasons.items(), key=lambda item: (-int(item[1]), str(item[0]))
        )[:8]
    ) or "none"
    return "\n".join(
        [
            "*Canonical corporate-action history projection*",
            f"status: `{result.get('status')}`; dry_run: `{result.get('dry_run')}`",
            f"selected/considered: `{result.get('selected', 0)}/{result.get('considered', 0)}`",
            f"ready/blocked: `{result.get('ready', 0)}/{result.get('blocked', 0)}`",
            f"inserted/unchanged/would_change: `{result.get('inserted', 0)}/{result.get('unchanged', 0)}/{result.get('would_change', 0)}`",
            f"batches: `{result.get('completed_batches', 0)}/{result.get('total_batches', 0)}`; failed: `{len(result.get('failed_batches') or [])}`",
            f"blocker reasons: `{blocker_summary}`",
            f"checkpoint: `{result.get('checkpoint_id')}`",
            f"database/watermark: `{result.get('database_id')}` / `{result.get('watermark')}`",
            "provider/network requests: `0`",
        ]
    )


def _format_cninfo_special_action_discovery_report(
    result: Dict[str, Any],
) -> str:
    """Build a bounded report for candidate-only effective-date discovery."""
    status = str(result.get("status") or "unknown").lower()
    if status == "dry_run":
        icon, label = "ℹ️", "预演完成"
    else:
        icon, label = _format_scheduler_status(status)
    parameters = result.get("parameters") or {}
    targets = result.get("targets") or {}
    evidence = result.get("evidence") or {}
    title_classification = result.get("title_classification") or {}
    governance = result.get("announcement_governance") or {}
    lines = [
        f"{icon} *A 股巨潮特殊公司行动公告发现*",
        "",
        f"结论: *{label}*",
        f"状态: `{result.get('status')}`",
        f"dry_run: `{result.get('dry_run')}`",
        f"范围: `{parameters.get('start_date')}` 至 `{parameters.get('end_date')}`",
        f"扫描市场: `{','.join(parameters.get('scanned_exchanges') or [])}`",
        f"排除市场: `{','.join(parameters.get('excluded_exchanges') or [])}`",
        "",
        "目标:",
        "`"
        f"loaded={targets.get('candidate_rows_loaded', 0)}, "
        f"searchable={targets.get('searchable_events', 0)}, "
        f"batch={targets.get('batch_events', 0)}, "
        f"offset={targets.get('target_offset', 0)}, "
        f"with_candidates={targets.get('events_with_candidates', 0)}, "
        f"without_candidates={targets.get('events_without_candidates', 0)}, "
        f"unbounded_skipped={targets.get('skipped_without_bounded_anchor', 0)}"
        "`",
        "标题语义分类: `"
        f"enabled={title_classification.get('enabled', False)}, "
        f"status={title_classification.get('status')}, "
        f"titles={title_classification.get('input_title_count', 0)}, "
        f"requests={title_classification.get('request_count', 0)}, "
        f"concurrency={title_classification.get('peak_concurrency', 0)}/"
        f"{title_classification.get('max_concurrency', 0)}, "
        f"event_errors={title_classification.get('event_errors', 0)}`",
        "标题失败批次拆分重试: "
        f"requests={title_classification.get('isolated_retry_request_count', 0)}, "
        f"events={title_classification.get('isolated_retry_event_count', 0)}",
        "公告证据: `"
        f"candidate={evidence.get('candidate_count', 0)}, "
        f"rejected={evidence.get('rejected_count', 0)}`",
        "公告治理: `"
        f"run_id={governance.get('ingestion_run_id')}, "
        f"scans={governance.get('scan_states_persisted', 0)}, "
        f"audits={governance.get('audits_persisted', 0)}, "
        f"errors={governance.get('errors', 0)}`",
        f"下一批 offset: `{targets.get('next_target_offset')}`",
        "已确认有效日期: `0（本任务不从标题推断日期）`",
        f"生产因子影响: `{'无' if result.get('production_isolation', True) else '有'}`",
    ]
    errors = result.get("errors") or []
    if errors:
        lines.append(f"异常明细: `{len(errors)} 条，另行分消息发送`")
    return "\n".join(lines)


def _format_cninfo_problem_detail_messages(
    result: Dict[str, Any],
    *,
    title: str,
    items_per_message: int = 12,
) -> List[str]:
    """Build bounded Telegram messages only for actionable task problems."""
    problem_lines: List[str] = []
    seen = set()

    def add_problem(stage: str, item: Any) -> None:
        if isinstance(item, dict):
            instrument_id = str(item.get("instrument_id") or "-")
            event_key = str(item.get("source_event_key") or "-")[:12]
            code = str(item.get("code") or "")
            error = str(
                item.get("error") or item.get("reason") or "unknown_error"
            )
        else:
            instrument_id = "-"
            event_key = "-"
            code = ""
            error = str(item)
        identity = (stage, instrument_id, event_key, code, error)
        if identity in seen:
            return
        seen.add(identity)
        prefix = f"{stage} {instrument_id} {event_key}"
        if code:
            prefix += f" {code}"
        problem_lines.append(f"{prefix}: {error}"[:260])

    for item in result.get("errors") or []:
        add_problem("task", item)
    for stage_name, stage_result in (result.get("stages") or {}).items():
        if not isinstance(stage_result, dict):
            continue
        for item in stage_result.get("errors") or []:
            add_problem(str(stage_name), item)
        for sample in stage_result.get("target_samples") or []:
            if not isinstance(sample, dict):
                continue
            if sample.get("title_classification_status") == "failed":
                add_problem(
                    str(stage_name),
                    {
                        **sample,
                        "error": "title_classification_failed",
                    },
                )
            for error in sample.get("errors") or []:
                add_problem(
                    str(stage_name),
                    {**sample, "error": error},
                )
    for sample in result.get("target_samples") or []:
        if not isinstance(sample, dict):
            continue
        if sample.get("title_classification_status") == "failed":
            add_problem(
                "discovery",
                {**sample, "error": "title_classification_failed"},
            )
        for error in sample.get("errors") or []:
            add_problem("discovery", {**sample, "error": error})

    chunk_size = max(1, int(items_per_message))
    chunks = [
        problem_lines[offset: offset + chunk_size]
        for offset in range(0, len(problem_lines), chunk_size)
    ]
    return [
        "\n".join([
            f"*{title} ({index}/{len(chunks)})*",
            "```text",
            *chunk,
            "```",
        ])
        for index, chunk in enumerate(chunks, start=1)
    ]


def _format_llm_rpm(pipeline: Dict[str, Any]) -> str:
    configured = pipeline.get("llm_requests_per_minute")
    effective = pipeline.get("effective_llm_requests_per_minute")
    if effective is not None:
        if effective == 0:
            return "unlimited"
        if configured in (None, 0, "0"):
            return f"{effective} (inherited)"
        return str(effective)
    if configured in (None, 0, "0"):
        return "inherit(provider)"
    return str(configured)


def _format_cninfo_corporate_action_llm_report(result: Dict[str, Any]) -> str:
    """Build a bounded governed-resolution report for公告正文解析."""
    counts = result.get("counts") or {}
    targets = result.get("targets") or {}
    review_workload = result.get("review_workload") or {}
    tiers = review_workload.get("tiers") or {}
    signatures = review_workload.get("gate_signatures") or {}
    reason_codes = review_workload.get("reason_codes") or {}
    metrics = result.get("llm_metrics") or {}
    auto_promotion = result.get("auto_promotion") or {}
    pipeline = (result.get("parameters") or {}).get("pipeline") or {}
    latency = metrics.get("latency_ms") or {}
    top_signatures = sorted(
        signatures.items(), key=lambda item: (-int(item[1]), str(item[0]))
    )[:5]
    top_reason_codes = sorted(
        reason_codes.items(), key=lambda item: (-int(item[1]), str(item[0]))
    )[:8]
    lines = [
        "ℹ️ *A 股巨潮公司行动公告正文解析*",
        "",
        f"结论: *{'部分完成' if result.get('status') == 'partial' else '预演完成' if result.get('dry_run') else '完成'}*",
        f"状态: `{result.get('status')}`",
        f"dry_run: `{result.get('dry_run')}`",
        "pipeline: `"
        f"mode={pipeline.get('mode', 'serial')}, "
        f"llm={pipeline.get('llm_concurrency', 0)}, "
        f"llm_rpm={_format_llm_rpm(pipeline)}, "
        f"download={pipeline.get('download_concurrency', 0)}, "
        f"parse={pipeline.get('document_parse_concurrency', 0)}, "
        f"writer={pipeline.get('writer_concurrency', 0)}`",
        f"候选事件: `{targets.get('candidate_events', 0)}`，本批: `{targets.get('batch_events', 0)}`",
        f"处理/分析: `{counts.get('processed', 0)}/{counts.get('analyzed', 0)}`",
        f"通过证据门禁: `{counts.get('validated_candidates', 0)}`",
        "自动晋级: `"
        f"enabled={auto_promotion.get('enabled', False)}, "
        f"eligible={auto_promotion.get('eligible', 0)}, "
        f"promoted={auto_promotion.get('promoted', 0)}, "
        f"dry_run_eligible={auto_promotion.get('dry_run_eligible', 0)}, "
        f"skipped={auto_promotion.get('skipped', 0)}, "
        f"failed={auto_promotion.get('failed', 0)}`",
        f"机器返工: `{tiers.get('machine_rework', 0)}`",
        f"快速审核: `{tiers.get('quick_review', 0)}`，深度审核: `{tiers.get('deep_review', 0)}`",
        f"剩余人工审核: `{review_workload.get('remaining_manual_review', 0)}`",
        f"旧口径 manual_required: `{counts.get('manual_required', 0)}`",
        "审核原因码: `"
        + ", ".join(f"{name}={count}" for name, count in top_reason_codes)
        + "`",
        f"Token: `input={metrics.get('input_tokens', 0)}, output={metrics.get('output_tokens', 0)}, total={metrics.get('total_tokens', 0)}`",
        f"输出预算超限: `{metrics.get('provider_output_budget_overruns', 0)}`",
        f"延迟 ms: `p50={latency.get('p50')}, p95={latency.get('p95')}, max={latency.get('max')}`",
        f"LLM 未启用: `{counts.get('llm_disabled', 0)}`",
        f"文档失败: `{counts.get('document_failures', 0)}`，分析失败: `{counts.get('errors', 0)}`",
        f"下一批 offset: `{targets.get('next_target_offset')}`",
        "",
        "说明: 高置信结果可写入受治理的 resolved 层；原始 CNInfo 记录和生产复权因子保持隔离。",
    ]
    reason_counts = auto_promotion.get("reason_counts") or {}
    top_auto_reasons = sorted(
        reason_counts.items(), key=lambda item: (-int(item[1]), str(item[0]))
    )[:5]
    if top_auto_reasons:
        lines.extend([
            "",
            "自动晋级结果:",
            "```text",
            *(f"{reason}: {count}" for reason, count in top_auto_reasons),
            "```",
        ])
    if top_signatures:
        lines.extend([
            "",
            "主要 gate 签名:",
            "```text",
            *(f"{signature}: {count}" for signature, count in top_signatures),
            "```",
        ])
    errors = result.get("errors") or []
    if errors:
        lines.extend(["", "异常样本:", "```text"])
        lines.extend(
            f"{item.get('source_event_key', 'unknown')}: "
            f"{item.get('code', 'unknown')} attempts={item.get('attempt_count')} "
            f"{item.get('error', '')}"
            for item in errors[:10] if isinstance(item, dict)
        )
        lines.append("```")
    return "\n".join(lines)


def _format_cninfo_resolution_governance_report(result: Dict[str, Any]) -> str:
    """Build a bounded full-market unresolved-event governance report."""
    inventory = result.get("inventory") or {}
    targets = result.get("targets") or {}
    parameters = result.get("parameters") or {}
    pipeline = parameters.get("pipeline") or {}
    stages = result.get("stages") or {}
    discovery = stages.get("discovery") or {}
    asymmetric_review = stages.get("asymmetric_review") or {}
    tdx_asymmetric_review = stages.get("tdx_asymmetric_review") or {}
    title_classification = discovery.get("title_classification") or {}
    state_counts = inventory.get("state_counts") or {}
    next_actions = inventory.get("next_action_counts") or {}
    lines = [
        "ℹ️ *A 股 CNInfo 公司行动日期闭环治理*",
        "",
        f"结论: *{'预演完成' if result.get('dry_run') else '部分完成' if result.get('status') == 'partial' else '完成'}*",
        f"状态: `{result.get('status')}`",
        f"dry_run: `{result.get('dry_run')}`",
        f"范围: `{parameters.get('start_date')}` 至 `{parameters.get('end_date')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"scopes: `{','.join(parameters.get('scopes') or [])}`",
        "pipeline: `"
        f"mode={pipeline.get('mode', 'serial')}, "
        f"llm={pipeline.get('llm_concurrency', 0)}, "
        f"llm_rpm={_format_llm_rpm(pipeline)}, "
        f"parse={pipeline.get('document_parse_concurrency', 0)}, "
        f"writer={pipeline.get('writer_concurrency', 0)}`",
        "库存: `"
        f"total={inventory.get('total_events', 0)}, "
        f"actionable={inventory.get('actionable_events', 0)}, "
        f"terminal={inventory.get('terminal_events', 0)}, "
        f"factor_blocking={inventory.get('factor_blocking_events', 0)}, "
        f"source_unsupported={inventory.get('source_unsupported_events', 0)}`",
        "本批: `"
        f"eligible={targets.get('eligible_events', 0)}, "
        f"processable={targets.get('processable_events', 0)}, "
        f"batch={targets.get('batch_events', 0)}, "
        f"has_more={targets.get('has_more', False)}, "
        f"next_offset={targets.get('next_target_offset')}`",
        f"状态写入: `{result.get('state_write') or {}}`",
        f"阶段异常: `{','.join(result.get('stage_failures') or []) or '无'}`",
        "标题语义分类: `"
        f"enabled={parameters.get('classify_titles_with_llm', False)}, "
        f"status={title_classification.get('status', '未运行')}, "
        f"titles={title_classification.get('input_title_count', 0)}, "
        f"requests={title_classification.get('request_count', 0)}, "
        f"concurrency={title_classification.get('peak_concurrency', 0)}/"
        f"{title_classification.get('max_concurrency', 0)}, "
        f"event_errors={title_classification.get('event_errors', 0)}`",
        "标题失败批次拆分重试: "
        f"requests={title_classification.get('isolated_retry_request_count', 0)}, "
        f"events={title_classification.get('isolated_retry_event_count', 0)}",
        "说明: 原始 CNInfo 事件不修改；北交所不进入 CNInfo 公告解析。",
    ]
    if asymmetric_review:
        lines.extend([
            "非对称旁路: `"
            f"scanned={asymmetric_review.get('scanned', 0)}, "
            f"eligible={asymmetric_review.get('eligible', 0)}, "
            f"promoted={asymmetric_review.get('promoted', 0)}, "
            f"updated={asymmetric_review.get('updated', 0)}, "
            f"unchanged={asymmetric_review.get('unchanged', 0)}, "
            f"skipped={asymmetric_review.get('skipped', 0)}, "
            f"blocked={asymmetric_review.get('blocked', 0)}, "
            f"failed={asymmetric_review.get('failed', 0)}`",
            "非对称隔离: `"
            f"network_access={asymmetric_review.get('network_access')}, "
            f"llm_invocations={asymmetric_review.get('llm_invocations', 0)}`",
            "非对称分页: `"
            f"batch={targets.get('asymmetric_batch_events', 0)}, "
            f"has_more={targets.get('asymmetric_has_more', False)}, "
            "next_offset="
            f"{targets.get('asymmetric_next_target_offset')}`",
        ])
        blocked_reasons = (
            asymmetric_review.get("blocked_reason_counts") or {}
        )
        if blocked_reasons:
            lines.extend([
                "非对称阻塞原因:",
                "```text",
                *(
                    f"{key}: {value}"
                    for key, value in sorted(blocked_reasons.items())
                ),
                "```",
            ])
    if tdx_asymmetric_review:
        lines.extend([
            "TDX非对称对账: `"
            f"scanned={tdx_asymmetric_review.get('scanned', 0)}, "
            f"special={tdx_asymmetric_review.get('special_events', 0)}, "
            f"matched={tdx_asymmetric_review.get('eligible', 0)}, "
            f"promoted={tdx_asymmetric_review.get('promoted', 0)}, "
            f"skipped={tdx_asymmetric_review.get('skipped', 0)}, "
            f"blocked={tdx_asymmetric_review.get('blocked', 0)}, "
            f"failed={tdx_asymmetric_review.get('failed', 0)}`",
            "TDX非对称隔离: `"
            f"network_access={tdx_asymmetric_review.get('network_access')}, "
            f"llm_invocations={tdx_asymmetric_review.get('llm_invocations', 0)}`",
        ])
        mismatch_reasons = (
            tdx_asymmetric_review.get("mismatch_reason_counts") or {}
        )
        if mismatch_reasons:
            lines.extend([
                "TDX非对称不一致原因:",
                "```text",
                *(
                    f"{key}: {value}"
                    for key, value in sorted(mismatch_reasons.items())
                ),
                "```",
            ])
    if state_counts:
        lines.extend([
            "",
            "状态分布:",
            "```text",
            *(f"{key}: {value}" for key, value in sorted(state_counts.items())),
            "```",
        ])
    if next_actions:
        lines.extend([
            "下一步分布:",
            "```text",
            *(f"{key}: {value}" for key, value in sorted(next_actions.items())),
            "```",
        ])
    problem_count = len(_format_cninfo_problem_detail_messages(
        result,
        title="CNInfo 公司行动异常明细",
        items_per_message=1,
    ))
    if problem_count:
        lines.append(f"异常明细: `{problem_count} 条，另行分消息发送`")
    return "\n".join(lines)


def _format_cninfo_resolution_reset_report(result: Dict[str, Any]) -> str:
    """Build a compact report for the destructive-development reset task."""
    parameters = result.get("parameters") or {}
    events = result.get("events") or {}
    deleted = result.get("deleted") or {}
    return "\n".join([
        "ℹ️ *A 股 CNInfo 公司行动治理数据重置*",
        "",
        f"结论: *{'预演完成' if result.get('dry_run') else '完成' if result.get('status') == 'success' else '部分完成'}*",
        f"状态: `{result.get('status')}`",
        f"dry_run: `{result.get('dry_run')}`",
        f"confirm_reset: `{result.get('confirmed')}`",
        f"include_unanchored: `{parameters.get('include_unanchored', False)}`",
        f"范围: `{parameters.get('start_date')}` 至 `{parameters.get('end_date')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        "事件: `"
        f"selected={events.get('selected', 0)}, "
        f"protected_resolved={events.get('protected_resolved', 0)}, "
        f"reset={events.get('reset', 0)}`",
        f"派生数据: `{deleted}`",
        "说明: 原始 CNInfo 事件、TDX 数据及已 resolved 事件血缘不修改。",
    ])


def _format_a_share_factor_rebuild_report(result: Dict[str, Any]) -> str:
    """Build a bounded adjustment-factor governance report."""
    icon, label = _format_scheduler_status(result.get("status"))
    is_dry_run = bool(result.get("dry_run"))
    if result.get("status") == "dry_run":
        icon, label = "ℹ️", "预演完成"
    parameters = result.get("parameters") or {}
    universe = result.get("universe") or {}
    observations = result.get("observations") or {}
    canonical = result.get("canonical") or {}
    reconciliation = canonical.get("event_reconciliation") or {}
    tdx_price = canonical.get("tdx_adjusted_price_comparison") or {}
    legacy_price = canonical.get("legacy_adjusted_price_comparison") or {}
    gates = canonical.get("quality_gates") or {}
    lines = [
        f"{icon} *A 股复权因子重建与治理*",
        "",
        f"结论: *{label}*",
        f"状态: `{result.get('status', 'unknown')}`",
        f"dry_run: `{result.get('dry_run', True)}`",
        f"checkpoint: `{result.get('checkpoint_id', 'N/A')}`",
        f"范围: `{parameters.get('start_date', 'N/A')}` 至 `{parameters.get('end_date', 'N/A')}`",
        f"市场: `{','.join(parameters.get('exchanges') or [])}`",
        f"来源: `{parameters.get('source', 'akshare')}`",
        f"staging版本: `{result.get('staging_series_version', 'N/A')}`",
        f"生产版本: `{result.get('target_series_version', 'N/A')}`",
        "",
        "规划:",
        "`"
        + ", ".join(
            f"{key}={universe.get(key, 0)}"
            for key in (
                "instrument_count", "completed_count", "pending_count",
            )
        )
        + "`",
    ]
    if is_dry_run:
        lines.extend([
            "已有证据: `"
            f"rows={observations.get('existing_rows', 0)}, "
            f"instruments={observations.get('existing_instruments', 0)}`",
            "外部请求: `0`",
            "数据库写入: `0`",
        ])
    else:
        lines.extend([
            "处理: `"
            + ", ".join(
                f"{key}={observations.get(key, 0)}"
                for key in (
                    "requested_instruments", "completed_instruments",
                    "empty_instruments", "observation_inserted",
                    "observation_changed", "errors",
                )
            )
            + "`",
            "",
            "标准序列: `"
            + ", ".join(
                f"{key}={canonical.get(key, 0)}"
                for key in (
                    "row_count", "built_instruments", "coverage_ratio",
                    "conflict_count", "conflict_ratio", "saved_rows",
                )
            )
            + "`",
            "事件核对: `"
            + ", ".join(
                f"{key}={reconciliation.get(key, 0)}"
                for key in (
                    "exact_matches", "shifted_matches", "factor_conflicts",
                    "candidate_only", "tdx_only",
                )
            )
            + "`",
            "路径误差: `"
            f"tdx_max={tdx_price.get('max_adjusted_price_error_pct')}, "
            f"legacy_max={legacy_price.get('max_adjusted_price_error_pct')}`",
            "质量门禁: `"
            + ", ".join(f"{key}={value}" for key, value in gates.items())
            + "`",
            f"可切换生产: `{canonical.get('promotion_eligible', False)}`",
            f"已晋级生产: `{canonical.get('promoted', False)}`",
        ])
    samples = canonical.get("samples") or []
    if samples:
        lines.extend([
            "",
            "异常样本:",
            "```text",
            *[
                f"{item.get('instrument_id')} "
                f"{item.get('ex_date') or item.get('date') or item.get('candidate_ex_date')}: "
                f"{item.get('reason') or 'adjusted_price_path_difference'}"
                for item in samples[:10]
            ],
            "```",
        ])
    return "\n".join(lines)
