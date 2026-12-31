"""Stage orchestration helpers and HKEX gap-repair guardrails for quote jobs."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, List, Optional

from research.backtest_data.index_constituent_history_backfill import SUPPORTED_INDEXES
from scheduler.adapters.base import (
    _resolve_tasks_attr,
    get_asyncio,
    get_backtest_rollout_policy,
    get_config_manager,
    get_core_index_constituent_history_backfill,
    get_data_manager,
    get_quote_database_path,
)
from utils.a_share_historical_backfill import evaluate_calendar_coverage


def _disabled_backtest_stage(name: str) -> Dict[str, Any]:
    return {
        "stage": name,
        "status": "disabled",
        "reuse_decision": "extend_existing",
        "provider_usage": [],
        "network_requests": 0,
        "blockers": ["rollout_disabled"],
    }


async def _run_index_constituent_history_stage(
    *,
    start_date: date,
    end_date: date,
    index_instrument_ids: List[str],
    daily_request_reserve: int,
    sampling: str,
    max_queries_per_run: int,
    checkpoint_path: str,
    dry_run: bool,
    resume: bool,
) -> Dict[str, Any]:
    from data_sources.baostock_source import BaostockAccessGovernor, BaostockSource
    from data_sources.base_source import RateLimitConfig
    from utils.exceptions import DataSourceError, NetworkError

    source_config = get_config_manager().get("data_sources_config", {}).get("baostock", {})
    if not source_config.get("enabled", False):
        return {
            "stage": "index_composition",
            "status": "unavailable",
            "network_requests": 0,
            "provider_usage": [],
            "blockers": ["baostock_source_disabled"],
            "membership_readiness": "unavailable",
            "weight_readiness": "deferred",
        }
    daily_limit = int(source_config.get("daily_request_safety_limit", 40000))
    usage_state_path = source_config.get(
        "usage_state_path", "data/runtime/baostock/api_usage.json"
    )
    session_lock_path = source_config.get(
        "session_lock_path", "data/runtime/baostock/session.lock"
    )
    default_usage_path = "data/runtime/baostock/api_usage.json"
    default_lock_path = "data/runtime/baostock/session.lock"
    governor = BaostockAccessGovernor(
        daily_request_limit=daily_limit,
        state_path=usage_state_path,
        session_lock_path=session_lock_path,
        legacy_state_path=(
            "~/.cache/quote/baostock_api_usage.json"
            if BaostockAccessGovernor._resolve_path(usage_state_path)
            == BaostockAccessGovernor._resolve_path(default_usage_path)
            else None
        ),
        legacy_session_lock_path=(
            "~/.cache/quote/baostock_session.lock"
            if BaostockAccessGovernor._resolve_path(session_lock_path)
            == BaostockAccessGovernor._resolve_path(default_lock_path)
            else None
        ),
    )
    records = await get_data_manager().db_ops.get_trading_calendar_records(
        "SSE", start_date, end_date
    )
    calendar_coverage = evaluate_calendar_coverage(
        "SSE", start_date, end_date, records
    )
    if calendar_coverage.get("status") == "blocked":
        return {
            "stage": "index_composition",
            "status": "blocked",
            "network_requests": 0,
            "provider_usage": [],
            "blockers": [
                "SSE:calendar_coverage_incomplete:"
                f"{calendar_coverage.get('missing_days', 0)}"
            ],
            "calendar_coverage": calendar_coverage,
            "membership_readiness": "unavailable",
            "weight_readiness": "deferred",
        }
    trading_dates = []
    for record in records:
        if not bool(record.get("is_trading_day")):
            continue
        value = record.get("date")
        if isinstance(value, datetime):
            value = value.date()
        elif not isinstance(value, date):
            try:
                value = datetime.fromisoformat(str(value)[:10]).date()
            except (TypeError, ValueError):
                continue
        trading_dates.append(value)

    service = get_core_index_constituent_history_backfill()(
        quotes_db_path=get_quote_database_path(),
        checkpoint_path=checkpoint_path,
        quota_reader=governor.usage_snapshot,
    )
    try:
        plan = service.build_plan(
            start_date=start_date,
            end_date=end_date,
            trading_dates=trading_dates,
            indexes=index_instrument_ids,
            daily_request_reserve=daily_request_reserve,
            sampling=sampling,
            max_queries_per_run=max_queries_per_run,
        )
    except ValueError as exc:
        return {
            "stage": "index_composition",
            "status": "unavailable",
            "network_requests": 0,
            "provider_usage": [],
            "blockers": [str(exc)],
            "supported_indexes": sorted(SUPPORTED_INDEXES),
            "membership_readiness": "unavailable",
            "weight_readiness": "deferred",
        }
    dry_run_result = service.dry_run(plan)
    if dry_run:
        return dry_run_result
    non_quota_blockers = [
        item for item in (dry_run_result.get("blockers") or [])
        if item != "insufficient_baostock_quota_headroom"
    ]
    usable_requests = int(
        (dry_run_result.get("quota") or {}).get("usable", 0) or 0
    )
    if non_quota_blockers or usable_requests < 3:
        return dry_run_result

    source = None
    owns_source = False
    source_factory = getattr(get_data_manager(), "source_factory", None)
    if source_factory is not None:
        source = source_factory.get_source_instance("baostock", region="a_stock") or (await source_factory.ensure_source_ready("baostock", region="a_stock") if hasattr(source_factory, "ensure_source_ready") else None)
    if source is None:
        rate_limit = RateLimitConfig(
            max_requests_per_minute=int(source_config.get("max_requests_per_minute", 300)),
            max_requests_per_hour=int(source_config.get("max_requests_per_hour", 5000)),
            max_requests_per_day=int(source_config.get("max_requests_per_day", 40000)),
            retry_times=int(source_config.get("retry_times", 5)),
            retry_interval=float(source_config.get("retry_interval", 5.0)),
            min_interval_seconds=float(source_config.get("min_interval_seconds", 0.2)),
        )
        source = BaostockSource(
            "baostock_index_history",
            rate_limit,
            connection_timeout_seconds=float(source_config.get("connection_timeout", 30.0)),
            login_timeout_seconds=float(source_config.get("login_timeout", 30.0)),
            daily_request_safety_limit=daily_limit,
            usage_state_path=source_config.get(
                "usage_state_path", "data/runtime/baostock/api_usage.json"
            ),
            session_lock_path=source_config.get(
                "session_lock_path", "data/runtime/baostock/session.lock"
            ),
        )
        owns_source = True
    if not hasattr(source, "get_historical_index_constituents"):
        return {
            "stage": "index_composition",
            "status": "unavailable",
            "network_requests": 0,
            "provider_usage": [],
            "blockers": ["configured_baostock_history_source_unavailable"],
            "membership_readiness": "unavailable",
            "weight_readiness": "deferred",
        }
    quota_before = governor.usage_snapshot()
    try:
        await source.initialize()
        service.fetcher = source.get_historical_index_constituents
        stage_result = await service.run(plan, resume=resume)
    except (DataSourceError, NetworkError) as exc:
        stage_result = {
            "stage": "index_composition",
            "status": "blocked",
            "network_requests": 0,
            "provider_usage": [],
            "blockers": [f"baostock_source_unavailable:{exc}"],
            "membership_readiness": "unavailable",
            "weight_readiness": "deferred",
            "retryable": True,
        }
    finally:
        if owns_source:
            await source.close()
            source._bs_executor.shutdown(wait=False)
    quota_after = governor.usage_snapshot()
    stage_result["quota_before"] = quota_before
    stage_result["quota_after"] = quota_after
    stage_result["calendar_coverage"] = calendar_coverage
    stage_result["quota_request_delta"] = max(
        int(quota_after.get("count", 0)) - int(quota_before.get("count", 0)), 0
    )
    stage_result.setdefault("totals", {})["quota_request_delta"] = stage_result[
        "quota_request_delta"
    ]
    return stage_result


async def _run_backtest_stage(
    name: str,
    function: Any,
    *args: Any,
    **kwargs: Any,
) -> Dict[str, Any]:
    policy = get_backtest_rollout_policy().load().stage(name)
    if not policy.enabled:
        return _disabled_backtest_stage(name)
    last_error: Optional[Exception] = None
    timed_out = False
    for attempt in range(1, policy.retry_count + 2):
        try:
            result = await get_asyncio().wait_for(
                get_asyncio().to_thread(function, *args, **kwargs),
                timeout=policy.timeout_seconds,
            )
            result.setdefault("controls", {})
            result["controls"].update(
                {
                    "attempt": attempt,
                    "timeout_seconds": policy.timeout_seconds,
                    "retry_count": policy.retry_count,
                    "continue_on_error": policy.continue_on_error,
                    "freshness_hours": policy.freshness_hours,
                    "max_rows": policy.max_rows,
                }
            )
            return result
        except get_asyncio().TimeoutError as exc:
            last_error = exc
            timed_out = True
            break
        except Exception as exc:
            last_error = exc
            if attempt <= policy.retry_count:
                continue
    blocker = (
        "stage_timeout_in_flight_not_retried"
        if timed_out
        else str(last_error or "stage_failed")
    )
    failure = {
        "stage": name,
        "status": "failed",
        "reuse_decision": "extend_existing",
        "provider_usage": [],
        "network_requests": 0,
        "blockers": [blocker],
        "controls": {
            "attempt": attempt,
            "timeout_seconds": policy.timeout_seconds,
            "retry_count": policy.retry_count,
            "continue_on_error": policy.continue_on_error,
            "freshness_hours": policy.freshness_hours,
            "max_rows": policy.max_rows,
        },
    }
    if not policy.continue_on_error:
        raise RuntimeError(f"backtest stage {name} failed: {blocker}")
    return failure


def _apply_hkex_gap_guard(
    gaps: List[Any],
    max_segments_per_instrument: Optional[int],
    max_missing_days_per_instrument: Optional[int],
) -> tuple[List[Any], List[Dict[str, Any]], int]:
    """为 HKEX 自动修复添加保护，避免单个标的海量缺口拖垮整个任务。"""
    if not gaps:
        return gaps, [], 0

    grouped: Dict[str, List[Any]] = {}
    for gap in gaps:
        grouped.setdefault(gap.instrument_id, []).append(gap)

    filtered: List[Any] = []
    skipped_details: List[Dict[str, Any]] = []
    skipped_count = 0

    for instrument_id, instrument_gaps in grouped.items():
        first_gap = instrument_gaps[0]
        if first_gap.exchange != 'HKEX':
            filtered.extend(instrument_gaps)
            continue

        segments = len(instrument_gaps)
        missing_days = sum(gap.gap_days for gap in instrument_gaps)

        skip_reasons = []
        if max_segments_per_instrument and segments > max_segments_per_instrument:
            skip_reasons.append(f"segments>{max_segments_per_instrument}")
        if max_missing_days_per_instrument and missing_days > max_missing_days_per_instrument:
            skip_reasons.append(f"missing_days>{max_missing_days_per_instrument}")

        if skip_reasons:
            skipped_count += segments
            skipped_details.append({
                'instrument_id': instrument_id,
                'symbol': first_gap.symbol,
                'exchange': first_gap.exchange,
                'gap_segments': segments,
                'missing_days': missing_days,
                'reason': ','.join(skip_reasons),
            })
            continue

        filtered.extend(instrument_gaps)

    return filtered, skipped_details, skipped_count


async def get_run_backtest_stage(*args: Any, **kwargs: Any) -> Dict[str, Any]:
    helper = _resolve_tasks_attr("_run_backtest_stage", _run_backtest_stage)
    return await helper(*args, **kwargs)


async def get_run_index_constituent_history_stage(
    *args: Any, **kwargs: Any
) -> Dict[str, Any]:
    helper = _resolve_tasks_attr(
        "_run_index_constituent_history_stage",
        _run_index_constituent_history_stage,
    )
    return await helper(*args, **kwargs)
