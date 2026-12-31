"""Domain adapter mixin for HKEX, A-share stock, and index master governance."""

from __future__ import annotations

from datetime import date, datetime
from typing import List, Optional

from instrument_master_governance import MasterGovernanceRequirement
from scheduler.adapters.base import (
    _domain_task_target,
    get_backtest_data_maintenance,
    get_backtest_rollout_policy,
    get_config_manager,
    get_quote_database_path,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import (
    _disabled_backtest_stage,
    get_run_backtest_stage,
)
from scheduler.job_config import JobConfig


class MasterTasksAdapterMixin:
    """Thin scheduler adapter methods for instrument master governance jobs."""


    async def hkex_instrument_master_sync(
        self,
        mode: str = "audit_only",
        timeout_sec: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """手工触发 HKEX 主数据同步/审计任务。"""
        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting HKEX instrument master sync: mode=%s timeout=%s",
                mode,
                timeout_sec,
            )
            normalized_mode = str(mode or "audit_only").strip().lower()
            if normalized_mode not in {"audit_only", "safe_write", "lifecycle_write"}:
                raise ValueError(f"unsupported HKEX instrument master sync mode: {normalized_mode}")
            result = await _domain_task_target("instrument_master_service", "run_master_governance")([
                MasterGovernanceRequirement(
                    scope="hkex_instrument",
                    exchanges=["HKEX"],
                    instrument_types=["stock"],
                    mode=normalized_mode,
                    job_name="hkex_instrument_master_sync",
                    job_type="manual",
                    timeout_sec=timeout_sec,
                )
            ])
            hkex = (result.get("exchanges") or {}).get("HKEX", {})
            summary = result.get("summary") or {}
            source_usage = hkex.get("source_usage") or {}
            source_usage_text = ", ".join(
                f"{key}={value}" for key, value in source_usage.items()
            ) or "无"
            samples = hkex.get("review_required_samples") or []
            sample_lines = []
            for item in samples[:5]:
                local = item.get("local") or {}
                sample_lines.append(
                    f"- {item.get('instrument_id')}: {local.get('name', '')} "
                    f"({item.get('reason')})"
                )
            sample_text = "\n".join(sample_lines) if sample_lines else "无"

            content = (
                "*HKEX 主数据同步*\n\n"
                f"状态: `{result.get('status')}`\n"
                f"mode: `{result.get('mode')}`\n"
                f"active_count: `{summary.get('active_count', 0)}`\n"
                f"待复核: `{summary.get('review_required', 0)}`\n"
                f"safe_write候选: `{hkex.get('safe_write_preview_count', 0)}`\n"
                f"可复活候选: `{hkex.get('allowed_reactivation_count', 0)}`\n"
                f"可停牌候选: `{hkex.get('allowed_suspension_count', 0)}`\n"
                f"官方停牌证据: `{hkex.get('official_suspension_count', 0)}`\n"
                f"source_usage: `{source_usage_text}`\n"
                f"warnings: `{len(result.get('warnings') or [])}`，"
                f"errors: `{len(result.get('errors') or [])}`\n\n"
                "待复核样本:\n"
                f"{sample_text}"
            )
            await self._send_task_report(
                report_data={
                    "name": "HKEX 主数据同步",
                    "status": result.get("status"),
                    "content": content,
                    "result": result,
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                },
                report_type="maintenance_report",
                task_name="hkex_instrument_master_sync",
                job_config=job_config,
            )
            return result.get("status") in {"success", "warning"}
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] HKEX instrument master sync failed: {e}")
            if self.telegram_enabled:
                try:
                    await self.bot.send_task_notification(
                        f"HKEX 主数据同步失败: {e}",
                        "hkex_instrument_master_sync",
                        "error",
                    )
                except Exception as notify_error:
                    get_scheduler_logger().error(
                        f"[Scheduler] Failed to send HKEX master sync failure notification: {notify_error}"
            )
            return False


    async def a_share_stock_master_sync(
        self,
        exchanges: Optional[List[str]] = None,
        timeout_sec: Optional[int] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """手工触发 A 股股票主数据同步，不请求日更行情。"""
        if exchanges is None:
            exchanges = ["SSE", "SZSE", "BSE"]

        normalized_exchanges = [
            str(exchange).strip().upper()
            for exchange in exchanges
            if str(exchange).strip()
        ]
        if not normalized_exchanges:
            raise ValueError("A-share stock master sync requires at least one exchange")
        unsupported = sorted(set(normalized_exchanges) - {"SSE", "SZSE", "BSE"})
        if unsupported:
            raise ValueError(f"unsupported A-share stock master exchanges: {unsupported}")

        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting A-share stock master sync: exchanges=%s timeout=%s",
                normalized_exchanges,
                timeout_sec,
            )
            result = await _domain_task_target("instrument_master_service", "run_master_governance")([
                MasterGovernanceRequirement(
                    scope="a_share_stock",
                    exchanges=normalized_exchanges,
                    instrument_types=["stock"],
                    mode="force_refresh",
                    job_name="a_share_stock_master_sync",
                    job_type="manual",
                    timeout_sec=timeout_sec,
                )
            ])
            stage_policy = get_backtest_rollout_policy().load().stage("security_state_forward")
            maintenance = get_backtest_data_maintenance()(get_quote_database_path())
            result.setdefault("backtest_stages", {})[
                "security_state_forward"
            ] = await get_run_backtest_stage(
                "security_state_forward",
                maintenance.sync_security_state_from_instruments,
                exchanges=normalized_exchanges,
                max_rows=stage_policy.max_rows,
            )
            result["backtest_stages"][
                "security_state_announcements"
            ] = await get_run_backtest_stage(
                "security_state_forward",
                maintenance.sync_security_events_from_announcements,
                get_config_manager().get_research_config().storage.db_path,
                max_rows=stage_policy.max_rows,
            )
            summary = result.get("summary") or {}
            source_authority = summary.get("source_authority") or {}
            source_authority_text = ", ".join(
                f"{key}={value}" for key, value in source_authority.items()
            ) or "无"

            exchange_lines = []
            exchange_results = result.get("exchanges") or {}
            for exchange in normalized_exchanges:
                item = exchange_results.get(exchange) or {}
                after = item.get("after") if isinstance(item.get("after"), dict) else {}
                source_usage = item.get("source_usage") or {}
                source_usage_text = ", ".join(
                    f"{key}={value}" for key, value in source_usage.items()
                ) or "无"
                exchange_lines.append(
                    f"- {exchange}: {item.get('status', 'unknown')} "
                    f"active={after.get('active_count', 0)} "
                    f"+{item.get('added_count', 0)}/-{item.get('deactivated_count', 0)} "
                    f"authority={item.get('source_authority') or 'unknown'} "
                    f"sources={source_usage_text}"
                )
            exchange_text = "\n".join(exchange_lines) if exchange_lines else "无"

            content = (
                "*A 股股票主数据同步*\n\n"
                f"状态: `{result.get('status')}`\n"
                f"市场: `{','.join(normalized_exchanges)}`\n"
                "mode: `force_refresh`\n"
                f"新增: `{summary.get('added_instruments', 0)}`\n"
                f"停用: `{summary.get('deactivated_instruments', 0)}`\n"
                f"活跃合计: `{summary.get('active_count', 0)}`\n"
                f"source_authority: `{source_authority_text}`\n"
                f"warnings: `{len(result.get('warnings') or [])}`，"
                f"errors: `{len(result.get('errors') or [])}`\n\n"
                "市场明细:\n"
                f"{exchange_text}"
            )
            await self._send_task_report(
                report_data={
                    "name": "A 股股票主数据同步",
                    "status": result.get("status"),
                    "content": content,
                    "result": result,
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                },
                report_type="maintenance_report",
                task_name="a_share_stock_master_sync",
                job_config=job_config,
            )
            return result.get("status") in {"success", "warning", "fresh"}
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] A-share stock master sync failed: {e}")
            if self.telegram_enabled:
                try:
                    await self.bot.send_task_notification(
                        f"A 股股票主数据同步失败: {e}",
                        "a_share_stock_master_sync",
                        "error",
                    )
                except Exception as notify_error:
                    get_scheduler_logger().error(
                        "[Scheduler] Failed to send A-share stock master sync failure notification: %s",
                        notify_error,
                    )
            return False


    async def index_master_governance_sync(
        self,
        exchanges: Optional[List[str]] = None,
        timeout_sec: Optional[int] = None,
        target_date: Optional[date] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """手工触发 A 股指数主数据治理，不请求日更行情。"""
        if exchanges is None:
            exchanges = ["SSE", "SZSE"]
        if target_date is None:
            target_date = date.today()

        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting A-share index master governance sync: exchanges=%s target_date=%s timeout=%s",
                exchanges,
                target_date,
                timeout_sec,
            )
            result = await _domain_task_target("instrument_master_service", "run_master_governance")([
                MasterGovernanceRequirement(
                    scope="a_share_index",
                    exchanges=exchanges,
                    instrument_types=["index"],
                    mode="force_refresh",
                    target_date=target_date,
                    job_name="index_master_governance_sync",
                    job_type="manual",
                    timeout_sec=timeout_sec,
                )
            ])
            stage_policy = get_backtest_rollout_policy().load().stage(
                "index_composition_forward"
            )
            parent_snapshots = list(
                result.get("index_composition_snapshots") or []
            )
            if parent_snapshots:
                index_stage = await get_run_backtest_stage(
                    "index_composition_forward",
                    get_backtest_data_maintenance()(get_quote_database_path()).ingest_index_snapshots,
                    parent_snapshots,
                    max_rows=stage_policy.max_rows,
                )
            elif stage_policy.enabled:
                index_stage = {
                    **_disabled_backtest_stage("index_composition_forward"),
                    "status": "unavailable",
                    "blockers": ["parent_output_has_no_composition_snapshots"],
                }
            else:
                index_stage = _disabled_backtest_stage(
                    "index_composition_forward"
                )
            result.setdefault("backtest_stages", {})[
                "index_composition_forward"
            ] = index_stage
            summary = result.get("summary") or {}
            samples = summary.get("samples") or []
            sample_lines = []
            for item in samples[:5]:
                sample_lines.append(
                    f"- {item.get('instrument_id')}: "
                    f"{item.get('state')} {item.get('confidence', '')}".strip()
                )
            sample_text = "\n".join(sample_lines) if sample_lines else "无"

            content = (
                "*A 股指数主数据治理*\n\n"
                f"状态: `{result.get('status')}`\n"
                f"市场: `{','.join(exchanges)}`\n"
                f"target_date: `{target_date.isoformat()}`\n"
                f"主数据写入: `{summary.get('master_rows_saved', 0)}`\n"
                f"证据写入: `{summary.get('evidence_rows_saved', 0)}`\n"
                f"活跃指数: `{summary.get('active_count', 0)}`\n"
                f"停编跳过: `{summary.get('lifecycle_skip_count', 0)}`\n"
                f"直接: `{summary.get('direct_terminated_count', 0)}`，"
                f"推断: `{summary.get('inferred_terminated_count', 0)}`，"
                f"invalid-quote: `{summary.get('invalid_quote_code_deactivated_count', 0)}`，"
                f"stale: `{summary.get('stale_no_quote_count', 0)}`\n"
                f"warnings: `{len(result.get('warnings') or [])}`，"
                f"errors: `{len(result.get('errors') or [])}`\n\n"
                "样例:\n"
                f"{sample_text}"
            )
            await self._send_task_report(
                report_data={
                    "name": "A 股指数主数据治理",
                    "status": result.get("status"),
                    "content": content,
                    "result": result,
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                },
                report_type="maintenance_report",
                task_name="index_master_governance_sync",
                job_config=job_config,
            )
            return result.get("status") in {"success", "warning", "fresh"}
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] A-share index master governance sync failed: {e}")
            if self.telegram_enabled:
                try:
                    await self.bot.send_task_notification(
                        f"A 股指数主数据治理失败: {e}",
                        "index_master_governance_sync",
                        "error",
                    )
                except Exception as notify_error:
                    get_scheduler_logger().error(
                        "[Scheduler] Failed to send index governance failure notification: %s",
                        notify_error,
                    )
            return False
