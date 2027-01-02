"""Domain adapter mixin for quote daily updates, backfill, and gap repair."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Union

from scheduler.adapters.base import (
    _ca_task_target,
    _domain_task_target,
    get_asyncio,
    get_backtest_data_maintenance,
    get_backtest_rollout_policy,
    get_cache_manager,
    get_config_manager,
    get_data_manager,
    get_date_utils,
    get_quote_database_path,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import get_run_backtest_stage
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import (
    _attach_instrument_master_governance_report,
    _format_repair_universe_summary,
)
from utils import worker_context
from utils.date_utils import get_shanghai_time


class QuoteTasksAdapterMixin:
    """Thin scheduler adapter methods for quote updates and maintenance."""


    async def hk_daily_data_update(self,
                                   exchanges: Optional[List[str]] = None,
                                   wait_for_market_close: bool = False,
                                   enable_trading_day_check: bool = True,
                                   per_instrument_timeout_sec: Optional[int] = None,
                                   progress_log_every: int = 200,
                                   progress_log_interval_sec: int = 300,
                                   job_config: Optional[JobConfig] = None) -> bool:
        """港股每日数据更新任务（委托至 daily_data_update）"""
        if exchanges is None:
            exchanges = ['HKEX']
        await worker_context.yield_checkpoint(phase="hk_daily_data_update_start", exchanges=len(exchanges))
        return await self.daily_data_update(
            exchanges=exchanges,
            wait_for_market_close=wait_for_market_close,
            enable_trading_day_check=enable_trading_day_check,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            progress_log_every=progress_log_every,
            progress_log_interval_sec=progress_log_interval_sec,
            master_governance_job_name='hk_daily_data_update',
            job_config=job_config
        )


    async def us_daily_data_update(self,
                                   exchanges: Optional[List[str]] = None,
                                   wait_for_market_close: bool = False,
                                   enable_trading_day_check: bool = True,
                                   per_instrument_timeout_sec: Optional[int] = None,
                                   progress_log_every: int = 500,
                                   progress_log_interval_sec: int = 300,
                                   job_config: Optional[JobConfig] = None) -> bool:
        """美股每日数据更新任务（委托至 daily_data_update）"""
        if exchanges is None:
            exchanges = ['NASDAQ', 'NYSE']
        return await self.daily_data_update(
            exchanges=exchanges,
            wait_for_market_close=wait_for_market_close,
            enable_trading_day_check=enable_trading_day_check,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            progress_log_every=progress_log_every,
            progress_log_interval_sec=progress_log_interval_sec,
            job_config=job_config
        )


    async def daily_data_update(self,
                            exchanges: Optional[List[str]] = None,
                            wait_for_market_close: bool = True,
                            market_close_delay_minutes: int = 15,
                            enable_trading_day_check: bool = True,
                            per_instrument_timeout_sec: Optional[int] = None,
                            progress_log_every: int = 200,
                            progress_log_interval_sec: int = 300,
                            instrument_types: Optional[List[str]] = None,
                            target_date: Optional[date] = None,
                            run_factor_audit: bool = True,
                            sync_derived_price_limits: bool = False,
                            master_governance_job_name: str = 'daily_data_update',
                            job_config: Optional[JobConfig] = None) -> bool:
        """每日数据更新任务

        Args:
            target_date: 指定补数据的目标日期，为 None 时默认 date.today()
        """
        self._active_tasks.add('daily_data_update')
        try:
            # 使用配置参数或默认值
            if exchanges is None:
                exchanges = self.config.get_nested(
                    'data_config.market_presets.a_shares',
                    default=['SSE', 'SZSE', 'BSE']
                )

            today = target_date if target_date else date.today()
            is_backfill = target_date is not None and target_date != date.today()

            if is_backfill:
                get_scheduler_logger().info(f"[Scheduler] Starting BACKFILL data update for {today}...")
                # 补数据模式：跳过等待收盘和交易日检查
                wait_for_market_close = False
                enable_trading_day_check = False
            else:
                get_scheduler_logger().info("[Scheduler] Starting daily data update task...")

            trading_calendar_updates = {}

            # 步骤1: 更新每个交易所的交易日历
            get_scheduler_logger().info("[Scheduler] Step 1: Updating trading calendars...")
            for ex_idx, exchange in enumerate(exchanges):
                await worker_context.yield_checkpoint(
                    phase="daily_calendar_update", completed=ex_idx, total=len(exchanges)
                )
                try:
                    # 更新近14天（覆盖新股/短缺口补抓及跨长假回看）和未来一周的交易日历
                    start_date = today - timedelta(days=14)
                    end_date = today + timedelta(days=7)

                    get_scheduler_logger().info(f"[Scheduler] Updating trading calendar for {exchange} ({start_date} to {end_date})")
                    updated_count = await get_data_manager()._update_trading_calendar(exchange, start_date, end_date)
                    trading_calendar_updates[exchange] = updated_count
                    get_scheduler_logger().info(f"[Scheduler] Updated {updated_count} trading days for {exchange}")

                except Exception as e:
                    get_scheduler_logger().error(f"[Scheduler] Failed to update trading calendar for {exchange}: {e}")
                    trading_calendar_updates[exchange] = 0

            # 步骤2: 交易日检查
            from utils.calendar_port import ExchangeCalendarRowPortAdapter
            from utils.equity_trading_calendar import (
                is_equity_calendar_exchange,
                resolve_calendar_statuses_from_rows,
            )

            trading_exchanges = []
            calendar_closed_exchanges = []
            calendar_unknown_exchanges = []
            calendar_blockers = []
            half_day_exchanges = []
            if enable_trading_day_check:
                get_scheduler_logger().info("[Scheduler] Step 2: Checking trading days...")

                for exchange in exchanges:
                    ex_upper = str(exchange or '').strip().upper()
                    if is_equity_calendar_exchange(ex_upper):
                        try:
                            statuses = None
                            from data_manager import DataManager as _DMClass
                            use_dm_resolver = _DMClass._has_configured_calendar_callable(
                                get_data_manager(), 'resolve_equity_calendar_statuses'
                            )
                            if use_dm_resolver:
                                statuses = await get_data_manager().resolve_equity_calendar_statuses(
                                    ex_upper, [today]
                                )
                            else:
                                if _DMClass._has_configured_calendar_callable(
                                    get_data_manager().db_ops,
                                    'get_trading_calendar_records_strict',
                                ):
                                    calendar_rows = await get_data_manager().db_ops.get_trading_calendar_records_strict(
                                        ex_upper, today, today
                                    )
                                else:
                                    calendar_rows = await get_data_manager().db_ops.get_trading_calendar_records(
                                        ex_upper, today, today
                                    )
                                statuses = resolve_calendar_statuses_from_rows(
                                    ex_upper, [today], calendar_rows
                                )
                            cal_status = statuses.get(today) if isinstance(statuses, dict) else None
                            if cal_status is None:
                                cal_status = resolve_calendar_statuses_from_rows(
                                    ex_upper, [today], []
                                )[today]
                        except Exception as e:
                            get_scheduler_logger().warning(
                                f"[Scheduler] Failed to check trading day for {ex_upper}: {e}"
                            )
                            cal_status = resolve_calendar_statuses_from_rows(
                                ex_upper, [today], [], read_error=e
                            )[today]

                        if cal_status.is_open:
                            trading_exchanges.append(exchange)
                            if cal_status.is_half_day:
                                half_day_exchanges.append(exchange)
                                get_scheduler_logger().info(
                                    f"[Scheduler] {ex_upper} is trading today (half_day, source={cal_status.source}; EOD timing unchanged)"
                                )
                            else:
                                get_scheduler_logger().info(
                                    f"[Scheduler] {ex_upper} is trading today (source={cal_status.source})"
                                )
                        elif cal_status.is_closed:
                            calendar_closed_exchanges.append(exchange)
                            get_scheduler_logger().info(
                                f"[Scheduler] {ex_upper} is verified closed today (source={cal_status.source})"
                            )
                        else:
                            calendar_unknown_exchanges.append(exchange)
                            calendar_blockers.append(cal_status.to_blocker_dict())
                            get_scheduler_logger().error(
                                "[Scheduler] Calendar unknown for %s on %s: reason=%s source=%s",
                                ex_upper,
                                today.isoformat(),
                                cal_status.reason,
                                cal_status.source,
                            )
                        continue

                    try:
                        calendar_rows = await get_data_manager().db_ops.get_trading_calendar_records(
                            exchange, today, today
                        )
                        cal_status = ExchangeCalendarRowPortAdapter(
                            rows=calendar_rows
                        ).get_day_status(ex_upper, today)
                    except Exception as e:
                        get_scheduler_logger().warning(
                            f"[Scheduler] Failed to check trading day for {ex_upper}: {e}"
                        )
                        cal_status = ExchangeCalendarRowPortAdapter(
                            read_error=e
                        ).get_day_status(ex_upper, today)

                    if cal_status.is_open:
                        trading_exchanges.append(exchange)
                        get_scheduler_logger().info(
                            f"[Scheduler] {exchange} is trading today (source={cal_status.source})"
                        )
                    elif cal_status.is_closed:
                        calendar_closed_exchanges.append(exchange)
                        get_scheduler_logger().info(
                            f"[Scheduler] {exchange} is not trading today (source={cal_status.source})"
                        )
                    else:
                        calendar_unknown_exchanges.append(exchange)
                        calendar_blockers.append(cal_status.to_blocker_dict())
                        get_scheduler_logger().error(
                            "[Scheduler] Calendar unknown for %s on %s: reason=%s source=%s",
                            ex_upper,
                            today.isoformat(),
                            cal_status.reason,
                            cal_status.source,
                        )

                if not trading_exchanges and calendar_unknown_exchanges:
                    report_data = {
                        'name': '每日数据更新报告',
                        'status': 'warning',
                        'calendar_unknown': calendar_unknown_exchanges,
                        'calendar_blockers': calendar_blockers,
                        'calendar_closed': calendar_closed_exchanges,
                        'date': today.strftime('%Y-%m-%d'),
                        'trading_calendar_updates': trading_calendar_updates,
                    }
                    await self._send_task_report(report_data, 'daily_update_report', '每日数据更新', job_config)
                    return False
                if not trading_exchanges:
                    # 非交易日，使用报告系统发送通知
                    report_data = {
                        'name': '每日数据更新报告',
                        'status': 'info',
                        'non_trading_day': True,
                        'calendar_closed': calendar_closed_exchanges,
                        'date': today.strftime('%Y-%m-%d'),
                        'trading_calendar_updates': trading_calendar_updates
                    }
                    await self._send_task_report(report_data, 'daily_update_report', '每日数据更新', job_config)
                    get_scheduler_logger().info("[Scheduler] Non-trading day, task finished.")
                    return False

            else:
                trading_exchanges = exchanges

            # 步骤3: 等待市场收盘
            if wait_for_market_close:
                get_scheduler_logger().info("[Scheduler] Step 3: Waiting for market close...")
                await self._wait_for_markets_close(trading_exchanges, market_close_delay_minutes)

            # 步骤4: 执行数据更新
            get_scheduler_logger().info("[Scheduler] Step 4: Executing data update...")
            await worker_context.yield_checkpoint(
                phase="daily_quote_update_start", completed=0, total=len(trading_exchanges)
            )
            update_results = await get_data_manager().update_daily_data(
                exchanges=trading_exchanges,
                target_date=today,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
                progress_log_every=progress_log_every,
                progress_log_interval_sec=progress_log_interval_sec,
                instrument_types=instrument_types,
                run_factor_audit=run_factor_audit,
                master_governance_job_name=master_governance_job_name,
            )
            stage_policy = get_backtest_rollout_policy().load().stage(
                "daily_price_limits"
            )
            update_results.setdefault("backtest_stages", {})[
                "daily_price_limits"
            ] = await get_run_backtest_stage(
                "daily_price_limits",
                get_backtest_data_maintenance()(get_quote_database_path()).sync_source_reported_price_limits,
                start_date=today.isoformat(),
                end_date=today.isoformat(),
                dry_run=False,
                max_rows=stage_policy.max_rows,
            )
            if sync_derived_price_limits:
                await worker_context.yield_checkpoint(
                    phase="derived_price_limits_sync_start", completed=0, total=1
                )
                try:
                    from research.backtest_data.regime_backfill import (
                        sync_derived_price_limit_revisions,
                    )

                    update_results["derived_price_limits_sync"] = await get_asyncio().to_thread(
                        sync_derived_price_limit_revisions,
                        get_quote_database_path(),
                        start_date=today.isoformat(),
                        end_date=today.isoformat(),
                        exchanges=tuple(trading_exchanges or exchanges),
                    )
                except Exception as lim_exc:
                    get_scheduler_logger().warning(
                        "[Scheduler] Non-fatal derived price-limit sync failed: %s",
                        lim_exc,
                    )
                    update_results["derived_price_limits_sync"] = {
                        "status": "failed",
                        "error": str(lim_exc),
                    }
                await worker_context.yield_checkpoint(
                    phase="derived_price_limits_sync_done", completed=1, total=1
                )
            await worker_context.yield_checkpoint(
                phase="daily_quote_update_done",
                completed=len(trading_exchanges),
                total=len(trading_exchanges),
            )

            # 步骤5: 发送报告
            # 合并数据更新阶段产出的日历阻断与休市结果（确保关闭预检时同样生效）
            for ex_item in update_results.get('calendar_unknown_exchanges') or []:
                if ex_item not in calendar_unknown_exchanges:
                    calendar_unknown_exchanges.append(ex_item)
            for ex_item in update_results.get('calendar_closed_exchanges') or []:
                if ex_item not in calendar_closed_exchanges:
                    calendar_closed_exchanges.append(ex_item)
            existing_blocker_keys = {
                (b.get('exchange'), b.get('date'), b.get('reason'))
                for b in calendar_blockers
                if isinstance(b, dict)
            }
            for blocker in update_results.get('calendar_blockers') or []:
                if not isinstance(blocker, dict):
                    continue
                b_key = (blocker.get('exchange'), blocker.get('date'), blocker.get('reason'))
                if b_key not in existing_blocker_keys:
                    calendar_blockers.append(blocker)
                    existing_blocker_keys.add(b_key)

            # 判断更新状态
            success_count = update_results.get('success_count', 0)
            failure_count = update_results.get('failure_count', 0)
            total_quotes_added = update_results.get('total_quotes_added', 0)
            exchange_stats = update_results.get('exchange_stats') or {}
            for ex_name, stats in exchange_stats.items():
                if (
                    isinstance(stats, dict)
                    and stats.get('calendar_session_type') == 'half_day'
                    and ex_name not in half_day_exchanges
                ):
                    half_day_exchanges.append(ex_name)

            all_closed_after_update = (
                failure_count == 0
                and success_count == 0
                and not calendar_unknown_exchanges
                and bool(calendar_closed_exchanges)
                and set(calendar_closed_exchanges) >= set(trading_exchanges)
            )
            if all_closed_after_update:
                report_data = {
                    'name': '每日数据更新报告',
                    'status': 'info',
                    'non_trading_day': True,
                    'calendar_closed': calendar_closed_exchanges,
                    'date': today.strftime('%Y-%m-%d'),
                    'trading_calendar_updates': trading_calendar_updates,
                }
                await self._send_task_report(
                    report_data=report_data,
                    report_type='daily_update_report',
                    task_name='每日数据更新',
                    job_config=job_config
                )
                get_scheduler_logger().info("[Scheduler] All target exchanges verified closed, task finished.")
                return False

            total_instruments = sum(
                int(stats.get('total_instruments', stats.get('total_count', 0)) or 0)
                for stats in exchange_stats.values()
                if isinstance(stats, dict) and 'error' not in stats
            )
            no_op = (
                failure_count == 0
                and success_count == 0
                and total_quotes_added == 0
                and total_instruments > 0
                and not calendar_unknown_exchanges
            )
            if no_op:
                update_results['no_op'] = True
                update_results['no_op_reason'] = 'target_date_already_covered'
                update_results['summary_note'] = '目标日期已覆盖，无新增行情'
                update_results['success_rate'] = 100.0
            is_successful = (
                failure_count == 0
                and not calendar_unknown_exchanges
                and (success_count > 0 or no_op)
            )

            report_data = {
                'name': '每日数据更新报告',
                'status': 'success' if is_successful else 'warning',  # 明确的成功/失败状态
                'date': today.strftime('%Y-%m-%d'),
                'trading_exchanges': trading_exchanges,
                'update_results': update_results,
                'trading_calendar_updates': trading_calendar_updates,
                'calendar_unknown': calendar_unknown_exchanges,
                'calendar_blockers': calendar_blockers,
                'calendar_closed': calendar_closed_exchanges,
                'half_day_exchanges': half_day_exchanges,
                'start_time': datetime.now().strftime('%H:%M:%S')
            }

            await self._send_task_report(
                report_data=report_data,
                report_type='daily_update_report',
                task_name='每日数据更新',
                job_config=job_config
            )

            get_scheduler_logger().info(
                "[Scheduler] Daily data update completed with status=%s",
                "success" if is_successful else "warning",
            )
            return is_successful

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Daily data update failed: {e}")
            # 统一使用报告系统发送失败通知
            failure_report_data = {
                'name': '每日数据更新报告',
                'status': 'error',
                'error_message': str(e)
            }
            await self._send_task_report(
                report_data=failure_report_data,
                report_type='daily_update_report',
                task_name='每日数据更新',
                job_config=job_config
            )
            return False
        finally:
            self._active_tasks.discard('daily_data_update')


    async def daily_data_backfill_range(
        self,
        start_date: date,
        end_date: date,
        exchanges: Optional[List[str]] = None,
        per_instrument_timeout_sec: Optional[int] = None,
        progress_log_every: int = 200,
        progress_log_interval_sec: int = 300,
        instrument_types: Optional[List[str]] = None,
        run_factor_audit: bool = False,
        repair_universe_mode: str = 'historical_backfill',
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """区间补充日线数据，避免按交易日重复执行完整日更。"""
        self._active_tasks.add('daily_data_backfill_range')
        try:
            if exchanges is None:
                exchanges = self.config.get_nested(
                    'data_config.market_presets.a_shares',
                    default=['SSE', 'SZSE', 'BSE']
                )

            get_scheduler_logger().info(
                "[Scheduler] Starting RANGE BACKFILL data update for %s~%s exchanges=%s",
                start_date, end_date, exchanges
            )

            trading_calendar_updates = {}
            get_scheduler_logger().info("[Scheduler] Range backfill: updating trading calendars once...")
            for exchange in exchanges:
                try:
                    updated_count = await get_data_manager()._update_trading_calendar(
                        exchange,
                        start_date,
                        end_date + timedelta(days=7),
                    )
                    trading_calendar_updates[exchange] = updated_count
                    get_scheduler_logger().info(
                        "[Scheduler] Range backfill updated %d trading days for %s",
                        updated_count,
                        exchange,
                    )
                except Exception as e:
                    get_scheduler_logger().error(
                        "[Scheduler] Range backfill failed to update calendar for %s: %s",
                        exchange,
                        e,
                    )
                    trading_calendar_updates[exchange] = 0

            update_results = await get_data_manager().update_daily_data_range(
                exchanges=exchanges,
                start_date=start_date,
                end_date=end_date,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
                progress_log_every=progress_log_every,
                progress_log_interval_sec=progress_log_interval_sec,
                instrument_types=instrument_types,
                run_factor_audit=run_factor_audit,
                repair_universe_mode=repair_universe_mode,
                override_lifecycle_filter=override_lifecycle_filter,
                repair_universe_limit=repair_universe_limit,
                force_current_master_refresh=force_current_master_refresh,
                current_master_refresh_scopes=current_master_refresh_scopes,
            )
            update_results['trading_calendar_updates'] = trading_calendar_updates
            get_scheduler_logger().info("[Scheduler] Range backfill completed successfully")
            return update_results

        except Exception as e:
            get_scheduler_logger().error("[Scheduler] Range backfill failed: %s", e)
            return {
                'operation': 'range_backfill',
                'start_date': start_date.isoformat(),
                'end_date': end_date.isoformat(),
                'success_count': 0,
                'failure_count': 1,
                'total_quotes_added': 0,
                'exchange_stats': {},
                'error': str(e),
            }
        finally:
            self._active_tasks.discard('daily_data_backfill_range')


    async def delisted_a_share_quote_backfill(
        self,
        exchanges: Optional[List[str]] = None,
        delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None,
        delisted_start_date: Optional[Union[str, date, datetime]] = None,
        delisted_end_date: Optional[Union[str, date, datetime]] = None,
        instrument_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        dry_run: bool = True,
        per_instrument_timeout_sec: Optional[int] = None,
        fail_fast: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Operator-triggered historical quote backfill for delisted A-share stocks."""
        self._active_tasks.add('delisted_a_share_quote_backfill')
        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting delisted A-share quote backfill dry_run=%s exchanges=%s years=%s-%s limit=%s",
                dry_run,
                exchanges,
                delisted_year_start,
                delisted_year_end,
                limit,
            )
            result = await _domain_task_target("delisted_quote_backfill_service", "run_delisted_a_share_quote_backfill")(
                exchanges=exchanges,
                delisted_year_start=delisted_year_start,
                delisted_year_end=delisted_year_end,
                delisted_start_date=delisted_start_date,
                delisted_end_date=delisted_end_date,
                instrument_ids=instrument_ids,
                limit=limit,
                dry_run=dry_run,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
                fail_fast=fail_fast,
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data=result,
                    report_type='maintenance_report',
                    task_name='退市A股历史行情回补',
                    job_config=job_config,
                )
            return result
        except Exception as e:
            get_scheduler_logger().error("[Scheduler] Delisted A-share quote backfill failed: %s", e)
            failure = {
                'operation': 'delisted_a_share_quote_backfill',
                'status': 'error',
                'error_message': str(e),
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data=failure,
                    report_type='maintenance_report',
                    task_name='退市A股历史行情回补',
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard('delisted_a_share_quote_backfill')


    async def weekly_data_maintenance(self,
                                  backup_database: bool = True,
                                  cleanup_old_logs: bool = True,
                                  log_retention_days: int = 30,
                                  optimize_database: bool = True,
                                  validate_data_integrity: bool = True,
                                  cleanup_ghost_stocks: bool = False,
                                  ghost_stock_grace_days: int = 14,
                                  zombie_stock_grace_days: int = 30,
                                  sync_adjustment_factors: bool = True,
                                  factor_sync_exchanges: Optional[List[str]] = None,
                                  factor_sync_days_back: int = 7,
                                  sync_security_state_intervals: bool = False,
                                  sync_csindex_constituents: bool = False,
                                  job_config: Optional[JobConfig] = None) -> bool:
        """每周数据维护任务"""
        try:
            get_scheduler_logger().info("[Scheduler] Starting weekly data maintenance...")

            # 清理过期缓存
            await worker_context.yield_checkpoint(phase="weekly_cache_cleanup", completed=0, total=5)
            await get_cache_manager().quote_cache.clear_expired_data()
            await get_cache_manager().general_cache._cleanup_expired()

            # 数据库统计
            stats = await get_data_manager().db_ops.get_database_statistics()
            get_scheduler_logger().info(f"[Scheduler] Database stats: {stats}")

            if backup_database:
                get_scheduler_logger().info(
                    "[Scheduler] Weekly maintenance no longer performs database backup; "
                    "production backups are handled only by database_backup."
                )

            # 清理旧日志
            await worker_context.yield_checkpoint(phase="weekly_log_cleanup", completed=1, total=5)
            if cleanup_old_logs:
                await self._cleanup_old_logs(log_retention_days)

            if cleanup_ghost_stocks:
                get_scheduler_logger().warning(
                    "[Scheduler] Ghost/zombie instruments cleanup is deprecated and skipped. "
                    "Lifecycle changes must be handled by exchange-specific master governance."
                )

            # 周度复权因子同步（兜底校验，防止每日精准筛选遗漏）
            await worker_context.yield_checkpoint(phase="weekly_factor_sync", completed=2, total=5)
            factor_sync_status = '成功'
            factor_sync_result = {}
            if sync_adjustment_factors:
                try:
                    factor_sync_result = await _ca_task_target("adjustment_factor_service", "sync_all_adjustment_factors")(
                        exchanges=factor_sync_exchanges,
                        days_back=factor_sync_days_back,
                    )
                    get_scheduler_logger().info(f"[Scheduler] Weekly factor sync result: {factor_sync_result}")
                except Exception as e:
                    factor_sync_status = f'失败: {e}'
                    get_scheduler_logger().error(f"[Scheduler] Weekly factor sync failed: {e}")
            else:
                factor_sync_status = '跳过'
                get_scheduler_logger().info("[Scheduler] Weekly factor sync skipped by config")

            security_state_status = '跳过'
            if sync_security_state_intervals:
                await worker_context.yield_checkpoint(
                    phase="weekly_security_state_intervals_start", completed=0, total=1
                )
                try:
                    from research.backtest_data.regime_backfill import (
                        sync_security_state_intervals as _sync_intervals,
                    )

                    interval_res = await get_asyncio().to_thread(
                        _sync_intervals,
                        get_quote_database_path(),
                        research_db_path=get_config_manager().get_database_path('research'),
                    )
                    security_state_status = (
                        f"{interval_res.get('status', 'success')} "
                        f"(events={interval_res.get('events_inserted', 0)}, "
                        f"intervals={interval_res.get('intervals_inserted', 0)})"
                    )
                except Exception as sec_exc:
                    security_state_status = f"失败: {sec_exc}"
                    get_scheduler_logger().warning(
                        "[Scheduler] Non-fatal security state interval sync failed: %s",
                        sec_exc,
                    )
                await worker_context.yield_checkpoint(
                    phase="weekly_security_state_intervals_done", completed=1, total=1
                )

            csindex_status = '跳过'
            if sync_csindex_constituents:
                await worker_context.yield_checkpoint(
                    phase="weekly_csindex_constituents_start", completed=0, total=1
                )
                try:
                    from research.backtest_data.csindex_constituent_sync import (
                        sync_csindex_constituents as _sync_csindex,
                    )

                    cs_res = await get_asyncio().to_thread(
                        _sync_csindex,
                        get_quote_database_path(),
                    )
                    csindex_status = (
                        f"{cs_res.get('status', 'success')} "
                        f"(indexes={cs_res.get('indexes_processed', 0)}, "
                        f"inserted={cs_res.get('snapshots_inserted', 0)}, "
                        f"unchanged={cs_res.get('snapshots_unchanged', 0)})"
                    )
                except Exception as cs_exc:
                    csindex_status = f"失败: {cs_exc}"
                    get_scheduler_logger().warning(
                        "[Scheduler] Non-fatal CSIndex constituent sync failed: %s",
                        cs_exc,
                    )
                await worker_context.yield_checkpoint(
                    phase="weekly_csindex_constituents_done", completed=1, total=1
                )

            # 数据完整性验证应覆盖本轮清理与因子同步后的最终状态
            await worker_context.yield_checkpoint(phase="weekly_integrity_check", completed=3, total=5)
            if validate_data_integrity:
                await self._validate_data_integrity()

            # 数据库优化放在维护写入之后，避免先优化再大量写入导致收益被抵消
            await worker_context.yield_checkpoint(phase="weekly_db_optimize", completed=4, total=5)
            if optimize_database:
                await self._optimize_database()

            get_scheduler_logger().info("[Scheduler] Weekly maintenance completed")

            # 生成维护报告数据
            factor_summary = ''
            for ex, res in factor_sync_result.items():
                if isinstance(res, dict) and 'synced' in res:
                    factor_summary += f"{ex}: synced={res['synced']}, skipped={res['skipped']}, failed={res['failed']}; "
            if not factor_summary:
                factor_summary = factor_sync_status

            maintenance_report_data = {
                'name': '每周数据维护报告',
                'status': 'success',  # 明确的成功状态
                'tasks_completed': 6,
                'duration': 'N/A', # 可以在任务开始和结束时记录时间来计算
                'maintenance_tasks': [
                    {'task_name': '数据库备份', 'status': '独立任务执行' if backup_database else '跳过'},
                    {'task_name': '日志清理', 'status': '成功' if cleanup_old_logs else '跳过'},
                    {'task_name': '幽灵/僵尸标的清理', 'status': '已废弃，跳过'},
                    {'task_name': '复权因子周度同步', 'status': factor_summary},
                    {'task_name': 'ST状态与停复牌区间同步', 'status': security_state_status},
                    {'task_name': 'CSIndex官方成分股与权重同步', 'status': csindex_status},
                    {'task_name': '数据完整性验证', 'status': '成功' if validate_data_integrity else '跳过'},
                    {'task_name': '数据库优化', 'status': '成功' if optimize_database else '跳过'},
                ],
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            }

            # 发送维护报告
            await self._send_task_report(
                report_data=maintenance_report_data,
                report_type='maintenance_report',
                task_name='每周数据维护',
                job_config=job_config
            )

            return True

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Weekly maintenance failed: {e}")
            if self.telegram_enabled:
                try:
                    # 生成失败报告数据
                    failure_report_data = {
                        'name': '每周数据维护报告',
                        'status': 'error',  # 明确的失败状态
                        'tasks_completed': '维护任务执行失败',
                        'error_message': str(e),
                        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    }

                    # 发送失败报告
                    await self._send_task_report(
                        report_data=failure_report_data,
                        report_type='maintenance_report',
                        task_name='每周数据维护',
                        job_config=job_config
                    )
                except Exception as e:
                    get_scheduler_logger().error(f"[Scheduler] Failed to send failure notification: {e}")
            return False


    async def monthly_data_integrity_check(self,
                                        exchanges: Optional[List[str]] = None,
                                        severity_filter: Optional[List[str]] = None,
                                        days_to_check: int = 45,
                                        repair_universe_mode: str = 'historical_backfill',
                                        override_lifecycle_filter: bool = False,
                                        repair_universe_limit: Optional[int] = None,
                                        force_current_master_refresh: bool = False,
                                        current_master_refresh_scopes: Optional[List[str]] = None,
                                        job_config: Optional[JobConfig] = None) -> bool:
        """月度数据完整性检查和缺口修复任务"""
        try:
            get_scheduler_logger().info("[Scheduler] Starting monthly data integrity check...")

            # 使用配置参数
            if exchanges is None:
                exchanges = self.config.get_nested(
                    'data_config.market_presets.a_shares',
                    default=['SSE', 'SZSE', 'BSE']
                )

            # 计算检查范围：上个月
            today = date.today()
            # 获取上个月的最后一天
            if today.month == 1:
                end_date = date(today.year - 1, 12, 31)
            else:
                end_date = date(today.year, today.month, 1) - timedelta(days=1)

            # 检查开始日期：从结束日期向前推算指定天数
            start_date = end_date - timedelta(days=days_to_check)

            get_scheduler_logger().info(f"[Scheduler] Checking data integrity for exchanges: {exchanges}")
            get_scheduler_logger().info(f"[Scheduler] Date range: {start_date} to {end_date}")

            # 检查每个交易所的数据缺口
            for exchange in exchanges:
                try:
                    get_scheduler_logger().info(f"[Scheduler] Checking gaps for {exchange}...")

                    # 使用生命周期感知的 GAP 检测系统
                    gap_result = await get_data_manager().detect_data_gaps(
                        [exchange],
                        start_date,
                        end_date,
                        repair_universe_mode=repair_universe_mode,
                        override_lifecycle_filter=override_lifecycle_filter,
                        repair_universe_limit=repair_universe_limit,
                        force_current_master_refresh=force_current_master_refresh,
                        current_master_refresh_scopes=current_master_refresh_scopes,
                        include_diagnostics=True,
                    )
                    gaps = gap_result['gaps']
                    get_scheduler_logger().info(f"[Scheduler] Found {len(gaps)} total gaps for {exchange}")

                    # 过滤严重程度（如未配置则不过滤）
                    if severity_filter:
                        filtered_gaps = [g for g in gaps if g.severity in severity_filter]
                        get_scheduler_logger().info(f"[Scheduler] Found {len(filtered_gaps)} gaps matching severity filter for {exchange}")
                    else:
                        filtered_gaps = gaps
                        get_scheduler_logger().info(f"[Scheduler] No severity filter applied for {exchange}")

                    if filtered_gaps:
                        # 使用现有的缺口填补系统
                        for gap_idx, gap in enumerate(filtered_gaps):
                            await worker_context.yield_checkpoint(
                                phase="monthly_gap_fill",
                                completed=gap_idx,
                                total=len(filtered_gaps),
                            )
                            try:
                                await get_data_manager()._fill_single_gap(gap)
                                # API限流控制
                                await get_asyncio().sleep(0.5)
                            except Exception as gap_e:
                                get_scheduler_logger().warning(f"[Scheduler] Failed to fill gap for {gap.instrument_id}: {gap_e}")

                except Exception as exchange_e:
                    get_scheduler_logger().error(f"[Scheduler] Failed to check {exchange}: {exchange_e}")

            # 任务完成后，重新检测以生成报告
            get_scheduler_logger().info("[Scheduler] Re-detecting gaps to generate final report...")
            final_gap_result = await get_data_manager().detect_data_gaps(
                exchanges,
                start_date,
                end_date,
                repair_universe_mode=repair_universe_mode,
                override_lifecycle_filter=override_lifecycle_filter,
                repair_universe_limit=repair_universe_limit,
                force_current_master_refresh=force_current_master_refresh,
                current_master_refresh_scopes=current_master_refresh_scopes,
                include_diagnostics=True,
            )
            final_gaps = final_gap_result['gaps']
            repair_universe = final_gap_result.get('repair_universe', {})

            # 在发送报告前，先对gaps数据进行统计
            from collections import Counter, defaultdict

            total_gaps = len(final_gaps)
            affected_stocks_set = {gap.instrument_id for gap in final_gaps}
            affected_stocks_count = len(affected_stocks_set)
            severity_distribution = dict(Counter(gap.severity for gap in final_gaps))

            # 获取受影响最严重的股票
            top_affected_stocks = get_data_manager().get_top_affected_stocks(final_gaps, limit=10)

            report_data = {
                'name': '数据缺口报告',
                'status': 'success',
                'summary': {
                    'total_gaps': total_gaps,
                    'affected_stocks': affected_stocks_count,
                    'severity_distribution': severity_distribution,
                    'lifecycle_skipped_instruments': repair_universe.get('skipped_instrument_count', 0),
                    'lifecycle_skipped_gap_segments': repair_universe.get('skipped_gap_segment_count', 0),
                },
                'top_affected_stocks': top_affected_stocks,
                'repair_universe': repair_universe,
                'repair_universe_summary': _format_repair_universe_summary(repair_universe),
            }

            # 发送详细的完成通知
            await self._send_task_report(
                report_data=report_data,
                report_type='gap_report',
                task_name='月度数据完整性检查',
                job_config=job_config
            )

            get_scheduler_logger().info(f"[Scheduler] Monthly data integrity check completed")
            return True

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Monthly data integrity check failed: {e}")
            # 统一使用报告系统发送失败通知
            failure_report_data = {
                'name': '数据缺口报告',
                'status': 'error',
                'error_message': str(e)
            }
            await self._send_task_report(
                report_data=failure_report_data,
                report_type='gap_report',
                task_name='月度数据完整性检查',
                job_config=job_config
            )
            return False


    def _resolve_gap_repair_service(self):
        """Return the authoritative GapRepairService bound to current data_manager."""
        if hasattr(get_data_manager(), 'gap_repair_service') and type(get_data_manager()).__name__ == 'DataManager':
            return get_data_manager().gap_repair_service
        from quote_maintenance.gap_repair_service import GapRepairService

        svc = GapRepairService(
            db_ops=getattr(get_data_manager(), 'db_ops', None),
            source_factory=getattr(get_data_manager(), 'source_factory', None),
            data_config=getattr(get_data_manager(), 'data_config', None),
            config_manager=self.config,
            progress=getattr(get_data_manager(), 'progress', None),
            single_gap_filler=getattr(get_data_manager(), '_fill_single_gap', None),
        )
        for attr in (
            'detect_data_gaps',
            'load_gap_skip_set',
            'record_gap_skip',
            'is_gap_skipped',
            'build_gap_skip_key',
            'get_top_affected_stocks',
        ):
            fn = getattr(get_data_manager(), attr, None)
            if callable(fn):
                setattr(svc, attr, fn)
        return svc


    async def find_gap_and_repair(self,
                                  exchanges: Optional[List[str]] = None,
                                  start_date: Optional[date] = None,
                                  end_date: Optional[date] = None,
                                  instrument_ids: Optional[List[str]] = None,
                                  severity_filter: Optional[List[str]] = None,
                                  skip_failed_segments: bool = True,
                                  skip_ttl_days: int = 30,
                                  hkex_max_gap_segments_per_instrument: Optional[int] = 20,
                                  hkex_max_missing_days_per_instrument: Optional[int] = 60,
                                  repair_universe_mode: str = 'historical_backfill',
                                  override_lifecycle_filter: bool = False,
                                  repair_universe_limit: Optional[int] = None,
                                  force_current_master_refresh: bool = False,
                                  current_master_refresh_scopes: Optional[List[str]] = None,
                                  dry_run: bool = False,
                                  limit: Optional[int] = None,
                                  instrument_types: Optional[List[str]] = None,
                                  job_config: Optional[JobConfig] = None) -> bool:
        """检测数据缺口并修复（委托给权威 GapRepairService）"""
        self._active_tasks.add('find_gap_and_repair')
        try:
            from database.connection import db_workload_context

            if exchanges is None:
                exchanges = self.config.get_nested(
                    'data_config.market_presets.a_shares',
                    default=['SSE', 'SZSE', 'BSE']
                )
            max_stock_fails = int(self.config.get_nested(
                'data_config.repair_universe_governance.max_no_data_failures_per_instrument',
                default=3,
            ) or 0)
            max_index_fails = int(self.config.get_nested(
                'data_config.repair_universe_governance.max_index_no_data_failures_per_instrument',
                default=1,
            ) or 0)
            svc = self._resolve_gap_repair_service()
            await worker_context.yield_checkpoint(
                phase="gap_repair_start", completed=0, total=len(exchanges)
            )
            async with db_workload_context("task"):
                report_data = await svc.run_exact_gap_repair(
                    exchanges=exchanges,
                    start_date=start_date,
                    end_date=end_date,
                    instrument_ids=instrument_ids,
                    instrument_types=instrument_types,
                    severity_filter=severity_filter,
                    limit=limit,
                    dry_run=dry_run,
                    skip_failed_segments=skip_failed_segments,
                    skip_ttl_days=skip_ttl_days,
                    hkex_max_gap_segments_per_instrument=hkex_max_gap_segments_per_instrument,
                    hkex_max_missing_days_per_instrument=hkex_max_missing_days_per_instrument,
                    repair_universe_mode=repair_universe_mode,
                    override_lifecycle_filter=override_lifecycle_filter,
                    repair_universe_limit=repair_universe_limit,
                    force_current_master_refresh=force_current_master_refresh,
                    current_master_refresh_scopes=current_master_refresh_scopes,
                    max_no_data_failures_per_instrument=max_stock_fails,
                    max_index_no_data_failures_per_instrument=max_index_fails,
                )
            await worker_context.yield_checkpoint(
                phase="gap_repair_done", completed=len(exchanges), total=len(exchanges)
            )
            await self._send_task_report(
                report_data=report_data,
                report_type='gap_report',
                task_name='数据缺口检测与修复',
                job_config=job_config
            )
            failed = int((report_data.get('summary') or {}).get('failed_repairs', 0) or 0)
            get_scheduler_logger().info("[Scheduler] Gap detect and repair task completed")
            return failed == 0
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Gap detect and repair task failed: {e}")
            await self._send_task_report(
                report_data={'name': '数据缺口检测与修复报告', 'status': 'error', 'error_message': str(e)},
                report_type='gap_report',
                task_name='数据缺口检测与修复',
                job_config=job_config
            )
            return False
        finally:
            self._active_tasks.discard('find_gap_and_repair')


    async def smart_fill_gaps(self,
                              min_gap_days: int = 15,
                              exchange: Optional[str] = None,
                              batch_size: int = 50,
                              dry_run: bool = False,
                              job_config: Optional[JobConfig] = None) -> bool:
        """智能大段缺口补足（委托给权威 GapRepairService）"""
        self._active_tasks.add('smart_fill_gaps')
        try:
            from database.connection import db_workload_context

            svc = self._resolve_gap_repair_service()
            async with db_workload_context("task"):
                report_data = await svc.run_smart_fill_gaps(
                    min_gap_days=min_gap_days,
                    exchange=exchange,
                    batch_size=batch_size,
                    dry_run=dry_run,
                )
            report_data.setdefault('name', '智能缺口补足报告')
            await self._send_task_report(
                report_data=report_data,
                report_type='gap_report',
                task_name='智能缺口补足',
                job_config=job_config,
            )
            return int(report_data.get('failed', 0) or 0) == 0
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] smart_fill_gaps failed: {e}")
            await self._send_task_report(
                report_data={'name': '智能缺口补足报告', 'status': 'error', 'error_message': str(e)},
                report_type='gap_report',
                task_name='智能缺口补足',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('smart_fill_gaps')


    async def audit_tdx_factors(self,
                                exchange: str = 'SSE',
                                mode: str = 'resume',
                                limit: int = 0,
                                job_config: Optional[JobConfig] = None) -> bool:
        """自研复权因子审计（委托给权威 TdxFactorAuditService）"""
        self._active_tasks.add('audit_tdx_factors')
        try:
            from database.connection import db_workload_context
            from quote_maintenance.tdx_factor_audit_service import TdxFactorAuditService

            svc = (
                get_data_manager().tdx_factor_audit_service
                if hasattr(get_data_manager(), 'tdx_factor_audit_service')
                and type(get_data_manager()).__name__ == 'DataManager'
                else TdxFactorAuditService()
            )
            async with db_workload_context("task"):
                report_data = await svc.run_audit(exchange=exchange, mode=mode, limit=limit)
            report_data.setdefault('name', '自研复权因子审计报告')
            await self._send_task_report(
                report_data=report_data,
                report_type='factor_audit',
                task_name='自研复权因子审计',
                job_config=job_config,
            )
            return report_data.get('status') == 'success'
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] audit_tdx_factors failed: {e}")
            await self._send_task_report(
                report_data={'name': '自研复权因子审计报告', 'status': 'error', 'error_message': str(e)},
                report_type='factor_audit',
                task_name='自研复权因子审计',
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard('audit_tdx_factors')
