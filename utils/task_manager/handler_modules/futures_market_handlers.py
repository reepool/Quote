"""Telegram futures market data sync and backfill handlers."""

import shlex
from typing import Any, Dict, List, Optional


class FuturesMarketHandlerMixin:
    """Handlers for futures market data sync/backfill commands."""

    async def handle_futures_market_data_command(self, event, *, job_id: str) -> None:
        """处理期货行情同步/回补命令。"""
        chat_id = event.chat_id
        command_text = event.text if hasattr(event, 'text') else f'/{job_id}'
        self.task_manager.logger.info(
            "[TaskManagerHandlers] 收到期货行情命令: '%s' | 聊天ID: %s",
            command_text,
            chat_id,
        )
        try:
            tokens = shlex.split(command_text.strip())
        except ValueError as exc:
            await self.task_manager.send_message(
                chat_id,
                f"❌ *参数错误*\n\n命令解析失败: `{exc}`",
                parse_mode='markdown',
            )
            return

        args: Dict[str, str] = {}
        flags = set()
        for token in tokens[1:]:
            if '=' in token:
                key, value = token.split('=', 1)
                args[key.strip().lower()] = value.strip()
            else:
                flags.add(token.strip().lower())

        allowed_keys = {
            'exchange',
            'exchanges',
            'scope',
            'scope_id',
            'categories',
            'instrument_ids',
            'series_ids',
            'series_types',
            'start',
            'start_date',
            'end',
            'end_date',
            'mode',
            'requires_trading_calendar_backfill',
            'requires_trading_day_governance',
            'requires_master_data_governance',
            'master_governance_max_days',
        }
        allowed_flags = {
            'dry_run',
            'write',
            'skip_trading_calendar_backfill',
            'skip_trading_day_governance',
            'requires_master_data_governance',
            'skip_master_data_governance',
        }
        if sorted(set(args) - allowed_keys) or sorted(flags - allowed_flags):
            await self._send_futures_market_data_usage(chat_id, job_id=job_id)
            return
        if 'dry_run' in flags and 'write' in flags:
            await self.task_manager.send_message(
                chat_id,
                "❌ *参数错误*\n\n`dry_run` 和 `write` 只能二选一。",
                parse_mode='markdown',
            )
            return

        start_date = args.get('start') or args.get('start_date')
        end_date = args.get('end') or args.get('end_date')
        if job_id == 'futures_market_data_backfill' and (not start_date or not end_date):
            await self._send_futures_market_data_usage(chat_id, job_id=job_id)
            return
        if start_date and self._parse_date_arg(start_date) is None:
            await self.task_manager.send_message(
                chat_id,
                "❌ *参数错误*\n\n`start` 必须使用 `YYYY-MM-DD` 格式。",
                parse_mode='markdown',
            )
            return
        if end_date and self._parse_date_arg(end_date) is None:
            await self.task_manager.send_message(
                chat_id,
                "❌ *参数错误*\n\n`end` 必须使用 `YYYY-MM-DD` 格式。",
                parse_mode='markdown',
            )
            return
        if start_date and end_date and start_date > end_date:
            await self.task_manager.send_message(
                chat_id,
                "❌ *参数错误*\n\n`start` 不能晚于 `end`。",
                parse_mode='markdown',
            )
            return

        master_governance_max_days = None
        if args.get('master_governance_max_days'):
            try:
                master_governance_max_days = max(1, int(args['master_governance_max_days']))
            except ValueError:
                await self.task_manager.send_message(
                    chat_id,
                    "❌ *参数错误*\n\n`master_governance_max_days=N` 中 N 必须是正整数。",
                    parse_mode='markdown',
                )
                return

        mode = args.get('mode') or 'direct'
        dry_run = 'write' not in flags
        requires_trading_day_governance = (
            str(args.get('requires_trading_day_governance', 'true')).lower() not in {'0', 'false', 'no'}
            and 'skip_trading_day_governance' not in flags
        )
        requires_trading_calendar_backfill = (
            requires_trading_day_governance
            and str(args.get('requires_trading_calendar_backfill', 'true')).lower() not in {'0', 'false', 'no'}
            and 'skip_trading_calendar_backfill' not in flags
        )
        requires_master_data_governance = (
            str(args.get('requires_master_data_governance', 'true')).lower() not in {'0', 'false', 'no'}
            or 'requires_master_data_governance' in flags
        ) and 'skip_master_data_governance' not in flags

        await self._run_futures_market_data_task(
            chat_id=chat_id,
            job_id=job_id,
            scope_id=args.get('scope_id') or args.get('scope'),
            exchanges=self._split_csv_arg(args.get('exchanges') or args.get('exchange')),
            categories=self._split_csv_arg(args.get('categories')),
            instrument_ids=self._split_csv_arg(args.get('instrument_ids')),
            series_ids=self._split_csv_arg(args.get('series_ids')),
            series_types=self._split_csv_arg(args.get('series_types')),
            start_date=start_date,
            end_date=end_date,
            mode=mode,
            dry_run=dry_run,
            requires_trading_calendar_backfill=requires_trading_calendar_backfill,
            requires_trading_day_governance=requires_trading_day_governance,
            requires_master_data_governance=requires_master_data_governance,
            master_governance_max_days=master_governance_max_days,
        )

    async def _send_futures_market_data_usage(self, chat_id: int, *, job_id: str) -> None:
        await self.task_manager.send_message(
            chat_id,
            (
                "❌ *参数错误*\n\n"
                f"用法: `/{job_id} exchange=<EXCHANGE> start=YYYY-MM-DD end=YYYY-MM-DD [dry_run|write]`\n\n"
                "可选参数: `scope=<scope_id>`、`categories=all`、"
                "`instrument_ids=CNF.LC.GFEX`、`series_ids=CNF.LC.GFEX.main`、"
                "`mode=direct`、`master_governance_max_days=N`、"
                "`skip_trading_calendar_backfill`、`skip_master_data_governance`。\n"
                "未显式指定 `write` 时默认按 dry-run 执行；正式落库必须带 `write`。\n\n"
                "示例:\n"
                f"• `/run {job_id} exchange=GFEX start=2026-06-01 end=2026-06-10 dry_run`\n"
                f"• `/run {job_id} exchange=DCE start=2026-06-01 end=2026-06-10 dry_run`"
            ),
            parse_mode='markdown',
        )

    async def _run_futures_market_data_task(
        self,
        *,
        chat_id: int,
        job_id: str,
        scope_id: Optional[str],
        exchanges: Optional[List[str]],
        categories: Optional[List[str]],
        instrument_ids: Optional[List[str]],
        series_ids: Optional[List[str]],
        series_types: Optional[List[str]],
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
        dry_run: bool,
        requires_trading_calendar_backfill: bool,
        requires_trading_day_governance: bool,
        requires_master_data_governance: bool,
        master_governance_max_days: Optional[int],
    ) -> None:
        active_task_name = job_id or 'futures_market_data_backfill'
        active_tasks = None
        try:
            try:
                scheduled_tasks = self._resolve_scheduled_tasks()

                active_tasks = getattr(scheduled_tasks, '_active_tasks', None)
                if active_tasks is not None:
                    active_tasks.add(active_task_name)
            except Exception as active_exc:
                self.task_manager.logger.warning(
                    "[TaskManagerHandlers] 期货行情手工任务 active 状态登记失败: %s",
                    active_exc,
                )
            self.task_manager.logger.info(
                "[TaskManagerHandlers] 执行期货行情任务: job_id=%s scope_id=%s exchanges=%s "
                "categories=%s start=%s end=%s mode=%s dry_run=%s",
                job_id,
                scope_id,
                exchanges,
                categories,
                start_date,
                end_date,
                mode,
                dry_run,
            )
            await self.task_manager.send_message(
                chat_id,
                (
                    "⏳ *期货行情任务已启动...*\n\n"
                    f"task: `{job_id}`\n"
                    f"exchange/scope: `{','.join(exchanges or []) or scope_id or 'configured'}`\n"
                    f"start: `{start_date}`\n"
                    f"end: `{end_date}`\n"
                    f"dry_run: `{dry_run}`\n"
                    f"mode: `{mode}`\n"
                    f"trading_calendar_backfill: `{requires_trading_calendar_backfill}`\n"
                    f"trading_day_governance: `{requires_trading_day_governance}`\n"
                    f"master_data_governance: `{requires_master_data_governance}`\n\n"
                    "任务已接收，完成后将发送结果报告。"
                ),
                parse_mode='markdown',
            )
            from data_manager import data_manager

            governance_result: Dict[str, Any] = {}
            effective_scope_id = scope_id
            effective_exchanges = exchanges
            if requires_trading_day_governance:
                calendar_start_date = start_date or end_date
                calendar_end_date = end_date or start_date or calendar_start_date
                if requires_trading_calendar_backfill:
                    self.task_manager.logger.info(
                        "[TaskManagerHandlers] 期货行情前置官方交易日历回填: job_id=%s scope_id=%s "
                        "exchanges=%s start=%s end=%s dry_run=%s",
                        job_id,
                        scope_id,
                        exchanges,
                        calendar_start_date,
                        calendar_end_date,
                        dry_run,
                    )
                    calendar_result = await data_manager.run_futures_official_calendar_backfill(
                        scope_id=scope_id,
                        scope_ids=None,
                        exchanges=exchanges,
                        categories=categories,
                        instrument_ids=instrument_ids,
                        series_ids=series_ids,
                        series_types=series_types,
                        start_date=calendar_start_date,
                        end_date=calendar_end_date,
                        dry_run=dry_run,
                    )
                    calendar_status = str(calendar_result.get('status') or '').lower()
                    if calendar_status == 'blocked' and not dry_run:
                        exchange_results = calendar_result.get('exchanges') or []
                        blocked_calendar_exchanges = sorted(
                            {
                                str(item.get('exchange') or '').upper()
                                for item in exchange_results
                                if str(item.get('status') or '').lower() == 'blocked'
                                and str(item.get('exchange') or '').strip()
                            }
                        )
                        runnable_calendar_exchanges = sorted(
                            {
                                str(item.get('exchange') or '').upper()
                                for item in exchange_results
                                if str(item.get('status') or '').lower() != 'blocked'
                                and str(item.get('exchange') or '').strip()
                            }
                        )
                        if not runnable_calendar_exchanges:
                            await self.task_manager.send_message(
                                chat_id,
                                (
                                    "❌ *期货行情任务失败*\n\n"
                                    f"task: `{job_id}`\n"
                                    "reason: `trading_calendar_preflight_failed`\n"
                                    f"calendar_status: `{calendar_status}`"
                                ),
                                parse_mode='markdown',
                            )
                            return
                        self.task_manager.logger.warning(
                            "[TaskManagerHandlers] 期货行情前置官方交易日历部分失败，继续执行可运行交易所: "
                            "blocked=%s runnable=%s",
                            blocked_calendar_exchanges,
                            runnable_calendar_exchanges,
                        )
                        await self.task_manager.send_message(
                            chat_id,
                            (
                                "⚠️ *期货行情前置交易日历部分失败*\n\n"
                                f"task: `{job_id}`\n"
                                f"blocked: `{','.join(blocked_calendar_exchanges or ['unknown'])}`\n"
                                f"continued: `{','.join(runnable_calendar_exchanges)}`\n\n"
                                "已剔除 blocked 交易所，继续执行其余交易所。"
                            ),
                            parse_mode='markdown',
                        )
                        effective_scope_id = None
                        effective_exchanges = runnable_calendar_exchanges
                else:
                    self.task_manager.logger.info(
                        "[TaskManagerHandlers] 期货行情前置官方交易日历回填跳过: job_id=%s "
                        "scope_id=%s exchanges=%s start=%s end=%s",
                        job_id,
                        effective_scope_id,
                        effective_exchanges,
                        calendar_start_date,
                        calendar_end_date,
                    )

                self.task_manager.logger.info(
                    "[TaskManagerHandlers] 期货行情前置交易日治理: job_id=%s scope_id=%s "
                    "exchanges=%s start=%s end=%s dry_run=%s",
                    job_id,
                    effective_scope_id,
                    effective_exchanges,
                    start_date,
                    end_date,
                    dry_run,
                )
                governance_result = await data_manager.run_futures_trading_day_governance(
                    scope_id=effective_scope_id,
                    scope_ids=None,
                    exchanges=effective_exchanges,
                    categories=categories,
                    instrument_ids=instrument_ids,
                    series_ids=series_ids,
                    series_types=series_types,
                    start_date=start_date,
                    end_date=end_date,
                    dry_run=dry_run,
                )
                governance_status = str(governance_result.get('status') or '').lower()
                if governance_status == 'blocked' and not dry_run:
                    await self.task_manager.send_message(
                        chat_id,
                        (
                            "❌ *期货行情任务失败*\n\n"
                            f"task: `{job_id}`\n"
                            "reason: `trading_day_governance_failed`\n"
                            f"governance_status: `{governance_status}`"
                        ),
                        parse_mode='markdown',
                    )
                    return

            master_results: List[Dict[str, Any]] = []
            if requires_master_data_governance:
                target_dates_by_exchange = (
                    (governance_result.get('target_date_expansion') or {}).get('target_dates_by_exchange') or {}
                    if requires_trading_day_governance
                    else {}
                )
                exchange_dates = {
                    str(exchange).upper(): sorted(str(item) for item in dates or [] if item)
                    for exchange, dates in target_dates_by_exchange.items()
                    if str(exchange).strip()
                }
                if exchange_dates:
                    for exchange, dates in sorted(exchange_dates.items()):
                        if not dates:
                            continue
                        master_results.append(
                            await data_manager.run_futures_master_governance(
                                scope_id=effective_scope_id,
                                scope_ids=None,
                                exchanges=[exchange],
                                categories=categories,
                                instrument_ids=instrument_ids,
                                series_ids=series_ids,
                                series_types=series_types,
                                start_date=dates[0],
                                end_date=dates[-1],
                                dry_run=dry_run,
                                max_days=master_governance_max_days,
                            )
                        )
                elif requires_trading_day_governance:
                    self.task_manager.logger.info(
                        "[TaskManagerHandlers] 期货行情前置主数据治理跳过: trading-day governance returned no target dates"
                    )
                else:
                    master_results.append(
                        await data_manager.run_futures_master_governance(
                            scope_id=effective_scope_id,
                            scope_ids=None,
                            exchanges=effective_exchanges,
                            categories=categories,
                            instrument_ids=instrument_ids,
                            series_ids=series_ids,
                            series_types=series_types,
                            start_date=start_date,
                            end_date=end_date,
                            dry_run=dry_run,
                            max_days=master_governance_max_days,
                        )
                    )
                failed_master = [
                    item
                    for item in master_results
                    if str(item.get('status') or '').lower() not in {'success', 'warning'}
                ]
                if failed_master:
                    self.task_manager.logger.warning(
                        "[TaskManagerHandlers] 期货行情前置主数据治理未通过: results=%s",
                        failed_master,
                    )
                    await self.task_manager.send_message(
                        chat_id,
                        (
                            "❌ *期货行情任务失败*\n\n"
                            f"task: `{job_id}`\n"
                            "reason: `master_governance_failed`\n"
                            f"master_status: `{str(failed_master[0].get('status') or 'unknown').lower()}`"
                        ),
                        parse_mode='markdown',
                    )
                    return

            result_payload = await data_manager.run_futures_market_data_sync(
                scope_id=effective_scope_id,
                scope_ids=None,
                exchanges=effective_exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                mode=mode,
                dry_run=dry_run,
            )
            if (
                dry_run
                and requires_trading_day_governance
                and str(governance_result.get('status') or '').lower() != 'success'
                and str(result_payload.get('status') or '').lower() == 'success'
            ):
                result_payload['status'] = 'partial'
                result_payload['governance_preflight'] = {
                    'status': governance_result.get('status'),
                    'blockers': (
                        (governance_result.get('target_date_expansion') or {}).get('blockers')
                        or []
                    ),
                    'warnings': (
                        (governance_result.get('target_date_expansion') or {}).get('warnings')
                        or []
                    ),
                }
            if requires_master_data_governance:
                try:
                    _summarize_futures_master_governance_results = self._resolve_futures_reporting_helper("_summarize_futures_master_governance_results")

                    result_payload["master_data_governance"] = _summarize_futures_master_governance_results(
                        master_results
                    )
                except Exception as summary_exc:
                    self.task_manager.logger.warning(
                        "[TaskManagerHandlers] 期货行情前置主数据治理摘要生成失败: %s",
                        summary_exc,
                    )
                    fallback_master = master_results[0] if master_results else {}
                    result_payload["master_data_governance"] = {
                        "status": str(fallback_master.get("status") or "unknown"),
                        "counts": fallback_master.get("counts") or {},
                    }
            result_status = str(result_payload.get('status') or '').lower()
            result = result_status == 'success'
            totals = result_payload.get('totals') or {}
            source_selection = result_payload.get('source_selection') or {}
            self.task_manager.logger.info(
                "[TaskManagerHandlers] 期货行情任务完成: job_id=%s success=%s status=%s "
                "fetched_rows=%s would_write=%s failed=%s official_success=%s official_failed=%s",
                job_id,
                result,
                result_status,
                totals.get('fetched_rows'),
                totals.get('would_write_price_bars'),
                totals.get('failed'),
                source_selection.get('official_success'),
                source_selection.get('official_failed'),
            )
            if result:
                status_icon = '✅'
                status_text = '成功'
            elif result_status in {'warning', 'degraded', 'partial'}:
                status_icon = '⚠️'
                status_text = '部分完成'
            else:
                status_icon = '❌'
                status_text = '失败'
            await self.task_manager.send_message(
                chat_id,
                (
                    f"{status_icon} *期货行情任务{status_text}*\n\n"
                    f"task: `{job_id}`\n"
                    f"status: `{result_status or 'unknown'}`\n"
                    f"exchange/scope: `{','.join(exchanges or []) or scope_id or 'configured'}`\n"
                    f"start: `{start_date}`\n"
                    f"end: `{end_date}`\n"
                    f"dry_run: `{dry_run}`\n"
                    f"fetched_rows: `{totals.get('fetched_rows', 0)}`\n"
                    f"would_write_price_bars: `{totals.get('would_write_price_bars', 0)}`\n"
                    f"failed: `{totals.get('failed', 0)}`\n"
                    f"official_success: `{source_selection.get('official_success', 0)}`\n"
                    f"official_failed: `{source_selection.get('official_failed', 0)}`\n\n"
                    "详细结果以任务日志为准。"
                ),
                parse_mode='markdown',
            )
            try:
                _format_futures_market_data_scheduler_reports = self._resolve_futures_reporting_helper("_format_futures_market_data_scheduler_reports")

                for report_message in _format_futures_market_data_scheduler_reports(result_payload):
                    await self.task_manager.send_message(
                        chat_id,
                        report_message,
                        parse_mode='markdown',
                    )
            except Exception as report_exc:
                self.task_manager.logger.warning(
                    "[TaskManagerHandlers] 期货行情详细报告发送失败: %s",
                    report_exc,
                )
        except Exception as exc:
            self.task_manager.logger.error(
                "[TaskManagerHandlers] 期货行情任务异常: %s",
                exc,
            )
            await self.task_manager.send_message(
                chat_id,
                f"❌ *期货行情任务异常*\n\n错误: `{exc}`",
                parse_mode='markdown',
            )
        finally:
            if active_tasks is not None:
                active_tasks.discard(active_task_name)
