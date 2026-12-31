"""Telegram maintenance, backfill, HKEX review, industry, and gap/audit handlers."""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional

from utils.date_utils import DateUtils


class MaintenanceHandlerMixin:
    """Handlers for data backfill, HKEX review, industry sync, and quote audits."""

    async def handle_hkex_review_command(self, event) -> None:
        """处理 /hkex_review 命令，用于港股主数据人工复核。"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        command_text = event.text if hasattr(event, 'text') else '/hkex_review'
        parts = command_text.strip().split()

        usage = (
            "港股主数据人工复核用法:\n"
            "`/hkex_review pending [limit]`\n"
            "`/hkex_review list [limit]`\n"
            "`/hkex_review 02934.HK delisted 2026-05-30 已确认退市 evidence=https://...`\n"
            "`/hkex_review 00005.HK suspended 停牌复核`"
        )
        if len(parts) < 2:
            await self.task_manager.send_message(chat_id, usage, parse_mode='markdown')
            return

        subcommand = parts[1].strip().lower()
        try:
            from data_manager import data_manager

            if subcommand == 'pending':
                limit = 5
                if len(parts) >= 3:
                    try:
                        limit = max(1, min(int(parts[2]), 20))
                    except ValueError:
                        limit = 5
                result = await data_manager.sync_hkex_instrument_master(mode='audit_only')
                hkex = (result.get('exchanges') or {}).get('HKEX', {})
                samples = hkex.get('review_required_samples', [])[:limit]
                lines = [
                    "港股主数据待复核",
                    f"状态: `{result.get('status')}`",
                    f"待复核: `{(result.get('summary') or {}).get('review_required', 0)}`",
                ]
                if samples:
                    lines.append("样本:")
                    for item in samples:
                        local = item.get('local') or {}
                        lines.append(
                            f"- `{item.get('instrument_id')}` {local.get('name', '')} "
                            f"`{item.get('reason')}`"
                        )
                else:
                    lines.append("当前无待复核样本。")
                await self.task_manager.send_message(chat_id, "\n".join(lines), parse_mode='markdown')
                return

            if subcommand == 'list':
                limit = 10
                if len(parts) >= 3:
                    try:
                        limit = max(1, min(int(parts[2]), 50))
                    except ValueError:
                        limit = 10
                payload = await data_manager.get_hkex_manual_review_evidence(limit=limit)
                lines = [
                    "港股主数据人工复核记录",
                    f"文件: `{payload.get('path')}`",
                    f"总数: `{payload.get('total')}`",
                ]
                for item in payload.get('entries', [])[-limit:]:
                    lines.append(
                        f"- `{item.get('instrument_id')}` `{item.get('action')}` "
                        f"`{item.get('effective_date') or '-'}` {item.get('reason') or ''}"
                    )
                await self.task_manager.send_message(chat_id, "\n".join(lines), parse_mode='markdown')
                return

            if len(parts) < 3:
                await self.task_manager.send_message(chat_id, usage, parse_mode='markdown')
                return

            instrument_id = parts[1]
            action = parts[2]
            rest = parts[3:]
            effective_date = None
            if rest:
                try:
                    datetime.fromisoformat(rest[0][:10])
                    effective_date = rest.pop(0)[:10]
                except ValueError:
                    effective_date = None

            evidence_url = ''
            reason_parts = []
            for token in rest:
                if token.startswith('evidence=') or token.startswith('url='):
                    evidence_url = token.split('=', 1)[1].strip()
                else:
                    reason_parts.append(token)
            reason = ' '.join(reason_parts).strip()

            payload = await data_manager.append_hkex_manual_review_evidence(
                instrument_id=instrument_id,
                action=action,
                effective_date=effective_date,
                reason=reason,
                evidence_url=evidence_url,
                reviewed_by=str(user_id),
            )
            entry = payload.get('entry') or {}
            message = (
                "已追加港股主数据人工复核\n"
                f"代码: `{entry.get('instrument_id')}`\n"
                f"结论: `{entry.get('action')}`\n"
                f"日期: `{entry.get('effective_date') or '-'}`\n"
                f"文件: `{payload.get('path')}`\n"
                f"总数: `{payload.get('total')}`\n\n"
                "下一步可执行 `/hkex_review pending` 复核 audit_only 样本变化。"
            )
            await self.task_manager.send_message(chat_id, message, parse_mode='markdown')
        except ValueError as exc:
            await self.task_manager.send_message(
                chat_id,
                f"参数错误: `{exc}`\n\n{usage}",
                parse_mode='markdown',
            )
        except Exception as exc:
            self.task_manager.logger.error(f"[TaskManagerHandlers] HKEX review command failed: {exc}")
            await self.task_manager.send_message(
                chat_id,
                f"港股主数据人工复核失败: `{exc}`",
                parse_mode='markdown',
            )

    async def handle_backfill_command(self, event) -> None:
        """处理 /backfill 命令，用于补充指定日期或日期范围的缺失数据

        用法: /backfill <日期> [交易所...]
              /backfill <开始日期> <结束日期> [交易所...]
        示例: /backfill 2026-03-27
              /backfill 2026-03-27 SSE SZSE
              /backfill 2026-04-09 2026-05-21 SSE SZSE BSE
        """
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        command_text = event.text if hasattr(event, 'text') else '/backfill'

        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")

        parts = command_text.strip().split()
        if len(parts) < 2:
            error_message = (
                "❌ *缺少日期参数*\n\n"
                "用法:\n"
                "• `/backfill <日期> [交易所...]`\n"
                "• `/backfill <开始日期> <结束日期> [交易所...]`\n\n"
                "示例:\n"
                "• `/backfill 2026-03-27` - 补充 3/27 所有交易所数据\n"
                "• `/backfill 2026-03-27 SSE` - 仅补充上交所数据\n"
                "• `/backfill 2026-04-09 2026-05-21 SSE SZSE BSE` - 补充日期范围内交易日"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        # 解析日期：第二个日期参数存在时进入时间段模式。
        start_date = self._parse_date_arg(parts[1])
        if start_date is None:
            error_message = f"❌ *日期格式错误*\n\n`{parts[1]}` 不是有效日期。\n\n请使用 `YYYY-MM-DD` 格式。"
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        end_date = start_date
        exchange_arg_start = 2
        if len(parts) >= 3:
            parsed_end_date = self._parse_date_arg(parts[2])
            if parsed_end_date is not None:
                end_date = parsed_end_date
                exchange_arg_start = 3

        if end_date < start_date:
            error_message = f"❌ *日期范围错误*\n\n结束日期 `{end_date}` 早于开始日期 `{start_date}`。"
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        # 解析可选的交易所参数
        exchanges = None
        if len(parts) > exchange_arg_start:
            valid_exchanges = {'SSE', 'SZSE', 'BSE', 'HKEX', 'NASDAQ', 'NYSE'}
            requested_exchanges = [ex.upper() for ex in parts[exchange_arg_start:]]
            invalid_exchanges = [ex for ex in requested_exchanges if ex not in valid_exchanges]
            if invalid_exchanges:
                error_message = f"❌ *无效的交易所代码*\n\n无效参数: `{', '.join(invalid_exchanges)}`\n支持: SSE, SZSE, BSE, HKEX, NASDAQ, NYSE"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
                return
            exchanges = requested_exchanges

        exchanges_info = f" (交易所: {', '.join(exchanges)})" if exchanges else " (所有交易所)"
        effective_exchanges = exchanges or self._get_default_backfill_exchanges()
        backfill_dates = self._build_backfill_dates(start_date, end_date, effective_exchanges)

        if not backfill_dates:
            empty_message = (
                "⚠️ *没有可补充的交易日*\n\n"
                f"日期范围: `{start_date}` 至 `{end_date}`{exchanges_info}"
            )
            await self.task_manager.send_message(chat_id, empty_message, parse_mode='markdown')
            return

        if start_date == end_date:
            date_info = f"目标日期: `{start_date}`"
        else:
            date_info = (
                f"日期范围: `{start_date}` 至 `{end_date}`\n"
                f"交易日数量: `{len(backfill_dates)}`"
            )
        start_message = f"⏳ *正在补充数据...*\n\n{date_info}{exchanges_info}\n\n请稍候，任务执行中..."
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')

        try:
            scheduled_tasks = self._resolve_scheduled_tasks()

            succeeded = []
            failed = []
            if start_date != end_date:
                try:
                    result = await scheduled_tasks.daily_data_backfill_range(
                        start_date=start_date,
                        end_date=end_date,
                        exchanges=exchanges,
                        run_factor_audit=False,
                    )
                    if result and result.get('failure_count', 0) == 0:
                        succeeded = backfill_dates
                    else:
                        failed.append((f"{start_date}~{end_date}", result.get('error', '任务返回未成功') if isinstance(result, dict) else '任务返回未成功'))
                except Exception as range_e:
                    failed.append((f"{start_date}~{end_date}", str(range_e)))
                    self.task_manager.logger.error(
                        f"[TaskManagerHandlers] 区间数据补充失败: {start_date}~{end_date}, 错误: {range_e}"
                    )
            else:
                for target_date in backfill_dates:
                    try:
                        result = await scheduled_tasks.daily_data_update(
                            exchanges=exchanges,
                            target_date=target_date,
                            wait_for_market_close=False,
                            enable_trading_day_check=False,
                            run_factor_audit=False,
                        )
                        if result:
                            succeeded.append(target_date)
                        else:
                            failed.append((target_date, '任务返回未成功'))
                    except Exception as single_e:
                        failed.append((target_date, str(single_e)))
                        self.task_manager.logger.error(
                            f"[TaskManagerHandlers] 单日数据补充失败: {target_date}, 错误: {single_e}"
                        )

            if not failed:
                success_message = (
                    "✅ *数据补充完成*\n\n"
                    f"{date_info}{exchanges_info}\n"
                    f"成功交易日: `{len(succeeded)}`"
                )
                await self.task_manager.send_message(chat_id, success_message, parse_mode='markdown')
            else:
                failed_preview = "\n".join(
                    f"• `{day}`: {reason}" for day, reason in failed[:10]
                )
                more = f"\n... 另有 {len(failed) - 10} 个失败日期" if len(failed) > 10 else ""
                error_message = (
                    "⚠️ *数据补充未完全成功*\n\n"
                    f"{date_info}{exchanges_info}\n"
                    f"成功交易日: `{len(succeeded)}`\n"
                    f"失败交易日: `{len(failed)}`\n\n"
                    f"{failed_preview}{more}\n\n"
                    "请检查日志。"
                )
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')

        except Exception as e:
            error_message = f"❌ *数据补充失败*\n\n错误: {str(e)}\n\n请检查日志。"
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            self.task_manager.logger.error(f"[TaskManagerHandlers] 数据补充失败: {e}")

    def _get_default_backfill_exchanges(self) -> List[str]:
        """Return exchanges used by scheduler daily_data_update when /backfill omits exchanges."""
        try:
            from utils import config_manager
            exchanges = config_manager.get_nested(
                'data_config.market_presets.a_shares',
                default=['SSE', 'SZSE', 'BSE'],
            )
            if isinstance(exchanges, list) and exchanges:
                return [str(exchange).upper() for exchange in exchanges]
        except Exception:
            pass
        return ['SSE', 'SZSE', 'BSE']

    def _build_backfill_dates(self, start_date, end_date, exchanges: List[str]) -> List:
        """Build target dates for /backfill; ranges run only on trading days."""
        if start_date == end_date:
            return [start_date]

        dates = set()
        for exchange in exchanges:
            dates.update(DateUtils.get_trading_days_in_range(exchange, start_date, end_date))
        return sorted(day for day in dates if start_date <= day <= end_date)

    async def handle_backfill_factors_command(self, event) -> None:
        """处理 /backfill_factors 命令，走 DataManager 正式回补逻辑。"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        command_text = event.text if hasattr(event, 'text') else '/backfill_factors'

        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")

        parts = command_text.strip().split()
        exchanges: List[str] = []
        mode = 'missing'
        valid_exchanges = {'SSE', 'SZSE', 'BSE', 'HKEX', 'NASDAQ', 'NYSE'}
        valid_modes = {'missing', 'full', 'resume'}

        for token in parts[1:]:
            normalized = token.upper()
            if normalized in valid_exchanges:
                exchanges.append(normalized)
                continue

            lowered = token.lower()
            if lowered in valid_modes:
                mode = 'missing' if lowered == 'resume' else lowered
                continue

            error_message = (
                "❌ *参数错误*\n\n"
                "用法: `/backfill_factors [交易所...] [missing|full]`\n\n"
                "*示例：*\n"
                "• `/backfill_factors`\n"
                "• `/backfill_factors SSE SZSE`\n"
                "• `/backfill_factors HKEX full`\n"
                "• `/backfill_factors HKEX missing`\n"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        exchanges = list(dict.fromkeys(exchanges))
        exchange_info = ', '.join(exchanges) if exchanges else '当前启用市场'
        start_message = (
            "⏳ *开始回填复权因子...*\n\n"
            f"交易所: `{exchange_info}`\n"
            f"模式: `{mode}`\n\n"
            "任务已在后台启动。执行完成后将在此发送报告。"
        )
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')

        asyncio.create_task(
            self._run_backfill_factors_task(
                chat_id=chat_id,
                exchanges=exchanges or None,
                mode=mode,
            )
        )

    async def _run_backfill_factors_task(
        self,
        chat_id: int,
        exchanges: Optional[List[str]],
        mode: str,
    ) -> None:
        """后台执行正式复权因子回补任务。"""
        try:
            from data_manager import data_manager

            await data_manager.initialize()
            result = await data_manager.backfill_adjustment_factors(
                exchanges=exchanges,
                mode=mode,
            )
            totals = result.get('totals', {})
            by_exchange = result.get('by_exchange', {})
            exchange_lines = []
            for exchange, stats in by_exchange.items():
                exchange_lines.append(
                    f"{exchange}: scanned={stats.get('stocks_total', 0)}, "
                    f"synced={stats.get('synced_instruments', 0)}, "
                    f"skip_existing={stats.get('skipped_existing', 0)}, "
                    f"no_factors={stats.get('no_factors', 0)}, "
                    f"errors={stats.get('errors', 0)}"
                )

            summary = "\n".join(exchange_lines) if exchange_lines else "无可报告结果"
            msg = (
                "✅ *复权因子回填完成*\n\n"
                f"模式: `{result.get('mode', mode)}`\n"
                f"范围: `{result.get('start_date')}` ~ `{result.get('end_date')}`\n"
                f"交易所: `{', '.join(result.get('exchanges', exchanges or []))}`\n\n"
                "```text\n"
                f"total_stocks={totals.get('stocks_total', 0)}\n"
                f"synced_instruments={totals.get('synced_instruments', 0)}\n"
                f"saved_records={totals.get('saved_records', 0)}\n"
                f"skipped_existing={totals.get('skipped_existing', 0)}\n"
                f"no_factors={totals.get('no_factors', 0)}\n"
                f"errors={totals.get('errors', 0)}\n"
                f"{summary}\n"
                "```"
            )
            await self.task_manager.send_message(chat_id, msg, parse_mode='markdown')

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 执行复权因子回填异常: {e}")
            await self.task_manager.send_message(chat_id, f"❌ *复权因子回填异常*\n\n错误: {str(e)}", parse_mode='markdown')
        finally:
            try:
                from data_manager import data_manager
                await data_manager.close()
            except Exception as close_error:
                self.task_manager.logger.warning(
                f"[TaskManagerHandlers] 关闭 DataManager 失败: {close_error}"
                )

    async def handle_industry_standard_sync_command(self, event) -> None:
        """处理 /industry_standard_sync 命令，执行申万官方分类日更同步。"""
        chat_id = event.chat_id
        command_text = event.text if hasattr(event, 'text') else '/industry_standard_sync'
        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}"
        )

        parts = command_text.strip().split()
        allowed = {'force'}
        unknown = [token for token in parts[1:] if token.lower() not in allowed]
        if unknown:
            error_message = (
                "❌ *参数错误*\n\n"
                "用法: `/industry_standard_sync [force]`\n\n"
                "`force` 表示绕过 source manifest 短路，强制重新拉取官方文件。"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        force_refresh = any(token.lower() == 'force' for token in parts[1:])
        start_message = (
            "⏳ *申万官方分类日更同步已启动...*\n\n"
            f"force_refresh: `{force_refresh}`\n"
            "任务在后台执行，完成后会发送结果摘要。"
        )
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')
        asyncio.create_task(
            self._run_industry_standard_sync_task(
                chat_id=chat_id,
                force_refresh=force_refresh,
            )
        )

    async def handle_industry_standard_rebuild_command(self, event) -> None:
        """处理 /industry_standard_rebuild 命令，执行申万官方分类全量重建。"""
        chat_id = event.chat_id
        command_text = event.text if hasattr(event, 'text') else '/industry_standard_rebuild'
        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}"
        )

        parts = command_text.strip().split()
        allowed = {'force', 'drop_source_files'}
        unknown = [token for token in parts[1:] if token.lower() not in allowed]
        if unknown:
            error_message = (
                "❌ *参数错误*\n\n"
                "用法: `/industry_standard_rebuild [force] [drop_source_files]`\n\n"
                "说明：该命令会清理并重建 strict Shenwan 行业标准层，不影响行情库或其他研究域。"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        lowered = {token.lower() for token in parts[1:]}
        force_refresh = 'force' in lowered or not parts[1:]
        drop_source_files = 'drop_source_files' in lowered
        start_message = (
            "⏳ *申万官方分类全量重建已启动...*\n\n"
            "范围: `SSE,SZSE,BSE`\n"
            "drop_existing: `true`\n"
            f"drop_source_files: `{drop_source_files}`\n"
            f"force_refresh: `{force_refresh}`\n\n"
            "该任务会清理 strict Shenwan slice 后重建，完成后会发送结果摘要。"
        )
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')
        asyncio.create_task(
            self._run_industry_standard_rebuild_task(
                chat_id=chat_id,
                force_refresh=force_refresh,
                drop_source_files=drop_source_files,
            )
        )

    async def handle_industry_index_analysis_sync_command(self, event) -> None:
        """处理 /industry_index_analysis_sync 命令，执行申万行业指数分析同步。"""
        chat_id = event.chat_id
        command_text = event.text if hasattr(event, 'text') else '/industry_index_analysis_sync'
        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}"
        )

        parts = command_text.strip().split()
        limit_per_type = None
        for token in parts[1:]:
            lowered = token.lower()
            if not lowered.startswith('limit='):
                await self.task_manager.send_message(
                    chat_id,
                    (
                        "❌ *参数错误*\n\n"
                        "用法: `/industry_index_analysis_sync [limit=N]`\n\n"
                        "`limit=N` 用于每个指数维度的小样本验证；不传则同步完整配置维度。"
                    ),
                    parse_mode='markdown',
                )
                return
            try:
                limit_per_type = max(1, int(lowered.split('=', 1)[1]))
            except ValueError:
                await self.task_manager.send_message(
                    chat_id,
                    "❌ *参数错误*\n\n`limit=N` 中 N 必须是正整数。",
                    parse_mode='markdown',
                )
                return

        start_message = (
            "⏳ *申万行业指数分析同步已启动...*\n\n"
            f"limit_per_type: `{limit_per_type}`\n"
            "该任务只写 `industry_index_analysis_daily`，不会改股票行业归属。"
        )
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')
        asyncio.create_task(
            self._run_industry_index_analysis_sync_task(
                chat_id=chat_id,
                limit_per_type=limit_per_type,
            )
        )

    async def handle_industry_index_analysis_backfill_command(self, event) -> None:
        """处理 /industry_index_analysis_backfill 命令，执行申万行业指数分析历史回补。"""
        chat_id = event.chat_id
        command_text = (
            event.text if hasattr(event, 'text') else '/industry_index_analysis_backfill'
        )
        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}"
        )

        args: Dict[str, str] = {}
        for token in command_text.strip().split()[1:]:
            if '=' not in token:
                await self.task_manager.send_message(
                    chat_id,
                    (
                        "❌ *参数错误*\n\n"
                        "用法: `/industry_index_analysis_backfill start=YYYY-MM-DD "
                        "end=YYYY-MM-DD [limit=N] [chunk=month|day|quarter|year|none]`"
                    ),
                    parse_mode='markdown',
                )
                return
            key, value = token.split('=', 1)
            args[key.strip().lower()] = value.strip()

        start_date = args.get('start')
        end_date = args.get('end')
        if not start_date or not end_date:
            await self.task_manager.send_message(
                chat_id,
                (
                    "❌ *参数错误*\n\n"
                    "必须提供 `start=YYYY-MM-DD` 和 `end=YYYY-MM-DD`。"
                ),
                parse_mode='markdown',
            )
            return

        limit_per_type = None
        if args.get('limit'):
            try:
                limit_per_type = max(1, int(args['limit']))
            except ValueError:
                await self.task_manager.send_message(
                    chat_id,
                    "❌ *参数错误*\n\n`limit=N` 中 N 必须是正整数。",
                    parse_mode='markdown',
                )
                return

        chunk_frequency = args.get('chunk', 'month').lower()
        if chunk_frequency not in {'day', 'month', 'quarter', 'year', 'none'}:
            await self.task_manager.send_message(
                chat_id,
                (
                    "❌ *参数错误*\n\n"
                    "`chunk` 必须是 `day|month|quarter|year|none` 之一。"
                ),
                parse_mode='markdown',
            )
            return

        start_message = (
            "⏳ *申万行业指数分析历史回补已启动...*\n\n"
            f"start: `{start_date}`\n"
            f"end: `{end_date}`\n"
            f"limit_per_type: `{limit_per_type}`\n"
            f"chunk_frequency: `{chunk_frequency}`\n"
            "该任务只写 `industry_index_analysis_daily`，不会改股票行业归属。"
        )
        await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')
        asyncio.create_task(
            self._run_industry_index_analysis_backfill_task(
                chat_id=chat_id,
                start_date=start_date,
                end_date=end_date,
                limit_per_type=limit_per_type,
                chunk_frequency=chunk_frequency,
            )
        )

    async def _run_industry_standard_sync_task(
        self,
        chat_id: int,
        force_refresh: bool,
    ) -> None:
        """后台执行申万官方分类日更同步。"""
        try:
            from data_manager import data_manager

            if data_manager.research_storage is None:
                await data_manager.initialize(include_data_sources=False, load_progress=False)

            result = await data_manager.run_industry_standard_sync(
                exchanges=['SSE', 'SZSE', 'BSE'],
                budget_mode='availability_first',
                allow_paid_proxy=True,
                force_component_refresh=force_refresh,
            )
            readiness = await data_manager.get_research_industry_standard_readiness()
            sync_status = result.get('status')
            msg = self._format_industry_standard_result(
                title='申万官方分类日更同步完成',
                result=result,
                readiness=readiness,
            )
            await self.task_manager.send_message(
                chat_id,
                msg,
                parse_mode='markdown',
            )
            self.task_manager.logger.info(
                f"[TaskManagerHandlers] 申万官方分类日更同步完成: {sync_status}"
            )

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 申万官方分类日更同步异常: {e}")
            await self.task_manager.send_message(
                chat_id,
                f"❌ *申万官方分类日更同步异常*\n\n错误: `{str(e)}`",
                parse_mode='markdown',
            )

    async def _run_industry_standard_rebuild_task(
        self,
        chat_id: int,
        force_refresh: bool,
        drop_source_files: bool,
    ) -> None:
        """后台执行申万官方分类全量重建。"""
        try:
            from data_manager import data_manager

            if data_manager.research_storage is None:
                await data_manager.initialize(include_data_sources=False, load_progress=False)

            result = await data_manager.rebuild_official_industry_standard(
                exchanges=['SSE', 'SZSE', 'BSE'],
                budget_mode='availability_first',
                allow_paid_proxy=True,
                drop_existing=True,
                drop_source_files=drop_source_files,
                force_refresh=force_refresh,
            )
            msg = self._format_industry_standard_result(
                title='申万官方分类全量重建完成',
                result=result.get('sync') or result,
                readiness=result.get('readiness') or {},
                table_counts=(result.get('table_counts') or {}).get('after') or {},
            )
            await self.task_manager.send_message(
                chat_id,
                msg,
                parse_mode='markdown',
            )
            self.task_manager.logger.info(
                f"[TaskManagerHandlers] 申万官方分类全量重建完成: {result.get('status')}"
            )

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 申万官方分类全量重建异常: {e}")
            await self.task_manager.send_message(
                chat_id,
                f"❌ *申万官方分类全量重建异常*\n\n错误: `{str(e)}`",
                parse_mode='markdown',
            )

    async def _run_industry_index_analysis_sync_task(
        self,
        chat_id: int,
        limit_per_type: Optional[int],
    ) -> None:
        """后台执行申万行业指数分析日频指标同步。"""
        try:
            from data_manager import data_manager

            if data_manager.research_storage is None:
                await data_manager.initialize(include_data_sources=False, load_progress=False)

            result = await data_manager.run_industry_index_analysis_sync(
                limit_per_type=limit_per_type,
            )
            msg = self._format_industry_index_analysis_result(result)
            await self.task_manager.send_message(
                chat_id,
                msg,
                parse_mode='markdown',
            )
            self.task_manager.logger.info(
                f"[TaskManagerHandlers] 申万行业指数分析同步完成: {result.get('status')}"
            )

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 申万行业指数分析同步异常: {e}")
            await self.task_manager.send_message(
                chat_id,
                f"❌ *申万行业指数分析同步异常*\n\n错误: `{str(e)}`",
                parse_mode='markdown',
            )

    async def _run_industry_index_analysis_backfill_task(
        self,
        chat_id: int,
        start_date: str,
        end_date: str,
        limit_per_type: Optional[int],
        chunk_frequency: str,
    ) -> None:
        """后台执行申万行业指数分析历史回补。"""
        try:
            from data_manager import data_manager

            if data_manager.research_storage is None:
                await data_manager.initialize(include_data_sources=False, load_progress=False)

            result = await data_manager.run_industry_index_analysis_backfill(
                start_date=start_date,
                end_date=end_date,
                limit_per_type=limit_per_type,
                chunk_frequency=chunk_frequency,
                split_index_types=True,
            )
            msg = self._format_industry_index_analysis_result(result)
            await self.task_manager.send_message(
                chat_id,
                msg,
                parse_mode='markdown',
            )
            self.task_manager.logger.info(
                f"[TaskManagerHandlers] 申万行业指数分析历史回补完成: {result.get('status')}"
            )

        except Exception as e:
            self.task_manager.logger.error(
                f"[TaskManagerHandlers] 申万行业指数分析历史回补异常: {e}"
            )
            await self.task_manager.send_message(
                chat_id,
                f"❌ *申万行业指数分析历史回补异常*\n\n错误: `{str(e)}`",
                parse_mode='markdown',
            )

    @staticmethod
    def _format_industry_index_analysis_result(result: Dict[str, Any]) -> str:
        """格式化申万行业指数分析同步结果。"""
        if result.get('operation') == 'history_backfill_chunked':
            failures = result.get('failures') or []
            failure_lines = [
                (
                    f"{item.get('start_date')}~{item.get('end_date')} "
                    f"{','.join(item.get('index_types') or [])}: {item.get('status')}"
                )
                for item in failures[:10]
            ]
            failure_text = "\n".join(failure_lines) if failure_lines else "无失败分块"
            icon = "✅" if result.get('status') == 'success' else "⚠️"
            return (
                f"{icon} *申万行业指数分析历史回补完成*\n\n"
                f"status: `{result.get('status')}`\n"
                f"operation: `{result.get('operation')}`\n"
                f"date_range: `{result.get('start_date')}` ~ `{result.get('end_date')}`\n"
                f"chunk_frequency: `{result.get('chunk_frequency')}`\n"
                f"chunks_total: `{result.get('chunks_total', 0)}`\n"
                f"chunks_failed: `{result.get('chunks_failed', 0)}`\n"
                f"rows_written: `{result.get('rows_written', 0)}`\n\n"
                "```text\n"
                f"{failure_text}\n"
                "```"
            )

        summary = result.get('summary') or {}
        coverage = result.get('coverage') or {}
        type_counts = summary.get('index_type_counts') or {}
        lines = [
            f"{index_type}: rows={counts.get('rows', 0)}, codes={counts.get('codes', 0)}"
            for index_type, counts in type_counts.items()
        ]
        coverage_counts = coverage.get('index_type_counts') or {}
        coverage_lines = [
            (
                f"{index_type}: fetched_rows={counts.get('rows', 0)}, "
                f"dates={counts.get('trade_dates', 0)}, "
                f"missing={counts.get('missing_metrics', {})}"
            )
            for index_type, counts in coverage_counts.items()
        ]
        details = "\n".join(lines) if lines else result.get('reason') or "无维度明细"
        coverage_details = "\n".join(coverage_lines) if coverage_lines else "无本次覆盖率明细"
        icon = "✅" if result.get('status') == 'success' else "⚠️"
        return (
            f"{icon} *申万行业指数分析同步完成*\n\n"
            f"status: `{result.get('status')}`\n"
            f"operation: `{result.get('operation')}`\n"
            f"rows_written: `{result.get('rows_written', 0)}`\n"
            f"latest_trade_date: `{summary.get('latest_trade_date')}`\n"
            f"distinct_index_codes: `{summary.get('distinct_index_codes', 0)}`\n\n"
            "```text\n"
            f"{details}\n"
            "\n本次覆盖:\n"
            f"{coverage_details}\n"
            "```"
        )

    @staticmethod
    def _format_industry_standard_result(
        *,
        title: str,
        result: Dict[str, Any],
        readiness: Dict[str, Any],
        table_counts: Optional[Dict[str, Any]] = None,
    ) -> str:
        """格式化申万官方分类同步/重建结果。"""
        exchange_lines = []
        for item in result.get('exchanges', []) or []:
            exchange_lines.append(
                f"{item.get('exchange')}: status={item.get('status')}, "
                f"memberships={item.get('memberships_written', 0)}, "
                f"official={item.get('official_classifications_written', 0)}"
            )
        exchanges_text = "\n".join(exchange_lines) if exchange_lines else "无交易所明细"
        coverage_lines = []
        for item in readiness.get('exchange_coverage', []) or []:
            coverage_lines.append(
                f"{item.get('exchange')}: "
                f"{item.get('authoritative_memberships', 0)}/"
                f"{item.get('target_instruments', 0)} "
                f"({float(item.get('coverage_ratio', 0.0)):.2%})"
            )
        coverage_text = "\n".join(coverage_lines) if coverage_lines else "无 readiness 明细"
        table_text = ""
        if table_counts:
            table_text = (
                "\n\n表计数:\n"
                f"taxonomy={table_counts.get('industry_taxonomy', 0)}\n"
                f"history={table_counts.get('industry_classification_history', 0)}\n"
                f"memberships={table_counts.get('industry_memberships', 0)}\n"
                f"source_files={table_counts.get('industry_source_files', 0)}"
            )

        return (
            f"✅ *{title}*\n\n"
            f"status: `{result.get('status')}`\n"
            f"source: `{result.get('source')}` / `{result.get('mode')}`\n"
            f"taxonomy_nodes: `{result.get('taxonomy_nodes_written', 0)}`\n"
            f"history_rows: `{result.get('classification_history_rows_written', 0)}`\n"
            f"memberships: `{result.get('total_memberships_written', 0)}`\n"
            f"official_classifications: `{result.get('total_official_classifications_written', 0)}`\n"
            f"readiness: `{readiness.get('industry_standard_ready')}`\n\n"
            "```text\n"
            f"{exchanges_text}\n\n"
            f"{coverage_text}"
            f"{table_text}\n"
            "```"
        )

    async def handle_smart_fill_gaps_command(self, event) -> None:
        """处理 /smart_fill_gaps 命令，经托管调度路径补足大段数据缺口"""
        chat_id, command_text = event.chat_id, getattr(event, 'text', '/smart_fill_gaps')
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}")
        try:
            _, flags = self._parse_flag_args(command_text)
            params = {k: int(flags[k]) for k in ("min_gap_days", "batch_size") if k in flags}
            if "exchange" in flags:
                params["exchange"] = str(flags["exchange"]).upper()
            if "dry_run" in flags:
                params["dry_run"] = str(flags["dry_run"]).lower() not in ("false", "0", "no")
        except ValueError as exc:
            await self.task_manager.send_message(chat_id, f"❌ 参数格式错误: `{exc}`", parse_mode='markdown')
            return
        await self._dispatch_managed_quote_job(chat_id, "smart_fill_gaps", "智能缺口补足", params)

    async def handle_audit_factors_command(self, event) -> None:
        """处理 /audit_factors 与 /audit_tdx_factors 命令，经托管调度路径审计复权因子"""
        chat_id = event.chat_id
        try:
            positionals, flags = self._parse_flag_args(getattr(event, 'text', '/audit_factors'))
            exchange = str(flags.get("exchange") or (positionals[0] if positionals else "SSE")).upper()
            mode = str(flags.get("mode") or (positionals[1] if len(positionals) > 1 else "resume")).lower()
            params = {
                "exchange": exchange if exchange in ("SSE", "SZSE", "BSE") else "SSE",
                "mode": mode if mode in ("full", "resume") else "resume",
                "limit": int(flags.get("limit") or 0),
            }
        except ValueError as exc:
            await self.task_manager.send_message(chat_id, f"❌ 参数格式错误: `{exc}`", parse_mode='markdown')
            return
        await self._dispatch_managed_quote_job(chat_id, "audit_tdx_factors", "自研复权因子审计", params)

    async def handle_find_gap_and_repair_command(self, event) -> None:
        """处理 /find_gap_and_repair 命令，经托管调度路径精确逐日检测并修复缺口"""
        chat_id, command_text = event.chat_id, getattr(event, 'text', '/find_gap_and_repair')
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 聊天ID: {chat_id}")
        try:
            _, flags = self._parse_flag_args(command_text)
            params: Dict[str, Any] = {k: str(flags[k]) for k in ("start_date", "end_date") if k in flags}
            if "exchange" in flags:
                params["exchanges"] = [str(flags["exchange"]).upper()]
            if "dry_run" in flags:
                params["dry_run"] = str(flags["dry_run"]).lower() not in ("false", "0", "no")
            if "limit" in flags:
                params["limit"] = int(flags["limit"])
            if "type" in flags:
                params["instrument_types"] = [str(flags["type"]).lower()]
        except ValueError as exc:
            await self.task_manager.send_message(chat_id, f"❌ 参数格式错误: `{exc}`", parse_mode='markdown')
            return
        await self._dispatch_managed_quote_job(chat_id, "find_gap_and_repair", "精确缺口检测与修复", params)
