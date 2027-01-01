"""Telegram system menu and help command handlers."""

from ..formatters import TaskManagerFormatters


class SystemHandlerMixin:
    """Handlers for /start and /help commands."""

    async def handle_start_command(self, event) -> None:
        """处理 /start 命令"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        message_text = event.text if hasattr(event, 'text') else '/start'

        # 详细日志记录
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{message_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")
        self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理/start命令，chat_id: {chat_id}")

        user_state = self._get_user_state(chat_id)
        user_state.current_view = "main"
        user_state.selected_job_id = None

        message = TaskManagerFormatters.format_main_message()

        # 简化处理：暂时不使用键盘，发送带有命令提示的文本消息
        message += "\n\n*可用命令：*\n"
        message += "• `/status` - 查看任务状态\n"
        message += "• `/detail <任务ID>` - 查看任务详情\n"
        message += "• `/run <任务ID>` - 立即执行任务\n"
        message += "• `/run shareholder_shadow_sync` - 手工触发股东摘要全量刷新\n"
        message += "• `/run shareholder_reconciliation_sync` - 手工触发股东摘要周期复核与补足\n"
        message += "• `/run shareholder_incremental_sync` - 手工触发股东摘要每日增量检查\n"
        message += "• `/run hkex_instrument_master_sync` - 手工触发港股主数据 safe-write 同步\n"
        message += "• `/run index_master_governance_sync` - 手工触发A股指数主数据治理\n"
        message += "• `/run company_profile_annual_batch_sync [fiscal_year=auto|2025] [fiscal_years=2025,2026] [update_strategy=auto|triage_only|revisions_only|reconcile_only] [change_tiers=tier_1,tier_2] [dry_run=true] [limit=50]` - 每日 01:30 自动滚动增量，支持手工分波/预演（可用 `/status` 查看进度、`/stop company_profile_annual_batch_sync` 安全停止）\n"
        message += "• `/backfill_factors [交易所...] [missing|full]` - 回填复权因子\n"
        message += "• `/industry_standard_sync [force]` - 申万官方分类日更同步\n"
        message += "• `/industry_standard_rebuild [force] [drop_source_files]` - 申万官方分类全量重建\n"
        message += "• `/industry_index_analysis_sync [limit=N]` - 申万行业指数分析日频同步\n"
        message += "• `/industry_index_analysis_backfill start=YYYY-MM-DD end=YYYY-MM-DD [limit=N] [chunk=month|day|quarter|year|none]` - 申万行业指数分析历史回补\n"
        message += "• `/futures_calendar_backfill exchange=SHFE start=YYYY-MM-DD end=YYYY-MM-DD [dry_run|write] [max_days=N]` - 手工回填期货交易日历\n"
        message += "• `/futures_master_governance exchange=<EXCHANGE> [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run|write] [max_days=N]` - 期货主数据治理\n"
        message += "• `/futures_master_discovery_governance exchange=<EXCHANGE> [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run|write] [max_days=N]` - 期货主数据发现治理\n"
        message += "• `/audit_factors` - 审计自研复权因子 (TDX)\n"
        message += "• `/hkex_review pending|list|<代码> <active|suspended|delisted> [日期] [原因]` - 港股主数据人工复核\n"
        message += "• `/smart_fill_gaps` - 智能补足大段缺口\n"
        message += "• `/find_gap_and_repair` - 精确逐日修复缺口\n"
        message += "• `/reload_config` - 重载配置文件\n"
        message += "• `/help` - 查看帮助信息\n\n"
        message += "*示例：* `/detail trading_calendar_update` 或 `/reload_config`"

        self.task_manager.logger.debug(f"[TaskManagerHandlers] 发送/start响应消息到 {chat_id}")

        await self.task_manager.send_message(
            chat_id,
            message,
            parse_mode='markdown'
        )

    async def handle_help_command(self, event) -> None:
        """处理 /help 命令"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        message_text = event.text if hasattr(event, 'text') else '/help'

        # 详细日志记录
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{message_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")
        self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理/help命令，chat_id: {chat_id}")

        help_message = (
            "🤖 *Quote 任务管理器帮助*\n\n"
            "*可用命令：*\n"
            "• `/status` - 查看所有任务状态\n"
            "• `/detail <任务ID>` - 查看任务详情\n"
            "• `/run <任务ID>` - 立即执行任务\n"
            "• `/stop [任务ID]` - 查看运行中任务或请求停止（在检查点生效）\n"
            "• `/run shareholder_shadow_sync` - 手工触发股东摘要全量刷新\n"
            "• `/run shareholder_reconciliation_sync` - 手工触发股东摘要周期复核与补足\n"
            "• `/run shareholder_incremental_sync` - 手工触发股东摘要每日增量检查\n"
            "• `/run hkex_instrument_master_sync` - 手工触发港股主数据 safe-write 同步\n"
            "• `/run index_master_governance_sync` - 手工触发A股指数主数据治理\n"
            "• `/run company_profile_annual_batch_sync [fiscal_year=auto|2025] [update_strategy=auto|triage_only|revisions_only|reconcile_only] [change_tiers=tier_1,tier_2] [dry_run=true] [limit=50]` - 公司画像每日 01:30 自动滚动增量 / 手工触发\n"
            "• `/backfill <日期|开始日期 结束日期> [交易所...]` - 补齐指定日期或日期范围的缺失数据\n"
            "• `/backfill_factors [交易所...] [missing|full]` - 回填复权因子\n"
            "• `/industry_standard_sync [force]` - 申万官方分类日更同步\n"
            "• `/industry_standard_rebuild [force] [drop_source_files]` - 申万官方分类全量重建\n"
            "• `/industry_index_analysis_sync [limit=N]` - 申万行业指数分析日频同步\n"
            "• `/industry_index_analysis_backfill start=YYYY-MM-DD end=YYYY-MM-DD [limit=N] [chunk=month|day|quarter|year|none]` - 申万行业指数分析历史回补\n"
            "• `/futures_calendar_backfill exchange=SHFE start=YYYY-MM-DD end=YYYY-MM-DD [dry_run|write] [max_days=N]` - 手工回填期货交易日历\n"
            "• `/futures_master_governance exchange=<EXCHANGE> [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run|write] [max_days=N]` - 期货主数据治理\n"
            "• `/futures_master_discovery_governance exchange=<EXCHANGE> [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run|write] [max_days=N]` - 期货主数据发现治理\n"
            "• `/hkex_review pending|list|<代码> <active|suspended|delisted> [日期] [原因]` - 港股主数据人工复核\n"
            "• `/smart_fill_gaps` - 智能补足大段数据缺口 (Phase 1)\n"
            "• `/find_gap_and_repair` - 精确逐日修复所有缺口 (Phase 2)\n"
            "• `/reload_config` - 重载配置文件\n"
            "• `/help` - 显示此帮助信息\n\n"
            "*可用的任务ID：*\n"
            "• `trading_calendar_update` - 交易日历更新\n"
            "• `daily_data_update` - 每日数据更新任务\n"
            "• `system_health_check` - 系统健康检查\n"
            "• `weekly_maintenance` - 每周数据维护\n"
            "• `monthly_sync` - 每月全量数据同步\n"
            "• `cache_warm_up` - 缓存预热\n\n"
            "*研究域任务ID：*\n"
            "• `shareholder_shadow_sync` - 股东摘要手工全量刷新\n"
            "• `shareholder_reconciliation_sync` - 股东摘要周期复核与补足\n"
            "• `shareholder_incremental_sync` - 股东摘要每日增量检查\n"
            "• `industry_standard_sync` - 申万官方分类日更同步\n"
            "• `industry_standard_rebuild` - 申万官方分类全量重建\n"
            "• `industry_index_analysis_sync` - 申万指数分析日频同步\n"
            "• `industry_index_analysis_backfill` - 申万指数分析历史回补\n"
            "• `company_profile_annual_batch_sync` - 公司画像全市场年报每日滚动增量批量处理（每日 01:30 自动运行，支持手工 `/run`）\n\n"
            "*申万行业示例：*\n"
            "• `/industry_standard_sync` - 使用 source manifest 做日更，未变化则短路\n"
            "• `/industry_standard_sync force` - 强制重新拉取官方文件并同步\n"
            "• `/industry_standard_rebuild force` - 清理 strict Shenwan slice 后全量重建\n\n"
            "• `/industry_index_analysis_sync limit=20` - 小样本同步申万指数分析指标\n\n"
            "• `/industry_index_analysis_backfill start=2024-10-25 end=2024-10-25 limit=20` - 小样本回补历史申万指数分析指标\n"
            "• `/industry_index_analysis_backfill start=2023-12-01 end=2023-12-29 chunk=day` - 按日补缺申万指数分析历史缺口\n\n"
            "*期货交易日历示例：*\n"
            "• `/futures_calendar_backfill exchange=GFEX start=2022-12-22 end=2022-12-31 dry_run max_days=10`\n"
            "• `/futures_calendar_backfill exchange=DCE start=2000-06-01 end=2026-06-20 dry_run`\n\n"
            "*期货主数据治理示例：*\n"
            "• `/futures_master_governance exchange=GFEX start=2022-12-22 end=2022-12-31 dry_run max_days=10`\n"
            "• `/futures_master_governance exchange=DCE start=2000-06-01 end=2026-06-20 dry_run`\n"
            "• `/futures_master_discovery_governance exchange=DCE start=2000-06-01 end=2026-06-20 dry_run`\n\n"
            "*使用示例：*\n"
            "• `/detail trading_calendar_update`\n"
            "• `/run system_health_check`\n"
            "• `/run daily_data_update 2026-03-27`\n"
            "• `/run shareholder_shadow_sync`\n"
            "• `/run shareholder_reconciliation_sync`\n"
            "• `/run shareholder_incremental_sync`\n"
            "• `/run company_profile_annual_batch_sync dry_run=true`\n"
            "• `/run company_profile_annual_batch_sync update_strategy=triage_only fiscal_year=auto`\n"
            "• `/run company_profile_annual_batch_sync fiscal_years=2025,2026 change_tiers=tier_1,tier_2`\n"
            "• `/run company_profile_annual_batch_sync limit=50 concurrency=16`\n"
            "• `/stop company_profile_annual_batch_sync`\n"
            "• `/backfill 2026-03-27`\n"
            "• `/backfill 2026-04-09 2026-05-21 SSE SZSE BSE`\n"
            "• `/backfill_factors HKEX full`\n"
            "• `/industry_standard_sync`\n"
            "• `/industry_standard_rebuild force`\n"
            "• `/industry_index_analysis_sync limit=20`\n"
            "• `/industry_index_analysis_backfill start=2024-10-25 end=2024-10-25 limit=20`\n"
            "• `/industry_index_analysis_backfill start=2023-12-01 end=2023-12-29 chunk=day`\n"
            "• `/futures_calendar_backfill exchange=DCE start=2000-06-01 end=2026-06-20 dry_run`\n"
            "• `/futures_master_discovery_governance exchange=DCE start=2000-06-01 end=2026-06-20 dry_run`\n"
            "• `/reload_config` - 重载所有任务配置\n\n"
            "💡 *提示：*\n"
            "• 使用 `/status` 可以看到所有任务的当前状态和下次执行时间\n"
            "• 使用 `/run` 可以立即执行任何任务\n"
            "• 使用 `/reload_config` 可以在修改配置文件后热重载，无需重启进程"
        )

        await self.task_manager.send_message(
            chat_id,
            help_message,
            parse_mode='markdown'
        )
