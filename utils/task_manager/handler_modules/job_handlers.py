"""Telegram task execution, stop, action, and callback handlers."""

import asyncio
import shlex
from types import SimpleNamespace
from typing import Any, Dict, Optional

from ..formatters import TaskManagerFormatters
from ..keyboards import TaskManagerKeyboards


class JobHandlerMixin:
    """Command and callback handlers for running, stopping, and managing jobs."""

    async def handle_stop_command(self, event) -> None:
        """处理 /stop 命令：请求停止运行中的调度任务（worker 取消在下一检查点生效）。"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        message_text = event.text if hasattr(event, 'text') else '/stop'

        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 收到命令: '{message_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}"
        )

        try:
            scheduler = self.task_manager.task_scheduler
            tokens = message_text.split()
            args = [token for token in tokens[1:] if token.strip()]

            if not args:
                snapshots = scheduler.get_worker_run_snapshots()
                if not snapshots:
                    await self.task_manager.send_message(
                        chat_id,
                        "ℹ️ 当前没有 worker 隔离任务在运行（主循环任务不在此列，亦不可经 `/stop` 停止）。",
                        parse_mode='markdown',
                    )
                    return
                lines = ["🛠 *运行中的任务:*\n"]
                for snap in snapshots:
                    lines.append(
                        f"• `{snap.get('job_id')}` run={snap.get('run_id')} "
                        f"phase={snap.get('phase')} elapsed={snap.get('elapsed_seconds')}s"
                    )
                lines.append("\n💡 使用 `/stop <任务ID>` 请求停止")
                await self.task_manager.send_message(
                    chat_id,
                    "\n".join(lines),
                    parse_mode='markdown',
                )
                return

            job_id = args[0]
            result = scheduler.request_stop_job(job_id)
            if not result["requested"]:
                # Distinguish "not running" from "running on the main loop"
                # (escape hatch / not yet opted in), which /stop cannot stop.
                main_loop_runs = scheduler.running_tasks.get(job_id)
                if main_loop_runs:
                    message = (
                        f"⚠️ 任务 `{job_id}` 正在主循环上运行（worker 隔离未启用或已显式豁免），"
                        f"`/stop` 无法停止主循环任务；需要时请使用 `/restart_system` 或等待其自然结束。"
                    )
                else:
                    message = f"⚠️ 任务 `{job_id}` 当前没有运行中的实例。"
                await self.task_manager.send_message(
                    chat_id,
                    message,
                    parse_mode='markdown',
                )
                return
            run_ids = [run.get("run_id") for run in result["runs"]]
            await self.task_manager.send_message(
                chat_id,
                (
                    f"🛑 *已请求停止* `{job_id}`\n\n"
                    f"运行实例: {', '.join(str(run_id) for run_id in run_ids)}\n"
                    f"取消将在任务下一个检查点生效（默认 ≤30s，取决于当前阶段批次粒度）。"
                ),
                parse_mode='markdown',
            )
        except Exception as e:
            self.task_manager.logger.error(
                f"[TaskManagerHandlers] 处理停止命令失败: {e}"
            )
            await self.task_manager.send_message(
                chat_id,
                f"❌ *停止命令异常*\n\n`{str(e)}`",
                parse_mode='markdown',
            )

    async def handle_callback_query(self, event) -> None:
        """处理回调查询"""
        # Telethon中chat_id属性访问
        chat_id = event.chat_id
        user_state = self._get_user_state(chat_id)

        try:
            # Telethon中data属性访问
            action, target, job_id = TaskManagerKeyboards.parse_callback_data(event.data)
            operator_principal = (
                None
                if not hasattr(event, 'sender_id')
                else f"telegram:{event.sender_id}"
            )

            # 处理不同的操作
            if action == "task_detail":
                await self._handle_task_detail(chat_id, target)
            elif action == "task_action":
                await self._handle_task_action(
                    chat_id, target, job_id, operator_principal=operator_principal
                )
            elif action == "confirm":
                await self._handle_confirmation(
                    chat_id, target, job_id, operator_principal=operator_principal
                )
            elif action == "cancel":
                await self._handle_cancellation(chat_id, target, job_id)
            elif action == "refresh":
                await self._handle_refresh(chat_id, target, job_id)
            elif action == "back":
                await self._handle_navigation(chat_id, target, job_id)
            elif action == "retry":
                await self._handle_retry(chat_id, job_id)
            elif action == "loading":
                # 忽略加载状态的点击
                pass
            elif TaskManagerKeyboards.is_separator_button(event.data):
                # 忽略分隔符按钮的点击
                pass
            else:
                await self._handle_unknown_action(chat_id, event.data)

        except Exception as e:
            await self._handle_error(chat_id, "handler_error", str(e))

    async def _handle_task_action(
        self,
        chat_id: int,
        action: str,
        job_id: str,
        *,
        operator_principal: Optional[str] = None,
    ) -> None:
        """处理任务操作"""
        user_state = self._get_user_state(chat_id)

        if await self._publish_retired_operator_entry_notice(chat_id, job_id):
            return

        if action in ["disable", "enable"]:
            # 需要确认的操作
            task_detail = await self._get_task_detail(job_id)
            if not task_detail:
                await self._handle_error(chat_id, "task_not_found", job_id)
                return

            message = TaskManagerFormatters.format_confirmation(action, task_detail.description)
            keyboard = TaskManagerKeyboards.confirmation_menu(action, job_id)

            await self._edit_message(
                chat_id,
                user_state.message_id,
                message,
                keyboard,
                parse_mode='markdown'
            )

        elif action == "run":
            # 立即执行任务
            await self._execute_task_action(
                chat_id,
                action,
                job_id,
                operator_principal=operator_principal,
            )

        else:
            await self._handle_unknown_action(chat_id, f"task_action:{action}")

    async def _handle_confirmation(
        self,
        chat_id: int,
        action: str,
        job_id: str,
        *,
        operator_principal: Optional[str] = None,
    ) -> None:
        """处理确认操作"""
        if await self._publish_retired_operator_entry_notice(chat_id, job_id):
            return

        await self._execute_task_action(
            chat_id,
            action,
            job_id,
            operator_principal=operator_principal,
        )

    async def _handle_cancellation(self, chat_id: int, action: str, job_id: str) -> None:
        """处理取消操作"""
        user_state = self._get_user_state(chat_id)

        # 返回任务详情
        await self._handle_task_detail(chat_id, job_id)

    async def _handle_refresh(self, chat_id: int, target: str, job_id: str = None) -> None:
        """处理刷新操作"""
        if target == "status":
            await self._show_task_status(chat_id, refresh=True)
        elif target == "detail" and job_id:
            await self._handle_task_detail(chat_id, job_id)
        else:
            await self._handle_unknown_action(chat_id, f"refresh:{target}")

    async def _handle_navigation(self, chat_id: int, target: str, job_id: str = None) -> None:
        """处理导航操作"""
        user_state = self._get_user_state(chat_id)

        if target == "main":
            user_state.current_view = "main"
            user_state.selected_job_id = None
            await self.handle_start_command(type('Event', (), {'chat_id': chat_id})())
        elif target == "status":
            await self._show_task_status(chat_id)
        elif target == "detail" and job_id:
            await self._handle_task_detail(chat_id, job_id)
        else:
            await self._handle_unknown_action(chat_id, f"back:{target}")

    async def _handle_retry(self, chat_id: int, job_id: str) -> None:
        """处理重试操作"""
        await self._handle_task_detail(chat_id, job_id)

    async def _handle_unknown_action(self, chat_id: int, action: str) -> None:
        """处理未知操作"""
        message = f"❓ *未知操作*\n\n操作: `{action}`\n\n请返回主页重新开始"
        keyboard = TaskManagerKeyboards.back_menu()

        await self.task_manager.send_message(
            chat_id,
            message,
            keyboard=keyboard,
            parse_mode='markdown'
        )

    async def _execute_task_action(
        self,
        chat_id: int,
        action: str,
        job_id: str,
        *,
        operator_principal: Optional[str] = None,
    ) -> None:
        """执行任务操作"""
        user_state = self._get_user_state(chat_id)

        # 发送加载消息
        action_text = {"run": "执行任务", "enable": "启用任务", "disable": "禁用任务"}.get(action, "处理任务")
        loading_message = TaskManagerFormatters.format_loading_message(action_text)
        loading_keyboard = TaskManagerKeyboards.loading_menu(action_text)

        await self._edit_message(
            chat_id,
            user_state.message_id,
            loading_message,
            loading_keyboard,
            parse_mode='markdown'
        )

        try:
            # 执行操作
            success = await self._perform_task_action(
                action,
                job_id,
                operator_principal=operator_principal,
            )

            # 显示结果
            message = TaskManagerFormatters.format_action_result(action, job_id, success)
            keyboard = TaskManagerKeyboards.action_result_menu(job_id, success)

            await self._edit_message(
                chat_id,
                user_state.message_id,
                message,
                keyboard,
                parse_mode='markdown'
            )

            # 如果操作成功，清除选中的任务ID
            if success:
                user_state.selected_job_id = None

        except Exception as e:
            await self._handle_error(chat_id, "handler_error", str(e))

    async def _perform_task_action(
        self,
        action: str,
        job_id: str,
        *,
        operator_principal: Optional[str] = None,
    ) -> bool:
        """执行任务操作"""
        try:
            from research.company_profile.operator_closure import (
                refuse_retired_operator_entry,
            )

            refuse_retired_operator_entry(job_id)
            if action == "run":
                if job_id.startswith("annual_report_asset_"):
                    return await self.task_manager.task_scheduler.execute_job_direct(
                        job_id,
                        include_dependencies=True,
                        operator_principal=operator_principal,
                    )
                return await self.task_manager.task_scheduler.run_job_now(job_id)
            elif action == "enable":
                success = await self._enable_task(job_id)
                if success:
                    # 重新加载任务配置
                    await self.task_manager.job_config_manager.load_job_configs()
                    await self.task_manager.task_scheduler.load_jobs_from_config()
                return success
            elif action == "disable":
                success = await self._disable_task(job_id)
                if success:
                    # 从调度器移除任务
                    await self.task_manager.task_scheduler.remove_job(job_id)  # 确认异步调用
                return success
            else:
                return False

        except Exception as e:
            raise Exception(f"执行任务操作失败: {str(e)}")

    async def _enable_task(self, job_id: str) -> bool:
        """启用任务"""
        try:
            from research.company_profile.operator_closure import (
                refuse_retired_operator_entry,
            )

            refuse_retired_operator_entry(job_id)
            # 更新配置
            config_path = f"scheduler_config.jobs.{job_id}.enabled"
            return await self.task_manager.config_manager.update_nested(config_path, True)

        except Exception as e:
            raise Exception(f"启用任务失败: {str(e)}")

    async def _disable_task(self, job_id: str) -> bool:
        """禁用任务"""
        try:
            from research.company_profile.operator_closure import (
                refuse_retired_operator_entry,
            )

            refuse_retired_operator_entry(job_id)
            # 更新配置
            config_path = f"scheduler_config.jobs.{job_id}.enabled"
            return await self.task_manager.config_manager.update_nested(config_path, False)

        except Exception as e:
            raise Exception(f"禁用任务失败: {str(e)}")

    async def handle_run_command(self, event) -> None:
        """处理 /run 命令，支持 /run <task_id> [日期]"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        command_text = event.text if hasattr(event, 'text') else '/run'

        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")

        # Keep manual task execution behind the same administrator boundary as
        # other mutating Telegram commands.  Reject before parsing or looking
        # up a job so an unauthenticated caller cannot probe task/config state.
        is_authorized = getattr(self.task_manager, "is_authorized", None)
        if callable(is_authorized) and not is_authorized(chat_id):
            await self.task_manager.send_message(
                chat_id,
                "⛔ *未授权操作*\n\n当前 chat_id 不在管理员白名单中。",
                parse_mode="markdown",
            )
            self.task_manager.logger.warning(
                "[TaskManagerHandlers] 拒绝未授权任务执行请求，chat_id=%s",
                chat_id,
            )
            return

        # 解析命令参数
        try:
            parts = shlex.split(command_text.strip())
        except ValueError as exc:
            await self.task_manager.send_message(
                chat_id,
                f"❌ *参数格式错误*\n\n`{exc}`",
                parse_mode='markdown',
            )
            return
        if len(parts) < 2:
            error_message = (
                "❌ *缺少任务ID*\n\n"
                "请使用: `/run <task_id> [日期|key=value...]`\n\n"
                "例如:\n"
                "• `/run system_health_check`\n"
                "• `/run daily_data_update 2026-03-27`\n\n"
                "使用 `/help` 查看可用任务列表。"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            return

        job_id = parts[1]
        if await self._publish_retired_operator_entry_notice(chat_id, job_id):
            return
        if job_id == 'futures_official_calendar_backfill' and len(parts) > 2:
            await self.handle_futures_calendar_backfill_command(
                SimpleNamespace(
                    chat_id=chat_id,
                    sender_id=user_id,
                    text='/futures_calendar_backfill ' + ' '.join(parts[2:]),
                )
            )
            return
        if job_id == 'futures_master_governance' and len(parts) > 2:
            await self.handle_futures_master_governance_command(
                SimpleNamespace(
                    chat_id=chat_id,
                    sender_id=user_id,
                    text='/futures_master_governance ' + ' '.join(parts[2:]),
                )
            )
            return
        if job_id == 'futures_master_discovery_governance' and len(parts) > 2:
            await self.handle_futures_master_discovery_governance_command(
                SimpleNamespace(
                    chat_id=chat_id,
                    sender_id=user_id,
                    text='/futures_master_discovery_governance ' + ' '.join(parts[2:]),
                )
            )
            return
        if job_id in {'futures_market_data_sync', 'futures_market_data_backfill'} and len(parts) > 2:
            await self.handle_futures_market_data_command(
                SimpleNamespace(
                    chat_id=chat_id,
                    sender_id=user_id,
                    text=f'/{job_id} ' + ' '.join(parts[2:]),
                ),
                job_id=job_id,
            )
            return

        # 解析可选的日期参数（第三个参数）
        target_date = None
        runtime_tokens = parts[2:]
        if len(parts) >= 3 and job_id == 'daily_data_update':
            target_date = self._parse_date_arg(parts[2])
            if target_date is None:
                error_message = f"❌ *日期格式错误*\n\n`{parts[2]}` 不是有效日期。\n\n请使用 `YYYY-MM-DD` 格式，例如: `/run daily_data_update 2026-03-27`"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
                return
            runtime_tokens = parts[3:]

        try:
            runtime_params = self._parse_run_runtime_parameters(runtime_tokens)
        except ValueError as exc:
            await self.task_manager.send_message(
                chat_id,
                f"❌ *参数错误*\n\n`{exc}`",
                parse_mode='markdown',
            )
            return

        self.task_manager.logger.info(
            f"[TaskManagerHandlers] 尝试立即执行任务: {job_id}, "
            f"target_date={target_date}, runtime_params={runtime_params}"
        )

        try:
            # 验证任务是否存在
            from utils import config_manager
            job_cfg = config_manager.get_nested(f'scheduler_config.jobs.{job_id}', {})

            if not job_cfg:
                error_message = f"❌ *任务不存在*\n\n任务ID: `{job_id}`\n\n请使用 `/help` 查看可用任务。"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
                return

            if not job_cfg.get('enabled', True):
                error_message = f"❌ *任务已禁用*\n\n任务ID: `{job_id}`\n\n请先启用任务后再执行。"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
                return

            # 发送开始执行通知
            date_info = f" (补数据日期: {target_date})" if target_date else ""
            start_message = f"⏳ *正在执行任务...*\n\n任务ID: `{job_id}`{date_info}\n\n请稍候，任务执行中..."
            await self.task_manager.send_message(chat_id, start_message, parse_mode='markdown')

            # 执行任务
            self.task_manager.logger.info(f"[TaskManagerHandlers] 开始执行任务: {job_id}")
            success = await self._execute_task_direct(
                chat_id,
                job_id,
                target_date=target_date,
                runtime_params=runtime_params,
                operator_principal=f"telegram:{user_id}",
            )

            if job_id.startswith("annual_report_asset_"):
                return

            if success:
                success_message = f"✅ *任务执行成功*\n\n任务ID: `{job_id}`{date_info}"
                await self.task_manager.send_message(chat_id, success_message, parse_mode='markdown')
            else:
                error_message = f"❌ *任务执行失败*\n\n任务ID: `{job_id}`{date_info}\n\n请检查日志。"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')

        except Exception as e:
            error_message = (
                f"❌ *执行任务时发生异常*\n\n"
                f"任务ID: `{job_id}`\n"
                f"错误: {str(e)}\n\n"
                f"请检查日志或稍后重试。"
            )
            await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
            self.task_manager.logger.error(f"[TaskManagerHandlers] 执行任务异常: {job_id}, 错误: {e}")

    async def _execute_task_direct(
        self,
        chat_id: int,
        job_id: str,
        target_date=None,
        runtime_params: Optional[Dict[str, Any]] = None,
        operator_principal: Optional[str] = None,
    ) -> bool:
        """直接执行任务，不通过UI交互

        Args:
            chat_id: 聊天ID
            job_id: 任务ID
            target_date: 可选，指定补数据日期（仅 daily_data_update 有效）
            runtime_params: 可选，/run key=value 传入的任务参数覆盖项
        """
        try:
            from research.company_profile.operator_closure import (
                refuse_retired_operator_entry,
            )

            refuse_retired_operator_entry(job_id)
            runtime_params = dict(runtime_params or {})
            protected_adapter_keys = {
                "operator_principal",
                "trigger_kind",
            } & set(runtime_params)
            if protected_adapter_keys:
                raise ValueError(
                    "adapter-controlled runtime parameters: "
                    + ",".join(sorted(protected_adapter_keys))
                )
            self.task_manager.logger.info(
                f"[TaskManagerHandlers] 直接执行任务: {job_id}, "
                f"target_date={target_date}, runtime_params={runtime_params}"
            )

            # 如果有 target_date 且是 daily_data_update，直接调用 scheduled_tasks
            if target_date and job_id == 'daily_data_update':
                scheduled_tasks = self._resolve_scheduled_tasks()
                from utils import config_manager
                job_cfg = config_manager.get_nested(f'scheduler_config.jobs.{job_id}', {})
                params = job_cfg.get('parameters', {})
                job_config = None
                job_config_manager = getattr(self.task_manager, 'job_config_manager', None)
                if job_config_manager and hasattr(job_config_manager, 'get_job_config'):
                    job_config = job_config_manager.get_job_config(job_id)

                success = await scheduled_tasks.daily_data_update(
                    exchanges=params.get('exchanges'),
                    target_date=target_date,
                    wait_for_market_close=False,
                    enable_trading_day_check=False,
                    instrument_types=params.get('instrument_types'),
                    job_config=job_config,
                )
                self.task_manager.logger.info(f"[TaskManagerHandlers] 任务执行结果: {job_id}, 成功: {success}")
                return success

            # 常规执行路径：通过调度器
            scheduler = self.task_manager.task_scheduler
            available_jobs = list(scheduler.jobs.keys())
            self.task_manager.logger.info(f"[TaskManagerHandlers] 调度器中的可用任务: {available_jobs}")

            if job_id not in scheduler.jobs:
                scheduled_tasks = self._resolve_scheduled_tasks()
                from utils import config_manager

                job_cfg = config_manager.get_nested(f'scheduler_config.jobs.{job_id}', {})
                if not job_cfg.get('manual_only', False):
                    self.task_manager.logger.error(f"[TaskManagerHandlers] 任务 {job_id} 不在调度器中！可用任务: {available_jobs}")
                    return False

                if getattr(scheduled_tasks, job_id, None) is None:
                    self.task_manager.logger.error(f"[TaskManagerHandlers] 手工任务函数不存在: {job_id}")
                    return False

                self.task_manager.logger.info(
                    f"[TaskManagerHandlers] 通过依赖执行器执行 manual_only 任务: {job_id}"
                )
                if runtime_params:
                    direct_kwargs = {
                        "operator_principal": operator_principal
                    } if job_id.startswith("annual_report_asset_") else {}
                    result = await scheduler.execute_job_direct(
                        job_id,
                        parameters=runtime_params,
                        include_dependencies=True,
                        **direct_kwargs,
                    )
                else:
                    direct_kwargs = {
                        "operator_principal": operator_principal
                    } if job_id.startswith("annual_report_asset_") else {}
                    result = await scheduler.execute_job_direct(
                        job_id,
                        include_dependencies=True,
                        **direct_kwargs,
                    )
                self.task_manager.logger.info(f"[TaskManagerHandlers] manual_only 任务执行结果: {job_id}, 成功: {result}")
                return bool(result)

            if runtime_params:
                direct_kwargs = {
                    "operator_principal": operator_principal
                } if job_id.startswith("annual_report_asset_") else {}
                result = await scheduler.execute_job_direct(
                    job_id,
                    parameters=runtime_params,
                    include_dependencies=True,
                    **direct_kwargs,
                )
                self.task_manager.logger.info(f"[TaskManagerHandlers] 参数化任务执行结果: {job_id}, 成功: {result}")
                return bool(result)

            if job_id.startswith("annual_report_asset_"):
                success = await scheduler.execute_job_direct(
                    job_id,
                    include_dependencies=True,
                    operator_principal=operator_principal,
                )
            else:
                success = await scheduler.run_job_now(job_id)
            self.task_manager.logger.info(f"[TaskManagerHandlers] 任务调度结果: {job_id}, 成功: {success}")
            return success

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 直接执行任务失败: {job_id}, 错误: {e}")
            import traceback
            self.task_manager.logger.error(f"[TaskManagerHandlers] 错误详情: {traceback.format_exc()}")
            return False

    async def _dispatch_managed_quote_job(
        self, chat_id: int, job_id: str, label: str, runtime_params: Dict[str, Any]
    ) -> None:
        """Dispatch a quote-maintenance job via the managed scheduler path (zero subprocess)."""
        running_tasks = getattr(self.task_manager.task_scheduler, "running_tasks", {}) or {}
        bg_tasks = self.__dict__.setdefault("_managed_quote_tasks", {})
        existing = bg_tasks.get(job_id)
        if running_tasks.get(job_id) or (existing is not None and not existing.done()):
            await self.task_manager.send_message(
                chat_id,
                f"⚠️ *{label} 已在运行中*\n\n请使用 `/status` 查看进度或 `/stop {job_id}` 请求停止。",
                parse_mode='markdown',
            )
            return
        param_desc = ", ".join(f"`{k}={v}`" for k, v in runtime_params.items()) or "默认参数"
        await self.task_manager.send_message(
            chat_id,
            f"⏳ *{label}已启动（托管调度执行）*\n\n任务: `{job_id}`\n参数: {param_desc}\n\n"
            f"可用 `/status` 查看进度、`/stop {job_id}` 取消。",
            parse_mode='markdown',
        )

        async def _runner() -> None:
            try:
                ok = await self._execute_task_direct(chat_id, job_id, runtime_params=runtime_params)
                icon, text = ("✅", "执行完成") if ok else ("❌", "执行失败或被跳过")
                await self.task_manager.send_message(chat_id, f"{icon} *{label} {text}*\n\n任务: `{job_id}`", parse_mode='markdown')
            except asyncio.CancelledError:
                await self.task_manager.send_message(chat_id, f"🛑 *{label}已取消*\n\n任务: `{job_id}`", parse_mode='markdown')
                raise
            except Exception as exc:
                self.task_manager.logger.error(f"[TaskManagerHandlers] 托管任务 {job_id} 异常: {exc}")
                await self.task_manager.send_message(chat_id, f"❌ *{label} 执行异常*\n\n错误: `{exc}`", parse_mode='markdown')
            finally:
                if bg_tasks.get(job_id) is asyncio.current_task():
                    bg_tasks.pop(job_id, None)

        bg_tasks[job_id] = asyncio.create_task(_runner())
