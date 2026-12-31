"""Telegram status, task detail, and execution history read handlers."""

from typing import List, Optional, Tuple

from utils import task_manager_logger

from ..formatters import TaskManagerFormatters
from ..keyboards import TaskManagerKeyboards
from ..models import TaskStatus, TaskStatusInfo


class StatusHandlerMixin:
    """Read-only status, detail, and history command handlers."""

    async def handle_status_command(self, event) -> None:
        """处理 /status 命令"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        message_text = event.text if hasattr(event, 'text') else '/status'

        # 详细日志记录
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{message_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")
        self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理/status命令，chat_id: {chat_id}")

        await self._show_task_status_simple(chat_id)
        await self._send_worker_run_details(chat_id)

    async def _send_worker_run_details(self, chat_id) -> None:
        """Show active worker-loop run details (phase, progress, elapsed)."""
        try:
            scheduler = self.task_manager.task_scheduler
            snapshots = scheduler.get_worker_run_snapshots()
            if not snapshots:
                return
            lines = ["🛠 *运行中的工作线程任务:*\n"]
            for snap in snapshots:
                remaining = ""
                max_runtime = snap.get("max_runtime_seconds")
                if max_runtime:
                    remaining_seconds = max(0, float(max_runtime) - float(snap.get("elapsed_seconds") or 0))
                    remaining = f" | 剩余上限 {remaining_seconds:.0f}s"
                progress = snap.get("progress") or {}
                progress_text = (
                    ", ".join(f"{key}={value}" for key, value in progress.items())
                    if progress
                    else "-"
                )
                lines.append(
                    f"• `{snap.get('job_id')}` run={snap.get('run_id')} "
                    f"phase={snap.get('phase')} elapsed={snap.get('elapsed_seconds')}s "
                    f"| 进度: {progress_text}{remaining}"
                )
            lines.append("\n💡 使用 `/stop <任务ID>` 请求停止运行中的任务")
            await self.task_manager.send_message(
                chat_id,
                "\n".join(lines),
                parse_mode='markdown',
            )
        except Exception as e:
            self.task_manager.logger.warning(
                f"[TaskManagerHandlers] 显示工作线程任务详情失败: {e}"
            )

    async def handle_detail_command(self, event) -> None:
        """处理 /detail 命令"""
        chat_id = event.chat_id
        user_id = event.sender_id if hasattr(event, 'sender_id') else 'Unknown'
        command_text = event.text if hasattr(event, 'text') else '/detail'

        # 详细日志记录
        self.task_manager.logger.info(f"[TaskManagerHandlers] 收到命令: '{command_text}' | 用户ID: {user_id} | 聊天ID: {chat_id}")
        self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理/detail命令: {command_text}, chat_id: {chat_id}")

        # 解析命令参数
        parts = command_text.split()
        if len(parts) < 2:
            error_message = (
                "❌ *参数错误*\n\n"
                "请指定要查看的任务ID。\n\n"
                "*格式：* `/detail <任务ID>`\n\n"
                "*示例：* `/detail trading_calendar_update`\n\n"
                "使用 `/help` 查看所有可用的任务ID。"
            )
            await self.task_manager.send_message(
                chat_id,
                error_message,
                parse_mode='markdown'
            )
            return

        job_id = parts[1]
        self.task_manager.logger.debug(f"[TaskManagerHandlers] 查看任务详情: {job_id}")

        try:
            await self._handle_task_detail(chat_id, job_id)
        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 处理/detail命令失败: {e}")
            error_message = (
                f"❌ *获取任务详情失败*\n\n"
                f"任务ID: `{job_id}`\n"
                f"错误: {str(e)}\n\n"
                f"请检查任务ID是否正确，使用 `/help` 查看可用任务。"
            )
            await self.task_manager.send_message(
                chat_id,
                error_message,
                parse_mode='markdown'
            )

    async def _handle_task_detail(self, chat_id: int, job_id: str) -> None:
        """处理任务详情查看"""
        user_state = self._get_user_state(chat_id)
        user_state.current_view = "detail"
        user_state.selected_job_id = job_id

        try:
            # 直接获取任务详情并显示，避免复杂对象处理
            await self._show_task_detail_safe(chat_id, job_id)

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 处理任务详情失败: {e}")
            import traceback
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 错误堆栈: {traceback.format_exc()}")

            # 发送基本错误信息
            error_message = (
                f"❌ *获取任务详情失败*\n\n"
                f"任务ID: `{job_id}`\n"
                f"错误: {str(e)}\n\n"
                f"请检查任务ID是否正确，或稍后重试。"
            )

            await self.task_manager.send_message(
                chat_id,
                error_message,
                parse_mode='markdown'
            )

    async def _show_task_detail_safe(self, chat_id: int, job_id: str) -> None:
        """安全显示任务详情，避免复杂对象处理"""
        try:
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 安全获取任务详情: {job_id}")

            if await self._publish_retired_operator_entry_notice(chat_id, job_id):
                return

            # 从配置文件直接获取信息
            from utils import config_manager
            job_cfg = config_manager.get_nested(f'scheduler_config.jobs.{job_id}', {})

            if not job_cfg:
                error_message = f"❌ *任务不存在*\n\n任务ID: `{job_id}`\n\n请使用 `/help` 查看可用任务。"
                await self.task_manager.send_message(chat_id, error_message, parse_mode='markdown')
                return

            # 构建基本任务信息
            description = job_cfg.get('description', job_id)
            enabled = job_cfg.get('enabled', True)
            trigger_cfg = job_cfg.get('trigger', {})
            parameters = job_cfg.get('parameters', {})

            # 状态判断
            status_emoji = "🟢" if enabled else "🔴"
            status_text = "运行中" if enabled else "已禁用"

            # 触发器描述
            trigger_type = trigger_cfg.get('type', 'unknown')
            if trigger_type == 'cron':
                hour = trigger_cfg.get('hour', '*')
                minute = trigger_cfg.get('minute', '*')
                day_of_week = trigger_cfg.get('day_of_week', '*')
                trigger_desc = f"定时执行 - {minute}分 {hour}时 (周{day_of_week})"
            elif trigger_type == 'interval':
                hours = trigger_cfg.get('hours', 0)
                minutes = trigger_cfg.get('minutes', 0)
                if hours > 0:
                    trigger_desc = f"间隔执行 - 每{hours}小时"
                elif minutes > 0:
                    trigger_desc = f"间隔执行 - 每{minutes}分钟"
                else:
                    trigger_desc = "间隔执行"
            else:
                trigger_desc = f"未知类型: {trigger_type}"

            # 构建消息
            message = (
                f"📝 *任务详情*\n\n"
                f"🏷️ *任务名称:* {description}\n"
                f"🆔 *任务ID:* `{job_id}`\n"
                f"{status_emoji} *状态:* {status_text}\n\n"
                f"⏰ *触发器信息*\n"
                f"类型: {trigger_desc}\n\n"
            )

            # 添加参数信息
            if parameters:
                message += f"🔧 *配置参数*\n"
                for key, value in parameters.items():
                    if isinstance(value, (list, dict)):
                        value_str = str(len(value)) + " 项"
                    else:
                        value_str = str(value)
                    message += f"   {key}: {value_str}\n"
                message += "\n"

            message += f"💡 *提示*\n使用 `/status` 查看所有任务状态"

            # 发送消息
            await self.task_manager.send_message(
                chat_id,
                message,
                parse_mode='markdown'
            )

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务详情显示成功: {job_id}")

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 安全显示任务详情失败: {e}")
            raise

    async def _show_task_status_simple(self, chat_id: int, refresh: bool = False) -> None:
        """显示任务状态（简化版，不使用键盘）"""
        try:
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 开始显示任务状态到 {chat_id}")

            # 获取任务状态
            running_tasks, disabled_tasks, total_tasks = await self._get_all_tasks_status()

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 获取到任务状态，准备格式化消息")

            command_hint = "\n\n**💡 可用命令:**\n"
            command_hint += "• `/run <任务ID>` - 立即执行\n"
            command_hint += "• `/detail <任务ID>` - 查看详情\n"
            command_hint += "• `/help` - 获取更多帮助"

            # 格式化状态消息
            messages = TaskManagerFormatters.format_task_status_messages(
                running_tasks,
                disabled_tasks,
                total_tasks,
            )

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 发送状态消息到 {chat_id}")

            # 发送消息（不使用键盘）
            try:
                for index, message in enumerate(messages):
                    if index == len(messages) - 1:
                        message += command_hint
                    await self.task_manager.send_message(
                        chat_id,
                        message,
                        parse_mode='markdown'
                    )
            except Exception as send_error:
                if "Message was too long" not in str(send_error):
                    raise

                self.task_manager.logger.warning(
                    "[TaskManagerHandlers] 状态消息过长，使用紧凑摘要重试"
                )
                compact_messages = TaskManagerFormatters.format_task_status_messages(
                    running_tasks,
                    disabled_tasks,
                    total_tasks,
                    max_chars=2400,
                )
                for index, compact_message in enumerate(compact_messages):
                    if index == len(compact_messages) - 1:
                        compact_message += command_hint
                    await self.task_manager.send_message(
                        chat_id,
                        compact_message,
                        parse_mode='markdown'
                    )

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 状态消息发送完成")

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 显示任务状态失败: {str(e)}")
            import traceback
            self.task_manager.logger.error(f"[TaskManagerHandlers] 异常堆栈: {traceback.format_exc()}")
            await self._handle_error_simple(chat_id, "scheduler_error", str(e))

    async def _show_task_status(self, chat_id: int, refresh: bool = False) -> None:
        """显示任务状态"""
        user_state = self._get_user_state(chat_id)
        user_state.current_view = "status"

        # 发送加载消息
        if refresh:
            loading_message = TaskManagerFormatters.format_loading_message("刷新任务状态")
        else:
            loading_message = TaskManagerFormatters.format_loading_message("获取任务状态")

        loading_keyboard = TaskManagerKeyboards.loading_menu("加载状态")
        sent_message = await self.task_manager.send_message(
            chat_id,
            loading_message,
            keyboard=loading_keyboard,
            parse_mode='markdown'
        )
        user_state.message_id = sent_message.id if hasattr(sent_message, 'id') else None

        try:
            # 获取任务状态
            running_tasks, disabled_tasks, total_tasks = await self._get_all_tasks_status()

            # 格式化状态消息
            message = TaskManagerFormatters.format_task_status_summary(
                running_tasks, disabled_tasks, total_tasks
            )
            keyboard = TaskManagerKeyboards.task_status_menu(running_tasks, disabled_tasks)

            # 编辑消息
            await self._edit_message(chat_id, user_state.message_id, message, keyboard, parse_mode='markdown')

        except Exception as e:
            await self._handle_error(chat_id, "scheduler_error", str(e))

    async def _get_all_tasks_status(self) -> Tuple[List[TaskStatusInfo], List[TaskStatusInfo], int]:
        """获取所有任务状态"""
        try:
            task_manager_logger.info("[TaskManagerHandlers] 开始获取所有任务状态")

            # 获取调度器状态
            scheduler_status = self.task_manager.task_scheduler.get_all_jobs_status()
            task_manager_logger.debug(f"[TaskManagerHandlers] 调度器状态获取成功，任务数量: {len(scheduler_status.get('jobs', {}))}")

            # 获取配置信息
            job_configs = self.task_manager.job_config_manager.job_configs
            task_manager_logger.debug(f"[TaskManagerHandlers] 任务配置数量: {len(job_configs)}")

            total_jobs = len(job_configs)
            task_manager_logger.info(f"[TaskManagerHandlers] 总任务数: {total_jobs}")

            if total_jobs == 0:
                self.task_manager.logger.warning("[TaskManagerHandlers] 没有找到任何任务配置")
                return [], [], 0

            # 处理任务状态
            running_tasks = []
            disabled_tasks = []
            total_tasks = 0
            from research.company_profile.operator_closure import is_retired_operator_entry

            for job_id, job_config in job_configs.items():
                if is_retired_operator_entry(job_id):
                    self.task_manager.logger.debug(
                        f"[TaskManagerHandlers] 跳过已断开入口: {job_id}"
                    )
                    continue
                total_tasks += 1
                self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理任务: {job_id}")

                # 优先检查任务是否在配置中被禁用
                if not job_config.enabled:
                    task_info = TaskStatusInfo(
                        job_id=job_id,
                        description=job_config.description,
                        status=TaskStatus.DISABLED,
                        enabled=False,
                        in_scheduler=False,
                        next_run_time=None,
                        trigger_info=None, # 触发器信息对于禁用任务不重要
                        parameters=job_config.parameters
                    )
                    disabled_tasks.append(task_info)
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id} 已禁用，直接添加到禁用列表")
                    continue # 处理下一个任务

                # 处理JobConfig对象或字典数据
                if hasattr(job_config, '__dict__'):
                    # 处理trigger对象，将其转换为字典格式
                    trigger_dict = None
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: 处理JobConfig对象")

                    # 使用APScheduler的类型检查而不是检查__dict__属性
                    from apscheduler.triggers.cron import CronTrigger
                    from apscheduler.triggers.interval import IntervalTrigger
                    from apscheduler.triggers.date import DateTrigger

                    trigger_obj = job_config.trigger
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: Trigger对象类型: {type(trigger_obj).__name__}")

                    if isinstance(trigger_obj, CronTrigger):
                        # CronTrigger对象，提取其参数
                        self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: 处理CronTrigger")
                        # 安全地获取每个字段，如果不存在则使用默认值 '*'
                        trigger_dict = {
                            'type': 'cron',
                            'year': str(getattr(trigger_obj, 'year', '*')),
                            'month': str(getattr(trigger_obj, 'month', '*')),
                            'day': str(getattr(trigger_obj, 'day', '*')),
                            'week': str(getattr(trigger_obj, 'week', '*')),
                            'day_of_week': str(getattr(trigger_obj, 'day_of_week', '*')),
                            'hour': str(getattr(trigger_obj, 'hour', '*')),
                            'minute': str(getattr(trigger_obj, 'minute', '*')),
                            'second': str(getattr(trigger_obj, 'second', '*')),
                            'timezone': str(getattr(trigger_obj, 'timezone', 'Asia/Shanghai'))
                        }
                    elif isinstance(trigger_obj, IntervalTrigger):
                        # IntervalTrigger对象，提取其参数
                        self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: 处理IntervalTrigger")
                        interval = trigger_obj.interval
                        hours = int(interval.total_seconds() // 3600)
                        minutes = int((interval.total_seconds() % 3600) // 60)
                        seconds = int(interval.total_seconds() % 60)

                        trigger_dict = {
                            'type': 'interval',
                            'hours': hours,
                            'minutes': minutes,
                            'seconds': seconds,
                            'timezone': str(getattr(trigger_obj, 'timezone', 'Asia/Shanghai'))
                        }
                    elif isinstance(trigger_obj, DateTrigger):
                        # DateTrigger对象，提取其参数
                        self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: 处理DateTrigger")
                        trigger_dict = {
                            'type': 'date',
                            'run_date': str(getattr(trigger_obj, 'run_date', None)),
                            'timezone': str(getattr(trigger_obj, 'timezone', 'Asia/Shanghai'))
                        }
                    elif trigger_obj is None and getattr(job_config, 'manual_only', False):
                        self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id}: manual_only任务无Trigger")
                        trigger_dict = {
                            'type': 'manual_only',
                            'classname': 'NoneType',
                            'repr': 'manual_only'
                        }
                    else:
                        self.task_manager.logger.warning(f"[TaskManagerHandlers] 任务 {job_id}: 未知的Trigger类型: {type(trigger_obj).__name__}")
                        trigger_dict = {
                            'type': 'unknown',
                            'classname': type(trigger_obj).__name__,
                            'repr': repr(trigger_obj)
                        }

                    config_dict = {
                        'enabled': job_config.enabled,
                        'manual_only': getattr(job_config, 'manual_only', False),
                        'description': job_config.description,
                        'trigger': trigger_dict,
                        'parameters': job_config.parameters,
                        'max_instances': job_config.max_instances,
                        'misfire_grace_time': job_config.misfire_grace_time,
                        'coalesce': job_config.coalesce
                    }
                else:
                    config_dict = job_config

                task_info = TaskStatusInfo.from_scheduler_data(
                    job_id,
                    scheduler_status,
                    config_dict
                )

                self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id} 状态: {task_info.status.value}")

                if task_info.status == TaskStatus.DISABLED:
                    disabled_tasks.append(task_info)
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id} 已添加到禁用列表")
                else:
                    running_tasks.append(task_info)
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务 {job_id} 已添加到运行列表")

            # 按描述排序
            running_tasks.sort(key=lambda x: x.description)
            disabled_tasks.sort(key=lambda x: x.description)

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务统计 - 运行中: {len(running_tasks)}, 禁用: {len(disabled_tasks)}, 总计: {total_tasks}")

            return running_tasks, disabled_tasks, total_tasks

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 获取任务状态失败: {str(e)}")
            import traceback
            self.task_manager.logger.error(f"[TaskManagerHandlers] 异常堆栈: {traceback.format_exc()}")
            raise Exception(f"获取任务状态失败: {str(e)}")

    async def _get_task_detail(self, job_id: str) -> Optional[TaskStatusInfo]:
        """获取任务详情"""
        try:
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 开始获取任务详情: {job_id}")

            from research.company_profile.operator_closure import is_retired_operator_entry

            if is_retired_operator_entry(job_id):
                return None

            # 获取调度器状态
            scheduler_status = self.task_manager.task_scheduler.get_all_jobs_status()
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 调度器状态获取成功")

            # 获取配置信息
            job_config = self.task_manager.job_config_manager.job_configs.get(job_id)
            if not job_config:
                self.task_manager.logger.warning(f"[TaskManagerHandlers] 任务配置不存在: {job_id}")
                return None

            self.task_manager.logger.debug(f"[TaskManagerHandlers] 任务配置类型: {type(job_config)}")

            # 直接从配置文件获取trigger信息，避免处理APScheduler对象
            try:
                config_dict = {}

                if hasattr(job_config, '__dict__'):
                    # JobConfig对象
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理JobConfig对象")
                    config_dict = {
                        'enabled': getattr(job_config, 'enabled', True),
                        'description': getattr(job_config, 'description', job_id),
                        'parameters': getattr(job_config, 'parameters', {}),
                        'max_instances': getattr(job_config, 'max_instances', 1),
                        'misfire_grace_time': getattr(job_config, 'misfire_grace_time', 300),
                        'coalesce': getattr(job_config, 'coalesce', True)
                    }
                else:
                    # 字典数据
                    self.task_manager.logger.debug(f"[TaskManagerHandlers] 处理字典配置")
                    config_dict = job_config.copy()

                # 从配置文件获取trigger信息，避免APScheduler对象问题
                from utils import config_manager
                job_cfg = config_manager.get_nested(f'scheduler_config.jobs.{job_id}', {})
                trigger_cfg = job_cfg.get('trigger', {})

                # 安全地创建trigger字典
                trigger_dict = {
                    'type': trigger_cfg.get('type', 'unknown'),
                    'second': trigger_cfg.get('second', 0),
                    'minute': trigger_cfg.get('minute', '*'),
                    'hour': trigger_cfg.get('hour', '*'),
                    'day': trigger_cfg.get('day', '*'),
                    'month': trigger_cfg.get('month', '*'),
                    'day_of_week': trigger_cfg.get('day_of_week', '*'),
                    'hours': trigger_cfg.get('hours', 0),
                    'minutes': trigger_cfg.get('minutes', 0),
                    'seconds': trigger_cfg.get('seconds', 0),
                    'timezone': trigger_cfg.get('timezone', 'Asia/Shanghai')
                }

                config_dict['trigger'] = trigger_dict
                self.task_manager.logger.debug(f"[TaskManagerHandlers] 配置字典准备完成")

            except Exception as config_error:
                self.task_manager.logger.error(f"[TaskManagerHandlers] 处理配置失败: {config_error}")
                # 使用基本配置
                config_dict = {
                    'enabled': True,
                    'description': job_id,
                    'trigger': {'type': 'unknown', 'error': 'Config processing failed'},
                    'parameters': {}
                }

            # 创建TaskStatusInfo对象
            try:
                task_info = TaskStatusInfo.from_scheduler_data(
                    job_id,
                    scheduler_status,
                    config_dict
                )
                self.task_manager.logger.debug(f"[TaskManagerHandlers] TaskStatusInfo创建成功")
                return task_info

            except Exception as create_error:
                self.task_manager.logger.error(f"[TaskManagerHandlers] 创建TaskStatusInfo失败: {create_error}")
                import traceback
                self.task_manager.logger.debug(f"[TaskManagerHandlers] 堆栈: {traceback.format_exc()}")

                # 手动创建基本的TaskStatusInfo
                from ..models import TaskTriggerInfo, TaskStatus
                trigger_info = TaskTriggerInfo(
                    trigger_type="unknown",
                    description="处理失败时显示的基本信息"
                )

                return TaskStatusInfo(
                    job_id=job_id,
                    description=config_dict.get('description', job_id),
                    enabled=config_dict.get('enabled', True),
                    in_scheduler=job_id in scheduler_status.get('jobs', {}),
                    status=TaskStatus.ERROR,
                    trigger_info=trigger_info,
                    parameters=config_dict.get('parameters', {})
                )

        except Exception as e:
            self.task_manager.logger.error(f"[TaskManagerHandlers] 获取任务详情失败: {e}")
            import traceback
            self.task_manager.logger.debug(f"[TaskManagerHandlers] 完整错误堆栈: {traceback.format_exc()}")
            raise Exception(f"获取任务详情失败: {str(e)}")

    async def _get_task_executions(self, job_id: str, limit: int = 5) -> List:
        """获取任务执行历史"""
        try:
            # 从监控器获取执行历史
            recent_executions = self.task_manager.task_scheduler.scheduler_monitor.get_recent_executions(limit * 2)  # 获取更多记录用于过滤

            # 过滤指定任务的执行记录
            task_executions = []
            for execution in recent_executions:
                if execution.get('job_id') == job_id:
                    task_executions.append(execution)
                    if len(task_executions) >= limit:
                        break

            return task_executions

        except Exception as e:
            # 如果获取执行历史失败，返回空列表而不是抛出异常
            return []
