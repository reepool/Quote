"""Shared Telegram handler helpers, parsers, and DI resolvers."""

import shlex
import sys
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import NonCallableMock

from ..formatters import TaskManagerFormatters
from ..keyboards import TaskManagerKeyboards
from ..models import TaskManagerState


def _get_explicit_attr(obj: Any, attr: str) -> Any:
    """Read an attribute without triggering Mock auto-creation of fake children."""
    if obj is None:
        return None
    if isinstance(obj, NonCallableMock):
        if attr in obj.__dict__:
            return obj.__dict__[attr]
        children = obj.__dict__.get("_mock_children")
        if isinstance(children, dict) and attr in children:
            return children[attr]
        return None
    return getattr(obj, attr, None)


class CoreHandlerMixin:
    """Shared utilities and dependency resolvers for TaskManagerHandlers."""

    def _resolve_scheduled_tasks(self) -> Any:
        """Resolve the scheduled_tasks executor via DI without importing scheduler.

        Lookup order:
        1. ``self.task_manager.scheduler.scheduled_tasks``
        2. ``self.task_manager.task_scheduler.scheduled_tasks``
        3. ``self.task_manager.scheduled_tasks``
        4. ``sys.modules["scheduler.tasks"].scheduled_tasks`` (already-loaded test patch fallback)
        """
        task_manager = getattr(self, "task_manager", None)
        for sched_attr in ("scheduler", "task_scheduler"):
            sched = _get_explicit_attr(task_manager, sched_attr)
            if sched is None:
                continue
            if isinstance(sched, NonCallableMock):
                executor = sched.__dict__.get("scheduled_tasks")
            else:
                executor = getattr(sched, "scheduled_tasks", None)
            if executor is not None:
                return executor

        direct = _get_explicit_attr(task_manager, "scheduled_tasks")
        if direct is not None:
            return direct

        scheduler_tasks_mod = sys.modules.get("scheduler.tasks")
        mod_executor = getattr(scheduler_tasks_mod, "scheduled_tasks", None) if scheduler_tasks_mod is not None else None
        if mod_executor is not None:
            return mod_executor

        raise RuntimeError(
            "scheduled_tasks executor is not attached to scheduler/task_manager"
        )

    def _resolve_futures_reporting_helper(self, name: str) -> Any:
        """Resolve futures reporting helpers from research.futures.reporting.

        Falls back to / respects monkeypatches on an already-loaded
        ``scheduler.tasks`` module without creating a ``utils -> scheduler`` import.
        """
        scheduler_tasks_mod = sys.modules.get("scheduler.tasks")
        try:
            if name == "_summarize_futures_master_governance_results":
                from research.futures.reporting import (
                    _summarize_futures_master_governance_results as canonical,
                )
            elif name == "_format_futures_market_data_scheduler_reports":
                from research.futures.reporting import (
                    _format_futures_market_data_scheduler_reports as canonical,
                )
            else:
                raise ValueError(f"Unsupported futures reporting helper: {name}")
        except ImportError:
            if scheduler_tasks_mod is not None:
                fallback = getattr(scheduler_tasks_mod, name, None)
                if fallback is not None:
                    return fallback
            raise

        if scheduler_tasks_mod is not None:
            patched = getattr(scheduler_tasks_mod, name, None)
            if patched is not None and patched is not canonical:
                return patched
        return canonical

    async def _publish_retired_operator_entry_notice(
        self, chat_id: int, job_id: str
    ) -> bool:
        from research.company_profile.operator_closure import (
            is_retired_operator_entry,
            retired_operator_entry_notice,
        )

        if not is_retired_operator_entry(job_id):
            return False
        await self.task_manager.send_message(
            chat_id,
            retired_operator_entry_notice(job_id),
            parse_mode="markdown",
        )
        return True

    async def _edit_message(self, chat_id: int, message_id: int, text: str,
                           keyboard: List = None, parse_mode: str = None) -> None:
        """编辑消息"""
        try:
            await self.task_manager.edit_message(
                chat_id,
                message_id,
                text,
                keyboard=keyboard,
                parse_mode=parse_mode
            )
        except Exception as e:
            # 如果编辑失败，发送新消息
            await self.task_manager.send_message(
                chat_id,
                text,
                keyboard=keyboard,
                parse_mode=parse_mode
            )

    def _get_user_state(self, chat_id: int) -> TaskManagerState:
        """获取用户状态"""
        if chat_id not in self.user_states:
            self.user_states[chat_id] = TaskManagerState(chat_id=chat_id)
        return self.user_states[chat_id]

    def cleanup_user_state(self, chat_id: int) -> None:
        """清理用户状态"""
        if chat_id in self.user_states:
            del self.user_states[chat_id]

    async def _handle_error(self, chat_id: int, error_type: str, details: str = None) -> None:
        """处理错误情况"""
        user_state = self._get_user_state(chat_id)
        job_id = user_state.selected_job_id

        message = TaskManagerFormatters.format_error_message(error_type, details)
        keyboard = TaskManagerKeyboards.error_menu(error_type, job_id)

        if user_state.message_id:
            await self._edit_message(chat_id, user_state.message_id, message, keyboard, parse_mode='markdown')
        else:
            await self.task_manager.send_message(chat_id, message, keyboard=keyboard, parse_mode='markdown')

    async def _handle_error_simple(self, chat_id: int, error_type: str, details: str = None) -> None:
        """处理错误情况（简化版）"""
        message = TaskManagerFormatters.format_error_message(error_type, details)

        # 发送错误消息（不使用键盘）
        await self.task_manager.send_message(
            chat_id,
            message,
            parse_mode='markdown'
        )

    def _parse_date_arg(self, date_str: str):
        """解析日期字符串，返回 date 对象或 None"""
        from datetime import datetime as _dt
        try:
            return _dt.strptime(date_str, '%Y-%m-%d').date()
        except ValueError:
            return None

    @staticmethod
    def _split_csv_arg(value: Optional[str]) -> Optional[List[str]]:
        if not value:
            return None
        items = [item.strip() for item in str(value).replace(';', ',').split(',') if item.strip()]
        return items or None

    @staticmethod
    def _parse_flag_args(command_text: str) -> Tuple[List[str], Dict[str, Any]]:
        tokens = shlex.split(str(command_text or "").strip())[1:]
        positionals, flags, i = [], {}, 0
        while i < len(tokens):
            tok = tokens[i]
            if tok.startswith("--"):
                raw = tok[2:]
                if "=" in raw:
                    key, val = raw.split("=", 1)
                    flags[key.replace("-", "_").lower()] = val
                elif i + 1 < len(tokens) and not tokens[i + 1].startswith("--"):
                    flags[raw.replace("-", "_").lower()], i = tokens[i + 1], i + 1
                else:
                    flags[raw.replace("-", "_").lower()] = True
            else:
                positionals.append(tok)
            i += 1
        return positionals, flags

    def _parse_run_runtime_parameters(self, tokens: List[str]) -> Dict[str, Any]:
        """解析 `/run <task_id> key=value` 的通用运行参数。"""
        list_keys = {
            'categories',
            'change_tiers',
            'exchanges',
            'fiscal_years',
            'instrument_ids',
            'target_instrument_ids',
            'target_symbols',
            'report_periods',
            'scope_ids',
            'scopes',
            'series_ids',
            'series_types',
            'source_event_keys',
            'source_profiles',
            'venues',
            'commodity_ids',
            'frequencies',
            'field_families',
            'document_types',
        }
        aliases = {
            'end': 'end_date',
            'start': 'start_date',
        }
        params: Dict[str, Any] = {}
        for token in tokens:
            if '=' not in token:
                flag = token.strip().lower()
                if flag == 'dry_run':
                    params['dry_run'] = True
                    continue
                if flag == 'write':
                    params['dry_run'] = False
                    continue
                raise ValueError(f"不支持的参数 `{token}`，请使用 key=value 或 dry_run/write")

            raw_key, raw_value = token.split('=', 1)
            key = aliases.get(raw_key.strip(), raw_key.strip())
            if not key:
                raise ValueError(f"参数名不能为空: `{token}`")
            if key in {"operator_principal", "trigger_kind"}:
                raise ValueError(f"参数 `{key}` 由认证适配器控制")

            value_text = raw_value.strip()
            lowered = value_text.lower()
            if key in list_keys:
                value: Any = [item.strip() for item in value_text.split(',') if item.strip()]
            elif lowered in {'true', 'yes', 'y'}:
                value = True
            elif lowered in {'false', 'no', 'n'}:
                value = False
            elif lowered in {'none', 'null'}:
                value = None
            else:
                try:
                    value = int(value_text)
                except ValueError:
                    value = value_text
            params[key] = value
        return params
