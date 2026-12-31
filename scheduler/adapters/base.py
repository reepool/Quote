"""Shared base mixin and live-lookup helpers for scheduler domain adapters.

All module-level collaborators that tests may monkeypatch on ``scheduler.tasks``
(e.g. ``data_manager``, ``config_manager``, ``asyncio``, ``DateUtils``,
``subprocess``, ``BacktestDataMaintenance``, ``BacktestRolloutPolicy``,
``_run_backtest_stage``, ``_run_index_constituent_history_stage``,
``_quote_database_path``) are resolved dynamically through
``sys.modules.get("scheduler.tasks")`` so 100% of existing monkeypatch tests
remain compatible without duplicating business logic.
"""

from __future__ import annotations

import asyncio as _default_asyncio
import subprocess as _default_subprocess
import sys
from typing import Any, Optional

from data_manager import DataManager, data_manager as _default_data_manager
from research.backtest_data.index_constituent_history_backfill import (
    CoreIndexConstituentHistoryBackfill as _default_index_backfill,
)
from research.backtest_data.maintenance import (
    BacktestDataMaintenance as _default_backtest_maintenance,
)
from research.backtest_data.rollout import (
    BacktestRolloutPolicy as _default_backtest_rollout_policy,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import _format_instrument_master_governance_summary
from utils import config_manager as _default_config_manager
from utils import scheduler_logger as _default_scheduler_logger
from utils.cache import cache_manager as _default_cache_manager
from utils.date_utils import DateUtils as _default_date_utils


def _tasks_module() -> Any:
    return sys.modules.get("scheduler.tasks")


def _resolve_tasks_attr(name: str, fallback: Any) -> Any:
    mod = _tasks_module()
    if mod is not None and hasattr(mod, name):
        return getattr(mod, name)
    return fallback


def get_data_manager() -> Any:
    return _resolve_tasks_attr("data_manager", _default_data_manager)


def get_config_manager() -> Any:
    return _resolve_tasks_attr("config_manager", _default_config_manager)


def get_scheduler_logger() -> Any:
    return _resolve_tasks_attr("scheduler_logger", _default_scheduler_logger)


def get_asyncio() -> Any:
    return _resolve_tasks_attr("asyncio", _default_asyncio)


def get_subprocess() -> Any:
    return _resolve_tasks_attr("subprocess", _default_subprocess)


def get_date_utils() -> Any:
    return _resolve_tasks_attr("DateUtils", _default_date_utils)


def get_cache_manager() -> Any:
    return _resolve_tasks_attr("cache_manager", _default_cache_manager)


def get_backtest_data_maintenance() -> Any:
    return _resolve_tasks_attr("BacktestDataMaintenance", _default_backtest_maintenance)


def get_backtest_rollout_policy() -> Any:
    return _resolve_tasks_attr("BacktestRolloutPolicy", _default_backtest_rollout_policy)


def get_core_index_constituent_history_backfill() -> Any:
    return _resolve_tasks_attr(
        "CoreIndexConstituentHistoryBackfill", _default_index_backfill
    )


def _quote_database_path() -> str:
    dm = get_data_manager()
    cm = get_config_manager()
    db = getattr(getattr(dm, "db_ops", None), "db", None)
    return str(getattr(db, "db_path", None) or cm.get_database_path("quotes"))


def get_quote_database_path() -> str:
    helper = _resolve_tasks_attr("_quote_database_path", _quote_database_path)
    return helper()


def _domain_task_target(service_prop: str, method_name: str) -> Any:
    dm = get_data_manager()
    inst = getattr(dm, "__dict__", {})
    if (
        isinstance(dm, DataManager)
        and hasattr(type(dm), service_prop)
        and method_name not in inst
    ):
        return getattr(getattr(dm, service_prop), method_name)
    return getattr(dm, method_name)


def _ca_task_target(service_prop: str, method_name: str) -> Any:
    """Route directly to corporate_actions/ services while honoring test overrides."""
    dm = get_data_manager()
    inst = getattr(dm, "__dict__", {})
    if (
        isinstance(dm, DataManager)
        and hasattr(type(dm), service_prop)
        and method_name not in inst
    ):
        return getattr(getattr(dm, service_prop), method_name)
    return getattr(dm, method_name)


class BaseSchedulerAdapterMixin:
    """Shared lifecycle and report delivery plumbing for ``ScheduledTasks``."""

    def __init__(self) -> None:
        self.config = get_config_manager()
        self.bot_config = self.config.get_telegram_config()
        self.telegram_enabled = self.bot_config.enabled
        self._bot = None
        self._active_tasks: set = set()

    @property
    def bot(self) -> Any:
        if self._bot is None and self.telegram_enabled:
            from utils import TelegramBot

            self._bot = TelegramBot()
        return self._bot

    @bot.setter
    def bot(self, value: Any) -> None:
        self._bot = value

    async def initialize(self, debug: bool = False) -> None:
        """Initialize scheduled task runtime."""
        get_scheduler_logger().info("[Scheduler] Initializing scheduled tasks...")
        if debug and self.telegram_enabled:
            try:
                await self.bot.send_scheduler_notification(
                    "定时任务系统已启动，开始加载任务...", "info"
                )
            except Exception as exc:
                get_scheduler_logger().error(
                    "[Scheduler] Failed to send notification: %s", exc
                )

    async def _send_task_report(
        self,
        report_data: dict,
        report_type: str,
        task_name: str,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Dispatch a task report on the main loop when running in a worker loop."""
        from utils import worker_context

        if worker_context.get_current_run_state() is not None:
            return await worker_context.run_on_main_loop(
                lambda: self._deliver_task_report(
                    report_data=report_data,
                    report_type=report_type,
                    task_name=task_name,
                    job_config=job_config,
                )
            )
        return await self._deliver_task_report(
            report_data=report_data,
            report_type=report_type,
            task_name=task_name,
            job_config=job_config,
        )

    async def _deliver_task_report(
        self,
        report_data: dict,
        report_type: str,
        task_name: str,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Deliver a task report on the current event loop without recursion guard."""
        aio = get_asyncio()
        logger = get_scheduler_logger()
        cm = get_config_manager()
        try:
            if (
                isinstance(report_data.get("instrument_master_governance"), dict)
                and not report_data.get("instrument_master_governance_summary")
            ):
                report_data["instrument_master_governance_summary"] = (
                    _format_instrument_master_governance_summary(
                        report_data.get("instrument_master_governance")
                    )
                )

            should_send = bool(
                job_config and hasattr(job_config, "report") and job_config.report
            )
            if not should_send or not self.telegram_enabled:
                logger.debug(
                    "[Scheduler] Task %s report disabled or Telegram not enabled",
                    task_name,
                )
                return False

            report_timeout_seconds = int(
                cm.get_nested("api_config.report_send_timeout_seconds", 45) or 45
            )
            summary_sent = await aio.wait_for(
                self.bot.send_report_notification(
                    {
                        "report_type": report_type,
                        "task_name": task_name,
                        **report_data,
                    },
                    report_type,
                ),
                timeout=report_timeout_seconds,
            )

            detail_failures = 0
            detail_messages = [
                str(item)
                for item in (report_data.get("detail_messages") or [])[:20]
                if str(item).strip()
            ]
            report_status = str(report_data.get("status") or "").strip().lower()
            detail_level = (
                "success"
                if report_status == "success"
                else "warning"
                if report_status in {"warning", "degraded", "partial"}
                else "error"
                if report_status in {"error", "failed", "blocked"}
                else "info"
            )
            for index, detail_message in enumerate(detail_messages, start=1):
                try:
                    await aio.wait_for(
                        self.bot.send_data_notification(
                            detail_message,
                            level=detail_level,
                        ),
                        timeout=report_timeout_seconds,
                    )
                except Exception as exc:
                    detail_failures += 1
                    logger.warning(
                        "[Scheduler] Task %s detail report %s/%s failed: %s",
                        task_name,
                        index,
                        len(detail_messages),
                        exc,
                    )

            logger.info(
                "[Scheduler] Task %s report sent: summary=%s details=%s detail_failures=%s",
                task_name,
                bool(summary_sent),
                len(detail_messages),
                detail_failures,
            )
            return bool(summary_sent)
        except aio.TimeoutError:
            logger.warning(
                "[Scheduler] Task %s report send timed out; task result is preserved",
                task_name,
            )
            return False
        except Exception as exc:
            logger.error(
                "[Scheduler] Failed to send task report for %s: %s", task_name, exc
            )
            return False
