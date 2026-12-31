"""
Telegram任务管理机器人消息处理器（薄组合入口）。

领域实现已拆分至 ``utils/task_manager/handler_modules/``，本模块仅保留
``TaskManagerHandlers`` 统一组合类与既有方法签名兼容层。
"""

from typing import Dict

from .handler_modules import (
    CoreHandlerMixin,
    FuturesGovernanceHandlerMixin,
    FuturesMarketHandlerMixin,
    JobHandlerMixin,
    MaintenanceHandlerMixin,
    StatusHandlerMixin,
    SystemHandlerMixin,
)
from .models import TaskManagerState


class TaskManagerHandlers(
    CoreHandlerMixin,
    SystemHandlerMixin,
    StatusHandlerMixin,
    JobHandlerMixin,
    MaintenanceHandlerMixin,
    FuturesGovernanceHandlerMixin,
    FuturesMarketHandlerMixin,
):
    """任务管理器消息处理器"""

    def __init__(self, task_manager):
        self.task_manager = task_manager
        self.user_states: Dict[int, TaskManagerState] = {}
