"""System status and task start API schemas."""

from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field


class SystemStatusResponse(BaseModel):
    """增强系统状态响应模型"""
    data_manager: Dict[str, Any]
    database: Dict[str, Any]
    data_sources: Dict[str, bool]
    timestamp: datetime

    # 新增字段
    change_watermarks: Dict[str, Any] = Field(default_factory=dict)
    trading_calendar_status: Dict[str, Any] = Field(default_factory=dict)
    data_quality_metrics: Dict[str, Any] = Field(default_factory=dict)
    recent_gaps: List[Dict[str, Any]] = Field(default_factory=list)


class TaskStartResponse(BaseModel):
    """后台任务启动响应模型"""
    success: bool = Field(..., description="是否成功提交后台任务")
    message: str = Field(..., description="任务启动说明")
    data: Dict[str, Any] = Field(default_factory=dict, description="任务参数摘要")
    timestamp: datetime = Field(..., description="任务提交时间")
