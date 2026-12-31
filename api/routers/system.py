"""System health, status, and worker-run API routes."""

from datetime import datetime
from fastapi import APIRouter, HTTPException
from ..data_query_contract import DataQueryRoute
from ..schemas import SystemStatusResponse
from .common import get_data_manager

router = APIRouter(route_class=DataQueryRoute)

@router.get("/health", response_model=SystemStatusResponse, tags=["System"])
async def health_check():
    """系统健康检查"""
    try:
        # 复用 /system/status 的逻辑，确保返回的数据结构与 SystemStatusResponse 模型匹配
        status_data = await get_data_manager().get_system_status()
        if not status_data:
            raise HTTPException(status_code=503, detail="System status is unavailable.")
        
        return SystemStatusResponse(**status_data)

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"health check failed: {str(e)}")


@router.get("/system/status", response_model=SystemStatusResponse, tags=["System"])
async def get_system_status():
    """获取系统状态"""
    try:
        return await get_data_manager().get_system_status()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get system status: {str(e)}")


@router.get("/system/worker-runs", tags=["System"])
async def get_worker_runs():
    """获取当前在 worker 事件循环上运行的调度任务详情（run_id、阶段、进度、耗时）。"""
    try:
        from scheduler.scheduler import task_scheduler

        return {
            "runs": task_scheduler.get_worker_run_snapshots(),
            "generated_at": datetime.now().isoformat(),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get worker runs: {str(e)}")
