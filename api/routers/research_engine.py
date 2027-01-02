"""Discovery, schema inspection, single-module, and pipeline DAG routes for Research Engine v2."""

from __future__ import annotations

from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import ValidationError

from research.engine import (
    PipelineValidationError,
    ResearchEngineService,
    ResearchPipelineSpec,
    UnknownResearchModuleError,
)

from ..data_query_contract import DataQueryRoute
from ..schemas.research_engine import (
    ResearchDcfV2RunRequest,
    ResearchDcfV2RunResponse,
    ResearchEngineModuleListResponse,
    ResearchEngineModuleRunRequest,
    ResearchEngineModuleRunResponse,
    ResearchEngineModuleSchemaResponse,
    ResearchPipelineRunRequest,
    ResearchPipelineRunResponse,
)
from ..security import require_scopes
from .common import _normalize_optional_query, _query_default, get_data_manager

router = APIRouter(route_class=DataQueryRoute)

_default_engine_service = ResearchEngineService()


def _get_engine_service() -> ResearchEngineService:
    return _default_engine_service


def _build_services(dm: Any) -> Dict[str, Any]:
    services: Dict[str, Any] = {
        "company_and_analytics_read_service": getattr(
            dm, "company_and_analytics_read_service", dm
        ),
        "dcf_orchestration_service": getattr(dm, "dcf_orchestration_service", dm),
    }
    cfg = getattr(dm, "config", None) or getattr(dm, "config_manager", None)
    if cfg is None:
        from utils.config_manager import config_manager as cfg  # type: ignore[assignment]
    if cfg is not None and callable(getattr(cfg, "get_database_path", None)):
        try:
            services["quotes_db_path"] = cfg.get_database_path("quotes")
        except (KeyError, ValueError, OSError):
            pass
        try:
            services["interests_db_path"] = cfg.get_database_path("interests")
        except (KeyError, ValueError, OSError):
            pass
    return services


@router.get(
    "/research/engine/modules",
    response_model=ResearchEngineModuleListResponse,
    tags=["Research Engine"],
)
async def list_research_engine_modules(
    category: Optional[str] = Query(None, description="按模块分类筛选"),
    enabled_only: bool = Query(False, description="仅返回已启用模块"),
):
    """列出已注册的可插拔投研模块。"""
    service = _get_engine_service()
    specs = service.list_modules(
        category=_normalize_optional_query(category),
        enabled_only=bool(_query_default(enabled_only, False)),
    )
    payload = [spec.model_dump(mode="json") for spec in specs]
    return ResearchEngineModuleListResponse(count=len(payload), modules=payload)


@router.get(
    "/research/engine/modules/{module_id}/schema",
    response_model=ResearchEngineModuleSchemaResponse,
    tags=["Research Engine"],
)
async def get_research_engine_module_schema(module_id: str):
    """返回指定投研模块的完整元数据与输入/配置/输出 JSON Schema。"""
    service = _get_engine_service()
    try:
        schema = service.get_module_schema(module_id)
    except UnknownResearchModuleError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return ResearchEngineModuleSchemaResponse(**schema)


@router.post(
    "/research/engine/modules/{module_id}/run",
    response_model=ResearchEngineModuleRunResponse,
    dependencies=[Depends(require_scopes("write"))],
    tags=["Research Engine"],
)
async def run_research_engine_module(
    module_id: str,
    request: ResearchEngineModuleRunRequest,
):
    """按统一契约执行单个已注册投研模块。"""
    service = _get_engine_service()
    try:
        service.registry.get(module_id)
    except UnknownResearchModuleError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    dm = get_data_manager()
    services = _build_services(dm)
    try:
        result = await service.run_module(
            module_id,
            inputs=request.inputs,
            config=request.config,
            as_of_date=request.as_of_date,
            instrument_id=request.instrument_id,
            research_mode=request.research_mode,
            caller="api",
            services=services,
        )
    except UnknownResearchModuleError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ResearchEngineModuleRunResponse(**result.model_dump(mode="json"))


@router.post(
    "/research/engine/pipelines/run",
    response_model=ResearchPipelineRunResponse,
    dependencies=[Depends(require_scopes("write"))],
    tags=["Research Engine"],
)
async def run_research_engine_pipeline(request: ResearchPipelineRunRequest):
    """按声明式 DAG 编排执行多模块投研工作流，支持 dot-path 绑定与 PIT 截止日传播。"""
    service = _get_engine_service()
    for step in request.steps:
        if not service.registry.has(step.module_id):
            raise HTTPException(
                status_code=404,
                detail=f"Unknown research module: {step.module_id}",
            )
    dm = get_data_manager()
    services = _build_services(dm)
    try:
        spec = ResearchPipelineSpec.model_validate(request.model_dump(mode="json"))
        result = await service.run_pipeline(spec, services=services, caller="api")
    except UnknownResearchModuleError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc
    except PipelineValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ResearchPipelineRunResponse(**result.model_dump(mode="json"))


@router.post(
    "/research/dcf/run",
    response_model=ResearchDcfV2RunResponse,
    dependencies=[Depends(require_scopes("write"))],
    tags=["Research Engine"],
)
async def run_research_dcf_v2(request: ResearchDcfV2RunRequest):
    """执行投行级多阶段 DCF v2 估值（含双终值、Reverse DCF、蒙特卡洛与可选活公式底稿）。"""
    dm = get_data_manager()
    dcf_svc = getattr(dm, "dcf_orchestration_service", dm)
    try:
        result = await dcf_svc.get_research_dcf_v2_valuation(
            request.instrument_id,
            valuation_date=request.valuation_date,
            request_payload=request.model_dump(mode="json"),
        )
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(
            status_code=404,
            detail=f"DCF v2 inputs not found for instrument: {request.instrument_id}",
        )
    return ResearchDcfV2RunResponse(**result)
