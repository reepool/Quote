"""
FastAPI application for the quote system.
Main application entry point for the API server.
"""

import os
import uvicorn
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.exception_handlers import (
    http_exception_handler,
    request_validation_exception_handler,
)
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.middleware.httpsredirect import HTTPSRedirectMiddleware

from utils import api_logger, config_manager
from utils.llm import load_project_environment

from .routes import router
from .announcement_asset_routes import router as announcement_asset_router
from .company_profile_routes import (
    router as company_profile_router, initialize_annual_profile_tasks, close_annual_profile_tasks,
)
from .middleware import setup_middleware
from .route_profiles import (
    ANNUAL_REPORT_AUTH_POLICY,
    ANNUAL_REPORT_OPERATOR_READINESS_POLICY,
    ANNUAL_REPORT_PUBLIC_POLICY,
    RouteErrorProfile,
    apply_router_policy_map,
    resolve_route_policy,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理（经显式组合根 AppRuntime 幂等启停）。"""
    api_logger.info("[API] Starting Quote System API...")
    load_project_environment()

    from runtime.bootstrap import RuntimeMode, get_app_runtime

    runtime = get_app_runtime()
    runtime.register_annual_profile_app(app)

    # 幂等初始化纯只读 ApiRuntime；若 main.py full 已初始化则复用不重复执行
    try:
        await runtime.initialize(mode=RuntimeMode.API_READONLY)
        api_logger.info("[API] AppRuntime initialized successfully")
    except Exception as e:
        api_logger.error(f"[API] Failed to initialize AppRuntime: {e}")
        # 不阻止应用启动，但记录错误

    initialize_annual_profile_tasks(app)
    try:
        yield
    finally:
        # AppRuntime.close() joins annual-profile tasks before DB/LLM teardown.
        api_logger.info("[API] Shutting down Quote System API...")
        try:
            await runtime.close()
        except Exception as e:
            api_logger.error(f"[API] Error during shutdown: {e}")


# 创建FastAPI应用
app = FastAPI(
    title="Quote System API",
    description="A comprehensive stock quote data management system API",
    version="1.2.0",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan
)


def _uses_annual_report_error_profile(request: Request) -> bool:
    return resolve_route_policy(request).error_profile == RouteErrorProfile.ANNUAL_REPORT_V1


@app.exception_handler(HTTPException)
async def annual_report_http_exception_handler(
    request: Request,
    exc: HTTPException,
):
    if not _uses_annual_report_error_profile(request):
        return await http_exception_handler(request, exc)
    policy = resolve_route_policy(request)
    schema_version = policy.error_schema_version
    detail = exc.detail
    if isinstance(detail, dict) and detail.get("schema_version") == schema_version:
        payload = {
            "schema_version": schema_version,
            "error_code": str(detail.get("error_code") or "request_failed"),
            "message": str(detail.get("message") or "request failed"),
            "retryable": bool(detail.get("retryable", False)),
            "details": dict(detail.get("details") or {}),
        }
    else:
        payload = {
            "schema_version": schema_version,
            "error_code": "request_failed",
            "message": str(detail),
            "retryable": False,
            "details": {},
        }
    return JSONResponse(
        status_code=exc.status_code,
        content=payload,
        headers=exc.headers,
    )


@app.exception_handler(RequestValidationError)
async def annual_report_validation_exception_handler(
    request: Request,
    exc: RequestValidationError,
):
    if not _uses_annual_report_error_profile(request):
        return await request_validation_exception_handler(request, exc)
    policy = resolve_route_policy(request)
    errors = [
        {
            "location": [str(item) for item in error.get("loc", ())],
            "message": str(error.get("msg") or "invalid value"),
            "type": str(error.get("type") or "validation_error"),
        }
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=422,
        content={
            "schema_version": policy.error_schema_version,
            "error_code": "invalid_request",
            "message": "request validation failed",
            "retryable": False,
            "details": {"errors": errors},
        },
    )

# 设置中间件
setup_middleware(app)

# 声明式绑定路由器错误与鉴权策略元数据（避免路径字符串猜测）
apply_router_policy_map(
    announcement_asset_router,
    default_policy=ANNUAL_REPORT_PUBLIC_POLICY,
    endpoint_policies={
        "ensure_shared_annual_report": ANNUAL_REPORT_AUTH_POLICY,
        "get_shared_annual_report_asset_request": ANNUAL_REPORT_AUTH_POLICY,
        "cancel_shared_annual_report_asset_request": ANNUAL_REPORT_AUTH_POLICY,
        "get_shared_annual_report_readiness": ANNUAL_REPORT_OPERATOR_READINESS_POLICY,
        "stream_shared_annual_report_content": ANNUAL_REPORT_AUTH_POLICY,
    },
)

# 添加路由
app.include_router(router, prefix="/api/v1")
app.include_router(announcement_asset_router, prefix="/api/v1")
app.include_router(company_profile_router, prefix="/api/v1")


@app.get("/")
async def root():
    """根路径"""
    return {
        "message": "Quote System API",
        "version": "1.0.0",
        "docs": "/docs",
        "status": "running"
    }


@app.get("/health")
async def health_check():
    """健康检查端点"""
    from datetime import datetime
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "version": "1.0.0"
    }


if __name__ == "__main__":
    # 获取API配置（强类型 AppSettings）
    api_settings = config_manager.get_settings().api
    host = api_settings.host
    port = api_settings.port
    workers = api_settings.workers
    reload = api_settings.reload

    api_logger.info(f"[API] Starting server on {host}:{port}")

    # 开发模式
    if reload:
        uvicorn.run(
            "api.app:app",
            host=host,
            port=port,
            reload=True,
            log_level="info",
            access_log=False
        )
    # 生产模式
    else:
        uvicorn.run(
            app,
            host=host,
            port=port,
            workers=workers,
            log_level="info",
            access_log=False
        )
