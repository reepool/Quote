"""
Middleware for the quote system API.
Provides CORS, logging, authentication, and other middleware components.
"""

import asyncio
import hmac
import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Mapping
from fastapi import Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.cors import CORSMiddleware

from database.connection import db_workload_context
from utils import access_logger, api_logger, config_manager
from utils.bounded_cache import BoundedTTLCache
from .errors import ApiErrorCode, build_standard_error_payload
from .route_profiles import RouteErrorProfile, RoutePolicyMeta, resolve_route_policy


def normalize_repeated_slashes(path: str) -> str:
    """Collapse repeated slashes while preserving a single leading slash."""
    if "//" not in path:
        return path
    return re.sub(r"/{2,}", "/", path)


class PathNormalizationMiddleware(BaseHTTPMiddleware):
    """Normalize repeated slashes in request paths before routing."""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        path = request.scope.get("path", "")
        if "//" in path:
            normalized_path = normalize_repeated_slashes(path)
            request.scope["path"] = normalized_path
            request.scope["raw_path"] = normalized_path.encode("ascii")
        return await call_next(request)


class AnnualReportTrustedIdentityMiddleware(BaseHTTPMiddleware):
    """Fail closed for protected routes declared with trusted-identity policy."""

    @staticmethod
    def _error(
        status_code: int,
        error_code: str,
        message: str,
        *,
        schema_version: str = "annual_report_error.v1",
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status_code,
            content={
                "schema_version": schema_version,
                "error_code": error_code,
                "message": message,
                "retryable": False,
                "details": {},
            },
        )

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        policy = resolve_route_policy(request)
        requires_auth, requires_diagnostic = policy.evaluate_auth(
            request.method, request.query_params
        )
        if not requires_auth:
            return await call_next(request)
        schema_version = policy.error_schema_version
        research_config = config_manager.get_research_config()
        modules = getattr(research_config, "modules", {}) or {}
        module = modules.get("official_announcement_assets", {}) or {}
        permissions = module.get("permissions", {}) or {}
        if not bool(permissions.get("trusted_identity_enabled", False)):
            return self._error(
                503,
                "authorization_boundary_unavailable",
                "trusted identity boundary is not configured",
                schema_version=schema_version,
            )

        configured_principals = permissions.get("principals")
        if not isinstance(configured_principals, list) or not configured_principals:
            return self._error(
                503,
                "authorization_boundary_unavailable",
                "trusted identity principals are not configured",
                schema_version=schema_version,
            )
        bindings: list[tuple[str, str, frozenset[str]]] = []
        principal_names: set[str] = set()
        token_env_names: set[str] = set()
        for item in configured_principals:
            if not isinstance(item, Mapping):
                return self._error(
                    503,
                    "authorization_boundary_unavailable",
                    "trusted identity principal configuration is invalid",
                    schema_version=schema_version,
                )
            principal = str(item.get("principal") or "").strip()
            token_env = str(item.get("token_env") or "").strip()
            scopes_raw = item.get("scopes")
            if (
                not principal
                or not token_env
                or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token_env) is None
                or not isinstance(scopes_raw, list)
                or not scopes_raw
                or principal in principal_names
                or token_env in token_env_names
            ):
                return self._error(
                    503,
                    "authorization_boundary_unavailable",
                    "trusted identity principal configuration is invalid",
                    schema_version=schema_version,
                )
            scopes = frozenset(
                str(scope).strip() for scope in scopes_raw if str(scope).strip()
            )
            expected = os.environ.get(token_env, "")
            if not expected or not scopes:
                return self._error(
                    503,
                    "authorization_boundary_unavailable",
                    "trusted identity credential is not configured",
                    schema_version=schema_version,
                )
            bindings.append((expected, principal, scopes))
            principal_names.add(principal)
            token_env_names.add(token_env)
        if len({secret for secret, _, _ in bindings}) != len(bindings):
            return self._error(
                503,
                "authorization_boundary_unavailable",
                "trusted identity credentials are ambiguous",
                schema_version=schema_version,
            )

        authorization = request.headers.get("authorization", "")
        supplied = (
            authorization[7:].strip()
            if authorization.lower().startswith("bearer ")
            else ""
        )
        matches = [
            (principal, scopes)
            for expected, principal, scopes in bindings
            if supplied and hmac.compare_digest(supplied, expected)
        ]
        if len(matches) != 1:
            return self._error(
                401,
                "authentication_required",
                "authentication is required",
                schema_version=schema_version,
            )
        principal, scopes = matches[0]
        asserted_principal = request.headers.get(
            "x-annual-report-principal", ""
        ).strip()
        if asserted_principal and asserted_principal != principal:
            return self._error(
                403,
                "principal_mismatch",
                "asserted principal does not match the authenticated identity",
                schema_version=schema_version,
            )
        request.state.annual_report_principal = principal
        request.state.annual_report_permissions = scopes
        permission_names = {
            "acquire": str(
                permissions.get("acquire") or "annual_report_assets:acquire"
            ).strip(),
            "read_content": str(
                permissions.get("read_content")
                or "annual_report_assets:read_content"
            ).strip(),
            "operator": str(
                permissions.get("operator") or "annual_report_assets:operator"
            ).strip(),
            "business_profile_process": str(
                permissions.get("business_profile_process")
                or "business_profile:process"
            ).strip(),
            "business_profile_diagnostic": str(
                permissions.get("business_profile_diagnostic")
                or "business_profile:diagnostic"
            ).strip(),
            "broker_risk_control_process": str(
                permissions.get("broker_risk_control_process")
                or "broker_risk_control:process"
            ).strip(),
        }
        if any(not name for name in permission_names.values()):
            return self._error(
                503,
                "authorization_boundary_unavailable",
                "trusted identity permission names are invalid",
                schema_version=schema_version,
            )
        request.state.annual_report_permission_names = permission_names
        if requires_diagnostic and policy.required_permission:
            required_scope = permission_names[policy.required_permission]
            if required_scope not in scopes:
                return self._error(
                    403,
                    "permission_denied",
                    policy.diagnostic_denied_message,
                    schema_version=schema_version,
                )
        return await call_next(request)


class LoggingMiddleware(BaseHTTPMiddleware):
    """日志中间件"""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start_time = time.time()
        request_id = str(id(request))
        client_ip = request.client.host if request.client else "unknown"
        user_agent = request.headers.get("user-agent", "unknown")

        # 记录请求信息
        access_logger.info(
            "[ACCESS] request_start method=%s url=%s client_ip=%s user_agent=%r request_id=%s",
            request.method,
            request.url,
            client_ip,
            user_agent,
            request_id,
        )

        try:
            response = await call_next(request)

            # 记录响应信息
            process_time = time.time() - start_time
            access_logger.info(
                "[ACCESS] request_complete method=%s url=%s client_ip=%s "
                "status_code=%s process_time=%.3fs request_id=%s",
                request.method,
                request.url,
                client_ip,
                response.status_code,
                process_time,
                request_id,
            )

            # 添加处理时间到响应头
            response.headers["X-Process-Time"] = str(process_time)
            response.headers["X-Request-ID"] = request_id

            return response

        except Exception as e:
            process_time = time.time() - start_time
            access_logger.error(
                "[ACCESS] request_error method=%s url=%s client_ip=%s "
                "status_code=ERROR process_time=%.3fs request_id=%s error=%r",
                request.method,
                request.url,
                client_ip,
                process_time,
                request_id,
                str(e),
            )
            raise


class ErrorHandlingMiddleware(BaseHTTPMiddleware):
    """错误处理中间件"""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        try:
            response = await call_next(request)
            return response

        except ValueError as e:
            api_logger.warning(f"[API] Validation error: {str(e)}")
            message = str(e)
            return JSONResponse(
                status_code=422,
                content=build_standard_error_payload(
                    422,
                    message,
                    error_code=ApiErrorCode.VALIDATION_ERROR,
                    details={"message": message},
                    legacy_error="Validation Error",
                ),
            )

        except PermissionError as e:
            api_logger.warning(f"[API] Permission error: {str(e)}")
            message = str(e)
            return JSONResponse(
                status_code=403,
                content=build_standard_error_payload(
                    403,
                    message,
                    error_code="PERMISSION_ERROR",
                    details={"message": message},
                    legacy_error="Permission Denied",
                ),
            )

        except FileNotFoundError as e:
            api_logger.warning(f"[API] Not found error: {str(e)}")
            message = str(e)
            return JSONResponse(
                status_code=404,
                content=build_standard_error_payload(
                    404,
                    message,
                    error_code=ApiErrorCode.NOT_FOUND,
                    details={"message": message},
                    legacy_error="Not Found",
                ),
            )

        except Exception as e:
            api_logger.error(f"[API] Unexpected error: {str(e)}", exc_info=True)
            message = "An unexpected error occurred"
            return JSONResponse(
                status_code=500,
                content=build_standard_error_payload(
                    500,
                    message,
                    error_code=ApiErrorCode.INTERNAL_ERROR,
                    details={"message": message},
                    legacy_error="Internal Server Error",
                ),
            )


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Rate-limit and shed expensive API requests before they occupy DB workers."""

    def __init__(
        self,
        app,
        requests_per_minute: int = 60,
        path_limits: dict | None = None,
        concurrency_limits: dict | None = None,
        protected_paths: dict | None = None,
        max_tracked_keys: int = 10000,
        window_seconds: float = 60.0,
    ):
        super().__init__(app)
        self.requests_per_minute = requests_per_minute
        self.window_seconds = max(float(window_seconds), 1.0)
        self.max_tracked_keys = max(int(max_tracked_keys), 1)
        self.path_limits = {
            str(path): int(limit)
            for path, limit in (path_limits or {}).items()
            if path and int(limit) > 0
        }
        self.concurrency_limits = {
            str(path): int(limit)
            for path, limit in (concurrency_limits or {}).items()
            if path and int(limit) > 0
        }
        self.protected_paths = self._normalize_protected_paths(
            protected_paths,
            self.concurrency_limits,
        )
        self.request_counts = BoundedTTLCache(
            max_entries=self.max_tracked_keys,
            ttl_seconds=self.window_seconds * 2.0,
        )
        self.active_counts = defaultdict(int)
        self.queue_counts = defaultdict(int)
        self.semaphores = {
            path: asyncio.Semaphore(config["active_limit"])
            for path, config in self.protected_paths.items()
        }

    @staticmethod
    def _normalize_protected_paths(
        protected_paths: dict | None,
        legacy_concurrency_limits: dict,
    ) -> dict:
        normalized = {}
        for path, config in (protected_paths or {}).items():
            if not path or not isinstance(config, dict):
                continue
            active_limit = int(config.get("active_limit", 0) or 0)
            if active_limit <= 0:
                continue
            normalized[str(path)] = {
                "active_limit": active_limit,
                "queue_limit": max(int(config.get("queue_limit", 0) or 0), 0),
                "queue_timeout_seconds": max(
                    float(config.get("queue_timeout_seconds", 0) or 0),
                    0.0,
                ),
                "busy_status_code": int(config.get("busy_status_code", 503) or 503),
                "retry_after_seconds": int(config.get("retry_after_seconds", 5) or 5),
            }

        # Backward-compatible path for older concurrency-only configuration.
        for path, active_limit in legacy_concurrency_limits.items():
            normalized.setdefault(
                str(path),
                {
                    "active_limit": int(active_limit),
                    "queue_limit": 0,
                    "queue_timeout_seconds": 0.0,
                    "busy_status_code": 503,
                    "retry_after_seconds": 5,
                },
            )
        return normalized

    def _matched_path_key(self, path: str, limits: dict) -> str | None:
        """Return the most specific configured prefix matching the request path."""
        matches = [prefix for prefix in limits if path.startswith(prefix)]
        if not matches:
            return None
        return max(matches, key=len)

    def _rate_limit_for_path(self, path: str) -> tuple[str, int]:
        path_key = self._matched_path_key(path, self.path_limits)
        if path_key is None:
            return "*", self.requests_per_minute
        return path_key, self.path_limits[path_key]

    def _busy_response(
        self,
        *,
        request_path: str,
        reason: str,
        config: dict,
        current_time: float,
        policy: RoutePolicyMeta | None = None,
    ) -> JSONResponse:
        retry_after = str(config.get("retry_after_seconds", 5))
        if (
            policy is not None
            and policy.rate_limit_error_profile == RouteErrorProfile.ANNUAL_REPORT_V1
        ):
            return JSONResponse(
                status_code=int(config.get("busy_status_code", 503) or 503),
                content={
                    "schema_version": policy.error_schema_version,
                    "error_code": reason,
                    "message": policy.busy_message,
                    "retryable": True,
                    "details": {
                        "active_limit": config.get("active_limit"),
                        "queue_limit": config.get("queue_limit"),
                        "queue_timeout_seconds": config.get(
                            "queue_timeout_seconds"
                        ),
                    },
                },
                headers={"Retry-After": retry_after},
            )
        busy_status_code = int(config.get("busy_status_code", 503) or 503)
        busy_message = (
            "This endpoint is temporarily busy. Please wait or retry later."
        )
        return JSONResponse(
            status_code=busy_status_code,
            content=build_standard_error_payload(
                busy_status_code,
                busy_message,
                error_code=reason,
                details={
                    "message": busy_message,
                    "path": request_path,
                    "active_limit": config.get("active_limit"),
                    "queue_limit": config.get("queue_limit"),
                    "queue_timeout_seconds": config.get("queue_timeout_seconds"),
                },
                legacy_error="Service Busy",
                timestamp=current_time,
            ),
            headers={"Retry-After": retry_after},
        )

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        client_ip = request.client.host if request.client else "unknown"
        request_path = normalize_repeated_slashes(request.url.path)
        policy = resolve_route_policy(request, path=request_path)
        current_time = time.time()
        rate_key, requests_per_minute = self._rate_limit_for_path(request_path)
        request_count_key = (client_ip, rate_key)

        # 移除过期窗口外的请求记录，避免重建整个缓存字典
        window_start = current_time - self.window_seconds
        recent_timestamps = [
            timestamp
            for timestamp in (self.request_counts.get(request_count_key) or [])
            if timestamp > window_start
        ]

        # 检查是否超过限制
        if len(recent_timestamps) >= requests_per_minute:
            self.request_counts.set(
                request_count_key,
                recent_timestamps,
                ttl_seconds=self.window_seconds * 2.0,
            )
            api_logger.warning(
                "[API] Rate limit exceeded for IP: %s path=%s limit=%s",
                client_ip,
                request_path,
                requests_per_minute,
            )
            if policy.rate_limit_error_profile == RouteErrorProfile.ANNUAL_REPORT_V1:
                return JSONResponse(
                    status_code=429,
                    content={
                        "schema_version": policy.error_schema_version,
                        "error_code": "rate_limit_exceeded",
                        "message": policy.rate_limit_message,
                        "retryable": True,
                        "details": {
                            "limit": requests_per_minute,
                            "window": "60 seconds",
                        },
                    },
                    headers={"Retry-After": "60"},
                )
            limit_message = (
                f"Too many requests. Limit is {requests_per_minute} requests per minute."
            )
            return JSONResponse(
                status_code=429,
                content=build_standard_error_payload(
                    429,
                    limit_message,
                    error_code="RATE_LIMIT_EXCEEDED",
                    details={
                        "message": limit_message,
                        "limit": requests_per_minute,
                        "window": "60 seconds",
                    },
                    legacy_error="Rate Limit Exceeded",
                    timestamp=current_time,
                ),
            )

        # 记录当前请求
        recent_timestamps.append(current_time)
        self.request_counts.set(
            request_count_key,
            recent_timestamps,
            ttl_seconds=self.window_seconds * 2.0,
        )

        concurrency_key = self._matched_path_key(request_path, self.protected_paths)
        protected_config = (
            self.protected_paths[concurrency_key]
            if concurrency_key is not None
            else None
        )
        acquired_slot = False
        if concurrency_key is not None and protected_config is not None:
            semaphore = self.semaphores[concurrency_key]
            wait_started_at = None
            if semaphore.locked():
                queue_limit = protected_config["queue_limit"]
                if queue_limit <= 0 or self.queue_counts[concurrency_key] >= queue_limit:
                    api_logger.warning(
                        "[API] Admission queue full path=%s active=%s active_limit=%s "
                        "queue=%s queue_limit=%s client_ip=%s",
                        request_path,
                        self.active_counts[concurrency_key],
                        protected_config["active_limit"],
                        self.queue_counts[concurrency_key],
                        queue_limit,
                        client_ip,
                    )
                    return self._busy_response(
                        request_path=request_path,
                        reason="ADMISSION_QUEUE_FULL",
                        config=protected_config,
                        current_time=current_time,
                        policy=policy,
                    )

                self.queue_counts[concurrency_key] += 1
                wait_started_at = time.monotonic()
                try:
                    await asyncio.wait_for(
                        semaphore.acquire(),
                        timeout=protected_config["queue_timeout_seconds"],
                    )
                    acquired_slot = True
                    waited_seconds = time.monotonic() - wait_started_at
                    api_logger.info(
                        "[API] Admission queue released path=%s wait_seconds=%.3f "
                        "active_limit=%s queue_limit=%s client_ip=%s",
                        request_path,
                        waited_seconds,
                        protected_config["active_limit"],
                        queue_limit,
                        client_ip,
                    )
                except asyncio.TimeoutError:
                    waited_seconds = time.monotonic() - wait_started_at
                    api_logger.warning(
                        "[API] Admission queue timeout path=%s wait_seconds=%.3f "
                        "active=%s active_limit=%s queue=%s queue_limit=%s client_ip=%s",
                        request_path,
                        waited_seconds,
                        self.active_counts[concurrency_key],
                        protected_config["active_limit"],
                        self.queue_counts[concurrency_key],
                        queue_limit,
                        client_ip,
                    )
                    return self._busy_response(
                        request_path=request_path,
                        reason="ADMISSION_QUEUE_TIMEOUT",
                        config=protected_config,
                        current_time=current_time,
                        policy=policy,
                    )
                finally:
                    self.queue_counts[concurrency_key] = max(
                        self.queue_counts[concurrency_key] - 1,
                        0,
                    )
            else:
                await semaphore.acquire()
                acquired_slot = True

            if acquired_slot:
                self.active_counts[concurrency_key] += 1

            if not acquired_slot:
                api_logger.warning(
                    "[API] Admission failed path=%s active=%s active_limit=%s client_ip=%s",
                    request_path,
                    self.active_counts[concurrency_key],
                    protected_config["active_limit"],
                    client_ip,
                )
                return self._busy_response(
                    request_path=request_path,
                    reason="ADMISSION_UNAVAILABLE",
                    config=protected_config,
                    current_time=current_time,
                    policy=policy,
                )

        try:
            async with db_workload_context("api"):
                response = await call_next(request)
            return response
        finally:
            if (
                concurrency_key is not None
                and protected_config is not None
                and acquired_slot
            ):
                self.active_counts[concurrency_key] -= 1
                self.semaphores[concurrency_key].release()


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """安全头中间件"""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        response = await call_next(request)

        # 添加安全相关的响应头
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        response.headers["Content-Security-Policy"] = "default-src 'self'"
        response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"

        return response


def _resolve_cors_origins(settings) -> list[str]:
    """Resolve CORS allowlist from env override or settings, stripping '*' in production."""
    env_raw = os.environ.get("QUOTE_API_CORS_ORIGINS", "")
    if env_raw.strip():
        cors_origins = [
            origin.strip() for origin in env_raw.split(",") if origin.strip()
        ]
    else:
        cors_origins = [
            str(origin).strip()
            for origin in (settings.api.cors_origins or [])
            if str(origin).strip()
        ]

    if "*" in cors_origins:
        if settings.data.env == "production":
            api_logger.warning(
                "[CORS] Stripping wildcard origin '*' in production environment"
            )
            cors_origins = [origin for origin in cors_origins if origin != "*"]
        else:
            api_logger.warning(
                "[CORS] Using wildcard origin is not recommended for production"
            )
    return cors_origins


def setup_cors(app):
    """设置CORS"""
    settings = config_manager.get_settings()
    cors_origins = _resolve_cors_origins(settings)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )


def setup_middleware(app):
    """设置所有中间件"""
    api_settings = config_manager.get_settings().api
    rate_limit_settings = api_settings.rate_limit
    resource_settings = api_settings.resource_protection
    requests_per_minute = int(rate_limit_settings.requests_per_minute)
    max_tracked_keys = int(
        getattr(rate_limit_settings, "max_tracked_keys", 10000) or 10000
    )
    path_limits = dict(rate_limit_settings.path_limits)
    concurrency_limits = dict(getattr(rate_limit_settings, 'concurrency_limits', None) or {})
    protected_paths = (
        {
            path: entry.model_dump()
            for path, entry in resource_settings.protected_paths.items()
        }
        if resource_settings.enabled
        else {}
    )

    # 设置CORS
    setup_cors(app)

    # 添加中间件（顺序很重要）
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(
        RateLimitMiddleware,
        requests_per_minute=requests_per_minute,
        path_limits=path_limits,
        concurrency_limits=concurrency_limits,
        protected_paths=protected_paths,
        max_tracked_keys=max_tracked_keys,
    )
    app.add_middleware(ErrorHandlingMiddleware)
    app.add_middleware(LoggingMiddleware)
    app.add_middleware(AnnualReportTrustedIdentityMiddleware)
    app.add_middleware(PathNormalizationMiddleware)

    api_logger.info("[API] Middleware setup completed")
