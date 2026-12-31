"""Pydantic v2 schema for ``config/07_api.json`` (``api_config``)."""

from __future__ import annotations

from typing import Dict, List, Literal

from pydantic import BaseModel, ConfigDict, Field


class _DomainModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class ApiAuthSettings(_DomainModel):
    enforcement_mode: Literal["audit_log", "enforce"] = "audit_log"
    token_env_vars: List[str] = Field(
        default_factory=lambda: [
            "QUOTE_API_AUTH_TOKENS",
            "QUOTE_COMPANY_PROFILE_TASK_TOKEN",
        ]
    )
    allow_trusted_identity_headers: bool = True


class ApiRateLimitSettings(_DomainModel):
    requests_per_minute: int = Field(default=100, ge=1)
    path_limits: Dict[str, int] = Field(default_factory=dict)
    max_tracked_keys: int = Field(default=10000, ge=100)


class ProtectedPathSettings(_DomainModel):
    active_limit: int = Field(default=1, ge=1)
    queue_limit: int = Field(default=0, ge=0)
    queue_timeout_seconds: float = Field(default=30.0, ge=0.0)
    busy_status_code: int = Field(default=503, ge=400, le=599)
    retry_after_seconds: int = Field(default=5, ge=0)


class ResourceProtectionSettings(_DomainModel):
    enabled: bool = True
    reserved_task_connections: int = Field(default=8, ge=0)
    protected_paths: Dict[str, ProtectedPathSettings] = Field(default_factory=dict)


class ApiSettings(_DomainModel):
    """Schema for ``config/07_api.json`` (``api_config``)."""

    enabled: bool = True
    host: str = Field(default="0.0.0.0", min_length=1)
    port: int = Field(default=8000, ge=1, le=65535)
    workers: int = Field(default=1, ge=1)
    reload: bool = False
    report_send_timeout_seconds: float = Field(default=45.0, gt=0.0)
    auth: ApiAuthSettings = Field(default_factory=ApiAuthSettings)
    rate_limit: ApiRateLimitSettings = Field(default_factory=ApiRateLimitSettings)
    resource_protection: ResourceProtectionSettings = Field(
        default_factory=ResourceProtectionSettings
    )
    cors_origins: List[str] = Field(
        default_factory=lambda: [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://localhost:8000",
            "http://127.0.0.1:8000",
        ]
    )


__all__ = [
    "ApiAuthSettings",
    "ApiRateLimitSettings",
    "ApiSettings",
    "ProtectedPathSettings",
    "ResourceProtectionSettings",
]
