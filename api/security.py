"""Declarative API authentication and scope enforcement dependencies."""

from __future__ import annotations

import hmac
import os
import re
from dataclasses import dataclass
from typing import Callable, Dict, FrozenSet, List, Mapping, Optional, Tuple

from fastapi import HTTPException, Request

from utils import api_logger, config_manager

DEFAULT_AUTH_TOKENS_ENV = "QUOTE_API_AUTH_TOKENS"
COMPANY_PROFILE_TASK_TOKEN_ENV = "QUOTE_COMPANY_PROFILE_TASK_TOKEN"
ENFORCEMENT_MODE_ENV = "QUOTE_API_AUTH_ENFORCEMENT_MODE"

DEFAULT_TOKEN_SCOPES: FrozenSet[str] = frozenset({"write", "review", "sync", "admin"})
COMPANY_PROFILE_TOKEN_SCOPES: FrozenSet[str] = frozenset({"write", "review", "sync"})
_VALID_MODES: FrozenSet[str] = frozenset({"audit_log", "enforce"})
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class AuthContext:
    """Resolved authentication context attached to ``request.state.auth_context``."""

    principal: str
    scopes: FrozenSet[str]
    source: str
    authenticated: bool

    def has_scopes(self, required: FrozenSet[str]) -> bool:
        if not self.authenticated:
            return False
        return not required or "admin" in self.scopes or required.issubset(self.scopes)


def _get_auth_settings() -> Tuple[str, Tuple[str, ...], bool]:
    """Read typed API auth settings with safe fallbacks for minimal test configs."""
    default_envs = (DEFAULT_AUTH_TOKENS_ENV, COMPANY_PROFILE_TASK_TOKEN_ENV)
    try:
        auth_cfg = config_manager.get_settings().api.auth
        mode = str(getattr(auth_cfg, "enforcement_mode", "audit_log") or "audit_log").strip().lower()
        token_envs = tuple(str(n).strip() for n in (getattr(auth_cfg, "token_env_vars", ()) or ()) if str(n).strip())
        allow_headers = bool(getattr(auth_cfg, "allow_trusted_identity_headers", True))
    except Exception:
        return "audit_log", default_envs, True
    return (mode if mode in _VALID_MODES else "enforce"), (token_envs or default_envs), allow_headers


def resolve_enforcement_mode() -> str:
    """Resolve rollout mode: env override first, then typed config."""
    env_raw = os.environ.get(ENFORCEMENT_MODE_ENV)
    if env_raw is not None and env_raw.strip():
        normalized = env_raw.strip().lower()
        if normalized in _VALID_MODES:
            return normalized
        api_logger.warning("[API.AuthAudit] Invalid %s=%r; failing closed to 'enforce'", ENFORCEMENT_MODE_ENV, env_raw)
        return "enforce"
    mode, _, _ = _get_auth_settings()
    return mode


def _parse_token_entries(raw: str) -> List[Tuple[str, str, FrozenSet[str]]]:
    """Parse ``token``, ``principal:token``, or ``principal:token:s1|s2`` CSV entries."""
    entries: List[Tuple[str, str, FrozenSet[str]]] = []
    for idx, chunk in enumerate(str(raw).split(","), start=1):
        item = chunk.strip()
        if not item:
            continue
        parts = item.split(":", 2)
        if len(parts) == 1:
            entries.append((parts[0], f"api_token_{idx}", DEFAULT_TOKEN_SCOPES))
        elif len(parts) == 2:
            principal, token = parts[0].strip(), parts[1].strip()
            if token:
                entries.append((token, principal or f"api_token_{idx}", DEFAULT_TOKEN_SCOPES))
        else:
            principal, token, scopes_raw = parts[0].strip(), parts[1].strip(), parts[2].strip()
            scopes = frozenset(s.strip() for s in scopes_raw.split("|") if s.strip())
            if token:
                entries.append((token, principal or f"api_token_{idx}", scopes))
    return entries


def _load_credential_bindings(
    token_env_vars: Tuple[str, ...],
) -> Tuple[List[Tuple[str, str, FrozenSet[str], str]], Dict[str, FrozenSet[str]]]:
    """Consolidate configured token bindings and trusted principal scopes."""
    bindings: List[Tuple[str, str, FrozenSet[str], str]] = []
    principal_scopes: Dict[str, FrozenSet[str]] = {}

    for env_name in token_env_vars:
        if not _ENV_NAME_RE.match(env_name):
            continue
        raw = os.environ.get(env_name, "").strip()
        if not raw:
            continue
        if env_name == COMPANY_PROFILE_TASK_TOKEN_ENV:
            bindings.append((raw, "company_profile_task", COMPANY_PROFILE_TOKEN_SCOPES, f"env:{env_name}"))
        else:
            for token, principal, scopes in _parse_token_entries(raw):
                bindings.append((token, principal, scopes, f"env:{env_name}"))

    try:
        modules = getattr(config_manager.get_research_config(), "modules", {}) or {}
        configured = ((modules.get("official_announcement_assets") or {}).get("permissions") or {}).get("principals") or []
    except Exception:
        configured = []

    if isinstance(configured, list):
        for item in configured:
            if not isinstance(item, Mapping):
                continue
            principal = str(item.get("principal") or "").strip()
            token_env = str(item.get("token_env") or "").strip()
            scopes_raw = item.get("scopes") or []
            if not principal or not isinstance(scopes_raw, list):
                continue
            scopes = frozenset(str(s).strip() for s in scopes_raw if str(s).strip())
            if not scopes:
                continue
            principal_scopes[principal] = scopes
            if token_env and _ENV_NAME_RE.match(token_env):
                secret = os.environ.get(token_env, "").strip()
                if secret:
                    bindings.append((secret, principal, scopes, f"principal_env:{token_env}"))

    return bindings, principal_scopes


def _extract_supplied_token(request: Request) -> Tuple[Optional[str], str]:
    """Extract bearer, API key, or legacy task token from request headers."""
    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()
        if token:
            return token, "authorization_bearer"
    for header, source in (("x-api-key", "x_api_key"), ("x-quote-task-token", "x_quote_task_token")):
        value = request.headers.get(header, "").strip()
        if value:
            return value, source
    return None, "none"


def resolve_auth_context(request: Request) -> AuthContext:
    """Resolve ``AuthContext`` from tokens or trusted identity headers."""
    _, token_env_vars, allow_headers = _get_auth_settings()
    bindings, principal_scopes = _load_credential_bindings(token_env_vars)

    supplied_token, token_source = _extract_supplied_token(request)
    if supplied_token:
        matched: Optional[Tuple[str, FrozenSet[str], str]] = None
        for expected, principal, scopes, source in bindings:
            if hmac.compare_digest(supplied_token.encode("utf-8"), expected.encode("utf-8")):
                matched = (principal, scopes, f"{token_source}:{source}")
        if matched is not None:
            return AuthContext(principal=matched[0], scopes=matched[1], source=matched[2], authenticated=True)

    if allow_headers:
        candidate = str(
            getattr(request.state, "authenticated_principal", None)
            or request.headers.get("x-quote-principal", "").strip()
            or ""
        ).strip()
        if candidate and candidate in principal_scopes:
            return AuthContext(
                principal=candidate,
                scopes=principal_scopes[candidate],
                source="trusted_identity_header",
                authenticated=True,
            )
        mw_principal = getattr(request.state, "annual_report_principal", None)
        mw_scopes = getattr(request.state, "annual_report_permissions", None)
        if mw_principal and isinstance(mw_scopes, (set, frozenset)):
            return AuthContext(
                principal=str(mw_principal),
                scopes=frozenset(mw_scopes),
                source="trusted_identity_middleware",
                authenticated=True,
            )

    return AuthContext(principal="anonymous", scopes=frozenset(), source="none", authenticated=False)


def require_scopes(*scopes: str) -> Callable[[Request], AuthContext]:
    """Return a FastAPI dependency enforcing declarative auth scopes."""
    required = frozenset(str(scope).strip() for scope in scopes if str(scope).strip())

    async def _dependency(request: Request) -> AuthContext:
        ctx = resolve_auth_context(request)
        request.state.auth_context = ctx
        if ctx.has_scopes(required):
            return ctx

        mode = resolve_enforcement_mode()
        reason = "unauthenticated" if not ctx.authenticated else "insufficient_scope"
        missing = sorted(required - ctx.scopes) if ctx.authenticated else sorted(required)
        if mode == "audit_log":
            api_logger.warning(
                "[API.AuthAudit] method=%s path=%s authenticated=%s principal=%s "
                "required_scopes=%s granted_scopes=%s reason=%s",
                request.method,
                request.url.path,
                ctx.authenticated,
                ctx.principal,
                sorted(required),
                sorted(ctx.scopes),
                reason,
                extra={
                    "event": "api.auth_audit",
                    "method": request.method,
                    "path": request.url.path,
                    "authenticated": ctx.authenticated,
                    "principal": ctx.principal,
                    "required_scopes": sorted(required),
                    "granted_scopes": sorted(ctx.scopes),
                    "reason": reason,
                    "enforcement_mode": mode,
                },
            )
            return ctx

        if not ctx.authenticated:
            raise HTTPException(status_code=401, detail="authentication required", headers={"WWW-Authenticate": "Bearer"})
        raise HTTPException(status_code=403, detail=f"missing required scope(s): {', '.join(missing)}")

    return _dependency


__all__ = [
    "AuthContext",
    "COMPANY_PROFILE_TASK_TOKEN_ENV",
    "COMPANY_PROFILE_TOKEN_SCOPES",
    "DEFAULT_AUTH_TOKENS_ENV",
    "DEFAULT_TOKEN_SCOPES",
    "ENFORCEMENT_MODE_ENV",
    "require_scopes",
    "resolve_auth_context",
    "resolve_enforcement_mode",
]
