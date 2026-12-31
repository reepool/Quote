"""Declarative route policy metadata for error envelopes, auth, and rate limits."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, FrozenSet, Iterable, Mapping, Optional
import re

from fastapi.routing import APIRoute
from starlette.routing import Match

ROUTE_POLICY_ATTR = "__quote_route_policy__"
_FALSE_QUERY_VALUES = frozenset({"", "0", "false", "no", "off"})
_TRUE_QUERY_VALUES = frozenset({"1", "true", "yes", "on"})


class RouteErrorProfile(str, Enum):
    """Error envelope profile used by exception handlers and rate limiters."""
    DEFAULT = "default"
    ANNUAL_REPORT_V1 = "annual_report_v1"


class RouteAuthScope(str, Enum):
    """Declarative authentication/authorization scope for a route."""
    NONE = "none"
    TRUSTED_IDENTITY = "trusted_identity"
    DIAGNOSTIC = "diagnostic"


@dataclass(frozen=True)
class RoutePolicyMeta:
    """Immutable declarative error, auth, and admission policy for a route."""

    error_profile: RouteErrorProfile = RouteErrorProfile.DEFAULT
    rate_limit_error_profile: RouteErrorProfile = RouteErrorProfile.DEFAULT
    error_schema_version: str = "annual_report_error.v1"
    auth_scope: RouteAuthScope = RouteAuthScope.NONE
    requires_trusted_identity: bool = False
    trusted_identity_query_flag: Optional[str] = None
    trusted_identity_query_truthy_mode: str = "non_false"
    required_permission: Optional[str] = None
    diagnostic_query_flag: Optional[str] = None
    auth_methods: Optional[FrozenSet[str]] = None
    diagnostic_denied_message: str = "business-profile diagnostic permission is missing"
    rate_limit_group: str = "default"
    busy_message: str = "annual-report endpoint is temporarily busy"
    rate_limit_message: str = "annual-report request rate limit exceeded"
    skip_methods: FrozenSet[str] = frozenset({"OPTIONS"})

    def evaluate_auth(
        self,
        method: str,
        query_params: Mapping[str, Any] | None,
    ) -> tuple[bool, bool]:
        """Return ``(requires_trusted_identity, requires_diagnostic_scope)``."""
        upper_method = str(method or "").upper()
        if upper_method in self.skip_methods:
            return False, False
        if self.auth_methods is not None and upper_method not in self.auth_methods:
            return False, False

        params = query_params or {}
        needs_diagnostic = False
        if self.required_permission:
            if self.diagnostic_query_flag:
                raw = str(params.get(self.diagnostic_query_flag, "") or "").strip().lower()
                needs_diagnostic = raw in _TRUE_QUERY_VALUES
            else:
                needs_diagnostic = True

        needs_trusted = bool(self.requires_trusted_identity) or needs_diagnostic
        if not needs_trusted and self.trusted_identity_query_flag:
            flag = self.trusted_identity_query_flag
            if flag in params:
                raw = str(params.get(flag, "") or "").strip().lower()
                if self.trusted_identity_query_truthy_mode == "explicit_true":
                    needs_trusted = raw in _TRUE_QUERY_VALUES
                else:
                    needs_trusted = raw not in _FALSE_QUERY_VALUES
        return needs_trusted, needs_diagnostic


DEFAULT_ROUTE_POLICY = RoutePolicyMeta()

ANNUAL_REPORT_PUBLIC_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    rate_limit_error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    rate_limit_group="annual_report_assets",
)

ANNUAL_REPORT_AUTH_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    rate_limit_error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    auth_scope=RouteAuthScope.TRUSTED_IDENTITY,
    requires_trusted_identity=True,
    rate_limit_group="annual_report_assets",
)

ANNUAL_REPORT_OPERATOR_READINESS_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    rate_limit_error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    auth_scope=RouteAuthScope.TRUSTED_IDENTITY,
    trusted_identity_query_flag="operator",
    trusted_identity_query_truthy_mode="non_false",
    rate_limit_group="annual_report_assets",
)

BUSINESS_PROFILE_CANDIDATE_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.ANNUAL_REPORT_V1,
    rate_limit_error_profile=RouteErrorProfile.DEFAULT,
    auth_scope=RouteAuthScope.DIAGNOSTIC,
    required_permission="business_profile_diagnostic",
    diagnostic_query_flag="include_candidates",
    auth_methods=frozenset({"GET"}),
    rate_limit_group="company_research",
)

BUSINESS_PROFILE_HISTORY_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.DEFAULT,
    rate_limit_error_profile=RouteErrorProfile.DEFAULT,
    auth_scope=RouteAuthScope.DIAGNOSTIC,
    required_permission="business_profile_diagnostic",
    auth_methods=frozenset({"GET"}),
    rate_limit_group="company_research",
)

COMMODITY_EXPOSURES_CANDIDATE_POLICY = RoutePolicyMeta(
    error_profile=RouteErrorProfile.DEFAULT,
    rate_limit_error_profile=RouteErrorProfile.DEFAULT,
    auth_scope=RouteAuthScope.DIAGNOSTIC,
    required_permission="business_profile_diagnostic",
    diagnostic_query_flag="include_candidates",
    auth_methods=frozenset({"GET"}),
    rate_limit_group="company_research",
)


def with_route_policy(policy: RoutePolicyMeta) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Attach immutable ``RoutePolicyMeta`` to a FastAPI endpoint callable."""

    def decorator(endpoint: Callable[..., Any]) -> Callable[..., Any]:
        setattr(endpoint, ROUTE_POLICY_ATTR, policy)
        return endpoint

    return decorator


def get_endpoint_route_policy(endpoint: Any) -> Optional[RoutePolicyMeta]:
    """Return attached ``RoutePolicyMeta`` on an endpoint callable, if any."""
    policy = getattr(endpoint, ROUTE_POLICY_ATTR, None)
    return policy if isinstance(policy, RoutePolicyMeta) else None


class QuoteAPIRoute(APIRoute):
    """APIRoute subclass carrying explicit declarative ``route_policy`` metadata."""

    def __init__(self, *args: Any, route_policy: Optional[RoutePolicyMeta] = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.route_policy: RoutePolicyMeta = (
            route_policy
            or get_endpoint_route_policy(self.endpoint)
            or DEFAULT_ROUTE_POLICY
        )


def apply_router_policy_map(
    router: Any,
    *,
    default_policy: Optional[RoutePolicyMeta] = None,
    endpoint_policies: Optional[Mapping[str, RoutePolicyMeta]] = None,
) -> None:
    """Attach declarative ``route_policy`` metadata to routes in a router."""
    mapping = dict(endpoint_policies or {})
    for route in getattr(router, "routes", ()):
        endpoint = getattr(route, "endpoint", None)
        endpoint_name = getattr(endpoint, "__name__", "")
        policy = mapping.get(endpoint_name)
        if policy is None:
            policy = get_endpoint_route_policy(endpoint) or default_policy
        if policy is not None:
            setattr(route, "route_policy", policy)
            if endpoint is not None:
                setattr(endpoint, ROUTE_POLICY_ATTR, policy)


@dataclass(frozen=True)
class RoutePolicyRule:
    """Declarative fallback rule for unmatched requests or direct middleware tests."""

    policy: RoutePolicyMeta
    contains: Optional[str] = None
    suffixes: tuple[str, ...] = ()
    methods: Optional[FrozenSet[str]] = None

    def matches(self, path: str, method: str) -> bool:
        if self.methods is not None and method.upper() not in self.methods:
            return False
        if self.contains is not None and self.contains not in path:
            return False
        if self.suffixes and not path.endswith(self.suffixes):
            return False
        return bool(self.contains or self.suffixes)


_DEFAULT_FALLBACK_RULES: tuple[RoutePolicyRule, ...] = (
    RoutePolicyRule(ANNUAL_REPORT_AUTH_POLICY, contains="/annual-report-asset-requests/"),
    RoutePolicyRule(ANNUAL_REPORT_AUTH_POLICY, suffixes=("/annual-reports/ensure",), methods=frozenset({"POST"})),
    RoutePolicyRule(ANNUAL_REPORT_AUTH_POLICY, contains="/annual-report-assets/", suffixes=("/content",)),
    RoutePolicyRule(ANNUAL_REPORT_OPERATOR_READINESS_POLICY, suffixes=("/annual-report-assets/readiness",)),
    RoutePolicyRule(ANNUAL_REPORT_PUBLIC_POLICY, contains="annual-report"),
    RoutePolicyRule(BUSINESS_PROFILE_CANDIDATE_POLICY, suffixes=("/business-profile",)),
    RoutePolicyRule(BUSINESS_PROFILE_HISTORY_POLICY, suffixes=("/business-profile/history",)),
    RoutePolicyRule(COMMODITY_EXPOSURES_CANDIDATE_POLICY, suffixes=("/commodity-exposures",)),
)

_REGISTERED_FALLBACK_RULES: list[RoutePolicyRule] = list(_DEFAULT_FALLBACK_RULES)


def register_fallback_policy_rules(rules: Iterable[RoutePolicyRule]) -> None:
    """Prepend custom fallback route-policy rules (for tests or extensions)."""
    _REGISTERED_FALLBACK_RULES[0:0] = list(rules)


def _normalize_path(path: str) -> str:
    if "//" not in path:
        return path
    return re.sub(r"/{2,}", "/", path)


def _extract_policy_from_route(route: Any) -> Optional[RoutePolicyMeta]:
    policy = getattr(route, "route_policy", None)
    if isinstance(policy, RoutePolicyMeta):
        return policy
    return get_endpoint_route_policy(getattr(route, "endpoint", None))


def _match_app_route_policy(scope: Mapping[str, Any]) -> Optional[RoutePolicyMeta]:
    app = scope.get("app")
    routes = getattr(app, "routes", None)
    if not routes:
        return None
    for route in routes:
        matches_fn = getattr(route, "matches", None)
        if not callable(matches_fn):
            continue
        match, _child_scope = matches_fn(scope)
        if match == Match.FULL:
            policy = _extract_policy_from_route(route)
            if policy is not None:
                return policy
            return DEFAULT_ROUTE_POLICY
    return None


def resolve_route_policy(
    request: Any, *, path: Optional[str] = None, method: Optional[str] = None
) -> RoutePolicyMeta:
    """Resolve the declarative ``RoutePolicyMeta`` for a FastAPI request."""
    scope = getattr(request, "scope", None)
    if isinstance(scope, Mapping):
        route = scope.get("route")
        if route is not None:
            return _extract_policy_from_route(route) or DEFAULT_ROUTE_POLICY
        matched_policy = _match_app_route_policy(scope)
        if matched_policy is not None:
            return matched_policy
    if path is None:
        raw_path = (
            scope.get("path", "") if isinstance(scope, Mapping)
            else getattr(getattr(request, "url", None), "path", "")
        )
        path = str(raw_path or "")
    norm_path = _normalize_path(path)
    raw_method = (
        method if method is not None
        else (scope.get("method", "GET") if isinstance(scope, Mapping) else getattr(request, "method", "GET"))
    )
    eff_method = str(raw_method or "GET").upper()
    for rule in _REGISTERED_FALLBACK_RULES:
        if rule.matches(norm_path, eff_method):
            return rule.policy
    return DEFAULT_ROUTE_POLICY
