"""Asynchronous, provider-neutral common LLM gateway."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import random
import time
import uuid
from contextlib import AsyncExitStack
from dataclasses import asdict, dataclass, replace
from typing import Any, Callable, Mapping, Optional, Protocol
from urllib.parse import urlsplit, urlunsplit

from .budget import LlmRunBudget
from .errors import (
    LlmAuthenticationError,
    LlmCancelledError,
    LlmConfigurationError,
    LlmDeadlineExceededError,
    LlmError,
    LlmResponseParseError,
    LlmResponseTruncatedError,
    LlmSchemaValidationError,
    LlmTransientTransportError,
    safe_provider_error,
)
from .models import LlmConfig, LlmMessage, LlmProfile, LlmRequest, LlmResponse, LlmUsage
from .orchestration import LlmPoolCoordinatorRegistry, ProviderCoordinatorRegistry
from .rate_limit import ProfileLimiterRegistry
from .schema import compact_schema_instruction, normalize_schema, validate_data
from .transport import (
    AsyncTransport,
    HttpxOpenAICompatibleTransport,
    TransportResponse,
    _split_content_text,
    bind_stream_summary_sink,
    reset_stream_summary_sink,
)

llm_logger = logging.getLogger("LLM")
_GLOBAL_LIMITERS = ProfileLimiterRegistry()
_GLOBAL_PROVIDER_COORDINATORS = ProviderCoordinatorRegistry()
_GLOBAL_POOL_COORDINATORS = LlmPoolCoordinatorRegistry()
_LINEAGE_METADATA_KEYS = {
    "workload",
    "run_id",
    "stage",
    "stage_sequence",
    "business_item_key",
    "input_hash",
}
@dataclass
class _ExecutionBudget:
    execution_deadline: Optional[float] = None
    execution_started: Optional[float] = None

    def start(self, *, now: float, timeout_seconds: float) -> float:
        if self.execution_deadline is None:
            self.execution_started = now
            self.execution_deadline = now + timeout_seconds
        return self.execution_deadline

    def remaining(self, now: float) -> Optional[float]:
        if self.execution_deadline is None:
            return None
        return self.execution_deadline - now


class LlmClientProtocol(Protocol):
    async def complete(self, request: LlmRequest) -> LlmResponse: ...


class LlmClient:
    """Common OpenAI-compatible client with fail-closed governance."""

    def __init__(
        self,
        config: LlmConfig | Mapping[str, Any],
        *,
        transport: Optional[AsyncTransport] = None,
        environment: Optional[Mapping[str, str]] = None,
        limiter_registry: Optional[ProfileLimiterRegistry] = None,
        provider_coordinator_registry: Optional[
            ProviderCoordinatorRegistry
        ] = None,
        pool_coordinator_registry: Optional[LlmPoolCoordinatorRegistry] = None,
        owns_transport: Optional[bool] = None,
        random_source: Callable[[], float] = random.random,
        physical_budget: LlmRunBudget | None = None,
    ) -> None:
        self.physical_budget = physical_budget
        self.config = config if isinstance(config, LlmConfig) else LlmConfig.from_mapping(config)
        if transport is None:
            (
                max_connections,
                max_keepalive_connections,
            ) = LlmConfig.shared_transport_connection_limits(
                tuple(self.config.provider_resources.values())
            )
            self.transport = HttpxOpenAICompatibleTransport(
                max_connections=max_connections,
                max_keepalive_connections=max_keepalive_connections,
            )
        else:
            self.transport = transport
        self.environment = environment if environment is not None else os.environ
        self.limiter_registry = limiter_registry or _GLOBAL_LIMITERS
        self.provider_coordinator_registry = (
            provider_coordinator_registry or _GLOBAL_PROVIDER_COORDINATORS
        )
        self.pool_coordinator_registry = (
            pool_coordinator_registry or _GLOBAL_POOL_COORDINATORS
        )
        self._owns_transport = transport is None or bool(owns_transport)
        self._random_source = random_source
        self._closed = False

    async def complete(self, request: LlmRequest) -> LlmResponse:
        """Execute a stable logical profile through a route or direct fallback."""
        if self.physical_budget is None:
            return await self._complete_with_route(request)
        try:
            async with asyncio.timeout(self.physical_budget.remaining()):
                return await self._complete_with_route(request)
        except TimeoutError as exc:
            self.physical_budget.cancel("business_entry_deadline_exhausted")
            raise LlmDeadlineExceededError("business entry deadline exhausted") from exc
        except asyncio.CancelledError:
            self.physical_budget.cancel()
            raise
        except LlmCancelledError as exc:
            try:
                self.physical_budget.remaining()
            except LlmDeadlineExceededError:
                self.physical_budget.cancel("business_entry_deadline_exhausted")
                raise LlmDeadlineExceededError("business entry deadline exhausted") from exc
            self.physical_budget.cancel()
            raise

    async def _complete_with_route(self, request: LlmRequest) -> LlmResponse:
        if self._closed:
            raise LlmConfigurationError("LLM client is closed")
        if not self.config.enabled:
            raise LlmConfigurationError("LLM gateway is disabled")
        logical_profile = str(request.profile or "").strip()
        route = self.config.route_for_profile(logical_profile)
        budget = _ExecutionBudget()
        if route is None:
            response = await self._complete_concrete(request, budget=budget)
            profile = self.config.profiles[logical_profile]
            source_label = profile.source_label or f"{profile.provider}:{response.model}"
            route_fingerprint = self.config.route_fingerprint(logical_profile)
            attempt = {
                "source_label": source_label,
                "selected_profile": profile.name,
                "model": response.model,
                "attempt_sequence": 1,
                "request_id": response.request_id,
                "provider_request_id": response.provider_request_id,
                "status": "success",
                "attempt_count": response.attempt_count,
                "latency_ms": response.latency_ms,
            }
            lineage = dict(response.lineage)
            lineage.update({
                "logical_profile": logical_profile,
                "selected_profile": profile.name,
                "llm_source": source_label,
                "route_fingerprint": route_fingerprint,
                "failover_count": 0,
                "attempts": [attempt],
            })
            return replace(
                response,
                source_label=source_label,
                logical_profile=logical_profile,
                selected_profile=profile.name,
                route_fingerprint=route_fingerprint,
                failover_count=0,
                attempts=(attempt,),
                lineage=lineage,
            )
        return await self._complete_routed(
            request,
            logical_profile=logical_profile,
            pool_name=route.pool,
            budget=budget,
        )

    async def _complete_routed(
        self,
        request: LlmRequest,
        *,
        logical_profile: str,
        pool_name: str,
        budget: _ExecutionBudget,
    ) -> LlmResponse:
        route_request_id = uuid.uuid4().hex
        pool = self.config.pools[pool_name]
        concrete_profiles = self.config.concrete_profiles_for(logical_profile)
        queue_timeout = (
            float(request.queue_timeout_seconds)
            if request.queue_timeout_seconds is not None
            else min(profile.queue_timeout_seconds for profile in concrete_profiles)
        )
        if not math.isfinite(queue_timeout) or queue_timeout <= 0:
            raise LlmConfigurationError(
                "queue_timeout_seconds must be finite and positive"
            )
        route_fingerprint = self.config.route_fingerprint(logical_profile)
        logical_request_hash = stable_hash({
            "logical_profile": logical_profile,
            "route_fingerprint": route_fingerprint,
            "messages": [
                LlmMessage.from_value(message).to_provider()
                for message in request.messages
            ],
            "response_schema": request.response_schema,
            "schema_name": request.schema_name,
            "schema_version": request.schema_version,
            "temperature": request.temperature,
            "max_output_tokens": request.max_output_tokens,
            "metadata": self._lineage_metadata(request.metadata),
        })
        correlation = self._lineage_metadata(request.metadata)
        correlation.update({
            "logical_profile": logical_profile,
            "request_hash": logical_request_hash,
        })
        coordinator = self.pool_coordinator_registry.get(self.config, pool_name)
        lease = await coordinator.acquire(
            deadline=time.monotonic() + queue_timeout,
            correlation=correlation,
        )
        attempts: list[dict[str, Any]] = []
        excluded_sources: set[str] = set()
        if self.physical_budget is not None:
            excluded_sources.update(
                self.physical_budget.hard_excluded_source_labels()
            )
        metadata_logical = request.metadata.get("logical_request_id")
        logical_request_id = (
            str(metadata_logical) if metadata_logical else route_request_id
        )
        failover_count = 0
        pending_failover_error: Optional[str] = None
        failover_started_at: Optional[float] = None
        failover_recorded = False
        last_error: Optional[LlmError] = None
        selected_profile: Optional[str] = None
        selected_source: Optional[str] = None
        try:
            while True:
                try:
                    selection_deadline = budget.execution_deadline or (
                        time.monotonic() + queue_timeout
                    )
                    if (
                        budget.execution_deadline is not None
                        and budget.execution_deadline - time.monotonic()
                        < pool.failover.min_attempt_seconds
                    ):
                        raise LlmDeadlineExceededError()
                    selection = await lease.select_member(
                        logical_profile=logical_profile,
                        deadline=selection_deadline,
                        excluded_sources=tuple(excluded_sources),
                        failover=bool(excluded_sources),
                    )
                except LlmError as exc:
                    # A failed source may leave no eligible member. Preserve
                    # that source's classified terminal error instead of
                    # replacing a provider 429/503/timeout with the scheduler's
                    # generic "no eligible member" error. Deadline, cancel,
                    # and configuration errors remain authoritative.
                    if last_error is None or exc.code in {
                        "deadline_exceeded",
                        "cancelled",
                        "configuration_error",
                    }:
                        last_error = exc
                    break
                if excluded_sources:
                    failover_count += 1
                selected_profile = selection.selected_profile
                selected_source = selection.source_label
                profile = self.config.profiles[selected_profile]
                routed_attempt_timeout = self._routed_attempt_timeout_seconds(
                    request=request,
                    profile=profile,
                    logical_profile=logical_profile,
                    pool=pool,
                    selected_source=selected_source,
                    excluded_sources=excluded_sources,
                    failover_count=failover_count,
                    budget=budget,
                )
                prefer_failover_at_output_cap = self._has_higher_cap_alternate(
                    pool=pool,
                    logical_profile=logical_profile,
                    profile=profile,
                    selected_source=selected_source,
                    excluded_sources=excluded_sources,
                    failover_count=failover_count,
                )
                source_attempt_started = time.monotonic()
                source_attempt_failures: list[dict[str, Any]] = []
                try:
                    response = await self._complete_concrete(
                        request,
                        profile_override=profile,
                        budget=budget,
                        attempt_failures=source_attempt_failures,
                        routed_attempt_timeout_seconds=routed_attempt_timeout,
                        logical_request_id=logical_request_id,
                        source_label=selected_source,
                        prefer_failover_at_output_cap=prefer_failover_at_output_cap,
                    )
                except LlmError as exc:
                    last_error = exc
                    await lease.finish_member(
                        success=False,
                        error_code=exc.code,
                        status_code=exc.status_code,
                        attempt_failures=source_attempt_failures,
                    )
                    attempt = {
                        "source_label": selected_source,
                        "selected_profile": selected_profile,
                        "model": request.model or profile.model,
                        "attempt_sequence": len(attempts) + 1,
                        "request_id": exc.request_id,
                        "error_code": exc.code,
                        "status_code": exc.status_code,
                        "attempt_count": exc.attempt_count,
                        "attempt_failures": list(source_attempt_failures),
                        "latency_ms": self._elapsed_ms(source_attempt_started),
                    }
                    attempts.append(attempt)
                    excluded_sources.add(selected_source)
                    if self.physical_budget is not None:
                        self.physical_budget.note_source_error(
                            source_label=selected_source,
                            error_code=exc.code,
                        )
                    llm_logger.warning(
                        "event=llm.route.source_failed pool=%s logical_profile=%s "
                        "source_label=%s selected_profile=%s route_request_id=%s "
                        "error_code=%s attempt_count=%s failover_count=%s "
                        "transport_error_type=%s transport_phase=%s "
                        "transport_exception_type=%s",
                        pool_name,
                        logical_profile,
                        selected_source,
                        selected_profile,
                        route_request_id,
                        exc.code,
                        exc.attempt_count,
                        failover_count,
                        exc.transport_error_type,
                        exc.transport_phase,
                        exc.transport_exception_type,
                    )
                    can_failover = self._can_failover(
                        error=exc,
                        pool=pool,
                        failover_count=failover_count,
                        budget=budget,
                    )
                    if not can_failover:
                        if pending_failover_error is not None:
                            await lease.record_failover(
                                error_code=pending_failover_error,
                                succeeded=False,
                                latency_ms=self._elapsed_ms(failover_started_at),
                            )
                            failover_recorded = True
                        break
                    if pending_failover_error is None:
                        pending_failover_error = exc.code
                        failover_started_at = time.monotonic()
                    if exc.code == "authentication_error":
                        llm_logger.warning(
                            "event=llm.route.auth_failover pool=%s "
                            "logical_profile=%s source_label=%s request_id=%s",
                            pool_name,
                            logical_profile,
                            selected_source,
                            exc.request_id,
                        )
                    llm_logger.info(
                        "event=llm.route.failover_selected pool=%s "
                        "logical_profile=%s failed_source=%s error_code=%s "
                        "failover_count=%s remaining_seconds=%s",
                        pool_name,
                        logical_profile,
                        selected_source,
                        exc.code,
                        failover_count,
                        budget.remaining(time.monotonic()),
                    )
                    continue

                await lease.finish_member(
                    success=True,
                    attempt_failures=source_attempt_failures,
                )
                attempt = {
                    "source_label": selected_source,
                    "selected_profile": selected_profile,
                    "model": response.model,
                    "attempt_sequence": len(attempts) + 1,
                    "request_id": response.request_id,
                    "provider_request_id": response.provider_request_id,
                    "status": "success",
                    "attempt_count": response.attempt_count,
                    "attempt_failures": list(source_attempt_failures),
                    "latency_ms": self._elapsed_ms(source_attempt_started),
                }
                attempts.append(attempt)
                if pending_failover_error is not None:
                    await lease.record_failover(
                        error_code=pending_failover_error,
                        succeeded=True,
                        latency_ms=self._elapsed_ms(failover_started_at),
                    )
                    failover_recorded = True
                lineage = dict(response.lineage)
                lineage.update({
                    "pool": pool_name,
                    "logical_profile": logical_profile,
                    "selected_profile": selected_profile,
                    "llm_source": selected_source,
                    "route_fingerprint": route_fingerprint,
                    "logical_request_hash": logical_request_hash,
                    "route_request_id": route_request_id,
                    "failover_count": failover_count,
                    "attempts": list(attempts),
                })
                llm_logger.info(
                    "event=llm.route.completed pool=%s logical_profile=%s "
                    "source_label=%s selected_profile=%s route_request_id=%s "
                    "failover_count=%s",
                    pool_name,
                    logical_profile,
                    selected_source,
                    selected_profile,
                    route_request_id,
                    failover_count,
                )
                return replace(
                    response,
                    source_label=selected_source,
                    logical_profile=logical_profile,
                    selected_profile=selected_profile,
                    route_fingerprint=route_fingerprint,
                    failover_count=failover_count,
                    attempts=tuple(attempts),
                    lineage=lineage,
                )
        except asyncio.CancelledError as exc:
            last_error = LlmCancelledError().with_context(
                request_id=route_request_id,
                attempt_count=sum(
                    int(attempt.get("attempt_count") or 0) for attempt in attempts
                ),
                request_hash=logical_request_hash,
                lineage=correlation,
            )
            raise last_error from exc
        finally:
            self._update_pool_provider_snapshots(coordinator)
            await lease.close()

        if pending_failover_error is not None and not failover_recorded:
            await lease.record_failover(
                error_code=pending_failover_error,
                succeeded=False,
                latency_ms=self._elapsed_ms(failover_started_at),
            )

        assert last_error is not None
        failure_lineage = dict(last_error.lineage or {})
        failure_lineage.update({
            "pool": pool_name,
            "logical_profile": logical_profile,
            "selected_profile": selected_profile,
            "llm_source": selected_source,
            "route_fingerprint": route_fingerprint,
            "logical_request_hash": logical_request_hash,
            "route_request_id": route_request_id,
            "failover_count": failover_count,
            "attempts": list(attempts),
        })
        last_error.with_context(
            request_id=last_error.request_id or route_request_id,
            attempt_count=sum(
                int(attempt.get("attempt_count") or 0) for attempt in attempts
            ),
            request_hash=logical_request_hash,
            lineage=failure_lineage,
        )
        llm_logger.error(
            "event=llm.route.all_sources_failed pool=%s logical_profile=%s "
            "route_request_id=%s failover_count=%s error_code=%s "
            "transport_error_type=%s transport_phase=%s "
            "transport_exception_type=%s",
            pool_name,
            logical_profile,
            route_request_id,
            failover_count,
            last_error.code,
            last_error.transport_error_type,
            last_error.transport_phase,
            last_error.transport_exception_type,
            exc_info=(
                type(last_error),
                LlmError(last_error.code, "terminal LLM route failure"),
                None,
            ),
        )
        llm_logger.info(
            "event=llm.route.exhausted pool=%s logical_profile=%s "
            "route_request_id=%s failover_count=%s error_code=%s",
            pool_name,
            logical_profile,
            route_request_id,
            failover_count,
            last_error.code,
        )
        raise last_error

    @staticmethod
    def _elapsed_ms(started_at: Optional[float]) -> int:
        if started_at is None:
            return 0
        return max(0, round((time.monotonic() - started_at) * 1000))

    def _update_pool_provider_snapshots(self, coordinator: Any) -> None:
        coordinator.update_provider_snapshots({
            snapshot.resource_name: asdict(snapshot)
            for snapshot in self.provider_coordinator_registry.snapshots()
        })

    @staticmethod
    def _can_failover(
        *,
        error: LlmError,
        pool: Any,
        failover_count: int,
        budget: _ExecutionBudget,
    ) -> bool:
        config = pool.failover
        if not config.enabled or failover_count >= config.max_hops:
            return False
        if error.code == "authentication_error":
            if not config.allow_auth_failover:
                return False
        elif error.code not in config.on:
            return False
        if error.code == "provider_error" and not error.retryable:
            return False
        remaining = budget.remaining(time.monotonic())
        return remaining is None or remaining >= config.min_attempt_seconds

    def _has_higher_cap_alternate(
        self,
        *,
        pool: Any,
        logical_profile: str,
        profile: LlmProfile,
        selected_source: str,
        excluded_sources: set[str],
        failover_count: int,
    ) -> bool:
        """Return True only when an eligible alternate declares a strictly higher cap (> 0)."""
        config = pool.failover
        if (
            not config.enabled
            or failover_count >= config.max_hops
            or "response_truncated" not in config.on
            or profile.max_output_tokens_cap <= 0
        ):
            return False
        blocked = excluded_sources | {selected_source}
        for member in pool.members:
            if member.source_label in blocked:
                continue
            profile_name = member.profiles.get(logical_profile)
            if not profile_name:
                continue
            candidate = self.config.profiles.get(profile_name)
            if candidate is None or not candidate.enabled:
                continue
            if (
                candidate.max_output_tokens_cap > 0
                and candidate.max_output_tokens_cap > profile.max_output_tokens_cap
            ):
                return True
        return False

    def _routed_attempt_timeout_seconds(
        self,
        *,
        request: LlmRequest,
        profile: LlmProfile,
        logical_profile: str,
        pool: Any,
        selected_source: str,
        excluded_sources: set[str],
        failover_count: int,
        budget: _ExecutionBudget,
    ) -> float | None:
        """Share one absolute deadline fairly across the remaining route hops."""

        config = pool.failover
        if not config.enabled or failover_count >= config.max_hops:
            return None
        configured_sources = [
            member.source_label
            for member in pool.members
            if member.source_label not in excluded_sources
            and logical_profile in member.profiles
            and (
                profile_name := member.profiles.get(logical_profile)
            ) is not None
            and (candidate_profile := self.config.profiles.get(profile_name))
            is not None
            and candidate_profile.enabled
        ]
        if selected_source not in configured_sources:
            configured_sources.insert(0, selected_source)
        remaining_attempt_limit = config.max_hops - failover_count + 1
        eligible_attempt_count = min(
            len(set(configured_sources)),
            remaining_attempt_limit,
        )
        if eligible_attempt_count <= 1:
            return None
        route_cap = request.metadata.get("max_route_attempts")
        if route_cap:
            eligible_attempt_count = min(
                eligible_attempt_count,
                max(int(route_cap) - int(failover_count), 0),
            )
        if eligible_attempt_count <= 1:
            return self._physical_attempt_cap(request, budget, config, profile)
        remaining = budget.remaining(time.monotonic())
        if remaining is None:
            remaining = float(request.timeout_seconds or profile.timeout_seconds)
        minimum = config.min_attempt_seconds
        if remaining <= eligible_attempt_count * minimum:
            return None
        attempt_window = remaining / eligible_attempt_count
        capped = self._apply_physical_cap(request, attempt_window)
        return capped if capped >= minimum else None

    @staticmethod
    def _physical_cap_seconds(request: LlmRequest) -> float | None:
        raw = request.metadata.get("max_physical_attempt_seconds")
        if raw in (None, ""):
            return None
        return float(raw)

    def _physical_attempt_cap(self, request, budget, config, profile) -> float | None:
        """Last hop keeps the remaining logical window unless this card sets a cap."""
        cap = self._physical_cap_seconds(request)
        if cap is None:
            return None
        remaining = budget.remaining(time.monotonic())
        if remaining is None:
            remaining = float(request.timeout_seconds or profile.timeout_seconds)
        window = min(cap, remaining)
        return window if window >= config.min_attempt_seconds else None

    def _apply_physical_cap(self, request: LlmRequest, attempt_window: float) -> float:
        cap = self._physical_cap_seconds(request)
        if cap is None:
            return attempt_window
        return min(attempt_window, cap)

    async def _complete_concrete(
        self,
        request: LlmRequest,
        *,
        profile_override: Optional[LlmProfile] = None,
        budget: Optional[_ExecutionBudget] = None,
        attempt_failures: Optional[list[dict[str, Any]]] = None,
        routed_attempt_timeout_seconds: Optional[float] = None,
        logical_request_id: Optional[str] = None,
        source_label: Optional[str] = None,
        prefer_failover_at_output_cap: bool = False,
    ) -> LlmResponse:
        if self._closed:
            raise LlmConfigurationError("LLM client is closed")
        request_id = uuid.uuid4().hex
        metadata_logical = request.metadata.get("logical_request_id")
        logical_id = logical_request_id or (
            str(metadata_logical) if metadata_logical else request_id
        )
        started = time.monotonic()
        attempt_count = 0
        request_hash: Optional[str] = None
        shared_budget = budget or _ExecutionBudget()
        execution_started: Optional[float] = shared_budget.execution_started
        execution_deadline: Optional[float] = shared_budget.execution_deadline
        routed_attempt_deadline: Optional[float] = None
        total_admission_wait_ms = 0
        lineage = self._lineage_metadata(request.metadata)
        try:
            profile = profile_override or self._resolve_profile(request.profile)
            if profile_override is not None:
                self._validate_profile(profile)
            provider_resource = self.config.resource_for_profile(profile)
            provider_coordinator = (
                self.provider_coordinator_registry.get(provider_resource)
                if self.config.orchestration.enabled
                else None
            )
            workload = str(
                request.metadata.get("workload") or profile.default_workload
            ).strip() or profile.default_workload
            bulk = request.metadata.get("bulk") is True
            business_requests_per_minute = self._resolve_business_rpm(
                request=request,
                profile=profile,
                provider_requests_per_minute=provider_resource.requests_per_minute,
            )
            business_rate_limit_scope = str(
                request.rate_limit_scope or workload
            ).strip()
            if business_requests_per_minute > 0 and not business_rate_limit_scope:
                raise LlmConfigurationError(
                    "rate_limit_scope is required for a business RPM override"
                )
            messages = tuple(LlmMessage.from_value(item) for item in request.messages)
            if not messages:
                raise LlmConfigurationError("LLM request must contain at least one message")
            self._validate_untrusted_input(request, messages)
            api_key = self._resolve_api_key(profile)
            schema = normalize_schema(request.response_schema)
            mode = self._select_output_mode(profile, schema)
            model = str(request.model or profile.model).strip()
            if not model:
                raise LlmConfigurationError("enabled LLM profile requires a model")
            if request.max_output_tokens is not None and request.max_output_tokens <= 0:
                raise LlmConfigurationError("max_output_tokens must be positive")
            effective_max_output_tokens: Optional[int]
            if request.max_output_tokens is not None or profile.min_output_tokens > 0:
                effective_max_output_tokens = max(
                    request.max_output_tokens or 0,
                    profile.min_output_tokens,
                )
                if profile.max_output_tokens_cap > 0:
                    effective_max_output_tokens = min(
                        effective_max_output_tokens,
                        profile.max_output_tokens_cap,
                    )
            else:
                effective_max_output_tokens = None
            timeout_seconds = float(request.timeout_seconds or profile.timeout_seconds)
            if timeout_seconds <= 0:
                raise LlmConfigurationError("timeout_seconds must be positive")
            try:
                queue_timeout_seconds = float(
                    profile.queue_timeout_seconds
                    if request.queue_timeout_seconds is None
                    else request.queue_timeout_seconds
                )
            except (TypeError, ValueError) as exc:
                raise LlmConfigurationError(
                    "queue_timeout_seconds must be finite and positive"
                ) from exc
            if (
                not math.isfinite(queue_timeout_seconds)
                or queue_timeout_seconds <= 0
            ):
                raise LlmConfigurationError(
                    "queue_timeout_seconds must be finite and positive"
                )
            url = normalize_openai_url(profile.base_url, profile.endpoint)
            provider_messages = [message.to_provider() for message in messages]
            payload = self._build_payload(
                model=model,
                messages=provider_messages,
                schema=schema,
                schema_name=request.schema_name,
                mode=mode,
                temperature=(
                    profile.temperature if request.temperature is None else request.temperature
                ),
                max_output_tokens=effective_max_output_tokens,
                max_output_tokens_field=profile.max_output_tokens_field,
                stream=profile.stream,
                stream_include_usage=profile.stream_include_usage,
                disable_thinking=profile.disable_thinking,
                reasoning_effort=profile.reasoning_effort,
                schema_instruction_position=request.schema_instruction_position,
            )
            request_identity = {
                "profile": profile.name,
                "provider": profile.provider,
                "model": model,
                "messages": provider_messages,
                "schema": schema,
                "schema_name": request.schema_name,
                "schema_version": request.schema_version,
                "mode": mode,
                "temperature": payload.get("temperature"),
                "reasoning_effort": payload.get("reasoning_effort"),
                "max_output_tokens": effective_max_output_tokens,
                "max_output_tokens_field": profile.max_output_tokens_field,
            }
            if request.schema_instruction_position != "prefix":
                request_identity["schema_instruction_position"] = request.schema_instruction_position
            if profile.stream:
                request_identity.update({
                    "stream": True,
                    "stream_include_usage": profile.stream_include_usage,
                })
            request_hash = stable_hash(request_identity)
            headers = {"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"}
            if request.idempotency_key and profile.idempotency_header and not profile.stream:
                headers[profile.idempotency_header] = request.idempotency_key

            profile_limiter = self.limiter_registry.get(
                profile.name,
                max_concurrency=profile.max_concurrency,
                requests_per_minute=profile.requests_per_minute,
            )
            business_limiter = (
                self.limiter_registry.get_shared(
                    f"business:{provider_resource.name}:{business_rate_limit_scope}",
                    max_concurrency=1_000_000,
                    requests_per_minute=business_requests_per_minute,
                )
                if business_requests_per_minute > 0
                else None
            )
            provider_fallback_limiter = (
                self.limiter_registry.get(
                    f"provider:{provider_resource.name}",
                    max_concurrency=1_000_000,
                    requests_per_minute=provider_resource.requests_per_minute,
                )
                if provider_coordinator is None
                and provider_resource.requests_per_minute > 0
                else None
            )
            repair_used = 0
            last_error: Optional[LlmError] = None
            max_attempts = profile.max_retries + 1
            current_payload = payload
            current_effective_max_output_tokens = effective_max_output_tokens
            llm_logger.debug(
                "event=llm.request.prepared profile=%s request_id=%s request_hash=%s "
                "model=%s mode=%s attempts_max=%s execution_timeout_seconds=%.1f "
                "queue_timeout_seconds=%.1f "
                "attempt_timeout_seconds=%.1f payload_bytes=%s max_output_tokens=%s "
                "resource_rpm=%s profile_rpm=%s business_rpm=%s workload=%s "
                "rate_limit_scope=%s",
                profile.name,
                request_id,
                request_hash,
                model,
                mode,
                max_attempts,
                timeout_seconds,
                queue_timeout_seconds,
                profile.attempt_timeout_seconds,
                len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")),
                effective_max_output_tokens,
                provider_resource.requests_per_minute,
                profile.requests_per_minute,
                business_requests_per_minute,
                workload,
                business_rate_limit_scope,
            )
            for attempt_count in range(
                1, max_attempts + profile.max_schema_repair_attempts + 1
            ):
                response: Optional[TransportResponse] = None
                raw_content: Optional[str] = None
                provider_failure_reported = False
                attempt_started = time.monotonic()
                admission_started = time.monotonic()
                admission_deadline = (
                    admission_started + queue_timeout_seconds
                    if execution_deadline is None
                    else min(
                        execution_deadline,
                        routed_attempt_deadline or execution_deadline,
                    )
                )
                if admission_deadline - time.monotonic() <= 0:
                    if (
                        routed_attempt_deadline is not None
                        and execution_deadline is not None
                        and routed_attempt_deadline < execution_deadline
                    ):
                        raise LlmTransientTransportError(
                            "LLM routed source attempt timed out",
                            transport_error_type="client_attempt_timeout",
                            transport_phase="admission",
                            transport_exception_type="TimeoutError",
                        )
                    raise LlmDeadlineExceededError()
                try:
                    llm_logger.debug(
                        "event=llm.attempt.admission_wait profile=%s request_id=%s "
                        "attempt=%s/%s workload=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        workload,
                    )
                    async with AsyncExitStack() as limiter_stack:
                        await limiter_stack.enter_async_context(
                            profile_limiter.slot(admission_deadline)
                        )
                        if business_limiter is not None:
                            await limiter_stack.enter_async_context(
                                business_limiter.slot(admission_deadline)
                            )
                        if provider_fallback_limiter is not None:
                            await limiter_stack.enter_async_context(
                                provider_fallback_limiter.slot(
                                    admission_deadline
                                )
                            )
                        provider_lease_acquired = False
                        if provider_coordinator is not None:
                            await provider_coordinator.acquire(
                                workload=workload,
                                deadline=admission_deadline,
                                bulk=bulk,
                            )
                            provider_lease_acquired = True
                        try:
                            admitted_at = time.monotonic()
                            admission_wait_ms = max(
                                0,
                                round(
                                    (admitted_at - admission_started) * 1000
                                ),
                            )
                            total_admission_wait_ms += admission_wait_ms
                            first_execution_admission = (
                                shared_budget.execution_deadline is None
                            )
                            execution_deadline = shared_budget.start(
                                now=admitted_at,
                                timeout_seconds=timeout_seconds,
                            )
                            if (
                                routed_attempt_timeout_seconds is not None
                                and routed_attempt_deadline is None
                            ):
                                routed_attempt_deadline = min(
                                    execution_deadline,
                                    admitted_at + routed_attempt_timeout_seconds,
                                )
                            execution_started = shared_budget.execution_started
                            if first_execution_admission:
                                llm_logger.info(
                                    "event=llm.attempt.first_admitted profile=%s "
                                    "request_id=%s "
                                    "initial_queue_wait_ms=%s "
                                    "execution_timeout_seconds=%.1f",
                                    profile.name,
                                    request_id,
                                    admission_wait_ms,
                                    timeout_seconds,
                                )
                            else:
                                llm_logger.debug(
                                    "event=llm.attempt.admitted profile=%s request_id=%s "
                                    "attempt=%s/%s queue_wait_ms=%s "
                                    "execution_remaining_seconds=%.1f",
                                    profile.name,
                                    request_id,
                                    attempt_count,
                                    max_attempts,
                                    admission_wait_ms,
                                    max(
                                        0.0,
                                        execution_deadline - admitted_at,
                                    ),
                                )
                            assert execution_deadline is not None
                            attempt_started = admitted_at
                            active_attempt_deadline = min(
                                execution_deadline,
                                routed_attempt_deadline or execution_deadline,
                            )
                            attempt_stream_summaries: list[dict[str, Any]] = []
                            response = await self._send_attempt(
                                url=url,
                                headers=headers,
                                profile=profile,
                                idempotency_key=request.idempotency_key,
                                payload=current_payload,
                                deadline=active_attempt_deadline,
                                request_id=request_id,
                                attempt_count=attempt_count,
                                max_attempts=max_attempts,
                                logical_request_id=logical_id,
                                source_label=source_label or profile.source_label,
                                stream_summary_sink=attempt_stream_summaries,
                            )
                            if provider_coordinator is not None:
                                if (
                                    response.status_code < 200
                                    or response.status_code >= 300
                                ):
                                    provider_error = safe_provider_error(
                                        response.status_code
                                    )
                                    if provider_error.retryable:
                                        await provider_coordinator.report_retryable_failure(
                                            error_code=provider_error.code,
                                            status_code=response.status_code,
                                            retry_after_seconds=(
                                                _parse_retry_after(
                                                    response.headers.get(
                                                        "retry-after"
                                                    )
                                                )
                                                if response.status_code == 429
                                                else self._base_retry_delay(
                                                    profile,
                                                    attempt_count,
                                                    response=response,
                                                )
                                            ),
                                        )
                                        provider_failure_reported = True
                                else:
                                    await provider_coordinator.report_success()
                        except asyncio.TimeoutError:
                            if provider_coordinator is not None:
                                await provider_coordinator.report_retryable_failure(
                                    error_code="transient_transport_error",
                                    status_code=None,
                                )
                                provider_failure_reported = True
                            raise
                        except LlmError as exc:
                            if (
                                provider_coordinator is not None
                                and exc.code == "transient_transport_error"
                            ):
                                await provider_coordinator.report_retryable_failure(
                                    error_code=exc.code,
                                    status_code=exc.status_code,
                                )
                                provider_failure_reported = True
                            raise
                        finally:
                            if (
                                provider_coordinator is not None
                                and provider_lease_acquired
                            ):
                                await provider_coordinator.release(
                                    workload=workload,
                                    bulk=bulk,
                                )
                    llm_logger.debug(
                        "event=llm.attempt.leases_released profile=%s request_id=%s "
                        "attempt=%s/%s workload=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        workload,
                    )
                    llm_logger.debug(
                        "event=llm.attempt.response profile=%s request_id=%s "
                        "attempt=%s/%s "
                        "status_code=%s elapsed_ms=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        response.status_code,
                        max(0, round((time.monotonic() - attempt_started) * 1000)),
                    )
                    assert execution_deadline is not None
                    if time.monotonic() >= execution_deadline:
                        raise LlmDeadlineExceededError()
                    if response.status_code < 200 or response.status_code >= 300:
                        provider_error = safe_provider_error(response.status_code)
                        raise provider_error
                    raw_content, finish_reason = extract_message_content(response)
                    usage = LlmUsage.from_mapping((response.data or {}).get("usage"))
                    stream_summary = _stream_summary_of(response)
                    try:
                        data = self._parse_and_validate(raw_content, schema)
                    except (LlmResponseParseError, LlmSchemaValidationError) as exc:
                        if exc.finish_reason is None:
                            exc.finish_reason = finish_reason
                        if exc.stream_summary is None:
                            exc.stream_summary = stream_summary
                        if _is_output_limit_finish_reason(finish_reason):
                            raise LlmResponseTruncatedError(
                                finish_reason=finish_reason,
                                requested_output_tokens=current_effective_max_output_tokens,
                                observed_output_tokens=(
                                    usage.output_tokens if usage is not None else None
                                ),
                                stream_summary=stream_summary,
                            ) from exc
                        raise
                    warnings = response_warnings(
                        response,
                        finish_reason,
                    )
                    if (
                        current_effective_max_output_tokens is not None
                        and usage is not None
                        and usage.output_tokens is not None
                        and usage.output_tokens > current_effective_max_output_tokens
                    ):
                        warnings.extend(
                            (
                                "provider_output_budget_exceeded",
                                "provider_output_budget_exceeded_valid_response",
                            )
                        )
                        llm_logger.warning(
                            "event=llm.response.output_budget_exceeded profile=%s "
                            "request_id=%s request_hash=%s field=%s requested=%s observed=%s "
                            "finish_reason=%s",
                            profile.name,
                            request_id,
                            request_hash,
                            profile.max_output_tokens_field,
                            current_effective_max_output_tokens,
                            usage.output_tokens,
                            finish_reason,
                        )
                    provider_request_id = response.provider_request_id or _optional_text(
                        (response.data or {}).get("id")
                    )
                    completed_at = time.monotonic()
                    if completed_at >= execution_deadline:
                        raise LlmDeadlineExceededError()
                    latency_ms = max(0, round((completed_at - started) * 1000))
                    execution_elapsed_ms = max(
                        0,
                        round(
                            (
                                completed_at
                                - (
                                    execution_started
                                    if execution_started is not None
                                    else completed_at
                                )
                            ) * 1000
                        ),
                    )
                    llm_logger.info(
                        "event=llm.request.completed profile=%s request_id=%s "
                        "request_hash=%s attempts=%s latency_ms=%s "
                        "admission_wait_ms=%s execution_elapsed_ms=%s "
                        "input_tokens=%s output_tokens=%s total_tokens=%s",
                        profile.name,
                        request_id,
                        request_hash,
                        attempt_count,
                        latency_ms,
                        total_admission_wait_ms,
                        execution_elapsed_ms,
                        usage.input_tokens if usage else None,
                        usage.output_tokens if usage else None,
                        usage.total_tokens if usage else None,
                    )
                    return LlmResponse(
                        status="success",
                        data=data,
                        raw_content=raw_content,
                        provider=profile.provider,
                        model=_optional_text((response.data or {}).get("model")) or model,
                        finish_reason=finish_reason,
                        usage=usage,
                        request_id=request_id,
                        provider_request_id=provider_request_id,
                        request_hash=request_hash,
                        response_hash=hashlib.sha256(raw_content.encode("utf-8")).hexdigest(),
                        schema_name=request.schema_name,
                        schema_version=request.schema_version,
                        structured_output_mode=mode,
                        latency_ms=latency_ms,
                        attempt_count=attempt_count,
                        warnings=tuple(warnings),
                        lineage=lineage,
                    )
                except asyncio.CancelledError as exc:
                    raise LlmCancelledError() from exc
                except asyncio.TimeoutError as exc:
                    active_deadline = min(
                        execution_deadline or admission_deadline,
                        routed_attempt_deadline
                        or execution_deadline
                        or admission_deadline,
                    )
                    execution_timeout = (
                        execution_deadline is not None
                        and active_deadline == execution_deadline
                        and (
                            execution_deadline - attempt_started
                            <= profile.attempt_timeout_seconds + 1e-6
                            or time.monotonic() >= execution_deadline
                        )
                    )
                    aborted_summary = (
                        attempt_stream_summaries[-1]
                        if locals().get("attempt_stream_summaries")
                        else None
                    )
                    last_error = (
                        LlmDeadlineExceededError(
                            transport_error_type="client_execution_deadline",
                            transport_phase="request",
                            transport_exception_type=type(exc).__name__,
                            stream_summary=aborted_summary,
                        )
                        if execution_timeout
                        else LlmTransientTransportError(
                            "LLM provider request timed out",
                            transport_error_type="client_attempt_timeout",
                            transport_phase="request",
                            transport_exception_type=type(exc).__name__,
                            stream_summary=aborted_summary,
                        )
                    )
                    llm_logger.warning(
                        "event=llm.attempt.timeout profile=%s request_id=%s attempt=%s/%s "
                        "code=%s elapsed_ms=%s remaining_seconds=%.1f "
                        "transport_error_type=%s transport_phase=%s "
                        "transport_exception_type=%s stream_summary=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        last_error.code,
                        max(0, round((time.monotonic() - attempt_started) * 1000)),
                        max(0.0, active_deadline - time.monotonic()),
                        last_error.transport_error_type,
                        last_error.transport_phase,
                        last_error.transport_exception_type,
                        aborted_summary,
                    )
                    self._record_attempt_failure(
                        attempt_failures,
                        attempt_sequence=attempt_count,
                        error=last_error,
                    )
                    if isinstance(last_error, LlmDeadlineExceededError):
                        raise last_error from exc
                    if (
                        provider_coordinator is not None
                        and not provider_failure_reported
                    ):
                        await provider_coordinator.report_retryable_failure(
                            error_code=last_error.code,
                            status_code=last_error.status_code,
                        )
                        provider_failure_reported = True
                    effective_attempt_budget = min(
                        profile.attempt_timeout_seconds,
                        routed_attempt_timeout_seconds
                        if routed_attempt_timeout_seconds is not None
                        else timeout_seconds,
                    )
                    remaining_for_retry = self._remaining_retry_window(
                        execution_deadline=execution_deadline,
                        routed_attempt_deadline=routed_attempt_deadline,
                    )
                    min_retry_window = (
                        effective_attempt_budget
                        if routed_attempt_deadline is not None
                        else effective_attempt_budget * 0.5
                    )
                    if remaining_for_retry < min_retry_window - 1e-6:
                        if attempt_count < max_attempts:
                            llm_logger.info(
                                "event=llm.retry.skipped_insufficient_window "
                                "profile=%s request_id=%s attempt=%s/%s "
                                "remaining_seconds=%.1f min_retry_window=%.1f",
                                profile.name,
                                request_id,
                                attempt_count,
                                max_attempts,
                                max(0.0, remaining_for_retry),
                                min_retry_window,
                            )
                        raise last_error from exc
                except (
                    LlmResponseParseError,
                    LlmResponseTruncatedError,
                    LlmSchemaValidationError,
                ) as exc:
                    assert execution_deadline is not None
                    if time.monotonic() >= execution_deadline:
                        raise LlmDeadlineExceededError() from exc
                    last_error = exc
                    if self.physical_budget is not None:
                        self.physical_budget.note_response_diagnosis(
                            error_code=exc.code,
                            finish_reason=exc.finish_reason,
                            stream_summary=exc.stream_summary,
                        )
                    self._record_attempt_failure(
                        attempt_failures,
                        attempt_sequence=attempt_count,
                        error=exc,
                    )
                    llm_logger.warning(
                        "event=llm.response.validation_failed profile=%s request_id=%s "
                        "attempt=%s/%s code=%s repair_used=%s finish_reason=%s "
                        "stream_events=%s content_chars=%s reasoning_present=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        exc.code,
                        repair_used,
                        exc.finish_reason,
                        (exc.stream_summary or {}).get("event_count"),
                        (exc.stream_summary or {}).get("content_chars"),
                        (exc.stream_summary or {}).get("reasoning_present"),
                    )
                    if isinstance(exc, LlmResponseTruncatedError):
                        can_escalate_cap = (
                            profile.max_output_tokens_cap > 0
                            and (
                                current_effective_max_output_tokens is None
                                or current_effective_max_output_tokens < profile.max_output_tokens_cap
                            )
                        )
                        at_profile_cap = (
                            profile.max_output_tokens_cap > 0
                            and current_effective_max_output_tokens is not None
                            and current_effective_max_output_tokens >= profile.max_output_tokens_cap
                        )
                        if attempt_count < max_attempts:
                            if can_escalate_cap:
                                # Escalate output tokens up to the verified profile cap
                                # on the clean base payload without lowering reasoning_effort.
                                current_effective_max_output_tokens = profile.max_output_tokens_cap
                                escalated_payload = dict(payload)
                                escalated_payload[profile.max_output_tokens_field] = int(
                                    current_effective_max_output_tokens
                                )
                                current_payload = escalated_payload
                            elif at_profile_cap and prefer_failover_at_output_cap:
                                # Already at cap and an alternate member explicitly declares
                                # a strictly higher cap: fail over immediately.
                                raise exc
                            else:
                                # Preserve clean-payload retries at the current effective
                                # output ceiling (e.g., for multi-upstream aggregators
                                # when no alternate has a higher cap).
                                retry_payload = dict(payload)
                                if current_effective_max_output_tokens is not None:
                                    retry_payload[profile.max_output_tokens_field] = int(
                                        current_effective_max_output_tokens
                                    )
                                current_payload = retry_payload
                        else:
                            raise exc
                    elif (
                        repair_used < profile.max_schema_repair_attempts
                        and attempt_count < max_attempts
                    ):
                        repair_used += 1
                        current_payload = self._repair_payload(
                            payload, exc, raw_content=locals().get("raw_content")
                        )
                    elif attempt_count >= max_attempts or repair_used:
                        raise exc
                    elif request.metadata.get("validation_feedback_on_retry") is True:
                        # This consumes an already permitted retry, never an
                        # additional schema-repair/physical allowance.
                        current_payload = self._repair_payload(
                            payload, exc, raw_content=raw_content
                        )
                except LlmError as exc:
                    last_error = exc
                    self._record_attempt_failure(
                        attempt_failures,
                        attempt_sequence=attempt_count,
                        error=exc,
                    )
                    if (
                        provider_coordinator is not None
                        and exc.retryable
                        and not provider_failure_reported
                    ):
                        await provider_coordinator.report_retryable_failure(
                            error_code=exc.code,
                            status_code=exc.status_code,
                        )
                        provider_failure_reported = True
                    llm_logger.warning(
                        "event=llm.attempt.failed profile=%s request_id=%s attempt=%s/%s "
                        "code=%s retryable=%s elapsed_ms=%s "
                        "phase=%s remaining_seconds=%.1f "
                        "transport_error_type=%s transport_phase=%s "
                        "transport_exception_type=%s",
                        profile.name,
                        request_id,
                        attempt_count,
                        max_attempts,
                        exc.code,
                        exc.retryable,
                        max(0, round((time.monotonic() - attempt_started) * 1000)),
                        "queue" if execution_deadline is None else "execution",
                        max(
                            0.0,
                            (execution_deadline or admission_deadline)
                            - time.monotonic(),
                        ),
                        exc.transport_error_type,
                        exc.transport_phase,
                        exc.transport_exception_type,
                    )
                    if not exc.retryable:
                        raise

                repair_pending = (
                    repair_used > 0
                    and isinstance(
                        last_error,
                        (
                            LlmSchemaValidationError,
                            LlmResponseParseError,
                            LlmResponseTruncatedError,
                        ),
                    )
                    and attempt_count < max_attempts + profile.max_schema_repair_attempts
                )
                if attempt_count >= max_attempts and not repair_pending:
                    if last_error is not None:
                        raise last_error
                    raise LlmError("provider_error", "LLM request failed")
                if not repair_pending:
                    effective_attempt_budget = min(
                        profile.attempt_timeout_seconds,
                        routed_attempt_timeout_seconds
                        if routed_attempt_timeout_seconds is not None
                        else timeout_seconds,
                    )
                    remaining_for_retry = self._remaining_retry_window(
                        execution_deadline=execution_deadline,
                        routed_attempt_deadline=routed_attempt_deadline,
                    )
                    if remaining_for_retry < effective_attempt_budget * 0.5 - 1e-6:
                        llm_logger.info(
                            "event=llm.retry.skipped_insufficient_window "
                            "profile=%s request_id=%s attempt=%s/%s "
                            "remaining_seconds=%.1f min_retry_window=%.1f",
                            profile.name,
                            request_id,
                            attempt_count,
                            max_attempts,
                            max(0.0, remaining_for_retry),
                            effective_attempt_budget * 0.5,
                        )
                        if last_error is not None:
                            raise last_error
                        raise LlmError("provider_error", "LLM request failed")
                llm_logger.debug(
                    "event=llm.retry.pending profile=%s request_id=%s "
                    "next_attempt=%s/%s "
                    "last_code=%s remaining_seconds=%.1f",
                    profile.name,
                    request_id,
                    attempt_count + 1,
                    max_attempts,
                    last_error.code if last_error else "unknown",
                    max(
                        0.0,
                        (execution_deadline or admission_deadline)
                        - time.monotonic(),
                    ),
                )
                if execution_deadline is None:
                    raise LlmDeadlineExceededError()
                try:
                    await self._backoff(
                        profile,
                        attempt_count,
                        response=locals().get("response"),
                        deadline=min(
                            execution_deadline,
                            routed_attempt_deadline or execution_deadline,
                        ),
                        random_source=self._random_source,
                    )
                except LlmDeadlineExceededError as exc:
                    if (
                        routed_attempt_deadline is not None
                        and routed_attempt_deadline < execution_deadline
                        and time.monotonic() < execution_deadline
                    ):
                        routed_timeout = LlmTransientTransportError(
                            "LLM routed source attempt timed out",
                            transport_error_type="client_attempt_timeout",
                            transport_phase="backoff",
                            transport_exception_type=type(exc).__name__,
                        )
                        self._record_attempt_failure(
                            attempt_failures,
                            attempt_sequence=attempt_count,
                            error=routed_timeout,
                        )
                        raise routed_timeout from exc
                    raise

            raise last_error or LlmError("provider_error", "LLM request failed")
        except asyncio.CancelledError as exc:
            error: LlmError = LlmCancelledError()
            raise error.with_context(
                request_id=request_id,
                attempt_count=attempt_count,
                request_hash=request_hash,
                lineage=lineage,
            ) from exc
        except LlmError as exc:
            self._record_attempt_failure(
                attempt_failures,
                attempt_sequence=attempt_count,
                error=exc,
            )
            contextual = exc.with_context(
                request_id=request_id,
                attempt_count=attempt_count,
                request_hash=request_hash,
                lineage=lineage,
            )
            llm_logger.warning(
                "event=llm.request.failed request_id=%s request_hash=%s "
                "code=%s attempts=%s transport_error_type=%s "
                "transport_phase=%s transport_exception_type=%s",
                request_id,
                request_hash or "unavailable",
                contextual.code,
                attempt_count,
                contextual.transport_error_type,
                contextual.transport_phase,
                contextual.transport_exception_type,
            )
            raise contextual from exc

    @staticmethod
    def _record_attempt_failure(
        target: Optional[list[dict[str, Any]]],
        *,
        attempt_sequence: int,
        error: LlmError,
    ) -> None:
        if target is None or attempt_sequence <= 0:
            return
        failure = {
            "attempt_sequence": attempt_sequence,
            "error_code": error.code,
            "status_code": error.status_code,
        }
        for key in (
            "transport_error_type",
            "transport_phase",
            "transport_exception_type",
            "finish_reason",
            "requested_output_tokens",
            "observed_output_tokens",
            "stream_summary",
        ):
            value = getattr(error, key, None)
            if value is not None:
                failure[key] = dict(value) if key == "stream_summary" else value
        if target and target[-1] == failure:
            return
        target.append(failure)

    def _remaining_retry_window(
        self,
        *,
        execution_deadline: Optional[float],
        routed_attempt_deadline: Optional[float],
    ) -> float:
        retry_deadline = (
            routed_attempt_deadline
            if routed_attempt_deadline is not None
            else execution_deadline
        )
        remaining = (
            retry_deadline - time.monotonic()
            if retry_deadline is not None
            else 0.0
        )
        if self.physical_budget is not None:
            try:
                remaining = min(remaining, self.physical_budget.remaining())
            except LlmDeadlineExceededError:
                return 0.0
        return remaining

    async def _send_attempt(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        profile: LlmProfile,
        idempotency_key: Optional[str],
        payload: Mapping[str, Any],
        deadline: float,
        request_id: str,
        attempt_count: int,
        max_attempts: int,
        logical_request_id: str | None = None,
        source_label: str | None = None,
        stream_summary_sink: list[dict[str, Any]] | None = None,
    ) -> TransportResponse:
        remaining = deadline - time.monotonic()
        if self.physical_budget is not None:
            remaining = min(remaining, self.physical_budget.remaining())
        if remaining <= 0:
            raise LlmDeadlineExceededError()
        attempt_timeout = min(profile.attempt_timeout_seconds, remaining)
        log = llm_logger.info if attempt_count == 1 else llm_logger.debug
        log(
            "event=llm.attempt.started profile=%s request_id=%s attempt=%s/%s "
            "timeout_seconds=%.1f remaining_seconds=%.1f",
            profile.name,
            request_id,
            attempt_count,
            max_attempts,
            attempt_timeout,
            remaining,
        )
        ticket = None
        if self.physical_budget is not None:
            ticket = self.physical_budget.reserve(
                resource=self.config.resource_for_profile(profile).name,
                model=str(payload["model"]), profile=profile.name, payload=payload,
                request_id=request_id,
                attempt=attempt_count,
                logical_request_id=logical_request_id,
                source_label=source_label,
            )
        local_stream_sink: list[dict[str, Any]] = []
        sink_token = bind_stream_summary_sink(local_stream_sink)
        try:
            response = await asyncio.wait_for(
                self.transport.send(
                    url,
                    self._attempt_headers(headers, profile=profile, idempotency_key=idempotency_key),
                    payload, attempt_timeout,
                ), timeout=attempt_timeout,
            )
        except BaseException as exc:
            aborted_summary = local_stream_sink[-1] if local_stream_sink else None
            effective_summary = getattr(exc, "stream_summary", None) or aborted_summary
            if effective_summary and stream_summary_sink is not None:
                stream_summary_sink.append(dict(effective_summary))
            if ticket is not None:
                self.physical_budget.settle(
                    ticket,
                    None,
                    status="failed_or_cancelled",
                    stream_summary=effective_summary,
                )
            raise
        finally:
            reset_stream_summary_sink(sink_token)
        if ticket is not None:
            finish_reason, stream_summary = _diagnostics_from_payload(response.data)
            self.physical_budget.settle(
                ticket, LlmUsage.from_mapping((response.data or {}).get("usage")),
                status="success" if 200 <= response.status_code < 300 else "http_failure",
                status_code=response.status_code,
                finish_reason=finish_reason,
                stream_summary=stream_summary,
            )
        return response

    def _resolve_profile(self, name: str) -> LlmProfile:
        profile_name = str(name or "").strip()
        if not self.config.enabled:
            raise LlmConfigurationError("LLM gateway is disabled")
        profile = self.config.profiles.get(profile_name)
        if profile is None:
            raise LlmConfigurationError(f"unknown LLM profile: {profile_name}")
        if not profile.enabled:
            raise LlmConfigurationError(f"LLM profile is disabled: {profile_name}")
        if profile.provider != "openai_compatible":
            raise LlmConfigurationError(f"unsupported LLM provider: {profile.provider}")
        return profile

    def _validate_profile(self, profile: LlmProfile) -> None:
        configured = self._resolve_profile(profile.name)
        if configured != profile:
            raise LlmConfigurationError(
                f"LLM profile does not match validated configuration: {profile.name}"
            )

    @staticmethod
    def _resolve_business_rpm(
        *,
        request: LlmRequest,
        profile: LlmProfile,
        provider_requests_per_minute: int,
    ) -> int:
        raw = request.requests_per_minute
        if raw is None:
            return 0
        if isinstance(raw, bool):
            raise LlmConfigurationError(
                "requests_per_minute override must be an integer"
            )
        if isinstance(raw, int):
            value = raw
        elif isinstance(raw, str):
            text = raw.strip()
            sign = text[:1]
            digits = text[1:] if sign in {"+", "-"} else text
            if not digits or not digits.isdigit():
                raise LlmConfigurationError(
                    "requests_per_minute override must be an integer"
                )
            value = int(text)
        else:
            raise LlmConfigurationError(
                "requests_per_minute override must be an integer"
            )
        if value < 0:
            raise LlmConfigurationError(
                "requests_per_minute override must not be negative"
            )
        if value == 0:
            return 0
        parent_limits = tuple(
            limit
            for limit in (
                provider_requests_per_minute,
                profile.requests_per_minute,
            )
            if limit > 0
        )
        if parent_limits and value > min(parent_limits):
            raise LlmConfigurationError(
                "requests_per_minute override exceeds inherited LLM limit"
            )
        return value

    def _resolve_api_key(self, profile: LlmProfile) -> str:
        if not profile.api_key_env:
            raise LlmAuthenticationError("enabled LLM profile requires api_key_env")
        api_key = str(self.environment.get(profile.api_key_env) or "").strip()
        if not api_key:
            raise LlmAuthenticationError(
                f"LLM API key environment variable is missing: {profile.api_key_env}"
            )
        return api_key

    @staticmethod
    def _attempt_headers(
        headers: Mapping[str, str],
        *,
        profile: LlmProfile,
        idempotency_key: Optional[str],
    ) -> dict[str, str]:
        attempt_headers = dict(headers)
        if profile.stream and idempotency_key and profile.idempotency_header:
            attempt_headers[profile.idempotency_header] = stable_hash({
                "caller_key": idempotency_key,
            })
        return attempt_headers

    @staticmethod
    def _validate_untrusted_input(request: LlmRequest, messages: tuple[LlmMessage, ...]) -> None:
        if not request.content_is_untrusted:
            return
        if not any(
            message.role in {"system", "developer"} and message.is_safety_instruction
            for message in messages
        ):
            raise LlmConfigurationError(
                "untrusted LLM input requires a caller-owned safety instruction"
            )

    @staticmethod
    def _select_output_mode(profile: LlmProfile, schema: Optional[Mapping[str, Any]]) -> str:
        if schema is None:
            return "none"
        mode = profile.structured_output_mode
        supported = set(profile.supported_structured_output_modes)
        if mode == "auto":
            for candidate in ("json_schema", "json_object", "prompt_only"):
                if candidate in supported and (
                    candidate != "prompt_only" or profile.allow_prompt_only
                ):
                    return candidate
            raise LlmConfigurationError("auto structured output has no explicitly supported mode")
        if mode == "prompt_only" and not profile.allow_prompt_only:
            raise LlmConfigurationError("prompt_only structured output is not allowed by profile")
        if mode not in supported:
            raise LlmConfigurationError(
                f"structured output mode is not supported by profile: {mode}"
            )
        return mode

    @staticmethod
    def _build_payload(
        *,
        model: str,
        messages: list[dict[str, str]],
        schema: Optional[Mapping[str, Any]],
        schema_name: Optional[str],
        mode: str,
        temperature: float,
        max_output_tokens: Optional[int],
        max_output_tokens_field: str,
        stream: bool,
        stream_include_usage: bool,
        disable_thinking: bool = False,
        reasoning_effort: str = "",
        schema_instruction_position: str = "prefix",
    ) -> dict[str, Any]:
        if schema_instruction_position not in {"prefix", "tail_user"}:
            raise LlmConfigurationError(
                f"unsupported schema_instruction_position: {schema_instruction_position}"
            )
        provider_messages = [dict(message) for message in messages]
        payload: dict[str, Any] = {
            "model": model,
            "messages": provider_messages,
            "temperature": float(temperature),
        }
        if disable_thinking:
            payload["thinking"] = {"type": "disabled"}
        if reasoning_effort:
            payload["reasoning_effort"] = reasoning_effort
        if max_output_tokens is not None:
            payload[max_output_tokens_field] = int(max_output_tokens)
        if stream:
            payload["stream"] = True
            if stream_include_usage:
                payload["stream_options"] = {"include_usage": True}
        if schema is not None and mode == "json_schema":
            payload["response_format"] = {
                "type": "json_schema",
                "json_schema": {
                    "name": str(schema_name or "structured_response"),
                    "strict": True,
                    "schema": dict(schema),
                },
            }
        elif schema is not None and mode in {"json_object", "prompt_only"}:
            schema_text = compact_schema_instruction(schema)
            if schema_instruction_position == "tail_user":
                user_indices = [
                    idx for idx, msg in enumerate(provider_messages)
                    if msg.get("role") == "user"
                ]
                if not user_indices:
                    raise LlmConfigurationError(
                        "tail_user schema_instruction_position requires a user message"
                    )
                last_user = provider_messages[user_indices[-1]]
                existing = str(last_user.get("content") or "")
                last_user["content"] = (
                    f"{schema_text}\n\n{existing}" if existing else schema_text
                )
            else:
                provider_messages.insert(
                    0,
                    {"role": "system", "content": schema_text},
                )
            if mode == "json_object":
                payload["response_format"] = {"type": "json_object"}
        return payload

    @staticmethod
    def _parse_and_validate(raw_content: str, schema: Optional[Mapping[str, Any]]) -> Any:
        if schema is None:
            return raw_content
        try:
            data = json.loads(raw_content)
        except json.JSONDecodeError as exc:
            raise LlmResponseParseError(
                f"LLM response is not valid JSON: {exc.msg} at line {exc.lineno} "
                f"column {exc.colno} (char {exc.pos})"
            ) from exc
        validate_data(data, schema)
        return data

    @staticmethod
    def _repair_payload(
        base_payload: Mapping[str, Any], error: LlmError, *, raw_content: Any
    ) -> dict[str, Any]:
        repaired = dict(base_payload)
        messages = list(base_payload.get("messages", []))
        correction = {
            "request_kind": "schema_repair",
            "validation_error": error.message,
            "prior_response": str(raw_content or ""),
            "instructions": (
                "Return a corrected JSON response only. Preserve supported facts; "
                "do not invent, infer, or silently delete values."
            ),
        }
        if isinstance(error, LlmResponseParseError) and isinstance(raw_content, str):
            try:
                json.loads(raw_content)
            except json.JSONDecodeError as parse_error:
                correction["json_error"] = {
                    "message": parse_error.msg, "offset": parse_error.pos,
                    "line": parse_error.lineno, "column": parse_error.colno,
                    "at_end_of_response": parse_error.pos == len(raw_content.rstrip()),
                }
                try:
                    candidate = json.loads(raw_content + "}")
                except json.JSONDecodeError:
                    pass
                else:
                    if isinstance(candidate, dict):
                        correction["syntax_hint"] = (
                            "Appending one terminal object brace makes the prior response valid JSON. "
                            "Return the ENTIRE corrected object, including that brace, not the unchanged "
                            "prior response or a patch. This only diagnoses syntax: all schema fields "
                            "and source constraints still apply. Do not add or guess business values."
                        )
        messages.append(
            {
                "role": "user",
                "content": json.dumps(
                    correction,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            }
        )
        repaired["messages"] = messages
        return repaired

    @staticmethod
    async def _backoff(
        profile: LlmProfile,
        attempt_count: int,
        *,
        response: Any,
        deadline: float,
        random_source: Callable[[], float] = random.random,
    ) -> None:
        delay = LlmClient._base_retry_delay(
            profile, attempt_count, response=response
        )
        if not (
            isinstance(response, TransportResponse)
            and response.status_code == 429
            and _parse_retry_after(response.headers.get("retry-after")) is not None
        ):
            jitter = profile.retry_jitter_ratio
            multiplier = 1.0 + ((random_source() * 2.0) - 1.0) * jitter
            delay = max(0.0, delay * multiplier)
        delay = min(delay, max(0.0, deadline - time.monotonic()))
        if delay <= 0:
            if time.monotonic() >= deadline:
                raise LlmDeadlineExceededError()
            return
        try:
            await asyncio.wait_for(
                asyncio.sleep(delay), timeout=max(0.0, deadline - time.monotonic())
            )
        except asyncio.TimeoutError as exc:
            raise LlmDeadlineExceededError() from exc

    @staticmethod
    def _base_retry_delay(
        profile: LlmProfile,
        attempt_count: int,
        *,
        response: Any,
    ) -> float:
        delay = profile.retry_backoff_seconds * (
            2 ** max(0, attempt_count - 1)
        )
        if isinstance(response, TransportResponse) and response.status_code == 429:
            retry_after = _parse_retry_after(response.headers.get("retry-after"))
            if retry_after is not None:
                delay = min(retry_after, profile.max_retry_after_seconds)
        return max(0.0, delay)

    @staticmethod
    def _lineage_metadata(metadata: Mapping[str, Any]) -> dict[str, Any]:
        return {
            key: metadata[key]
            for key in _LINEAGE_METADATA_KEYS
            if key in metadata and metadata[key] is not None
        }

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_transport:
            await self.transport.close()

    async def __aenter__(self) -> "LlmClient":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.close()


async def shutdown_shared_llm_resources() -> None:
    """Close process-local LLM coordination state during application shutdown.

    Individual clients intentionally do not call this function: several clients
    may share one pool/provider registry during an application lifetime. The
    application owner invokes it after all clients and work pipelines stop.
    """
    await _GLOBAL_POOL_COORDINATORS.close_all()
    await _GLOBAL_PROVIDER_COORDINATORS.close_all()
    _GLOBAL_LIMITERS.clear()


def normalize_openai_url(base_url: str, endpoint: str) -> str:
    base = str(base_url or "").strip().rstrip("/")
    endpoint_text = str(endpoint or "").strip()
    if not base:
        raise LlmConfigurationError("enabled LLM profile requires base_url")
    endpoint_parts_url = urlsplit(endpoint_text)
    if (
        not endpoint_text.startswith("/")
        or endpoint_parts_url.query
        or endpoint_parts_url.fragment
        or endpoint_parts_url.scheme
        or endpoint_parts_url.netloc
    ):
        raise LlmConfigurationError("LLM endpoint must be an absolute path")
    parsed = urlsplit(base)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise LlmConfigurationError("LLM base_url must use http or https")
    if parsed.query or parsed.fragment:
        raise LlmConfigurationError("LLM base_url must not contain query or fragment")
    base_parts = [part for part in parsed.path.split("/") if part]
    endpoint_parts = [part for part in endpoint_text.split("/") if part]
    if base_parts and endpoint_parts and base_parts[-1] == "v1" and endpoint_parts[0] == "v1":
        endpoint_parts = endpoint_parts[1:]
    path = "/" + "/".join(base_parts + endpoint_parts)
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))


def _diagnostics_from_payload(data: Any) -> tuple[Optional[str], Optional[dict[str, Any]]]:
    """Read finish and the stream summary before deciding the body is empty."""
    if not isinstance(data, Mapping):
        return None, None
    raw_summary = data.get("stream_summary")
    if not isinstance(raw_summary, Mapping):
        raw_summary = data.get("reasoning_diagnostics")
    summary = dict(raw_summary) if isinstance(raw_summary, Mapping) else None
    finish_reason = None
    choices = data.get("choices")
    if isinstance(choices, list) and choices and isinstance(choices[0], Mapping):
        finish_reason = _optional_text(choices[0].get("finish_reason"))
    if finish_reason is None and summary is not None:
        finish_reason = _optional_text(summary.get("finish_reason"))
    return finish_reason, summary


def _stream_summary_of(response: TransportResponse) -> Optional[dict[str, Any]]:
    return _diagnostics_from_payload(response.data)[1]


def extract_message_content(response: TransportResponse) -> tuple[str, Optional[str]]:
    data = response.data
    finish_reason, summary = _diagnostics_from_payload(data)
    try:
        choice = data["choices"][0]  # type: ignore[index]
        message = choice["message"]
        content = message["content"]
    except (KeyError, IndexError, TypeError) as exc:
        raise LlmResponseParseError(
            "LLM response is missing message content",
            finish_reason=finish_reason,
            stream_summary=summary,
        ) from exc
    if isinstance(content, list):
        content, block_reasoning_chars = _split_content_text(content)
        if block_reasoning_chars > 0:
            summary = dict(summary or {})
            summary["reasoning_present"] = True
            summary["reasoning_chars"] = max(
                int(summary.get("reasoning_chars") or 0),
                block_reasoning_chars,
            )
            summary.setdefault("content_chars", len(content))
    text = str(content or "").strip()
    if isinstance(choice, Mapping):
        finish_reason = _optional_text(choice.get("finish_reason")) or finish_reason
    if not text:
        if _is_output_limit_finish_reason(finish_reason):
            raise LlmResponseTruncatedError(
                finish_reason=finish_reason,
                stream_summary=summary,
            )
        if finish_reason is None:
            message = "LLM response message content is empty; finish_reason is missing"
        elif summary and summary.get("reasoning_present") and not summary.get("content_chars"):
            message = "LLM response message content is empty; reasoning is not the answer"
        else:
            message = "LLM response message content is empty"
        raise LlmResponseParseError(
            message,
            finish_reason=finish_reason,
            stream_summary=summary,
        )
    return text, finish_reason


def response_warnings(response: TransportResponse, finish_reason: Optional[str]) -> list[str]:
    warnings: list[str] = []
    data = response.data or {}
    if not isinstance(data.get("usage"), Mapping):
        warnings.append("provider_usage_missing")
    if not (response.provider_request_id or _optional_text(data.get("id"))):
        warnings.append("provider_request_id_missing")
    if finish_reason is None:
        warnings.append("finish_reason_missing")
    return warnings


def _is_output_limit_finish_reason(value: Optional[str]) -> bool:
    normalized = str(value or "").strip().lower()
    return normalized in {
        "length",
        "max_tokens",
        "max_output_tokens",
        "token_limit",
    }


def stable_hash(value: Any) -> str:
    payload = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _optional_text(value: Any) -> Optional[str]:
    text = str(value or "").strip()
    return text or None


def _parse_retry_after(value: Any) -> Optional[float]:
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return None
