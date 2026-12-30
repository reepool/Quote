"""Declarative lazy-import registry and shared probe coordinator for data sources.

Keeps module import lightweight (zero eager imports of akshare, yfinance,
baostock, pytdx, or requests, and zero proxy-patch side effects on import).
"""

from __future__ import annotations

import asyncio
import importlib
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Type
from weakref import WeakKeyDictionary

# Declarative (module_path, class_name) registry for all concrete sources.
SOURCE_CLASS_SPECS: Dict[str, Tuple[str, str]] = {
    "pytdx": ("data_sources.tdx_source", "TdxSource"),
    "pytdxdata": ("data_sources.pytdxdata_source", "PytdxDataSource"),
    "baostock": ("data_sources.baostock_source", "BaostockSource"),
    "akshare": ("data_sources.akshare_source", "AkShareSource"),
    "yfinance": ("data_sources.yfinance_source", "YFinanceSource"),
    "tushare": ("data_sources.tushare_source", "TushareSource"),
    "tencent": ("data_sources.tencent_source", "TencentSource"),
    "cnindex": ("data_sources.official_index_source", "CNIndexSource"),
    "csindex": ("data_sources.official_index_source", "CSIndexSource"),
    "exchange_official": (
        "data_sources.a_share_official_stock_master",
        "AShareOfficialStockMasterSource",
    ),
    "hkex_official": (
        "data_sources.hkex_calendar_source",
        "HKEXOfficialCalendarSource",
    ),
}

# Sources requiring Eastmoney proxy-patch bootstrap before module import.
PROXY_PATCH_SOURCES: frozenset[str] = frozenset({"akshare"})

# Underlying providers shared across multiple market instances (e.g. a_stock + hk_stock).
SHARED_PROBE_PROVIDERS: frozenset[str] = frozenset({"akshare"})


@dataclass
class SourceSpec:
    """Pure-memory metadata describing a configured (source_name, region) instance."""

    source_name: str
    region: str
    instance_name: str
    source_config: Dict[str, Any]
    rate_limit_config: Any
    supported_exchanges: List[str] = field(default_factory=list)
    instrument_types_supported: List[str] = field(default_factory=list)


@dataclass
class ProbeOutcome:
    """Cached result of a provider-level connectivity probe."""

    ok: bool
    checked_at: float
    expires_at: float
    error: Optional[str] = None


@dataclass
class SourceActivationState:
    """Source-level activation and circuit-breaker status."""

    status: str = "pending"  # pending | ready | failed
    error: Optional[str] = None
    last_attempt_monotonic: float = 0.0
    cooldown_until_monotonic: float = 0.0
    consecutive_failures: int = 0
    probe_reused: bool = False


class ProviderProbeCoordinator:
    """Coordinates shared connectivity probes across multi-market provider instances."""

    def __init__(
        self,
        *,
        default_ttl_seconds: float = 300.0,
        default_cooldown_seconds: float = 60.0,
    ) -> None:
        self.default_ttl_seconds = float(default_ttl_seconds)
        self.default_cooldown_seconds = float(default_cooldown_seconds)
        self._outcomes: Dict[str, ProbeOutcome] = {}
        self._locks_by_loop: "WeakKeyDictionary[asyncio.AbstractEventLoop, Dict[str, asyncio.Lock]]" = (
            WeakKeyDictionary()
        )

    def _get_lock(self, provider_name: str) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        loop_locks = self._locks_by_loop.setdefault(loop, {})
        lock = loop_locks.get(provider_name)
        if lock is None:
            lock = asyncio.Lock()
            loop_locks[provider_name] = lock
        return lock

    def get_cached_result(
        self,
        provider_name: str,
        *,
        now: Optional[float] = None,
    ) -> Optional[ProbeOutcome]:
        outcome = self._outcomes.get(provider_name)
        if outcome is None:
            return None
        current = time.monotonic() if now is None else now
        if current >= outcome.expires_at:
            return None
        return outcome

    def is_in_cooldown(
        self,
        provider_name: str,
        *,
        now: Optional[float] = None,
    ) -> bool:
        outcome = self.get_cached_result(provider_name, now=now)
        return outcome is not None and not outcome.ok

    def mark_result(
        self,
        provider_name: str,
        ok: bool,
        error: Optional[str] = None,
        *,
        ttl_seconds: Optional[float] = None,
        cooldown_seconds: Optional[float] = None,
    ) -> ProbeOutcome:
        now = time.monotonic()
        duration = (
            (self.default_ttl_seconds if ttl_seconds is None else float(ttl_seconds))
            if ok
            else (
                self.default_cooldown_seconds
                if cooldown_seconds is None
                else float(cooldown_seconds)
            )
        )
        outcome = ProbeOutcome(
            ok=bool(ok),
            checked_at=now,
            expires_at=now + max(0.0, duration),
            error=error,
        )
        self._outcomes[provider_name] = outcome
        return outcome

    async def probe_provider(
        self,
        provider_name: str,
        probe_factory: Callable[[], Awaitable[bool]],
        *,
        force: bool = False,
        ttl_seconds: Optional[float] = None,
        cooldown_seconds: Optional[float] = None,
    ) -> Tuple[bool, bool, Optional[str]]:
        """Run or reuse a provider-level probe under a per-provider async lock.

        Returns ``(ok, reused_cached, error_message)``.
        """
        async with self._get_lock(provider_name):
            if not force:
                cached = self.get_cached_result(provider_name)
                if cached is not None:
                    return cached.ok, True, cached.error
            try:
                ok = bool(await probe_factory())
                error = None if ok else f"provider probe returned False: {provider_name}"
            except Exception as exc:
                ok = False
                error = str(exc)
            self.mark_result(
                provider_name,
                ok,
                error=error,
                ttl_seconds=ttl_seconds,
                cooldown_seconds=cooldown_seconds,
            )
            return ok, False, error

    def invalidate(self, provider_name: Optional[str] = None) -> None:
        if provider_name is None:
            self._outcomes.clear()
        else:
            self._outcomes.pop(provider_name, None)

    def reset(self) -> None:
        self._outcomes.clear()
        self._locks_by_loop.clear()


def ensure_proxy_patch_for_source(source_name: str) -> None:
    """Lazily install AkShare proxy patch only when a requiring source is loaded."""
    if source_name not in PROXY_PATCH_SOURCES:
        return
    from proxy_patch_bootstrap import install_akshare_proxy_patch

    install_akshare_proxy_patch(required=False)


def load_source_class(source_name: str, *, logger: Any = None) -> Optional[Type[Any]]:
    """Lazily import and return the concrete data source class for ``source_name``."""
    spec = SOURCE_CLASS_SPECS.get(source_name)
    if spec is None:
        if logger is not None:
            logger.warning("[DataSourceFactory] Unknown source type: %s", source_name)
        return None
    ensure_proxy_patch_for_source(source_name)
    module_path, class_name = spec
    module = importlib.import_module(module_path)
    return getattr(module, class_name)


def instantiate_source(
    source_name: str,
    instance_name: str,
    source_config: Dict[str, Any],
    rate_limit_config: Any,
    *,
    logger: Any = None,
) -> Optional[Any]:
    """Lazily load and instantiate a concrete data source with its configured options."""
    source_cls = load_source_class(source_name, logger=logger)
    if source_cls is None:
        return None

    if source_name == "pytdx":
        return source_cls(
            instance_name,
            rate_limit_config,
            pool_size=source_config.get("connection_pool_size", 3),
            connection_timeout=source_config.get("connection_timeout_sec", 10),
            ip_refresh_hours=source_config.get("ip_refresh_interval_hours", 24),
            batch_size=source_config.get("batch_size", 800),
            host_probe_workers=source_config.get("host_probe_workers", 16),
            host_probe_timeout_sec=source_config.get("host_probe_timeout_sec", 0.7),
            host_refresh_deadline_sec=source_config.get("host_refresh_deadline_sec", 8),
        )
    if source_name == "baostock":
        connection_timeout = source_config.get(
            "connection_timeout",
            source_config.get("connection_timeout_sec", 30.0),
        )
        login_timeout = source_config.get("login_timeout", connection_timeout)
        return source_cls(
            instance_name,
            rate_limit_config,
            connection_timeout_seconds=connection_timeout,
            login_timeout_seconds=login_timeout,
            daily_request_safety_limit=source_config.get(
                "daily_request_safety_limit",
                min(rate_limit_config.max_requests_per_day, 40000),
            ),
            usage_state_path=source_config.get(
                "usage_state_path",
                "data/runtime/baostock/api_usage.json",
            ),
            session_lock_path=source_config.get(
                "session_lock_path",
                "data/runtime/baostock/session.lock",
            ),
        )
    if source_name in {"akshare", "yfinance", "tushare"}:
        return source_cls(instance_name, rate_limit_config)
    return source_cls(instance_name, rate_limit_config, config=source_config)


def build_source_specs(
    data_config: Dict[str, Any],
    sources_config: Dict[str, Any],
    *,
    rate_limit_builder: Callable[[str], Any],
    exchange_mapper: Any,
    logger: Any = None,
) -> List[SourceSpec]:
    """Build pure-memory SourceSpec entries for all enabled (source_name, region) pairs."""
    specs: List[SourceSpec] = []
    for source_name, source_config in sources_config.items():
        if not isinstance(source_config, dict):
            continue
        if not source_config.get("enabled", False):
            if logger is not None:
                logger.info("[DataSourceFactory] Skipping disabled source: %s", source_name)
            continue
        if source_name not in SOURCE_CLASS_SPECS:
            if logger is not None:
                logger.warning("[DataSourceFactory] Unknown source type: %s", source_name)
            continue
        rate_limit_config = rate_limit_builder(source_name)
        supported_regions = source_config.get("exchanges_supported", []) or []
        instrument_types = [
            item.lower()
            for item in (source_config.get("instrument_types_supported", []) or [])
            if isinstance(item, str) and item
        ]
        for region in supported_regions:
            if region is None:
                continue
            if not data_config.get(region, {}).get("enabled", False):
                if logger is not None:
                    logger.info(
                        "[DataSourceFactory] Skipping %s for %s (region disabled)",
                        region,
                        source_name,
                    )
                continue
            specs.append(
                SourceSpec(
                    source_name=source_name,
                    region=region,
                    instance_name=f"{source_name}_{region}",
                    source_config=source_config,
                    rate_limit_config=rate_limit_config,
                    supported_exchanges=list(
                        exchange_mapper.get_exchanges_from_region(region) or []
                    ),
                    instrument_types_supported=list(instrument_types),
                )
            )
    return specs


def attach_shared_probe_hook(
    source_instance: Any,
    provider_name: str,
    coordinator: ProviderProbeCoordinator,
    *,
    cooldown_seconds: float,
    on_probe_reused: Optional[Callable[[bool], None]] = None,
) -> None:
    """Wrap ``_test_akshare_connection`` so multi-market instances share one probe."""
    if provider_name not in SHARED_PROBE_PROVIDERS:
        return
    original_probe = getattr(source_instance, "_test_akshare_connection", None)
    if not callable(original_probe) or getattr(original_probe, "_shared_probe_wrapped", False):
        return

    async def _shared_probe() -> bool:
        ok, reused, _error = await coordinator.probe_provider(
            provider_name,
            original_probe,
            cooldown_seconds=cooldown_seconds,
        )
        if on_probe_reused is not None:
            on_probe_reused(reused)
        return ok

    _shared_probe._shared_probe_wrapped = True  # type: ignore[attr-defined]
    source_instance._test_akshare_connection = _shared_probe


def is_requests_transport_error(exc: BaseException) -> bool:
    """Check requests Timeout/ConnectionError without eagerly importing requests."""
    requests_mod = sys.modules.get("requests")
    if requests_mod is None:
        return False
    req_exceptions = getattr(requests_mod, "exceptions", None)
    if req_exceptions is None:
        return False
    types_to_check = tuple(
        cls
        for cls in (
            getattr(req_exceptions, "Timeout", None),
            getattr(req_exceptions, "ConnectionError", None),
        )
        if isinstance(cls, type)
    )
    return bool(types_to_check) and isinstance(exc, types_to_check)


def get_loop_scoped_lock(
    locks_by_loop: "WeakKeyDictionary[asyncio.AbstractEventLoop, Dict[Tuple[str, str], asyncio.Lock]]",
    key: Tuple[str, str],
) -> asyncio.Lock:
    """Return an asyncio.Lock scoped to the currently running event loop."""
    loop = asyncio.get_running_loop()
    loop_locks = locks_by_loop.setdefault(loop, {})
    lock = loop_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        loop_locks[key] = lock
    return lock


def resolve_source_spec(
    source_specs: Dict[str, SourceSpec],
    spec_by_region: Dict[str, Dict[str, SourceSpec]],
    source_name: str,
    region: Optional[str] = None,
) -> Optional[SourceSpec]:
    """Resolve a registered SourceSpec by base or instance name and optional region."""
    if region:
        spec = spec_by_region.get(region, {}).get(source_name)
        if spec is not None:
            return spec
        candidate = source_specs.get(source_name)
        if candidate is not None and candidate.region == region:
            return candidate
        return None
    if source_name in source_specs:
        return source_specs[source_name]
    for name, spec in source_specs.items():
        if spec.source_name == source_name or name == source_name or name.startswith(f"{source_name}_"):
            return spec
    return None


def register_specs_on_factory(factory: Any, logger: Any) -> None:
    """Populate pure-memory SourceSpec indices on a DataSourceFactory."""
    data_config = factory.config.get("data_sources", {})
    sources_config = factory.config.get("data_sources_config", {})
    routing_config = factory.config.get("routing", {})
    factory.routing = routing_config if isinstance(routing_config, dict) else {}

    factory._source_specs.clear()
    factory._region_source_specs.clear()
    factory._spec_by_region.clear()

    specs = build_source_specs(
        data_config,
        sources_config,
        rate_limit_builder=factory._get_rate_limit_config_for_source,
        exchange_mapper=factory.exchange_mapper,
        logger=logger,
    )
    for spec in specs:
        factory._source_specs[spec.instance_name] = spec
        factory._region_source_specs.setdefault(spec.region, []).append(spec)
        factory._spec_by_region.setdefault(spec.region, {})[spec.source_name] = spec
        factory._activation_states.setdefault(spec.instance_name, SourceActivationState())


def sync_factor_route_instances_on_factory(
    factory: Any,
    logger: Any,
    exchange: Optional[str] = None,
) -> None:
    """Refresh factory.factor_routes instance bindings from active sources."""
    exchanges = [exchange] if exchange else list(factory._factor_route_specs.keys())
    for ex in exchanges:
        spec = factory._factor_route_specs.get(ex)
        if not spec:
            continue
        primary_name = spec.get("primary")
        fallback_name = spec.get("fallback")
        validator_name = spec.get("validator")
        region = factory.exchange_mapper.get_region_from_exchange(ex.upper())
        primary_inst = (
            factory._get_source_instance(primary_name, exchange=ex) if primary_name else None
        )
        fallback_inst = (
            factory._get_source_instance(fallback_name, exchange=ex) if fallback_name else None
        )
        has_primary_spec = bool(primary_name and factory._resolve_source_spec(primary_name, region=region))
        if primary_inst is None and fallback_inst is not None and not has_primary_spec:
            logger.warning(
                "[DataSourceFactory] factor_route[%s] primary %s unavailable; "
                "promoting fallback %s to primary",
                ex,
                primary_name,
                fallback_name,
            )
            primary_inst, fallback_inst = fallback_inst, None
        validator_inst = None
        if validator_name == "tdx_xdxr":
            pytdx_source = factory._get_source_instance("pytdx", exchange=ex)
            if pytdx_source and hasattr(pytdx_source, "factor_engine"):
                validator_inst = pytdx_source.factor_engine
        elif validator_name:
            validator_inst = factory._get_source_instance(validator_name, exchange=ex)
        factory.factor_routes[ex] = {
            "primary_instance": primary_inst,
            "validator_instance": validator_inst,
            "fallback_instance": fallback_inst,
        }


async def activate_source_on_factory(
    factory: Any,
    source_name: str,
    region: Optional[str] = None,
    *,
    force: bool = False,
    logger: Any,
) -> Optional[Any]:
    """Concurrency-safe, idempotent lazy activation with shared probing and circuit breaking."""
    existing = factory._get_source_instance(source_name, region=region)
    spec = factory._resolve_source_spec(source_name, region=region)
    if existing is not None and spec is None:
        return existing
    if spec is None:
        return None

    lock = get_loop_scoped_lock(factory._activation_locks_by_loop, (spec.source_name, spec.region))
    async with lock:
        instance = factory.sources.get(spec.instance_name)
        state = factory._activation_states.setdefault(spec.instance_name, SourceActivationState())
        if instance is not None and (state.status == "ready" or not force):
            return instance

        now = time.monotonic()
        if not force and state.status == "failed" and now < state.cooldown_until_monotonic:
            return None

        if (
            not force
            and spec.source_name in SHARED_PROBE_PROVIDERS
            and factory.probe_coordinator.is_in_cooldown(spec.source_name, now=now)
        ):
            outcome = factory.probe_coordinator.get_cached_result(spec.source_name, now=now)
            state.status = "failed"
            state.error = outcome.error if outcome else f"provider cooldown: {spec.source_name}"
            state.last_attempt_monotonic = now
            state.cooldown_until_monotonic = (
                outcome.expires_at if outcome else now + factory.activation_failure_cooldown_sec
            )
            state.probe_reused = True
            logger.warning(
                "[DataSourceFactory] Skipping %s during shared provider cooldown: %s",
                spec.instance_name,
                state.error,
            )
            return None

        state.last_attempt_monotonic = now
        reused_flag = [False]
        source_instance = None
        try:
            source_instance = factory._create_source_instance(
                spec.source_name,
                spec.instance_name,
                spec.source_config,
                spec.rate_limit_config,
            )
            if source_instance is None:
                raise RuntimeError(f"Unable to instantiate source: {spec.source_name}")
            source_instance.supported_exchanges = (
                list(spec.supported_exchanges)
                or getattr(source_instance, "supported_exchanges", [])
            )
            source_instance.supported_regions = [spec.region]
            source_instance.instrument_types_supported = list(spec.instrument_types_supported)
            attach_shared_probe_hook(
                source_instance,
                spec.source_name,
                factory.probe_coordinator,
                cooldown_seconds=factory.activation_failure_cooldown_sec,
                on_probe_reused=lambda reused: reused_flag.__setitem__(0, reused),
            )
            await source_instance.initialize()
            factory.sources[spec.instance_name] = source_instance
            region_list = factory.region_sources.setdefault(spec.region, [])
            if all(id(s) != id(source_instance) for s in region_list):
                region_list.append(source_instance)
            factory.source_instances_by_region.setdefault(spec.region, {})[
                spec.source_name
            ] = source_instance
            state.status = "ready"
            state.error = None
            state.consecutive_failures = 0
            state.cooldown_until_monotonic = 0.0
            state.probe_reused = reused_flag[0]
            factory._sync_factor_route_instances()
            logger.info(
                "[DataSourceFactory] Activated %s for %s (probe_reused=%s)",
                spec.instance_name,
                spec.region,
                state.probe_reused,
            )
            return source_instance
        except Exception as exc:
            if source_instance is not None and callable(getattr(source_instance, "close", None)):
                try:
                    await source_instance.close()
                except Exception:
                    pass
            state.status = "failed"
            state.error = str(exc)
            state.consecutive_failures += 1
            state.cooldown_until_monotonic = (
                time.monotonic() + factory.activation_failure_cooldown_sec
            )
            state.probe_reused = reused_flag[0]
            logger.error(
                "[DataSourceFactory] Failed to activate %s: %s",
                spec.instance_name,
                exc,
            )
            return None
