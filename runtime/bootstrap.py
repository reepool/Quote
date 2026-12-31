"""Explicit runtime composition root with idempotent init and symmetric shutdown."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import sys
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, FrozenSet, Iterable, Optional, Set

logger = logging.getLogger("runtime.bootstrap")


class RuntimeMode(str, Enum):
    """Supported process assembly profiles."""

    API_READONLY = "api_readonly"
    SCHEDULER = "scheduler"
    CLI = "cli"
    FULL = "full"
    WORKER = "worker"


@dataclass(frozen=True)
class RuntimeCapabilities:
    """Explicit capability flags governing what a runtime initializes."""

    domains: Optional[FrozenSet[str]] = None
    include_data_sources: bool = True
    seed_master_data: bool = True
    load_progress: bool = True
    read_only_storage: bool = False

    @classmethod
    def default_for_mode(cls, mode: RuntimeMode) -> "RuntimeCapabilities":
        """Return minimal default capabilities for a runtime mode."""
        if mode == RuntimeMode.API_READONLY:
            return cls(
                domains=None,
                include_data_sources=False,
                seed_master_data=False,
                load_progress=False,
                read_only_storage=True,
            )
        if mode == RuntimeMode.CLI:
            return cls(
                domains=None,
                include_data_sources=True,
                seed_master_data=False,
                load_progress=True,
                read_only_storage=False,
            )
        return cls(
            domains=None,
            include_data_sources=True,
            seed_master_data=True,
            load_progress=True,
            read_only_storage=False,
        )

    @classmethod
    def for_domains(
        cls,
        domains: Iterable[str],
        *,
        include_data_sources: bool = False,
        seed_master_data: bool = False,
        load_progress: bool = False,
        read_only_storage: bool = False,
    ) -> "RuntimeCapabilities":
        """Build declarative capabilities restricted to the given domain names."""
        normalized = frozenset(
            item.strip() for item in (str(d) for d in domains) if item.strip()
        )
        return cls(
            domains=normalized,
            include_data_sources=include_data_sources,
            seed_master_data=seed_master_data,
            load_progress=load_progress,
            read_only_storage=read_only_storage,
        )


_DOMAIN_STORAGE_INITIALIZERS: dict[str, tuple[str, str]] = {
    "company_profile": ("research_storage", "_initialize_research_storage"),
}

DEPLOYMENT_TOPOLOGY_RUNBOOK = "docs/operations/deployment_topology_runbook.md"


def _parse_positive_int(raw: Any, source: str) -> int:
    from utils.exceptions import ConfigurationError

    if isinstance(raw, bool):
        raise ConfigurationError(
            f"Invalid workers value from {source}: expected positive integer, got bool {raw!r}. "
            f"See {DEPLOYMENT_TOPOLOGY_RUNBOOK}.",
            error_code="CONFIG_INVALID_TOPOLOGY",
            context={"source": source, "value": raw, "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK},
        )
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(
            f"Invalid workers value from {source}: expected positive integer, got {raw!r}. "
            f"See {DEPLOYMENT_TOPOLOGY_RUNBOOK}.",
            error_code="CONFIG_INVALID_TOPOLOGY",
            context={"source": source, "value": raw, "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK},
        ) from exc
    if value < 1:
        raise ConfigurationError(
            f"Invalid workers value from {source}: must be >= 1, got {value}. "
            f"See {DEPLOYMENT_TOPOLOGY_RUNBOOK}.",
            error_code="CONFIG_INVALID_TOPOLOGY",
            context={"source": source, "value": value, "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK},
        )
    return value


def validate_deployment_topology(
    mode: RuntimeMode | str,
    *,
    workers: Optional[int] = None,
    settings: Any = None,
) -> dict[str, Any]:
    """Validate deployment topology invariants and fail fast on unsafe multi-worker modes.

    Official topologies:
    - Single-process ``full`` (``workers == 1``)
    - Dual-process split: stateless read-only ``api`` / ``api_readonly`` (``workers >= 1``)
      plus single-worker ``scheduler`` (``workers == 1``)
    """
    from utils.exceptions import ConfigurationError

    if isinstance(mode, RuntimeMode):
        target_mode = mode
    else:
        raw_mode = str(mode or "").strip().lower()
        if raw_mode == "api":
            target_mode = RuntimeMode.API_READONLY
        else:
            try:
                target_mode = RuntimeMode(raw_mode)
            except ValueError as exc:
                raise ConfigurationError(
                    f"Unsupported deployment mode {mode!r}. "
                    f"See {DEPLOYMENT_TOPOLOGY_RUNBOOK}.",
                    error_code="CONFIG_INVALID_TOPOLOGY",
                    context={"mode": mode, "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK},
                ) from exc

    if workers is not None:
        effective_workers = _parse_positive_int(workers, "argument 'workers'")
    elif settings is not None:
        effective_workers = _parse_positive_int(settings.api.workers, "settings.api.workers")
    else:
        env_canonical = os.environ.get("QUOTE_API_WORKERS")
        env_legacy = os.environ.get("API_WORKERS")
        if env_canonical is not None and env_canonical.strip() != "":
            effective_workers = _parse_positive_int(env_canonical.strip(), "QUOTE_API_WORKERS")
        elif env_legacy is not None and env_legacy.strip() != "":
            effective_workers = _parse_positive_int(env_legacy.strip(), "API_WORKERS")
        else:
            from utils import config_manager

            effective_workers = _parse_positive_int(
                config_manager.get_settings().api.workers,
                "config_manager.get_settings().api.workers",
            )

    if target_mode in {RuntimeMode.FULL, RuntimeMode.SCHEDULER} and effective_workers > 1:
        raise ConfigurationError(
            f"Refusing to start mode '{target_mode.value}' with workers={effective_workers} (> 1): "
            "running multiple workers in full/scheduler mode causes duplicate scheduler execution "
            "and split in-memory state (locks, caches, monitor state, job registries). "
            "Use the official dual-process split topology instead: stateless read-only "
            "`python main.py api` (workers > 1 allowed) + single-worker "
            "`python main.py scheduler` (workers=1). "
            f"See {DEPLOYMENT_TOPOLOGY_RUNBOOK}.",
            error_code="CONFIG_INVALID_TOPOLOGY",
            context={
                "mode": target_mode.value,
                "workers": effective_workers,
                "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK,
            },
        )

    topology_map = {
        RuntimeMode.FULL: "single_process_full",
        RuntimeMode.API_READONLY: "dual_process_api",
        RuntimeMode.SCHEDULER: "dual_process_scheduler",
        RuntimeMode.CLI: "cli",
        RuntimeMode.WORKER: "worker",
    }
    return {
        "mode": target_mode.value,
        "workers": effective_workers,
        "topology": topology_map[target_mode],
        "multi_worker_allowed": target_mode == RuntimeMode.API_READONLY,
        "runbook": DEPLOYMENT_TOPOLOGY_RUNBOOK,
    }


def validate_startup_config(config_dir: str | Path = "config") -> Any:
    """Run fail-fast typed config validation when ``config.schemas`` is available."""
    import importlib.util

    if importlib.util.find_spec("config.schemas") is None:
        logger.debug("[Runtime] config.schemas not available; skipping typed config check")
        return None
    from config import schemas as config_schemas

    validator = getattr(config_schemas, "validate_config_directory", None)
    if not callable(validator):
        logger.debug("[Runtime] config.schemas.validate_config_directory missing; skipping")
        return None
    return validator(config_dir)


def run_config_check(config_dir: str = "config", as_json: bool = False) -> int:
    """Lazily validate configuration directory via ``config.schemas`` and return exit code."""
    import importlib.util
    import json

    if importlib.util.find_spec("config.schemas") is None:
        payload = {
            "ok": False,
            "config_dir": config_dir,
            "error": "config.schemas module is not available",
            "errors": ["config.schemas.validate_config_directory is not installed"],
        }
        print(
            json.dumps(payload, ensure_ascii=False, indent=2)
            if as_json
            else f"配置校验失败: {payload['error']}",
            file=sys.stdout if as_json else sys.stderr,
        )
        return 1
    from config.schemas import validate_config_directory

    try:
        result = validate_config_directory(config_dir)
    except Exception as exc:
        payload = {"ok": False, "config_dir": config_dir, "error": str(exc), "errors": [str(exc)]}
        print(
            json.dumps(payload, ensure_ascii=False, indent=2)
            if as_json
            else f"配置校验失败: {exc}",
            file=sys.stdout if as_json else sys.stderr,
        )
        return 1
    if hasattr(result, "model_dump"):
        dumped = result.model_dump(mode="json")
        ok = bool(dumped.get("ok", dumped.get("valid", not dumped.get("errors"))))
        data = {
            "ok": ok,
            "config_dir": config_dir,
            "sections": sorted(dumped.keys()),
            "scheduler_jobs": len((dumped.get("scheduler") or {}).get("jobs") or {}),
            "retired_jobs": len((dumped.get("scheduler") or {}).get("retired_jobs") or {}),
            "policies": sorted(
                k for k, v in (dumped.get("policies") or {}).items() if v is not None
            ),
            "errors": list(dumped.get("errors") or []),
        }
    elif isinstance(result, dict):
        data = dict(result)
        ok = bool(data.get("ok", data.get("valid", not data.get("errors"))))
    else:
        ok = True
        data = {"ok": True, "config_dir": config_dir, "result": str(result)}
    if as_json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    elif ok:
        print(f"配置校验通过: {config_dir}")
    else:
        print(f"配置校验失败: {config_dir} -> {data.get('errors', data)}", file=sys.stderr)
    return 0 if ok else 1


def _accepts_keyword(func: Any, keyword: str) -> bool:
    """Return True if callable accepts the given keyword argument."""
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return False
    for param in signature.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            return True
        if param.name == keyword and param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            return True
    return False


def call_storage_initialize(storage: Any, *, read_only: bool) -> Any:
    """Invoke ``storage.initialize`` compatibly with optional ``read_only`` support.

    When ``storage.initialize`` supports a ``read_only`` keyword argument, it is
    forwarded verbatim. Otherwise, ``initialize()`` is only called when
    ``read_only`` is False so read-only startup never triggers implicit DDL writes.
    """
    init_fn = getattr(storage, "initialize", None)
    if not callable(init_fn):
        return None
    if _accepts_keyword(init_fn, "read_only"):
        return init_fn(read_only=read_only)
    if not read_only:
        return init_fn()
    logger.debug(
        "[Runtime] Skipping %s.initialize() in read-only mode (no read_only parameter)",
        type(storage).__name__,
    )
    return None


def _get_loop_lock(owner: Any) -> asyncio.Lock:
    """Return an asyncio.Lock bound to the currently running event loop."""
    loop_id = id(asyncio.get_running_loop())
    lock = getattr(owner, "_init_lock", None)
    if lock is None or getattr(owner, "_init_lock_loop_id", None) != loop_id:
        lock = asyncio.Lock()
        owner._init_lock = lock
        owner._init_lock_loop_id = loop_id
    return lock


def _resolve_dm_flags(
    *,
    mode: str,
    include_data_sources: Optional[bool],
    load_progress: Optional[bool],
    seed_master_data: Optional[bool],
) -> tuple[str, bool, bool, bool, bool]:
    normalized_mode = str(mode or "full_sync").strip().lower()
    if normalized_mode == "readonly_api":
        read_only = True
        eff_sources = False if include_data_sources is None else bool(include_data_sources)
        eff_progress = False if load_progress is None else bool(load_progress)
        eff_seed = False if seed_master_data is None else bool(seed_master_data)
    elif normalized_mode == "full_sync":
        read_only = False
        eff_sources = True if include_data_sources is None else bool(include_data_sources)
        eff_progress = True if load_progress is None else bool(load_progress)
        eff_seed = True if seed_master_data is None else bool(seed_master_data)
    else:
        raise ValueError(f"Unsupported DataManager initialize mode: {mode!r}")
    return normalized_mode, read_only, eff_sources, eff_progress, eff_seed


def _call_storage_hook(hook: Any, **kwargs: Any) -> None:
    """Call a DataManager storage initializer forwarding only accepted keywords."""
    filtered = {k: v for k, v in kwargs.items() if _accepts_keyword(hook, k)}
    hook(**filtered)


async def initialize_data_manager(
    dm: Any,
    *,
    mode: str = "full_sync",
    include_data_sources: Optional[bool] = None,
    load_progress: Optional[bool] = None,
    seed_master_data: Optional[bool] = None,
) -> None:
    """Idempotent, mode-aware initializer extracted from ``DataManager.initialize``."""
    from utils import dm_logger

    norm_mode, read_only, eff_sources, eff_progress, eff_seed = _resolve_dm_flags(
        mode=mode,
        include_data_sources=include_data_sources,
        load_progress=load_progress,
        seed_master_data=seed_master_data,
    )

    lock = _get_loop_lock(dm)
    async with lock:
        components: Set[str] = getattr(dm, "_init_components", None)
        if components is None:
            components = set()
            dm._init_components = components

        need_base = "base" not in components
        need_writable = (not read_only) and ("writable_storage" not in components)
        need_seed = eff_seed and ("master_data_seed" not in components)
        need_sources = eff_sources and ("data_sources" not in components)
        need_progress = eff_progress and ("progress" not in components)

        if (
            getattr(dm, "_initialized", False)
            and not need_base
            and not need_writable
            and not need_seed
            and not need_sources
            and not need_progress
        ):
            dm_logger.debug(
                "[DataManager] Already initialized with required capabilities (mode=%s)",
                norm_mode,
            )
            return

        try:
            dm_logger.info(
                "Initializing DataManager components (mode=%s, sources=%s, seed=%s, progress=%s)...",
                norm_mode,
                eff_sources,
                eff_seed,
                eff_progress,
            )

            if not read_only and (need_base or need_writable):
                data_dir = dm.data_config.get("data_dir", "data")
                os.makedirs(data_dir, exist_ok=True)
                os.makedirs(os.path.join(data_dir, "backups"), exist_ok=True)
                os.makedirs(os.path.join(data_dir, "reports"), exist_ok=True)

            if need_base or need_writable:
                db_ops = getattr(dm, "db_ops", None)
                if db_ops is not None:
                    db = getattr(db_ops, "db", None)
                    needs_db_init = not getattr(db_ops, "SessionLocal", None) or (
                        not read_only
                        and db is not None
                        and not getattr(db, "_schema_initialized", True)
                    )
                    if needs_db_init:
                        if _accepts_keyword(db_ops.initialize, "read_only"):
                            await db_ops.initialize(read_only=read_only)
                        elif read_only and db is not None:
                            call_storage_initialize(db, read_only=True)
                            db_ops.engine = db.sync_engine
                            db_ops.async_engine = db.async_engine
                            db_ops.SessionLocal = db.SessionLocal
                            db_ops.AsyncSessionLocal = db.TaskAsyncSessionLocal
                        else:
                            await db_ops.initialize()

            if need_base or need_writable:
                _call_storage_hook(dm._initialize_research_storage, read_only=read_only)

            if need_base or need_writable or need_seed:
                _call_storage_hook(
                    dm._initialize_futures_storage,
                    seed_master_data=eff_seed,
                    read_only=read_only,
                )
                _call_storage_hook(
                    dm._initialize_fx_storage,
                    seed_master_data=eff_seed,
                    read_only=read_only,
                )
                _call_storage_hook(
                    dm._initialize_special_commodity_storage,
                    seed_master_data=eff_seed,
                    read_only=read_only,
                )

            if need_sources:
                from proxy_patch_bootstrap import install_akshare_proxy_patch
                from data_sources.source_factory import get_data_source_factory

                install_akshare_proxy_patch(required=False)
                dm.source_factory = await get_data_source_factory(dm.db_ops)
                components.add("data_sources")
            elif not eff_sources:
                dm_logger.info(
                    "[DataManager] Skipping data source factory initialization "
                    "(include_data_sources=false)"
                )

            if need_progress:
                await dm._load_progress()
                components.add("progress")
            elif not eff_progress:
                dm_logger.info(
                    "[DataManager] Skipping download progress load "
                    "(load_progress=false)"
                )

            components.add("base")
            if not read_only:
                components.add("writable_storage")
            if eff_seed:
                components.add("master_data_seed")
            dm._initialized = True
            dm_logger.info("DataManager initialized successfully (mode=%s)", norm_mode)

        except Exception as e:
            dm_logger.error(f"Failed to initialize DataManager: {e}")
            raise


def _normalize_store_path(path: Any) -> str:
    return str(Path(path).expanduser())


READ_SERVICE_NAMES: FrozenSet[str] = frozenset(
    {
        "corporate_action_read_service",
        "industry_read_service",
        "financial_read_service",
        "company_and_analytics_read_service",
        "research_query_service",
    }
)

WRITE_SERVICE_NAMES: FrozenSet[str] = frozenset(
    {
        "adjustment_factor_service",
        "canonical_promotion_service",
        "corporate_action_review_service",
        "corporate_action_resolution_service",
        "corporate_action_observation_service",
        "dcf_context_assembler",
        "dcf_orchestration_service",
        "announcement_asset_orchestration_service",
        "industry_orchestration_service",
        "financial_orchestration_service",
        "futures_orchestration_service",
        "fx_and_commodity_orchestration_service",
        "instrument_master_service",
        "index_master_service",
        "hkex_master_service",
        "delisted_quote_backfill_service",
        "quote_maintenance_service",
        "gap_repair_service",
        "tdx_factor_audit_service",
    }
)

ALL_SERVICE_NAMES: FrozenSet[str] = READ_SERVICE_NAMES | WRITE_SERVICE_NAMES


class AppRuntime:
    """Process-scoped composition root owning lifecycle, service registry, and store caches."""

    def __init__(self) -> None:
        self.mode: Optional[RuntimeMode] = None
        self.capabilities: Optional[RuntimeCapabilities] = None
        self.initialized: bool = False
        self._init_calls: int = 0
        self._initialized_components: Set[str] = set()
        self._init_lock: Optional[asyncio.Lock] = None
        self._init_lock_loop_id: Optional[int] = None

        self._data_manager: Any = None
        self._scheduler_monitor: Any = None
        self._task_manager_bot: Any = None
        self._telegram_bot: Any = None
        self._annual_profile_app: Any = None
        self._services: dict[str, Any] = {}

        self._backtest_quote_store: Any = None
        self._backtest_quote_store_path: Optional[str] = None
        self._backtest_financial_store: Any = None
        self._backtest_financial_store_path: Optional[str] = None
        self._backtest_query_service: Any = None
        self._backtest_query_service_key: Optional[tuple[Optional[str], Optional[str]]] = None

    @property
    def read_services(self) -> FrozenSet[str]:
        """Return the immutable set of read-only domain service names."""
        return READ_SERVICE_NAMES

    def registered_service_names(self) -> tuple[str, ...]:
        """Return service names allowed for the current runtime mode (sorted)."""
        if self._effective_read_only():
            return tuple(sorted(READ_SERVICE_NAMES))
        return tuple(sorted(ALL_SERVICE_NAMES))

    def _build_service(self, name: str) -> Any:
        dm = self._resolve_data_manager()
        if name == "research_query_service":
            from research.query_service import ResearchQueryService

            storage = getattr(dm, "research_storage", None)
            if storage is None:
                require_fn = getattr(dm, "_require_research_storage", None)
                if callable(require_fn):
                    storage = require_fn()
            return ResearchQueryService(
                storage,
                db_ops=getattr(dm, "db_ops", None),
                research_config=getattr(dm, "research_config", None),
                data_config=getattr(dm, "data_config", None),
                industry_read_service=self.get_service("industry_read_service"),
                financial_read_service=self.get_service("financial_read_service"),
                company_and_analytics_read_service=self.get_service(
                    "company_and_analytics_read_service"
                ),
            )
        return getattr(dm, name)

    def get_service(self, name: str) -> Any:
        """Lazily resolve and cache a domain service respecting runtime mode boundaries."""
        if name not in ALL_SERVICE_NAMES:
            raise KeyError(f"Unknown runtime service: {name!r}")
        if self._effective_read_only() and name not in READ_SERVICE_NAMES:
            mode_label = self.mode.value if self.mode is not None else "read_only"
            raise RuntimeError(
                f"Service {name!r} is disabled in {mode_label} mode (read-only)"
            )
        if name not in self._services:
            self._services[name] = self._build_service(name)
        return self._services[name]

    def register_scheduler_monitor(self, monitor: Any) -> None:
        self._scheduler_monitor = monitor

    def register_task_manager_bot(self, bot: Any) -> None:
        self._task_manager_bot = bot

    def register_telegram_bot(self, bot: Any) -> None:
        self._telegram_bot = bot

    def register_annual_profile_app(self, app: Any) -> None:
        self._annual_profile_app = app

    def _resolve_data_manager(self, override: Any = None) -> Any:
        if override is not None:
            self._data_manager = override
            return override
        if self._data_manager is None:
            from data_manager import data_manager

            self._data_manager = data_manager
        return self._data_manager

    def _effective_read_only(self) -> bool:
        if self.capabilities is not None:
            return bool(self.capabilities.read_only_storage)
        return self.mode == RuntimeMode.API_READONLY

    async def initialize(
        self,
        mode: RuntimeMode = RuntimeMode.FULL,
        capabilities: Optional[RuntimeCapabilities] = None,
        *,
        data_manager: Any = None,
    ) -> "AppRuntime":
        """Idempotently initialize runtime components for the requested mode.

        Repeating the same or narrower mode is a no-op. Upgrading from
        ``API_READONLY`` to ``FULL``/``SCHEDULER`` initializes only the missing
        synchronization components.
        """
        lock = _get_loop_lock(self)
        async with lock:
            target_mode = mode if isinstance(mode, RuntimeMode) else RuntimeMode(str(mode))
            eff_caps = capabilities or RuntimeCapabilities.default_for_mode(target_mode)
            dm = self._resolve_data_manager(data_manager)

            if eff_caps.domains and eff_caps.domains <= frozenset(_DOMAIN_STORAGE_INITIALIZERS):
                pending_domains = sorted(eff_caps.domains - self._initialized_components)
                if not pending_domains and self.initialized:
                    return self
                for domain in sorted(eff_caps.domains):
                    attr_name, init_method = _DOMAIN_STORAGE_INITIALIZERS[domain]
                    if getattr(dm, attr_name, None) is None or domain not in self._initialized_components:
                        getattr(dm, init_method)()
                    if getattr(dm, attr_name, None) is None:
                        raise RuntimeError(f"{domain} storage ({attr_name}) is not initialized")
                    self._initialized_components.add(domain)
                if not self.initialized:
                    self.mode = target_mode
                    self.capabilities = eff_caps
                self.initialized = True
                self._init_calls += 1
                return self

            need_base = "readonly_base" not in self._initialized_components
            need_writable = (not eff_caps.read_only_storage) and (
                "writable_storage" not in self._initialized_components
            )
            need_seed = eff_caps.seed_master_data and (
                "master_data_seed" not in self._initialized_components
            )
            need_ds = eff_caps.include_data_sources and (
                "data_sources" not in self._initialized_components
            )
            need_progress = eff_caps.load_progress and (
                "progress" not in self._initialized_components
            )

            if (
                self.initialized
                and not need_base
                and not need_writable
                and not need_seed
                and not need_ds
                and not need_progress
            ):
                logger.debug(
                    "[Runtime] Skipping duplicate initialize (current=%s, requested=%s)",
                    self.mode,
                    target_mode,
                )
                return self

            from utils.llm import load_project_environment

            load_project_environment()
            if target_mode in {RuntimeMode.FULL, RuntimeMode.SCHEDULER}:
                validate_deployment_topology(target_mode)
            if not self.initialized and os.environ.get("QUOTE_CONFIG_CHECK", "1").strip().lower() not in {
                "0",
                "false",
                "no",
                "off",
            }:
                validate_startup_config()

            dm_mode = (
                "readonly_api"
                if (eff_caps.read_only_storage and target_mode == RuntimeMode.API_READONLY)
                else "full_sync"
            )
            init_fn = dm.initialize
            if _accepts_keyword(init_fn, "mode"):
                await init_fn(
                    mode=dm_mode,
                    include_data_sources=eff_caps.include_data_sources,
                    load_progress=eff_caps.load_progress,
                    seed_master_data=eff_caps.seed_master_data,
                )
            else:
                await init_fn(
                    include_data_sources=eff_caps.include_data_sources,
                    load_progress=eff_caps.load_progress,
                )

            self._initialized_components.add("readonly_base")
            if not eff_caps.read_only_storage:
                self._initialized_components.add("writable_storage")
            if eff_caps.seed_master_data:
                self._initialized_components.add("master_data_seed")
            if eff_caps.include_data_sources:
                self._initialized_components.add("data_sources")
            if eff_caps.load_progress:
                self._initialized_components.add("progress")

            if need_base or not self.initialized:
                self.mode = target_mode
                self.capabilities = eff_caps
            elif (
                self.mode == RuntimeMode.API_READONLY
                and target_mode != RuntimeMode.API_READONLY
            ):
                self.mode = target_mode
                self.capabilities = RuntimeCapabilities(
                    domains=eff_caps.domains or self.capabilities.domains if self.capabilities else eff_caps.domains,
                    include_data_sources=(
                        "data_sources" in self._initialized_components
                    ),
                    seed_master_data=(
                        "master_data_seed" in self._initialized_components
                    ),
                    load_progress=("progress" in self._initialized_components),
                    read_only_storage=False,
                )

            self.initialized = True
            self._init_calls += 1

            if target_mode == RuntimeMode.API_READONLY and need_base:
                self._preload_backtest_stores()

            return self

    def _preload_backtest_stores(self) -> None:
        try:
            self.get_backtest_quote_store()
        except Exception as exc:
            logger.warning("[Runtime] Backtest quote store preload skipped: %s", exc)
        try:
            self.get_backtest_financial_store()
        except Exception as exc:
            logger.warning("[Runtime] Backtest financial store preload skipped: %s", exc)

    def get_backtest_quote_store(self, db_path: Optional[str] = None) -> Any:
        """Return a cached BacktestQuoteStore initialized at most once per db_path."""
        if db_path is None:
            dm = self._data_manager
            db = getattr(getattr(dm, "db_ops", None), "db", None) if dm is not None else None
            db_path = getattr(db, "db_path", None)
            if not db_path:
                from utils import config_manager

                db_path = config_manager.get_database_path("quotes")
        resolved = _normalize_store_path(db_path)
        if (
            self._backtest_quote_store is not None
            and self._backtest_quote_store_path == resolved
        ):
            return self._backtest_quote_store

        from research.backtest_data.quote_store import BacktestQuoteStore

        store = BacktestQuoteStore(resolved)
        call_storage_initialize(store, read_only=self._effective_read_only())
        self._backtest_quote_store = store
        self._backtest_quote_store_path = resolved
        return store

    def get_backtest_financial_store(self, db_path: Optional[str] = None) -> Any:
        """Return a cached FinancialVintageStore initialized at most once per db_path."""
        if db_path is None:
            from utils import config_manager

            db_path = config_manager.get_research_config().storage.financials_db_path
        resolved = _normalize_store_path(db_path)
        if (
            self._backtest_financial_store is not None
            and self._backtest_financial_store_path == resolved
        ):
            return self._backtest_financial_store

        from research.backtest_data.financial_store import FinancialVintageStore

        store = FinancialVintageStore(resolved)
        call_storage_initialize(store, read_only=self._effective_read_only())
        self._backtest_financial_store = store
        self._backtest_financial_store_path = resolved
        return store

    def get_backtest_query_service(
        self,
        quote_db_path: Optional[str] = None,
        financial_db_path: Optional[str] = None,
    ) -> Any:
        """Return a cached BacktestQueryService wired lazily to runtime stores."""
        key = (
            _normalize_store_path(quote_db_path) if quote_db_path is not None else None,
            _normalize_store_path(financial_db_path) if financial_db_path is not None else None,
        )
        if (
            self._backtest_query_service is not None
            and self._backtest_query_service_key == key
        ):
            return self._backtest_query_service

        from research.backtest_query_service import BacktestQueryService

        service = BacktestQueryService(
            quote_store_factory=lambda: self.get_backtest_quote_store(quote_db_path),
            financial_store_factory=lambda: self.get_backtest_financial_store(financial_db_path),
        )
        self._backtest_query_service = service
        self._backtest_query_service_key = key
        return service

    async def close(self) -> None:
        """Symmetrically and idempotently shut down all registered runtime resources."""
        lock = _get_loop_lock(self)
        async with lock:
            has_live_resources = (
                self.initialized
                or bool(self._initialized_components)
                or self._task_manager_bot is not None
                or self._scheduler_monitor is not None
                or self._annual_profile_app is not None
                or self._telegram_bot is not None
                or self._backtest_quote_store is not None
                or self._backtest_financial_store is not None
                or self._backtest_query_service is not None
                or bool(self._services)
            )
            if not has_live_resources:
                return

            # 1. Task manager bot
            if self._task_manager_bot is not None:
                try:
                    await self._task_manager_bot.cleanup()
                except Exception as exc:
                    logger.warning("[Runtime] Failed to cleanup task manager bot: %s", exc)
                finally:
                    self._task_manager_bot = None

            # 2. Scheduler monitor background tasks
            if self._scheduler_monitor is not None:
                try:
                    close_fn = getattr(self._scheduler_monitor, "close", None)
                    if callable(close_fn):
                        result = close_fn()
                        if inspect.isawaitable(result):
                            await result
                except Exception as exc:
                    logger.warning("[Runtime] Failed to close scheduler monitor: %s", exc)
                finally:
                    self._scheduler_monitor = None

            # 3. Annual-profile background tasks MUST join before DB/LLM teardown
            if self._annual_profile_app is not None:
                try:
                    if "api.company_profile_routes" in sys.modules:
                        from api.company_profile_routes import close_annual_profile_tasks

                        await close_annual_profile_tasks(self._annual_profile_app)
                except Exception as exc:
                    logger.warning(
                        "[Runtime] Failed to close annual-profile tasks: %s", exc
                    )
                finally:
                    self._annual_profile_app = None

            # 4. DataManager (LLM client/coordinators, source_factory, DB async engines)
            dm = self._data_manager
            if dm is None and "data_manager" in sys.modules:
                dm = getattr(sys.modules["data_manager"], "data_manager", None)
            if dm is not None:
                try:
                    close_fn = getattr(dm, "close", None)
                    if callable(close_fn):
                        await close_fn()
                except Exception as exc:
                    logger.warning("[Runtime] Failed to close DataManager: %s", exc)

            # 5. TelegramBot connection (without eagerly importing telethon)
            if self._telegram_bot is not None:
                try:
                    disconnect_fn = getattr(self._telegram_bot, "disconnect", None)
                    if callable(disconnect_fn):
                        await disconnect_fn()
                except Exception as exc:
                    logger.warning("[Runtime] Failed to disconnect TelegramBot: %s", exc)
                finally:
                    self._telegram_bot = None

            if "utils.tgbot" in sys.modules:
                tgbot_mod = sys.modules["utils.tgbot"]
                tgbot_cls = getattr(tgbot_mod, "TelegramBot", None)
                instance = getattr(tgbot_cls, "_instance", None) if tgbot_cls else None
                if instance is not None:
                    try:
                        client = getattr(instance, "bot_thon", None)
                        if client is not None and hasattr(client, "disconnect"):
                            await client.disconnect()
                    except Exception as exc:
                        logger.warning(
                            "[Runtime] Failed to disconnect Telegram singleton: %s", exc
                        )
                    finally:
                        tgbot_cls._instance = None

            self._data_manager = None
            self._services.clear()
            self._backtest_quote_store = None
            self._backtest_quote_store_path = None
            self._backtest_financial_store = None
            self._backtest_financial_store_path = None
            self._backtest_query_service = None
            self._backtest_query_service_key = None
            self._initialized_components.clear()
            self.initialized = False
            self.mode = None
            self.capabilities = None


_APP_RUNTIME: Optional[AppRuntime] = None


def get_app_runtime() -> AppRuntime:
    """Return the process-wide AppRuntime singleton."""
    global _APP_RUNTIME
    if _APP_RUNTIME is None:
        _APP_RUNTIME = AppRuntime()
    return _APP_RUNTIME


def reset_app_runtime() -> None:
    """Reset the process-wide AppRuntime singleton (primarily for tests)."""
    global _APP_RUNTIME
    _APP_RUNTIME = None
