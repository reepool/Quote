"""Typed Pydantic v2 configuration schemas and fail-fast loader for Quote.

This package imports only the standard library and ``pydantic`` so importing it
never triggers heavy third-party imports or SQLite side effects.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .api import (
    ApiRateLimitSettings,
    ApiSettings,
    ProtectedPathSettings,
    ResourceProtectionSettings,
)
from .data_sources import (
    AsyncPoolSettings,
    ChangeWatermarkSettings,
    DataSettings,
    DataSourceEntrySettings,
    DataSourcesConfigSettings,
    DataSourcesStatusSettings,
    DatabaseBackupEntry,
    DatabaseBackupPerformanceSettings,
    DatabaseBackupSettings,
    DatabaseSettings,
    ExchangeRulesSettings,
    PRODUCTION_DB_DOMAINS,
    RoutingSettings,
)
from .env_compat import (
    CANONICAL_DIRECT_ENV_VARS,
    CANONICAL_PREFIX,
    CANONICAL_TO_LEGACY,
    ENV_BINDINGS,
    LEGACY_ENV_ALIASES,
    SECRET_ENV_VARS,
    apply_env_overrides,
    build_canonical_env_name,
    get_canonical_env,
    reset_deprecation_warnings,
    resolve_env_value,
)
from .policies import (
    AShareCodeLineageEntry,
    AShareCodeLineagePolicy,
    BacktestDataProbeEvidence,
    BacktestDataProviderEntry,
    BacktestDataResourceEntry,
    BacktestDataResourcesCatalog,
    BacktestDataRolloutPolicy,
    BacktestDataRolloutStage,
    BrokerDealerSourcePolicy,
    CanonicalFactorSourceOverrideEntry,
    CanonicalFactorSourceOverridesPolicy,
    CorporateActionDecisionRule,
    CorporateActionRulesPolicy,
    ListedBrokerDealerEntry,
    ListedBrokerDealerScopePolicy,
    MarketBenchmarkEntry,
    MarketBenchmarksPolicy,
    POLICY_FILE_SPECS,
    PoliciesBundle,
)
from .research import (
    FuturesMarketSettings,
    FuturesStorageSettings,
    FxMarketSettings,
    FxStorageSettings,
    LlmOrchestrationSettings,
    LlmProfileSettings,
    LlmProviderResourceSettings,
    LlmRouteSettings,
    LlmSettings,
    ResearchBudgetSettings,
    ResearchSettings,
    ResearchStorageSettings,
)
from .scheduler import (
    JobConfig,
    JobLifecycleState,
    JobTriggerConfig,
    RetiredJobNotice,
    SchedulerSettings,
    WorkerIsolationSettings,
)
from .system import (
    CacheSettings,
    ConsoleLoggingSettings,
    FileLoggingSettings,
    LogRotationSettings,
    LoggingModuleSettings,
    LoggingSettings,
    MonitorAlertThresholds,
    MonitorSettings,
    PerformanceMonitoringSettings,
    ReportSettings,
    ReportTemplateConfig,
    ReportTemplateSection,
    ServiceRestartSettings,
    SystemSettings,
    TelegramIntervalsSettings,
    TelegramOpsSettings,
    TelegramSettings,
)

SKIP_CONFIG_FILENAMES = frozenset({
    "config-template.json",
    "config.merged.json",
})


class ConfigValidationError(ValueError):
    """Structured fail-fast configuration validation error with exact field paths."""

    def __init__(self, message: str, errors: Optional[List[Dict[str, Any]]] = None):
        self.errors: List[Dict[str, Any]] = list(errors or [])
        super().__init__(message)


def _format_loc(loc: Tuple[Any, ...] | List[Any]) -> str:
    return ".".join(str(part) for part in loc) if loc else "<root>"


def _format_validation_errors(errors: List[Dict[str, Any]]) -> str:
    lines = ["Configuration validation failed:"]
    for err in errors:
        path = _format_loc(err.get("loc", ()))
        msg = err.get("msg", "invalid value")
        env_var = err.get("env_var")
        suffix = f" (env: {env_var})" if env_var else ""
        lines.append(f"  - {path}: {msg}{suffix}")
    return "\n".join(lines)


class AppSettings(BaseModel):
    """Immutable root typed configuration covering all 14 main + 5 policy + 2 declarative JSONs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    system: SystemSettings = Field(default_factory=SystemSettings)
    logging: LoggingSettings = Field(default_factory=LoggingSettings)
    telegram: TelegramSettings = Field(default_factory=TelegramSettings)
    data: DataSettings = Field(default_factory=DataSettings)
    data_sources_status: DataSourcesStatusSettings = Field(
        default_factory=DataSourcesStatusSettings
    )
    data_sources: DataSourcesConfigSettings = Field(default_factory=DataSourcesConfigSettings)
    routing: RoutingSettings = Field(default_factory=RoutingSettings)
    exchange_rules: ExchangeRulesSettings = Field(default_factory=ExchangeRulesSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    database_backup: DatabaseBackupSettings = Field(default_factory=DatabaseBackupSettings)
    scheduler: SchedulerSettings = Field(default_factory=SchedulerSettings)
    monitor: MonitorSettings = Field(default_factory=MonitorSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
    cache: CacheSettings = Field(default_factory=CacheSettings)
    report: ReportSettings = Field(default_factory=ReportSettings)
    research: ResearchSettings = Field(default_factory=ResearchSettings)
    futures: FuturesMarketSettings = Field(default_factory=FuturesMarketSettings)
    fx: FxMarketSettings = Field(default_factory=FxMarketSettings)
    llm: LlmSettings = Field(default_factory=LlmSettings)
    policies: PoliciesBundle = Field(default_factory=PoliciesBundle)


def _sync_database_domain_paths(sections: Dict[str, Any]) -> Dict[str, Any]:
    """Ensure ``database_config`` exposes all 7 production SQLite paths from authoritative owners."""
    db_cfg = dict(sections.get("database_config") or {})
    explicit_keys = set(db_cfg.keys())

    # 1. Seed from database_backup_config.databases entries when not explicitly set
    backup_cfg = sections.get("database_backup_config")
    if isinstance(backup_cfg, Mapping):
        for entry in backup_cfg.get("databases") or ():
            if not isinstance(entry, Mapping):
                continue
            name = str(entry.get("name") or "").strip().lower()
            path = entry.get("path")
            if name in PRODUCTION_DB_DOMAINS and path:
                field_name = f"{name}_db_path"
                if field_name not in explicit_keys:
                    db_cfg[field_name] = path

    # 2. Seed from domain storage configs (research/futures/fx) when not explicitly set
    research_storage = (sections.get("research_config") or {}).get("storage")
    if isinstance(research_storage, Mapping):
        for src_key, dst_key in (
            ("quotes_db_path", "quotes_db_path"),
            ("db_path", "research_db_path"),
            ("financials_db_path", "financials_db_path"),
            ("valuation_db_path", "valuation_db_path"),
            ("interests_db_path", "interests_db_path"),
        ):
            if dst_key not in explicit_keys and research_storage.get(src_key):
                db_cfg[dst_key] = research_storage[src_key]

    futures_storage = (sections.get("futures_config") or {}).get("storage")
    if isinstance(futures_storage, Mapping) and "futures_db_path" not in explicit_keys:
        if futures_storage.get("database"):
            db_cfg["futures_db_path"] = futures_storage["database"]

    fx_storage = (sections.get("fx_config") or {}).get("storage")
    if isinstance(fx_storage, Mapping) and "fx_db_path" not in explicit_keys:
        if fx_storage.get("database"):
            db_cfg["fx_db_path"] = fx_storage["database"]

    # Keep quotes_db_path and db_path aligned when only one was supplied
    if "quotes_db_path" in db_cfg and "db_path" not in explicit_keys:
        db_cfg["db_path"] = db_cfg["quotes_db_path"]
    elif "db_path" in db_cfg and "quotes_db_path" not in db_cfg:
        db_cfg["quotes_db_path"] = db_cfg["db_path"]

    sections["database_config"] = db_cfg
    return sections


def _prefix_errors(prefix: str, exc: ValidationError) -> List[Dict[str, Any]]:
    formatted: List[Dict[str, Any]] = []
    for err in exc.errors():
        loc = (prefix, *err.get("loc", ()))
        formatted.append({
            "loc": loc,
            "msg": err.get("msg", "validation error"),
            "type": err.get("type", "value_error"),
        })
    return formatted


def build_app_settings(
    merged_sections: Mapping[str, Any],
    *,
    policy_payloads: Optional[Mapping[str, Any]] = None,
    env: Optional[Mapping[str, str]] = None,
    warn_on_legacy: bool = True,
    apply_env: bool = True,
) -> AppSettings:
    """Validate merged section dicts, policy payloads, and env overrides into ``AppSettings``."""
    raw: Dict[str, Any] = {k: v for k, v in merged_sections.items()}
    errors: List[Dict[str, Any]] = []

    if apply_env:
        raw, env_errors = apply_env_overrides(raw, env=env, warn_on_legacy=warn_on_legacy)
        errors.extend(env_errors)

    raw = _sync_database_domain_paths(raw)

    section_specs: Tuple[Tuple[str, str, type[BaseModel]], ...] = (
        ("system", "sys_config", SystemSettings),
        ("logging", "logging_config", LoggingSettings),
        ("telegram", "telegram_config", TelegramSettings),
        ("data", "data_config", DataSettings),
        ("data_sources_status", "data_sources", DataSourcesStatusSettings),
        ("data_sources", "data_sources_config", DataSourcesConfigSettings),
        ("routing", "routing", RoutingSettings),
        ("exchange_rules", "exchange_rules", ExchangeRulesSettings),
        ("database", "database_config", DatabaseSettings),
        ("database_backup", "database_backup_config", DatabaseBackupSettings),
        ("scheduler", "scheduler_config", SchedulerSettings),
        ("monitor", "monitor_config", MonitorSettings),
        ("api", "api_config", ApiSettings),
        ("cache", "cache_config", CacheSettings),
        ("report", "report_config", ReportSettings),
        ("research", "research_config", ResearchSettings),
        ("futures", "futures_config", FuturesMarketSettings),
        ("fx", "fx_config", FxMarketSettings),
        ("llm", "llm", LlmSettings),
    )

    validated_kwargs: Dict[str, Any] = {}
    for attr_name, json_key, model_cls in section_specs:
        payload = raw.get(json_key)
        if payload is None:
            validated_kwargs[attr_name] = model_cls()
            continue
        if not isinstance(payload, Mapping):
            errors.append({
                "loc": (json_key,),
                "msg": f"Expected object/dict for '{json_key}', got {type(payload).__name__}",
                "type": "dict_type",
            })
            continue
        try:
            validated_kwargs[attr_name] = model_cls.model_validate(payload)
        except ValidationError as exc:
            errors.extend(_prefix_errors(json_key, exc))

    policy_kwargs: Dict[str, Any] = {}
    for filename, (bundle_attr, model_cls) in POLICY_FILE_SPECS.items():
        payload = (policy_payloads or {}).get(filename)
        if payload is None:
            continue
        try:
            policy_kwargs[bundle_attr] = model_cls.model_validate(payload)
        except ValidationError as exc:
            errors.extend(_prefix_errors(f"policies.{filename}", exc))
    validated_kwargs["policies"] = PoliciesBundle(**policy_kwargs)

    if errors:
        raise ConfigValidationError(_format_validation_errors(errors), errors=errors)

    return AppSettings(**validated_kwargs)


def load_config_directory_payloads(
    config_dir: str | Path = "config",
) -> Tuple[Dict[str, Any], Dict[str, Any], List[Path]]:
    """Read raw main JSON sections and policy JSON payloads from ``config_dir``."""
    cfg_path = Path(config_dir)
    if not cfg_path.is_dir():
        raise ConfigValidationError(
            f"Configuration path is not a directory: {cfg_path}",
            errors=[{"loc": ("<config_dir>",), "msg": f"Not a directory: {cfg_path}", "type": "missing"}],
        )

    json_files = sorted(cfg_path.glob("*.json"))
    if not json_files:
        raise ConfigValidationError(
            f"No configuration files (.json) found in: {cfg_path}",
            errors=[{"loc": ("<config_dir>",), "msg": "No .json files found", "type": "missing"}],
        )

    merged_sections: Dict[str, Any] = {}
    policy_payloads: Dict[str, Any] = {}
    llm_owner: Optional[Path] = None
    parse_errors: List[Dict[str, Any]] = []

    for config_file in json_files:
        if config_file.name in SKIP_CONFIG_FILENAMES:
            continue
        try:
            data = json.loads(config_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            parse_errors.append({
                "loc": (config_file.name,),
                "msg": f"Invalid JSON: {exc}",
                "type": "json_invalid",
            })
            continue

        if config_file.name in POLICY_FILE_SPECS:
            policy_payloads[config_file.name] = data
            continue

        if not isinstance(data, dict):
            parse_errors.append({
                "loc": (config_file.name,),
                "msg": f"Expected top-level JSON object, got {type(data).__name__}",
                "type": "dict_type",
            })
            continue

        if "llm" in data:
            if llm_owner is not None:
                parse_errors.append({
                    "loc": (config_file.name, "llm"),
                    "msg": (
                        "Top-level llm configuration has multiple owners: "
                        f"{llm_owner.name}, {config_file.name}"
                    ),
                    "type": "duplicate_owner",
                })
                continue
            llm_owner = config_file

        merged_sections.update(data)

    if parse_errors:
        raise ConfigValidationError(_format_validation_errors(parse_errors), errors=parse_errors)

    return merged_sections, policy_payloads, json_files


def load_app_settings(
    config_dir: str | Path = "config",
    *,
    env: Optional[Mapping[str, str]] = None,
    strict: bool = True,
    warn_on_legacy: bool = True,
) -> AppSettings:
    """Load and validate all configuration JSON files and env overrides into ``AppSettings``."""
    merged_sections, policy_payloads, _ = load_config_directory_payloads(config_dir)
    if strict:
        return build_app_settings(
            merged_sections,
            policy_payloads=policy_payloads,
            env=env,
            warn_on_legacy=warn_on_legacy,
        )
    try:
        return build_app_settings(
            merged_sections,
            policy_payloads=policy_payloads,
            env=env,
            warn_on_legacy=warn_on_legacy,
        )
    except ConfigValidationError:
        return AppSettings()


def validate_config_directory(
    config_dir: str | Path = "config",
    *,
    env: Optional[Mapping[str, str]] = None,
    strict: bool = True,
    warn_on_legacy: bool = True,
) -> AppSettings:
    """Validate an entire configuration directory fail-fast and return ``AppSettings``."""
    return load_app_settings(
        config_dir=config_dir,
        env=env,
        strict=strict,
        warn_on_legacy=warn_on_legacy,
    )


__all__ = [
    "AppSettings",
    "AShareCodeLineageEntry",
    "AShareCodeLineagePolicy",
    "ApiRateLimitSettings",
    "ApiSettings",
    "AsyncPoolSettings",
    "BacktestDataProbeEvidence",
    "BacktestDataProviderEntry",
    "BacktestDataResourceEntry",
    "BacktestDataResourcesCatalog",
    "BacktestDataRolloutPolicy",
    "BacktestDataRolloutStage",
    "BrokerDealerSourcePolicy",
    "CANONICAL_DIRECT_ENV_VARS",
    "CANONICAL_PREFIX",
    "CANONICAL_TO_LEGACY",
    "CacheSettings",
    "CanonicalFactorSourceOverrideEntry",
    "CanonicalFactorSourceOverridesPolicy",
    "ChangeWatermarkSettings",
    "ConfigValidationError",
    "ConsoleLoggingSettings",
    "CorporateActionDecisionRule",
    "CorporateActionRulesPolicy",
    "DataSettings",
    "DataSourceEntrySettings",
    "DataSourcesConfigSettings",
    "DataSourcesStatusSettings",
    "DatabaseBackupEntry",
    "DatabaseBackupPerformanceSettings",
    "DatabaseBackupSettings",
    "DatabaseSettings",
    "ENV_BINDINGS",
    "ExchangeRulesSettings",
    "FileLoggingSettings",
    "FuturesMarketSettings",
    "FuturesStorageSettings",
    "FxMarketSettings",
    "FxStorageSettings",
    "JobConfig",
    "JobLifecycleState",
    "JobTriggerConfig",
    "LEGACY_ENV_ALIASES",
    "ListedBrokerDealerEntry",
    "ListedBrokerDealerScopePolicy",
    "LlmOrchestrationSettings",
    "LlmProfileSettings",
    "LlmProviderResourceSettings",
    "LlmRouteSettings",
    "LlmSettings",
    "LogRotationSettings",
    "LoggingModuleSettings",
    "LoggingSettings",
    "MarketBenchmarkEntry",
    "MarketBenchmarksPolicy",
    "MonitorAlertThresholds",
    "MonitorSettings",
    "POLICY_FILE_SPECS",
    "PRODUCTION_DB_DOMAINS",
    "PerformanceMonitoringSettings",
    "PoliciesBundle",
    "ProtectedPathSettings",
    "ReportSettings",
    "ReportTemplateConfig",
    "ReportTemplateSection",
    "ResearchBudgetSettings",
    "ResearchSettings",
    "ResearchStorageSettings",
    "ResourceProtectionSettings",
    "RetiredJobNotice",
    "RoutingSettings",
    "SECRET_ENV_VARS",
    "SchedulerSettings",
    "ServiceRestartSettings",
    "SystemSettings",
    "TelegramIntervalsSettings",
    "TelegramOpsSettings",
    "TelegramSettings",
    "WorkerIsolationSettings",
    "apply_env_overrides",
    "build_app_settings",
    "build_canonical_env_name",
    "get_canonical_env",
    "load_app_settings",
    "load_config_directory_payloads",
    "reset_deprecation_warnings",
    "resolve_env_value",
    "validate_config_directory",
]
