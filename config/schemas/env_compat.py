"""Canonical QUOTE_<DOMAIN>_<KEY> environment overrides and legacy alias compatibility.

Resolution precedence (highest to lowest):
    1. Canonical environment variable ``QUOTE_<DOMAIN>_<KEY>``
    2. Legacy alias from ``LEGACY_ENV_ALIASES`` (emits one structured WARNING per process)
    3. JSON configuration file value
    4. Schema default value

Secrets are injected strictly through environment/dotenv variables and are never
expected to be stored in plaintext tracked JSON files.
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from typing import Any, Callable, Dict, FrozenSet, List, Mapping, Optional, Tuple

logger = logging.getLogger("Config.Env")

CANONICAL_PREFIX = "QUOTE_"

# Complete mapping of pre-existing / legacy environment variables discovered across
# production modules to their canonical QUOTE_<DOMAIN>_<KEY> names.
LEGACY_ENV_ALIASES: Dict[str, str] = {
    # API (utils/security_utils.py)
    "API_HOST": "QUOTE_API_HOST",
    "API_PORT": "QUOTE_API_PORT",
    "API_WORKERS": "QUOTE_API_WORKERS",
    # Database (utils/security_utils.py)
    "DATABASE_PATH": "QUOTE_DATABASE_QUOTES_DB_PATH",
    # Telegram (utils/security_utils.py)
    "TELEGRAM_ENABLED": "QUOTE_TELEGRAM_ENABLED",
    "TELEGRAM_API_ID": "QUOTE_TELEGRAM_API_ID",
    "TELEGRAM_API_HASH": "QUOTE_TELEGRAM_API_HASH",
    "TELEGRAM_BOT_TOKEN": "QUOTE_TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID": "QUOTE_TELEGRAM_CHAT_IDS",
    "TELEGRAM_SESSION_NAME": "QUOTE_TELEGRAM_SESSION_NAME",
    # Data sources (utils/security_utils.py, data_sources/*)
    "TUSHARE_ENABLED": "QUOTE_DATA_TUSHARE_ENABLED",
    "TUSHARE_TOKEN": "QUOTE_DATA_TUSHARE_TOKEN",
    "PYPYTDX_DATA_CACHE_DIR": "QUOTE_DATA_PYTDXDATA_CACHE_DIR",
    # Futures / Special commodities (config/11_futures.json)
    "FRED_API_KEY": "QUOTE_FUTURES_FRED_API_KEY",
    "EIA_API_KEY": "QUOTE_FUTURES_EIA_API_KEY",
    # Research announcement asset tokens (config/10_research.json)
    "ANNOUNCEMENT_ASSET_REEPOOL_TOKEN": "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_REEPOOL_TOKEN",
    "ANNOUNCEMENT_ASSET_SCHEDULER_TOKEN": "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_SCHEDULER_TOKEN",
    "ANNOUNCEMENT_ASSET_TELEGRAM_REEPOOL_TOKEN": "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_TELEGRAM_REEPOOL_TOKEN",
    # PDF / OCR / Browser runtime variables
    "PADDLE_PDX_CACHE_HOME": "QUOTE_PDF_PADDLE_CACHE_HOME",
    "DISPLAY": "QUOTE_BROWSER_DISPLAY",
    "PYVIRTUALDISPLAY_DISPLAYFD": "QUOTE_BROWSER_VIRTUAL_DISPLAY_FD",
    # OS temp overrides referenced by data_sources/yfinance_source.py
    "TMPDIR": "QUOTE_SYSTEM_TMPDIR",
    "TMP": "QUOTE_SYSTEM_TMP",
    "TEMP": "QUOTE_SYSTEM_TEMP",
    # Pre-existing QUOTE_* names aliased to canonical domain paths
    "QUOTE_DEV_LOG_DIR": "QUOTE_LOGGING_DIRECTORY",
    "QUOTE_DCE_CHROME_PATH": "QUOTE_FUTURES_DCE_CHROME_PATH",
    "QUOTE_CNINFO_ACCESS_MODE": "QUOTE_RESEARCH_CNINFO_ACCESS_MODE",
    "QUOTE_ENABLE_DISCLOSURE_PIT_BATCH": "QUOTE_RESEARCH_ENABLE_DISCLOSURE_PIT_BATCH",
}

# Reverse lookup: canonical env var -> tuple of legacy alias names (in stable order)
CANONICAL_TO_LEGACY: Dict[str, Tuple[str, ...]] = {}
for _legacy_name, _canonical_name in LEGACY_ENV_ALIASES.items():
    CANONICAL_TO_LEGACY.setdefault(_canonical_name, ())
    CANONICAL_TO_LEGACY[_canonical_name] += (_legacy_name,)

# Canonical QUOTE_* variables already in active use without a legacy rename
CANONICAL_DIRECT_ENV_VARS: FrozenSet[str] = frozenset({
    "QUOTE_API_AUTH_ENFORCEMENT_MODE",
    "QUOTE_API_AUTH_TOKENS",
    "QUOTE_API_CORS_ORIGINS",
    "QUOTE_COMPANY_PROFILE_RESEARCH_ROOT",
    "QUOTE_COMPANY_PROFILE_TASK_POLICY",
    "QUOTE_COMPANY_PROFILE_TASK_TOKEN",
    "QUOTE_PDF_ENGINE_PROFILE",
    "QUOTE_PDF_GPU_CANARY_APPROVED",
    "QUOTE_PDF_GPU_CANARY_CORPUS_HASH",
    "QUOTE_PDF_GPU_CANARY_REPORT",
    "QUOTE_PDF_GPU_OCR_WORKER",
    "QUOTE_PDF_GPU_PROBE_TIMEOUT_SEC",
    "QUOTE_PDF_NATIVE_SINGLE_WORKER",
    "QUOTE_PDF_OCR_CACHE_DIR",
    "QUOTE_LLM_DEEPSEEK_API_KEY",
    "QUOTE_LLM_SCORPIO_DEEPSEEK_API_KEY",
    "QUOTE_LLM_SCORPIO_GEMINI_API_KEY",
    "QUOTE_LLM_SCORPIO_GPT_API_KEY",
    "QUOTE_LLM_SCORPIO_GROK_API_KEY",
    "QUOTE_LLM_ZAI_API_KEY",
})

# Environment variables carrying credentials/secrets (never persisted to tracked JSON)
SECRET_ENV_VARS: FrozenSet[str] = frozenset({
    "QUOTE_API_AUTH_TOKENS",
    "QUOTE_TELEGRAM_API_ID",
    "QUOTE_TELEGRAM_API_HASH",
    "QUOTE_TELEGRAM_BOT_TOKEN",
    "QUOTE_DATA_TUSHARE_TOKEN",
    "QUOTE_FUTURES_FRED_API_KEY",
    "QUOTE_FUTURES_EIA_API_KEY",
    "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_REEPOOL_TOKEN",
    "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_SCHEDULER_TOKEN",
    "QUOTE_RESEARCH_ANNOUNCEMENT_ASSET_TELEGRAM_REEPOOL_TOKEN",
    "QUOTE_COMPANY_PROFILE_TASK_TOKEN",
    "QUOTE_LLM_DEEPSEEK_API_KEY",
    "QUOTE_LLM_SCORPIO_DEEPSEEK_API_KEY",
    "QUOTE_LLM_SCORPIO_GEMINI_API_KEY",
    "QUOTE_LLM_SCORPIO_GPT_API_KEY",
    "QUOTE_LLM_SCORPIO_GROK_API_KEY",
    "QUOTE_LLM_ZAI_API_KEY",
})

_WARN_LOCK = threading.Lock()
_WARNED_LEGACY_VARS: set[str] = set()


def reset_deprecation_warnings() -> None:
    """Clear tracked one-time deprecation warnings (primarily for unit tests)."""
    with _WARN_LOCK:
        _WARNED_LEGACY_VARS.clear()


def _emit_legacy_deprecation_warning(legacy_name: str, canonical_name: str) -> None:
    """Emit a structured WARNING once per process for each legacy alias hit."""
    with _WARN_LOCK:
        if legacy_name in _WARNED_LEGACY_VARS:
            return
        _WARNED_LEGACY_VARS.add(legacy_name)
    logger.warning(
        "Deprecated environment variable '%s' is set; migrate to canonical '%s'.",
        legacy_name,
        canonical_name,
        extra={
            "event": "config.legacy_env_var",
            "legacy_env": legacy_name,
            "canonical_env": canonical_name,
        },
    )


def build_canonical_env_name(domain: str, key: str) -> str:
    """Format a canonical ``QUOTE_<DOMAIN>_<KEY>`` environment variable name."""
    norm_domain = str(domain).strip().upper().replace("-", "_").replace(".", "_")
    norm_key = str(key).strip().upper().replace("-", "_").replace(".", "_")
    return f"{CANONICAL_PREFIX}{norm_domain}_{norm_key}"


def resolve_env_value(
    canonical_name: str,
    *,
    env: Optional[Mapping[str, str]] = None,
    legacy_aliases: Optional[Tuple[str, ...]] = None,
    warn_on_legacy: bool = True,
) -> Tuple[Optional[str], Optional[str]]:
    """Resolve an env override returning ``(raw_value, matched_env_name)``.

    Canonical ``QUOTE_*`` variables strictly take precedence over legacy aliases.
    Empty/unset entries are skipped so fallback proceeds cleanly.
    """
    environ = env if env is not None else os.environ
    canonical_val = environ.get(canonical_name)
    if canonical_val is not None and str(canonical_val) != "":
        return str(canonical_val), canonical_name

    aliases = legacy_aliases if legacy_aliases is not None else CANONICAL_TO_LEGACY.get(canonical_name, ())
    for legacy_name in aliases:
        legacy_val = environ.get(legacy_name)
        if legacy_val is not None and str(legacy_val) != "":
            if warn_on_legacy:
                _emit_legacy_deprecation_warning(legacy_name, canonical_name)
            return str(legacy_val), legacy_name

    return None, None


def get_canonical_env(
    canonical_name: str,
    default: Optional[str] = None,
    *,
    env: Optional[Mapping[str, str]] = None,
) -> Optional[str]:
    """Convenience accessor returning the resolved string value or ``default``."""
    value, _ = resolve_env_value(canonical_name, env=env)
    return value if value is not None else default


def parse_env_bool(raw: str, env_name: str) -> bool:
    """Parse boolean env var strictly."""
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value for {env_name}: {raw!r}")


def parse_env_int(raw: str, env_name: str) -> int:
    """Parse integer env var strictly."""
    text = str(raw).strip()
    try:
        return int(text)
    except ValueError as exc:
        raise ValueError(f"Invalid integer value for {env_name}: {raw!r}") from exc


def parse_env_float(raw: str, env_name: str) -> float:
    """Parse float env var strictly."""
    text = str(raw).strip()
    try:
        return float(text)
    except ValueError as exc:
        raise ValueError(f"Invalid float value for {env_name}: {raw!r}") from exc


def parse_env_csv_list(raw: str, _env_name: str) -> List[str]:
    """Parse comma-separated list env var."""
    return [item.strip() for item in str(raw).split(",") if item.strip()]


@dataclass(frozen=True)
class EnvBinding:
    """Declarative mapping from a canonical env var onto a config dict path."""

    canonical_name: str
    section: str
    path: Tuple[str, ...]
    parser: Callable[[str, str], Any] = lambda raw, _name: str(raw)
    secret: bool = False


def _str_parser(raw: str, _name: str) -> str:
    return str(raw)


ENV_BINDINGS: Tuple[EnvBinding, ...] = (
    # System
    EnvBinding("QUOTE_SYSTEM_PID_FILE", "sys_config", ("pid_file",), _str_parser),
    EnvBinding("QUOTE_SYSTEM_LOCK_FILE", "sys_config", ("lock_file",), _str_parser),
    EnvBinding("QUOTE_SYSTEM_SINGLE_INSTANCE", "sys_config", ("single_instance",), parse_env_bool),
    # Logging
    EnvBinding("QUOTE_LOGGING_LEVEL", "logging_config", ("level",), _str_parser),
    EnvBinding("QUOTE_LOGGING_DIRECTORY", "logging_config", ("file_config", "directory"), _str_parser),
    # Telegram (secrets env-injected only)
    EnvBinding("QUOTE_TELEGRAM_ENABLED", "telegram_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_TELEGRAM_API_ID", "telegram_config", ("api_id",), _str_parser, secret=True),
    EnvBinding("QUOTE_TELEGRAM_API_HASH", "telegram_config", ("api_hash",), _str_parser, secret=True),
    EnvBinding("QUOTE_TELEGRAM_BOT_TOKEN", "telegram_config", ("bot_token",), _str_parser, secret=True),
    EnvBinding("QUOTE_TELEGRAM_CHAT_IDS", "telegram_config", ("chat_id",), parse_env_csv_list),
    EnvBinding("QUOTE_TELEGRAM_SESSION_NAME", "telegram_config", ("session_name",), _str_parser),
    # API
    EnvBinding("QUOTE_API_HOST", "api_config", ("host",), _str_parser),
    EnvBinding("QUOTE_API_PORT", "api_config", ("port",), parse_env_int),
    EnvBinding("QUOTE_API_WORKERS", "api_config", ("workers",), parse_env_int),
    EnvBinding("QUOTE_API_RELOAD", "api_config", ("reload",), parse_env_bool),
    EnvBinding("QUOTE_API_CORS_ORIGINS", "api_config", ("cors_origins",), parse_env_csv_list),
    EnvBinding("QUOTE_API_AUTH_ENFORCEMENT_MODE", "api_config", ("auth", "enforcement_mode"), _str_parser),
    # Cache
    EnvBinding("QUOTE_CACHE_ENABLED", "cache_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_CACHE_MAX_MEMORY_MB", "cache_config", ("max_memory_mb",), parse_env_int),
    EnvBinding("QUOTE_CACHE_DEFAULT_TTL_SECONDS", "cache_config", ("default_ttl_seconds",), parse_env_int),
    # Monitor
    EnvBinding("QUOTE_MONITOR_ENABLED", "monitor_config", ("enabled",), parse_env_bool),
    # Scheduler
    EnvBinding("QUOTE_SCHEDULER_ENABLED", "scheduler_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_SCHEDULER_TIMEZONE", "scheduler_config", ("timezone",), _str_parser),
    EnvBinding("QUOTE_SCHEDULER_MAX_INSTANCES", "scheduler_config", ("max_instances",), parse_env_int),
    # Database (all 7 SQLite production domains)
    EnvBinding("QUOTE_DATABASE_QUOTES_DB_PATH", "database_config", ("quotes_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_RESEARCH_DB_PATH", "database_config", ("research_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_FINANCIALS_DB_PATH", "database_config", ("financials_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_VALUATION_DB_PATH", "database_config", ("valuation_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_INTERESTS_DB_PATH", "database_config", ("interests_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_FUTURES_DB_PATH", "database_config", ("futures_db_path",), _str_parser),
    EnvBinding("QUOTE_DATABASE_FX_DB_PATH", "database_config", ("fx_db_path",), _str_parser),
    # Data & Sources
    EnvBinding("QUOTE_DATA_DIR", "data_config", ("data_dir",), _str_parser),
    EnvBinding("QUOTE_DATA_BATCH_SIZE", "data_config", ("batch_size",), parse_env_int),
    EnvBinding("QUOTE_DATA_TUSHARE_ENABLED", "data_sources_config", ("tushare", "enabled"), parse_env_bool),
    EnvBinding("QUOTE_DATA_TUSHARE_TOKEN", "data_sources_config", ("tushare", "token"), _str_parser, secret=True),
    EnvBinding("QUOTE_DATA_PYTDXDATA_CACHE_DIR", "data_sources_config", ("pytdxdata", "cache_dir"), _str_parser),
    # Research
    EnvBinding("QUOTE_RESEARCH_ENABLED", "research_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_RESEARCH_DB_PATH", "research_config", ("storage", "db_path"), _str_parser),
    # Futures / FX
    EnvBinding("QUOTE_FUTURES_ENABLED", "futures_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_FUTURES_DB_PATH", "futures_config", ("storage", "database"), _str_parser),
    EnvBinding("QUOTE_FX_ENABLED", "fx_config", ("enabled",), parse_env_bool),
    EnvBinding("QUOTE_FX_DB_PATH", "fx_config", ("storage", "database"), _str_parser),
    # LLM
    EnvBinding("QUOTE_LLM_ENABLED", "llm", ("enabled",), parse_env_bool),
)


def _set_nested_value(target: Dict[str, Any], path: Tuple[str, ...], value: Any) -> None:
    node = target
    for part in path[:-1]:
        existing = node.get(part)
        if not isinstance(existing, dict):
            existing = {}
            node[part] = existing
        node = existing
    node[path[-1]] = value


def apply_env_overrides(
    raw_sections: Dict[str, Any],
    *,
    env: Optional[Mapping[str, str]] = None,
    warn_on_legacy: bool = True,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Apply canonical and legacy env overrides onto a copy of ``raw_sections``.

    Returns ``(updated_sections, parse_errors)`` so callers can report exact
    structured validation errors without losing context.
    """
    updated: Dict[str, Any] = {
        k: (dict(v) if isinstance(v, dict) else v) for k, v in raw_sections.items()
    }
    errors: List[Dict[str, Any]] = []

    for binding in ENV_BINDINGS:
        raw_val, matched_name = resolve_env_value(
            binding.canonical_name,
            env=env,
            warn_on_legacy=warn_on_legacy,
        )
        if raw_val is None or matched_name is None:
            continue
        try:
            parsed = binding.parser(raw_val, matched_name)
        except ValueError as exc:
            errors.append({
                "loc": (binding.section, *binding.path),
                "msg": str(exc),
                "type": "env_parse_error",
                "env_var": matched_name,
            })
            continue
        section_dict = updated.get(binding.section)
        if not isinstance(section_dict, dict):
            section_dict = {}
            updated[binding.section] = section_dict
        _set_nested_value(section_dict, binding.path, parsed)
        # Keep database_config.db_path synchronized when QUOTE_DATABASE_QUOTES_DB_PATH
        # or legacy DATABASE_PATH overrides quotes_db_path.
        if binding.canonical_name == "QUOTE_DATABASE_QUOTES_DB_PATH":
            section_dict["db_path"] = parsed

    return updated, errors


__all__ = [
    "CANONICAL_DIRECT_ENV_VARS",
    "CANONICAL_PREFIX",
    "CANONICAL_TO_LEGACY",
    "ENV_BINDINGS",
    "EnvBinding",
    "LEGACY_ENV_ALIASES",
    "SECRET_ENV_VARS",
    "apply_env_overrides",
    "build_canonical_env_name",
    "get_canonical_env",
    "parse_env_bool",
    "parse_env_csv_list",
    "parse_env_float",
    "parse_env_int",
    "reset_deprecation_warnings",
    "resolve_env_value",
]
