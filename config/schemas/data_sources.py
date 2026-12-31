"""Pydantic v2 schemas for ``config/03_data.json`` and ``config/04_database.json``."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

PRODUCTION_DB_DOMAINS = (
    "quotes",
    "research",
    "financials",
    "valuation",
    "interests",
    "futures",
    "fx",
)


class _DomainModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class ChangeWatermarkSettings(_DomainModel):
    enabled: bool = True
    default_limit: int = Field(default=1000, ge=1)
    max_limit: int = Field(default=5000, ge=1)
    domains: Dict[str, bool] = Field(default_factory=dict)
    datasets: Dict[str, bool] = Field(default_factory=dict)


class AsyncPoolSettings(_DomainModel):
    pool_class: Optional[str] = None
    pool_size: int = Field(default=2, ge=1)
    max_overflow: int = Field(default=0, ge=0)
    pool_timeout_seconds: float = Field(default=30.0, gt=0.0)


class DatabaseBackupPerformanceSettings(_DomainModel):
    mode: str = "sqlite_online_backup"
    max_parallel_databases: int = Field(default=1, ge=1)
    chunk_pages: int = Field(default=1000, ge=1)
    chunk_sleep_seconds: float = Field(default=0.05, ge=0.0)
    busy_timeout_seconds: float = Field(default=30.0, gt=0.0)
    min_free_space_multiplier: float = Field(default=1.5, ge=1.0)
    require_backup_mount: bool = False
    expected_mount_paths: List[str] = Field(default_factory=list)
    max_database_seconds: float = Field(default=25200.0, gt=0.0)
    max_total_seconds: float = Field(default=36000.0, gt=0.0)
    progress_stall_seconds: float = Field(default=900.0, gt=0.0)
    progress_log_interval_seconds: float = Field(default=30.0, gt=0.0)
    validation_mode: str = "quick_check_small_open_large"
    quick_check_max_bytes: int = Field(default=2147483648, ge=0)
    validation_timeout_seconds: float = Field(default=900.0, gt=0.0)


class DatabaseBackupEntry(_DomainModel):
    name: str = Field(min_length=1)
    path: str = Field(min_length=1)
    enabled: bool = True
    filename_pattern: Optional[str] = None
    max_backup_files: int = Field(default=2, ge=1)


class DatabaseBackupSettings(_DomainModel):
    """Schema for ``database_backup_config`` in ``config/04_database.json``."""

    enabled: bool = True
    backup_directory: str = Field(default="data/PVE-Bak/QuoteBak", min_length=1)
    default_max_backup_files: int = Field(default=2, ge=1)
    default_filename_pattern: str = "{stem}_backup_{timestamp}.db"
    timestamp_format: str = "%Y%m%d_%H%M%S"
    include_globs: List[str] = Field(default_factory=list)
    exclude_globs: List[str] = Field(default_factory=list)
    skip_missing: bool = True
    continue_on_database_failure: bool = True
    notification_enabled: bool = True
    per_database_notification: bool = True
    performance: DatabaseBackupPerformanceSettings = Field(
        default_factory=DatabaseBackupPerformanceSettings
    )
    databases: List[DatabaseBackupEntry] = Field(default_factory=list)


class DatabaseSettings(_DomainModel):
    """Schema for ``database_config`` in ``config/04_database.json``.

    Explicitly covers all 7 production SQLite database domains:
    ``quotes``, ``research``, ``financials``, ``valuation``, ``interests``,
    ``futures``, and ``fx``.
    """

    db_path: str = Field(default="data/quotes.db", min_length=1)
    quotes_db_path: str = Field(default="data/quotes.db", min_length=1)
    research_db_path: str = Field(default="data/research.db", min_length=1)
    financials_db_path: str = Field(default="data/financials.db", min_length=1)
    valuation_db_path: str = Field(default="data/valuation.db", min_length=1)
    interests_db_path: str = Field(default="data/interests.db", min_length=1)
    futures_db_path: str = Field(default="data/futures.db", min_length=1)
    fx_db_path: str = Field(default="data/fx.db", min_length=1)
    financial_readiness_narrow_rows: bool = True
    backup_enabled: bool = False
    backup_interval_days: int = Field(default=7, ge=1)
    change_watermark: ChangeWatermarkSettings = Field(default_factory=ChangeWatermarkSettings)
    task_async_pool: AsyncPoolSettings = Field(default_factory=AsyncPoolSettings)
    api_async_pool: AsyncPoolSettings = Field(default_factory=AsyncPoolSettings)

    @model_validator(mode="before")
    @classmethod
    def _sync_quotes_alias(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        enriched = dict(data)
        if "quotes_db_path" not in enriched and "db_path" in enriched:
            enriched["quotes_db_path"] = enriched["db_path"]
        elif "db_path" not in enriched and "quotes_db_path" in enriched:
            enriched["db_path"] = enriched["quotes_db_path"]
        return enriched

    def get_path(self, domain: str) -> str:
        """Return configured SQLite path for one of the 7 production domains."""
        normalized = str(domain).strip().lower()
        mapping = self.all_domain_paths()
        if normalized not in mapping:
            raise KeyError(
                f"Unknown database domain {domain!r}; expected one of {PRODUCTION_DB_DOMAINS}"
            )
        return mapping[normalized]

    def all_domain_paths(self) -> Dict[str, str]:
        """Return a mapping of all 7 production SQLite domain names to paths."""
        return {
            "quotes": self.quotes_db_path,
            "research": self.research_db_path,
            "financials": self.financials_db_path,
            "valuation": self.valuation_db_path,
            "interests": self.interests_db_path,
            "futures": self.futures_db_path,
            "fx": self.fx_db_path,
        }


class ExchangeRulesSettings(_DomainModel):
    """Schema for ``exchange_rules`` in ``config/03_data.json``."""

    exchange_mapping: Dict[str, str] = Field(default_factory=dict)
    symbol_rules: Dict[str, Any] = Field(default_factory=dict)
    symbol_start_with: Dict[str, List[str]] = Field(default_factory=dict)
    default_exchanges: List[str] = Field(default_factory=lambda: ["SSE", "SZSE", "BSE"])
    a_share_exchanges: List[str] = Field(default_factory=lambda: ["SSE", "SZSE", "BSE"])
    cninfo_canonical_exchanges: List[str] = Field(default_factory=lambda: ["SSE", "SZSE", "BSE"])
    hkex_exchanges: List[str] = Field(default_factory=lambda: ["HKEX"])
    us_exchanges: List[str] = Field(default_factory=lambda: ["NASDAQ", "NYSE"])

    @model_validator(mode="before")
    @classmethod
    def _derive_exchange_lists(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        enriched = dict(data)
        mapping = enriched.get("exchange_mapping")
        if isinstance(mapping, Mapping) and mapping:
            a_share = [k for k, v in mapping.items() if v == "a_stock"]
            hkex = [k for k, v in mapping.items() if v == "hk_stock"]
            us = [k for k, v in mapping.items() if v == "us_stock"]
            if a_share:
                enriched.setdefault("a_share_exchanges", a_share)
                enriched.setdefault("default_exchanges", a_share)
                enriched.setdefault("cninfo_canonical_exchanges", a_share)
            if hkex:
                enriched.setdefault("hkex_exchanges", hkex)
            if us:
                enriched.setdefault("us_exchanges", us)
        return enriched


class DataSourceEntrySettings(_DomainModel):
    """Typed configuration for an individual data source provider."""

    enabled: bool = True
    exchanges_supported: List[str] = Field(default_factory=list)
    instrument_types_supported: List[str] = Field(default_factory=list)
    probe_symbols: List[str] = Field(default_factory=list)
    xdxr_probe_symbols: Dict[str, str] = Field(default_factory=dict)
    max_requests_per_minute: int = Field(default=30, ge=0)
    max_requests_per_hour: int = Field(default=500, ge=0)
    max_requests_per_day: int = Field(default=5000, ge=0)
    retry_times: int = Field(default=3, ge=0)
    retry_interval: float = Field(default=2.0, ge=0.0)
    timeout_sec: Optional[float] = Field(default=None, gt=0.0)
    daily_timeout_sec: Optional[float] = Field(default=None, gt=0.0)
    connection_timeout_sec: Optional[float] = Field(default=None, gt=0.0)
    connection_timeout: Optional[float] = Field(default=None, gt=0.0)
    login_timeout: Optional[float] = Field(default=None, gt=0.0)
    min_interval_seconds: Optional[float] = Field(default=None, ge=0.0)
    batch_size: Optional[int] = Field(default=None, ge=1)
    cache_dir: Optional[str] = None
    cache_ttl_sec: Optional[int] = Field(default=None, ge=0)
    token: str = ""


class DataSourcesStatusSettings(_DomainModel):
    """Market-level enable/disable switches under ``data_sources``."""

    model_config = ConfigDict(extra="allow", frozen=True)


class DataSourcesConfigSettings(_DomainModel):
    """Schema for ``data_sources_config`` in ``config/03_data.json``."""

    health_check_timeout_sec: float = Field(default=30.0, gt=0.0)
    providers: Dict[str, DataSourceEntrySettings] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _collect_providers(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        known = {"health_check_timeout_sec", "providers"}
        raw_providers = dict(data.get("providers") or {})
        extra_keys: Dict[str, Any] = {}
        for key, value in data.items():
            if key in known:
                continue
            if isinstance(value, Mapping):
                raw_providers[key] = dict(value)
            else:
                extra_keys[key] = value
        result: Dict[str, Any] = {
            "health_check_timeout_sec": data.get("health_check_timeout_sec", 30.0),
            "providers": raw_providers,
            **extra_keys,
        }
        return result

    def get_provider(self, source_name: str) -> Optional[DataSourceEntrySettings]:
        return self.providers.get(source_name)


class DataSettings(_DomainModel):
    """Schema for ``data_config`` in ``config/03_data.json``."""

    instrument_types: List[str] = Field(default_factory=lambda: ["stock", "index"])
    env: str = Field(default="development", min_length=1)
    data_dir: str = Field(default="data", min_length=1)
    batch_size: int = Field(default=50, ge=1)
    download_chunk_days: int = Field(default=0, ge=0)
    max_concurrent_downloads: int = Field(default=1, ge=1)
    retry_times: int = Field(default=3, ge=0)
    retry_interval_seconds: float = Field(default=5.0, ge=0.0)
    market_presets: Dict[str, List[str]] = Field(default_factory=dict)
    default_start_years: Dict[str, int] = Field(default_factory=dict)
    adjustment_factor_governance: Dict[str, Any] = Field(default_factory=dict)
    daily_update_catchup: Dict[str, Any] = Field(default_factory=dict)
    daily_update_unresolved_retry: Dict[str, Any] = Field(default_factory=dict)
    repair_universe_governance: Dict[str, Any] = Field(default_factory=dict)
    instrument_master_sync: Dict[str, Any] = Field(default_factory=dict)
    instrument_master_governance: Dict[str, Any] = Field(default_factory=dict)
    master_governance: Dict[str, Any] = Field(default_factory=dict)
    index_master_governance: Dict[str, Any] = Field(default_factory=dict)
    hkex_instrument_master_sync: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("default_start_years")
    @classmethod
    def _validate_start_years(cls, value: Dict[str, int]) -> Dict[str, int]:
        for exch, year in value.items():
            if year < 1900 or year > 2100:
                raise ValueError(f"Invalid start year for exchange {exch}: {year}")
        return value


class RoutingSettings(_DomainModel):
    """Schema for ``routing`` in ``config/03_data.json``."""

    daily: Dict[str, Dict[str, List[str]]] = Field(default_factory=dict)
    daily_behavior: Dict[str, Any] = Field(default_factory=dict)
    instrument_list: Dict[str, List[str]] = Field(default_factory=dict)
    calendar: Dict[str, List[str]] = Field(default_factory=dict)
    factor: Dict[str, Dict[str, Any]] = Field(default_factory=dict)


__all__ = [
    "AsyncPoolSettings",
    "ChangeWatermarkSettings",
    "DataSettings",
    "DataSourceEntrySettings",
    "DataSourcesConfigSettings",
    "DataSourcesStatusSettings",
    "DatabaseBackupEntry",
    "DatabaseBackupPerformanceSettings",
    "DatabaseBackupSettings",
    "DatabaseSettings",
    "ExchangeRulesSettings",
    "PRODUCTION_DB_DOMAINS",
    "RoutingSettings",
]
