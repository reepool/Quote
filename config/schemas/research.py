"""Pydantic v2 schemas for research, futures, FX, and LLM configurations."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from .data_sources import DatabaseSettings

_DB_DEFAULTS = DatabaseSettings()


class _DomainModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class ResearchStorageSettings(_DomainModel):
    db_path: str = Field(default=_DB_DEFAULTS.research_db_path, min_length=1)
    shadow_mode: bool = True
    attach_quotes_db: bool = True
    quotes_db_path: str = Field(default=_DB_DEFAULTS.quotes_db_path, min_length=1)
    quotes_db_alias: str = Field(default="quotes", min_length=1)
    financials_db_path: str = Field(default=_DB_DEFAULTS.financials_db_path, min_length=1)
    valuation_db_path: str = Field(default=_DB_DEFAULTS.valuation_db_path, min_length=1)
    interests_db_path: str = Field(default=_DB_DEFAULTS.interests_db_path, min_length=1)
    filings_archive_root: str = Field(default="data/filings/financial_statements", min_length=1)


class ResearchBudgetSettings(_DomainModel):
    default_mode: str = "availability_first"
    allow_paid_proxy: bool = True
    max_paid_candidates_per_domain: int = Field(default=1, ge=0)


class ResearchSettings(_DomainModel):
    """Schema for ``config/10_research.json`` (``research_config``)."""

    enabled: bool = False
    markets: List[str] = Field(default_factory=list)
    modules: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    storage: ResearchStorageSettings = Field(default_factory=ResearchStorageSettings)
    budget: ResearchBudgetSettings = Field(default_factory=ResearchBudgetSettings)
    sources: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    routing: Dict[str, Dict[str, Any]] = Field(default_factory=dict)


class FuturesStorageSettings(_DomainModel):
    database: str = Field(default=_DB_DEFAULTS.futures_db_path, min_length=1)


class FuturesMarketSettings(_DomainModel):
    """Schema for ``config/11_futures.json`` (``futures_config``)."""

    enabled: bool = False
    storage: FuturesStorageSettings = Field(default_factory=FuturesStorageSettings)
    change_watermark: Dict[str, Any] = Field(default_factory=dict)
    universe: Dict[str, Any] = Field(default_factory=dict)
    download_scopes: List[Dict[str, Any]] = Field(default_factory=list)
    sources: Dict[str, Any] = Field(default_factory=dict)
    coverage: Dict[str, Any] = Field(default_factory=dict)
    master_data: Dict[str, Any] = Field(default_factory=dict)
    master_data_discovery: Dict[str, Any] = Field(default_factory=dict)
    trading_day_governance: Dict[str, Any] = Field(default_factory=dict)
    market_data_sync: Dict[str, Any] = Field(default_factory=dict)
    diagnostics: Dict[str, Any] = Field(default_factory=dict)
    special_commodity_market_data: Dict[str, Any] = Field(default_factory=dict)
    registry: Dict[str, Any] = Field(default_factory=dict)


class FxStorageSettings(_DomainModel):
    database: str = Field(default=_DB_DEFAULTS.fx_db_path, min_length=1)


class FxMarketSettings(_DomainModel):
    """Schema for ``config/12_fx.json`` (``fx_config``)."""

    enabled: bool = False
    storage: FxStorageSettings = Field(default_factory=FxStorageSettings)
    change_watermark: Dict[str, Any] = Field(default_factory=dict)
    universe: Dict[str, Any] = Field(default_factory=dict)
    download_scopes: List[Dict[str, Any]] = Field(default_factory=list)
    currencies: List[Dict[str, Any]] = Field(default_factory=list)
    instruments: List[Dict[str, Any]] = Field(default_factory=list)
    series: List[Dict[str, Any]] = Field(default_factory=list)
    sources: Dict[str, Any] = Field(default_factory=dict)
    derivations: List[Dict[str, Any]] = Field(default_factory=list)
    calendar: Dict[str, Any] = Field(default_factory=dict)
    quality: Dict[str, Any] = Field(default_factory=dict)


class LlmOrchestrationSettings(_DomainModel):
    enabled: bool = True
    default_queue_size: int = Field(default=500, ge=1)
    progress_interval_seconds: float = Field(default=30.0, gt=0.0)
    resource_limits: Dict[str, int] = Field(default_factory=dict)


class LlmProviderResourceSettings(_DomainModel):
    provider: str = Field(min_length=1)
    quota_bucket: Optional[str] = None
    hard_max_concurrency: int = Field(default=1, ge=1)
    default_bulk_concurrency: int = Field(default=1, ge=1)
    reserved_concurrency: int = Field(default=0, ge=0)
    http_max_connections: int = Field(default=10, ge=1)
    http_max_keepalive_connections: int = Field(default=5, ge=0)
    requests_per_minute: int = Field(default=60, ge=1)
    adaptive_concurrency_enabled: bool = True
    rate_limit_cooldown_seconds: float = Field(default=30.0, ge=0.0)
    transient_cooldown_seconds: float = Field(default=5.0, ge=0.0)
    workload_weights: Dict[str, float] = Field(default_factory=dict)


class LlmRouteSettings(_DomainModel):
    pool: str = Field(min_length=1)
    required_structured_output_modes: List[str] = Field(default_factory=list)
    revision: Optional[str] = None


class LlmProfileSettings(_DomainModel):
    provider: str = Field(min_length=1)
    provider_resource: Optional[str] = None
    source_label: Optional[str] = None
    default_workload: Optional[str] = None
    enabled: bool = True
    base_url: str = Field(min_length=1)
    endpoint: Optional[str] = None
    api_key_env: str = Field(min_length=1)
    model: str = Field(min_length=1)
    timeout_seconds: float = Field(default=60.0, gt=0.0)
    queue_timeout_seconds: Optional[float] = Field(default=None, ge=0.0)
    attempt_timeout_seconds: Optional[float] = Field(default=None, gt=0.0)
    max_retries: int = Field(default=2, ge=0)
    max_schema_repair_attempts: int = Field(default=0, ge=0)
    max_concurrency: int = Field(default=1, ge=1)
    requests_per_minute: int = Field(default=0, ge=0)
    temperature: Optional[float] = Field(default=None, ge=0.0, le=2.0)


class LlmSettings(_DomainModel):
    """Schema for ``config/13_llm.json`` (``llm``)."""

    enabled: bool = False
    provider_resources: Dict[str, LlmProviderResourceSettings] = Field(default_factory=dict)
    orchestration: LlmOrchestrationSettings = Field(default_factory=LlmOrchestrationSettings)
    pools: Dict[str, Any] = Field(default_factory=dict)
    routes: Dict[str, LlmRouteSettings] = Field(default_factory=dict)
    profiles: Dict[str, LlmProfileSettings] = Field(default_factory=dict)


__all__ = [
    "FuturesMarketSettings",
    "FuturesStorageSettings",
    "FxMarketSettings",
    "FxStorageSettings",
    "LlmOrchestrationSettings",
    "LlmProfileSettings",
    "LlmProviderResourceSettings",
    "LlmRouteSettings",
    "LlmSettings",
    "ResearchBudgetSettings",
    "ResearchSettings",
    "ResearchStorageSettings",
]
