"""Futures domain dataclasses and provider protocol definitions."""

from __future__ import annotations

from dataclasses import (
    asdict,
    dataclass,
    field,
)
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Protocol,
)

from research.futures.constants import (
    FUTURES_CONTINUOUS_CONSTRUCTION_VERSION,
    FUTURES_DIAGNOSTICS_VERSION,
    FUTURES_SYNC_VERSION,
    FUTURES_TRADING_DAY_GOVERNANCE_VERSION,
)
from research.futures.policies import _normalize_scope_values


@dataclass(frozen=True)
class FuturesInstrument:
    instrument_id: str
    symbol: str
    name: str
    exchange: str
    category: str
    currency: str
    unit: str
    priority: str = "P0"
    active: bool = True
    source_profiles: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesSeries:
    series_id: str
    instrument_id: str
    symbol: str
    series_type: str
    source_profile: str
    source: str
    source_mode: str = "direct"
    source_interface: str = ""
    construction_method: str = "source_native"
    currency: str = "CNY"
    unit: str = ""
    priority: str = "P0"
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesDownloadScope:
    scope_id: str
    name: str = ""
    exchanges: List[str] = field(default_factory=list)
    categories: List[str] = field(default_factory=list)
    instrument_ids: List[str] = field(default_factory=list)
    series_ids: List[str] = field(default_factory=list)
    series_types: List[str] = field(default_factory=list)
    enabled: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "FuturesDownloadScope":
        return cls(
            scope_id=str(payload.get("scope_id") or "").strip(),
            name=str(payload.get("name") or payload.get("description") or ""),
            exchanges=_normalize_scope_values(payload.get("exchanges"), upper=True),
            categories=_normalize_scope_values(payload.get("categories")),
            instrument_ids=_normalize_scope_values(payload.get("instrument_ids"), upper=True),
            series_ids=_normalize_scope_values(payload.get("series_ids"), upper=True),
            series_types=_normalize_scope_values(payload.get("series_types")),
            enabled=bool(payload.get("enabled", True)),
            metadata=dict(payload.get("metadata") or {}),
        )

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class FuturesUniverseSelection:
    requested: Dict[str, Any]
    resolved_scope: Dict[str, Any]
    exchanges: List[str]
    categories: List[str]
    instrument_ids: List[str]
    series_ids: List[str]
    series_types: List[str]
    blockers: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def status(self) -> str:
        return "blocked" if self.blockers else "success"

    def as_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "requested": self.requested,
            "resolved_scope": self.resolved_scope,
            "exchanges": self.exchanges,
            "categories": self.categories,
            "instrument_ids": self.instrument_ids,
            "series_ids": self.series_ids,
            "series_types": self.series_types,
            "blockers": self.blockers,
            "warnings": self.warnings,
        }


@dataclass(frozen=True)
class FuturesBar:
    series_id: str
    trade_date: str
    open: Optional[float]
    high: Optional[float]
    low: Optional[float]
    close: Optional[float]
    settlement: Optional[float] = None
    volume: Optional[float] = None
    open_interest: Optional[float] = None
    amount: Optional[float] = None
    currency: str = "CNY"
    unit: str = ""
    source: str = "manual"
    source_mode: str = "manual_import"
    source_profile: str = "manual_import"
    source_interface: str = ""
    parser_version: str = FUTURES_SYNC_VERSION
    quality_flag: str = "ok"
    raw_payload_hash: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesCategory:
    category: str
    name: str
    parent_category: str = ""
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesContract:
    contract_id: str
    instrument_id: str
    exchange: str
    exchange_contract_code: str
    contract_month: str = ""
    listed_date: Optional[str] = None
    last_trade_date: Optional[str] = None
    delivery_month: str = ""
    contract_multiplier: Optional[float] = None
    tick_size: Optional[float] = None
    currency: str = "CNY"
    unit: str = ""
    active: bool = True
    source: str = "manual"
    quality_flag: str = "partial"
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesMasterDiscoveryCandidate:
    discovery_id: str
    exchange: str
    variety_symbol: str
    candidate_instrument_id: str = ""
    candidate_series_id: str = ""
    candidate_name: str = ""
    candidate_category: str = ""
    candidate_currency: str = "CNY"
    candidate_unit: str = ""
    contract_multiplier: Optional[float] = None
    tick_size: Optional[float] = None
    first_seen_trade_date: Optional[str] = None
    last_seen_trade_date: Optional[str] = None
    observed_contracts: List[str] = field(default_factory=list)
    evidence: Dict[str, Any] = field(default_factory=dict)
    confidence_score: float = 0.0
    quality_flag: str = "discovered_unverified"
    review_status: str = "pending"
    reviewer: str = ""
    review_notes: str = ""
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesProductSpec:
    """Exchange-normalized futures root-product specification evidence."""

    exchange: str
    symbol: str
    name: str = ""
    category: str = ""
    currency: str = "CNY"
    unit: str = ""
    contract_multiplier: Optional[float] = None
    tick_size: Optional[float] = None
    source_profile: str = ""
    source_interface: str = ""
    source_url: str = ""
    quality_flag: str = "official_product_spec_partial"
    evidence: Dict[str, Any] = field(default_factory=dict)
    field_sources: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesContractBar:
    contract_id: str
    instrument_id: str
    trade_date: str
    open: Optional[float]
    high: Optional[float]
    low: Optional[float]
    close: Optional[float]
    settlement: Optional[float] = None
    volume: Optional[float] = None
    open_interest: Optional[float] = None
    amount: Optional[float] = None
    currency: str = "CNY"
    unit: str = ""
    source: str = "manual"
    source_mode: str = "manual_import"
    source_profile: str = "manual_import"
    source_interface: str = ""
    parser_version: str = FUTURES_SYNC_VERSION
    quality_flag: str = "ok"
    raw_payload_hash: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesTradingCalendarDay:
    exchange: str
    trade_date: str
    is_trading_day: bool
    timezone: str = "Asia/Shanghai"
    session_type: str = "day_and_night"
    source_profile: str = "estimated_calendar"
    quality_flag: str = "estimated"
    parser_version: str = FUTURES_TRADING_DAY_GOVERNANCE_VERSION
    evidence_url: str = ""
    notice_id: str = ""
    manual_override_id: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesInstrumentSession:
    instrument_id: str
    exchange: str
    timezone: str = "Asia/Shanghai"
    has_night_session: bool = True
    session_rules: Dict[str, Any] = field(default_factory=dict)
    source_profile: str = "configured"
    quality_flag: str = "estimated"
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesCalendarNotice:
    notice_id: str
    exchange: str
    source_profile: str
    notice_type: str
    title: str = ""
    url: str = ""
    published_at: Optional[str] = None
    fetched_at: Optional[str] = None
    raw_content_hash: str = ""
    raw_payload: Dict[str, Any] = field(default_factory=dict)
    parser_version: str = FUTURES_TRADING_DAY_GOVERNANCE_VERSION
    parse_status: str = "raw"
    confidence: float = 0.0
    derived_changes: List[Dict[str, Any]] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesManualCalendarReview:
    review_id: str
    status: str
    decision: str
    reviewer: str
    reason: str
    evidence_ref: str
    scope_type: str
    scope_id: str = ""
    exchange: str = ""
    instrument_id: str = ""
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    trade_dates: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesInstrumentCalendarOverride:
    override_id: str
    instrument_id: str
    exchange: str
    start_date: str
    end_date: str
    is_trading_day: Optional[bool] = None
    session_type: str = ""
    source_profile: str = "manual"
    quality_flag: str = "manual_verified"
    evidence_ref: str = ""
    manual_review_id: str = ""
    reason: str = ""
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesTargetDateExpansion:
    expansion_id: str
    purpose: str
    exchange: str
    start_date: str
    end_date: str
    target_dates: List[str]
    skipped_dates: List[str] = field(default_factory=list)
    quality_summary: Dict[str, Any] = field(default_factory=dict)
    blockers: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    manual_override_refs: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesCalendarSourceProfile:
    source_profile: str
    source: str
    exchanges: List[str]
    role: str
    priority: int
    enabled: bool = True
    parser_version: str = FUTURES_TRADING_DAY_GOVERNANCE_VERSION
    endpoint_templates: Dict[str, str] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FuturesContinuousMapping:
    series_id: str
    trade_date: str
    contract_id: str
    exchange_contract_code: str
    instrument_id: str
    construction_method: str
    construction_version: str = FUTURES_CONTINUOUS_CONSTRUCTION_VERSION
    selection_open_interest: Optional[float] = None
    selection_volume: Optional[float] = None
    source_profile: str = "exchange_official"
    quality_flag: str = "ok"
    metadata: Dict[str, Any] = field(default_factory=dict)


class FuturesMarketDataProvider(Protocol):
    """Provider contract for futures daily bars.

    Concrete providers may use first-hand exchange endpoints or free
    aggregators. Storage and scheduler code should depend on this narrow
    contract rather than third-party API details.
    """

    source_name: str
    parser_version: str

    async def fetch_daily_bars(
        self,
        series: FuturesSeries,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
    ) -> List[FuturesBar]:
        ...


@dataclass(frozen=True)
class FuturesSourceManifest:
    manifest_id: str
    source_profile: str
    source: str
    source_mode: str
    source_interface: str
    role: str
    priority: int = 100
    enabled: bool = True
    coverage_target_years: int = 10
    history_policy: str = "longest_available_min_10y"
    rate_limit: Dict[str, Any] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)
    notes: str = ""


@dataclass(frozen=True)
class FuturesCycleDiagnostic:
    series_id: str
    as_of_date: str
    lookback_years: int
    latest_price: Optional[float]
    mean_price: Optional[float]
    median_price: Optional[float]
    percentile: Optional[float]
    mean_deviation_pct: Optional[float]
    rolling_volatility: Optional[float]
    window_high: Optional[float]
    window_low: Optional[float]
    drawdown_from_high: Optional[float]
    distance_from_low: Optional[float]
    cycle_state: str
    history_coverage_ratio: float
    observation_count: int
    min_required_observations: int
    calc_method: str = "futures_cycle_diagnostics"
    calc_version: str = FUTURES_DIAGNOSTICS_VERSION
    input_hash: str = ""
    warnings: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class FuturesSpreadDefinition:
    spread_id: str
    name: str
    formula_version: str
    legs: List[Dict[str, Any]]
    unit: str = ""
    currency: str = "CNY"
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    active: bool = True
    notes: str = ""


@dataclass(frozen=True)
class FuturesExposureMapping:
    mapping_id: str
    scope_type: str
    scope_id: str
    product_name: str
    revenue_series_id: Optional[str] = None
    cost_series_ids: List[str] = field(default_factory=list)
    spread_ids: List[str] = field(default_factory=list)
    direction: str = "mixed"
    transmission_strength: str = "medium"
    lag_days: int = 0
    confidence: str = "medium"
    source: str = "mapping_config"
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    notes: str = ""
