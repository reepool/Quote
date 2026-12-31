"""Core domain dataclasses and adapter protocols for special commodity market data."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Protocol, Sequence

from .common import _coerce_bool, _hash_payload


@dataclass(frozen=True)
class CommodityInstrument:
    commodity_id: str
    symbol: str
    name: str
    category: str
    commodity_type: str
    default_currency: str
    default_unit: str
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CommodityInstrument":
        return cls(
            commodity_id=str(payload.get("commodity_id") or ""),
            symbol=str(payload.get("symbol") or ""),
            name=str(payload.get("name") or ""),
            category=str(payload.get("category") or "commodity"),
            commodity_type=str(payload.get("commodity_type") or "benchmark"),
            default_currency=str(payload.get("default_currency") or payload.get("currency") or ""),
            default_unit=str(payload.get("default_unit") or payload.get("unit") or ""),
            active=_coerce_bool(payload.get("active"), True),
            metadata=dict(payload.get("metadata") or {}),
        )

@dataclass(frozen=True)
class CommoditySeries:
    series_id: str
    commodity_id: str
    venue: str
    source_profile: str
    source_symbol: str
    frequency: str
    quote_type: str
    currency: str
    unit: str
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CommoditySeries":
        return cls(
            series_id=str(payload.get("series_id") or ""),
            commodity_id=str(payload.get("commodity_id") or ""),
            venue=str(payload.get("venue") or "").upper(),
            source_profile=str(payload.get("source_profile") or ""),
            source_symbol=str(payload.get("source_symbol") or ""),
            frequency=str(payload.get("frequency") or "daily"),
            quote_type=str(payload.get("quote_type") or "price"),
            currency=str(payload.get("currency") or ""),
            unit=str(payload.get("unit") or ""),
            active=_coerce_bool(payload.get("active"), True),
            metadata=dict(payload.get("metadata") or {}),
        )

@dataclass(frozen=True)
class CommodityObservation:
    series_id: str
    observation_date: str
    value: float
    currency: str
    unit: str
    raw_value: float
    raw_currency: str
    raw_unit: str
    source_profile: str
    source_url: str
    quality_flag: str
    source_symbol: str
    parser_version: str
    raw_payload_hash: str
    metadata: Dict[str, Any] = field(default_factory=dict)

@dataclass(frozen=True)
class CommodityPolicyEvent:
    event_id: str
    commodity_id: str
    policy_type: str
    effective_start: str
    effective_end: Optional[str]
    currency: str
    unit: str
    value_low: Optional[float]
    value_high: Optional[float]
    value_mid: Optional[float]
    source_profile: str
    source_url: str
    quality_flag: str
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CommodityPolicyEvent":
        event_id = str(payload.get("event_id") or "")
        if not event_id:
            event_id = _hash_payload(
                {
                    "commodity_id": payload.get("commodity_id"),
                    "policy_type": payload.get("policy_type"),
                    "effective_start": payload.get("effective_start"),
                    "source_profile": payload.get("source_profile"),
                }
            )[:24]
        return cls(
            event_id=event_id,
            commodity_id=str(payload.get("commodity_id") or ""),
            policy_type=str(payload.get("policy_type") or "policy_price"),
            effective_start=str(payload.get("effective_start") or ""),
            effective_end=str(payload.get("effective_end") or "") or None,
            currency=str(payload.get("currency") or ""),
            unit=str(payload.get("unit") or ""),
            value_low=float(payload["value_low"]) if payload.get("value_low") is not None else None,
            value_high=float(payload["value_high"]) if payload.get("value_high") is not None else None,
            value_mid=float(payload["value_mid"]) if payload.get("value_mid") is not None else None,
            source_profile=str(payload.get("source_profile") or "manual_policy_event"),
            source_url=str(payload.get("source_url") or ""),
            quality_flag=str(payload.get("quality_flag") or "manual_verified"),
            metadata=dict(payload.get("metadata") or {}),
        )

@dataclass(frozen=True)
class CommodityProviderResult:
    observations: List[CommodityObservation] = field(default_factory=list)
    warnings: List[Dict[str, Any]] = field(default_factory=list)
    blockers: List[Dict[str, Any]] = field(default_factory=list)
    notes: List[Dict[str, Any]] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)

@dataclass
class CommodityMasterGovernanceResult:
    records: List[Dict[str, Any]] = field(default_factory=list)
    warnings: List[Dict[str, Any]] = field(default_factory=list)
    blockers: List[Dict[str, Any]] = field(default_factory=list)
    notes: List[Dict[str, Any]] = field(default_factory=list)
    prefetched_result: Optional[CommodityProviderResult] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

@dataclass
class CommodityDateGovernanceResult:
    calendar_rows: List[Dict[str, Any]] = field(default_factory=list)
    warnings: List[Dict[str, Any]] = field(default_factory=list)
    blockers: List[Dict[str, Any]] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)

class CommodityPriceProvider(Protocol):
    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        ...

class CommodityGovernanceAdapter(Protocol):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        ...

class CommodityDocumentDiscoveryAdapter(Protocol):
    """Source adapter contract for official catalog and document discovery."""

    def discover(
        self,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        checkpoint: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        ...

class CommoditySeriesCandidateAdapter(Protocol):
    def discover_candidates(self) -> Sequence[Mapping[str, Any]]:
        ...

    def govern_dates(
        self,
        series: Sequence[CommoditySeries],
        observations: Sequence[CommodityObservation],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityDateGovernanceResult:
        ...
