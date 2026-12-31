"""Pure stdlib value objects and DTOs for the corporate actions domain.

Models the five-stage lifecycle:
``OBSERVATION -> RESOLUTION -> REVIEW -> CANONICAL_PROMOTION -> FACTOR_REBUILD -> FACTOR_READ``
without importing any database, HTTP, scheduler, or provider SDK packages.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from types import MappingProxyType
from typing import Any, Dict, Mapping, Optional, Tuple


class CorporateActionStage(str, Enum):
    """Explicit stages of the corporate-action and adjustment-factor flow."""

    OBSERVATION = "observation"
    RESOLUTION = "resolution"
    REVIEW = "review"
    CANONICAL_PROMOTION = "canonical_promotion"
    FACTOR_REBUILD = "factor_rebuild"
    FACTOR_READ = "factor_read"


@dataclass(frozen=True)
class StageTransitionRecord:
    """Immutable audit entry for a validated lifecycle state transition."""

    seq: int
    from_stage: CorporateActionStage
    to_stage: CorporateActionStage
    timestamp: str
    candidate_key: Optional[str] = None
    approved: Optional[bool] = None
    promoted: Optional[bool] = None
    reason: Optional[str] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "metadata",
            MappingProxyType(dict(self.metadata or {})),
        )

    def as_dict(self) -> Dict[str, Any]:
        """Serialize to a deterministic JSON-compatible dictionary."""
        return {
            "seq": self.seq,
            "from_stage": self.from_stage.value,
            "to_stage": self.to_stage.value,
            "timestamp": self.timestamp,
            "candidate_key": self.candidate_key,
            "approved": self.approved,
            "promoted": self.promoted,
            "reason": self.reason,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class CorporateActionCandidate:
    """Source-isolated corporate-action observation entering the workflow."""

    source_event_key: str
    instrument_id: str
    exchange: str
    source: str
    source_profile: str
    action_type: str = ""
    fiscal_period: Optional[str] = None
    announcement_date: Optional[date] = None
    record_date: Optional[date] = None
    ex_date: Optional[date] = None
    cash_dividend_per_share: Optional[float] = None
    bonus_shares_per_share: Optional[float] = None
    capitalization_shares_per_share: Optional[float] = None
    rights_shares_per_share: Optional[float] = None
    rights_price: Optional[float] = None
    quality_status: str = "observed"
    stage: CorporateActionStage = CorporateActionStage.OBSERVATION
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "metadata",
            MappingProxyType(dict(self.metadata or {})),
        )


@dataclass(frozen=True)
class ResolutionOutcome:
    """Result of rule or LLM resolution for one corporate-action candidate."""

    source_event_key: str
    instrument_id: str
    resolution_state: str
    effective_date: Optional[date] = None
    date_basis: Optional[str] = None
    evidence_source: Optional[str] = None
    evidence_key: Optional[str] = None
    factor_effect: str = "normal"
    resolution_policy: Optional[str] = None
    resolved_fields: Tuple[str, ...] = ()
    requires_review: bool = False
    stage: CorporateActionStage = CorporateActionStage.RESOLUTION
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "resolved_fields",
            tuple(str(item) for item in (self.resolved_fields or ())),
        )
        object.__setattr__(
            self,
            "metadata",
            MappingProxyType(dict(self.metadata or {})),
        )


@dataclass(frozen=True)
class ReviewDecision:
    """Human or automated policy review outcome authorizing or blocking promotion."""

    source_event_key: str
    instrument_id: str
    decision: str
    approved: bool
    approval_classification: Optional[str] = None
    resolution_policy: Optional[str] = None
    effective_date: Optional[date] = None
    reviewer: Optional[str] = None
    reason: Optional[str] = None
    asymmetric_override: bool = False
    stage: CorporateActionStage = CorporateActionStage.REVIEW
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "metadata",
            MappingProxyType(dict(self.metadata or {})),
        )


@dataclass(frozen=True)
class CanonicalPromotionRequest:
    """Request to promote a validated staging series to a canonical version."""

    staging_series_version: str
    target_series_version: str
    candidate_promotion_eligible: bool
    blocking_quality_gates: Mapping[str, bool] = field(default_factory=dict)
    instrument_count: int = 0
    row_count: int = 0
    promoted_by: Optional[str] = None
    reason: Optional[str] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "blocking_quality_gates",
            MappingProxyType(
                {str(k): bool(v) for k, v in (self.blocking_quality_gates or {}).items()}
            ),
        )
        object.__setattr__(
            self,
            "metadata",
            MappingProxyType(dict(self.metadata or {})),
        )


@dataclass(frozen=True)
class FactorCachePolicy:
    """Cache boundary configuration for factor read caching (ARCH-21 hook)."""

    ttl_seconds: float = 3600.0
    max_entries: Optional[int] = None

    def __post_init__(self) -> None:
        ttl = float(self.ttl_seconds)
        if ttl < 0:
            raise ValueError("ttl_seconds must be non-negative")
        object.__setattr__(self, "ttl_seconds", ttl)
        if self.max_entries is not None:
            limit = int(self.max_entries)
            if limit < 0:
                raise ValueError("max_entries must be non-negative or None")
            object.__setattr__(self, "max_entries", limit)


@dataclass(frozen=True)
class AdjustmentFactorBundle:
    """Factor read payload matching the legacy bundle contract."""

    factors: Tuple[Dict[str, Any], ...]
    requested_dataset: str
    actual_dataset: str
    series_version: Optional[str]
    fallback_used: bool
    availability_error: Optional[str]
    series_status: Optional[Mapping[str, Any]] = None
    instrument_status: Optional[Mapping[str, Any]] = None
    activation: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Return the dict shape expected by DataManager and API callers."""
        return {
            "factors": list(self.factors),
            "requested_dataset": self.requested_dataset,
            "actual_dataset": self.actual_dataset,
            "series_version": self.series_version,
            "fallback_used": self.fallback_used,
            "availability_error": self.availability_error,
            "series_status": self.series_status,
            "instrument_status": self.instrument_status,
            "activation": dict(self.activation),
        }


@dataclass(frozen=True)
class FactorGovernanceSnapshot:
    """Effective factor governance config merged with runtime activation."""

    read_dataset: str
    canonical_series_version: str
    allow_legacy_fallback: bool
    activation: Mapping[str, Any] = field(default_factory=dict)
    raw_governance: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CanonicalPredecessorReadiness:
    """Durable quote/composite cutoff evaluation prior to canonical merge."""

    eligible: bool
    reason: str
    required_through: Optional[str]
    required_exchanges: Tuple[str, ...] = ()
    missing_exchanges: Tuple[str, ...] = ()
    stale_exchanges: Tuple[str, ...] = ()
    successful_through_by_exchange: Mapping[str, Optional[str]] = field(
        default_factory=dict
    )
    successful_through: Optional[str] = None
    factor_diagnostics_by_exchange: Mapping[str, Mapping[str, Any]] = field(
        default_factory=dict
    )
    failure_reasons_by_exchange: Mapping[str, Tuple[str, ...]] = field(
        default_factory=dict
    )
    recovery: Mapping[str, Any] = field(default_factory=dict)
