"""Pydantic v2 schemas for the 5 policy/catalog JSONs plus benchmarks and corporate-action rules."""

from __future__ import annotations

from hashlib import sha256
import json
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class _PolicyModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


# 1. config/a_share_canonical_factor_source_overrides.json
class CanonicalFactorSourceOverrideEntry(_PolicyModel):
    instrument_id: str = Field(min_length=1)
    selected_source: str = Field(min_length=1)
    scope: str = Field(min_length=1)
    reason: str = Field(min_length=1)


class CanonicalFactorSourceOverridesPolicy(_PolicyModel):
    catalog_version: str = Field(min_length=1)
    reviewed_at: str = Field(min_length=1)
    instruments: Dict[str, CanonicalFactorSourceOverrideEntry] = Field(default_factory=dict)


# 2. config/a_share_code_lineage.json
class CodeLineageIssuerRegime(_PolicyModel):
    issuer_name: str = Field(min_length=1)
    start_date: str = Field(min_length=1)
    end_date: Optional[str] = None
    role: str = Field(min_length=1)


class CodeLineageTransition(_PolicyModel):
    effective_date: str = Field(min_length=1)
    event_type: str = Field(min_length=1)
    from_regime_start: str = Field(min_length=1)
    to_regime_start: str = Field(min_length=1)
    price_continuity: str = Field(min_length=1)
    adjustment_factor_policy: str = Field(min_length=1)


class CodeLineageReviewedDecision(_PolicyModel):
    trade_date: str = Field(min_length=1)
    selected_source: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    expected: Dict[str, float] = Field(default_factory=dict)


class CodeLineageEvidence(_PolicyModel):
    source: str = Field(min_length=1)
    observed_at: str = Field(min_length=1)
    finding: str = Field(min_length=1)


class AShareCodeLineageEntry(_PolicyModel):
    instrument_id: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    exchange: str = Field(min_length=1)
    security_code_history_start: str = Field(min_length=1)
    repair_history_end: str = Field(min_length=1)
    issuer_regimes: List[CodeLineageIssuerRegime] = Field(default_factory=list)
    transitions: List[CodeLineageTransition] = Field(default_factory=list)
    reviewed_decisions: List[CodeLineageReviewedDecision] = Field(default_factory=list)
    evidence: List[CodeLineageEvidence] = Field(default_factory=list)


class AShareCodeLineagePolicy(_PolicyModel):
    catalog_version: str = Field(min_length=1)
    reviewed_at: str = Field(min_length=1)
    instruments: Dict[str, AShareCodeLineageEntry] = Field(default_factory=dict)


# 3. config/backtest_data_resources.json
class BacktestDataProviderEntry(_PolicyModel):
    name: str = Field(min_length=1)
    existing: bool = True
    full_market: bool = False
    capabilities: List[str] = Field(default_factory=list)


class BacktestDataProbeEvidence(_PolicyModel):
    id: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    conclusion: str = Field(min_length=1)


class BacktestDataResourceEntry(_PolicyModel):
    dataset: str = Field(min_length=1)
    description: str = ""
    route_decision: str = Field(min_length=1)
    temporal_contract: str = Field(min_length=1)
    markets: List[str] = Field(default_factory=list)
    required_history_start: str = Field(min_length=1)
    frequency: str = Field(min_length=1)
    key_fields: List[str] = Field(default_factory=list)
    quality_threshold: str = ""
    providers: List[BacktestDataProviderEntry] = Field(default_factory=list)
    parent_job: str = ""
    target_universe_owner: str = ""
    transport: str = ""
    checkpoint: str = ""
    store: str = ""
    watermark_domain: str = ""
    read_api: str = ""
    forward_owner: str = ""
    historical_backfill_owner: str = ""
    probe_evidence: List[BacktestDataProbeEvidence] = Field(default_factory=list)
    rollout_enabled: bool = False
    limitations: List[str] = Field(default_factory=list)


class BacktestDataResourcesCatalog(_PolicyModel):
    schema_version: str = Field(min_length=1)
    catalog_version: str = Field(min_length=1)
    resources: List[BacktestDataResourceEntry] = Field(default_factory=list)


# 4. config/backtest_data_rollout.json
class BacktestDataRolloutStage(_PolicyModel):
    enabled: bool = False
    timeout_seconds: float = Field(default=60.0, gt=0.0)
    retry_count: int = Field(default=0, ge=0)
    continue_on_error: bool = True
    freshness_hours: float = Field(default=24.0, gt=0.0)
    max_rows: int = Field(default=5000, ge=1)


class BacktestDataRolloutPolicy(_PolicyModel):
    schema_version: str = Field(min_length=1)
    description: str = ""
    stages: Dict[str, BacktestDataRolloutStage] = Field(default_factory=dict)


# 5. config/listed_broker_dealer_scope.json
class BrokerDealerSourcePolicy(_PolicyModel):
    primary_identity_source: str = Field(min_length=1)
    candidate_universe_source: str = Field(min_length=1)
    gate_rule: str = Field(min_length=1)


class ListedBrokerDealerEntry(_PolicyModel):
    instrument_id: str = Field(min_length=1)
    listed_company_name: str = Field(min_length=1)
    licensed_broker_name: str = ""
    csrc_registry_name: str = ""
    scope_type: str = Field(min_length=1)
    scope_status: Literal["confirmed", "excluded", "pending"]
    evidence_source: str = Field(min_length=1)
    effective_date: str = Field(min_length=1)
    confidence: str = Field(min_length=1)
    excluded_reason: Optional[str] = None
    notes: Optional[str] = None


class ListedBrokerDealerScopePolicy(_PolicyModel):
    schema_version: str = Field(min_length=1)
    data_as_of: str = Field(min_length=1)
    source_policy: BrokerDealerSourcePolicy
    entries: List[ListedBrokerDealerEntry] = Field(default_factory=list)


# 6. config/market_benchmarks.json (new declarative benchmark registry)
class MarketBenchmarkEntry(_PolicyModel):
    instrument_id: str = Field(min_length=1)
    label: str = Field(min_length=1)
    name: str = Field(min_length=1)
    exchange: str = Field(min_length=1)
    market: str = Field(min_length=1)
    baostock_constituent_query: Optional[str] = None
    csindex_constituent_enabled: bool = False
    history_start: Optional[str] = None
    minimum_members: Optional[int] = Field(default=None, ge=1)
    maximum_members: Optional[int] = Field(default=None, ge=1)


class MarketBenchmarksPolicy(_PolicyModel):
    schema_version: str = Field(default="market_benchmarks.v1", min_length=1)
    description: str = ""
    default_risk_benchmark: str = Field(default="000300.SH", min_length=1)
    default_a_share_market_indices: List[str] = Field(default_factory=list)
    benchmarks: Dict[str, MarketBenchmarkEntry] = Field(default_factory=dict)

    def baostock_constituent_queries(self) -> Dict[str, str]:
        """Return ``instrument_id -> baostock_query_fn`` for constituent history."""
        return {
            entry.instrument_id: entry.baostock_constituent_query
            for entry in self.benchmarks.values()
            if entry.baostock_constituent_query
        }

    def supported_constituent_indexes(self) -> Dict[str, Dict[str, Any]]:
        """Return guardrail metadata for constituent-history-enabled indexes."""
        return {
            entry.instrument_id: {
                "label": entry.label,
                "history_start": entry.history_start,
                "minimum_members": entry.minimum_members,
                "maximum_members": entry.maximum_members,
            }
            for entry in self.benchmarks.values()
            if entry.baostock_constituent_query
            and entry.history_start
            and entry.minimum_members is not None
            and entry.maximum_members is not None
        }

    def csindex_constituent_indexes(self) -> Dict[str, Dict[str, Any]]:
        """Return guardrail metadata for CSIndex official constituent-enabled indexes."""
        return {
            entry.instrument_id: {
                "label": entry.label,
                "name": entry.name,
                "exchange": entry.exchange,
                "history_start": entry.history_start,
                "minimum_members": entry.minimum_members,
                "maximum_members": entry.maximum_members,
            }
            for entry in self.benchmarks.values()
            if entry.csindex_constituent_enabled
        }


# 7. config/corporate_action_rules.json (frozen CNInfo non-XDXR decisions)
class CorporateActionDecisionRule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    announcement_key: str = Field(min_length=1)
    source_announcement_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    expected_title: str = Field(min_length=1)
    decision: str = Field(min_length=1)
    decision_basis: str = Field(min_length=1)
    reviewer: str = Field(min_length=1)
    approved_at: str = Field(min_length=1)


class CorporateActionRulesPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: str = Field(default="corporate_action_rules.v1", min_length=1)
    policy_version: str = Field(min_length=1)
    reviewer: str = Field(min_length=1)
    expected_decision_count: int = Field(ge=1)
    expected_manifest_hash: str = Field(min_length=64, max_length=64)
    frozen_decisions: List[CorporateActionDecisionRule] = Field(default_factory=list)

    def manifest_hash(self) -> str:
        """Compute deterministic SHA-256 matching ``cninfo_non_xdxr_announcements.decision_manifest_hash``."""
        payload = json.dumps(
            [item.model_dump() for item in self.frozen_decisions],
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(payload.encode("utf-8")).hexdigest()

    @model_validator(mode="after")
    def _validate_manifest_integrity(self) -> "CorporateActionRulesPolicy":
        if len(self.frozen_decisions) != self.expected_decision_count:
            raise ValueError(
                f"Corporate action decision count mismatch: expected "
                f"{self.expected_decision_count}, got {len(self.frozen_decisions)}"
            )
        identities = {
            (item.announcement_key.strip(), item.instrument_id.strip())
            for item in self.frozen_decisions
        }
        if len(identities) != self.expected_decision_count:
            raise ValueError("Duplicate corporate action decision identity detected")
        computed = self.manifest_hash()
        if computed != self.expected_manifest_hash:
            raise ValueError(
                f"Corporate action manifest hash drifted: expected "
                f"{self.expected_manifest_hash}, got {computed}"
            )
        return self


class PoliciesBundle(BaseModel):
    """Typed container aggregating all 5 policy/catalog JSONs plus 2 new declarative tables."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    canonical_factor_source_overrides: Optional[CanonicalFactorSourceOverridesPolicy] = None
    a_share_code_lineage: Optional[AShareCodeLineagePolicy] = None
    backtest_data_resources: Optional[BacktestDataResourcesCatalog] = None
    backtest_data_rollout: Optional[BacktestDataRolloutPolicy] = None
    listed_broker_dealer_scope: Optional[ListedBrokerDealerScopePolicy] = None
    market_benchmarks: Optional[MarketBenchmarksPolicy] = None
    corporate_action_rules: Optional[CorporateActionRulesPolicy] = None


POLICY_FILE_SPECS: Dict[str, tuple[str, type[BaseModel]]] = {
    "a_share_canonical_factor_source_overrides.json": (
        "canonical_factor_source_overrides",
        CanonicalFactorSourceOverridesPolicy,
    ),
    "a_share_code_lineage.json": (
        "a_share_code_lineage",
        AShareCodeLineagePolicy,
    ),
    "backtest_data_resources.json": (
        "backtest_data_resources",
        BacktestDataResourcesCatalog,
    ),
    "backtest_data_rollout.json": (
        "backtest_data_rollout",
        BacktestDataRolloutPolicy,
    ),
    "listed_broker_dealer_scope.json": (
        "listed_broker_dealer_scope",
        ListedBrokerDealerScopePolicy,
    ),
    "market_benchmarks.json": (
        "market_benchmarks",
        MarketBenchmarksPolicy,
    ),
    "corporate_action_rules.json": (
        "corporate_action_rules",
        CorporateActionRulesPolicy,
    ),
}


__all__ = [
    "AShareCodeLineageEntry",
    "AShareCodeLineagePolicy",
    "BacktestDataProbeEvidence",
    "BacktestDataProviderEntry",
    "BacktestDataResourceEntry",
    "BacktestDataResourcesCatalog",
    "BacktestDataRolloutPolicy",
    "BacktestDataRolloutStage",
    "BrokerDealerSourcePolicy",
    "CanonicalFactorSourceOverrideEntry",
    "CanonicalFactorSourceOverridesPolicy",
    "CodeLineageEvidence",
    "CodeLineageIssuerRegime",
    "CodeLineageReviewedDecision",
    "CodeLineageTransition",
    "CorporateActionDecisionRule",
    "CorporateActionRulesPolicy",
    "ListedBrokerDealerEntry",
    "ListedBrokerDealerScopePolicy",
    "MarketBenchmarkEntry",
    "MarketBenchmarksPolicy",
    "POLICY_FILE_SPECS",
    "PoliciesBundle",
]
