"""Specialized governance adapters (NBS, foreign futures) and adapter registry."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.date_utils import get_shanghai_time

from research.temporal_data_availability import (
    AvailabilityEvidence,
    ReleaseException,
    ReleaseExceptionKind,
    ReleaseLifecycleStatus,
    ReleasePlan,
    evaluate_release,
)

from .common import _parse_date, resolve_facade_override
from .governance_common import (
    AssociationPublicPriceGovernanceAdapter,
    CompilerPublicPriceGovernanceAdapter,
    EiaCommodityGovernanceAdapter,
    FredCommodityGovernanceAdapter,
    OfficialPublicIndicatorGovernanceAdapter,
    PublicWebCommodityGovernanceAdapter,
    SourceObservedDateGovernanceAdapter,
    WorldBankCommodityGovernanceAdapter,
    _blocked_master_governance_record,
    _is_governed_empty_provider_window,
    _master_governance_record,
    _reused_master_governance_record,
)
from .governance_source_chain import ConfiguredSourceChainGovernanceAdapter
from .models import (
    CommodityDateGovernanceResult,
    CommodityGovernanceAdapter,
    CommodityMasterGovernanceResult,
    CommodityObservation,
    CommodityPriceProvider,
    CommodityProviderResult,
    CommoditySeries,
)
from .providers_akshare_spot import (
    AkshareCommoditySpotProvider,
    ShanghaiShippingExchangeCbcfiProvider,
)
from .providers_bspi import CctdaBspiPortPriceProvider, CqcoalBspiPortPriceProvider
from .providers_cctda_inventory import CctdaTtciPortInventoryProvider
from .providers_foreign_futures import AkshareForeignFuturesProvider
from .providers_global import (
    ConfiguredSourceChainProvider,
    EiaCommodityProvider,
    FredCommodityProvider,
    WorldBankCommodityProvider,
)
from .providers_nbs_industrial import NbsMonthlyIndustrialOutputProvider
from .providers_nbs_materials import NbsProductionMaterialsProvider


class NbsProductionMaterialsGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    """Govern NBS product identity and ten-day observation periods from source rows."""

    def __init__(self, source_cfg: Mapping[str, Any]):
        super().__init__(source_cfg)
        self._provider_result: Optional[CommodityProviderResult] = None

    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        result = provider.fetch(series, start_date=start_date, end_date=end_date)
        self._provider_result = result
        records: List[Dict[str, Any]] = []
        blockers = list(result.blockers)
        observations_by_series = {
            item.series_id: [
                row for row in result.observations if row.series_id == item.series_id
            ]
            for item in series
        }
        for item in series:
            required = ["source_product_names", "source_units", "source_specification"]
            missing = [key for key in required if not item.metadata.get(key)]
            source_rows = observations_by_series.get(item.series_id, [])
            prior = (prior_master_records or {}).get(item.series_id)
            if (
                not missing
                and not source_rows
                and prior
                and prior.get("governance_status") == "success"
                and prior.get("source_profile") == item.source_profile
            ):
                records.append(_reused_master_governance_record(prior))
                continue
            if (
                not missing
                and not source_rows
                and _is_governed_empty_provider_window(result)
            ):
                records.append(
                    _master_governance_record(
                        item,
                        quality_flag="configured_master_pending_source_evidence",
                        source_name=str(
                            item.metadata.get("source_product_names", [item.source_symbol])[0]
                        ),
                        source_frequency=item.frequency,
                        source_currency=item.currency,
                        source_unit=item.unit,
                        lifecycle_start=str(
                            item.metadata.get("source_available_from") or ""
                        ),
                        lifecycle_end=None,
                        evidence_url=str(
                            self.source_cfg.get("listing_url") or ""
                        ),
                        evidence_payload={
                            "release_window": "not_due_or_governed_exception",
                            "source_specification": item.metadata.get(
                                "source_specification"
                            ),
                        },
                        metadata={
                            "source_observation_evidence_pending": True,
                        },
                    )
                )
                continue
            if missing or not source_rows:
                reason = "nbs_master_mapping_incomplete" if missing else "nbs_master_evidence_unavailable"
                blocker = {
                    "reason": reason,
                    "series_id": item.series_id,
                    "missing_fields": missing,
                }
                blockers.append(blocker)
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason=reason,
                        metadata=blocker,
                    )
                )
                continue
            first = min(source_rows, key=lambda row: row.observation_date)
            last = max(source_rows, key=lambda row: row.observation_date)
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="official_master_verified",
                    source_name=str(first.metadata.get("source_product_name") or item.source_symbol),
                    source_frequency=item.frequency,
                    source_currency=item.currency,
                    source_unit=item.unit,
                    lifecycle_start=str(item.metadata.get("source_available_from") or first.observation_date),
                    lifecycle_end=None,
                    evidence_url=first.source_url,
                    evidence_payload={
                        "source_product_name": first.metadata.get("source_product_name"),
                        "source_unit": first.metadata.get("source_unit"),
                        "source_specification": item.metadata.get("source_specification"),
                        "price_semantics": first.metadata.get("price_semantics"),
                    },
                    metadata={
                        "observation_period_semantics": "ten_day_period_end",
                        "publication_date_semantics": "source_article_publication_date",
                        "latest_evidence_date": last.observation_date,
                    },
                )
            )
        return CommodityMasterGovernanceResult(
            records=records,
            blockers=blockers,
            prefetched_result=result,
        )

    def govern_dates(
        self,
        series: Sequence[CommoditySeries],
        observations: Sequence[CommodityObservation],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityDateGovernanceResult:
        provider_result = self._provider_result
        diagnostics = (
            dict(provider_result.metadata.get("date_gap_fill") or {})
            if provider_result is not None
            else {}
        )
        plan_rows = diagnostics.get("release_plans")
        if not isinstance(plan_rows, list):
            return super().govern_dates(
                series,
                observations,
                start_date=start_date,
                end_date=end_date,
            )

        observations_by_key = {
            (item.series_id, item.observation_date): item
            for item in observations
        }
        source_failure_dates = {
            str(item)
            for item in diagnostics.get("source_failure_samples", [])
            if item
        }
        if provider_result is not None:
            source_failure_dates.update(
                str(item.get("observation_date"))
                for item in provider_result.warnings
                if item.get("observation_date")
                and item.get("reason")
                in {
                    "nbs_article_access_blocked",
                    "nbs_article_parse_failed",
                    "nbs_exact_article_search_access_blocked",
                    "nbs_exact_article_search_failed",
                }
            )
        evaluated_at = resolve_facade_override("get_shanghai_time", get_shanghai_time)()
        rows: List[Dict[str, Any]] = []
        for item in series:
            for raw_plan in plan_rows:
                if not isinstance(raw_plan, Mapping):
                    continue
                observation_date = str(raw_plan.get("observation_date") or "")
                if not observation_date:
                    continue
                expected_release_at = datetime.fromisoformat(
                    str(raw_plan["expected_release_at"])
                )
                grace_deadline_at = datetime.fromisoformat(
                    str(raw_plan["grace_deadline_at"])
                )
                plan = ReleasePlan(
                    observation_start=date.fromisoformat(
                        str(raw_plan["period_start"])
                    ),
                    observation_end=date.fromisoformat(str(raw_plan["period_end"])),
                    expected_release_at=expected_release_at,
                    grace_deadline_at=grace_deadline_at,
                )
                exception = None
                if raw_plan.get("exception_kind"):
                    exception = ReleaseException(
                        kind=ReleaseExceptionKind(str(raw_plan["exception_kind"])),
                        reason=str(raw_plan.get("exception_reason") or ""),
                        evidence_url=str(raw_plan.get("evidence_url") or ""),
                        replacement_release_at=(
                            expected_release_at
                            if raw_plan.get("exception_kind")
                            == ReleaseExceptionKind.RESCHEDULED.value
                            else None
                        ),
                    )
                observation = observations_by_key.get(
                    (item.series_id, observation_date)
                )
                actual_published_at = None
                first_seen_at = None
                if observation is not None:
                    published = _parse_date(
                        observation.metadata.get("publication_date")
                    )
                    if published is not None:
                        actual_published_at = datetime.combine(
                            published,
                            expected_release_at.timetz(),
                        )
                    raw_first_seen = observation.metadata.get("first_seen_at")
                    if raw_first_seen:
                        first_seen_at = datetime.fromisoformat(str(raw_first_seen))
                evidence = AvailabilityEvidence(
                    actual_published_at=actual_published_at,
                    first_seen_at=first_seen_at,
                    quality=(
                        "official_publication_date"
                        if actual_published_at is not None
                        else (
                            "local_first_seen_timestamp"
                            if first_seen_at is not None
                            else None
                        )
                    ),
                    evidence_url=(
                        observation.source_url if observation is not None else None
                    ),
                    source_failure=(
                        "nbs_source_request_or_parse_failed"
                        if observation_date in source_failure_dates
                        else None
                    ),
                )
                decision = evaluate_release(
                    plan,
                    evaluated_at=evaluated_at,
                    evidence=evidence,
                    exception=exception,
                )
                rows.append(
                    {
                        "series_id": item.series_id,
                        "observation_date": observation_date,
                        "source_profile": item.source_profile,
                        "frequency": item.frequency,
                        "expected_observation": decision.status
                        != ReleaseLifecycleStatus.CANCELLED,
                        "observed": observation is not None,
                        "status": (
                            "source_observed"
                            if observation is not None
                            else decision.status.value
                        ),
                        "quality_flag": str(
                            self.source_cfg.get("calendar_quality_flag")
                            or "official_period_observed"
                        ),
                        "observation_period_start": raw_plan["period_start"],
                        "observation_period_end": raw_plan["period_end"],
                        "expected_release_at": decision.expected_release_at.isoformat(),
                        "grace_deadline_at": decision.grace_deadline_at.isoformat(),
                        "actual_published_at": (
                            actual_published_at.isoformat()
                            if actual_published_at
                            else None
                        ),
                        "first_seen_at": (
                            first_seen_at.isoformat() if first_seen_at else None
                        ),
                        "available_at": (
                            decision.available_at.isoformat()
                            if decision.available_at
                            else None
                        ),
                        "availability_quality": decision.availability_quality,
                        "release_status": decision.status.value,
                        "evidence_url": (
                            observation.source_url
                            if observation is not None
                            else raw_plan.get("evidence_url")
                        ),
                        "metadata": {
                            "calendar_type": "schedule_aware_ten_day_release",
                            "planned_release_at": raw_plan.get(
                                "planned_release_at"
                            ),
                            "exception_kind": raw_plan.get("exception_kind"),
                            "exception_reason": raw_plan.get(
                                "exception_reason"
                            ),
                        },
                    }
                )
        return CommodityDateGovernanceResult(
            calendar_rows=rows,
            metadata={
                "calendar_type": "schedule_aware_ten_day_release",
                "expected_observations": len(rows),
                "source_observed_dates": sum(
                    bool(row["observed"]) for row in rows
                ),
                "lifecycle_counts": {
                    status.value: sum(
                        row["release_status"] == status.value for row in rows
                    )
                    for status in ReleaseLifecycleStatus
                },
                "weekday_inference_used": False,
            },
        )

class ForeignFuturesCommodityGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []
        required_metadata = [
            "source_name",
            "underlying_exchange",
            "prompt_tenor",
            "market_data_type",
            "provider_symbols",
        ]
        eligible: List[CommoditySeries] = []
        for item in series:
            missing = [key for key in required_metadata if not item.metadata.get(key)]
            provider_symbols = dict(item.metadata.get("provider_symbols") or {})
            if "sina" not in provider_symbols or "eastmoney" not in provider_symbols:
                missing.append("provider_symbols.sina/eastmoney")
            if missing:
                blockers.append(
                    {
                        "reason": "foreign_futures_master_mapping_incomplete",
                        "series_id": item.series_id,
                        "missing_fields": sorted(set(missing)),
                    }
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="foreign_futures_master_mapping_incomplete",
                        metadata={"missing_fields": sorted(set(missing))},
                    )
                )
                continue
            if str(item.metadata.get("underlying_exchange") or "").upper() != item.venue:
                blockers.append(
                    {
                        "reason": "foreign_futures_exchange_mismatch",
                        "series_id": item.series_id,
                        "venue": item.venue,
                        "underlying_exchange": item.metadata.get("underlying_exchange"),
                    }
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="foreign_futures_exchange_mismatch",
                    )
                )
                continue
            eligible.append(item)

        result = provider.fetch(
            eligible,
            start_date=start_date,
            end_date=end_date,
        ) if eligible else CommodityProviderResult()
        provider_blocked = {
            str(item.get("series_id")): item
            for item in result.blockers
            if item.get("series_id")
        }
        blockers.extend(result.blockers)
        series_metadata = dict(result.metadata.get("series_metadata") or {})
        for item in eligible:
            source_meta = dict(series_metadata.get(item.series_id) or {})
            if item.series_id in provider_blocked or not source_meta:
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="foreign_futures_source_identity_unavailable",
                        metadata={"provider_blocker": provider_blocked.get(item.series_id)},
                    )
                )
                if item.series_id not in provider_blocked:
                    blocker = {
                        "reason": "foreign_futures_source_identity_unavailable",
                        "series_id": item.series_id,
                    }
                    blockers.append(blocker)
                continue
            contract_detail = dict(source_meta.get("contract_detail") or {})
            detail_errors: List[str] = []
            primary_symbol = str((item.metadata.get("provider_symbols") or {}).get("sina") or item.source_symbol)
            if not contract_detail:
                detail_errors.append("contract_detail_unavailable")
            if contract_detail.get("source_symbol") and contract_detail.get("source_symbol") != primary_symbol:
                detail_errors.append("source_symbol_mismatch")
            if "伦敦金属交易所" not in str(contract_detail.get("exchange_name") or ""):
                detail_errors.append("exchange_identity_mismatch")
            if contract_detail.get("canonical_unit") != item.unit:
                detail_errors.append("quote_unit_mismatch")
            if contract_detail.get("market_data_type") != item.metadata.get("market_data_type"):
                detail_errors.append("market_data_type_mismatch")
            if detail_errors:
                blocker = {
                    "reason": "foreign_futures_contract_detail_invalid",
                    "series_id": item.series_id,
                    "detail_errors": detail_errors,
                    "contract_detail_error": source_meta.get("contract_detail_error"),
                }
                blockers.append(blocker)
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="foreign_futures_contract_detail_invalid",
                        metadata=blocker,
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="aggregated_master_verified",
                    source_name=str(contract_detail.get("product_label") or source_meta.get("source_name") or item.metadata["source_name"]),
                    source_frequency=str(source_meta.get("source_frequency") or item.frequency),
                    source_currency=str(source_meta.get("source_currency") or item.currency),
                    source_unit=str(contract_detail.get("canonical_unit") or source_meta.get("source_unit") or item.unit),
                    lifecycle_start=source_meta.get("lifecycle_start"),
                    lifecycle_end=source_meta.get("lifecycle_end"),
                    evidence_url=str(source_meta.get("source_url") or ""),
                    evidence_payload={
                        "provider_chain": self.source_cfg.get("provider_chain"),
                        "provider_symbols": item.metadata.get("provider_symbols"),
                        "selected_provider": source_meta.get("selected_provider"),
                        "payload_columns": source_meta.get("payload_columns"),
                        "prompt_tenor": item.metadata.get("prompt_tenor"),
                        "contract_detail": contract_detail,
                    },
                    metadata={
                        "underlying_exchange": item.metadata.get("underlying_exchange"),
                        "prompt_tenor": item.metadata.get("prompt_tenor"),
                        "selected_provider": source_meta.get("selected_provider"),
                        "actual_source_profile": source_meta.get("actual_source_profile"),
                        "source_symbol": source_meta.get("source_symbol"),
                        "market_data_type": contract_detail.get("market_data_type"),
                        "contract_multiplier": contract_detail.get("contract_multiplier"),
                        "tick_size": contract_detail.get("tick_size"),
                        "trading_hours": contract_detail.get("trading_hours"),
                    },
                )
            )
        unmapped = list(result.metadata.get("unmapped_lme_products") or [])
        if unmapped:
            warnings.append(
                {
                    "reason": "unmapped_foreign_futures_products",
                    "venue": "LME",
                    "products": unmapped,
                }
            )
        return CommodityMasterGovernanceResult(
            records=records,
            warnings=warnings,
            blockers=blockers,
            prefetched_result=result,
        )

class CommodityAdapterRegistry:
    PROVIDERS = {
        "fred": FredCommodityProvider,
        "eia": EiaCommodityProvider,
        "world_bank_pink_sheet": WorldBankCommodityProvider,
        "100ppi_akshare": AkshareCommoditySpotProvider,
        "sse_cbcfi_public_latest": ShanghaiShippingExchangeCbcfiProvider,
        "cctda_ttci_port_inventory": CctdaTtciPortInventoryProvider,
        "cctda_bspi_weekly_port_price": CctdaBspiPortPriceProvider,
        "cqcoal_bspi_weekly_port_price": CqcoalBspiPortPriceProvider,
        "nbs_production_materials": NbsProductionMaterialsProvider,
        "nbs_monthly_industrial_output": NbsMonthlyIndustrialOutputProvider,
        "akshare_foreign_futures": AkshareForeignFuturesProvider,
        "configured_source_chain": ConfiguredSourceChainProvider,
    }
    GOVERNANCE = {
        "fred": FredCommodityGovernanceAdapter,
        "eia": EiaCommodityGovernanceAdapter,
        "world_bank_pink_sheet": WorldBankCommodityGovernanceAdapter,
        "100ppi_public_web": PublicWebCommodityGovernanceAdapter,
        "official_public_indicator": OfficialPublicIndicatorGovernanceAdapter,
        "association_public_price": AssociationPublicPriceGovernanceAdapter,
        "compiler_public_price": CompilerPublicPriceGovernanceAdapter,
        "nbs_production_materials": NbsProductionMaterialsGovernanceAdapter,
        "foreign_futures": ForeignFuturesCommodityGovernanceAdapter,
        "configured_source_chain": ConfiguredSourceChainGovernanceAdapter,
    }

    def __init__(self, module_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})

    def resolve(
        self,
        source_profile: str,
    ) -> tuple[Optional[CommodityPriceProvider], Optional[CommodityGovernanceAdapter], List[Dict[str, Any]]]:
        source_cfg = (self.module_cfg.get("source_profiles") or {}).get(source_profile)
        if not isinstance(source_cfg, Mapping):
            return None, None, [{"reason": "unknown_source_profile", "source_profile": source_profile}]
        provider_name = str(source_cfg.get("provider_adapter") or "")
        governance_name = str(source_cfg.get("governance_adapter") or "")
        provider_factory = self.PROVIDERS.get(provider_name)
        governance_factory = self.GOVERNANCE.get(governance_name)
        blockers: List[Dict[str, Any]] = []
        if provider_factory is None:
            blockers.append(
                {
                    "reason": "missing_commodity_provider_adapter",
                    "source_profile": source_profile,
                    "adapter": provider_name,
                }
            )
        if governance_factory is None:
            blockers.append(
                {
                    "reason": "missing_commodity_governance_adapter",
                    "source_profile": source_profile,
                    "adapter": governance_name,
                }
            )
        if blockers:
            return None, None, blockers
        if provider_name == "configured_source_chain":
            provider = provider_factory(source_profile, source_cfg, self.module_cfg)
        else:
            provider = provider_factory(source_profile, source_cfg)
        if governance_name == "configured_source_chain":
            governance = governance_factory(source_cfg, self.module_cfg)
        else:
            governance = governance_factory(source_cfg)
        return provider, governance, []
