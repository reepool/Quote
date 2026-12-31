"""Special commodity master, date, and observation governance execution pipeline."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .common import (
    _actual_contract_series_blockers,
    _observation_quality_diagnostics,
    logger,
)
from .governance_common import (
    _blocked_master_governance_record,
    _is_governed_empty_provider_window,
    _source_freshness_warnings,
)
from .governance_source_chain import _provider_blocked_series_ids
from .governance_specialized import (
    CommodityAdapterRegistry,
    NbsProductionMaterialsGovernanceAdapter,
)
from .models import (
    CommodityDateGovernanceResult,
    CommodityObservation,
    CommodityProviderResult,
    CommoditySeries,
)
from .providers_bspi import (
    _annotate_source_diagnostics,
    _bspi_overlap_conflict_warnings,
    _is_isolated_comparison_diagnostic,
    _research_role,
)
from .repository import SpecialCommodityStorageManager


class SpecialCommodityGovernancePipeline:
    """Shared source-backed governance path for all special commodity tasks."""

    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def _calendar_coverage_diagnostics(
        self,
        series: Sequence[CommoditySeries],
        observations: Sequence[CommodityObservation],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        """Compare source dates with configured, persisted exchange-calendar evidence."""
        diagnostics: Dict[str, Any] = {}
        observed_by_series: Dict[str, set[str]] = {}
        for item in observations:
            observed_by_series.setdefault(item.series_id, set()).add(item.observation_date)
        with self.storage.get_connection() as conn:
            table_exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='futures_trading_calendar'"
            ).fetchone()
            if not table_exists:
                return diagnostics
            for item in series:
                exchange = str(item.metadata.get("expected_calendar_exchange") or "").upper()
                if not exchange:
                    continue
                rows = conn.execute(
                    """
                    SELECT trade_date, quality_flag
                    FROM futures_trading_calendar
                    WHERE exchange = ? AND is_trading_day = 1
                      AND (? IS NULL OR trade_date >= ?)
                      AND (? IS NULL OR trade_date <= ?)
                    ORDER BY trade_date
                    """,
                    (exchange, start_date, start_date, end_date, end_date),
                ).fetchall()
                expected_dates = [str(row["trade_date"]) for row in rows]
                observed_dates = observed_by_series.get(item.series_id, set())
                missing_dates = [value for value in expected_dates if value not in observed_dates]
                annual: Dict[str, Dict[str, int]] = {}
                for value in expected_dates:
                    annual.setdefault(value[:4], {"expected": 0, "observed": 0, "missing": 0})[
                        "expected"
                    ] += 1
                for value in expected_dates:
                    key = "observed" if value in observed_dates else "missing"
                    annual[value[:4]][key] += 1
                longest_missing_run = 0
                current_run = 0
                for value in expected_dates:
                    if value in observed_dates:
                        current_run = 0
                    else:
                        current_run += 1
                        longest_missing_run = max(longest_missing_run, current_run)
                diagnostics[item.series_id] = {
                    "exchange": exchange,
                    "calendar_first_date": expected_dates[0] if expected_dates else None,
                    "calendar_latest_date": expected_dates[-1] if expected_dates else None,
                    "calendar_quality_flags": sorted({str(row["quality_flag"]) for row in rows}),
                    "expected_dates": len(expected_dates),
                    "observed_expected_dates": len(expected_dates) - len(missing_dates),
                    "missing_dates": len(missing_dates),
                    "coverage_ratio": (
                        (len(expected_dates) - len(missing_dates)) / len(expected_dates)
                        if expected_dates
                        else None
                    ),
                    "missing_samples": missing_dates[:20],
                    "longest_missing_trading_day_run": longest_missing_run,
                    "annual_counts": annual,
                }
        return diagnostics

    def run(
        self,
        *,
        target_series: Sequence[CommoditySeries],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        contract_blockers = _actual_contract_series_blockers(target_series)
        if contract_blockers:
            return {
                "status": "blocked",
                "dry_run": dry_run,
                "start_date": start_date,
                "end_date": end_date,
                "target_series": len(target_series),
                "observations": [],
                "fetched_rows": 0,
                "master_data_governance": "blocked",
                "date_governance": "blocked",
                "master_governance_records": 0,
                "source_date_count": 0,
                "master_governance_write": {"written": 0, "would_write": 0},
                "calendar_governance_write": {"written": 0, "would_write": 0},
                "per_source": {},
                "warnings": [],
                "blockers": contract_blockers,
            }
        registry = CommodityAdapterRegistry(self.module_cfg)
        observations: List[CommodityObservation] = []
        master_records: List[Dict[str, Any]] = []
        calendar_rows: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        notes: List[Dict[str, Any]] = []
        per_source: Dict[str, Dict[str, Any]] = {}
        latest_stored = {
            str(row["series_id"]): str(row["observation_date"])
            for row in self.storage.latest_observations()
            if row.get("series_id")
        }
        stored_values_by_series: Dict[str, Dict[str, float]] = {}

        def _stored_values(series_id: str) -> Dict[str, float]:
            if series_id not in stored_values_by_series:
                stored_values_by_series[series_id] = {
                    str(row["observation_date"]): float(row["value"])
                    for row in self.storage.read_observations(series_id=series_id)
                    if row.get("observation_date") is not None
                    and row.get("value") is not None
                }
            return stored_values_by_series[series_id]

        for source_profile in sorted({item.source_profile for item in target_series}):
            source_series = [item for item in target_series if item.source_profile == source_profile]
            source_cfg_lookup = (registry.module_cfg.get("source_profiles") or {}).get(
                source_profile, {}
            )
            research_role = _research_role(
                source_cfg_lookup if isinstance(source_cfg_lookup, Mapping) else {}
            )
            provider, governance, resolution_blockers = registry.resolve(source_profile)
            logger.info(
                "[SpecialCommodityGovernance] source start source_profile=%s series=%s start=%s end=%s dry_run=%s",
                source_profile,
                len(source_series),
                start_date,
                end_date,
                dry_run,
            )
            if resolution_blockers or provider is None or governance is None:
                resolution_records = [
                    _blocked_master_governance_record(
                        item,
                        reason="missing_commodity_governance_adapter",
                        metadata={"resolution_blockers": resolution_blockers},
                    )
                    for item in source_series
                ]
                master_records.extend(resolution_records)
                blockers.extend(
                    _annotate_source_diagnostics(
                        [
                            {**item, "governance_stage": "adapter_resolution"}
                            for item in resolution_blockers
                        ],
                        source_profile=source_profile,
                        research_role=research_role,
                    )
                )
                per_source[source_profile] = {
                    "series": len(source_series),
                    "status": "blocked",
                    "master_records": len(resolution_records),
                    "calendar_rows": 0,
                    "fetched": 0,
                    "warnings": 0,
                    "blockers": len(resolution_blockers),
                }
                continue
            master_result = governance.govern_master(
                source_series,
                provider,
                start_date=start_date,
                end_date=end_date,
                prior_master_records=self.storage.read_master_governance(
                    [item.series_id for item in source_series]
                ),
            )
            master_records.extend(master_result.records)
            warnings.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "master_data"} for item in master_result.warnings],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            blockers.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "master_data"} for item in master_result.blockers],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            notes.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "master_data"} for item in master_result.notes],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            blocked_series = {
                str(item.get("series_id"))
                for item in master_result.blockers
                if item.get("series_id")
            }
            if any(not item.get("series_id") for item in master_result.blockers):
                blocked_series.update(item.series_id for item in source_series)
            governed_series_ids = {str(item.get("series_id")) for item in master_result.records}
            eligible_series = [
                item
                for item in source_series
                if item.series_id in governed_series_ids and item.series_id not in blocked_series
            ]
            if eligible_series:
                provider_result = master_result.prefetched_result or provider.fetch(
                    eligible_series,
                    start_date=start_date,
                    end_date=end_date,
                )
            else:
                provider_result = CommodityProviderResult()
            warnings.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "provider"} for item in provider_result.warnings],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            notes.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "provider"} for item in provider_result.notes],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            blockers.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "provider"} for item in provider_result.blockers],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            provider_blocked_series = _provider_blocked_series_ids(
                provider_result.blockers,
                [item.series_id for item in eligible_series],
            )
            date_series = [
                item for item in eligible_series if item.series_id not in provider_blocked_series
            ]
            if (
                isinstance(governance, NbsProductionMaterialsGovernanceAdapter)
                and not provider_result.observations
                and isinstance(
                    (provider_result.metadata.get("date_gap_fill") or {}).get(
                        "release_plans"
                    ),
                    list,
                )
            ):
                # Calendar incidents remain auditable even when source evidence is
                # insufficient to pass the independent master-data persistence gate.
                date_series = source_series
            source_observations = [
                item
                for item in provider_result.observations
                if item.series_id in {series_item.series_id for series_item in date_series}
            ]
            if not source_observations and _is_governed_empty_provider_window(
                provider_result
            ) and not (
                isinstance(governance, NbsProductionMaterialsGovernanceAdapter)
                and isinstance(
                    (provider_result.metadata.get("date_gap_fill") or {}).get(
                        "release_plans"
                    ),
                    list,
                )
            ):
                date_result = CommodityDateGovernanceResult(
                    metadata={
                        "calendar_type": str(
                            (registry.module_cfg.get("source_profiles") or {})
                            .get(source_profile, {})
                            .get("calendar_type", "source_observed")
                        ),
                        "source_observed_dates": 0,
                        "expected_observations": 0,
                        "legal_empty_window": True,
                        "weekday_inference_used": False,
                    }
                )
            else:
                date_result = governance.govern_dates(
                    date_series,
                    source_observations,
                    start_date=start_date,
                    end_date=end_date,
                )
            calendar_rows.extend(date_result.calendar_rows)
            warnings.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "date"} for item in date_result.warnings],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            blockers.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "date"} for item in date_result.blockers],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            source_cfg = getattr(governance, "source_cfg", None)
            if not isinstance(source_cfg, Mapping):
                source_cfg = (registry.module_cfg.get("source_profiles") or {}).get(
                    source_profile, {}
                )
            freshness_warnings = _source_freshness_warnings(
                date_series,
                source_observations,
                latest_stored=latest_stored,
                source_cfg=source_cfg,
                end_date=end_date,
            )
            warnings.extend(
                _annotate_source_diagnostics(
                    [{**item, "governance_stage": "date"} for item in freshness_warnings],
                    source_profile=source_profile,
                    research_role=research_role,
                )
            )
            allowed_keys = {
                (str(row["series_id"]), str(row["observation_date"]))
                for row in date_result.calendar_rows
                if row.get("observed") and row.get("status") == "source_observed"
            }
            governed_observations = [
                item
                for item in source_observations
                if (item.series_id, item.observation_date) in allowed_keys
            ]
            rejected = len(source_observations) - len(governed_observations)
            if rejected:
                blockers.append(
                    {
                        "reason": "observation_outside_governed_dates",
                        "source_profile": source_profile,
                        "rejected_rows": rejected,
                        "governance_stage": "date",
                    }
                )
            observations.extend(governed_observations)
            sibling_series_id = str(
                (source_cfg if isinstance(source_cfg, Mapping) else {}).get(
                    "comparison_series_id"
                )
                or ""
            )
            conflict_warnings = (
                _annotate_source_diagnostics(
                    [
                        {**item, "governance_stage": "date"}
                        for item in _bspi_overlap_conflict_warnings(
                            governed_observations,
                            sibling_series_id=sibling_series_id,
                            stored_values=_stored_values(sibling_series_id),
                        )
                    ],
                    source_profile=source_profile,
                    research_role=research_role or "comparison",
                )
                if sibling_series_id and governed_observations
                else []
            )
            warnings.extend(conflict_warnings)
            quality_diagnostics = dict(
                provider_result.metadata.get("quality_diagnostics", {})
            )
            observation_diagnostics = _observation_quality_diagnostics(governed_observations)
            quality_diagnostics.setdefault("observations", observation_diagnostics)
            calendar_coverage = self._calendar_coverage_diagnostics(
                date_series,
                governed_observations,
                start_date=start_date,
                end_date=end_date,
            )
            if calendar_coverage:
                quality_diagnostics["calendar_coverage"] = calendar_coverage
            source_blockers = (
                len(master_result.blockers)
                + len(provider_result.blockers)
                + len(date_result.blockers)
                + (1 if rejected else 0)
            )
            source_warnings = (
                len(master_result.warnings)
                + len(provider_result.warnings)
                + len(date_result.warnings)
                + len(freshness_warnings)
                + len(conflict_warnings)
            )
            per_source[source_profile] = {
                "series": len(source_series),
                "status": "blocked" if source_blockers else ("warning" if source_warnings else "success"),
                "master_records": len(master_result.records),
                "calendar_rows": len(date_result.calendar_rows),
                "fetched": len(governed_observations),
                "warnings": source_warnings,
                "notes": len(provider_result.notes) + len(master_result.notes),
                "blockers": source_blockers,
                "calendar_type": date_result.metadata.get("calendar_type"),
                "weekday_inference_used": False,
                "date_gap_fill": provider_result.metadata.get("date_gap_fill", {}),
                "source_coverage": provider_result.metadata.get(
                    "source_coverage", {}
                ),
                "quality_diagnostics": quality_diagnostics,
            }
            logger.info(
                "[SpecialCommodityGovernance] source done source_profile=%s status=%s master_records=%s calendar_rows=%s fetched=%s warnings=%s blockers=%s",
                source_profile,
                per_source[source_profile]["status"],
                len(master_result.records),
                len(date_result.calendar_rows),
                len(governed_observations),
                source_warnings,
                source_blockers,
            )
        master_counts = self.storage.upsert_master_governance(master_records, dry_run=dry_run)
        calendar_counts = self.storage.upsert_publication_calendar(calendar_rows, dry_run=dry_run)
        actionable_blockers = [
            item for item in blockers if not _is_isolated_comparison_diagnostic(item)
        ]
        actionable_warnings = [
            item for item in warnings if not _is_isolated_comparison_diagnostic(item)
        ]
        master_status = "blocked" if any(
            item.get("governance_stage") in {"adapter_resolution", "master_data"}
            for item in actionable_blockers
        ) else (
            "warning"
            if any(item.get("governance_stage") == "master_data" for item in actionable_warnings)
            else "success"
        )
        date_status = "blocked" if any(
            item.get("governance_stage")
            in {"adapter_resolution", "master_data", "provider", "date"}
            for item in actionable_blockers
        ) else (
            "warning"
            if any(
                item.get("reason")
                in {
                    "no_source_observed_dates",
                    "nbs_unresolved_observation_periods",
                    "source_observation_stale",
                    "research_primary_series_empty",
                }
                for item in actionable_warnings
            )
            else "success"
        )
        return {
            "status": (
                "blocked"
                if actionable_blockers
                else ("warning" if actionable_warnings else "success")
            ),
            "dry_run": dry_run,
            "start_date": start_date,
            "end_date": end_date,
            "target_series": len(target_series),
            "observations": observations,
            "fetched_rows": len(observations),
            "master_data_governance": master_status,
            "date_governance": date_status,
            "master_governance_records": len(master_records),
            "source_date_count": len(calendar_rows),
            "master_governance_write": master_counts,
            "calendar_governance_write": calendar_counts,
            "per_source": per_source,
            "warnings": warnings,
            "blockers": blockers,
            "notes": notes,
        }
