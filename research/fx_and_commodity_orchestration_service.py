"""FX and special-commodity sync, governance, and read orchestration service.

Migrates the FX and special-commodity orchestration methods from ``data_manager.py``
without importing ``data_manager`` or runtime entrypoints.
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Dict, List, Mapping, Optional

from utils.date_utils import get_shanghai_time


class FxAndCommodityOrchestrationService:
    """Orchestrates FX and special-commodity sync, governance, and read operations."""

    def __init__(
        self,
        db_ops: Any = None,
        fx_storage_provider: Optional[Callable[[], Any]] = None,
        special_commodity_storage_provider: Optional[Callable[[], Any]] = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._fx_storage_provider = fx_storage_provider
        self._special_commodity_storage_provider = special_commodity_storage_provider
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    @property
    def fx_storage(self) -> Any:
        if callable(self._fx_storage_provider):
            return self._fx_storage_provider()
        return None

    @property
    def special_commodity_storage(self) -> Any:
        if callable(self._special_commodity_storage_provider):
            return self._special_commodity_storage_provider()
        return None

    @property
    def research_storage(self) -> Any:
        if callable(self._research_storage_provider):
            return self._research_storage_provider()
        return None

    def _require_fx_storage(self) -> Any:
        hook = self.hooks.get("_require_fx_storage")
        if callable(hook):
            return hook()
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research fx_market_data module is disabled")
        storage = self.fx_storage
        if storage is None:
            init_hook = self.hooks.get("_initialize_fx_storage")
            if callable(init_hook):
                init_hook()
                storage = self.fx_storage
        if storage is None:
            raise RuntimeError("FX storage is not initialized")
        return storage

    def _require_special_commodity_storage(self) -> Any:
        hook = self.hooks.get("_require_special_commodity_storage")
        if callable(hook):
            return hook()
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        special_cfg = (module_cfg or {}).get("special_commodity_market_data", {})
        if not special_cfg:
            raise RuntimeError("special_commodity_market_data config is missing")
        storage = self.special_commodity_storage
        if storage is None:
            init_hook = self.hooks.get("_initialize_special_commodity_storage")
            if callable(init_hook):
                init_hook()
                storage = self.special_commodity_storage
        if storage is None:
            raise RuntimeError("special commodity storage is not initialized")
        return storage

    async def _call_run_fx_rate_sync(self, **kwargs: Any) -> Dict[str, Any]:
        hook = self.hooks.get("run_fx_rate_sync")
        if callable(hook):
            return await hook(**kwargs)
        return await self.run_fx_rate_sync(**kwargs)

    async def run_fx_master_sync(self) -> Dict[str, Any]:
        """Seed and refresh FX currencies, instruments, series, manifests, and derivations."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxMasterDataService

        return await asyncio.to_thread(FxMasterDataService(storage, module_cfg).sync)

    async def run_fx_calendar_governance(
        self,
        *,
        source_profiles: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Maintain local FX publication/observation calendar governance."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxCalendarGovernanceService

        return await asyncio.to_thread(
            FxCalendarGovernanceService(storage, module_cfg).run,
            source_profiles=source_profiles,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def run_fx_rate_sync(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Run FX rate sync into the dedicated FX database."""
        storage = self._require_fx_storage()
        from research.fx_market_data import FxRateSyncService

        return await asyncio.to_thread(
            FxRateSyncService(storage, self.research_config).sync,
            scope_id=scope_id,
            scope_ids=scope_ids,
            series_ids=series_ids,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def run_fx_rate_backfill(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Run FX historical backfill; requires explicit start/end dates."""
        if not start_date or not end_date:
            raise ValueError("fx_rate_backfill requires start_date and end_date")
        return await self._call_run_fx_rate_sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            series_ids=series_ids,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def run_special_commodity_master_sync(self) -> Dict[str, Any]:
        """Seed and refresh special commodity instruments, series, and source manifests."""
        storage = self._require_special_commodity_storage()
        module_cfg = self.research_config.modules.get(
            "commodity_market_data", {}
        ).get("special_commodity_market_data", {})
        from research.special_commodity_market_data import (
            SpecialCommodityMasterDataService,
        )

        return await asyncio.to_thread(
            SpecialCommodityMasterDataService(storage, module_cfg).sync
        )

    async def run_special_commodity_price_sync(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        venues: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        commodity_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        frequencies: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Run special commodity price sync into isolated commodity tables."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import (
            SpecialCommodityPriceSyncService,
        )

        return await asyncio.to_thread(
            SpecialCommodityPriceSyncService(storage, self.research_config).sync,
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def run_special_commodity_calendar_governance(
        self,
        *,
        scope_id: Optional[str] = None,
        series_ids: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Govern special commodity observation/publication dates."""
        storage = self._require_special_commodity_storage()
        module_cfg = self.research_config.modules.get(
            "commodity_market_data", {}
        ).get("special_commodity_market_data", {})
        from research.special_commodity_market_data import (
            SpecialCommodityCalendarGovernanceService,
        )

        return await asyncio.to_thread(
            SpecialCommodityCalendarGovernanceService(storage, module_cfg).run,
            scope_id=scope_id,
            series_ids=series_ids,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def get_special_commodity_dictionary(self) -> Dict[str, Any]:
        """Read special commodity instruments and series dictionaries."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        return await asyncio.to_thread(
            SpecialCommodityReadService(storage).dictionary
        )

    async def get_special_commodity_series(
        self,
        *,
        active_only: bool = True,
    ) -> Dict[str, Any]:
        """Read special commodity series metadata."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        return await asyncio.to_thread(
            SpecialCommodityReadService(storage).series,
            active_only=active_only,
        )

    async def get_special_commodity_observations(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Read special commodity observations by series id."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        return await asyncio.to_thread(
            SpecialCommodityReadService(storage).observations,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
        )

    async def get_special_commodity_diagnostics(
        self,
        *,
        target_currency: Optional[str] = None,
        max_fx_lag_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read local special commodity diagnostics and optional local FX readiness."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        diagnostics = await asyncio.to_thread(
            SpecialCommodityReadService(storage).diagnostics
        )
        if not target_currency:
            return diagnostics

        target = target_currency.upper()
        fx_checks: List[Dict[str, Any]] = []
        for row in diagnostics.get("latest_observations", []):
            currency = str(row.get("currency") or "").upper()
            if not currency or currency == target:
                continue
            try:
                fx_storage = self._require_fx_storage()
                module_cfg = self.research_config.modules.get("fx_market_data", {})
                from research.fx_market_data import FxReadService

                converted = await asyncio.to_thread(
                    FxReadService(fx_storage, module_cfg).convert,
                    from_currency=currency,
                    to_currency=target,
                    amount=float(row.get("value") or 1.0),
                    observation_date=str(row.get("observation_date") or ""),
                    max_lag_days=max_fx_lag_days,
                )
            except Exception as exc:
                converted = {
                    "success": False,
                    "status": "blocked",
                    "reason": "fx_conversion_check_failed",
                    "blockers": [str(exc)],
                }
            fx_checks.append(
                {
                    "series_id": row.get("series_id"),
                    "observation_date": row.get("observation_date"),
                    "from_currency": currency,
                    "to_currency": target,
                    "fx_conversion": converted,
                }
            )
        diagnostics["target_currency"] = target
        diagnostics["fx_checks"] = fx_checks
        diagnostics["fx_dependency_gaps"] = [
            item
            for item in fx_checks
            if not (item.get("fx_conversion") or {}).get("success")
        ]
        return diagnostics

    async def get_special_commodity_policy_events(
        self,
        *,
        commodity_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Read reviewed commodity policy/long-term-contract events."""
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        return await asyncio.to_thread(
            SpecialCommodityReadService(storage).policy_events,
            commodity_id=commodity_id,
        )

    async def run_special_commodity_policy_discovery(
        self,
        *,
        adapter_id: str = "ndrc",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """Discover official policy documents and persist governed candidates."""
        storage = self._require_special_commodity_storage()
        module_cfg = self.research_config.modules.get(
            "commodity_market_data", {}
        ).get("special_commodity_market_data", {})
        from research.special_commodity_market_data import (
            SpecialCommodityPolicyDiscoveryService,
        )

        return await asyncio.to_thread(
            SpecialCommodityPolicyDiscoveryService(storage, module_cfg).run,
            adapter_id=adapter_id,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def get_special_commodity_policy_candidates(
        self,
        *,
        review_status: Optional[str] = None,
    ) -> Dict[str, Any]:
        storage = self._require_special_commodity_storage()
        rows = await asyncio.to_thread(
            storage.read_policy_candidates,
            review_status=review_status,
        )
        documents = await asyncio.to_thread(storage.read_source_documents)
        document_by_id = {str(item["document_id"]): item for item in documents}
        for row in rows:
            row["review_code"] = str(row["candidate_id"]).rsplit(".", 1)[-1][:8]
            document = document_by_id.get(str(row.get("document_id") or ""), {})
            row["document_number"] = document.get("document_number")
            row["document_title"] = document.get("title")
        return {
            "status": "success",
            "review_status": review_status,
            "candidates": rows,
            "count": len(rows),
        }

    async def review_special_commodity_policy_candidate(
        self,
        *,
        candidate_ref: str,
        decision: str,
        reviewer: str = "operator",
        notes: str = "",
        promote: bool = True,
    ) -> Dict[str, Any]:
        """Record a decision and optionally promote through the formal validator."""
        normalized = str(decision or "").strip().lower()
        if normalized not in {"approved", "rejected"}:
            raise ValueError("decision must be approved or rejected")
        storage = self._require_special_commodity_storage()
        candidate = await asyncio.to_thread(
            storage.resolve_policy_candidate, candidate_ref
        )
        if candidate is None:
            return {
                "status": "blocked",
                "candidate_ref": candidate_ref,
                "decision": normalized,
                "reason": "policy_candidate_not_found",
            }
        candidate_id = str(candidate["candidate_id"])
        updated = await asyncio.to_thread(
            storage.set_policy_candidate_review_status,
            candidate_id=candidate_id,
            review_status=normalized,
            reviewer=str(reviewer or "operator").strip(),
            notes=str(notes or "").strip(),
        )
        if not updated:
            return {
                "status": "blocked",
                "candidate_id": candidate_id,
                "decision": normalized,
                "reason": "policy_candidate_not_found",
            }
        promotion: Dict[str, Any] = {}
        if normalized == "approved" and promote:
            module_cfg = self.research_config.modules.get(
                "commodity_market_data", {}
            ).get("special_commodity_market_data", {})
            from research.special_commodity_market_data import (
                SpecialCommodityPolicyEventService,
            )

            promotion = await asyncio.to_thread(
                SpecialCommodityPolicyEventService(
                    storage, module_cfg
                ).promote_approved_candidates,
                dry_run=False,
            )
        status = "blocked" if promotion.get("status") == "blocked" else "success"
        return {
            "status": status,
            "candidate_id": candidate_id,
            "candidate_ref": candidate_ref,
            "decision": normalized,
            "reviewer": reviewer,
            "promoted": bool(normalized == "approved" and promote),
            "promotion": promotion,
            "next_task": None,
        }

    async def get_special_commodity_source_documents(
        self,
        *,
        source_profile: Optional[str] = None,
    ) -> Dict[str, Any]:
        storage = self._require_special_commodity_storage()
        rows = await asyncio.to_thread(
            storage.read_source_documents,
            source_profile=source_profile,
        )
        return {
            "status": "success",
            "source_profile": source_profile,
            "documents": rows,
            "count": len(rows),
        }

    async def get_special_commodity_indicators(
        self,
        *,
        category: Optional[str] = None,
        series_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        storage = self._require_special_commodity_storage()
        from research.special_commodity_market_data import SpecialCommodityReadService

        return await asyncio.to_thread(
            SpecialCommodityReadService(storage).indicators,
            category=category,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
        )

    async def run_special_commodity_series_catalog_sync(
        self,
        *,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        storage = self._require_special_commodity_storage()
        module_cfg = self.research_config.modules.get(
            "commodity_market_data", {}
        ).get("special_commodity_market_data", {})
        from research.special_commodity_market_data import (
            SpecialCommoditySeriesCatalogService,
        )

        return await asyncio.to_thread(
            SpecialCommoditySeriesCatalogService(storage, module_cfg).sync,
            dry_run=dry_run,
        )

    async def get_special_commodity_series_candidates(
        self,
        *,
        rollout_state: Optional[str] = None,
        category: Optional[str] = None,
    ) -> Dict[str, Any]:
        storage = self._require_special_commodity_storage()
        rows = await asyncio.to_thread(
            storage.read_series_candidates,
            rollout_state=rollout_state,
            category=category,
        )
        return {
            "status": "success",
            "rollout_state": rollout_state,
            "category": category,
            "candidates": rows,
            "count": len(rows),
        }

    async def run_fx_derivation_sync(
        self,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Generate configured inverse/cross FX derivations from local observations."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxDerivationService

        return await asyncio.to_thread(
            FxDerivationService(storage, module_cfg).run,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )

    async def run_fx_quality_check(
        self,
        *,
        as_of_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Run FX quality checks and persist local issue records."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxQualityService

        return await asyncio.to_thread(
            FxQualityService(storage, module_cfg).run,
            as_of_date=as_of_date,
        )

    async def get_research_fx_readiness(
        self,
        *,
        as_of_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return FX market-data readiness."""
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not self.research_config.enabled:
            return {
                "enabled": False,
                "domain": "fx_market_data",
                "status": "disabled",
                "as_of_date": as_of_date or get_shanghai_time().date().isoformat(),
                "reason": "research_config.enabled is false",
                "blockers": ["research_config_disabled"],
                "warnings": [],
                "coverage": {},
                "source_profiles": {},
                "quality_issues": [],
            }
        if not module_cfg.get("enabled", False):
            return {
                "enabled": False,
                "domain": "fx_market_data",
                "status": "disabled",
                "as_of_date": as_of_date or get_shanghai_time().date().isoformat(),
                "reason": "research fx_market_data module is disabled",
                "blockers": ["fx_market_data_disabled"],
                "warnings": [],
                "coverage": {},
                "source_profiles": {},
                "quality_issues": [],
            }
        storage = self._require_fx_storage()
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).readiness,
            as_of_date=as_of_date,
        )

    async def get_research_fx_dictionary(self) -> Dict[str, Any]:
        """Return local FX data dictionary and source metadata."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(FxReadService(storage, module_cfg).dictionary)

    async def get_research_fx_series(
        self, *, active_only: bool = True
    ) -> Dict[str, Any]:
        """Return local FX series metadata."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).series,
            active_only=active_only,
        )

    async def get_research_fx_rates(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Return local FX observations for one series."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).rates,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

    async def convert_research_fx_rate(
        self,
        *,
        from_currency: str,
        to_currency: str,
        amount: float = 1.0,
        observation_date: Optional[str] = None,
        max_lag_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Convert an amount through local FX observations only."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).convert,
            from_currency=from_currency,
            to_currency=to_currency,
            amount=amount,
            observation_date=observation_date,
            max_lag_days=max_lag_days,
        )

    async def get_research_fx_indices(
        self,
        *,
        index_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return local FX currency-index metadata."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).indices,
            index_id=index_id,
        )

    async def get_research_fx_index_observations(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Return local FX currency-index observations for one series."""
        storage = self._require_fx_storage()
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        from research.fx_market_data import FxReadService

        return await asyncio.to_thread(
            FxReadService(storage, module_cfg).index_observations,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
