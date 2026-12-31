"""Futures market-data sync, governance, and read orchestration service.

Migrates the futures sync, governance, diagnostics, spread, and read methods
from ``data_manager.py`` without importing ``data_manager`` or runtime entrypoints.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from typing import Any, Callable, Dict, List, Mapping, Optional

from utils.code_utils import convert_to_database_format


class FuturesOrchestrationService:
    """Orchestrates futures market-data sync, governance, and read operations."""

    def __init__(
        self,
        db_ops: Any = None,
        futures_storage_provider: Optional[Callable[[], Any]] = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._futures_storage_provider = futures_storage_provider
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    @property
    def futures_storage(self) -> Any:
        if callable(self._futures_storage_provider):
            return self._futures_storage_provider()
        return None

    @property
    def research_storage(self) -> Any:
        if callable(self._research_storage_provider):
            return self._research_storage_provider()
        return None

    def _require_hook(self, name: str) -> Callable[..., Any]:
        hook = self.hooks.get(name)
        if callable(hook):
            return hook
        raise RuntimeError(
            f"FuturesOrchestrationService missing required hook: {name}"
        )

    def _require_futures_storage(self) -> Any:
        hook = self.hooks.get("_require_futures_storage")
        if callable(hook):
            return hook()
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research commodity_market_data module is disabled")
        storage = self.futures_storage
        if storage is None:
            init_hook = self.hooks.get("_initialize_futures_storage")
            if callable(init_hook):
                init_hook()
                storage = self.futures_storage
        if storage is None:
            raise RuntimeError("futures storage is not initialized")
        return storage

    async def run_futures_market_data_sync(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
        dry_run: bool = False,
        official_provider: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Run futures market-data sync into the dedicated futures database."""
        storage = self._require_futures_storage()
        from research.futures_market_data import FuturesMarketDataSyncService

        service = FuturesMarketDataSyncService(
            storage,
            self.research_config,
            official_provider=official_provider,
        )
        return await service.sync(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
            start_date=start_date,
            end_date=end_date,
            mode=mode,
            dry_run=dry_run,
        )

    async def run_futures_trading_day_governance(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Refresh and validate local futures trading-day governance state."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import (
            FuturesTradingDayGovernanceService,
            FuturesUniverseSelector,
        )

        def _run() -> Dict[str, Any]:
            scope_selection = FuturesUniverseSelector(module_cfg, storage).resolve(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
            )
            if scope_selection.blockers:
                return {
                    "status": "blocked",
                    "domain": "futures_trading_day_governance",
                    "scope_selection": scope_selection.as_dict(),
                    "seed_result": {},
                    "target_date_expansion": {
                        "status": "blocked",
                        "blockers": scope_selection.blockers,
                        "warnings": scope_selection.warnings,
                    },
                    "readiness": {},
                    "dry_run": dry_run,
                }
            service = FuturesTradingDayGovernanceService(storage, module_cfg)
            calendar_cfg = (module_cfg.get("master_data") or {}).get("calendar") or {}
            governance_cfg = module_cfg.get("trading_day_governance") or {}
            allow_estimated_bootstrap = bool(
                calendar_cfg.get("seed_on_governance", False)
                or governance_cfg.get("allow_estimated_calendar_bootstrap", False)
            )
            if allow_estimated_bootstrap:
                seed_result = service.bootstrap_estimated_calendar(
                    exchanges=scope_selection.exchanges,
                    start_date=start_date,
                    end_date=end_date,
                )
            else:
                seed_result = {
                    "status": "skipped",
                    "reason": "estimated_calendar_bootstrap_disabled",
                    "rows_written": 0,
                }
            expansion = service.expand_target_dates(
                exchanges=scope_selection.exchanges,
                start_date=start_date,
                end_date=end_date,
                purpose="trading_day_governance",
                dry_run=dry_run,
            )
            gate = service.validate_quality_gate(
                expansion,
                dry_run=dry_run,
                purpose="sync",
            )
            readiness = service.readiness(
                exchanges=scope_selection.exchanges,
                start_date=start_date,
                end_date=end_date,
            )
            return {
                "status": (
                    "blocked"
                    if gate.get("status") == "blocked"
                    else readiness.get("status", "success")
                ),
                "domain": "futures_trading_day_governance",
                "scope_selection": scope_selection.as_dict(),
                "seed_result": seed_result,
                "target_date_expansion": gate,
                "readiness": readiness,
                "dry_run": dry_run,
            }

        return await asyncio.to_thread(_run)

    async def run_futures_official_calendar_backfill(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
        max_days: Optional[int] = None,
        official_provider: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Backfill futures exchange calendars from official daily evidence only."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import FuturesOfficialCalendarBackfillService

        def _run() -> Dict[str, Any]:
            return FuturesOfficialCalendarBackfillService(
                storage,
                self.research_config,
                module_cfg,
                official_provider=official_provider,
            ).run(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )

        return await asyncio.to_thread(_run)

    async def run_futures_master_governance(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        max_days: Optional[int] = None,
        official_provider: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Govern futures instruments, series, and contracts before futures price sync."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import FuturesMasterGovernanceService

        def _run() -> Dict[str, Any]:
            return FuturesMasterGovernanceService(
                storage,
                self.research_config,
                module_cfg,
                official_provider=official_provider,
            ).run(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )

        return await asyncio.to_thread(_run)

    async def run_futures_master_discovery_governance(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        max_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Discover unknown futures varieties and govern candidate master data."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import (
            FuturesMasterDiscoveryGovernanceService,
        )

        def _run() -> Dict[str, Any]:
            return FuturesMasterDiscoveryGovernanceService(
                storage,
                self.research_config,
                module_cfg,
            ).run(
                scope_id=scope_id,
                scope_ids=scope_ids,
                exchanges=exchanges,
                categories=categories,
                instrument_ids=instrument_ids,
                series_ids=series_ids,
                series_types=series_types,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
                max_days=max_days,
            )

        return await asyncio.to_thread(_run)

    async def refresh_futures_cycle_diagnostics(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Refresh persisted futures cycle diagnostics from local bars."""
        storage = self._require_futures_storage()
        from research.futures_market_data import FuturesDiagnosticsService

        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        return await asyncio.to_thread(
            FuturesDiagnosticsService(storage, module_cfg).refresh_all,
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )

    async def recompute_futures_spreads(self) -> Dict[str, Any]:
        """Recompute configured futures spreads from local bars."""
        storage = self._require_futures_storage()
        from research.futures_market_data import FuturesSpreadService

        return await asyncio.to_thread(FuturesSpreadService(storage).recompute_all)

    async def get_research_futures_readiness(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[List[str]] = None,
        exchanges: Optional[List[str]] = None,
        categories: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        series_ids: Optional[List[str]] = None,
        series_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Return futures market-data readiness."""
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not self.research_config.enabled:
            return {
                "domain": "futures_market_data",
                "status": "disabled",
                "reason": "research_config.enabled is false",
                "blockers": ["research_config_disabled"],
                "warnings": [],
            }
        if not module_cfg.get("enabled", False):
            return {
                "domain": "futures_market_data",
                "status": "disabled",
                "reason": "research commodity_market_data module is disabled",
                "blockers": ["commodity_market_data_disabled"],
                "warnings": [],
            }
        storage = self._require_futures_storage()
        from research.futures_market_data import FuturesReadinessService

        return await asyncio.to_thread(
            FuturesReadinessService(storage, module_cfg).build,
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )

    async def get_research_futures_instruments(
        self,
        *,
        active_only: bool = True,
    ) -> Dict[str, Any]:
        """List local futures instruments and series metadata."""
        storage = self._require_futures_storage()
        instruments, series = await asyncio.to_thread(
            lambda: (
                storage.list_instruments(active_only=active_only),
                storage.list_series(active_only=active_only),
            )
        )
        return {
            "status": "success",
            "instruments": instruments,
            "series": series,
        }

    async def get_research_futures_dictionary(self) -> Dict[str, Any]:
        """Return local futures data dictionary and available metadata."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            from research.futures_market_data import (
                default_futures_calendar_source_profiles,
            )

            categories = storage.list_categories(active_only=True)
            instruments = storage.list_instruments(active_only=True)
            series = storage.list_series(active_only=True)
            manifests = storage.list_source_manifests(enabled_only=False)
            calendar_source_profiles = [
                asdict(item) if hasattr(item, "__dataclass_fields__") else item
                for item in default_futures_calendar_source_profiles(
                    self.research_config.modules.get("commodity_market_data", {})
                )
            ]
            exchanges = sorted(
                {item.get("exchange") for item in instruments if item.get("exchange")}
            )
            units = sorted(
                {item.get("unit") for item in instruments if item.get("unit")}
            )
            currencies = sorted(
                {item.get("currency") for item in instruments if item.get("currency")}
            )
            series_types = sorted(
                {item.get("series_type") for item in series if item.get("series_type")}
            )
            return {
                "status": "success",
                "source_policy": "local_futures_db_only",
                "categories": categories,
                "exchanges": exchanges,
                "units": units,
                "currencies": currencies,
                "series_types": series_types,
                "source_profiles": manifests,
                "calendar_source_profiles": calendar_source_profiles,
                "instruments": instruments,
                "series": series,
                "warnings": [],
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_instrument_detail(
        self, instrument_id: str
    ) -> Dict[str, Any]:
        """Return one local futures root instrument with series/contracts."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            instrument = storage.get_instrument(instrument_id)
            if not instrument:
                return {"status": "not_found", "instrument_id": instrument_id}
            return {
                "status": "success",
                "instrument": instrument,
                "series": storage.find_series(
                    instrument_id=instrument_id, active_only=False
                ),
                "contracts": storage.list_contracts(
                    instrument_id=instrument_id, active_only=False
                ),
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_contracts(
        self,
        *,
        instrument_id: Optional[str] = None,
        exchange: Optional[str] = None,
        contract_month: Optional[str] = None,
        active_only: bool = True,
    ) -> Dict[str, Any]:
        """List local real futures contracts."""
        storage = self._require_futures_storage()
        rows = await asyncio.to_thread(
            storage.list_contracts,
            instrument_id=instrument_id,
            exchange=exchange,
            contract_month=contract_month,
            active_only=active_only,
        )
        return {"status": "success", "row_count": len(rows), "contracts": rows}

    async def get_research_futures_contract_prices(
        self,
        contract_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read local real-contract daily bars."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            contract = storage.get_contract(contract_id)
            if not contract:
                return {"status": "not_found", "contract_id": contract_id, "rows": []}
            rows = storage.get_contract_price_bars(
                contract_id,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            return {
                "status": "success",
                "contract": contract,
                "row_count": len(rows),
                "rows": rows,
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_series(
        self,
        *,
        instrument_id: Optional[str] = None,
        series_type: Optional[str] = None,
        source_profile: Optional[str] = None,
        active_only: bool = True,
    ) -> Dict[str, Any]:
        """List local futures research series."""
        storage = self._require_futures_storage()
        rows = await asyncio.to_thread(
            storage.find_series,
            instrument_id=instrument_id,
            series_type=series_type,
            source_profile=source_profile,
            active_only=active_only,
        )
        return {"status": "success", "row_count": len(rows), "series": rows}

    async def get_research_futures_default_prices(
        self,
        *,
        instrument_id: str,
        series_type: Optional[str] = None,
        source_profile: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
        include_lineage: bool = False,
    ) -> Dict[str, Any]:
        """Resolve a root futures instrument to the default local research series."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        default_type = (
            series_type
            or module_cfg.get("master_data", {}).get("default_research_series_type")
            or "main_continuous"
        )

        def _load() -> Dict[str, Any]:
            series = storage.resolve_default_series(
                instrument_id,
                series_type=default_type,
                source_profile=source_profile,
            )
            if not series:
                return {
                    "status": "not_found",
                    "instrument_id": instrument_id,
                    "series_type": default_type,
                    "rows": [],
                    "input_gaps": [
                        {
                            "field": "futures_default_series",
                            "reason": "no_active_default_futures_series",
                        }
                    ],
                }
            rows = storage.get_price_bars(
                series["series_id"],
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            payload = {
                "status": "success",
                "instrument_id": instrument_id,
                "series": series,
                "row_count": len(rows),
                "rows": rows,
                "source_policy": "local_futures_db_only",
            }
            if include_lineage:
                payload["mapping"] = storage.list_continuous_mappings(
                    series["series_id"],
                    start_date=start_date,
                    end_date=end_date,
                    limit=limit,
                )
            return payload

        return await asyncio.to_thread(_load)

    async def get_research_futures_mapping(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read continuous-series contract mapping rows."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            series = storage.get_series(series_id)
            if not series:
                return {"status": "not_found", "series_id": series_id, "mapping": []}
            rows = storage.list_continuous_mappings(
                series_id,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            return {
                "status": "success",
                "series": series,
                "row_count": len(rows),
                "mapping": rows,
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_calendar(
        self,
        *,
        exchange: Optional[str] = None,
        instrument_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        trading_only: bool = False,
    ) -> Dict[str, Any]:
        """Read local futures trading calendar rows."""
        storage = self._require_futures_storage()
        if instrument_id:
            instrument = await asyncio.to_thread(storage.get_instrument, instrument_id)
            if not instrument:
                return {
                    "status": "not_found",
                    "instrument_id": instrument_id,
                    "calendar": [],
                    "row_count": 0,
                }
            exchange = (
                str(instrument.get("exchange") or exchange or "").upper() or exchange
            )
        rows = await asyncio.to_thread(
            storage.list_calendar_days,
            exchange=exchange,
            start_date=start_date,
            end_date=end_date,
            trading_only=trading_only,
        )
        return {"status": "success", "row_count": len(rows), "calendar": rows}

    async def get_research_futures_trading_day_governance(
        self,
        *,
        exchange: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return futures trading-day governance readiness."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import FuturesTradingDayGovernanceService

        exchanges = [exchange] if exchange else None
        return await asyncio.to_thread(
            FuturesTradingDayGovernanceService(storage, module_cfg).readiness,
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
        )

    async def get_research_futures_calendar_evidence(
        self,
        *,
        exchange: Optional[str] = None,
        parse_status: Optional[str] = None,
        review_status: Optional[str] = "review_required",
        limit: Optional[int] = 100,
    ) -> Dict[str, Any]:
        """Return futures calendar notices and manual-review records."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            notices = storage.list_calendar_notices(
                exchange=exchange,
                parse_status=parse_status,
                limit=limit,
            )
            reviews = storage.list_manual_calendar_reviews(
                status=review_status,
                exchange=exchange,
                limit=limit,
            )
            return {
                "status": "success",
                "source_policy": "local_futures_db_only",
                "notices": notices,
                "manual_reviews": reviews,
                "notice_count": len(notices),
                "manual_review_count": len(reviews),
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_target_dates(
        self,
        *,
        exchange: Optional[str] = None,
        instrument_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        purpose: str = "api",
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """Resolve governed futures target trading dates without provider calls."""
        storage = self._require_futures_storage()
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        from research.futures_market_data import FuturesTradingDayGovernanceService

        def _load() -> Dict[str, Any]:
            service = FuturesTradingDayGovernanceService(storage, module_cfg)
            return service.validate_quality_gate(
                service.expand_target_dates(
                    exchanges=[exchange] if exchange else None,
                    instrument_ids=[instrument_id] if instrument_id else None,
                    start_date=start_date,
                    end_date=end_date,
                    purpose=purpose,
                    dry_run=dry_run,
                ),
                dry_run=dry_run,
                purpose=purpose,
            )

        return await asyncio.to_thread(_load)

    async def get_research_futures_source_manifests(
        self,
        *,
        enabled_only: bool = False,
    ) -> Dict[str, Any]:
        """List local futures source manifests."""
        storage = self._require_futures_storage()
        rows = await asyncio.to_thread(
            storage.list_source_manifests, enabled_only=enabled_only
        )
        return {"status": "success", "row_count": len(rows), "source_manifests": rows}

    async def get_research_futures_prices(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read local futures price bars for a series."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            series = storage.get_series(series_id)
            if not series:
                return {"status": "not_found", "series_id": series_id, "rows": []}
            rows = storage.get_price_bars(
                series_id,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            return {
                "status": "success",
                "series": series,
                "row_count": len(rows),
                "rows": rows,
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_cycle_diagnostics(
        self,
        series_id: str,
        *,
        as_of_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Read persisted futures cycle diagnostics for a series."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            series = storage.get_series(series_id)
            if not series:
                return {
                    "status": "not_found",
                    "series_id": series_id,
                    "diagnostics": [],
                }
            diagnostics = storage.get_cycle_diagnostics(
                series_id, as_of_date=as_of_date
            )
            return {
                "status": "success" if diagnostics else "empty",
                "series": series,
                "diagnostics": diagnostics,
            }

        return await asyncio.to_thread(_load)

    async def get_research_futures_spreads(
        self,
        *,
        active_only: bool = True,
    ) -> Dict[str, Any]:
        """List local futures spread definitions."""
        storage = self._require_futures_storage()
        definitions = await asyncio.to_thread(
            storage.list_spread_definitions,
            active_only=active_only,
        )
        return {
            "status": "success",
            "spreads": definitions,
        }

    async def get_research_futures_spread_values(
        self,
        spread_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read local futures spread values."""
        storage = self._require_futures_storage()
        rows = await asyncio.to_thread(
            storage.get_spread_values,
            spread_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        return {
            "status": "success" if rows else "empty",
            "spread_id": spread_id,
            "row_count": len(rows),
            "rows": rows,
        }

    async def get_research_company_futures_exposure(
        self,
        instrument_id: str,
    ) -> Dict[str, Any]:
        """Read local futures exposure mappings for a company/instrument."""
        storage = self._require_futures_storage()
        normalized_id = convert_to_database_format(instrument_id)
        load_exposure = self._require_hook("_load_futures_exposure_mappings_for_dcf")

        def _load() -> Dict[str, Any]:
            return load_exposure(
                storage,
                normalized_id,
                industry_membership=None,
            )

        return await asyncio.to_thread(_load)
