"""Financial, shareholder, broker risk-control, valuation, analyst, report,
sentiment, risk-snapshot, and technical-snapshot orchestration service.

Migrates the corresponding sync orchestration methods from ``data_manager.py``
without importing ``data_manager`` or runtime entrypoints.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

from utils.date_utils import get_shanghai_time


class FinancialOrchestrationService:
    """Orchestrates financial, shareholder, valuation, analyst, and snapshot syncs."""

    def __init__(
        self,
        db_ops: Any = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        data_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.data_config = data_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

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
            f"FinancialOrchestrationService missing required hook: {name}"
        )

    async def _ensure_research_job_instrument_master_governance(
        self,
        *,
        exchanges: Optional[List[str]],
        job_name: str,
        job_type: str = "current",
    ) -> Dict[str, Any]:
        hook = self._require_hook("_ensure_research_job_instrument_master_governance")
        return await hook(exchanges=exchanges, job_name=job_name, job_type=job_type)

    def _attach_instrument_master_governance(
        self,
        result: Dict[str, Any],
        governance: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        hook = self.hooks.get("_attach_instrument_master_governance")
        if callable(hook):
            return hook(result, governance)
        if isinstance(result, dict) and governance is not None:
            result["instrument_master_governance"] = governance
        return result

    def _normalize_research_adjustment(self, adjustment: str) -> str:
        hook = self.hooks.get("_normalize_research_adjustment")
        if callable(hook):
            return hook(adjustment)
        normalized = (adjustment or "qfq").lower().strip()
        if normalized in {"qfq", "forward"}:
            return "qfq"
        if normalized in {"hfq", "backward"}:
            return "hfq"
        if normalized == "none":
            return "none"
        raise ValueError("adjust must be one of qfq, hfq, none")

    async def run_financial_summary_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 financial_summary 影子同步。

        该方法只写入 research.db，不影响现有行情库。
        """
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        from research.financial_summary_sync import FinancialSummaryShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="financial_summary_shadow_sync",
        )
        service = FinancialSummaryShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_shareholder_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        write_policy: str = "refresh_all",
    ) -> Dict[str, Any]:
        """运行 shareholders 影子同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("shareholders", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research shareholders module is disabled",
            }

        from research.shareholder_sync import ShareholderShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="shareholder_shadow_sync",
        )
        service = ShareholderShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            write_policy=write_policy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_shareholder_incremental_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages_per_market: Optional[int] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """运行 shareholders 每日增量/变更检查同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("shareholders", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research shareholders module is disabled",
            }

        from research.shareholder_incremental_sync import (
            ShareholderIncrementalSyncService,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="shareholder_incremental_sync",
        )
        service = ShareholderIncrementalSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            lookback_days=lookback_days,
            overlap_days=overlap_days,
            page_size=page_size,
            max_pages_per_market=max_pages_per_market,
            max_candidates=max_candidates,
            pending_recheck_days=pending_recheck_days,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            dry_run=dry_run,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_financial_statements_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        report_periods: Optional[List[str]] = None,
        sync_mode: str = "backfill",
        force_full: bool = False,
    ) -> Dict[str, Any]:
        """运行 financial_statements 影子同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        financial_module_cfg = self.research_config.modules.get(
            "financial_statements", {}
        )
        if not financial_module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research financial_statements module is disabled",
            }

        from research import FinancialStatementsShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="financial_statements_shadow_sync",
        )
        service = FinancialStatementsShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            report_periods=report_periods,
            sync_mode=sync_mode,
            force_full=force_full,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_financial_l1_full_import(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        db_path: Optional[str] = None,
        log_dir: Optional[str] = None,
        limit_per_exchange: Optional[int] = None,
        batch_size: int = 20,
        resume: bool = False,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        financial_disclosure_events_path: Optional[str] = None,
        manifest_only: bool = False,
        start_batch: Optional[int] = None,
        end_batch: Optional[int] = None,
        max_batches: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Run Financial L1 full import through the Python orchestrator."""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }
        if self.research_storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        from research.financial_l1_full_import import (
            DEFAULT_ACCEPTED_SOURCE_GAPS,
            DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES,
            DEFAULT_EXCHANGES,
            DEFAULT_SCHEDULER_LOG_ROOT,
            DEFAULT_SOURCE_ORDER,
            resolve_full_import_log_dir,
            resolve_report_periods,
            run_full_import,
        )
        from research.financial_coverage_audit import (
            DEFAULT_REQUIRED_CANONICAL_FACTS,
        )
        from research.financial_local_core_manifest import (
            load_financial_disclosure_events,
        )
        from research.financial_source_field_mapping import MAPPING_VERSION

        resolved_periods = resolve_report_periods(
            report_periods=",".join(report_periods or []),
            period_window=period_window,
            rolling_quarters=rolling_quarters,
            baseline_report_period=baseline_report_period,
            latest_report_period=latest_report_period,
            optional_anchor_period=None,
            include_optional_anchor=False,
        )
        target_log_dir = resolve_full_import_log_dir(
            log_dir,
            resume=resume,
            root=DEFAULT_SCHEDULER_LOG_ROOT,
            now=get_shanghai_time(),
        )
        if db_path:
            resolved_db_path = db_path
        else:
            from utils.config_manager import config_manager

            resolved_db_path = config_manager.get_database_path("financials")
        return await run_full_import(
            log_dir=target_log_dir,
            db_path=Path(resolved_db_path),
            report_periods=resolved_periods,
            exchanges=exchanges or list(DEFAULT_EXCHANGES),
            limit_per_exchange=limit_per_exchange,
            batch_size=batch_size,
            mapping_version=MAPPING_VERSION,
            source_order=list(DEFAULT_SOURCE_ORDER),
            required_canonical_facts=list(DEFAULT_REQUIRED_CANONICAL_FACTS),
            financial_disclosure_events=load_financial_disclosure_events(
                Path(financial_disclosure_events_path)
                if financial_disclosure_events_path
                else None
            ),
            accepted_source_gap_specs=list(DEFAULT_ACCEPTED_SOURCE_GAPS),
            accepted_source_gap_exchanges=list(DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES),
            continue_on_needs_review=True,
            skip_ready_targets=True,
            request_interval_seconds=request_interval_seconds,
            request_timeout_seconds=request_timeout_seconds,
            instrument_master_governance_enabled=True,
            resume=resume,
            manifest_only=manifest_only,
            start_batch=start_batch,
            end_batch=end_batch,
            max_batches=max_batches,
        )

    async def run_financial_disclosure_incremental_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages_per_market: Optional[int] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        target_symbols: Optional[List[str]] = None,
        announcement_search_key: Optional[str] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        db_path: Optional[str] = None,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Run CNInfo announcement-driven Financial L1 incremental maintenance."""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }
        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }
        financial_module_cfg = self.research_config.modules.get(
            "financial_statements", {}
        )
        if not financial_module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research financial_statements module is disabled",
            }

        from research.financial_disclosure_incremental_sync import (
            FinancialDisclosureIncrementalSyncService,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="financial_disclosure_incremental_sync",
        )
        service = FinancialDisclosureIncrementalSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            lookback_days=lookback_days,
            overlap_days=overlap_days,
            page_size=page_size,
            max_pages_per_market=max_pages_per_market,
            max_candidates=max_candidates,
            pending_recheck_days=pending_recheck_days,
            target_instrument_ids=target_instrument_ids,
            target_symbols=target_symbols,
            announcement_search_key=announcement_search_key,
            report_periods=report_periods,
            period_window=period_window,
            rolling_quarters=rolling_quarters,
            baseline_report_period=baseline_report_period,
            latest_report_period=latest_report_period,
            db_path=db_path,
            request_interval_seconds=request_interval_seconds,
            request_timeout_seconds=request_timeout_seconds,
            dry_run=dry_run,
            reconciliation=False,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_broker_risk_control_incremental_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages: Optional[int] = None,
        per_instrument_page_size: Optional[int] = None,
        per_instrument_max_pages: Optional[int] = None,
        limit_instruments: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        report_period_types: Optional[List[str]] = None,
        source_profile: Optional[str] = None,
        include_standalone_supplement: Optional[bool] = None,
        archive_root: Optional[str] = None,
        dry_run: bool = False,
        scan_only: bool = False,
    ) -> Dict[str, Any]:
        """Run broker regulatory fact maintenance as a financial-data post task."""
        started_at = datetime.now()
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
                "mode": "incremental_update",
            }
        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
                "mode": "incremental_update",
            }
        financial_module_cfg = self.research_config.modules.get(
            "financial_statements", {}
        )
        if not financial_module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research financial_statements module is disabled",
                "mode": "incremental_update",
            }
        broker_cfg = self.research_config.modules.get(
            "broker_risk_control_reports",
            financial_module_cfg.get("broker_risk_control_reports", {}),
        )
        if not broker_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "broker_risk_control_reports module is disabled",
                "mode": "incremental_update",
            }

        incremental_cfg = broker_cfg.get("incremental", {})
        target_exchanges = exchanges or list(
            broker_cfg.get("exchanges")
            or self.research_config.markets
            or ["SSE", "SZSE", "BSE"]
        )
        lookback = int(
            incremental_cfg.get("lookback_days", 14)
            if lookback_days is None
            else lookback_days
        )
        overlap = int(
            incremental_cfg.get("overlap_days", 3)
            if overlap_days is None
            else overlap_days
        )
        as_of = get_shanghai_time().date()
        start = as_of - timedelta(days=max(1, lookback + overlap))
        scan_page_size = int(
            incremental_cfg.get("page_size", 30) if page_size is None else page_size
        )
        scan_max_pages = int(
            incremental_cfg.get("max_pages", 10) if max_pages is None else max_pages
        )
        instrument_page_size = int(
            incremental_cfg.get("per_instrument_page_size", 30)
            if per_instrument_page_size is None
            else per_instrument_page_size
        )
        instrument_max_pages = int(
            incremental_cfg.get("per_instrument_max_pages", 2)
            if per_instrument_max_pages is None
            else per_instrument_max_pages
        )
        target_limit = int(
            incremental_cfg.get("limit_instruments", 0)
            if limit_instruments is None
            else limit_instruments
        )
        periods_window = int(incremental_cfg.get("quarters", 12) or 12)
        selected_source_profile = (
            source_profile
            or broker_cfg.get("source_profile")
            or "broker_annual_report_embedded_risk_control"
        )
        selected_report_period_types = (
            report_period_types
            or incremental_cfg.get("report_period_types")
            or ["annual", "semiannual"]
        )
        selected_archive_root = (
            archive_root
            or broker_cfg.get("storage", {}).get("archive_root")
            or "data/filings/financial_statements/broker_risk_control"
        )
        include_supplement = bool(
            incremental_cfg.get("include_standalone_supplement", False)
            if include_standalone_supplement is None
            else include_standalone_supplement
        )
        tier = str(broker_cfg.get("storage", {}).get("incremental_tier") or "hot")
        asset_access_fn = self._require_hook("_get_announcement_asset_access")
        shared_asset_access = asset_access_fn(initialize_schema=True)

        from research.broker_risk_control_backfill import (
            run_broker_risk_control_backfill,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=target_exchanges,
            job_name="broker_risk_control_incremental_sync",
        )
        result = await asyncio.to_thread(
            run_broker_risk_control_backfill,
            db_ops=self.db_ops,
            storage=storage,
            exchanges=target_exchanges,
            as_of_date=as_of.isoformat(),
            quarters=periods_window,
            start_date=start.isoformat(),
            end_date=as_of.isoformat(),
            limit_instruments=target_limit,
            instrument_ids=instrument_ids,
            write=not dry_run,
            scan_only=scan_only,
            page_size=scan_page_size,
            max_pages=scan_max_pages,
            per_instrument_scan=True,
            per_instrument_page_size=instrument_page_size,
            per_instrument_max_pages=instrument_max_pages,
            report_period_types=selected_report_period_types,
            source_profile=selected_source_profile,
            include_standalone_supplement=include_supplement,
            archive_root=selected_archive_root,
            tier=tier,
            shared_asset_access=shared_asset_access,
        )
        result["mode"] = "incremental_update"
        result["elapsed_seconds"] = round(
            (datetime.now() - started_at).total_seconds(), 3
        )
        result["lookback_days"] = lookback
        result["overlap_days"] = overlap
        return self._attach_instrument_master_governance(result, governance)

    async def run_financial_disclosure_reconciliation_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        target_symbols: Optional[List[str]] = None,
        db_path: Optional[str] = None,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Run bounded Financial L1 reconciliation over configured report periods."""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }
        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }
        module_cfg = self.research_config.modules.get("financial_statements", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research financial_statements module is disabled",
            }

        from research.financial_disclosure_incremental_sync import (
            FinancialDisclosureIncrementalSyncService,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="financial_disclosure_reconciliation_sync",
        )
        service = FinancialDisclosureIncrementalSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            max_candidates=max_candidates,
            pending_recheck_days=pending_recheck_days,
            target_instrument_ids=target_instrument_ids,
            target_symbols=target_symbols,
            report_periods=report_periods,
            period_window=period_window,
            rolling_quarters=rolling_quarters,
            baseline_report_period=baseline_report_period,
            latest_report_period=latest_report_period,
            db_path=db_path,
            request_interval_seconds=request_interval_seconds,
            request_timeout_seconds=request_timeout_seconds,
            dry_run=dry_run,
            reconciliation=True,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_analyst_forecast_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 analyst_forecasts 影子同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("analyst_forecasts", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research analyst_forecasts module is disabled",
            }

        from research.analyst_forecast_sync import AnalystForecastShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="analyst_forecast_shadow_sync",
        )
        service = AnalystForecastShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_research_report_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 research_reports 影子同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("research_reports", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research research_reports module is disabled",
            }

        from research.research_report_sync import ResearchReportShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="research_report_shadow_sync",
        )
        service = ResearchReportShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_sentiment_event_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 sentiment_events 影子同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("sentiment_events", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research sentiment_events module is disabled",
            }

        from research.sentiment_event_sync import SentimentEventShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="sentiment_event_shadow_sync",
        )
        service = SentimentEventShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_valuation_history_rebuild(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        allow_disabled_module: bool = False,
        quote_limit_days: Optional[int] = None,
        window_mode: str = "trading_days",
        write_policy: str = "missing_only",
        progress_log_every: int = 200,
    ) -> Dict[str, Any]:
        """运行 valuation_history 重建。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False) and not allow_disabled_module:
            return {
                "status": "disabled",
                "reason": "research valuation module is disabled",
            }

        from research.valuation_history_sync import ValuationHistoryRebuildService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="valuation_history_rebuild",
            job_type="historical",
        )
        service = ValuationHistoryRebuildService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            target_instrument_ids=target_instrument_ids,
            quote_limit_days=quote_limit_days,
            window_mode=window_mode,
            write_policy=write_policy,
            progress_log_every=progress_log_every,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_valuation_input_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        sync_mode: str = "incremental",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        target_instrument_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """同步 valuation_inputs 所需股本/市值输入。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        from research.valuation_input_sync import ValuationInputSyncService

        normalized_mode = str(sync_mode or "incremental").strip().lower()
        job_type = (
            "historical"
            if normalized_mode in {"full", "backfill", "history", "historical"}
            else "incremental"
        )
        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="valuation_input_sync",
            job_type=job_type,
        )
        service = ValuationInputSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            source=source,
            source_mode=source_mode,
            sync_mode=sync_mode,
            start_date=start_date,
            end_date=end_date,
            target_instrument_ids=target_instrument_ids,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_risk_snapshot_rebuild(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
    ) -> Dict[str, Any]:
        """运行 risk snapshot 重建。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("risk", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research risk module is disabled",
            }

        from research.risk_snapshot_sync import RiskSnapshotRebuildService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="risk_snapshot_rebuild",
        )
        service = RiskSnapshotRebuildService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_technical_snapshot_refresh(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        adjustment: Optional[str] = None,
        period: Optional[str] = None,
    ) -> Dict[str, Any]:
        """运行 technical_indicator_latest 最新快照刷新。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        module_cfg = self.research_config.modules.get("technical", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research technical module is disabled",
            }
        latest_cache_cfg = module_cfg.get("latest_cache", {})
        if not latest_cache_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research technical latest cache is disabled",
            }

        normalized_adjustment = (
            self._normalize_research_adjustment(adjustment)
            if adjustment is not None
            else None
        )
        adjust_quotes = self._require_hook("_apply_research_adjustment")

        from research.technical_snapshot_sync import (
            TechnicalIndicatorLatestRefreshService,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="technical_snapshot_refresh",
        )
        service = TechnicalIndicatorLatestRefreshService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
            adjust_quotes=adjust_quotes,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            adjustment=normalized_adjustment,
            period=period,
        )
        return self._attach_instrument_master_governance(result, governance)
