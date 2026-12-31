"""Unified corporate-action observation, daily discovery & maintenance facade.

Consolidates Wave 1B extracted services behind a single DI-friendly facade:
- ``corporate_actions.cninfo_backfill`` (backfill, BSE refresh, Eastmoney & scan)
- ``corporate_actions.special_action_discovery`` (special-action effective-date discovery)
- ``corporate_actions.cninfo_daily_discovery`` (daily candidates & announcement activity)
- ``corporate_actions.cninfo_daily_anomalies`` (structured & XD/XR anomaly governance)
- ``corporate_actions.cninfo_daily_maintenance`` (CNInfo-primary daily maintenance)
- ``corporate_actions.validation_service`` (read-only corporate-action validation)
- ``corporate_actions.tdx_xdxr_observation`` (TDX XDXR history backfill & reconciliation)
- ``corporate_actions.state_machine`` (observation-stage transition audit trail)
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union

from corporate_actions import (
    cninfo_backfill as _cninfo_backfill,
    cninfo_daily_anomalies as _cninfo_daily_anomalies,
    cninfo_daily_discovery as _cninfo_daily_discovery,
    cninfo_daily_maintenance as _cninfo_daily_maintenance,
    special_action_discovery as _special_action_discovery,
    tdx_xdxr_observation as _tdx_xdxr_observation,
    validation_service as _validation_service,
)
from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import (
    build_tdx_raw_event_row,
    corporate_action_report_periods,
    date_from_any,
    date_text,
)
from corporate_actions.state_machine import CorporateActionStateMachine

logger = logging.getLogger("quote_system.corporate_actions.observation_service")


class CorporateActionObservationService:
    """Unified facade for corporate-action observation and daily maintenance."""

    def __init__(
        self,
        *,
        db_ops: Any = None,
        source_factory: Any = None,
        config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        research_config: Optional[Mapping[str, Any]] = None,
        read_service: Any = None,
        factor_service: Any = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        official_announcement_service_builder: Optional[Callable[..., Any]] = None,
        llm_client_provider: Optional[Callable[[], Any]] = None,
        merge_promoted_target_runner: Optional[Callable[..., Any]] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.source_factory = source_factory
        self.config = config
        self.data_config: Mapping[str, Any] = (
            data_config if data_config is not None else {}
        )
        self.research_config: Mapping[str, Any] = (
            research_config if research_config is not None else {}
        )
        self.read_service = read_service
        self.factor_service = factor_service
        self.state_machine: CorporateActionStateMachine = (
            state_machine if state_machine is not None else CorporateActionStateMachine()
        )
        self._research_storage_provider = research_storage_provider
        self._official_announcement_service_builder = (
            official_announcement_service_builder
        )
        self._llm_client_provider = llm_client_provider
        self._merge_promoted_target_runner = merge_promoted_target_runner
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    # ------------------------------------------------------------------
    # State machine & hook helpers
    # ------------------------------------------------------------------

    def _record_observation_stage(
        self,
        reason: str,
        *,
        candidate_key: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.state_machine.record_transition(
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.OBSERVATION,
            candidate_key=candidate_key,
            reason=reason,
            metadata=metadata,
        )

    def observation_audit_trail(
        self,
        *,
        candidate_key: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Return serialized lifecycle audit entries recorded on the state machine."""
        return self.state_machine.audit_trail(candidate_key=candidate_key)

    def _get_hook(self, name: str) -> Optional[Callable[..., Any]]:
        hook = self.hooks.get(name)
        return hook if callable(hook) else None

    @staticmethod
    def _date_from_any(value: Any) -> Optional[date]:
        return date_from_any(value)

    @staticmethod
    def _date_text(value: Any) -> Optional[str]:
        return date_text(value)

    @staticmethod
    def _corporate_action_report_periods(
        start_date: date,
        end_date: date,
    ) -> List[str]:
        return corporate_action_report_periods(start_date, end_date)

    @staticmethod
    def _build_tdx_raw_event_row(
        instrument_id: str,
        event: Mapping[str, Any],
    ) -> Optional[Dict[str, Any]]:
        return build_tdx_raw_event_row(instrument_id, event)

    # ------------------------------------------------------------------
    # Dependency bridge helpers (overridable via DI callbacks or hooks)
    # ------------------------------------------------------------------

    def _initialize_research_storage(self, *, read_only: bool = False) -> None:
        hook = self._get_hook("initialize_research_storage")
        if hook is not None:
            hook(read_only=read_only)
            return
        raise RuntimeError("research storage initializer is not configured")

    def _require_research_storage(self, *, initialize_if_missing: bool = False) -> Any:
        if self._research_storage_provider is not None:
            storage = self._research_storage_provider()
            if storage is None and initialize_if_missing:
                init_hook = self._get_hook("initialize_research_storage")
                if init_hook is not None:
                    init_hook()
                    storage = self._research_storage_provider()
            if storage is not None:
                return storage
        hook = self._get_hook("require_research_storage")
        if hook is not None:
            storage = hook()
            if storage is not None:
                return storage
        raise RuntimeError("research storage provider is not configured")

    def _build_official_announcement_acquisition_service(
        self,
        *,
        request_timeout_seconds: Optional[float] = None,
        request_interval_seconds: Optional[float] = None,
    ) -> Any:
        if self._official_announcement_service_builder is not None:
            return self._official_announcement_service_builder(
                request_timeout_seconds=request_timeout_seconds,
                request_interval_seconds=request_interval_seconds,
            )
        hook = self._get_hook("build_official_announcement_acquisition_service")
        if hook is not None:
            return hook(
                request_timeout_seconds=request_timeout_seconds,
                request_interval_seconds=request_interval_seconds,
            )
        from research.announcements import (
            AnnouncementAcquisitionService,
            load_announcement_acquisition_config,
        )
        from research.providers.registry import OfficialAnnouncementProviderRegistry

        acquisition_config = load_announcement_acquisition_config(
            self.research_config
        )
        if request_timeout_seconds is None and request_interval_seconds is None:
            registry = OfficialAnnouncementProviderRegistry(
                research_config=self.research_config
            )
        else:
            provider_overrides: Dict[str, Dict[str, Any]] = {}
            for source, configured in acquisition_config.provider_configs.items():
                source_config = dict(configured or {})
                if request_timeout_seconds is not None:
                    source_config["request_timeout_seconds"] = max(
                        1.0, float(request_timeout_seconds)
                    )
                if request_interval_seconds is not None:
                    source_config["request_interval_seconds"] = max(
                        0.0, float(request_interval_seconds)
                    )
                provider_overrides[source] = source_config
            registry = OfficialAnnouncementProviderRegistry(
                research_config=self.research_config,
                provider_config_overrides=provider_overrides,
            )
        return AnnouncementAcquisitionService(
            registry=registry,
            config=acquisition_config,
        )

    def _get_or_create_llm_client(self) -> Any:
        if self._llm_client_provider is not None:
            return self._llm_client_provider()
        hook = self._get_hook("get_or_create_llm_client")
        if hook is not None:
            return hook()
        raise RuntimeError("llm client provider is not configured")

    async def _ensure_source_factory(self) -> Any:
        provider = self._get_hook("source_factory_provider")
        if provider is not None:
            factory = provider()
            if factory is not None:
                self.source_factory = factory
                return factory
        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory

            self.source_factory = await get_data_source_factory(self.db_ops)
        return self.source_factory

    def _effective_adjustment_factor_governance(
        self,
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        hook = self._get_hook("effective_adjustment_factor_governance")
        if hook is not None:
            return hook()
        if self.factor_service is not None:
            return self.factor_service.effective_adjustment_factor_governance()
        if self.read_service is not None:
            return self.read_service.effective_adjustment_factor_governance()
        governance = dict(
            self.data_config.get("adjustment_factor_governance") or {}
        )
        return governance, {"source": "configured_default", "error": None}

    async def _canonical_predecessor_readiness(
        self,
        required_through: Optional[date],
        *,
        exchanges: Sequence[str],
        instrument_ids: Sequence[str],
        source_completeness: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        hook = self._get_hook("canonical_predecessor_readiness")
        if hook is not None:
            return await hook(
                required_through,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_completeness=source_completeness,
            )
        if self.factor_service is not None:
            return await self.factor_service.canonical_predecessor_readiness(
                required_through,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_completeness=source_completeness,
            )
        raise RuntimeError("factor_service is not configured for predecessor readiness")

    async def rebuild_cninfo_primary_adjustment_factors(
        self,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        hook = self._get_hook("rebuild_cninfo_primary_adjustment_factors")
        if hook is not None:
            return await hook(**kwargs)
        if self.factor_service is not None:
            return await self.factor_service.rebuild_cninfo_primary_adjustment_factors(
                **kwargs
            )
        raise RuntimeError("factor_service is not configured for factor rebuild")

    def invalidate_factor_cache(self, instrument_id: Optional[str] = None) -> None:
        hook = self._get_hook("invalidate_factor_cache")
        if hook is not None:
            hook(instrument_id)
            return
        if self.factor_service is not None:
            self.factor_service.invalidate_factor_cache(instrument_id)
            return
        if self.read_service is not None:
            self.read_service.invalidate_factor_cache(instrument_id)

    async def _merge_promoted_canonical_target(
        self,
        *,
        active_canonical_version: str,
        staging_version: str,
        canonical_scope_ids: Sequence[str],
    ) -> Dict[str, Any]:
        if self._merge_promoted_target_runner is not None:
            return await self._merge_promoted_target_runner(
                active_canonical_version=active_canonical_version,
                staging_version=staging_version,
                canonical_scope_ids=canonical_scope_ids,
            )
        hook = self._get_hook("merge_promoted_canonical_target")
        if hook is not None:
            return await hook(
                active_canonical_version=active_canonical_version,
                staging_version=staging_version,
                canonical_scope_ids=canonical_scope_ids,
            )
        return await self.db_ops.merge_canonical_adjustment_factor_subset(
            staging_series_version=staging_version,
            target_series_version=active_canonical_version,
            expected_instrument_ids=canonical_scope_ids,
        )

    async def analyze_cninfo_corporate_action_candidates(
        self,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        hook = self._get_hook("analyze_cninfo_corporate_action_candidates")
        if hook is not None:
            return await hook(**kwargs)
        raise RuntimeError(
            "analyze_cninfo_corporate_action_candidates hook is not configured"
        )

    async def filter_repair_universe(
        self,
        raw_instruments: List[Dict[str, Any]],
        *,
        start_date: date,
        end_date: date,
        mode: str = "historical_backfill",
        instrument_ids: Optional[List[str]] = None,
        override_lifecycle_filter: bool = False,
        limit: Optional[int] = None,
        dry_run: bool = False,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        hook = self._get_hook("filter_repair_universe")
        if hook is not None:
            return await hook(
                raw_instruments,
                start_date=start_date,
                end_date=end_date,
                mode=mode,
                instrument_ids=instrument_ids,
                override_lifecycle_filter=override_lifecycle_filter,
                limit=limit,
                dry_run=dry_run,
            )
        filtered = list(raw_instruments or [])
        if instrument_ids:
            requested = {str(item).strip() for item in instrument_ids if str(item).strip()}
            filtered = [
                item for item in filtered
                if str(item.get("instrument_id") or "").strip() in requested
            ]
        if limit is not None:
            filtered = filtered[: max(0, int(limit))]
        return filtered, {
            "mode": mode,
            "input_count": len(raw_instruments or []),
            "eligible_count": len(filtered),
            "fallback_filter": True,
        }

    # ------------------------------------------------------------------
    # CNInfo & BSE backfill / announcement helpers
    # ------------------------------------------------------------------

    def _persist_corporate_action_announcement_governance(
        self,
        *,
        route_result: Any,
        instrument_id: str,
        symbol: str,
        ingestion_run_id: int,
        business_run_id: str,
        selection_metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, int]:
        hook = self._get_hook("persist_corporate_action_announcement_governance")
        if hook is not None:
            return hook(
                route_result=route_result,
                instrument_id=instrument_id,
                symbol=symbol,
                ingestion_run_id=ingestion_run_id,
                business_run_id=business_run_id,
                selection_metadata=selection_metadata,
            )
        return _cninfo_backfill.persist_corporate_action_announcement_governance(
            self,
            route_result=route_result,
            instrument_id=instrument_id,
            symbol=symbol,
            ingestion_run_id=ingestion_run_id,
            business_run_id=business_run_id,
            selection_metadata=selection_metadata,
        )

    async def backfill_a_share_cninfo_corporate_actions(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        scopes: Optional[List[str]] = None,
        endpoint_targets: Optional[Sequence[Mapping[str, Any]]] = None,
        dry_run: bool = True,
        resume: bool = True,
        chunk_size: int = 50,
        request_interval_seconds: float = 1.0,
        per_instrument_timeout_sec: int = 60,
        checkpoint_id: Optional[str] = None,
        active_only: bool = False,
    ) -> Dict[str, Any]:
        """Backfill isolated official CNInfo dividend and allotment evidence."""
        self._record_observation_stage(
            "backfill_a_share_cninfo_corporate_actions",
            metadata={"dry_run": bool(dry_run), "exchanges": list(exchanges or [])},
        )
        hook = self._get_hook("backfill_a_share_cninfo_corporate_actions")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                scopes=scopes,
                endpoint_targets=endpoint_targets,
                dry_run=dry_run,
                resume=resume,
                chunk_size=chunk_size,
                request_interval_seconds=request_interval_seconds,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
                checkpoint_id=checkpoint_id,
                active_only=active_only,
            )
        return await _cninfo_backfill.backfill_a_share_cninfo_corporate_actions(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            scopes=scopes,
            endpoint_targets=endpoint_targets,
            dry_run=dry_run,
            resume=resume,
            chunk_size=chunk_size,
            request_interval_seconds=request_interval_seconds,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            checkpoint_id=checkpoint_id,
            active_only=active_only,
        )

    async def _refresh_bse_official_recent_corporate_actions(
        self,
        *,
        active_instruments: Sequence[Mapping[str, Any]],
        start_date: date,
        end_date: date,
        page_size: int,
        max_pages: int,
        request_interval_seconds: float,
        request_timeout_seconds: float,
    ) -> Dict[str, Any]:
        hook = self._get_hook("refresh_bse_official_recent_corporate_actions")
        if hook is not None:
            return await hook(
                active_instruments=active_instruments,
                start_date=start_date,
                end_date=end_date,
                page_size=page_size,
                max_pages=max_pages,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
            )
        return await _cninfo_backfill.refresh_bse_official_recent_corporate_actions(
            self,
            active_instruments=active_instruments,
            start_date=start_date,
            end_date=end_date,
            page_size=page_size,
            max_pages=max_pages,
            request_interval_seconds=request_interval_seconds,
            request_timeout_seconds=request_timeout_seconds,
        )

    async def _fetch_eastmoney_corporate_action_rows(
        self,
        *,
        start_date: date,
        end_date: date,
        target_symbols: Set[str],
        per_period_timeout_sec: int,
    ) -> Dict[str, Any]:
        hook = self._get_hook("fetch_eastmoney_corporate_action_rows")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                target_symbols=target_symbols,
                per_period_timeout_sec=per_period_timeout_sec,
            )
        return await _cninfo_backfill.fetch_eastmoney_corporate_action_rows(
            self,
            start_date=start_date,
            end_date=end_date,
            target_symbols=target_symbols,
            per_period_timeout_sec=per_period_timeout_sec,
        )

    async def _scan_official_corporate_action_announcements(
        self,
        *,
        instrument_ids: List[str],
        start_date: date,
        end_date: date,
        per_instrument_timeout_sec: int,
    ) -> Dict[str, Any]:
        hook = self._get_hook("scan_official_corporate_action_announcements")
        if hook is not None:
            return await hook(
                instrument_ids=instrument_ids,
                start_date=start_date,
                end_date=end_date,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
            )
        return await _cninfo_backfill.scan_official_corporate_action_announcements(
            self,
            instrument_ids=instrument_ids,
            start_date=start_date,
            end_date=end_date,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
        )

    # ------------------------------------------------------------------
    # Special-action effective-date discovery
    # ------------------------------------------------------------------

    async def discover_cninfo_special_action_effective_dates(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        dry_run: bool = True,
        max_events: int = 500,
        target_offset: int = 0,
        window_before_days: int = 30,
        window_after_days: int = 30,
        max_window_days: int = 180,
        max_anchor_gap_days: int = 60,
        page_size: int = 30,
        max_pages: int = 5,
        request_interval_seconds: float = 0.5,
        per_event_timeout_sec: int = 60,
        classify_titles_with_llm: bool = False,
        title_classification_profile: str = "corporate_action_title_classification",
        title_max_titles_per_request: int = 80,
        title_max_concurrency: int = 50,
        title_llm_client: Optional[Any] = None,
        reuse_existing_title_classifications: bool = False,
        on_event_ready: Optional[Callable[[Dict[str, Any]], Any]] = None,
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Discover candidate official documents for unresolved special actions."""
        single_key = (
            source_event_keys[0]
            if source_event_keys and len(source_event_keys) == 1
            else None
        )
        self._record_observation_stage(
            "discover_cninfo_special_action_effective_dates",
            candidate_key=single_key,
            metadata={"dry_run": bool(dry_run)},
        )
        hook = self._get_hook("discover_cninfo_special_action_effective_dates")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_event_keys=source_event_keys,
                dry_run=dry_run,
                max_events=max_events,
                target_offset=target_offset,
                window_before_days=window_before_days,
                window_after_days=window_after_days,
                max_window_days=max_window_days,
                max_anchor_gap_days=max_anchor_gap_days,
                page_size=page_size,
                max_pages=max_pages,
                request_interval_seconds=request_interval_seconds,
                per_event_timeout_sec=per_event_timeout_sec,
                classify_titles_with_llm=classify_titles_with_llm,
                title_classification_profile=title_classification_profile,
                title_max_titles_per_request=title_max_titles_per_request,
                title_max_concurrency=title_max_concurrency,
                title_llm_client=title_llm_client,
                reuse_existing_title_classifications=reuse_existing_title_classifications,
                on_event_ready=on_event_ready,
                sample_limit=sample_limit,
            )
        return await _special_action_discovery.discover_cninfo_special_action_effective_dates(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            source_event_keys=source_event_keys,
            dry_run=dry_run,
            max_events=max_events,
            target_offset=target_offset,
            window_before_days=window_before_days,
            window_after_days=window_after_days,
            max_window_days=max_window_days,
            max_anchor_gap_days=max_anchor_gap_days,
            page_size=page_size,
            max_pages=max_pages,
            request_interval_seconds=request_interval_seconds,
            per_event_timeout_sec=per_event_timeout_sec,
            classify_titles_with_llm=classify_titles_with_llm,
            title_classification_profile=title_classification_profile,
            title_max_titles_per_request=title_max_titles_per_request,
            title_max_concurrency=title_max_concurrency,
            title_llm_client=title_llm_client,
            reuse_existing_title_classifications=reuse_existing_title_classifications,
            on_event_ready=on_event_ready,
            sample_limit=sample_limit,
        )

    # ------------------------------------------------------------------
    # CNInfo daily discovery & announcement governance
    # ------------------------------------------------------------------

    async def _load_cninfo_daily_retry_instrument_ids(
        self,
        instrument_ids: List[str],
    ) -> Dict[str, List[str]]:
        hook = self._get_hook("load_cninfo_daily_retry_instrument_ids")
        if hook is not None:
            return await hook(instrument_ids)
        return await _cninfo_daily_discovery.load_cninfo_daily_retry_instrument_ids(
            self,
            instrument_ids,
        )

    async def _load_cninfo_daily_event_instrument_ids(
        self,
        instrument_ids: List[str],
        *,
        start_date: date,
        end_date: date,
    ) -> Dict[str, List[str]]:
        hook = self._get_hook("load_cninfo_daily_event_instrument_ids")
        if hook is not None:
            return await hook(
                instrument_ids,
                start_date=start_date,
                end_date=end_date,
            )
        return await _cninfo_daily_discovery.load_cninfo_daily_event_instrument_ids(
            self,
            instrument_ids,
            start_date=start_date,
            end_date=end_date,
        )

    async def _load_daily_factor_cutoff_deferred_instrument_ids(
        self,
        instrument_ids: List[str],
        *,
        cutoff_date: date,
        end_date: date,
    ) -> List[str]:
        hook = self._get_hook("load_daily_factor_cutoff_deferred_instrument_ids")
        if hook is not None:
            return await hook(
                instrument_ids,
                cutoff_date=cutoff_date,
                end_date=end_date,
            )
        return await _cninfo_daily_discovery.load_daily_factor_cutoff_deferred_instrument_ids(
            self,
            instrument_ids,
            cutoff_date=cutoff_date,
            end_date=end_date,
        )

    async def _scan_cninfo_daily_announcement_activity(
        self,
        *,
        active_instruments: Dict[str, Dict[str, str]],
        exchanges: List[str],
        start_date: date,
        end_date: date,
        run_at: Optional[datetime] = None,
        overlap_days: int,
        page_size: int,
        max_pages: int,
        request_interval_seconds: float,
        resume_from_watermark: bool = True,
    ) -> Dict[str, Any]:
        hook = self._get_hook("scan_cninfo_daily_announcement_activity")
        if hook is not None:
            return await hook(
                active_instruments=active_instruments,
                exchanges=exchanges,
                start_date=start_date,
                end_date=end_date,
                run_at=run_at,
                overlap_days=overlap_days,
                page_size=page_size,
                max_pages=max_pages,
                request_interval_seconds=request_interval_seconds,
                resume_from_watermark=resume_from_watermark,
            )
        return await _cninfo_daily_discovery.scan_cninfo_daily_announcement_activity(
            self,
            active_instruments=active_instruments,
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
            run_at=run_at,
            overlap_days=overlap_days,
            page_size=page_size,
            max_pages=max_pages,
            request_interval_seconds=request_interval_seconds,
            resume_from_watermark=resume_from_watermark,
        )

    def _persist_cninfo_daily_announcement_activity(
        self,
        discovery: Dict[str, Any],
        *,
        pending_candidate_ids: List[str],
        pending_candidate_reasons: Optional[Mapping[str, str]] = None,
        pending_special_announcements_by_instrument: Optional[
            Mapping[str, Sequence[Mapping[str, Any]]]
        ] = None,
        pending_semantic_event_keys_by_instrument: Optional[
            Mapping[str, Sequence[str]]
        ] = None,
        announcement_xdxr_cases: Optional[Sequence[Mapping[str, Any]]] = None,
        pending_factor_instrument_ids: Optional[List[str]] = None,
        active_instruments: Dict[str, Dict[str, str]],
    ) -> Dict[str, int]:
        hook = self._get_hook("persist_cninfo_daily_announcement_activity")
        if hook is not None:
            return hook(
                discovery,
                pending_candidate_ids=pending_candidate_ids,
                pending_candidate_reasons=pending_candidate_reasons,
                pending_special_announcements_by_instrument=pending_special_announcements_by_instrument,
                pending_semantic_event_keys_by_instrument=pending_semantic_event_keys_by_instrument,
                announcement_xdxr_cases=announcement_xdxr_cases,
                pending_factor_instrument_ids=pending_factor_instrument_ids,
                active_instruments=active_instruments,
            )
        return _cninfo_daily_discovery.persist_cninfo_daily_announcement_activity(
            self,
            discovery,
            pending_candidate_ids=pending_candidate_ids,
            pending_candidate_reasons=pending_candidate_reasons,
            pending_special_announcements_by_instrument=pending_special_announcements_by_instrument,
            pending_semantic_event_keys_by_instrument=pending_semantic_event_keys_by_instrument,
            announcement_xdxr_cases=announcement_xdxr_cases,
            pending_factor_instrument_ids=pending_factor_instrument_ids,
            active_instruments=active_instruments,
        )

    async def discover_a_share_cninfo_daily_candidates(
        self,
        *,
        active_instruments: List[Dict[str, Any]],
        exchanges: List[str],
        start_date: date,
        end_date: date,
        explicit_instrument_ids: Optional[List[str]] = None,
        announcement_start_date: Optional[date] = None,
        announcement_run_at: Optional[datetime] = None,
        announcement_resume_from_watermark: bool = True,
        announcement_overlap_days: int = 3,
        announcement_page_size: int = 30,
        announcement_max_pages: int = 60,
        event_lookahead_days: int = 14,
        candidate_limit: int = 1000,
        safety_sweep_size: int = 100,
        request_interval_seconds: float = 0.5,
    ) -> Dict[str, Any]:
        """Build a bounded, auditable CNInfo daily refresh universe."""
        self._record_observation_stage(
            "discover_a_share_cninfo_daily_candidates",
            metadata={"exchanges": list(exchanges or [])},
        )
        hook = self._get_hook("discover_a_share_cninfo_daily_candidates")
        if hook is not None:
            return await hook(
                active_instruments=active_instruments,
                exchanges=exchanges,
                start_date=start_date,
                end_date=end_date,
                explicit_instrument_ids=explicit_instrument_ids,
                announcement_start_date=announcement_start_date,
                announcement_run_at=announcement_run_at,
                announcement_resume_from_watermark=announcement_resume_from_watermark,
                announcement_overlap_days=announcement_overlap_days,
                announcement_page_size=announcement_page_size,
                announcement_max_pages=announcement_max_pages,
                event_lookahead_days=event_lookahead_days,
                candidate_limit=candidate_limit,
                safety_sweep_size=safety_sweep_size,
                request_interval_seconds=request_interval_seconds,
            )
        return await _cninfo_daily_discovery.discover_a_share_cninfo_daily_candidates(
            self,
            active_instruments=active_instruments,
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
            explicit_instrument_ids=explicit_instrument_ids,
            announcement_start_date=announcement_start_date,
            announcement_run_at=announcement_run_at,
            announcement_resume_from_watermark=announcement_resume_from_watermark,
            announcement_overlap_days=announcement_overlap_days,
            announcement_page_size=announcement_page_size,
            announcement_max_pages=announcement_max_pages,
            event_lookahead_days=event_lookahead_days,
            candidate_limit=candidate_limit,
            safety_sweep_size=safety_sweep_size,
            request_interval_seconds=request_interval_seconds,
        )

    async def _load_cninfo_daily_semantic_events(
        self,
        source_event_keys: List[str],
    ) -> List[Dict[str, Any]]:
        hook = self._get_hook("load_cninfo_daily_semantic_events")
        if hook is not None:
            return await hook(source_event_keys)
        return await _cninfo_daily_discovery.load_cninfo_daily_semantic_events(
            self,
            source_event_keys,
        )

    # ------------------------------------------------------------------
    # CNInfo daily anomaly governance
    # ------------------------------------------------------------------

    async def _govern_cninfo_daily_anomalies(
        self,
        *,
        start_date: date,
        end_date: date,
        exchanges: List[str],
        cninfo_result: Mapping[str, Any],
        announcement_governance_context: Optional[Mapping[str, Any]],
        rebuild_result: Mapping[str, Any],
        enabled: bool,
        max_events: int,
        profile: str,
        verifier_profile: str = "corporate_action_semantic_verification",
        download_documents: bool,
        run_ocr: bool,
        auto_promote_validated: bool,
        title_max_concurrency: int,
        pipeline_mode: str,
        pipeline_llm_concurrency: int,
        pipeline_download_concurrency: int,
        pipeline_document_parse_concurrency: int,
        pipeline_progress_interval_seconds: float,
        tdx_result: Optional[Mapping[str, Any]] = None,
        announcement_xdxr_llm_mode: str = "disabled",
        announcement_xdxr_llm_profile: str = "semantic_extraction",
        announcement_xdxr_llm_requests_per_minute: int = 0,
        announcement_xdxr_low_likelihood: float = 0.15,
        announcement_xdxr_high_likelihood: float = 0.80,
        announcement_xdxr_confidence_floor: float = 0.70,
        announcement_xdxr_max_cases: int = 20,
        announcement_xdxr_max_announcements_per_case: int = 5,
    ) -> Dict[str, Any]:
        hook = self._get_hook("govern_cninfo_daily_anomalies")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                cninfo_result=cninfo_result,
                announcement_governance_context=announcement_governance_context,
                rebuild_result=rebuild_result,
                enabled=enabled,
                max_events=max_events,
                profile=profile,
                verifier_profile=verifier_profile,
                download_documents=download_documents,
                run_ocr=run_ocr,
                auto_promote_validated=auto_promote_validated,
                title_max_concurrency=title_max_concurrency,
                pipeline_mode=pipeline_mode,
                pipeline_llm_concurrency=pipeline_llm_concurrency,
                pipeline_download_concurrency=pipeline_download_concurrency,
                pipeline_document_parse_concurrency=pipeline_document_parse_concurrency,
                pipeline_progress_interval_seconds=pipeline_progress_interval_seconds,
                tdx_result=tdx_result,
                announcement_xdxr_llm_mode=announcement_xdxr_llm_mode,
                announcement_xdxr_llm_profile=announcement_xdxr_llm_profile,
                announcement_xdxr_llm_requests_per_minute=announcement_xdxr_llm_requests_per_minute,
                announcement_xdxr_low_likelihood=announcement_xdxr_low_likelihood,
                announcement_xdxr_high_likelihood=announcement_xdxr_high_likelihood,
                announcement_xdxr_confidence_floor=announcement_xdxr_confidence_floor,
                announcement_xdxr_max_cases=announcement_xdxr_max_cases,
                announcement_xdxr_max_announcements_per_case=announcement_xdxr_max_announcements_per_case,
            )
        return await _cninfo_daily_anomalies.govern_cninfo_daily_anomalies(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            cninfo_result=cninfo_result,
            announcement_governance_context=announcement_governance_context,
            rebuild_result=rebuild_result,
            enabled=enabled,
            max_events=max_events,
            profile=profile,
            verifier_profile=verifier_profile,
            download_documents=download_documents,
            run_ocr=run_ocr,
            auto_promote_validated=auto_promote_validated,
            title_max_concurrency=title_max_concurrency,
            pipeline_mode=pipeline_mode,
            pipeline_llm_concurrency=pipeline_llm_concurrency,
            pipeline_download_concurrency=pipeline_download_concurrency,
            pipeline_document_parse_concurrency=pipeline_document_parse_concurrency,
            pipeline_progress_interval_seconds=pipeline_progress_interval_seconds,
            tdx_result=tdx_result,
            announcement_xdxr_llm_mode=announcement_xdxr_llm_mode,
            announcement_xdxr_llm_profile=announcement_xdxr_llm_profile,
            announcement_xdxr_llm_requests_per_minute=announcement_xdxr_llm_requests_per_minute,
            announcement_xdxr_low_likelihood=announcement_xdxr_low_likelihood,
            announcement_xdxr_high_likelihood=announcement_xdxr_high_likelihood,
            announcement_xdxr_confidence_floor=announcement_xdxr_confidence_floor,
            announcement_xdxr_max_cases=announcement_xdxr_max_cases,
            announcement_xdxr_max_announcements_per_case=announcement_xdxr_max_announcements_per_case,
        )

    async def _govern_cninfo_daily_structured_anomalies(
        self,
        *,
        start_date: date,
        end_date: date,
        exchanges: List[str],
        cninfo_result: Mapping[str, Any],
        announcement_governance_context: Optional[Mapping[str, Any]],
        rebuild_result: Mapping[str, Any],
        enabled: bool,
        max_events: int,
        profile: str,
        verifier_profile: str = "corporate_action_semantic_verification",
        download_documents: bool,
        run_ocr: bool,
        auto_promote_validated: bool,
        title_max_concurrency: int,
        pipeline_mode: str,
        pipeline_llm_concurrency: int,
        pipeline_download_concurrency: int,
        pipeline_document_parse_concurrency: int,
        pipeline_progress_interval_seconds: float,
    ) -> Dict[str, Any]:
        hook = self._get_hook("govern_cninfo_daily_structured_anomalies")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                cninfo_result=cninfo_result,
                announcement_governance_context=announcement_governance_context,
                rebuild_result=rebuild_result,
                enabled=enabled,
                max_events=max_events,
                profile=profile,
                verifier_profile=verifier_profile,
                download_documents=download_documents,
                run_ocr=run_ocr,
                auto_promote_validated=auto_promote_validated,
                title_max_concurrency=title_max_concurrency,
                pipeline_mode=pipeline_mode,
                pipeline_llm_concurrency=pipeline_llm_concurrency,
                pipeline_download_concurrency=pipeline_download_concurrency,
                pipeline_document_parse_concurrency=pipeline_document_parse_concurrency,
                pipeline_progress_interval_seconds=pipeline_progress_interval_seconds,
            )
        return await _cninfo_daily_anomalies.govern_cninfo_daily_structured_anomalies(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            cninfo_result=cninfo_result,
            announcement_governance_context=announcement_governance_context,
            rebuild_result=rebuild_result,
            enabled=enabled,
            max_events=max_events,
            profile=profile,
            verifier_profile=verifier_profile,
            download_documents=download_documents,
            run_ocr=run_ocr,
            auto_promote_validated=auto_promote_validated,
            title_max_concurrency=title_max_concurrency,
            pipeline_mode=pipeline_mode,
            pipeline_llm_concurrency=pipeline_llm_concurrency,
            pipeline_download_concurrency=pipeline_download_concurrency,
            pipeline_document_parse_concurrency=pipeline_document_parse_concurrency,
            pipeline_progress_interval_seconds=pipeline_progress_interval_seconds,
        )

    # ------------------------------------------------------------------
    # CNInfo-primary daily maintenance
    # ------------------------------------------------------------------

    async def maintain_a_share_cninfo_primary_factors(
        self,
        *,
        start_date: Optional[Union[str, date, datetime]] = None,
        end_date: Optional[Union[str, date, datetime]] = None,
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        rolling_days: int = 7,
        announcement_schedule_mode: str = "trading_day",
        announcement_overlap_days: int = 0,
        announcement_page_size: int = 30,
        announcement_max_pages: int = 60,
        event_lookahead_days: int = 14,
        candidate_limit: int = 1000,
        safety_sweep_size: int = 100,
        tdx_refresh_mode: str = "targeted",
        tdx_rotating_sample_size: int = 100,
        request_interval_seconds: float = 0.5,
        per_instrument_timeout_sec: int = 60,
        build_canonical: bool = False,
        maintain_promoted_canonical: bool = True,
        series_version: str = "a_share_cninfo_primary_v1",
        anomaly_llm_enabled: bool = True,
        anomaly_llm_max_events: int = 50,
        anomaly_llm_profile: str = "semantic_extraction",
        anomaly_llm_verifier_profile: str = (
            "corporate_action_semantic_verification"
        ),
        anomaly_llm_download_documents: bool = True,
        anomaly_llm_run_ocr: bool = False,
        anomaly_llm_auto_promote_validated: bool = True,
        anomaly_llm_title_max_concurrency: int = 50,
        anomaly_llm_pipeline_mode: str = "async",
        anomaly_llm_pipeline_llm_concurrency: int = 50,
        anomaly_llm_pipeline_download_concurrency: int = 8,
        anomaly_llm_pipeline_document_parse_concurrency: int = 8,
        anomaly_llm_pipeline_progress_interval_seconds: float = 30.0,
        announcement_xdxr_llm_mode: str = "disabled",
        announcement_xdxr_llm_profile: str = "semantic_extraction",
        announcement_xdxr_llm_requests_per_minute: int = 0,
        announcement_xdxr_low_likelihood: float = 0.15,
        announcement_xdxr_high_likelihood: float = 0.80,
        announcement_xdxr_confidence_floor: float = 0.70,
        announcement_xdxr_max_cases: int = 20,
        announcement_xdxr_max_announcements_per_case: int = 5,
    ) -> Dict[str, Any]:
        """Incrementally refresh events and rebuild only affected factor paths."""
        self._record_observation_stage(
            "maintain_a_share_cninfo_primary_factors",
            metadata={
                "exchanges": list(exchanges or []),
                "announcement_xdxr_llm_mode": str(announcement_xdxr_llm_mode),
                "series_version": series_version,
            },
        )
        return await _cninfo_daily_maintenance.maintain_a_share_cninfo_primary_factors(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            rolling_days=rolling_days,
            announcement_schedule_mode=announcement_schedule_mode,
            announcement_overlap_days=announcement_overlap_days,
            announcement_page_size=announcement_page_size,
            announcement_max_pages=announcement_max_pages,
            event_lookahead_days=event_lookahead_days,
            candidate_limit=candidate_limit,
            safety_sweep_size=safety_sweep_size,
            tdx_refresh_mode=tdx_refresh_mode,
            tdx_rotating_sample_size=tdx_rotating_sample_size,
            request_interval_seconds=request_interval_seconds,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            build_canonical=build_canonical,
            maintain_promoted_canonical=maintain_promoted_canonical,
            series_version=series_version,
            anomaly_llm_enabled=anomaly_llm_enabled,
            anomaly_llm_max_events=anomaly_llm_max_events,
            anomaly_llm_profile=anomaly_llm_profile,
            anomaly_llm_verifier_profile=anomaly_llm_verifier_profile,
            anomaly_llm_download_documents=anomaly_llm_download_documents,
            anomaly_llm_run_ocr=anomaly_llm_run_ocr,
            anomaly_llm_auto_promote_validated=anomaly_llm_auto_promote_validated,
            anomaly_llm_title_max_concurrency=anomaly_llm_title_max_concurrency,
            anomaly_llm_pipeline_mode=anomaly_llm_pipeline_mode,
            anomaly_llm_pipeline_llm_concurrency=anomaly_llm_pipeline_llm_concurrency,
            anomaly_llm_pipeline_download_concurrency=anomaly_llm_pipeline_download_concurrency,
            anomaly_llm_pipeline_document_parse_concurrency=anomaly_llm_pipeline_document_parse_concurrency,
            anomaly_llm_pipeline_progress_interval_seconds=anomaly_llm_pipeline_progress_interval_seconds,
            announcement_xdxr_llm_mode=announcement_xdxr_llm_mode,
            announcement_xdxr_llm_profile=announcement_xdxr_llm_profile,
            announcement_xdxr_llm_requests_per_minute=announcement_xdxr_llm_requests_per_minute,
            announcement_xdxr_low_likelihood=announcement_xdxr_low_likelihood,
            announcement_xdxr_high_likelihood=announcement_xdxr_high_likelihood,
            announcement_xdxr_confidence_floor=announcement_xdxr_confidence_floor,
            announcement_xdxr_max_cases=announcement_xdxr_max_cases,
            announcement_xdxr_max_announcements_per_case=announcement_xdxr_max_announcements_per_case,
        )

    # ------------------------------------------------------------------
    # Read-only validation
    # ------------------------------------------------------------------

    async def validate_a_share_corporate_actions(
        self,
        *,
        start_date: date,
        end_date: date,
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        reference_sources: Optional[List[str]] = None,
        scan_official_announcements: bool = True,
        official_sample_limit: int = 50,
        official_lookback_years: int = 3,
        field_tolerance: float = 0.0001,
        acceptable_cumulative_error_pct: float = 0.1,
        warning_cumulative_error_pct: float = 0.5,
        per_source_timeout_sec: int = 60,
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Run read-only event, official-evidence, and cumulative validation."""
        self._record_observation_stage(
            "validate_a_share_corporate_actions",
            metadata={"exchanges": list(exchanges or [])},
        )
        hook = self._get_hook("validate_a_share_corporate_actions")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                reference_sources=reference_sources,
                scan_official_announcements=scan_official_announcements,
                official_sample_limit=official_sample_limit,
                official_lookback_years=official_lookback_years,
                field_tolerance=field_tolerance,
                acceptable_cumulative_error_pct=acceptable_cumulative_error_pct,
                warning_cumulative_error_pct=warning_cumulative_error_pct,
                per_source_timeout_sec=per_source_timeout_sec,
                sample_limit=sample_limit,
            )
        return await _validation_service.validate_a_share_corporate_actions(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            reference_sources=reference_sources,
            scan_official_announcements=scan_official_announcements,
            official_sample_limit=official_sample_limit,
            official_lookback_years=official_lookback_years,
            field_tolerance=field_tolerance,
            acceptable_cumulative_error_pct=acceptable_cumulative_error_pct,
            warning_cumulative_error_pct=warning_cumulative_error_pct,
            per_source_timeout_sec=per_source_timeout_sec,
            sample_limit=sample_limit,
        )

    # ------------------------------------------------------------------
    # TDX XDXR history observation & reconciliation
    # ------------------------------------------------------------------

    async def reconcile_tdx_xdxr_history(
        self,
        *,
        start_date: date,
        end_date: date,
        instrument_ids: List[str],
        reference_sources: Optional[List[str]] = None,
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Reconcile TDX actions with independent cumulative-factor evidence."""
        self._record_observation_stage(
            "reconcile_tdx_xdxr_history",
            metadata={"instrument_count": len(instrument_ids or [])},
        )
        hook = self._get_hook("reconcile_tdx_xdxr_history")
        if hook is not None:
            return await hook(
                start_date=start_date,
                end_date=end_date,
                instrument_ids=instrument_ids,
                reference_sources=reference_sources,
                sample_limit=sample_limit,
            )
        return await _tdx_xdxr_observation.reconcile_tdx_xdxr_history(
            self,
            start_date=start_date,
            end_date=end_date,
            instrument_ids=instrument_ids,
            reference_sources=reference_sources,
            sample_limit=sample_limit,
        )

    async def backfill_tdx_xdxr_history(
        self,
        exchanges: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        instrument_ids: Optional[List[str]] = None,
        instrument_date_ranges: Optional[Dict[str, Dict[str, Any]]] = None,
        limit: Optional[int] = None,
        derive_factors: bool = True,
        repair_universe_mode: str = "historical_backfill",
        override_lifecycle_filter: bool = False,
        per_instrument_timeout_sec: Optional[int] = 30,
        progress_log_every: int = 200,
        dry_run: bool = False,
        *,
        xdxr_client: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Backfill raw TDX XDXR history without dropping uncomputable events."""
        self._record_observation_stage(
            "backfill_tdx_xdxr_history",
            metadata={"dry_run": bool(dry_run), "exchanges": list(exchanges or [])},
        )
        hook = self._get_hook("backfill_tdx_xdxr_history")
        if hook is not None:
            return await hook(
                exchanges=exchanges,
                start_date=start_date,
                end_date=end_date,
                instrument_ids=instrument_ids,
                instrument_date_ranges=instrument_date_ranges,
                limit=limit,
                derive_factors=derive_factors,
                repair_universe_mode=repair_universe_mode,
                override_lifecycle_filter=override_lifecycle_filter,
                per_instrument_timeout_sec=per_instrument_timeout_sec,
                progress_log_every=progress_log_every,
                dry_run=dry_run,
                xdxr_client=xdxr_client,
            )
        return await _tdx_xdxr_observation.backfill_tdx_xdxr_history(
            self,
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
            instrument_ids=instrument_ids,
            instrument_date_ranges=instrument_date_ranges,
            limit=limit,
            derive_factors=derive_factors,
            repair_universe_mode=repair_universe_mode,
            override_lifecycle_filter=override_lifecycle_filter,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            progress_log_every=progress_log_every,
            dry_run=dry_run,
            xdxr_client=xdxr_client,
        )


__all__ = ["CorporateActionObservationService"]
