"""Announcement and shared annual-report asset orchestration service.

Extracted from ``data_manager.py`` without importing ``data_manager``,
``api``, ``scheduler``, ``main``, ``utils.task_manager``, ``scripts``,
``tests``, or ``openspec``.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import time
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from instrument_master_governance import MasterGovernanceRequirement

logger = logging.getLogger("research.announcement_asset_orchestration")


class AnnouncementAssetOrchestrationService:
    """Orchestrate shared annual-report announcement assets and scheduler jobs."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        research_config: Any = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        official_announcement_service_builder: Optional[Callable[[], Any]] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
        on_state_changed: Optional[Callable[["AnnouncementAssetOrchestrationService"], None]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.config = config
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.research_config = research_config
        self._research_storage_provider = research_storage_provider
        self._official_announcement_service_builder = official_announcement_service_builder
        self._hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})
        self._on_state_changed = on_state_changed
        self._announcement_asset_access: Any = None
        self._announcement_asset_access_signature: Optional[Tuple[str, str]] = None
        self._announcement_asset_scheduler_commands: Any = None
        self._announcement_asset_scheduler_commands_signature: Optional[Tuple[str, str]] = None

    def _notify_state_changed(self) -> None:
        if callable(self._on_state_changed):
            self._on_state_changed(self)

    def _hook(self, name: str, fallback: Callable[..., Any]) -> Callable[..., Any]:
        candidate = self._hooks.get(name)
        return candidate if callable(candidate) else fallback

    async def _to_thread(
        self, func: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        runner = self._hooks.get("to_thread")
        if callable(runner):
            return await runner(func, *args, **kwargs)
        return await asyncio.to_thread(func, *args, **kwargs)

    def _build_official_announcement_service(self) -> Any:
        hook = self._hooks.get("build_official_announcement_acquisition_service")
        if callable(hook):
            return hook()
        if callable(self._official_announcement_service_builder):
            return self._official_announcement_service_builder()
        raise RuntimeError("official_announcement_service_builder is unavailable")

    async def _run_master_governance(self, requirements: Any) -> Dict[str, Any]:
        hook = self._hooks.get("run_master_governance")
        if callable(hook):
            return await hook(requirements)
        raise RuntimeError("run_master_governance hook is unavailable")

    def _get_announcement_asset_access(self, *, initialize_schema: bool = False):
        """Return the lazy shared annual-report facade without market activity."""
        from research.announcement_assets import (
            AnnouncementAssetConfig,
            AnnouncementAssetRepository,
            AnnouncementAssetService,
        )
        from research.announcement_assets.access import AnnouncementAssetAccess
        from research.announcements import AnnouncementAttachmentRetriever

        config = AnnouncementAssetConfig.from_research_config(
            self.research_config,
            project_root=Path.cwd(),
        )
        configured_storage = getattr(self.research_config, "storage", None)
        configured_db_path = getattr(configured_storage, "db_path", None)
        if not isinstance(configured_db_path, (str, os.PathLike)):
            raise RuntimeError("research storage database path is unavailable")
        db_path = Path(configured_db_path)
        if not db_path.is_absolute():
            db_path = Path.cwd() / db_path
        signature = (
            str(db_path.resolve(strict=False)),
            config.config_fingerprint,
        )
        if (
            getattr(self, "_announcement_asset_access", None) is None
            or getattr(self, "_announcement_asset_access_signature", None) != signature
        ):
            repository = AnnouncementAssetRepository(db_path)
            if config.enabled:
                acquisition_service = self._build_official_announcement_service()
                bind_routes = self._hook(
                    "_bind_announcement_asset_routes",
                    self._bind_announcement_asset_routes,
                )
                acquisition_service = bind_routes(acquisition_service, config)
                retrieval_configs = {
                    source: {
                        **dict(provider_config),
                        "max_attachment_bytes": config.storage.max_attachment_bytes,
                    }
                    for source, provider_config in (
                        acquisition_service.config.provider_configs.items()
                    )
                }
                attachment_retriever = AnnouncementAttachmentRetriever.from_provider_configs(
                    retrieval_configs
                )
            else:
                # Disabled registration must remain a local-only read facade.
                acquisition_service = None
                attachment_retriever = None
            service = AnnouncementAssetService(
                repository=repository,
                config=config,
                acquisition_service=acquisition_service,
                attachment_retriever=attachment_retriever,
            )
            self._announcement_asset_access = AnnouncementAssetAccess(
                repository=repository,
                config=config,
                service=service,
            )
            self._announcement_asset_access_signature = signature
            self._notify_state_changed()
        if initialize_schema:
            self._announcement_asset_access.repository.initialize_schema()
        return self._announcement_asset_access

    @staticmethod
    def _bind_announcement_asset_routes(acquisition_service: Any, config: Any):
        """Add the asset module's source allowlist without changing other purposes."""
        from research.announcements import AnnouncementRouteConfig

        registry = getattr(acquisition_service, "registry", None)
        acquisition_config = getattr(acquisition_service, "config", None)
        if registry is None or acquisition_config is None:
            return acquisition_service
        routes = {
            purpose: dict(exchange_routes)
            for purpose, exchange_routes in acquisition_config.purpose_routes.items()
        }
        asset_routes: Dict[str, Any] = {}
        source_allowlist = set(config.acquisition.source_routes)
        source_for_exchange = {"SSE": "sse", "SZSE": "szse", "BSE": "bse"}
        for exchange in config.exchanges:
            candidates = (source_for_exchange.get(exchange), "cninfo")
            sources = tuple(
                source
                for source in candidates
                if source
                and source in source_allowlist
                and registry.get(source) is not None
                and registry.require(source).capabilities.supports_instrument_scope
                and exchange in registry.require(source).capabilities.exchanges
                and registry.require(source).capabilities.supports_date_filter
                and registry.require(source).capabilities.supports_category_filter
            )
            if not sources:
                raise RuntimeError("no eligible announcement asset provider route for " + exchange)
            asset_routes[exchange] = AnnouncementRouteConfig(sources=sources)
        routes["official_announcement_assets"] = asset_routes
        acquisition_service.config = replace(acquisition_config, purpose_routes=routes)
        return acquisition_service

    def _get_announcement_asset_scheduler_commands(self, *, initialize_schema: bool = False):
        """Build the one durable command plane used by every runtime adapter."""
        from research.announcement_assets import (
            DAILY_UPDATE_JOB,
            LATEST_BACKFILL_JOB,
            AnnualReportSchedulerCommandService,
        )

        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=initialize_schema)
        signature = (
            str(self._announcement_asset_access_signature),
            access.config.config_fingerprint,
        )
        if (
            getattr(self, "_announcement_asset_scheduler_commands", None) is None
            or getattr(self, "_announcement_asset_scheduler_commands_signature", None)
            != signature
        ):
            runner = self._hook(
                "_run_announcement_asset_operation",
                self._run_announcement_asset_operation,
            )
            runners = {
                job_name: runner
                for job_name in (LATEST_BACKFILL_JOB, DAILY_UPDATE_JOB)
            }
            self._announcement_asset_scheduler_commands = (
                AnnualReportSchedulerCommandService(
                    repository=access.repository,
                    config=access.config,
                    config_version=access.config.config_fingerprint,
                    runners=runners,
                    acquisition_service=access.service.acquisition_service,
                )
            )
            self._announcement_asset_scheduler_commands_signature = signature
            self._notify_state_changed()
        return self._announcement_asset_scheduler_commands

    @staticmethod
    def _announcement_asset_bounded_config(config: Any, operation: Any) -> Any:
        """Apply the accepted command bounds to the actual worker config."""
        accepted = dict(
            operation.scope.get("bounds")
            or operation.progress.get("accepted_bounds")
            or {}
        )
        discovery = replace(
            config.discovery,
            max_pages=int(accepted.get("max_pages", config.discovery.max_pages)),
            max_requests=int(accepted.get("max_requests", config.discovery.max_requests)),
            max_windows=int(accepted.get("max_windows", config.discovery.max_windows)),
            max_instruments=int(
                accepted.get("max_instruments", config.discovery.max_instruments)
            ),
            max_elapsed_seconds=int(
                accepted.get("max_elapsed_seconds", config.discovery.max_elapsed_seconds)
            ),
        )
        acquisition = replace(
            config.acquisition,
            max_task_download_bytes=int(
                accepted.get("max_download_bytes", config.acquisition.max_task_download_bytes)
            ),
        )
        return replace(config, discovery=discovery, acquisition=acquisition)

    @staticmethod
    def _announcement_asset_timestamp(value: Any) -> Optional[str]:
        if value in (None, ""):
            return None
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, date):
            parsed = datetime.combine(value, datetime.min.time())
        else:
            try:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()

    @staticmethod
    def _announcement_asset_master_refresh_evidence(
        *,
        repository: Any,
        config: Any,
    ) -> Optional[Dict[str, Any]]:
        reader = getattr(repository, "list_operational_reports", None)
        if reader is None:
            return None
        reports = reader(
            report_kind="master_data_refresh_evidence",
            scope_key="active_a_share",
            limit=1,
        )
        if not reports:
            return None
        report = reports[0]
        if report.get("config_fingerprint") != config.evidence_fingerprint:
            return None
        payload = report.get("payload")
        return dict(payload) if isinstance(payload, Mapping) else None

    def _refresh_announcement_asset_master_data(
        self,
        *,
        repository: Any,
        config: Any,
        operation_id: str,
    ) -> Dict[str, Any]:
        """Run and persist one authoritative full A-share master refresh."""
        from research.announcement_assets.models import canonical_json

        result = asyncio.run(
            self._run_master_governance(
                [
                    MasterGovernanceRequirement(
                        scope="a_share_stock",
                        exchanges=list(config.exchanges),
                        instrument_types=["stock"],
                        mode="force_refresh",
                        job_name="annual_report_asset_universe_refresh",
                        job_type="current",
                        continue_on_error=False,
                        options={"enrich_from_backup_sources": False},
                    )
                ]
            )
        )
        completed_exchanges = {
            str(item).strip().upper()
            for item in (result.get("summary") or {}).get("exchanges", ())
            if str(item).strip()
        }
        expected_exchanges = {str(item).strip().upper() for item in config.exchanges}
        if (
            str(result.get("status") or "").lower() != "success"
            or completed_exchanges != expected_exchanges
            or result.get("errors")
        ):
            raise RuntimeError("authoritative A-share master refresh is incomplete")
        timestamp_fn = self._hook(
            "_announcement_asset_timestamp",
            self._announcement_asset_timestamp,
        )
        completed_at = timestamp_fn(result.get("finished_at"))
        if completed_at is None:
            raise RuntimeError("authoritative A-share master refresh lacks completion time")
        watermark = hashlib.sha256(
            canonical_json(
                {
                    "schema_version": "announcement_asset_master_refresh.v1",
                    "completed_at": completed_at,
                    "exchanges": sorted(completed_exchanges),
                    "summary": result.get("summary") or {},
                    "source_priority": result.get("source_priority") or [],
                }
            ).encode("utf-8")
        ).hexdigest()
        evidence = {
            "status": "complete",
            "scope": "full_refresh",
            "source": "instrument_master_governance:a_share_stock",
            "watermark": watermark,
            "exchanges": sorted(completed_exchanges),
            "completed_at": completed_at,
        }
        repository.persist_operational_report(
            report_kind="master_data_refresh_evidence",
            schema_version="announcement_asset_master_refresh_evidence.v1",
            config_fingerprint=config.evidence_fingerprint,
            status="complete",
            generated_at=completed_at,
            payload=evidence,
            operation_id=operation_id,
            scope_key="active_a_share",
        )
        return evidence

    def _materialize_announcement_asset_universe(
        self,
        *,
        repository: Any,
        config: Any,
        snapshot_at: str,
    ):
        """Materialize the local A-share master and revalidate a census pair."""
        from research.announcement_assets import (
            EligibilityPolicy,
            ListedSecurityCensusSnapshot,
            pair_with_listed_security_census,
        )
        from research.announcement_assets.models import canonical_json

        reader = getattr(
            self.db_ops,
            "get_research_target_instruments_by_exchange_sync",
            None,
        )
        if reader is None:
            raise RuntimeError("synchronous A-share instrument master is unavailable")
        rows: List[Dict[str, Any]] = []
        counts: Dict[str, int] = {}
        for exchange in config.exchanges:
            exchange_rows = [
                dict(item) for item in reader(exchange, is_active=config.active_only)
            ]
            counts[exchange] = len(exchange_rows)
            rows.extend(exchange_rows)
        source_complete = bool(rows) and all(
            counts.get(exchange, 0) > 0 for exchange in config.exchanges
        )
        evidence_fn = self._hook(
            "_announcement_asset_master_refresh_evidence",
            self._announcement_asset_master_refresh_evidence,
        )
        master_refresh_evidence = evidence_fn(repository=repository, config=config)
        master_last_success_at = (
            None
            if master_refresh_evidence is None
            else str(master_refresh_evidence.get("completed_at") or "") or None
        )
        version_payload = {
            "schema_version": "announcement_asset_local_master.v1",
            "counts": counts,
            "items": sorted(
                (
                    {
                        key: item.get(key)
                        for key in (
                            "instrument_id",
                            "exchange",
                            "type",
                            "currency",
                            "status",
                            "is_active",
                            "listed_date",
                            "delisted_date",
                            "updated_at",
                            "data_version",
                        )
                    }
                    for item in rows
                ),
                key=lambda item: str(item.get("instrument_id") or ""),
            ),
        }
        master_version = hashlib.sha256(
            canonical_json(version_payload).encode("utf-8")
        ).hexdigest()
        policy = EligibilityPolicy(
            policy_version=config.universe_policy_version,
            exchanges=config.exchanges,
            instrument_type=config.instrument_type,
            max_freshness_hours=config.master_data_max_age_hours,
        )
        candidate = policy.materialize(
            rows,
            master_data_version=master_version,
            master_data_last_success_at=master_last_success_at,
            snapshot_at=snapshot_at,
            source_complete=source_complete,
            master_data_refresh_evidence=master_refresh_evidence,
        )
        census_row = repository.get_latest_complete_listed_security_census_snapshot()
        if census_row is None:
            return candidate
        census_payload = census_row.get("instrument_rows") or {}
        census = ListedSecurityCensusSnapshot(
            census_snapshot_id=str(census_row["census_snapshot_id"]),
            source=str(census_row["source"]),
            query_boundary=dict(census_row.get("query_boundary") or {}),
            completeness_watermark=str(census_row["completeness_watermark"]),
            source_version=str(census_row["source_version"]),
            snapshot_at=str(census_row["snapshot_at"]),
            raw_payload_hash=str(census_row["raw_payload_hash"]),
            status=str(census_row["status"]),
            instruments=tuple(census_payload.get("items", ())),
            metadata=dict(census_row.get("metadata") or {}),
            schema_version=str(
                census_row.get("schema_version", "official_listed_security_census.v1")
            ),
        )
        return pair_with_listed_security_census(
            candidate,
            census,
            census_max_age_hours=config.listed_security_census_max_age_hours,
        )

    async def _produce_announcement_asset_listed_security_census(
        self,
        *,
        repository: Any,
        config: Any,
        snapshot_at: str,
        source: Any = None,
    ):
        """Refresh the independent official listed-stock denominator."""
        from data_sources.a_share_official_stock_master import (
            AShareOfficialStockMasterSource,
        )
        from research.announcement_assets import (
            OfficialListedSecurityCensusBuilder,
            OfficialListedSecurityCensusProducer,
        )

        if hasattr(self.config, "get_settings"):
            exchange_official = self.config.get_settings().data_sources.get_provider(
                "exchange_official"
            )
            source_config = (
                exchange_official.model_dump() if exchange_official is not None else {}
            )
        else:
            source_config = dict(
                self.config.get_nested("data_sources_config.exchange_official", {})
                or {}
            )
        owned_source = source is None
        if source is None:
            source = AShareOfficialStockMasterSource(
                "announcement_asset_official_listed_security_census",
                config=source_config,
            )
        boundaries = {
            "SSE": {
                "endpoint": str(
                    source_config.get("sse", {}).get("current_list_url")
                    or "https://query.sse.com.cn/sseQuery/commonQuery.do"
                ),
                "stock_types": list(
                    source_config.get("sse", {}).get("stock_types")
                    or [
                        {"label": "main_board_a", "stock_type": "1"},
                        {"label": "star_market", "stock_type": "8"},
                    ]
                ),
                "company_status": str(
                    source_config.get("sse", {}).get("company_status") or "2,4,5,7,8"
                ),
            },
            "SZSE": {
                "endpoint": str(
                    source_config.get("szse", {}).get("current_list_url")
                    or "https://www.szse.cn/api/report/ShowReport"
                ),
                "catalog_id": str(source_config.get("szse", {}).get("catalog_id") or "1110"),
                "tab_key": str(source_config.get("szse", {}).get("tab_key") or "tab1"),
            },
            "BSE": {
                "endpoint": str(
                    source_config.get("bse", {}).get("current_list_url")
                    or "https://www.bse.cn/nqxxController/nqxxCnzq.do"
                ),
                "typejb": str(source_config.get("bse", {}).get("typejb") or "T"),
                "xxfcbj": str(source_config.get("bse", {}).get("xxfcbj") or "2"),
            },
        }
        try:
            if owned_source:
                await source.initialize()
            census = await OfficialListedSecurityCensusProducer(
                source=source,
                builder=OfficialListedSecurityCensusBuilder(
                    exchanges=tuple(config.exchanges),
                ),
                query_boundaries=boundaries,
            ).produce(snapshot_at=snapshot_at)
            if census.is_complete:
                repository.upsert_listed_security_census_snapshot(census.to_mapping())
            else:
                logger.warning(
                    "[AnnouncementAssets] Official listed-security census is partial; "
                    "retaining the last complete snapshot: errors=%s",
                    census.metadata.get("source_errors", {}),
                )
            return census
        finally:
            if owned_source:
                await source.close()

    def _refresh_announcement_asset_listed_security_census(
        self,
        *,
        repository: Any,
        config: Any,
        snapshot_at: str,
    ) -> None:
        """Run the official census producer from the synchronous worker thread."""
        produce_fn = self._hook(
            "_produce_announcement_asset_listed_security_census",
            self._produce_announcement_asset_listed_security_census,
        )
        try:
            asyncio.run(
                produce_fn(
                    repository=repository,
                    config=config,
                    snapshot_at=snapshot_at,
                )
            )
        except Exception as exc:
            logger.warning(
                "[AnnouncementAssets] Official listed-security census refresh "
                "failed closed: %s",
                exc,
            )

    def _run_announcement_asset_operation(self, operation: Any) -> Any:
        """Execute one already-claimed durable operation with real services."""
        operation_execution_started = time.monotonic()
        from research.announcement_assets import (
            DAILY_UPDATE_JOB,
            LATEST_BACKFILL_JOB,
            AnnouncementAssetService,
            AnnualReportBootstrap,
            AnnualReportDailyUpdater,
        )

        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        bounded_cfg_fn = self._hook(
            "_announcement_asset_bounded_config",
            self._announcement_asset_bounded_config,
        )
        config = bounded_cfg_fn(access.config, operation)
        service = AnnouncementAssetService(
            repository=access.repository,
            config=config,
            acquisition_service=access.service.acquisition_service,
            attachment_retriever=access.service.attachment_retriever,
        )
        scope = dict(operation.scope)
        refresh_master = self._hook(
            "_refresh_announcement_asset_master_data",
            self._refresh_announcement_asset_master_data,
        )
        refresh_census = self._hook(
            "_refresh_announcement_asset_listed_security_census",
            self._refresh_announcement_asset_listed_security_census,
        )
        materialize_universe = self._hook(
            "_materialize_announcement_asset_universe",
            self._materialize_announcement_asset_universe,
        )
        if operation.operation_type == LATEST_BACKFILL_JOB:
            from zoneinfo import ZoneInfo

            from research.announcements import AnnouncementQuery, AnnouncementScope

            as_of_value = scope.get("as_of")
            as_of = (
                date.fromisoformat(str(as_of_value)[:10])
                if as_of_value
                else datetime.now(ZoneInfo(config.timezone)).date()
            )
            refresh_master(
                repository=access.repository,
                config=config,
                operation_id=operation.operation_id,
            )
            refresh_census(
                repository=access.repository,
                config=config,
                snapshot_at=datetime.now(timezone.utc).isoformat(),
            )
            snapshot_at = datetime.now(timezone.utc).isoformat()
            snapshot = materialize_universe(
                repository=access.repository,
                config=config,
                snapshot_at=snapshot_at,
            )

            def repair_missing_instrument(
                instrument_id: str,
                source: str,
                exchange: str,
                start_date: str,
                end_date: str,
                fiscal_year: int,
            ):
                if service.acquisition_service is None:
                    raise RuntimeError("bootstrap targeted-repair service is not configured")
                return service.acquisition_service.acquire(
                    AnnouncementQuery(
                        purpose_key="official_announcement_assets",
                        source=source,
                        scope=AnnouncementScope(
                            exchange=exchange,
                            instrument_id=instrument_id,
                            symbol=instrument_id.split(".", 1)[0],
                            start_date=start_date,
                            end_date=end_date,
                            category="annual_report",
                            page_size=config.discovery.page_size,
                            max_pages=config.discovery.max_pages,
                            preflight_page_bound=True,
                            source_options={"fiscal_year": int(fiscal_year)},
                        ),
                    )
                )

            return AnnualReportBootstrap(
                service=service,
                repository=access.repository,
                config=config,
                acquisition_service=service.acquisition_service,
            ).run(
                snapshot=snapshot,
                as_of=as_of,
                repair=repair_missing_instrument,
                operation_id=operation.operation_id,
                elapsed_seconds_before_run=time.monotonic() - operation_execution_started,
            )
        if operation.operation_type == DAILY_UPDATE_JOB:
            cutoff = scope.get("run_cutoff")
            census_refreshed = False
            master_refreshed = False

            def refresh_universe(refresh_cutoff: str):
                nonlocal census_refreshed, master_refreshed
                if not master_refreshed:
                    refresh_master(
                        repository=access.repository,
                        config=config,
                        operation_id=operation.operation_id,
                    )
                    master_refreshed = True
                if not census_refreshed:
                    refresh_census(
                        repository=access.repository,
                        config=config,
                        snapshot_at=datetime.now(timezone.utc).isoformat(),
                    )
                    census_refreshed = True
                return materialize_universe(
                    repository=access.repository,
                    config=config,
                    snapshot_at=datetime.now(timezone.utc).isoformat(),
                )

            return AnnualReportDailyUpdater(
                service=service,
                repository=access.repository,
                config=config,
                acquisition_service=service.acquisition_service,
            ).run(
                run_cutoff=None if cutoff is None else str(cutoff),
                operation_id=operation.operation_id,
                universe_refresh=refresh_universe,
            )
        raise ValueError("unsupported annual-report asset operation")

    async def _start_and_execute_announcement_asset_job(
        self,
        job_name: str,
        *,
        trigger_kind: str,
        scope: Optional[Mapping[str, Any]] = None,
        bounds: Optional[Mapping[str, int]] = None,
        action_flags: Optional[Mapping[str, bool]] = None,
        principal_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Persist, audit, claim, and execute one shared-asset scheduler job."""
        from research.announcement_assets import (
            DAILY_UPDATE_JOB,
            LATEST_BACKFILL_JOB,
            SCHEDULER_SERVICE_PRINCIPAL,
            AuthorizationBoundaryUnavailable,
            CommandPrincipal,
            daily_schedule_fingerprint,
            latest_backfill_schedule_fingerprint,
        )

        get_commands = self._hook(
            "_get_announcement_asset_scheduler_commands",
            self._get_announcement_asset_scheduler_commands,
        )

        def run() -> Dict[str, Any]:
            commands = get_commands(initialize_schema=False)
            config = commands.config
            if not config.trusted_identity_enabled:
                raise AuthorizationBoundaryUnavailable("authorization_boundary_unavailable")
            if not config.enabled:
                raise RuntimeError("annual-report asset module is disabled")
            normalized_scope = dict(scope or {})
            if job_name == DAILY_UPDATE_JOB:
                from zoneinfo import ZoneInfo

                normalized_scope.setdefault(
                    "run_cutoff",
                    datetime.now(ZoneInfo(config.timezone)).isoformat(),
                )
                normalized_scope.update(
                    {
                        "schedule_timezone": config.timezone,
                        "schedule_cron": config.jobs.daily_cron,
                        "overlap_days": config.discovery.overlap_days,
                        "catch_up_max_days": config.daily_catch_up_max_days,
                        "minimum_runs_per_calendar_day": config.daily_min_runs_per_calendar_day,
                        "cadence_fingerprint": daily_schedule_fingerprint(config),
                    }
                )
            elif job_name == LATEST_BACKFILL_JOB:
                normalized_scope.update(
                    {
                        "manual_only": True,
                        "cron": None,
                        "schedule_timezone": config.timezone,
                        "cadence_fingerprint": latest_backfill_schedule_fingerprint(config),
                    }
                )
            trigger = str(trigger_kind).strip().lower()
            if trigger == "cron":
                effective_principal_id = str(principal_id or "").strip()
                if effective_principal_id != SCHEDULER_SERVICE_PRINCIPAL:
                    raise AuthorizationBoundaryUnavailable(
                        "scheduler_service_identity_unavailable"
                    )
                service_identity = True
            else:
                effective_principal_id = str(principal_id or "").strip()
                if not effective_principal_id:
                    raise AuthorizationBoundaryUnavailable(
                        "manual_operator_identity_unavailable"
                    )
                if effective_principal_id == SCHEDULER_SERVICE_PRINCIPAL:
                    raise AuthorizationBoundaryUnavailable(
                        "scheduler_service_identity_requires_cron"
                    )
                service_identity = False
            principal = CommandPrincipal(
                principal_id=effective_principal_id,
                permissions=frozenset({config.operator_permission}),
                authenticated=True,
                service_identity=service_identity,
            )
            commands.preflight_start(
                job_name,
                principal=principal,
                trigger_kind=trigger_kind,
                scope=normalized_scope,
                bounds=bounds,
                action_flags=action_flags,
            )
            commands.repository.initialize_schema()
            started = commands.start(
                job_name,
                principal=principal,
                trigger_kind=trigger_kind,
                scope=normalized_scope,
                bounds=bounds,
                action_flags=action_flags,
            )
            completed = commands.execute(started.run_id, principal=principal)
            return {
                "schema_version": "annual_report_asset_job_execution.v1",
                "run_id": completed.operation_id,
                "job_name": completed.operation_type,
                "status": completed.status.value,
                "stage": None if completed.stage is None else completed.stage.value,
                "outcome": None if completed.outcome is None else completed.outcome.value,
                "attempt": completed.attempt,
                "reused": started.reused,
                "progress": dict(completed.progress),
                "diagnostics": dict(completed.diagnostics),
                "config_version": started.config_version,
            }

        return await self._to_thread(run)

    async def run_annual_report_asset_latest_backfill(
        self,
        *,
        as_of: Optional[str] = None,
        bounds: Optional[Mapping[str, int]] = None,
        trigger_kind: str = "manual",
        principal_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        from research.announcement_assets import LATEST_BACKFILL_JOB

        scope = {} if as_of is None else {"as_of": str(as_of)}
        start_job = self._hook(
            "_start_and_execute_announcement_asset_job",
            self._start_and_execute_announcement_asset_job,
        )
        return await start_job(
            LATEST_BACKFILL_JOB,
            trigger_kind=trigger_kind,
            scope=scope,
            bounds=bounds,
            principal_id=principal_id,
        )

    async def run_annual_report_asset_daily_update(
        self,
        *,
        run_cutoff: Optional[str] = None,
        bounds: Optional[Mapping[str, int]] = None,
        trigger_kind: str = "cron",
        expected_schedule: Optional[Mapping[str, Any]] = None,
        principal_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        from research.announcement_assets import DAILY_UPDATE_JOB

        get_commands = self._hook(
            "_get_announcement_asset_scheduler_commands",
            self._get_announcement_asset_scheduler_commands,
        )
        commands = get_commands(initialize_schema=False)
        config = commands.config
        expected = dict(expected_schedule or {})
        actual = {
            "timezone": config.timezone,
            "overlap_days": config.discovery.overlap_days,
            "catch_up_max_days": config.daily_catch_up_max_days,
            "minimum_runs_per_calendar_day": config.daily_min_runs_per_calendar_day,
            "universe_refresh_cadence": config.universe_refresh_cadence,
        }
        mismatches = {
            key: {"expected": value, "configured": actual.get(key)}
            for key, value in expected.items()
            if value is not None and value != actual.get(key)
        }
        if mismatches:
            raise ValueError(f"annual-report daily schedule mismatch: {mismatches}")
        scope = {} if run_cutoff is None else {"run_cutoff": str(run_cutoff)}
        start_job = self._hook(
            "_start_and_execute_announcement_asset_job",
            self._start_and_execute_announcement_asset_job,
        )
        return await start_job(
            DAILY_UPDATE_JOB,
            trigger_kind=trigger_kind,
            scope=scope,
            bounds=bounds,
            principal_id=principal_id,
        )

    async def list_shared_annual_report_assets(
        self,
        *,
        instrument_id: Optional[str] = None,
        fiscal_year: Optional[int] = None,
        source: Optional[str] = None,
        source_announcement_id: Optional[str] = None,
        integrity: Optional[str] = None,
        acquisition_status: Optional[str] = None,
        effective_state: Optional[str] = None,
        asset_availability: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """List shared annual-report assets with a zero-network local read."""
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return {"items": [], "returned": 0, "limit": limit, "offset": offset}
        return await self._to_thread(
            access.list_assets,
            instrument_id=instrument_id,
            fiscal_year=fiscal_year,
            source=source,
            source_announcement_id=source_announcement_id,
            integrity=integrity,
            acquisition_status=acquisition_status,
            effective_state=effective_state,
            asset_availability=asset_availability,
            limit=limit,
            offset=offset,
        )

    async def get_shared_annual_report_asset(
        self,
        instrument_id: str,
        *,
        fiscal_year: Optional[int] = None,
        knowledge_cutoff: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return the shared effective asset without provider or file writes."""
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return None
        return await self._to_thread(
            access.get_effective_asset,
            instrument_id,
            fiscal_year=fiscal_year,
            knowledge_cutoff=knowledge_cutoff,
        )

    async def ensure_shared_annual_report(self, request: Any) -> Dict[str, Any]:
        """Run a bounded local-first ensure and return its durable projection."""
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=True)
        return await self._to_thread(access.ensure, request)

    async def get_shared_annual_report_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str,
    ) -> Optional[Dict[str, Any]]:
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return None
        return await self._to_thread(
            access.get_asset_request,
            asset_request_id,
            principal=principal,
        )

    async def cancel_shared_annual_report_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str,
    ) -> Dict[str, Any]:
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=True)
        return await self._to_thread(
            access.cancel_asset_request,
            asset_request_id,
            principal=principal,
        )

    async def get_shared_annual_report_readiness(
        self,
        *,
        operator: bool = False,
    ) -> Dict[str, Any]:
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return {
                "status": "not_initialized",
                "ready_for_reads": True,
                "ready_for_daily": False,
                "ready_for_deletion": False,
                "blockers": ["catalog_not_initialized"],
                "warnings": [],
                "summary": {},
                "operator_diagnostics": {} if operator else None,
            }
        return await self._to_thread(access.readiness, operator=operator)

    async def get_shared_annual_report_content(
        self,
        asset_id: str,
        *,
        audit_access: bool = False,
    ) -> Dict[str, Any]:
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            raise FileNotFoundError("annual-report catalog is not initialized")
        return await self._to_thread(
            access.content_handle,
            asset_id,
            audit_access=audit_access,
        )

    async def get_shared_annual_report_exact_observation_content(
        self,
        request: Any,
        *,
        authorized_internal: bool = False,
        audit_access: bool = False,
    ) -> Dict[str, Any]:
        """Open one retained exact observation through the non-public lease path."""
        if not authorized_internal:
            raise PermissionError("exact annual-report content is internal-only")
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            raise FileNotFoundError("annual-report catalog is not initialized")
        return await self._to_thread(
            access.exact_observation_handle,
            request,
            authorized=True,
            audit_access=audit_access,
        )

    async def resume_shared_annual_report_pending_work(
        self,
        *,
        limit: int = 100,
    ) -> Dict[str, Any]:
        """Explicitly recover durable asset acquisition work after restart."""
        bounded_limit = max(1, min(int(limit), 1000))
        get_access = self._hook(
            "_get_announcement_asset_access",
            self._get_announcement_asset_access,
        )
        access = get_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return {"asset_operation_ids": [], "resumed": 0}
        asset_operation_ids = await self._to_thread(
            access.service.resume_pending_ensure_operations,
            limit=bounded_limit,
        )
        return {
            "asset_operation_ids": list(asset_operation_ids),
            "resumed": len(asset_operation_ids),
        }
