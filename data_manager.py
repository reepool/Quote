"""
Data Manager for the quote system.
Provides high-level data management operations with comprehensive features including
trading calendar integration, data quality assessment, and gap detection.
"""

from __future__ import annotations

# Proxy patch bootstrap is invoked lazily during data-source initialization
# (not at module import time) to keep cold imports side-effect free.

import asyncio
from bisect import bisect_right
from collections import Counter, defaultdict
from copy import deepcopy
import hashlib
import inspect
import json
import math
import os
import re
import sqlite3
import time
from calendar import monthrange
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)
from datetime import datetime, date, timedelta, timezone
from dataclasses import asdict, dataclass, field, replace

import pandas as pd

from utils import dm_logger, config_manager, log_execution, LogContext
# 直接导入代码转换工具，避免依赖问题
from utils.code_utils import convert_to_database_format
from database.operations import (
    DatabaseOperations,
    GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
)
from database.models import Instrument, DailyQuote, TradingCalendar, DataUpdateInfo, GapSkipDB
# Note: get_data_source_factory will be imported dynamically to avoid circular import
from utils.date_utils import DateUtils, get_shanghai_time
from utils.validation import DataValidator
from utils.cache import cache_manager
from data_sources.corporate_action_validation import (
    compare_cumulative_factor_paths,
    match_official_announcement_evidence,
    normalize_official_implementation_announcements,
    normalize_eastmoney_events,
    normalize_tdx_events,
    reconcile_event_fields,
)
from research.empty_support import (
    EMPTY_PLACEHOLDER_MODE,
    EMPTY_PLACEHOLDER_REASON,
    EMPTY_PLACEHOLDER_SOURCE,
    allows_optional_empty_exchange,
    get_optional_empty_exchanges,
)
from research.shareholder_snapshot_policy import actual_shareholder_coverage_scope
from research.financial_statement_profile import resolve_financial_statement_profile
from research.financial_source_field_mapping import MAPPING_VERSION as FINANCIAL_MAPPING_VERSION
from research.financial_industry_fact_packs import (
    INDUSTRY_FACT_PACK_VERSION,
    build_industry_pack_payload,
    get_local_core_industry_canonical_facts,
)
from instrument_master_governance import (
    AShareIndexPolicy,
    AShareStockPolicy,
    HKEXInstrumentPolicy,
    MasterGovernanceOrchestrator,
    MasterGovernanceRequirement,
    PolicyRegistry,
    SUPPORTED_MODES_BY_SCOPE,
)

SINA_FACTOR_SNAPSHOT_SERIES = "sina_hfq_factor_snapshot_v1"
SINA_FACTOR_SOURCE_PROFILE = "sina_hfq_factor"
SINA_FACTOR_STATUS_SOURCE = "sina_hfq_factor"


from quote_maintenance.models import DataGapInfo, DownloadProgress


class DataManager:
    """标准数据管理器"""

    def __init__(self):
        self.config = config_manager
        self.research_config = self.config.get_research_config()
        self.telegram_enabled = self.config.get_nested('telegram_config.enabled', False)
        self.data_config = self.config.get_nested('data_config', {})
        self.download_chunk_days = self.data_config.get('download_chunk_days', 7)
        self.progress_file = os.path.join(self.data_config.get('data_dir', 'data'), 'download_progress.json')
        self.progress: DownloadProgress = DownloadProgress()
        self.is_running = False
        self._initialized = False
        self._init_components: Set[str] = set()

        # 使用统一的数据库操作实例（不重复初始化）
        from database import db_ops
        self.db_ops = db_ops
        self.source_factory = None
        self.research_storage = None
        self.futures_storage = None
        self.fx_storage = None
        self.special_commodity_storage = None
        self._llm_client = None

        # 复权因子内存缓存: {dataset/version/instrument: (timestamp, bundle)}
        # TTL = 1 小时, 适用于 API 高频查询场景
        self._factor_cache: Dict[str, tuple] = {}
        self._FACTOR_CACHE_TTL: float = 3600.0  # 秒
        self._factor_activation_signature: Optional[
            Tuple[bool, Optional[int], Optional[int]]
        ] = None
        self._factor_activation = None
        self._factor_activation_error: Optional[str] = None
        # Serialize canonical promotion and targeted daily merges in-process.
        # The database layer also performs a target-generation compare-and-swap
        # so a second process cannot silently overwrite a newer promotion.
        self._canonical_mutation_lock = asyncio.Lock()
        self._dcf_run_cache: Dict[str, Dict[str, Any]] = {}
        self._announcement_asset_access = None
        self._announcement_asset_access_signature: Optional[Tuple[str, str]] = None
        self._announcement_asset_scheduler_commands = None
        self._announcement_asset_scheduler_commands_signature: Optional[
            Tuple[str, str]
        ] = None

    def refresh_runtime_config(self) -> None:
        """Refresh config references cached on the long-lived DataManager."""
        self.research_config = self.config.get_research_config()
        self.telegram_enabled = self.config.get_nested('telegram_config.enabled', False)
        self.data_config = self.config.get_nested('data_config', {})
        self.download_chunk_days = self.data_config.get('download_chunk_days', 7)
        self.progress_file = os.path.join(
            self.data_config.get('data_dir', 'data'),
            'download_progress.json',
        )
        self._factor_activation_signature = None
        self._factor_activation = None
        self._factor_activation_error = None
        self._announcement_asset_access = None
        self._announcement_asset_access_signature = None
        self._announcement_asset_scheduler_commands = None
        self._announcement_asset_scheduler_commands_signature = None
        self.invalidate_factor_cache()

    @staticmethod
    def _ca_overrides(target: Any, *pairs: Tuple[str, str]) -> Dict[str, Any]:
        """Collect instance-level monkeypatch overrides (never class forwarders)."""
        inst = getattr(target, "__dict__", {})
        return {hk: inst[dm_k] for dm_k, hk in pairs if dm_k in inst and callable(inst[dm_k])}

    @staticmethod
    def _resolve_ca_service(target: Any, prop_name: str) -> Any:
        return getattr(target, prop_name) if isinstance(target, DataManager) else getattr(DataManager, prop_name).fget(target)

    @staticmethod
    def _set_factor_activation(target: Any, sig: Any, act: Any, err: Any) -> None:
        target._factor_activation_signature, target._factor_activation, target._factor_activation_error = sig, act, err

    @property
    def corporate_action_read_service(self):
        """Lazy CorporateActionReadService sharing factor cache and activation state."""
        from corporate_actions import CorporateActionReadService
        inst = getattr(self, "__dict__", {})
        cache = inst.setdefault("_factor_cache", {})
        svc = inst.get("_corporate_action_read_service")
        if svc is None:
            svc = CorporateActionReadService(
                db_ops=getattr(self, "db_ops", None),
                data_config=getattr(self, "data_config", None) or {},
                factor_cache=cache,
                ttl_seconds=float(getattr(self, "_FACTOR_CACHE_TTL", 3600.0)),
            )
            inst["_corporate_action_read_service"] = svc
        svc.db_ops = getattr(self, "db_ops", None)
        svc.data_config = getattr(self, "data_config", None) or {}
        svc._factor_cache = cache
        svc._FACTOR_CACHE_TTL = float(getattr(self, "_FACTOR_CACHE_TTL", 3600.0))
        svc._activation_loader = inst.get("_effective_adjustment_factor_governance")
        svc._cache_invalidator = inst.get("invalidate_factor_cache") if "invalidate_factor_cache" in inst else None
        svc._on_activation_state_changed = lambda sig, act, err: DataManager._set_factor_activation(self, sig, act, err)
        svc._factor_activation_signature = inst.get("_factor_activation_signature")
        svc._factor_activation = inst.get("_factor_activation")
        svc._factor_activation_error = inst.get("_factor_activation_error")
        return svc

    @property
    def adjustment_factor_service(self):
        """Lazy AdjustmentFactorService wired to live DataManager state & overrides."""
        from corporate_actions import AdjustmentFactorService
        inst = getattr(self, "__dict__", {})
        return AdjustmentFactorService(
            db_ops=getattr(self, "db_ops", None),
            source_factory=getattr(self, "source_factory", None),
            config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {},
            research_config=getattr(self, "research_config", None) or {},
            read_service=DataManager._resolve_ca_service(self, "corporate_action_read_service"),
            cache_invalidator=inst.get("invalidate_factor_cache"),
            batch_sync_runner=inst.get("_batch_sync_adjustment_factors"),
            persist_batch_runner=inst.get("_persist_adjustment_factor_batch"),
            ex_dividend_query_runner=inst.get("_query_ex_dividend_symbols"),
            ex_dividend_normalizer=inst.get("_normalize_ex_dividend_discovery"),
            target_dates_builder=inst.get("_build_factor_target_dates"),
            source_factory_provider=lambda: getattr(self, "source_factory", None),
        )

    @property
    def canonical_promotion_service(self):
        """Lazy CanonicalPromotionService serialized on DataManager's mutation lock."""
        from corporate_actions import CanonicalPromotionService
        inst = getattr(self, "__dict__", {})
        lock = inst.get("_canonical_mutation_lock")
        if lock is None:
            lock = asyncio.Lock()
            inst["_canonical_mutation_lock"] = lock
        return CanonicalPromotionService(
            db_ops=getattr(self, "db_ops", None),
            read_service=DataManager._resolve_ca_service(self, "corporate_action_read_service"),
            effective_governance_getter=inst.get("_effective_adjustment_factor_governance"),
            cache_invalidator=inst.get("invalidate_factor_cache"),
            activation_signature_resetter=lambda: setattr(self, "_factor_activation_signature", None),
            canonical_mutation_lock=lock,
            data_config=getattr(self, "data_config", None) or {},
        )

    @property
    def corporate_action_review_service(self):
        """Lazy CorporateActionReviewService with instance-only override hooks."""
        from corporate_actions import CorporateActionReviewService
        inst = getattr(self, "__dict__", {})
        hooks = DataManager._ca_overrides(
            self,
            ("_assert_current_cninfo_corporate_action_identity", "assert_current_cninfo_corporate_action_identity"),
            ("assert_current_cninfo_corporate_action_identity", "assert_current_cninfo_corporate_action_identity"),
            ("_load_cninfo_resolution_governance_inventory", "load_cninfo_resolution_governance_inventory"),
            ("load_cninfo_resolution_governance_inventory", "load_cninfo_resolution_governance_inventory"),
            ("review_cninfo_corporate_action_resolution", "review_cninfo_corporate_action_resolution"),
        )
        return CorporateActionReviewService(
            db_ops=getattr(self, "db_ops", None),
            hooks=hooks,
            assert_current_identity=inst.get("_assert_current_cninfo_corporate_action_identity")
            or (lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._assert_current_cninfo_corporate_action_identity(**kw)),
            load_governance_inventory=inst.get("_load_cninfo_resolution_governance_inventory")
            or (lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_resolution_service").load_cninfo_resolution_governance_inventory(**kw)),
        )

    @property
    def corporate_action_resolution_service(self):
        """Lazy CorporateActionResolutionService wired to sibling services & overrides."""
        from corporate_actions import CorporateActionResolutionService
        inst = getattr(self, "__dict__", {})
        hooks = DataManager._ca_overrides(
            self, ("_review_cninfo_asymmetric_passthrough_batch", "review_cninfo_asymmetric_passthrough_batch"),
            ("_review_cninfo_tdx_asymmetric_match_batch", "review_cninfo_tdx_asymmetric_match_batch"),
            ("review_cninfo_corporate_action_resolution", "review_cninfo_corporate_action_resolution"),
            ("discover_cninfo_special_action_effective_dates", "discover_cninfo_special_action_effective_dates"),
            ("rebuild_cninfo_primary_adjustment_factors", "rebuild_cninfo_primary_adjustment_factors"),
            ("_load_cninfo_resolution_governance_inventory", "load_cninfo_resolution_governance_inventory"),
            ("analyze_cninfo_corporate_action_candidates", "analyze_cninfo_corporate_action_candidates"),
            ("_assert_current_cninfo_corporate_action_identity", "_assert_current_cninfo_corporate_action_identity"),
            ("_maybe_auto_promote_cninfo_analysis", "_maybe_auto_promote_cninfo_analysis"),
            ("_revalidate_resumable_cninfo_analysis", "_revalidate_resumable_cninfo_analysis"),
            ("_persist_revalidated_cninfo_analysis", "_persist_revalidated_cninfo_analysis"),
            ("_run_cninfo_candidate_resolution_pipeline", "_run_cninfo_candidate_resolution_pipeline"),
            ("research_storage_provider", "research_storage_provider"), ("llm_client_provider", "llm_client_provider"),
            ("official_announcement_service_builder", "official_announcement_service_builder"), ("cninfo_document_service_cls", "cninfo_document_service_cls"),
        )
        return CorporateActionResolutionService(
            db_ops=getattr(self, "db_ops", None), config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {}, research_config=getattr(self, "research_config", None) or {},
            llm_client_provider=inst.get("_get_or_create_llm_client") or getattr(self, "_get_or_create_llm_client", None),
            official_announcement_service_builder=inst.get("_build_official_announcement_acquisition_service") or getattr(self, "_build_official_announcement_acquisition_service", None),
            asymmetric_passthrough_batch_runner=inst.get("_review_cninfo_asymmetric_passthrough_batch")
            or (lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_review_service")._review_cninfo_asymmetric_passthrough_batch(**kw)),
            tdx_asymmetric_match_batch_runner=inst.get("_review_cninfo_tdx_asymmetric_match_batch")
            or (lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_review_service")._review_cninfo_tdx_asymmetric_match_batch(**kw)),
            review_resolution_runner=inst.get("review_cninfo_corporate_action_resolution")
            or (lambda payload: DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_corporate_action_resolution(payload)),
            discovery_runner=inst.get("discover_cninfo_special_action_effective_dates")
            or (lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_observation_service").discover_cninfo_special_action_effective_dates(**kw)),
            factor_rebuilder=inst.get("rebuild_cninfo_primary_adjustment_factors")
            or (lambda **kw: DataManager._resolve_ca_service(self, "adjustment_factor_service").rebuild_cninfo_primary_adjustment_factors(**kw)),
            research_storage_provider=lambda: getattr(self, "research_storage", None), hooks=hooks,
        )

    @property
    def corporate_action_observation_service(self):
        """Lazy CorporateActionObservationService wired to sibling services & overrides."""
        from corporate_actions import CorporateActionObservationService
        inst = getattr(self, "__dict__", {})
        hooks = DataManager._ca_overrides(self, *[
            (n, n.lstrip("_") if n.startswith("_") else n) for n in (
                "analyze_cninfo_corporate_action_candidates", "backfill_a_share_cninfo_corporate_actions",
                "backfill_tdx_xdxr_history", "_canonical_predecessor_readiness",
                "discover_a_share_cninfo_daily_candidates", "discover_cninfo_special_action_effective_dates",
                "_effective_adjustment_factor_governance", "_fetch_eastmoney_corporate_action_rows",
                "_govern_cninfo_daily_anomalies", "_govern_cninfo_daily_structured_anomalies",
                "invalidate_factor_cache", "_load_cninfo_daily_event_instrument_ids",
                "_load_cninfo_daily_retry_instrument_ids", "_load_cninfo_daily_semantic_events",
                "_load_daily_factor_cutoff_deferred_instrument_ids", "_merge_promoted_canonical_target",
                "_persist_cninfo_daily_announcement_activity", "_persist_corporate_action_announcement_governance",
                "rebuild_cninfo_primary_adjustment_factors", "reconcile_tdx_xdxr_history",
                "_refresh_bse_official_recent_corporate_actions", "_scan_cninfo_daily_announcement_activity",
                "_scan_official_corporate_action_announcements", "validate_a_share_corporate_actions",
            )
        ])
        for dm_k, hk in (
            ("_initialize_research_storage", "initialize_research_storage"),
            ("_require_research_storage", "require_research_storage"),
            ("_build_official_announcement_acquisition_service", "build_official_announcement_acquisition_service"),
            ("_get_or_create_llm_client", "get_or_create_llm_client"),
            ("filter_repair_universe", "filter_repair_universe"),
        ):
            fn = getattr(self, dm_k, None)
            if callable(fn):
                hooks[hk] = fn
        hooks["source_factory_provider"] = lambda: getattr(self, "source_factory", None)
        hooks.setdefault(
            "analyze_cninfo_corporate_action_candidates",
            lambda **kw: DataManager._resolve_ca_service(self, "corporate_action_resolution_service").analyze_cninfo_corporate_action_candidates(**kw),
        )
        return CorporateActionObservationService(
            db_ops=getattr(self, "db_ops", None), source_factory=getattr(self, "source_factory", None),
            config=getattr(self, "config", None), data_config=getattr(self, "data_config", None) or {},
            research_config=getattr(self, "research_config", None) or {},
            read_service=DataManager._resolve_ca_service(self, "corporate_action_read_service"),
            factor_service=DataManager._resolve_ca_service(self, "adjustment_factor_service"),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            official_announcement_service_builder=getattr(self, "_build_official_announcement_acquisition_service", None),
            llm_client_provider=getattr(self, "_get_or_create_llm_client", None),
            merge_promoted_target_runner=inst.get("_merge_promoted_canonical_target")
            or (lambda **kw: DataManager._resolve_ca_service(self, "canonical_promotion_service")._merge_promoted_canonical_target(**kw)),
            hooks=hooks,
        )

    def _get_quote_preparation_service(self):
        from quote_maintenance.quote_preparation import QuotePreparationService
        return QuotePreparationService(
            db_ops=getattr(self, 'db_ops', None),
            data_config=getattr(self, 'data_config', None),
            config_manager=getattr(self, 'config', None),
            source_factory=getattr(self, 'source_factory', None),
            progress=getattr(self, 'progress', None),
        )

    def _get_repair_universe_governor(self):
        from quote_maintenance.repair_universe import RepairUniverseGovernor
        return RepairUniverseGovernor(
            db_ops=getattr(self, 'db_ops', None),
            data_config=getattr(self, 'data_config', None),
            config_manager=getattr(self, 'config', None),
            master_governance_runner=getattr(self, 'run_master_governance', None),
            master_governance_requirements_builder=getattr(self, '_build_master_governance_requirements', None),
            index_master_governance_config_getter=getattr(self, '_get_index_master_governance_config', None),
        )

    def _get_quote_maintenance_service(self):
        from quote_maintenance.maintenance_service import QuoteMaintenanceService
        inst_dict = getattr(self, '__dict__', {})
        # Only forward methods that are either non-delegated collaborators or
        # explicitly monkeypatched on the instance (avoids self-recursion).
        return QuoteMaintenanceService(
            db_ops=getattr(self, 'db_ops', None),
            source_factory=getattr(self, 'source_factory', None),
            data_config=getattr(self, 'data_config', None),
            config_manager=getattr(self, 'config', None),
            progress=getattr(self, 'progress', None),
            preparation=self._get_quote_preparation_service(),
            repair_universe=self._get_repair_universe_governor(),
            download_chunk_days=int(getattr(self, 'download_chunk_days', 0) or 0),
            master_governance_pre_step_runner=getattr(self, '_maybe_sync_instrument_master_before_daily_update', None),
            master_governance_runner=getattr(self, 'run_master_governance', None),
            master_governance_requirements_builder=getattr(self, '_build_master_governance_requirements', None),
            factor_sync_runner=getattr(self, '_batch_sync_adjustment_factors', None),
            tdx_factor_audit_runner=getattr(self, '_tdx_factor_audit', None),
            gap_detector=inst_dict.get('detect_data_gaps'),
            calendar_updater=inst_dict.get('_update_trading_calendar'),
            save_progress_callback=getattr(self, '_save_progress', None),
            unresolved_retry_runner=inst_dict.get('_retry_empty_unresolved_official_daily'),
            daily_report_generator=inst_dict.get('_generate_daily_update_report'),
            download_report_generator=inst_dict.get('_generate_download_report'),
            composite_watermark_recorder=inst_dict.get('_record_a_share_quote_composite_watermark'),
        )

    def _get_gap_repair_service(self):
        from quote_maintenance.gap_repair_service import GapRepairService
        inst_dict = getattr(self, '__dict__', {})
        return GapRepairService(
            db_ops=getattr(self, 'db_ops', None),
            source_factory=getattr(self, 'source_factory', None),
            data_config=getattr(self, 'data_config', None),
            config_manager=getattr(self, 'config', None),
            preparation=self._get_quote_preparation_service(),
            repair_universe=self._get_repair_universe_governor(),
            progress=getattr(self, 'progress', None),
            factor_sync_runner=getattr(self, '_batch_sync_adjustment_factors', None),
            persist_adjustment_factor_batch=getattr(self, '_persist_adjustment_factor_batch', None),
            single_gap_filler=inst_dict.get('_fill_single_gap'),
        )

    def _get_tdx_factor_audit_service(self):
        from quote_maintenance.tdx_factor_audit_service import TdxFactorAuditService
        return TdxFactorAuditService()

    @property
    def quote_maintenance_service(self):
        return self._get_quote_maintenance_service()

    @property
    def gap_repair_service(self):
        return self._get_gap_repair_service()

    @property
    def tdx_factor_audit_service(self):
        return self._get_tdx_factor_audit_service()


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
            or getattr(self, "_announcement_asset_access_signature", None)
            != signature
        ):
            repository = AnnouncementAssetRepository(db_path)
            if config.enabled:
                acquisition_service = (
                    self._build_official_announcement_acquisition_service()
                )
                acquisition_service = self._bind_announcement_asset_routes(
                    acquisition_service,
                    config,
                )
                retrieval_configs = {
                    source: {
                        **dict(provider_config),
                        "max_attachment_bytes": config.storage.max_attachment_bytes,
                    }
                    for source, provider_config in (
                        acquisition_service.config.provider_configs.items()
                    )
                }
                attachment_retriever = (
                    AnnouncementAttachmentRetriever.from_provider_configs(
                        retrieval_configs
                    )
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
                raise RuntimeError(
                    "no eligible announcement asset provider route for " + exchange
                )
            asset_routes[exchange] = AnnouncementRouteConfig(sources=sources)
        routes["official_announcement_assets"] = asset_routes
        acquisition_service.config = replace(
            acquisition_config,
            purpose_routes=routes,
        )
        return acquisition_service

    def _get_announcement_asset_scheduler_commands(
        self,
        *,
        initialize_schema: bool = False,
    ):
        """Build the one durable command plane used by every runtime adapter."""
        from research.announcement_assets import (
            DAILY_UPDATE_JOB,
            LATEST_BACKFILL_JOB,
            AnnualReportSchedulerCommandService,
        )

        access = self._get_announcement_asset_access(
            initialize_schema=initialize_schema
        )
        signature = (
            str(self._announcement_asset_access_signature),
            access.config.config_fingerprint,
        )
        if (
            getattr(self, "_announcement_asset_scheduler_commands", None) is None
            or getattr(
                self,
                "_announcement_asset_scheduler_commands_signature",
                None,
            )
            != signature
        ):
            runners = {
                job_name: self._run_announcement_asset_operation
                for job_name in (
                    LATEST_BACKFILL_JOB,
                    DAILY_UPDATE_JOB,
                )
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
            max_requests=int(
                accepted.get("max_requests", config.discovery.max_requests)
            ),
            max_windows=int(
                accepted.get("max_windows", config.discovery.max_windows)
            ),
            max_instruments=int(
                accepted.get("max_instruments", config.discovery.max_instruments)
            ),
            max_elapsed_seconds=int(
                accepted.get(
                    "max_elapsed_seconds",
                    config.discovery.max_elapsed_seconds,
                )
            ),
        )
        acquisition = replace(
            config.acquisition,
            max_task_download_bytes=int(
                accepted.get(
                    "max_download_bytes",
                    config.acquisition.max_task_download_bytes,
                )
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
            self.run_master_governance(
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
        expected_exchanges = {
            str(item).strip().upper() for item in config.exchanges
        }
        if (
            str(result.get("status") or "").lower() != "success"
            or completed_exchanges != expected_exchanges
            or result.get("errors")
        ):
            raise RuntimeError("authoritative A-share master refresh is incomplete")
        completed_at = self._announcement_asset_timestamp(result.get("finished_at"))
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
                dict(item)
                for item in reader(exchange, is_active=config.active_only)
            ]
            counts[exchange] = len(exchange_rows)
            rows.extend(exchange_rows)
        source_complete = bool(rows) and all(
            counts.get(exchange, 0) > 0 for exchange in config.exchanges
        )
        master_refresh_evidence = self._announcement_asset_master_refresh_evidence(
            repository=repository,
            config=config,
        )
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
                census_row.get(
                    "schema_version",
                    "official_listed_security_census.v1",
                )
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
                    source_config.get("sse", {}).get("company_status")
                    or "2,4,5,7,8"
                ),
            },
            "SZSE": {
                "endpoint": str(
                    source_config.get("szse", {}).get("current_list_url")
                    or "https://www.szse.cn/api/report/ShowReport"
                ),
                "catalog_id": str(
                    source_config.get("szse", {}).get("catalog_id") or "1110"
                ),
                "tab_key": str(
                    source_config.get("szse", {}).get("tab_key") or "tab1"
                ),
            },
            "BSE": {
                "endpoint": str(
                    source_config.get("bse", {}).get("current_list_url")
                    or "https://www.bse.cn/nqxxController/nqxxCnzq.do"
                ),
                "typejb": str(
                    source_config.get("bse", {}).get("typejb") or "T"
                ),
                "xxfcbj": str(
                    source_config.get("bse", {}).get("xxfcbj") or "2"
                ),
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
                dm_logger.warning(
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
        try:
            asyncio.run(
                self._produce_announcement_asset_listed_security_census(
                    repository=repository,
                    config=config,
                    snapshot_at=snapshot_at,
                )
            )
        except Exception as exc:
            dm_logger.warning(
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

        access = self._get_announcement_asset_access(initialize_schema=False)
        config = self._announcement_asset_bounded_config(access.config, operation)
        service = AnnouncementAssetService(
            repository=access.repository,
            config=config,
            acquisition_service=access.service.acquisition_service,
            attachment_retriever=access.service.attachment_retriever,
        )
        scope = dict(operation.scope)
        if operation.operation_type == LATEST_BACKFILL_JOB:
            from zoneinfo import ZoneInfo

            from research.announcements import AnnouncementQuery, AnnouncementScope

            as_of_value = scope.get("as_of")
            as_of = (
                date.fromisoformat(str(as_of_value)[:10])
                if as_of_value
                else datetime.now(ZoneInfo(config.timezone)).date()
            )
            self._refresh_announcement_asset_master_data(
                repository=access.repository,
                config=config,
                operation_id=operation.operation_id,
            )
            self._refresh_announcement_asset_listed_security_census(
                repository=access.repository,
                config=config,
                snapshot_at=datetime.now(timezone.utc).isoformat(),
            )
            snapshot_at = datetime.now(timezone.utc).isoformat()
            snapshot = self._materialize_announcement_asset_universe(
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
                    raise RuntimeError(
                        "bootstrap targeted-repair service is not configured"
                    )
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
                elapsed_seconds_before_run=(
                    time.monotonic() - operation_execution_started
                ),
            )
        if operation.operation_type == DAILY_UPDATE_JOB:
            cutoff = scope.get("run_cutoff")
            census_refreshed = False
            master_refreshed = False

            def refresh_universe(refresh_cutoff: str):
                nonlocal census_refreshed, master_refreshed
                if not master_refreshed:
                    self._refresh_announcement_asset_master_data(
                        repository=access.repository,
                        config=config,
                        operation_id=operation.operation_id,
                    )
                    master_refreshed = True
                if not census_refreshed:
                    self._refresh_announcement_asset_listed_security_census(
                        repository=access.repository,
                        config=config,
                        snapshot_at=datetime.now(timezone.utc).isoformat(),
                    )
                    census_refreshed = True
                return self._materialize_announcement_asset_universe(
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

        def run() -> Dict[str, Any]:
            commands = self._get_announcement_asset_scheduler_commands(
                initialize_schema=False
            )
            config = commands.config
            if not config.trusted_identity_enabled:
                raise AuthorizationBoundaryUnavailable(
                    "authorization_boundary_unavailable"
                )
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
                        "minimum_runs_per_calendar_day": (
                            config.daily_min_runs_per_calendar_day
                        ),
                        "cadence_fingerprint": daily_schedule_fingerprint(config),
                    }
                )
            elif job_name == LATEST_BACKFILL_JOB:
                normalized_scope.update(
                    {
                        "manual_only": True,
                        "cron": None,
                        "schedule_timezone": config.timezone,
                        "cadence_fingerprint": (
                            latest_backfill_schedule_fingerprint(config)
                        ),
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
                "outcome": (
                    None if completed.outcome is None else completed.outcome.value
                ),
                "attempt": completed.attempt,
                "reused": started.reused,
                "progress": dict(completed.progress),
                "diagnostics": dict(completed.diagnostics),
                "config_version": started.config_version,
            }

        return await asyncio.to_thread(run)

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
        return await self._start_and_execute_announcement_asset_job(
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

        commands = self._get_announcement_asset_scheduler_commands(
            initialize_schema=False
        )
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
        return await self._start_and_execute_announcement_asset_job(
            DAILY_UPDATE_JOB,
            trigger_kind=trigger_kind,
            scope=scope,
            bounds=bounds,
            principal_id=principal_id,
        )

    def _get_or_create_llm_client(self):
        """Return the application-owned common LLM client."""
        if self._llm_client is None:
            from utils.llm import LlmClient

            self._llm_client = LlmClient(self.config.get_llm_config())
        return self._llm_client

    @staticmethod
    def _effective_llm_requests_per_minute(
        llm_config: Any,
        *,
        profile_name: str,
        business_override: int = 0,
    ) -> Optional[int]:
        try:
            effective = llm_config.effective_route_limits(profile_name)
        except (AttributeError, ValueError):
            return None
        limits = [
            value
            for value in (
                effective.get("requests_per_minute", 0),
                business_override,
            )
            if value > 0
        ]
        return min(limits) if limits else 0

    @staticmethod
    def _min_member_llm_requests_per_minute(
        llm_config: Any,
        *,
        profile_name: str,
    ) -> Optional[int]:
        """Return the minimum positive per-member RPM bound for a logical route.

        LlmClient._resolve_business_rpm validates business overrides against
        each selected member's min(provider_rpm, profile_rpm), not the pool sum.
        """
        limits: List[int] = []
        try:
            description = llm_config.describe_logical_profile(profile_name)
        except (AttributeError, ValueError):
            description = None
        if description is not None:
            for resource_limits in (
                getattr(description, "provider_resource_limits", None) or {}
            ).values():
                rpm = int((resource_limits or {}).get("requests_per_minute") or 0)
                if rpm > 0:
                    limits.append(rpm)
        try:
            concrete_profiles = llm_config.concrete_profiles_for(profile_name)
        except (AttributeError, ValueError):
            concrete_profiles = ()
        for concrete in concrete_profiles or ():
            rpm = int(getattr(concrete, "requests_per_minute", 0) or 0)
            if rpm > 0:
                limits.append(rpm)
        return min(limits) if limits else None

    def _build_official_announcement_acquisition_service(
        self,
        *,
        request_timeout_seconds: Optional[float] = None,
        request_interval_seconds: Optional[float] = None,
    ):
        """Build the source-neutral announcement service for bounded workflows."""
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

    def _persist_corporate_action_announcement_governance(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._persist_corporate_action_announcement_governance`` (Stage 4B sunset)."""
        return DataManager._resolve_ca_service(self, "corporate_action_observation_service")._persist_corporate_action_announcement_governance(*args, **kwargs)

    async def get_cached_adjustment_factors(self, instrument_id: str) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``corporate_actions.read_service`` (Stage 4B sunset)."""
        override = getattr(self, "__dict__", {}).get("get_cached_adjustment_factor_bundle")
        if callable(override):
            return (await override(instrument_id))["factors"]
        return await DataManager._resolve_ca_service(self, "corporate_action_read_service").get_cached_adjustment_factors(instrument_id)

    def _effective_adjustment_factor_governance(self) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Thin forwarder -> ``corporate_actions.read_service`` (Stage 4B sunset)."""
        return DataManager._resolve_ca_service(self, "corporate_action_read_service").effective_adjustment_factor_governance()

    async def get_cached_adjustment_factor_bundle(self, instrument_id: str) -> Dict[str, Any]:
        """Thin forwarder -> ``corporate_actions.read_service`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_read_service").get_cached_adjustment_factor_bundle(instrument_id)

    def invalidate_factor_cache(self, instrument_id: Optional[str] = None) -> None:
        """Thin forwarder -> ``corporate_actions.read_service`` (Stage 4B sunset)."""
        DataManager._resolve_ca_service(self, "corporate_action_read_service").invalidate_factor_cache(instrument_id)

    async def _persist_adjustment_factor_batch(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.persist_adjustment_factor_batch`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").persist_adjustment_factor_batch(*args, **kwargs)



    @log_execution("DataManager", "initialize")
    async def initialize(
        self,
        *,
        mode: str = "full_sync",
        include_data_sources: Optional[bool] = None,
        load_progress: Optional[bool] = None,
        seed_master_data: Optional[bool] = None,
    ) -> None:
        """初始化数据管理器（幂等，按模式最小装配）。"""
        from runtime.bootstrap import initialize_data_manager

        await initialize_data_manager(
            self,
            mode=mode,
            include_data_sources=include_data_sources,
            load_progress=load_progress,
            seed_master_data=seed_master_data,
        )

    def _initialize_research_storage(self, *, read_only: bool = False) -> None:
        """初始化研究域独立存储（软依赖，失败仅记录告警）。"""
        if not self.research_config.enabled:
            return
        try:
            from research.storage import ResearchStorageManager

            self.research_storage = ResearchStorageManager(self.research_config)
            if read_only:
                from runtime.bootstrap import call_storage_initialize

                call_storage_initialize(self.research_storage, read_only=True)
            else:
                from research.company_profile.work_infra import (
                    ensure_business_profile_storage_ready,
                )

                ensure_business_profile_storage_ready(self.research_storage)
            dm_logger.info(
                "[DataManager] Research storage initialized: %s (read_only=%s)",
                self.research_config.storage.db_path,
                read_only,
            )
        except Exception as e:
            dm_logger.warning(
                "[DataManager] Research storage initialization failed, continuing "
                "without research storage: %s",
                e,
            )
            self.research_storage = None

    def _require_research_storage(self):
        """返回 research storage；若不可用则抛出运行时错误。"""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")

        if self.research_storage is None:
            raise RuntimeError("research storage is not initialized")

        return self.research_storage

    def _initialize_futures_storage(
        self,
        *,
        seed_master_data: bool = True,
        read_only: bool = False,
    ) -> None:
        """Initialize dedicated futures-domain storage when configured."""
        if not self.research_config.enabled:
            return
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not module_cfg.get("enabled", False):
            return
        try:
            from research.futures_market_data import (
                FuturesTradingDayGovernanceService,
                FuturesStorageManager,
                default_futures_registry,
            )
            from runtime.bootstrap import call_storage_initialize

            self.futures_storage = FuturesStorageManager(self.research_config)
            call_storage_initialize(self.futures_storage, read_only=read_only)
            if seed_master_data:
                registry = default_futures_registry(module_cfg)
                self.futures_storage.upsert_categories(registry.get("categories", []))
                self.futures_storage.upsert_instruments_and_series(
                    registry["instruments"],
                    registry["series"],
                )
                self.futures_storage.upsert_source_manifests(
                    registry.get("source_manifests", []),
                )
                calendar_cfg = (module_cfg.get("master_data") or {}).get("calendar") or {}
                if calendar_cfg.get("seed_on_initialize", False):
                    FuturesTradingDayGovernanceService(
                        self.futures_storage,
                        module_cfg,
                    ).bootstrap_estimated_calendar()
            dm_logger.info(
                "[DataManager] Futures storage initialized: %s (seed=%s, read_only=%s)",
                self.futures_storage.db_path,
                seed_master_data,
                read_only,
            )
        except Exception as e:
            dm_logger.warning(
                "[DataManager] Futures storage initialization failed, continuing "
                "without futures storage: %s",
                e,
            )
            self.futures_storage = None

    def _require_futures_storage(self):
        """Return futures storage or raise a structured runtime error."""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research commodity_market_data module is disabled")
        if self.futures_storage is None:
            self._initialize_futures_storage()
        if self.futures_storage is None:
            raise RuntimeError("futures storage is not initialized")
        return self.futures_storage

    def _initialize_fx_storage(
        self,
        *,
        seed_master_data: bool = True,
        read_only: bool = False,
    ) -> None:
        """Initialize dedicated FX-domain storage when configured."""
        if not self.research_config.enabled:
            return
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not module_cfg.get("enabled", False):
            return
        try:
            from research.fx_market_data import FxMasterDataService, FxStorageManager
            from runtime.bootstrap import call_storage_initialize

            self.fx_storage = FxStorageManager(self.research_config)
            call_storage_initialize(self.fx_storage, read_only=read_only)
            if seed_master_data:
                FxMasterDataService(self.fx_storage, module_cfg).sync()
            dm_logger.info(
                "[DataManager] FX storage initialized: %s (seed=%s, read_only=%s)",
                self.fx_storage.db_path,
                seed_master_data,
                read_only,
            )
        except Exception as e:
            dm_logger.warning(
                "[DataManager] FX storage initialization failed, continuing "
                "without FX storage: %s",
                e,
            )
            self.fx_storage = None

    def _require_fx_storage(self):
        """Return FX storage or raise a structured runtime error."""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research fx_market_data module is disabled")
        if self.fx_storage is None:
            self._initialize_fx_storage()
        if self.fx_storage is None:
            raise RuntimeError("FX storage is not initialized")
        return self.fx_storage

    def _initialize_special_commodity_storage(
        self,
        *,
        seed_master_data: bool = True,
        read_only: bool = False,
    ) -> None:
        """Initialize isolated special-commodity tables in the futures-domain DB."""
        if not self.research_config.enabled:
            return
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        special_cfg = (module_cfg or {}).get("special_commodity_market_data", {})
        if not special_cfg:
            return
        try:
            from research.special_commodity_market_data import (
                SpecialCommodityMasterDataService,
                SpecialCommodityStorageManager,
            )
            from runtime.bootstrap import call_storage_initialize

            self.special_commodity_storage = SpecialCommodityStorageManager(self.research_config)
            call_storage_initialize(self.special_commodity_storage, read_only=read_only)
            if seed_master_data:
                SpecialCommodityMasterDataService(
                    self.special_commodity_storage,
                    special_cfg,
                ).sync()
            dm_logger.info(
                "[DataManager] Special commodity storage initialized: %s (seed=%s, read_only=%s)",
                self.special_commodity_storage.db_path,
                seed_master_data,
                read_only,
            )
        except Exception as e:
            dm_logger.warning(
                "[DataManager] Special commodity storage initialization failed, continuing "
                "without special commodity storage: %s",
                e,
            )
            self.special_commodity_storage = None

    def _require_special_commodity_storage(self):
        """Return special commodity storage or raise a structured runtime error."""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        special_cfg = (module_cfg or {}).get("special_commodity_market_data", {})
        if not special_cfg:
            raise RuntimeError("special_commodity_market_data config is missing")
        if self.special_commodity_storage is None:
            self._initialize_special_commodity_storage()
        if self.special_commodity_storage is None:
            raise RuntimeError("special commodity storage is not initialized")
        return self.special_commodity_storage

    @staticmethod
    def _load_research_storage_state(loader):
        """Run a lightweight research SQLite aggregate read consistently.

        Research storage methods open short-lived SQLite connections and are already
        synchronous. Keep readiness aggregate reads on this path instead of mixing
        ad-hoc thread offloading across domains.
        """
        return loader()

    def _require_research_industry_standard_config(self) -> Dict[str, Any]:
        """返回 research industry standard 配置。"""
        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            raise RuntimeError("research industry module is disabled")

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            raise RuntimeError("research industry standard layer is disabled")

        return standard_cfg

    @staticmethod
    def _industry_index_analysis_field_units() -> Dict[str, Any]:
        """Return normalized field-unit metadata for Shenwan index-analysis rows."""
        from research.providers.base import INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS

        return INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS

    @staticmethod
    def _is_research_target_instrument(instrument: Dict[str, Any]) -> bool:
        """Return whether one instrument belongs to the research stock universe."""
        instrument_type = instrument.get("type")
        if instrument_type is None:
            return True
        return str(instrument_type).upper() == "STOCK"

    async def _list_research_target_instrument_ids_by_exchange(
        self,
        exchange: str,
    ) -> List[str]:
        """Return current research target instrument ids for one exchange."""
        target_ids_reader = getattr(
            self.db_ops,
            "get_research_target_instrument_ids_by_exchange",
            None,
        )
        if target_ids_reader is not None:
            reader_result = target_ids_reader(
                exchange,
                is_active=True,
            )
            if inspect.isawaitable(reader_result):
                return await reader_result
            if isinstance(reader_result, (list, tuple, set)):
                return sorted(
                    {
                        str(instrument_id).strip()
                        for instrument_id in reader_result
                        if str(instrument_id).strip()
                    }
                )

        instruments = await self.db_ops.get_instruments_by_exchange(exchange)
        return sorted(
            {
                str(instrument.get("instrument_id", "")).strip()
                for instrument in instruments
                if self._is_research_target_instrument(instrument)
                and str(instrument.get("instrument_id", "")).strip()
            }
        )

    async def _count_research_target_instruments_by_exchange(
        self,
        exchanges: List[str],
        *,
        excluded_exchanges: Optional[Set[str]] = None,
    ) -> Tuple[Dict[str, int], int]:
        """Count current target research instruments by exchange."""
        excluded = {
            str(exchange).strip().upper()
            for exchange in (excluded_exchanges or set())
            if str(exchange).strip()
        }
        counts: Dict[str, int] = {}
        total = 0
        for exchange in exchanges:
            if str(exchange).strip().upper() in excluded:
                counts[exchange] = 0
                continue
            target_ids = await self._list_research_target_instrument_ids_by_exchange(
                exchange
            )
            count = len(target_ids)
            counts[exchange] = count
            total += count
        return counts, total

    def _require_research_shareholders_config(
        self,
        *,
        require_snapshot_api: bool = False,
    ) -> Dict[str, Any]:
        """返回 research shareholders 配置，并按需检查 API 门禁。"""
        module_cfg = self.research_config.modules.get("shareholders", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research shareholders module is disabled")

        if require_snapshot_api:
            required_mode = module_cfg.get("snapshot_api_requires_mode")
            delivery_mode = module_cfg.get("delivery_mode")
            if required_mode and delivery_mode != required_mode:
                raise RuntimeError(
                    "research shareholder snapshot API requires "
                    f"{required_mode}, current delivery_mode is {delivery_mode}"
                )

        return module_cfg

    async def _get_research_instrument_info(
        self,
        instrument_id: str,
    ) -> Optional[Dict[str, Any]]:
        return await self.db_ops.get_instrument_info(instrument_id=instrument_id)

    def _module_allows_optional_empty_exchange(
        self,
        module_name: str,
        exchange: Optional[str],
    ) -> bool:
        if not exchange:
            return False
        return allows_optional_empty_exchange(
            self.research_config,
            module_name,
            exchange,
        )

    @staticmethod
    def _empty_placeholder_timestamps() -> tuple[str, str, str]:
        now = get_shanghai_time().isoformat()
        return now, now, now

    def _build_empty_company_profile_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        name = instrument.get("name") or instrument.get("symbol") or instrument.get("instrument_id")
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "company_name": name,
            "short_name": name,
            "exchange": instrument.get("exchange"),
            "market": instrument.get("market"),
            "listed_date": instrument.get("listed_date"),
            "industry_raw": None,
            "sector_raw": None,
            "status": "active" if instrument.get("is_active", True) else "delisted",
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if include_snapshot:
            payload["profile"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_industry_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        industry_cfg = self.research_config.modules.get("industry", {})
        standard_cfg = industry_cfg.get("standard", {})
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "taxonomy_system": standard_cfg.get("taxonomy_system", "sw"),
            "taxonomy_version": standard_cfg.get("taxonomy_version"),
            "industry_code": "unsupported_exchange",
            "industry_name": "未覆盖",
            "industry_level": 0,
            "parent_code": None,
            "mapping_status": "optional_empty_exchange",
            "effective_date": None,
            "source_classification": None,
            "source_industry_name": None,
            "sw_l1_code": None,
            "sw_l1_name": None,
            "sw_l2_code": None,
            "sw_l2_name": None,
            "sw_l3_code": None,
            "sw_l3_name": None,
            "sw_l1_index_code": None,
            "sw_l2_index_code": None,
            "sw_l3_index_code": None,
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if include_snapshot:
            payload["membership"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_financial_summary_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "report_date": None,
            "pub_date": None,
            "fiscal_year": None,
            "fiscal_quarter": None,
            "currency": "CNY",
            "schema_version": "financial_summary.v1",
            "roe": None,
            "gross_margin": None,
            "net_margin": None,
            "current_ratio": None,
            "quick_ratio": None,
            "liability_to_asset": None,
            "yoy_asset": None,
            "yoy_equity": None,
            "yoy_net_profit": None,
            "cfo_to_revenue": None,
            "cfo_to_net_profit": None,
            "asset_turnover": None,
            "eps": None,
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if include_snapshot:
            payload["summary"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_shareholder_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "coverage_status": "optional_empty_exchange",
            "holder_count": None,
            "holder_count_report_date": None,
            "top_holders_report_date": None,
            "top_holders_count": None,
            "top_holders_total_ratio": None,
            "control_owner_name": None,
            "control_owner_ratio": None,
            "schema_version": "shareholders.v1",
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if include_snapshot:
            payload["snapshot"] = {
                "coverage_scope": [],
                "scope_sources": {},
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_financial_statements_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_statements: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "report_period": "unsupported_exchange",
            "publish_date": None,
            "fiscal_year": None,
            "fiscal_quarter": None,
            "currency": "CNY",
            "schema_version": "financial_facts.v1",
            "revenue": None,
            "gross_profit": None,
            "operating_profit": None,
            "pre_tax_profit": None,
            "net_income": None,
            "operating_cf": None,
            "total_cf": None,
            "total_assets": None,
            "total_liabilities": None,
            "equity": None,
            "current_assets": None,
            "current_liabilities": None,
            "inventory": None,
            "receivables": None,
            "fixed_assets": None,
            "intangible_assets": None,
            "shares_outstanding": None,
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
            "facts": {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            },
            "indicators": None,
            "statements": [],
        }
        if not include_statements:
            payload["statements"] = []
        return payload

    def _build_empty_analyst_coverage_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_details: bool = True,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "status": "empty",
            "missing_reason": EMPTY_PLACEHOLDER_REASON,
            "as_of_date": get_shanghai_time().date().isoformat(),
            "rating_summary": None,
            "report_count": None,
            "institution_count": None,
            "buy_count": None,
            "overweight_count": None,
            "neutral_count": None,
            "underperform_count": None,
            "sell_count": None,
            "eps_fy1": None,
            "eps_fy2": None,
            "net_profit_fy1": None,
            "net_profit_fy2": None,
            "pe_fy1": None,
            "pe_fy2": None,
            "source": EMPTY_PLACEHOLDER_SOURCE,
            "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if include_details:
            payload["forecast"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_reports_response(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "data_points": 0,
            "window_start": None,
            "window_end": None,
            "items": [],
        }

    def _build_empty_sentiment_events_response(
        self,
        instrument: Dict[str, Any],
    ) -> Dict[str, Any]:
        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "data_points": 0,
            "window_start": None,
            "window_end": None,
            "items": [],
        }

    def _build_empty_company_overview_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_profile_snapshot: bool,
        include_industry_snapshot: bool,
        include_financial_snapshot: bool,
    ) -> Dict[str, Any]:
        now = get_shanghai_time().isoformat()
        payload = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "market": instrument.get("market"),
            "company_name": instrument.get("name"),
            "short_name": instrument.get("name"),
            "listed_date": instrument.get("listed_date"),
            "industry_raw": None,
            "sector_raw": None,
            "industry_system": None,
            "industry_taxonomy_version": None,
            "industry_code": None,
            "industry_name": None,
            "industry_level": None,
            "industry_mapping_status": None,
            "sw_l1_code": None,
            "sw_l1_name": None,
            "sw_l2_code": None,
            "sw_l2_name": None,
            "sw_l3_code": None,
            "sw_l3_name": None,
            "status": "active" if instrument.get("is_active", True) else "delisted",
            "report_date": None,
            "pub_date": None,
            "fiscal_year": None,
            "fiscal_quarter": None,
            "currency": None,
            "schema_version": None,
            "roe": None,
            "gross_margin": None,
            "net_margin": None,
            "current_ratio": None,
            "quick_ratio": None,
            "liability_to_asset": None,
            "yoy_asset": None,
            "yoy_equity": None,
            "yoy_net_profit": None,
            "cfo_to_revenue": None,
            "cfo_to_net_profit": None,
            "asset_turnover": None,
            "eps": None,
            "data_as_of": now,
            "source_summary": {
                "company_profile": {
                    "available": False,
                    "source": None,
                    "source_mode": None,
                    "data_as_of": None,
                    "missing_reason": EMPTY_PLACEHOLDER_REASON,
                },
                "industry": {
                    "available": False,
                    "source": None,
                    "source_mode": None,
                    "data_as_of": None,
                    "missing_reason": (
                        EMPTY_PLACEHOLDER_REASON
                        if self._module_allows_optional_empty_exchange(
                            "industry",
                            instrument.get("exchange"),
                        )
                        else "snapshot_not_available"
                    ),
                },
                "financial_summary": {
                    "available": False,
                    "source": None,
                    "source_mode": None,
                    "data_as_of": None,
                    "missing_reason": EMPTY_PLACEHOLDER_REASON,
                },
            },
            "missing_sections": ["company_profile", "industry", "financial_summary"],
        }
        if include_profile_snapshot:
            payload["company_profile"] = self._build_empty_company_profile_response(
                instrument,
                include_snapshot=True,
            )
        if include_industry_snapshot:
            payload["industry"] = self._build_empty_industry_response(
                instrument,
                include_snapshot=True,
            )
        if include_financial_snapshot:
            payload["financial_summary"] = self._build_empty_financial_summary_response(
                instrument,
                include_snapshot=True,
            )
        return payload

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
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return {"items": [], "returned": 0, "limit": limit, "offset": offset}
        return await asyncio.to_thread(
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
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return None
        return await asyncio.to_thread(
            access.get_effective_asset,
            instrument_id,
            fiscal_year=fiscal_year,
            knowledge_cutoff=knowledge_cutoff,
        )

    async def ensure_shared_annual_report(self, request: Any) -> Dict[str, Any]:
        """Run a bounded local-first ensure and return its durable projection."""
        access = self._get_announcement_asset_access(initialize_schema=True)
        return await asyncio.to_thread(access.ensure, request)

    async def get_shared_annual_report_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str,
    ) -> Optional[Dict[str, Any]]:
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return None
        return await asyncio.to_thread(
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
        access = self._get_announcement_asset_access(initialize_schema=True)
        return await asyncio.to_thread(
            access.cancel_asset_request,
            asset_request_id,
            principal=principal,
        )

    async def get_shared_annual_report_readiness(
        self,
        *,
        operator: bool = False,
    ) -> Dict[str, Any]:
        access = self._get_announcement_asset_access(initialize_schema=False)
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
        return await asyncio.to_thread(access.readiness, operator=operator)

    async def get_shared_annual_report_content(
        self,
        asset_id: str,
        *,
        audit_access: bool = False,
    ) -> Dict[str, Any]:
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            raise FileNotFoundError("annual-report catalog is not initialized")
        return await asyncio.to_thread(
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
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            raise FileNotFoundError("annual-report catalog is not initialized")
        return await asyncio.to_thread(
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
        access = self._get_announcement_asset_access(initialize_schema=False)
        if not access.repository.schema_initialized():
            return {
                "asset_operation_ids": [],
                "resumed": 0,
            }
        asset_operation_ids = await asyncio.to_thread(
            access.service.resume_pending_ensure_operations,
            limit=bounded_limit,
        )
        return {
            "asset_operation_ids": list(asset_operation_ids),
            "resumed": len(asset_operation_ids),
        }

    async def get_research_company_profile(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
        as_of_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 company profile。"""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        profile = await asyncio.to_thread(
            storage.get_company_profile,
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if profile is not None:
            cutoff = str(as_of_date or get_shanghai_time().date().isoformat())[:10]
            profile["shareholder_context"] = await asyncio.to_thread(
                storage.get_shareholder_profile_projection,
                normalized_id,
                knowledge_cutoff=cutoff,
            )
            return profile

        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and self._module_allows_optional_empty_exchange(
            "company_profile",
            instrument.get("exchange"),
        ):
            return self._build_empty_company_profile_response(
                instrument,
                include_snapshot=include_snapshot,
            )
        return None

    async def get_research_company_business_profile(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[str] = None,
        include_candidates: bool = False,
    ) -> Dict[str, Any]:
        """Read the governed local business profile for one company."""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        cutoff = str(as_of_date or get_shanghai_time().date().isoformat())[:10]
        membership = await self._get_dcf_industry_membership(
            storage,
            normalized_id,
            valuation_date=cutoff,
            historical_request=as_of_date is not None,
        )
        payload = await self._resolve_business_profile_context(
            storage,
            normalized_id,
            valuation_date=cutoff,
            industry_membership=membership,
            include_candidates=include_candidates,
        )
        payload["source_assets"] = {"annual_report_asset": None}
        payload["consumer_processing_status"] = None
        try:
            access = self._get_announcement_asset_access(initialize_schema=False)
            if not access.repository.schema_initialized():
                return payload
            knowledge_cutoff = f"{cutoff}T23:59:59+08:00"
            asset = await asyncio.to_thread(
                access.get_effective_asset,
                normalized_id,
                knowledge_cutoff=knowledge_cutoff,
            )
            payload["source_assets"] = {"annual_report_asset": asset}
        except (OSError, RuntimeError, ValueError) as exc:
            dm_logger.warning(
                "[DataManager] shared annual-report lineage unavailable for %s: %s",
                normalized_id,
                exc,
            )
        return payload

    async def get_research_company_business_profile_history(
        self,
        instrument_id: str,
        *,
        limit: int = 5000,
    ) -> Dict[str, Any]:
        """Legacy endpoint retired (ARCH-17); direct clients to /annual-profile."""
        from research.company_profile.legacy_context_fallback import (
            LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
        )

        self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        return {
            "status": "empty",
            "instrument_id": normalized_id,
            "history": {},
            "deprecation_notice": LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
            "replacement_endpoint": (
                f"/api/v1/research/company/{normalized_id}/annual-profile"
            ),
        }

    async def get_research_company_commodity_exposures(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[str] = None,
        include_candidates: bool = False,
    ) -> Dict[str, Any]:
        """Read governed and executable commodity exposure for one company."""
        context = await self.get_research_company_business_profile(
            instrument_id,
            as_of_date=as_of_date,
            include_candidates=include_candidates,
        )
        return {
            "status": context.get("status"),
            "market_link_status": context.get("market_link_status", "not_applicable"),
            "instrument_id": context.get("instrument_id"),
            "data_available_cutoff": context.get("data_available_cutoff"),
            "approved_exposures": context.get("approved_exposures") or [],
            "candidate_exposures": context.get("candidate_exposures") or [],
            "approved_exposure_facts": (
                context.get("company_specific_profile", {}).get(
                    "commodity_exposure_facts"
                )
                or []
            ),
            "candidate_exposure_facts": (
                context.get("candidate_facts", {}).get("exposure_facts") or []
            ),
            "exceptions": [
                item
                for item in (context.get("exceptions") or [])
                if item.get("field_family")
                in {"commodity_exposure_facts", "commodity_exposure_publication"}
            ],
            "executable_exposure_mappings": context.get("executable_exposure_mappings") or [],
            "industry_default_profile": context.get("industry_default_profile") or {},
            "conflicts": context.get("conflicts") or [],
            "readiness": context.get("readiness") or {},
            "warnings": context.get("warnings") or [],
            "profile_version": context.get("profile_version"),
            "lineage_hash": context.get("lineage_hash"),
            "deprecation_notice": context.get("deprecation_notice"),
            "replacement_endpoint": context.get("replacement_endpoint"),
        }

    async def get_research_business_profile_review_queue(
        self,
        *,
        instrument_id: Optional[str] = None,
        record_type: Optional[str] = None,
        limit: int = 200,
    ) -> Dict[str, Any]:
        """Legacy endpoint retired (ARCH-17); direct clients to /annual-profiles."""
        from research.company_profile.legacy_context_fallback import (
            LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
        )

        self._require_research_storage()
        return {
            "status": "empty",
            "row_count": 0,
            "candidate_count": 0,
            "machine_rework_count": 0,
            "quick_review_count": 0,
            "deep_review_count": 0,
            "rows": [],
            "deprecation_notice": LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
            "replacement_endpoint": "/api/v1/research/company/annual-profiles",
        }

    async def run_industry_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 industry 影子同步。

        该方法只写入 research.db，不影响现有行情库。
        """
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

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        from research.industry_sync import IndustryShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name='industry_shadow_sync',
        )
        service = IndustryShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_industry_standard_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        instrument_ids_by_exchange: Optional[Dict[str, List[str]]] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        force_component_refresh: bool = False,
    ) -> Dict[str, Any]:
        """运行 strict Shenwan 行业标准层同步。"""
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

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_sync import IndustryStandardSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name='industry_standard_sync',
        )
        service = IndustryStandardSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            instrument_ids_by_exchange=instrument_ids_by_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            force_component_refresh=force_component_refresh,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def rebuild_official_industry_standard(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        drop_existing: bool = True,
        drop_source_files: bool = False,
        force_refresh: bool = True,
    ) -> Dict[str, Any]:
        """Run a controlled full rebuild of strict Shenwan official rows."""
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

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_operations import rebuild_official_industry_standard

        return await rebuild_official_industry_standard(
            self,
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            drop_existing=drop_existing,
            drop_source_files=drop_source_files,
            force_refresh=force_refresh,
        )

    async def run_industry_index_analysis_sync(
        self,
        *,
        index_types: Optional[List[str]] = None,
        limit_per_type: Optional[int] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        latest_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """运行申万行业指数分析指标同步，不写股票行业归属。"""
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

        index_cfg = self.research_config.sources.get("swsresearch", {}).get(
            "index_analysis",
            {},
        )
        if not index_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "swsresearch.index_analysis.enabled is false",
            }

        from research.industry_index_analysis_sync import IndustryIndexAnalysisSyncService

        service = IndustryIndexAnalysisSyncService(
            storage=self.research_storage,
            research_config=self.research_config,
        )
        return await service.sync_latest(
            index_types=index_types,
            limit_per_type=limit_per_type,
            start_date=start_date,
            end_date=end_date,
            latest_date=latest_date,
        )

    async def run_industry_index_analysis_backfill(
        self,
        *,
        start_date: str,
        end_date: str,
        index_types: Optional[List[str]] = None,
        limit_per_type: Optional[int] = None,
        source: str = "akshare",
        mode: str = "direct",
        chunk_frequency: Optional[str] = None,
        split_index_types: bool = True,
        stop_on_error: bool = False,
    ) -> Dict[str, Any]:
        """运行申万行业指数分析历史回补，不写股票行业归属。"""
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

        index_cfg = self.research_config.sources.get(source, {}).get(
            "index_analysis",
            {},
        )
        if not index_cfg and source == "akshare":
            index_cfg = self.research_config.sources.get("swsresearch", {}).get(
                "index_analysis",
                {},
            )
        if not index_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": f"{source}.index_analysis.enabled is false",
            }

        if chunk_frequency and chunk_frequency != "none":
            return await self._run_industry_index_analysis_backfill_chunked(
                start_date=start_date,
                end_date=end_date,
                index_types=index_types,
                limit_per_type=limit_per_type,
                source=source,
                mode=mode,
                chunk_frequency=chunk_frequency,
                split_index_types=split_index_types,
                stop_on_error=stop_on_error,
                index_cfg=index_cfg,
            )

        from research.industry_index_analysis_sync import IndustryIndexAnalysisSyncService

        service = IndustryIndexAnalysisSyncService(
            storage=self.research_storage,
            research_config=self.research_config,
        )
        return await service.sync_history(
            index_types=index_types,
            limit_per_type=limit_per_type,
            start_date=start_date,
            end_date=end_date,
            source=source,
            mode=mode,
        )

    async def _run_industry_index_analysis_backfill_chunked(
        self,
        *,
        start_date: str,
        end_date: str,
        index_types: Optional[List[str]],
        limit_per_type: Optional[int],
        source: str,
        mode: str,
        chunk_frequency: str,
        split_index_types: bool,
        stop_on_error: bool,
        index_cfg: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Run Shenwan index-analysis backfill in bounded date/type chunks."""
        start = self._parse_backfill_date(start_date)
        end = self._parse_backfill_date(end_date)
        if start > end:
            raise ValueError("start_date must be earlier than or equal to end_date")

        target_types = list(
            index_types
            or index_cfg.get("supported_index_types")
            or ["市场表征", "一级行业", "二级行业", "三级行业", "风格指数"]
        )
        chunks: List[Dict[str, Any]] = []
        failures: List[Dict[str, Any]] = []
        rows_written = 0

        for chunk_start, chunk_end in self._iter_backfill_date_chunks(
            start,
            end,
            chunk_frequency,
        ):
            type_groups = (
                [[index_type] for index_type in target_types]
                if split_index_types
                else [target_types]
            )
            for type_group in type_groups:
                result = await self.run_industry_index_analysis_backfill(
                    start_date=chunk_start.isoformat(),
                    end_date=chunk_end.isoformat(),
                    index_types=type_group,
                    limit_per_type=limit_per_type,
                    source=source,
                    mode=mode,
                    chunk_frequency=None,
                )
                chunk_result = {
                    "start_date": chunk_start.isoformat(),
                    "end_date": chunk_end.isoformat(),
                    "index_types": type_group,
                    "status": result.get("status"),
                    "rows_written": int(result.get("rows_written") or 0),
                    "reason": result.get("reason"),
                    "coverage": result.get("coverage"),
                }
                chunks.append(chunk_result)
                rows_written += chunk_result["rows_written"]
                if result.get("status") != "success":
                    failures.append(chunk_result)
                    if stop_on_error:
                        return self._build_index_analysis_chunked_result(
                            start=start,
                            end=end,
                            chunk_frequency=chunk_frequency,
                            split_index_types=split_index_types,
                            source=source,
                            mode=mode,
                            rows_written=rows_written,
                            chunks=chunks,
                            failures=failures,
                        )

        return self._build_index_analysis_chunked_result(
            start=start,
            end=end,
            chunk_frequency=chunk_frequency,
            split_index_types=split_index_types,
            source=source,
            mode=mode,
            rows_written=rows_written,
            chunks=chunks,
            failures=failures,
        )

    @staticmethod
    def _parse_backfill_date(value: str) -> date:
        normalized = str(value).strip()
        if len(normalized) == 8 and normalized.isdigit():
            normalized = f"{normalized[:4]}-{normalized[4:6]}-{normalized[6:]}"
        return date.fromisoformat(normalized)

    @staticmethod
    def _iter_backfill_date_chunks(
        start: date,
        end: date,
        frequency: str,
    ):
        current = start
        while current <= end:
            if frequency == "day":
                chunk_end = current
            elif frequency == "month":
                chunk_end = date(
                    current.year,
                    current.month,
                    monthrange(current.year, current.month)[1],
                )
            elif frequency == "quarter":
                quarter_end_month = ((current.month - 1) // 3 + 1) * 3
                chunk_end = date(
                    current.year,
                    quarter_end_month,
                    monthrange(current.year, quarter_end_month)[1],
                )
            elif frequency == "year":
                chunk_end = date(current.year, 12, 31)
            else:
                raise ValueError(
                    "chunk_frequency must be one of day, month, quarter, year, none"
                )

            if chunk_end > end:
                chunk_end = end
            yield current, chunk_end
            current = chunk_end + timedelta(days=1)

    @staticmethod
    def _build_index_analysis_chunked_result(
        *,
        start: date,
        end: date,
        chunk_frequency: str,
        split_index_types: bool,
        source: str,
        mode: str,
        rows_written: int,
        chunks: List[Dict[str, Any]],
        failures: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        return {
            "status": "success" if not failures else "partial_success",
            "operation": "history_backfill_chunked",
            "source": source,
            "mode": mode,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "chunk_frequency": chunk_frequency,
            "split_index_types": split_index_types,
            "chunks_total": len(chunks),
            "chunks_failed": len(failures),
            "rows_written": rows_written,
            "failures": failures,
            "chunks": chunks,
        }

    async def run_industry_official_mapping_refresh(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """刷新 strict Shenwan 官方行业码映射缓存。"""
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

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_sync import IndustryStandardSyncService

        service = IndustryStandardSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
            research_config=self.research_config,
        )
        return await service.refresh_official_mapping_cache(
            exchanges=exchanges,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )

    async def get_research_industry_standard_coverage_gaps(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        missing_limit_per_exchange: Optional[int] = None,
        include_missing_instrument_ids: bool = True,
    ) -> Dict[str, Any]:
        """Return authoritative-membership coverage gaps for strict Shenwan current membership."""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        markets = list(exchanges or self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config,
            "industry",
        )
        missing_limit = (
            None
            if missing_limit_per_exchange is None
            else max(int(missing_limit_per_exchange), 0)
        )

        target_ids_by_exchange: Dict[str, List[str]] = {}
        target_counts_by_exchange: Dict[str, int] = {}
        target_total = 0
        skipped_optional_empty_exchanges: List[str] = []

        for exchange in markets:
            normalized_exchange = str(exchange).strip().upper()
            if normalized_exchange in optional_empty_exchanges:
                target_ids_by_exchange[exchange] = []
                target_counts_by_exchange[exchange] = 0
                skipped_optional_empty_exchanges.append(exchange)
                continue

            target_ids = await self._list_research_target_instrument_ids_by_exchange(
                exchange
            )
            target_ids_by_exchange[exchange] = target_ids
            target_counts_by_exchange[exchange] = len(target_ids)
            target_total += len(target_ids)

        def _load_storage_state() -> Dict[str, List[str]]:
            return {
                exchange: storage.list_industry_membership_instrument_ids(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                    mapping_status="authoritative",
                    exchange=exchange,
                )
                for exchange in markets
                if str(exchange).strip().upper() not in optional_empty_exchanges
            }

        authoritative_ids_by_exchange = _load_storage_state()

        authoritative_total = 0
        missing_total = 0
        exchange_gaps = []
        targeted_missing_ids_by_exchange: Dict[str, List[str]] = {}

        for exchange in markets:
            target_ids = target_ids_by_exchange.get(exchange, [])
            target_id_set = set(target_ids)
            optional_empty_exchange = (
                str(exchange).strip().upper() in optional_empty_exchanges
            )
            authoritative_ids = sorted(
                target_id_set.intersection(
                    authoritative_ids_by_exchange.get(exchange, [])
                )
            )
            missing_ids = sorted(target_id_set.difference(authoritative_ids))
            authoritative_count = len(authoritative_ids)
            missing_count = len(missing_ids)
            authoritative_total += authoritative_count
            missing_total += missing_count

            if missing_limit is None:
                sampled_missing_ids = missing_ids
            else:
                sampled_missing_ids = missing_ids[:missing_limit]

            if missing_ids:
                targeted_missing_ids_by_exchange[exchange] = sampled_missing_ids

            coverage_ratio = (
                authoritative_count / len(target_ids)
                if target_ids
                else 1.0
            )
            row: Dict[str, Any] = {
                "exchange": exchange,
                "target_instruments": len(target_ids),
                "authoritative_memberships": authoritative_count,
                "missing_instrument_count": missing_count,
                "coverage_ratio": coverage_ratio,
                "ready": missing_count == 0,
                "optional_empty_exchange": optional_empty_exchange,
            }
            if include_missing_instrument_ids:
                row["missing_instrument_ids"] = sampled_missing_ids
                row["missing_ids_truncated"] = (
                    missing_limit is not None and len(sampled_missing_ids) < missing_count
                )
            exchange_gaps.append(row)

        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "optional_empty_exchanges": skipped_optional_empty_exchanges,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_counts_by_exchange,
            "authoritative_membership_total": authoritative_total,
            "missing_authoritative_membership_count": missing_total,
            "ready": missing_total == 0,
            "missing_limit_per_exchange": missing_limit_per_exchange,
            "exchange_gaps": exchange_gaps,
            "targeted_missing_instrument_ids_by_exchange": (
                targeted_missing_ids_by_exchange
                if include_missing_instrument_ids
                else {}
            ),
        }

    async def run_industry_standard_gap_fill_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        missing_limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Detect authoritative-membership gaps and run a targeted strict Shenwan sync."""
        coverage_before = await self.get_research_industry_standard_coverage_gaps(
            exchanges=exchanges,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            missing_limit_per_exchange=missing_limit_per_exchange,
            include_missing_instrument_ids=True,
        )
        instrument_ids_by_exchange = {
            exchange: instrument_ids
            for exchange, instrument_ids in (
                coverage_before.get("targeted_missing_instrument_ids_by_exchange") or {}
            ).items()
            if instrument_ids
        }
        targeted_exchanges = list(instrument_ids_by_exchange)
        targeted_instrument_count = sum(
            len(instrument_ids) for instrument_ids in instrument_ids_by_exchange.values()
        )

        if targeted_instrument_count == 0:
            return {
                "status": "skipped",
                "reason": "no_missing_authoritative_memberships",
                "requested": {
                    "exchanges": exchanges,
                    "taxonomy_system": taxonomy_system,
                    "taxonomy_version": taxonomy_version,
                    "missing_limit_per_exchange": missing_limit_per_exchange,
                    "budget_mode": budget_mode,
                    "allow_paid_proxy": allow_paid_proxy,
                },
                "coverage_before": coverage_before,
                "coverage_after": coverage_before,
                "targeted_exchanges": [],
                "targeted_instrument_count": 0,
                "targeted_missing_instrument_ids_by_exchange": {},
                "sync": {"status": "skipped", "reason": "no_missing_authoritative_memberships"},
            }

        sync_result = await self.run_industry_standard_sync(
            exchanges=targeted_exchanges,
            instrument_ids_by_exchange=instrument_ids_by_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        coverage_after = await self.get_research_industry_standard_coverage_gaps(
            exchanges=exchanges,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            missing_limit_per_exchange=missing_limit_per_exchange,
            include_missing_instrument_ids=True,
        )
        missing_before = int(
            coverage_before.get("missing_authoritative_membership_count", 0)
        )
        missing_after = int(
            coverage_after.get("missing_authoritative_membership_count", 0)
        )
        repaired_instrument_count = max(missing_before - missing_after, 0)

        sync_status = str(sync_result.get("status", "failed"))
        if sync_status == "failed":
            status = "failed"
        elif missing_after == 0:
            status = "success"
        elif repaired_instrument_count > 0 or sync_status in {"success", "degraded"}:
            status = "degraded"
        else:
            status = sync_status

        return {
            "status": status,
            "requested": {
                "exchanges": exchanges,
                "taxonomy_system": taxonomy_system,
                "taxonomy_version": taxonomy_version,
                "missing_limit_per_exchange": missing_limit_per_exchange,
                "budget_mode": budget_mode,
                "allow_paid_proxy": allow_paid_proxy,
            },
            "targeted_exchanges": targeted_exchanges,
            "targeted_instrument_count": targeted_instrument_count,
            "targeted_missing_instrument_ids_by_exchange": instrument_ids_by_exchange,
            "coverage_before": coverage_before,
            "coverage_after": coverage_after,
            "repaired_instrument_count": repaired_instrument_count,
            "remaining_missing_instrument_count": missing_after,
            "sync": sync_result,
        }

    async def get_research_industry(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 industry membership。"""
        storage = self._require_research_storage()
        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            raise RuntimeError("research industry module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        membership = await asyncio.to_thread(
            storage.get_industry_membership,
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if membership is not None:
            return membership

        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and self._module_allows_optional_empty_exchange(
            "industry",
            instrument.get("exchange"),
        ):
            return self._build_empty_industry_response(
                instrument,
                include_snapshot=include_snapshot,
            )
        return None

    async def get_research_industry_as_of(
        self,
        instrument_id: str,
        as_of_date: str,
        *,
        taxonomy_system: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域行业归属的时点化视图 (REQ-07.2)。"""
        storage = self._require_research_storage()
        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            raise RuntimeError("research industry module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        return await asyncio.to_thread(
            storage.get_industry_membership_as_of,
            normalized_id,
            as_of_date,
            taxonomy_system=taxonomy_system,
            include_snapshot=include_snapshot,
        )

    async def get_research_risk_free_rate(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        order: str = "asc",
    ) -> Dict[str, Any]:
        """读取无风险利率序列观测值 (REQ-13)。无数据返回空序列而非报错。"""
        storage = self._require_research_storage()
        if limit is not None:
            return await asyncio.to_thread(storage.get_risk_free_rate_page, series_id,
                                           start_date=start_date, end_date=end_date,
                                           order=order, limit=limit, offset=offset)
        series_list = await asyncio.to_thread(storage.list_risk_free_rate_series)
        series_meta = next(
            (s for s in series_list if s.get("series_id") == series_id), None
        )
        observations = await asyncio.to_thread(
            storage.get_risk_free_rate_observations,
            series_id,
            start_date=start_date,
            end_date=end_date,
        )
        return {
            "series_id": series_id,
            "series": series_meta,
            "observations": observations,
            "total": len(observations),
        }

    async def list_research_risk_free_rate_series(self) -> List[Dict[str, Any]]:
        """列出所有无风险利率序列定义 (REQ-13)。"""
        storage = self._require_research_storage()
        return await asyncio.to_thread(storage.list_risk_free_rate_series)

    async def sync_risk_free_rate(
        self, *, data_as_of: Optional[str] = None
    ) -> Dict[str, Any]:
        """采集无风险利率序列写入研究存储 (REQ-13, 写入侧)。"""
        from research.risk_free_rate_sync import RiskFreeRateSyncService

        storage = self._require_research_storage()
        service = RiskFreeRateSyncService(storage)
        return await asyncio.to_thread(service.sync, data_as_of=data_as_of)

    async def list_research_industry_taxonomy(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        industry_level: Optional[int] = None,
        parent_code: Optional[str] = None,
        industry_code: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        active_only: bool = True,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """读取研究域标准行业 taxonomy 节点。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )

        items = await asyncio.to_thread(
            storage.list_industry_taxonomy_records,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            industry_level=industry_level,
            parent_code=parent_code,
            industry_code=industry_code,
            sw_index_code=sw_index_code,
            active_only=active_only,
            limit=limit,
            offset=offset,
        )
        total = await asyncio.to_thread(
            storage.count_industry_taxonomy_records,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            industry_level=industry_level,
            parent_code=parent_code,
            industry_code=industry_code,
            sw_index_code=sw_index_code,
            active_only=active_only,
        )
        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "industry_level": industry_level,
            "parent_code": parent_code,
            "industry_code": industry_code,
            "sw_index_code": sw_index_code,
            "active_only": active_only,
            "limit": limit,
            "offset": offset,
            "total": total,
            "items": items,
        }

    async def list_research_industry_component_sets(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        industry_code: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_symbols: bool = True,
    ) -> Dict[str, Any]:
        """读取研究域标准行业成分缓存。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        resolved_industry_code = industry_code
        missing_reason = None

        if sw_index_code and not resolved_industry_code:
            taxonomy_nodes = await asyncio.to_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=resolved_taxonomy_system,
                taxonomy_version=resolved_taxonomy_version,
                sw_index_code=sw_index_code,
                active_only=True,
                limit=1,
                offset=0,
            )
            if taxonomy_nodes:
                resolved_industry_code = str(taxonomy_nodes[0]["industry_code"])
            else:
                missing_reason = "taxonomy_alias_not_found"

        if missing_reason and not resolved_industry_code:
            items = []
            total = 0
        else:
            items = await asyncio.to_thread(
                storage.list_industry_component_set_records,
                taxonomy_system=resolved_taxonomy_system,
                taxonomy_version=resolved_taxonomy_version,
                industry_code=resolved_industry_code,
                max_age_days=max_age_days,
                limit=limit,
                offset=offset,
                include_symbols=include_symbols,
            )
            total = await asyncio.to_thread(
                storage.count_industry_component_sets,
                taxonomy_system=resolved_taxonomy_system,
                taxonomy_version=resolved_taxonomy_version,
                industry_code=resolved_industry_code,
                max_age_days=max_age_days,
            )
            if total == 0:
                items, total = await asyncio.to_thread(
                    storage.list_industry_component_set_records_from_memberships,
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                    industry_code=resolved_industry_code,
                    max_age_days=max_age_days,
                    limit=limit,
                    offset=offset,
                    include_symbols=include_symbols,
                )
        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "industry_code": industry_code,
            "sw_index_code": sw_index_code,
            "resolved_industry_code": resolved_industry_code,
            "missing_reason": missing_reason,
            "max_age_days": max_age_days,
            "include_symbols": include_symbols,
            "limit": limit,
            "offset": offset,
            "total": total,
            "items": items,
        }

    async def list_research_industry_index_analysis(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        index_type: Optional[str] = None,
        trade_date: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        include_payload: bool = True,
    ) -> Dict[str, Any]:
        """读取申万行业指数分析日度数据。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )

        items = await asyncio.to_thread(
            storage.list_industry_index_analysis_daily,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            sw_index_code=sw_index_code,
            index_type=index_type,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            offset=offset,
            include_payload=include_payload,
        )
        total = await asyncio.to_thread(
            storage.count_industry_index_analysis_daily,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            sw_index_code=sw_index_code,
            index_type=index_type,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
        )
        summary = await asyncio.to_thread(
            storage.summarize_industry_index_analysis_daily,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
        )
        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "sw_index_code": sw_index_code,
            "index_type": index_type,
            "trade_date": trade_date,
            "start_date": start_date,
            "end_date": end_date,
            "include_payload": include_payload,
            "limit": limit,
            "offset": offset,
            "total": total,
            "summary": summary,
            "field_units": self._industry_index_analysis_field_units(),
            "items": items,
        }

    async def get_research_industry_index_analysis_latest(
        self,
        sw_index_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_payload: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取单个申万指数代码的最新行业指数分析数据。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        return await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            sw_index_code=sw_index_code,
            include_payload=include_payload,
        )

    async def get_research_industry_index_analysis_latest_by_taxonomy(
        self,
        industry_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_payload: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """通过 taxonomy 显式 index alias 读取最新申万指数分析 benchmark。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        nodes = await asyncio.to_thread(
            storage.list_industry_taxonomy_records,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            industry_code=industry_code,
            active_only=True,
            limit=1,
            offset=0,
        )
        if not nodes:
            return None

        node = nodes[0]
        sw_index_code = node.get("sw_index_code")
        if not sw_index_code:
            return {
                "taxonomy_system": resolved_taxonomy_system,
                "taxonomy_version": resolved_taxonomy_version,
                "industry_code": industry_code,
                "sw_index_code": None,
                "missing_reason": "taxonomy_node_has_no_sw_index_code",
                "taxonomy_node": node,
                "index_analysis": None,
            }

        latest = await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            sw_index_code=str(sw_index_code),
            include_payload=include_payload,
        )
        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "industry_code": industry_code,
            "sw_index_code": str(sw_index_code),
            "missing_reason": None if latest else "index_analysis_not_found",
            "taxonomy_node": node,
            "index_analysis": latest,
        }

    async def _get_research_industry_index_benchmark_for_membership(
        self,
        storage: Any,
        industry_membership: Optional[Dict[str, Any]],
        benchmark_field: Optional[str],
        *,
        include_payload: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Resolve official SWS index-analysis benchmark from explicit membership aliases."""
        if not industry_membership or not benchmark_field:
            return None
        alias_field_map = {
            "sw_l1_code": "sw_l1_index_code",
            "sw_l2_code": "sw_l2_index_code",
            "sw_l3_code": "sw_l3_index_code",
        }
        alias_field = alias_field_map.get(str(benchmark_field))
        if not alias_field:
            return None

        sw_index_code = str(industry_membership.get(alias_field) or "").strip()
        payload = {
            "benchmark_field": benchmark_field,
            "alias_field": alias_field,
            "sw_index_code": sw_index_code or None,
            "missing_reason": None,
            "index_analysis": None,
        }
        if not sw_index_code:
            payload["missing_reason"] = "membership_has_no_sw_index_alias"
            return payload

        latest = await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=industry_membership.get("taxonomy_system", "sw"),
            taxonomy_version=industry_membership.get("taxonomy_version"),
            sw_index_code=sw_index_code,
            include_payload=include_payload,
        )
        payload["index_analysis"] = latest
        if latest is None:
            payload["missing_reason"] = "index_analysis_not_found"
        return payload

    async def list_research_official_industry_code_mappings(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        mapping_status: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
    ) -> Dict[str, Any]:
        """读取 official Shenwan six-digit code 映射缓存列表。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )

        items = await asyncio.to_thread(
            storage.list_official_industry_code_mappings,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            mapping_status=mapping_status,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
        )
        total = await asyncio.to_thread(
            storage.count_official_industry_code_mappings,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            mapping_status=mapping_status,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
        )
        mapping_status_counts = await asyncio.to_thread(
            storage.summarize_official_industry_code_mappings,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
        )
        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "mapping_status": mapping_status,
            "source": source,
            "source_mode": source_mode,
            "max_age_days": max_age_days,
            "limit": limit,
            "offset": offset,
            "total": total,
            "mapping_status_counts": mapping_status_counts,
            "items": items,
        }

    async def get_research_official_industry_code_mapping(
        self,
        official_industry_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_mapping: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取单条 official Shenwan six-digit code 映射缓存。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        return await asyncio.to_thread(
            storage.get_official_industry_code_mapping,
            official_industry_code,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            include_mapping=include_mapping,
        )

    async def list_research_unmapped_official_industry_code_backlog(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
        override_candidate_ready_only: bool = False,
    ) -> Dict[str, Any]:
        """读取 unmapped official-code backlog 视图。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        backlog_review_cfg = self._official_mapping_backlog_review_config(standard_cfg)

        items = await asyncio.to_thread(
            storage.list_unmapped_official_industry_code_backlog,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
        )
        backlog_summary = await asyncio.to_thread(
            storage.summarize_unmapped_official_industry_code_backlog,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
        )
        enriched_items = [
            self._enrich_unmapped_backlog_item(item, backlog_review_cfg)
            for item in items
        ]
        if override_candidate_ready_only:
            enriched_items = [
                item
                for item in enriched_items
                if bool(item.get("override_candidate_ready"))
            ]

        review_priority_counts: Dict[str, int] = {}
        override_candidate_total = 0
        filtered_current_classification_total = 0
        for item in enriched_items:
            priority = str(item.get("review_priority") or "unknown")
            review_priority_counts[priority] = review_priority_counts.get(priority, 0) + 1
            if bool(item.get("override_candidate_ready")):
                override_candidate_total += 1
            filtered_current_classification_total += int(
                item.get("current_classification_count", 0) or 0
            )

        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "source": source,
            "source_mode": source_mode,
            "max_age_days": max_age_days,
            "limit": limit,
            "offset": offset,
            "total": len(enriched_items)
            if override_candidate_ready_only
            else int(backlog_summary.get("official_code_total", 0)),
            "current_classification_total": filtered_current_classification_total
            if override_candidate_ready_only
            else int(backlog_summary.get("current_classification_total", 0)),
            "override_candidate_total": override_candidate_total,
            "review_priority_counts": review_priority_counts,
            "items": enriched_items,
        }

    async def list_research_official_mapping_override_candidates(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
    ) -> Dict[str, Any]:
        """导出可进入 manual_overrides 审核的 official-code 候选集合。"""
        backlog_payload = await self.list_research_unmapped_official_industry_code_backlog(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
            override_candidate_ready_only=True,
        )
        manual_overrides: Dict[str, Dict[str, Any]] = {}
        for item in backlog_payload.get("items", []):
            suggestion = item.get("manual_override_suggestion") or {}
            official_industry_code = suggestion.get("official_industry_code")
            taxonomy_industry_code = suggestion.get("taxonomy_industry_code")
            if not official_industry_code or not taxonomy_industry_code:
                continue
            manual_overrides[str(official_industry_code)] = {
                "taxonomy_industry_code": str(taxonomy_industry_code),
                "confidence": suggestion.get("confidence"),
                "reason": suggestion.get("reason"),
            }

        return {
            "taxonomy_system": backlog_payload.get("taxonomy_system"),
            "taxonomy_version": backlog_payload.get("taxonomy_version"),
            "source": backlog_payload.get("source"),
            "source_mode": backlog_payload.get("source_mode"),
            "max_age_days": backlog_payload.get("max_age_days"),
            "limit": backlog_payload.get("limit"),
            "offset": backlog_payload.get("offset"),
            "total": backlog_payload.get("total", 0),
            "current_classification_total": backlog_payload.get(
                "current_classification_total", 0
            ),
            "override_candidate_total": backlog_payload.get(
                "override_candidate_total", 0
            ),
            "review_priority_counts": backlog_payload.get(
                "review_priority_counts", {}
            ),
            "manual_overrides": manual_overrides,
            "items": backlog_payload.get("items", []),
        }

    async def get_research_official_mapping_override_review(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        include_mapping: bool = True,
        attention_only: bool = False,
        review_status: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """聚合 configured/ready/applied official override 的审阅视图。"""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        configured_overrides = self._configured_official_mapping_overrides(standard_cfg)
        ready_payload = await self.list_research_official_mapping_override_candidates(
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=500,
            offset=0,
            include_mapping=include_mapping,
        )
        persisted_rows = await asyncio.to_thread(
            storage.get_official_industry_code_mappings,
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            max_age_days=max_age_days,
        )

        applied_overrides: Dict[str, Dict[str, Any]] = {}
        for row in persisted_rows:
            mapping = row.get("mapping") or {}
            if str(mapping.get("mapping_source") or "") != "manual_override":
                continue
            official_industry_code = str(row.get("official_industry_code") or "").strip()
            if not official_industry_code:
                continue
            applied_overrides[official_industry_code] = {
                "official_industry_code": official_industry_code,
                "taxonomy_industry_code": row.get("mapped_industry_code")
                or row.get("best_taxonomy_industry_code"),
                "mapping_source": mapping.get("mapping_source"),
                "override_reason": mapping.get("override_reason"),
                "built_at": row.get("built_at"),
                "source": row.get("source"),
                "source_mode": row.get("source_mode"),
            }

        ready_candidates = {
            str(code): dict(payload)
            for code, payload in (ready_payload.get("manual_overrides") or {}).items()
        }
        union_codes = sorted(
            set(configured_overrides)
            | set(ready_candidates)
            | set(applied_overrides)
        )
        requested_statuses = {
            str(status).strip()
            for status in (review_status or [])
            if str(status).strip()
        }

        items: List[Dict[str, Any]] = []
        for official_industry_code in union_codes:
            configured_override = configured_overrides.get(official_industry_code)
            ready_candidate = ready_candidates.get(official_industry_code)
            applied_override = applied_overrides.get(official_industry_code)
            review_status, status_reason = self._classify_official_override_review_status(
                configured_override=configured_override,
                ready_candidate=ready_candidate,
                applied_override=applied_override,
            )
            items.append(
                {
                    "official_industry_code": official_industry_code,
                    "review_status": review_status,
                    "status_reason": status_reason,
                    "configured_override": configured_override,
                    "ready_candidate": ready_candidate,
                    "applied_override": applied_override,
                }
            )

        if attention_only:
            items = [
                item
                for item in items
                if str(item.get("review_status") or "") != "configured_and_applied"
            ]
        if requested_statuses:
            items = [
                item
                for item in items
                if str(item.get("review_status") or "") in requested_statuses
            ]

        status_counts: Dict[str, int] = {}
        pending_manual_overrides: Dict[str, Dict[str, Any]] = {}
        for item in items:
            item_review_status = str(item.get("review_status") or "")
            status_counts[item_review_status] = status_counts.get(item_review_status, 0) + 1
            ready_candidate = item.get("ready_candidate")
            if item_review_status == "ready_candidate_pending_config" and ready_candidate:
                pending_manual_overrides[str(item.get("official_industry_code"))] = dict(
                    ready_candidate
                )

        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "source": source,
            "source_mode": source_mode,
            "max_age_days": max_age_days,
            "attention_only": attention_only,
            "review_status": sorted(requested_statuses),
            "configured_override_total": len(configured_overrides),
            "ready_candidate_total": int(ready_payload.get("override_candidate_total", 0)),
            "applied_override_total": len(applied_overrides),
            "pending_manual_override_total": len(pending_manual_overrides),
            "status_counts": status_counts,
            "pending_manual_overrides": pending_manual_overrides,
            "items": items,
        }

    async def get_research_industry_standard_readiness(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return strict Shenwan readiness and relative-valuation rollout status."""
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_taxonomy_system = taxonomy_system or standard_cfg.get(
            "taxonomy_system", "sw"
        )
        resolved_taxonomy_version = taxonomy_version or standard_cfg.get(
            "taxonomy_version"
        )
        mapping_cfg = standard_cfg.get("official_mapping", {})
        readiness_backlog_limit = int(mapping_cfg.get("readiness_backlog_limit", 5))
        readiness_override_review_limit = int(
            mapping_cfg.get("readiness_override_review_limit", 5)
        )
        markets = list(self.research_config.markets)
        optional_empty_exchanges = set()
        if not bool(standard_cfg.get("classification_primary_enabled", False)):
            optional_empty_exchanges = get_optional_empty_exchanges(
                self.research_config,
                "industry",
            )

        target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
            markets,
            excluded_exchanges=optional_empty_exchanges,
        )

        def _load_storage_state() -> Dict[str, Any]:
            return {
                "mapping_counts": storage.summarize_official_industry_code_mappings(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
                "mapping_cache_info": storage.get_latest_official_industry_code_mapping_cache_info(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
                "official_classifications": storage.summarize_official_industry_classifications(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
                "memberships": storage.summarize_industry_memberships(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
                "authoritative_by_exchange": storage.count_industry_memberships_by_exchange(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                    mapping_status="authoritative",
                ),
                "unmapped_backlog_summary": storage.summarize_unmapped_official_industry_code_backlog(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
                "top_unmapped_backlog": storage.list_unmapped_official_industry_code_backlog(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                    limit=readiness_backlog_limit,
                    offset=0,
                    include_mapping=False,
                ),
                "index_analysis": storage.summarize_industry_index_analysis_daily(
                    taxonomy_system=resolved_taxonomy_system,
                    taxonomy_version=resolved_taxonomy_version,
                ),
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        override_review = await self.get_research_official_mapping_override_review(
            taxonomy_system=resolved_taxonomy_system,
            taxonomy_version=resolved_taxonomy_version,
            include_mapping=True,
        )
        mapping_counts = storage_state["mapping_counts"]
        mapping_cache_info = storage_state["mapping_cache_info"]
        official_classifications = storage_state["official_classifications"]
        memberships = storage_state["memberships"]
        authoritative_by_exchange = storage_state["authoritative_by_exchange"]
        unmapped_backlog_summary = storage_state["unmapped_backlog_summary"]
        top_unmapped_backlog = storage_state["top_unmapped_backlog"]
        index_analysis_summary = storage_state["index_analysis"]

        latest_built_at = None if not mapping_cache_info else mapping_cache_info.get("built_at")
        latest_updated_at = None if not mapping_cache_info else mapping_cache_info.get("updated_at")
        cache_max_age_days = int(mapping_cfg.get("cache_max_age_days", 7))
        minimum_mapping_rows = int(mapping_cfg.get("minimum_mapping_rows", 0))
        minimum_mapped_rows = int(mapping_cfg.get("minimum_mapped_rows", 0))
        mapping_total = int(mapping_counts.get("mapped", 0) + mapping_counts.get("unmapped", 0))
        mapped_count = int(mapping_counts.get("mapped", 0))
        unmapped_count = int(mapping_counts.get("unmapped", 0))

        cache_fresh = False
        if latest_built_at:
            try:
                built_at_dt = datetime.fromisoformat(str(latest_built_at))
                cache_fresh = get_shanghai_time() - built_at_dt <= timedelta(days=cache_max_age_days)
            except ValueError:
                cache_fresh = False

        meets_minimum_rows = mapping_total >= minimum_mapping_rows
        meets_minimum_mapped_rows = mapped_count >= minimum_mapped_rows

        classification_total = int(official_classifications.get("total", 0))
        membership_total = int(memberships.get("total", 0))
        authoritative_total = int(memberships.get("counts", {}).get("authoritative", 0))
        unmapped_backlog_current_total = int(
            unmapped_backlog_summary.get("current_classification_total", 0)
        )
        override_status_counts = dict(override_review.get("status_counts", {}) or {})
        attention_status_counts = {
            status: int(count)
            for status, count in override_status_counts.items()
            if status != "configured_and_applied" and int(count or 0) > 0
        }
        override_requires_attention = bool(attention_status_counts)
        override_top_items = [
            {
                "official_industry_code": item.get("official_industry_code"),
                "review_status": item.get("review_status"),
                "status_reason": item.get("status_reason"),
            }
            for item in (override_review.get("items", []) or [])
            if str(item.get("review_status") or "") != "configured_and_applied"
        ][:readiness_override_review_limit]

        exchange_coverage = []
        for exchange in markets:
            target_instruments = int(target_by_exchange.get(exchange, 0))
            authoritative_memberships = int(authoritative_by_exchange.get(exchange, 0))
            coverage_ratio = (
                authoritative_memberships / target_instruments
                if target_instruments > 0
                else 1.0
            )
            exchange_coverage.append(
                {
                    "exchange": exchange,
                    "target_instruments": target_instruments,
                    "authoritative_memberships": authoritative_memberships,
                    "coverage_ratio": coverage_ratio,
                    "ready": authoritative_memberships >= target_instruments,
                }
            )

        blockers: List[str] = []
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if target_total > 0 and authoritative_total < target_total:
            blockers.append("authoritative_membership_coverage_incomplete")

        industry_standard_ready = len(blockers) == 0
        valuation_relative_cfg = self.research_config.modules.get("valuation", {}).get(
            "relative", {}
        )
        require_authoritative = bool(
            valuation_relative_cfg.get("require_authoritative", True)
        )
        if require_authoritative:
            relative_valuation_ready = industry_standard_ready
            relative_valuation_blockers = blockers.copy()
        else:
            membership_coverage_ready = target_total > 0 and membership_total >= target_total
            relative_valuation_ready = membership_coverage_ready
            relative_valuation_blockers = (
                [] if membership_coverage_ready else ["membership_coverage_incomplete"]
            )

        return {
            "taxonomy_system": resolved_taxonomy_system,
            "taxonomy_version": resolved_taxonomy_version,
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "official_mapping_cache": {
                "total": mapping_total,
                "mapped": mapped_count,
                "unmapped": unmapped_count,
                "latest_built_at": latest_built_at,
                "latest_updated_at": latest_updated_at,
                "source": None if not mapping_cache_info else mapping_cache_info.get("source"),
                "source_mode": None if not mapping_cache_info else mapping_cache_info.get("source_mode"),
                "cache_max_age_days": cache_max_age_days,
                "minimum_mapping_rows": minimum_mapping_rows,
                "minimum_mapped_rows": minimum_mapped_rows,
                "fresh": cache_fresh,
                "meets_minimum_rows": meets_minimum_rows,
                "meets_minimum_mapped_rows": meets_minimum_mapped_rows,
            },
            "official_classifications": {
                "total": classification_total,
                "counts": official_classifications.get("counts", {}),
                "latest_updated_at": official_classifications.get("latest_updated_at"),
                "latest_data_as_of": official_classifications.get("latest_official_update_time"),
                "meets_target_universe": classification_total >= target_total if target_total > 0 else False,
            },
            "memberships": {
                "total": membership_total,
                "counts": memberships.get("counts", {}),
                "latest_updated_at": memberships.get("latest_updated_at"),
                "latest_data_as_of": memberships.get("latest_data_as_of"),
                "meets_target_universe": authoritative_total >= target_total if target_total > 0 else False,
            },
            "unmapped_backlog": {
                "official_code_total": int(
                    unmapped_backlog_summary.get("official_code_total", 0)
                ),
                "current_classification_total": unmapped_backlog_current_total,
                "top_items": [
                    {
                        "official_industry_code": item.get("official_industry_code"),
                        "best_taxonomy_industry_code": item.get(
                            "best_taxonomy_industry_code"
                        ),
                        "current_classification_count": int(
                            item.get("current_classification_count", 0)
                        ),
                        "impacted_exchange_counts": item.get(
                            "impacted_exchange_counts", {}
                        ),
                        "sample_instruments": item.get("sample_instruments", []),
                    }
                    for item in top_unmapped_backlog
                ],
            },
            "override_review": {
                "requires_attention": override_requires_attention,
                "configured_override_total": int(
                    override_review.get("configured_override_total", 0)
                ),
                "ready_candidate_total": int(
                    override_review.get("ready_candidate_total", 0)
                ),
                "applied_override_total": int(
                    override_review.get("applied_override_total", 0)
                ),
                "pending_manual_override_total": int(
                    override_review.get("pending_manual_override_total", 0)
                ),
                "status_counts": override_status_counts,
                "top_items": override_top_items,
            },
            "exchange_coverage": exchange_coverage,
            "industry_standard_ready": industry_standard_ready,
            "blockers": blockers,
            "relative_valuation": {
                "require_authoritative": require_authoritative,
                "benchmark_level": int(valuation_relative_cfg.get("benchmark_level", 2)),
                "ready": relative_valuation_ready,
                "blockers": relative_valuation_blockers,
            },
            "index_analysis": {
                "enabled": bool(
                    self.research_config.sources.get("swsresearch", {})
                    .get("index_analysis", {})
                    .get("enabled", False)
                ),
                "total": int(index_analysis_summary.get("total", 0)),
                "distinct_index_codes": int(
                    index_analysis_summary.get("distinct_index_codes", 0)
                ),
                "latest_trade_date": index_analysis_summary.get("latest_trade_date"),
                "latest_updated_at": index_analysis_summary.get("latest_updated_at"),
                "index_type_counts": index_analysis_summary.get("index_type_counts", {}),
            },
        }

    @staticmethod
    def _official_mapping_backlog_review_config(
        standard_cfg: Dict[str, Any],
    ) -> Dict[str, Any]:
        mapping_cfg = standard_cfg.get("official_mapping", {})
        review_cfg = mapping_cfg.get("backlog_review", {})
        return {
            "minimum_current_classification_count": max(
                1, int(review_cfg.get("minimum_current_classification_count", 1))
            ),
            "minimum_overlap_count": max(
                1, int(review_cfg.get("minimum_overlap_count", 1))
            ),
            "minimum_precision": float(review_cfg.get("minimum_precision", 0.0)),
            "minimum_recall": float(review_cfg.get("minimum_recall", 0.0)),
            "minimum_top_candidate_overlap_gap": max(
                0, int(review_cfg.get("minimum_top_candidate_overlap_gap", 0))
            ),
        }

    @staticmethod
    def _configured_official_mapping_overrides(
        standard_cfg: Dict[str, Any],
    ) -> Dict[str, Dict[str, Any]]:
        raw = (
            standard_cfg.get("official_mapping", {}).get("manual_overrides", {}) or {}
        )
        if not isinstance(raw, dict):
            return {}
        normalized: Dict[str, Dict[str, Any]] = {}
        for official_industry_code, payload in raw.items():
            code = str(official_industry_code or "").strip()
            if not code or not isinstance(payload, dict):
                continue
            taxonomy_industry_code = str(
                payload.get("taxonomy_industry_code") or ""
            ).strip()
            if not taxonomy_industry_code:
                continue
            normalized[code] = {
                "taxonomy_industry_code": taxonomy_industry_code,
                "confidence": payload.get("confidence"),
                "reason": payload.get("reason"),
            }
        return normalized

    @staticmethod
    def _classify_official_override_review_status(
        *,
        configured_override: Optional[Dict[str, Any]],
        ready_candidate: Optional[Dict[str, Any]],
        applied_override: Optional[Dict[str, Any]],
    ) -> Tuple[str, str]:
        configured_code = (
            str(configured_override.get("taxonomy_industry_code") or "").strip()
            if configured_override
            else ""
        )
        ready_code = (
            str(ready_candidate.get("taxonomy_industry_code") or "").strip()
            if ready_candidate
            else ""
        )
        applied_code = (
            str(applied_override.get("taxonomy_industry_code") or "").strip()
            if applied_override
            else ""
        )

        if configured_override and applied_override:
            if configured_code and configured_code == applied_code:
                if ready_candidate and ready_code and ready_code != configured_code:
                    return (
                        "configured_ready_candidate_mismatch",
                        "ready_candidate_differs_from_configured_override",
                    )
                return (
                    "configured_and_applied",
                    "configured_override_reflected_in_mapping_cache",
                )
            return (
                "configured_applied_mismatch",
                "applied_manual_override_differs_from_current_config",
            )

        if configured_override and not applied_override:
            if ready_candidate and ready_code and ready_code != configured_code:
                return (
                    "configured_ready_candidate_mismatch",
                    "configured_override_differs_from_ready_candidate",
                )
            return (
                "configured_not_applied",
                "configured_override_not_reflected_in_mapping_cache",
            )

        if applied_override and not configured_override:
            return (
                "applied_not_configured",
                "mapping_cache_contains_manual_override_without_config_entry",
            )

        if ready_candidate and not configured_override:
            return (
                "ready_candidate_pending_config",
                "ready_candidate_not_yet_configured",
            )

        return ("review_only", "review_state_could_not_be_classified")

    @staticmethod
    def _enrich_unmapped_backlog_item(
        item: Dict[str, Any],
        review_cfg: Dict[str, Any],
    ) -> Dict[str, Any]:
        enriched = dict(item)
        mapping_payload = enriched.get("mapping") or {}
        candidate_rankings = list(mapping_payload.get("candidate_rankings") or [])
        current_count = int(enriched.get("current_classification_count", 0) or 0)
        best_candidate = candidate_rankings[0] if candidate_rankings else None
        second_candidate = (
            candidate_rankings[1] if len(candidate_rankings) > 1 else None
        )
        candidate_count = len(candidate_rankings)
        top_gap = None
        if best_candidate is not None and second_candidate is not None:
            top_gap = int(best_candidate.get("overlap_count", 0) or 0) - int(
                second_candidate.get("overlap_count", 0) or 0
            )

        has_current_impact = (
            current_count >= review_cfg["minimum_current_classification_count"]
        )
        has_best_candidate = bool(
            best_candidate
            and str(best_candidate.get("taxonomy_industry_code") or "").strip()
        )
        candidate_strength_ready = (
            has_best_candidate
            and int(best_candidate.get("overlap_count", 0) or 0)
            >= review_cfg["minimum_overlap_count"]
            and float(best_candidate.get("precision", 0.0) or 0.0)
            >= review_cfg["minimum_precision"]
            and float(best_candidate.get("recall", 0.0) or 0.0)
            >= review_cfg["minimum_recall"]
        )
        gap_ready = second_candidate is None or (
            top_gap is not None
            and top_gap >= review_cfg["minimum_top_candidate_overlap_gap"]
        )
        override_candidate_ready = (
            has_current_impact and has_best_candidate and candidate_strength_ready and gap_ready
        )

        if override_candidate_ready:
            reason = (
                "single_strong_candidate_with_current_impact"
                if second_candidate is None
                else "top_candidate_clearly_leads_with_current_impact"
            )
            priority = "high"
        elif not has_best_candidate:
            reason = "no_candidate_rankings"
            priority = "low" if current_count <= 0 else "medium"
        elif not has_current_impact:
            reason = "no_current_impact"
            priority = "low"
        elif not candidate_strength_ready:
            reason = "candidate_strength_below_threshold"
            priority = "medium"
        else:
            reason = "top_candidate_gap_too_small"
            priority = "medium"

        enriched["review_priority"] = priority
        enriched["override_candidate_ready"] = override_candidate_ready
        enriched["override_candidate_reason"] = reason
        enriched["candidate_count"] = candidate_count
        enriched["top_candidate_overlap_gap"] = top_gap
        enriched["manual_override_suggestion"] = DataManager._build_manual_override_suggestion(
            enriched,
            best_candidate=best_candidate,
            override_candidate_ready=override_candidate_ready,
        )
        return enriched

    @staticmethod
    def _build_manual_override_suggestion(
        item: Dict[str, Any],
        *,
        best_candidate: Optional[Dict[str, Any]],
        override_candidate_ready: bool,
    ) -> Optional[Dict[str, Any]]:
        if not override_candidate_ready or not best_candidate:
            return None
        taxonomy_code = str(best_candidate.get("taxonomy_industry_code") or "").strip()
        if not taxonomy_code:
            return None

        official_code = str(item.get("official_industry_code") or "").strip()
        reason = (
            "Suggested from official mapping backlog: "
            f"{item.get('override_candidate_reason')} "
            f"(current_classification_count={int(item.get('current_classification_count', 0) or 0)}, "
            f"overlap={int(best_candidate.get('overlap_count', 0) or 0)}, "
            f"precision={float(best_candidate.get('precision', 0.0) or 0.0):.4f}, "
            f"recall={float(best_candidate.get('recall', 0.0) or 0.0):.4f})"
        )
        return {
            "official_industry_code": official_code,
            "taxonomy_industry_code": taxonomy_code,
            "confidence": "review_candidate",
            "reason": reason,
        }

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

        if self.research_storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        from research.financial_summary_sync import FinancialSummaryShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name='financial_summary_shadow_sync',
        )
        service = FinancialSummaryShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='shareholder_shadow_sync',
        )
        service = ShareholderShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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

        from research.shareholder_incremental_sync import ShareholderIncrementalSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name='shareholder_incremental_sync',
        )
        service = ShareholderIncrementalSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

    async def get_research_shareholder_readiness(self) -> Dict[str, Any]:
        """Return shareholder-domain readiness and rollout blockers."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("shareholders", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config,
            "shareholders",
        )

        target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
            markets,
            excluded_exchanges=optional_empty_exchanges,
        )

        def _load_storage_state() -> Dict[str, Any]:
            summary = storage.summarize_shareholder_snapshots()
            target_exchanges = [
                exchange
                for exchange in markets
                if exchange not in optional_empty_exchanges
            ]
            if target_exchanges != markets and hasattr(
                storage,
                "summarize_shareholder_snapshots_by_exchanges",
            ):
                target_summary = storage.summarize_shareholder_snapshots_by_exchanges(
                    target_exchanges
                )
            else:
                target_summary = summary
            return {
                "summary": summary,
                "target_summary": target_summary,
                "by_exchange": storage.count_shareholder_snapshots_by_exchange(),
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        summary = storage_state["summary"]
        target_summary = storage_state["target_summary"]
        snapshots_by_exchange = storage_state["by_exchange"]

        enabled = bool(module_cfg.get("enabled", False))
        delivery_mode = str(module_cfg.get("delivery_mode", "free_best_effort"))
        required_mode = module_cfg.get("snapshot_api_requires_mode")
        required_scope = [
            str(scope).strip()
            for scope in module_cfg.get("allowed_scope", [])
            if str(scope).strip()
        ]
        snapshot_api_enabled = enabled and (
            not required_mode or delivery_mode == required_mode
        )

        target_instrument_ids: List[str] = []
        for exchange in markets:
            if str(exchange).strip().upper() in optional_empty_exchanges:
                continue
            target_instrument_ids.extend(
                await self._list_research_target_instrument_ids_by_exchange(exchange)
            )
        target_instrument_ids = sorted(set(target_instrument_ids))

        snapshot_total = int(target_summary.get("total", 0))
        missing_snapshot_count = max(target_total - snapshot_total, 0)
        scope_counts = {
            str(scope): int(count or 0)
            for scope, count in (target_summary.get("scope_counts") or {}).items()
            if str(scope).strip()
        }
        target_snapshot_rows = self._load_research_storage_state(
            lambda: storage.get_shareholder_snapshots(target_instrument_ids)
        ) if target_instrument_ids else {}

        exchange_coverage = []
        for exchange in markets:
            target_instruments = int(target_by_exchange.get(exchange, 0))
            snapshot_count = int(snapshots_by_exchange.get(exchange, 0))
            coverage_ratio = (
                snapshot_count / target_instruments if target_instruments > 0 else 1.0
            )
            exchange_coverage.append(
                {
                    "exchange": exchange,
                    "target_instruments": target_instruments,
                    "snapshot_count": snapshot_count,
                    "coverage_ratio": coverage_ratio,
                    "ready": snapshot_count >= target_instruments,
                }
            )

        scope_coverage = []
        for scope in required_scope:
            scope_snapshot_count = int(scope_counts.get(scope, 0))
            coverage_ratio = (
                scope_snapshot_count / target_total if target_total > 0 else 1.0
            )
            scope_coverage.append(
                {
                    "scope": scope,
                    "target_instruments": target_total,
                    "snapshot_count": scope_snapshot_count,
                    "coverage_ratio": coverage_ratio,
                    "ready": scope_snapshot_count >= target_total,
                }
            )

        complete_instrument_ids: List[str] = []
        for instrument_id, snapshot in target_snapshot_rows.items():
            actual_scope = actual_shareholder_coverage_scope(
                exchange=str(snapshot.get("exchange") or ""),
                snapshot_json=snapshot.get("snapshot"),
                holder_count=snapshot.get("holder_count"),
            )
            if set(required_scope).issubset(actual_scope):
                complete_instrument_ids.append(instrument_id)
        complete_instrument_count = len(complete_instrument_ids)
        missing_required_scope_count = max(target_total - complete_instrument_count, 0)

        blockers: List[str] = []
        if not enabled:
            blockers.append("shareholders_module_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if snapshot_total <= 0:
            blockers.append("no_shareholder_snapshots")
        if target_total > 0 and snapshot_total < target_total:
            blockers.append("shareholder_snapshot_coverage_incomplete")
        if target_total > 0 and missing_required_scope_count > 0:
            blockers.append("required_scope_coverage_incomplete")
        if required_mode and delivery_mode != required_mode:
            blockers.append("delivery_mode_gate_not_satisfied")

        ready = len(blockers) == 0 and snapshot_api_enabled

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "delivery_mode": delivery_mode,
            "snapshot_api_requires_mode": required_mode,
            "snapshot_api_enabled": snapshot_api_enabled,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "snapshot_total": snapshot_total,
            "missing_snapshot_count": missing_snapshot_count,
            "required_scope": required_scope,
            "coverage_status_counts": target_summary.get("coverage_status_counts", {}),
            "source_counts": target_summary.get("source_counts", {}),
            "source_mode_counts": target_summary.get("source_mode_counts", {}),
            "scope_counts": scope_counts,
            "complete_required_scope_instrument_count": complete_instrument_count,
            "missing_required_scope_count": missing_required_scope_count,
            "missing_required_scope_instrument_ids": sorted(
                set(target_instrument_ids) - set(complete_instrument_ids)
            )[:100],
            "latest_updated_at": target_summary.get("latest_updated_at"),
            "latest_data_as_of": target_summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "scope_coverage": scope_coverage,
            "ready_for_paid_high_availability_rollout": ready,
            "blockers": blockers,
        }

    async def get_research_financial_statements_readiness(self) -> Dict[str, Any]:
        """Return financial-statement warehouse readiness and rollout blockers."""
        from research.financial_statements_sync import build_financial_report_periods

        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("financial_statements", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config,
            "financial_statements",
        )
        target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
            markets,
            excluded_exchanges=optional_empty_exchanges,
        )
        target_instrument_ids: List[str] = []
        for exchange in markets:
            if str(exchange).strip().upper() in optional_empty_exchanges:
                continue
            target_instrument_ids.extend(
                await self._list_research_target_instrument_ids_by_exchange(exchange)
            )
        target_instrument_ids = sorted(set(target_instrument_ids))
        history_cfg = module_cfg.get("history", {})
        storage_cfg = module_cfg.get("storage", {})
        hot_anchor_policy = storage_cfg.get("hot_anchor_policy", {})
        expected_periods = build_financial_report_periods(
            baseline_report_period=str(
                history_cfg.get("baseline_report_period", "2024Q1")
            ),
            rolling_min_quarters=int(history_cfg.get("rolling_min_quarters", 8)),
            optional_anchor_period=history_cfg.get("optional_ttm_anchor_period"),
            include_optional_anchor=bool(
                hot_anchor_policy.get("include_ttm_anchor_period", True)
            ),
        )

        def _load_readiness() -> Dict[str, Any]:
            readiness_cfg = module_cfg.get("readiness", {})
            readiness = self._run_financial_storage_call(
                storage,
                "validate_financial_statement_readiness",
                expected_periods=expected_periods,
                instrument_ids=target_instrument_ids,
                required_core_facts=list(readiness_cfg.get("required_core_facts", [])),
                fallback_sources=list(
                    module_cfg.get("fallback_policy", {}).get(
                        "fallback_source_priority",
                        ["akshare"],
                    )
                ),
                readiness_config=readiness_cfg,
            )
            return readiness if isinstance(readiness, dict) else {}

        readiness = self._load_research_storage_state(_load_readiness)
        blockers = list(readiness.get("blockers", []))
        if not bool(module_cfg.get("enabled", False)):
            blockers.insert(0, "financial_statements_module_disabled")
        blockers = list(dict.fromkeys(str(item) for item in blockers if str(item)))
        ready = bool(readiness.get("ready_for_rollout", False)) and not blockers

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": bool(module_cfg.get("enabled", False)),
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "expected_report_periods": expected_periods,
            "readiness": readiness,
            "ready_for_rollout": ready,
            "blockers": blockers,
        }

    async def get_research_valuation_readiness(self) -> Dict[str, Any]:
        """Return valuation-domain readiness and rollout blockers."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config,
            "valuation",
        )

        target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
            markets,
            excluded_exchanges=optional_empty_exchanges,
        )

        relative_cfg = module_cfg.get("relative", {})
        metric_fields = [
            str(item)
            for item in relative_cfg.get("metric_variants", ["pe_ttm", "pb_mrq", "ps_ttm"])
            if str(item).strip()
        ]
        from research.valuation_service import ResearchValuationService

        history_identity = ResearchValuationService(module_cfg).history_identity()

        def _load_storage_state() -> Dict[str, Any]:
            metric_coverage: Dict[str, Any] = {}
            input_coverage: Dict[str, Any] = {}
            try:
                candidate = storage.summarize_valuation_metric_coverage(
                    metric_fields=metric_fields,
                    calc_method=history_identity["calc_method"],
                    calc_version=history_identity["calc_version"],
                    parameter_hash=history_identity["parameter_hash"],
                    parameter_hashes=history_identity.get("compatible_parameter_hashes"),
                )
                if isinstance(candidate, dict):
                    metric_coverage = candidate
            except Exception:
                metric_coverage = {}
            try:
                candidate = storage.summarize_valuation_input_coverage()
                if isinstance(candidate, dict):
                    input_coverage = candidate
            except Exception:
                input_coverage = {}
            return {
                "summary": storage.summarize_valuation_history(
                    calc_method=history_identity["calc_method"],
                    calc_version=history_identity["calc_version"],
                    parameter_hash=history_identity["parameter_hash"],
                    parameter_hashes=history_identity.get("compatible_parameter_hashes"),
                ),
                "by_exchange": storage.count_valuation_history_by_exchange(
                    calc_method=history_identity["calc_method"],
                    calc_version=history_identity["calc_version"],
                    parameter_hash=history_identity["parameter_hash"],
                    parameter_hashes=history_identity.get("compatible_parameter_hashes"),
                ),
                "metric_coverage": metric_coverage,
                "input_coverage": input_coverage,
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        summary = storage_state["summary"]
        valuation_by_exchange = storage_state["by_exchange"]
        metric_coverage = storage_state.get("metric_coverage", {})
        input_coverage = storage_state.get("input_coverage", {})

        enabled = bool(module_cfg.get("enabled", False))
        require_authoritative = bool(relative_cfg.get("require_authoritative", True))
        benchmark_level = int(relative_cfg.get("benchmark_level", 2))
        benchmark_field = str(relative_cfg.get("benchmark_field", "sw_l2_code"))

        valuation_history_total = int(summary.get("total", 0))
        valuation_input_total = int(input_coverage.get("usable_input_count", 0) or 0)
        missing_valuation_history_count = max(
            target_total - valuation_history_total,
            0,
        )
        missing_valuation_input_count = max(target_total - valuation_input_total, 0)

        exchange_coverage = []
        for exchange in markets:
            target_instruments = int(target_by_exchange.get(exchange, 0))
            valuation_history_count = int(valuation_by_exchange.get(exchange, 0))
            coverage_ratio = (
                valuation_history_count / target_instruments
                if target_instruments > 0
                else 1.0
            )
            exchange_coverage.append(
                {
                    "exchange": exchange,
                    "target_instruments": target_instruments,
                    "valuation_history_count": valuation_history_count,
                    "coverage_ratio": coverage_ratio,
                    "ready": valuation_history_count >= target_instruments,
                }
            )

        industry_readiness_error = None
        industry_readiness: Optional[Dict[str, Any]] = None
        try:
            industry_readiness = await self.get_research_industry_standard_readiness()
            industry_relative = industry_readiness.get("relative_valuation", {})
            industry_relative_ready = bool(industry_relative.get("ready", False))
            industry_relative_blockers = [
                str(blocker)
                for blocker in industry_relative.get("blockers", [])
                if str(blocker)
            ]
        except Exception as exc:
            industry_readiness_error = str(exc)
            industry_relative_ready = False
            industry_relative_blockers = ["industry_standard_readiness_unavailable"]

        blockers: List[str] = []
        if not enabled:
            blockers.append("valuation_module_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if valuation_history_total <= 0:
            blockers.append("no_valuation_history")
        if target_total > 0 and valuation_history_total < target_total:
            blockers.append("valuation_history_coverage_incomplete")
        if valuation_input_total <= 0:
            blockers.append("no_valuation_inputs")
        if target_total > 0 and valuation_input_total < target_total:
            blockers.append("valuation_input_coverage_incomplete")
        blockers.extend(
            blocker
            for blocker in industry_relative_blockers
            if blocker not in blockers
        )

        history_ready = (
            target_total > 0
            and valuation_history_total >= target_total
            and valuation_history_total > 0
            and valuation_input_total >= target_total
        )
        financial_readiness_payload: Optional[Dict[str, Any]] = None
        financial_ready = True
        financial_cfg = self.research_config.modules.get("financial_statements", {})
        if bool(financial_cfg.get("enabled", False)):
            if not history_ready:
                financial_readiness_payload = {
                    "ready_for_rollout": None,
                    "status": "skipped",
                    "reason": "skipped_until_valuation_input_and_history_coverage_pass",
                    "blockers": [],
                }
            else:
                try:
                    financial_readiness_payload = await self.get_research_financial_statements_readiness()
                    financial_ready = bool(
                        financial_readiness_payload.get("ready_for_rollout", False)
                    )
                except Exception as exc:
                    financial_ready = False
                    financial_readiness_payload = {
                        "ready_for_rollout": False,
                        "blockers": ["financial_statement_readiness_unavailable"],
                        "error": str(exc),
                    }
        if not financial_ready and "financial_statement_readiness_incomplete" not in blockers:
            blockers.append("financial_statement_readiness_incomplete")

        relative_valuation_ready = (
            enabled
            and history_ready
            and industry_relative_ready
            and financial_ready
        )
        ready_for_rollout = len(blockers) == 0 and relative_valuation_ready

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "valuation_history_total": valuation_history_total,
            "missing_valuation_history_count": missing_valuation_history_count,
            "valuation_input_total": valuation_input_total,
            "missing_valuation_input_count": missing_valuation_input_count,
            "valuation_inputs": input_coverage,
            "valuation_storage": {
                "db_path": getattr(storage, "valuation_db_path", None),
            },
            "source_counts": summary.get("source_counts", {}),
            "source_mode_counts": summary.get("source_mode_counts", {}),
            "calc_method_counts": summary.get("calc_method_counts", {}),
            "calc_version_counts": summary.get("calc_version_counts", {}),
            "metric_coverage": metric_coverage,
            "latest_as_of_date": summary.get("latest_as_of_date"),
            "latest_updated_at": summary.get("latest_updated_at"),
            "latest_data_as_of": summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "relative_valuation": {
                "require_authoritative": require_authoritative,
                "benchmark_level": benchmark_level,
                "benchmark_field": benchmark_field,
                "ready": relative_valuation_ready,
                "blockers": (
                    []
                    if relative_valuation_ready
                    else list(dict.fromkeys(industry_relative_blockers + [
                        blocker
                        for blocker in blockers
                        if blocker
                        in {
                            "valuation_module_disabled",
                            "no_target_instruments",
                            "no_valuation_history",
                            "valuation_history_coverage_incomplete",
                            "no_valuation_inputs",
                            "valuation_input_coverage_incomplete",
                        }
                    ]))
                ),
                "industry_standard_ready": industry_relative_ready,
                "industry_standard_error": industry_readiness_error,
            },
            "financial_statements": financial_readiness_payload,
            "ready_for_rollout": ready_for_rollout,
            "blockers": blockers,
        }

    async def get_research_metadata_readiness(self) -> Dict[str, Any]:
        """Return readiness for external research metadata domains."""
        storage = self._require_research_storage()
        markets = list(self.research_config.markets)
        domain_specs = [
            {
                "domain": "analyst_forecasts",
                "summary_loader": storage.summarize_analyst_forecasts,
                "exchange_loader": storage.count_analyst_forecasts_by_exchange,
                "empty_blocker": "no_analyst_forecasts",
                "coverage_blocker": "analyst_forecast_coverage_incomplete",
            },
            {
                "domain": "research_reports",
                "summary_loader": storage.summarize_research_reports,
                "exchange_loader": storage.count_research_reports_by_exchange,
                "empty_blocker": "no_research_reports",
                "coverage_blocker": "research_report_coverage_incomplete",
            },
            {
                "domain": "sentiment_events",
                "summary_loader": storage.summarize_sentiment_events,
                "exchange_loader": storage.count_sentiment_events_by_exchange,
                "empty_blocker": "no_sentiment_events",
                "coverage_blocker": "sentiment_event_coverage_incomplete",
            },
        ]

        def _load_storage_state() -> Dict[str, Dict[str, Any]]:
            state: Dict[str, Dict[str, Any]] = {}
            for spec in domain_specs:
                domain = spec["domain"]
                state[domain] = {
                    "summary": spec["summary_loader"](),
                    "by_exchange": spec["exchange_loader"](),
                }
            return state

        storage_state = self._load_research_storage_state(_load_storage_state)

        domains = []
        ready_domain_count = 0
        grouped_blockers: List[str] = []
        for spec in domain_specs:
            domain = spec["domain"]
            module_cfg = self.research_config.modules.get(domain, {})
            enabled = bool(module_cfg.get("enabled", False))
            optional_empty_exchanges = get_optional_empty_exchanges(
                self.research_config,
                domain,
            )
            target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
                markets,
                excluded_exchanges=optional_empty_exchanges,
            )
            summary = storage_state[domain]["summary"]
            by_exchange = storage_state[domain]["by_exchange"]

            instrument_total = int(summary.get("instrument_total", 0))
            missing_instrument_count = max(target_total - instrument_total, 0)

            exchange_coverage = []
            for exchange in markets:
                target_instruments = int(target_by_exchange.get(exchange, 0))
                instrument_count = int(by_exchange.get(exchange, 0))
                coverage_ratio = (
                    instrument_count / target_instruments
                    if target_instruments > 0
                    else 1.0
                )
                exchange_coverage.append(
                    {
                        "exchange": exchange,
                        "target_instruments": target_instruments,
                        "instrument_count": instrument_count,
                        "coverage_ratio": coverage_ratio,
                        "ready": instrument_count >= target_instruments,
                    }
                )

            blockers: List[str] = []
            if not enabled:
                blockers.append(f"{domain}_module_disabled")
            if target_total <= 0:
                blockers.append("no_target_instruments")
            if instrument_total <= 0:
                blockers.append(spec["empty_blocker"])
            if target_total > 0 and instrument_total < target_total:
                blockers.append(spec["coverage_blocker"])

            ready = len(blockers) == 0
            if ready:
                ready_domain_count += 1
            grouped_blockers.extend(f"{domain}:{blocker}" for blocker in blockers)

            domains.append(
                {
                    "domain": domain,
                    "module_enabled": enabled,
                    "target_instrument_count": target_total,
                    "target_instruments_by_exchange": target_by_exchange,
                    "instrument_total": instrument_total,
                    "row_total": int(summary.get("row_total", 0)),
                    "missing_instrument_count": missing_instrument_count,
                    "source_counts": summary.get("source_counts", {}),
                    "source_mode_counts": summary.get("source_mode_counts", {}),
                    "extra_counts": {
                        key: value
                        for key, value in summary.items()
                        if key.endswith("_counts")
                        and key not in {"source_counts", "source_mode_counts"}
                    },
                    "latest_item_date": summary.get("latest_item_date"),
                    "latest_updated_at": summary.get("latest_updated_at"),
                    "latest_data_as_of": summary.get("latest_data_as_of"),
                    "exchange_coverage": exchange_coverage,
                    "ready_for_rollout": ready,
                    "blockers": blockers,
                }
            )

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "domain_count": len(domain_specs),
            "ready_domain_count": ready_domain_count,
            "ready_for_rollout": ready_domain_count == len(domain_specs),
            "blockers": grouped_blockers,
            "domains": domains,
        }

    async def get_research_technical_cache_readiness(self) -> Dict[str, Any]:
        """Return readiness for persisted latest technical indicator snapshots."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("technical", {})
        markets = list(self.research_config.markets)
        latest_cache_cfg = module_cfg.get("latest_cache", {})
        cache_enabled = bool(latest_cache_cfg.get("enabled", True))
        period = str(latest_cache_cfg.get("period", "1d"))
        adjustment = self._normalize_research_adjustment(
            str(
                latest_cache_cfg.get("adjustment")
                or module_cfg.get("default_adjustment", "qfq")
            )
        )
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config,
            "technical",
        )

        target_by_exchange, target_total = await self._count_research_target_instruments_by_exchange(
            markets,
            excluded_exchanges=optional_empty_exchanges,
        )

        def _load_storage_state() -> Dict[str, Any]:
            return {
                "summary": storage.summarize_technical_indicator_latest(
                    period=period,
                    adjustment=adjustment,
                ),
                "by_exchange": storage.count_technical_indicator_latest_by_exchange(
                    period=period,
                    adjustment=adjustment,
                ),
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        summary = storage_state["summary"]
        by_exchange = storage_state["by_exchange"]

        enabled = bool(module_cfg.get("enabled", False))
        snapshot_total = int(summary.get("instrument_total", 0))
        missing_snapshot_count = max(target_total - snapshot_total, 0)

        exchange_coverage = []
        for exchange in markets:
            target_instruments = int(target_by_exchange.get(exchange, 0))
            snapshot_count = int(by_exchange.get(exchange, 0))
            coverage_ratio = (
                snapshot_count / target_instruments
                if target_instruments > 0
                else 1.0
            )
            exchange_coverage.append(
                {
                    "exchange": exchange,
                    "target_instruments": target_instruments,
                    "snapshot_count": snapshot_count,
                    "coverage_ratio": coverage_ratio,
                    "ready": snapshot_count >= target_instruments,
                }
            )

        blockers: List[str] = []
        if not enabled:
            blockers.append("technical_module_disabled")
        if not cache_enabled:
            blockers.append("technical_latest_cache_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if snapshot_total <= 0:
            blockers.append("no_technical_indicator_latest")
        if target_total > 0 and snapshot_total < target_total:
            blockers.append("technical_indicator_latest_coverage_incomplete")

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "cache_enabled": cache_enabled,
            "period": period,
            "adjustment": adjustment,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "snapshot_total": snapshot_total,
            "row_total": int(summary.get("row_total", 0)),
            "missing_snapshot_count": missing_snapshot_count,
            "source_counts": summary.get("source_counts", {}),
            "source_mode_counts": summary.get("source_mode_counts", {}),
            "calc_method_counts": summary.get("calc_method_counts", {}),
            "calc_version_counts": summary.get("calc_version_counts", {}),
            "status_counts": summary.get("status_counts", {}),
            "signal_counts": summary.get("signal_counts", {}),
            "latest_as_of_date": summary.get("latest_as_of_date"),
            "latest_updated_at": summary.get("latest_updated_at"),
            "latest_data_as_of": summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "ready_for_rollout": len(blockers) == 0,
            "blockers": blockers,
        }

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

        if self.research_storage is None:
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
            job_name='financial_statements_shadow_sync',
        )
        service = FinancialStatementsShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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
        db_path: str = "data/financials.db",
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
        return await run_full_import(
            log_dir=target_log_dir,
            db_path=Path(db_path),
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
        if self.research_storage is None:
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
            job_name='financial_disclosure_incremental_sync',
        )
        service = FinancialDisclosureIncrementalSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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
        if self.research_storage is None:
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
        shared_asset_access = self._get_announcement_asset_access(
            initialize_schema=True
        )

        from research.broker_risk_control_backfill import (
            run_broker_risk_control_backfill,
        )

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=target_exchanges,
            job_name='broker_risk_control_incremental_sync',
        )
        result = await asyncio.to_thread(
            run_broker_risk_control_backfill,
            db_ops=self.db_ops,
            storage=self.research_storage,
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
        result["elapsed_seconds"] = round((datetime.now() - started_at).total_seconds(), 3)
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
        if self.research_storage is None:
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
            job_name='financial_disclosure_reconciliation_sync',
        )
        service = FinancialDisclosureIncrementalSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='analyst_forecast_shadow_sync',
        )
        service = AnalystForecastShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='research_report_shadow_sync',
        )
        service = ResearchReportShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='sentiment_event_shadow_sync',
        )
        service = SentimentEventShadowSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='valuation_history_rebuild',
            job_type='historical',
        )
        service = ValuationHistoryRebuildService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='valuation_input_sync',
            job_type=job_type,
        )
        service = ValuationInputSyncService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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
            job_name='risk_snapshot_rebuild',
        )
        service = RiskSnapshotRebuildService(
            db_ops=self.db_ops,
            storage=self.research_storage,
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

        if self.research_storage is None:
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

        from research.technical_snapshot_sync import TechnicalIndicatorLatestRefreshService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name='technical_snapshot_refresh',
        )
        service = TechnicalIndicatorLatestRefreshService(
            db_ops=self.db_ops,
            storage=self.research_storage,
            research_config=self.research_config,
            adjust_quotes=self._apply_research_adjustment,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            adjustment=normalized_adjustment,
            period=period,
        )
        return self._attach_instrument_master_governance(result, governance)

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
        return await self.run_fx_rate_sync(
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
        module_cfg = (
            self.research_config.modules.get("commodity_market_data", {})
            .get("special_commodity_market_data", {})
        )
        from research.special_commodity_market_data import SpecialCommodityMasterDataService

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
        from research.special_commodity_market_data import SpecialCommodityPriceSyncService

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
        module_cfg = (
            self.research_config.modules.get("commodity_market_data", {})
            .get("special_commodity_market_data", {})
        )
        from research.special_commodity_market_data import SpecialCommodityCalendarGovernanceService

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

        return await asyncio.to_thread(SpecialCommodityReadService(storage).dictionary)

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

        diagnostics = await asyncio.to_thread(SpecialCommodityReadService(storage).diagnostics)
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
        module_cfg = (
            self.research_config.modules.get("commodity_market_data", {})
            .get("special_commodity_market_data", {})
        )
        from research.special_commodity_market_data import SpecialCommodityPolicyDiscoveryService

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
        return {"status": "success", "review_status": review_status, "candidates": rows, "count": len(rows)}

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
        candidate = await asyncio.to_thread(storage.resolve_policy_candidate, candidate_ref)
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
            module_cfg = (
                self.research_config.modules.get("commodity_market_data", {})
                .get("special_commodity_market_data", {})
            )
            from research.special_commodity_market_data import SpecialCommodityPolicyEventService

            promotion = await asyncio.to_thread(
                SpecialCommodityPolicyEventService(storage, module_cfg).promote_approved_candidates,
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
        return {"status": "success", "source_profile": source_profile, "documents": rows, "count": len(rows)}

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
        module_cfg = (
            self.research_config.modules.get("commodity_market_data", {})
            .get("special_commodity_market_data", {})
        )
        from research.special_commodity_market_data import SpecialCommoditySeriesCatalogService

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
        return {"status": "success", "rollout_state": rollout_state, "category": category, "candidates": rows, "count": len(rows)}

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

    async def get_research_fx_series(self, *, active_only: bool = True) -> Dict[str, Any]:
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
        from research.futures_market_data import FuturesTradingDayGovernanceService
        from research.futures_market_data import FuturesUniverseSelector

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
                "status": "blocked" if gate.get("status") == "blocked" else readiness.get("status", "success"),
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
        from research.futures_market_data import FuturesMasterDiscoveryGovernanceService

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
            from research.futures_market_data import default_futures_calendar_source_profiles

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
            exchanges = sorted({item.get("exchange") for item in instruments if item.get("exchange")})
            units = sorted({item.get("unit") for item in instruments if item.get("unit")})
            currencies = sorted({item.get("currency") for item in instruments if item.get("currency")})
            series_types = sorted({item.get("series_type") for item in series if item.get("series_type")})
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

    async def get_research_futures_instrument_detail(self, instrument_id: str) -> Dict[str, Any]:
        """Return one local futures root instrument with series/contracts."""
        storage = self._require_futures_storage()

        def _load() -> Dict[str, Any]:
            instrument = storage.get_instrument(instrument_id)
            if not instrument:
                return {"status": "not_found", "instrument_id": instrument_id}
            return {
                "status": "success",
                "instrument": instrument,
                "series": storage.find_series(instrument_id=instrument_id, active_only=False),
                "contracts": storage.list_contracts(instrument_id=instrument_id, active_only=False),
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
            return {"status": "success", "contract": contract, "row_count": len(rows), "rows": rows}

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
            return {"status": "success", "series": series, "row_count": len(rows), "mapping": rows}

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
            exchange = str(instrument.get("exchange") or exchange or "").upper() or exchange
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
        rows = await asyncio.to_thread(storage.list_source_manifests, enabled_only=enabled_only)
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
                return {"status": "not_found", "series_id": series_id, "diagnostics": []}
            diagnostics = storage.get_cycle_diagnostics(series_id, as_of_date=as_of_date)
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

        def _load() -> Dict[str, Any]:
            return self._load_futures_exposure_mappings_for_dcf(
                storage,
                normalized_id,
                industry_membership=None,
            )

        return await asyncio.to_thread(_load)

    async def get_local_futures_cycle_inputs_for_dcf(
        self,
        instrument_id: str,
        *,
        industry_membership: Optional[Dict[str, Any]] = None,
        as_of_date: Optional[str] = None,
        governed_exposure_mappings: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Return local futures exposure and diagnostics for cyclical DCF."""
        storage = self._require_futures_storage()
        normalized_id = convert_to_database_format(instrument_id)

        def _load() -> Dict[str, Any]:
            exposure = self._load_futures_exposure_mappings_for_dcf(
                storage,
                normalized_id,
                industry_membership=industry_membership,
                governed_exposure_mappings=governed_exposure_mappings,
            )
            if exposure.get("status") != "success":
                return exposure
            diagnostics_by_series: Dict[str, Any] = {}
            for mapping in exposure.get("mappings", []):
                series_ids = []
                if mapping.get("revenue_series_id"):
                    series_ids.append(mapping["revenue_series_id"])
                series_ids.extend(mapping.get("cost_series_ids") or [])
                for series_id in sorted(set(series_ids)):
                    diagnostics_by_series[series_id] = storage.get_cycle_diagnostics(
                        series_id,
                        as_of_date=as_of_date,
                    )
            return {
                **exposure,
                "diagnostics_by_series": diagnostics_by_series,
            }

        return await asyncio.to_thread(_load)

    def _load_futures_exposure_mappings_for_dcf(
        self,
        storage: Any,
        instrument_id: str,
        *,
        industry_membership: Optional[Dict[str, Any]],
        governed_exposure_mappings: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        if governed_exposure_mappings is not None:
            mappings = [
                item
                for item in governed_exposure_mappings
                if isinstance(item, dict)
                and item.get("source") == "approved_company_business_profile"
                and str(item.get("exposure_role") or "") in {"revenue", "feedstock_cost", "energy_cost"}
            ]
            return {
                "status": "success" if mappings else "unavailable",
                "instrument_id": instrument_id,
                "mapping_scope": "governed_business_profile",
                "mapping_scope_id": instrument_id,
                "mappings": mappings,
                "input_gaps": [] if mappings else ["approved_company_exposure_mapping_missing"],
            }
        mappings = storage.get_exposure_mappings(
            scope_type="instrument",
            scope_id=instrument_id,
        )
        if mappings:
            return {
                "status": "success",
                "instrument_id": instrument_id,
                "mapping_scope": "instrument",
                "mapping_scope_id": instrument_id,
                "mappings": mappings,
                "input_gaps": [],
            }

        tried_scope_ids: List[str] = []
        for scope_id in self._dcf_futures_industry_mapping_candidates(industry_membership):
            tried_scope_ids.append(scope_id)
            mappings = storage.get_exposure_mappings(
                scope_type="industry",
                scope_id=scope_id,
            )
            if mappings:
                return {
                    "status": "success",
                    "instrument_id": instrument_id,
                    "mapping_scope": "industry",
                    "mapping_scope_id": scope_id,
                    "mappings": mappings,
                    "input_gaps": [],
                }

        return {
            "status": "missing",
            "instrument_id": instrument_id,
            "mapping_scope": None,
            "mapping_scope_id": None,
            "mappings": [],
            "industry_mapping_candidates": tried_scope_ids,
            "input_gaps": [
                {
                    "field": "futures_exposure_mapping",
                    "requiredness": "cyclical_dcf_optional_until_mapping_rollout",
                    "reason": "no_local_futures_exposure_mapping",
                }
            ],
        }

    @staticmethod
    def _dcf_futures_industry_mapping_candidates(
        industry_membership: Optional[Dict[str, Any]],
    ) -> List[str]:
        if not isinstance(industry_membership, dict):
            return []
        candidate_fields = (
            "industry_code",
            "sw_l3_code",
            "sw_l2_code",
            "sw_l1_code",
            "best_taxonomy_industry_code",
            "mapped_industry_code",
            "industry_name",
            "sw_l3_name",
            "sw_l2_name",
            "sw_l1_name",
            "source_industry_name",
            "mapped_industry_name",
        )
        seen: Set[str] = set()
        candidates: List[str] = []
        for field_name in candidate_fields:
            value = str(industry_membership.get(field_name) or "").strip()
            if not value or value in seen:
                continue
            seen.add(value)
            candidates.append(value)
        return candidates

    async def get_research_financial_summary(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 financial summary。"""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        summary = await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "get_financial_summary",
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if summary is not None:
            return summary

        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and self._module_allows_optional_empty_exchange(
            "financial_summary",
            instrument.get("exchange"),
        ):
            return self._build_empty_financial_summary_response(
                instrument,
                include_snapshot=include_snapshot,
            )
        return None

    async def get_research_shareholders(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 shareholder snapshot。"""
        storage = self._require_research_storage()
        self._require_research_shareholders_config(require_snapshot_api=True)
        normalized_id = convert_to_database_format(instrument_id)
        snapshot = await asyncio.to_thread(
            storage.get_shareholder_snapshot,
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if snapshot is not None:
            return snapshot

        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and self._module_allows_optional_empty_exchange(
            "shareholders",
            instrument.get("exchange"),
        ):
            return self._build_empty_shareholder_response(
                instrument,
                include_snapshot=include_snapshot,
            )
        return None

    async def get_research_financial_statements(
        self,
        instrument_id: str,
        *,
        include_statements: bool = True,
        view: str = "full",
        fields: Optional[List[str]] = None,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 financial statements bundle。"""
        from research.financial_read_projection import financial_projection, parse_financial_fields
        if view not in {"summary", "full"}:
            raise ValueError("view must be summary or full")
        fields = parse_financial_fields(fields)
        projection_kwargs = {"include_details": False} if view == "summary" or fields is not None else {}
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("financial_statements", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research financial_statements module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        bundle = await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "get_financial_statement_bundle",
            normalized_id,
            include_statements=include_statements,
            report_period=report_period,
            **projection_kwargs,
        )
        if bundle is not None:
            service_layers = await self._get_research_financial_statement_service_layers(
                storage,
                normalized_id,
                bundle=bundle,
                report_period=report_period,
                requested_canonical_facts=requested_canonical_facts,
                profile=profile,
                mapping_version=mapping_version,
                include_local_core=include_local_core,
                include_industry_facts=include_industry_facts,
                allow_remote_extension=allow_remote_extension,
            )
            if service_layers:
                bundle["service_layers"] = service_layers
            return financial_projection(bundle, view=view, fields=fields)

        instrument = await self._get_research_instrument_info(normalized_id)
        service_layers = await self._get_research_financial_statement_service_layers(
            storage,
            normalized_id,
            instrument=instrument,
            report_period=report_period,
            requested_canonical_facts=requested_canonical_facts,
            profile=profile,
            mapping_version=mapping_version,
            include_local_core=include_local_core,
            include_industry_facts=include_industry_facts,
            allow_remote_extension=allow_remote_extension,
        )
        if service_layers and self._financial_statement_service_layers_have_data(service_layers):
            service_payload = self._build_financial_statements_service_layer_response(
                normalized_id,
                instrument,
                service_layers,
                report_period=report_period,
            )
            return financial_projection(service_payload, view=view, fields=fields)
        if instrument and self._module_allows_optional_empty_exchange(
            "financial_statements",
            instrument.get("exchange"),
        ):
            placeholder = self._build_empty_financial_statements_response(
                instrument,
                include_statements=include_statements,
            )
            if service_layers:
                placeholder["service_layers"] = service_layers
            return financial_projection(placeholder, view=view, fields=fields)
        return None

    async def get_research_financial_statements_history(
        self,
        instrument_id: str,
        *,
        include_statements: bool = False,
        view: str = "full",
        fields: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 12,
        report_periods: Optional[List[str]] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域多报告期 financial statements history。"""
        from research.financial_read_projection import financial_projection, parse_financial_fields
        if view not in {"summary", "full"}:
            raise ValueError("view must be summary or full")
        fields = parse_financial_fields(fields)
        projection_kwargs = {"include_details": False} if view == "summary" or fields is not None else {}
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("financial_statements", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research financial_statements module is disabled")
        if period_window != "latest" and not report_periods:
            raise ValueError("Only period_window=latest is supported unless report_periods is supplied")

        normalized_id = convert_to_database_format(instrument_id)
        limit = max(1, min(int(rolling_quarters), 40))
        requested_periods = [
            str(item).strip()
            for item in (report_periods or [])
            if str(item).strip()
        ]
        bundles = await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "get_financial_statement_bundles",
            normalized_id,
            include_statements=include_statements,
            report_periods=requested_periods or None,
            limit=limit,
            **projection_kwargs,
        )
        instrument = await self._get_research_instrument_info(normalized_id)
        items: List[Dict[str, Any]] = []
        for bundle in bundles:
            service_layers = await self._get_research_financial_statement_service_layers(
                storage,
                normalized_id,
                bundle=bundle,
                instrument=instrument,
                report_period=bundle.get("report_period"),
                requested_canonical_facts=requested_canonical_facts,
                profile=profile,
                mapping_version=mapping_version,
                include_local_core=include_local_core,
                include_industry_facts=include_industry_facts,
                allow_remote_extension=allow_remote_extension,
            )
            if service_layers:
                bundle["service_layers"] = service_layers
            items.append(financial_projection(bundle, view=view, fields=fields))

        if not items and instrument is None:
            return None
        symbol = (
            (items[0].get("symbol") if items else None)
            or (instrument or {}).get("symbol")
            or normalized_id.split(".")[0]
        )
        exchange = (
            (items[0].get("exchange") if items else None)
            or (instrument or {}).get("exchange")
            or ""
        )
        return {
            "instrument_id": normalized_id,
            "symbol": symbol,
            "exchange": exchange,
            "period_window": period_window,
            "rolling_quarters": limit,
            "requested_report_periods": requested_periods,
            "report_periods": [item.get("report_period") for item in items],
            "period_count": len(items),
            "items": items,
        }

    async def get_research_industry_memberships_as_of(
        self,
        as_of_date: str,
        *,
        taxonomy_system: Optional[str] = None,
        exchange: Optional[str] = None,
        limit: int = 2000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """批量时点行业归属查询（转发 research storage，REQ-07.2 批量形态）。"""
        storage = self._require_research_storage()
        return await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "list_industry_memberships_as_of",
            as_of_date,
            taxonomy_system=taxonomy_system,
            exchange=exchange,
            limit=limit,
            offset=offset,
        )

    def _financial_statement_service_layer_config(self) -> Dict[str, Any]:
        module_cfg = self.research_config.modules.get("financial_statements", {})
        module_layers = module_cfg.get("service_layers")
        if isinstance(module_layers, dict):
            return module_layers
        akshare_cfg = self.research_config.sources.get("akshare", {}).get(
            "financial_statements",
            {},
        )
        layers = akshare_cfg.get("service_layers", {})
        return layers if isinstance(layers, dict) else {}

    async def _get_research_financial_statement_service_layers(
        self,
        storage: Any,
        instrument_id: str,
        *,
        bundle: Optional[Dict[str, Any]] = None,
        instrument: Optional[Dict[str, Any]] = None,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Dict[str, Any]:
        requested = [str(item) for item in (requested_canonical_facts or []) if str(item)]
        if (
            not include_local_core
            and not include_industry_facts
            and not allow_remote_extension
            and not requested
        ):
            return {}

        layers_cfg = self._financial_statement_service_layer_config()
        result: Dict[str, Any] = {}
        local_core_payload: Optional[Dict[str, Any]] = None
        local_cfg = layers_cfg.get("local_core", {})
        resolved_mapping_version = (
            mapping_version
            or local_cfg.get("mapping_version")
            or FINANCIAL_MAPPING_VERSION
        )
        profile_resolution = None
        resolved_profile = profile
        if (include_local_core or include_industry_facts or requested) and resolved_profile is None:
            profile_resolution = await self._resolve_research_financial_statement_profile(
                storage,
                instrument_id,
                instrument=instrument or bundle,
            )
            resolved_profile = profile_resolution.get("profile") if profile_resolution else None
        if include_local_core or requested:
            if not local_cfg.get("enabled", False):
                local_core_payload = {
                    "status": "disabled_by_config",
                    "ready": False,
                    "instrument_id": instrument_id,
                    "report_period": report_period,
                    "profile": resolved_profile,
                    "profile_resolution": profile_resolution,
                    "mapping_version": resolved_mapping_version,
                    "requested_canonical_facts": requested,
                    "facts": {},
                    "missing_fields": [
                        {
                            "canonical_fact": item,
                            "reason": "local_core_disabled_by_config",
                            "mapping_version": resolved_mapping_version,
                            "profile": resolved_profile,
                        }
                        for item in requested
                    ],
                }
            else:
                local_core_payload = await asyncio.to_thread(
                    self._run_financial_storage_call,
                    storage,
                    "get_financial_local_core_facts",
                    instrument_id,
                    report_period=report_period,
                    requested_canonical_facts=requested or None,
                    profile=resolved_profile,
                    mapping_version=resolved_mapping_version,
                    include_history=True,
                )
                local_core_payload["profile_resolution"] = profile_resolution
                local_core_payload["status"] = (
                    "passed" if local_core_payload.get("ready") else "partial"
                )
            result["local_core"] = local_core_payload

        if include_industry_facts:
            industry_cfg = layers_cfg.get("industry_pack", {})
            industry_enabled = bool(industry_cfg.get("enabled", True))
            industry_pack_version = industry_cfg.get(
                "pack_version",
                INDUSTRY_FACT_PACK_VERSION,
            )
            if not industry_enabled:
                result["industry_pack"] = {
                    "status": "disabled_by_config",
                    "ready": False,
                    "is_optional": True,
                    "instrument_id": instrument_id,
                    "report_period": report_period,
                    "profile": resolved_profile,
                    "profile_resolution": profile_resolution,
                    "pack_version": industry_pack_version,
                    "facts": {},
                    "missing_fields": [
                        {
                            "canonical_fact": None,
                            "reason": "industry_pack_disabled_by_config",
                            "profile": resolved_profile,
                            "pack_version": industry_pack_version,
                            "report_period": report_period,
                        }
                    ],
                }
            else:
                industry_requested_facts = get_local_core_industry_canonical_facts(
                    profile=resolved_profile,
                    pack_version=industry_pack_version,
                )
                industry_local_result = None
                if industry_requested_facts:
                    industry_local_result = await asyncio.to_thread(
                        self._run_financial_storage_call,
                        storage,
                        "get_financial_local_core_facts",
                        instrument_id,
                        report_period=report_period,
                        requested_canonical_facts=industry_requested_facts,
                        profile=resolved_profile,
                        mapping_version=resolved_mapping_version,
                        include_history=True,
                    )
                industry_numeric_rows = await asyncio.to_thread(
                    self._run_financial_storage_call,
                    storage,
                    "get_financial_numeric_facts",
                    instrument_id,
                    report_period=report_period,
                    include_history=True,
                )
                industry_payload = build_industry_pack_payload(
                    instrument_id=instrument_id,
                    report_period=report_period,
                    profile=resolved_profile,
                    local_fact_result=industry_local_result,
                    numeric_fact_rows=industry_numeric_rows,
                    pack_version=industry_pack_version,
                )
                industry_payload["profile_resolution"] = profile_resolution
                result["industry_pack"] = industry_payload

        if allow_remote_extension:
            remote_cfg = layers_cfg.get("remote_extension", {})
            if not remote_cfg.get("enabled", False):
                result["remote_extension"] = {
                    "status": "disabled_by_config",
                    "is_remote": True,
                    "source": remote_cfg.get("source", "akshare"),
                    "statement_interface": remote_cfg.get(
                        "statement_interface",
                        "eastmoney_report",
                    ),
                    "instrument_id": instrument_id,
                    "requested_canonical_facts": requested,
                    "facts": [],
                    "missing_fields": [
                        {
                            "canonical_fact": item,
                            "reason": "remote_extension_disabled_by_config",
                        }
                        for item in requested
                    ],
                }
            elif requested:
                remote_instrument = instrument or {
                    "instrument_id": instrument_id,
                    "symbol": (bundle or {}).get("symbol"),
                    "exchange": (bundle or {}).get("exchange"),
                }
                exchange = (
                    remote_instrument.get("exchange")
                    or (bundle or {}).get("exchange")
                    or ""
                )
                from research.financial_remote_extension import (
                    FinancialRemoteExtensionService,
                )

                service = FinancialRemoteExtensionService(
                    provider_config={
                        "statement_interface_order": [
                            remote_cfg.get("statement_interface", "eastmoney_report")
                        ],
                        "request_timeout_seconds": remote_cfg.get(
                            "request_timeout_seconds",
                            30.0,
                        ),
                        "request_interval_seconds": remote_cfg.get(
                            "request_interval_seconds",
                            0.5,
                        ),
                        "retry_attempts": remote_cfg.get("retry_attempts", 2),
                        "retry_backoff_seconds": remote_cfg.get(
                            "retry_backoff_seconds",
                            1.0,
                        ),
                    }
                )
                result["remote_extension"] = await service.fetch_facts(
                    instrument=remote_instrument,
                    exchange=exchange,
                    requested_canonical_facts=requested,
                    report_periods=[report_period] if report_period else None,
                    allow_remote_extension=True,
                )
        return result

    @staticmethod
    def _run_financial_storage_call(
        storage: Any,
        method_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run a financial-domain storage call against the split financial DB when available."""
        method = getattr(storage, method_name)
        try:
            inspect.getattr_static(storage, "financial_database_scope")
        except AttributeError:
            scope_factory = None
        else:
            scope_factory = getattr(storage, "financial_database_scope", None)
        if callable(scope_factory):
            try:
                scope = scope_factory()
                enter = getattr(scope, "__enter__")
                getattr(scope, "__exit__")
            except (AttributeError, TypeError):
                scope = None
            if scope is not None and callable(enter):
                with scope:
                    return method(*args, **kwargs)
        return method(*args, **kwargs)

    async def _resolve_research_financial_statement_profile(
        self,
        storage: Any,
        instrument_id: str,
        *,
        instrument: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        industry_membership = await asyncio.to_thread(
            storage.get_industry_membership,
            instrument_id,
            include_snapshot=False,
        )
        if isinstance(industry_membership, dict) and not industry_membership.get("instrument_id"):
            industry_membership = {**industry_membership, "instrument_id": instrument_id}
        company_profile = await asyncio.to_thread(
            storage.get_company_profile,
            instrument_id,
            include_snapshot=False,
        )
        return resolve_financial_statement_profile(
            industry_membership=industry_membership,
            company_profile=company_profile,
            instrument=instrument,
        ).to_dict()

    @staticmethod
    def _financial_statement_service_layers_have_data(
        service_layers: Dict[str, Any],
    ) -> bool:
        local_core = service_layers.get("local_core") or {}
        if local_core.get("facts"):
            return True
        industry_pack = service_layers.get("industry_pack") or {}
        if industry_pack.get("facts"):
            return True
        remote_extension = service_layers.get("remote_extension") or {}
        return bool(remote_extension.get("facts"))

    def _build_financial_statements_service_layer_response(
        self,
        instrument_id: str,
        instrument: Optional[Dict[str, Any]],
        service_layers: Dict[str, Any],
        *,
        report_period: Optional[str] = None,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        local_core = service_layers.get("local_core") or {}
        selected_period = (
            report_period
            or local_core.get("report_period")
            or (service_layers.get("industry_pack") or {}).get("report_period")
            or self._latest_remote_extension_report_period(service_layers)
            or ""
        )
        return {
            "instrument_id": instrument_id,
            "symbol": (instrument or {}).get("symbol") or instrument_id.split(".")[0],
            "exchange": (instrument or {}).get("exchange") or instrument_id.split(".")[-1],
            "report_period": selected_period,
            "publish_date": None,
            "fiscal_year": self._fiscal_year_from_report_period(selected_period),
            "fiscal_quarter": self._fiscal_quarter_from_report_period(selected_period),
            "currency": "CNY",
            "schema_version": "financial_service_layers.v1",
            "source": "service_layers",
            "source_mode": "local_or_explicit_remote",
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
            "facts": self._flatten_financial_service_layer_facts(service_layers),
            "indicators": None,
            "statements": [],
            "service_layers": service_layers,
        }

    @staticmethod
    def _flatten_financial_service_layer_facts(
        service_layers: Dict[str, Any],
    ) -> Dict[str, Any]:
        facts: Dict[str, Any] = {}
        for canonical_fact, row in (service_layers.get("local_core") or {}).get(
            "facts",
            {},
        ).items():
            facts[canonical_fact] = row.get("fact_value")
        for row in (service_layers.get("remote_extension") or {}).get("facts", []):
            canonical_fact = row.get("canonical_fact_name")
            if canonical_fact and canonical_fact not in facts:
                facts[canonical_fact] = row.get("fact_value")
        return facts

    @staticmethod
    def _latest_remote_extension_report_period(service_layers: Dict[str, Any]) -> Optional[str]:
        periods = [
            str(row.get("report_period"))
            for row in (service_layers.get("remote_extension") or {}).get("facts", [])
            if row.get("report_period")
        ]
        return max(periods) if periods else None

    @staticmethod
    def _fiscal_year_from_report_period(report_period: Optional[str]) -> Optional[int]:
        if not report_period:
            return None
        try:
            return int(str(report_period)[:4])
        except ValueError:
            return None

    @staticmethod
    def _fiscal_quarter_from_report_period(report_period: Optional[str]) -> Optional[int]:
        if not report_period:
            return None
        text = str(report_period)
        if text.endswith("Q1") or text.endswith("-03-31"):
            return 1
        if text.endswith("Q2") or text.endswith("-06-30"):
            return 2
        if text.endswith("Q3") or text.endswith("-09-30"):
            return 3
        if text.endswith("Q4") or text.endswith("-12-31"):
            return 4
        return None

    async def get_research_valuation_history(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 120,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 valuation history。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        rows = await asyncio.to_thread(
            query_service.get_valuation_history_rows,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            limit=limit,
            include_details=include_details,
            calc_method=identity["calc_method"],
            calc_version=identity["calc_version"],
            parameter_hash=identity["parameter_hash"],
            parameter_hashes=identity.get("compatible_parameter_hashes"),
        )
        return valuation_service.build_history_response(rows)

    async def get_research_valuation_percentile(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[date] = None,
        quarters: int = 12,
        metrics: Optional[List[str]] = None,
        min_points: int = 60,
        negative_policy: str = "flag",
        include_series: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域单品种估值历史分位。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        rows = await asyncio.to_thread(
            query_service.get_valuation_history_rows,
            normalized_id,
            start_date=None,
            end_date=None if as_of_date is None else as_of_date.isoformat(),
            limit=0,
            include_details=False,
            calc_method=identity["calc_method"],
            calc_version=identity["calc_version"],
            parameter_hash=identity["parameter_hash"],
            parameter_hashes=identity.get("compatible_parameter_hashes"),
        )
        return valuation_service.build_history_percentile_response(
            rows,
            instrument=instrument,
            as_of_date=None if as_of_date is None else as_of_date.isoformat(),
            quarters=quarters,
            metrics=metrics,
            min_points=min_points,
            negative_policy=negative_policy,
            include_series=include_series,
        )

    async def get_research_relative_valuation(
        self,
        instrument_id: str,
        *, max_pe: Optional[float] = None, max_pb: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域相对估值。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        module_cfg = deepcopy(module_cfg)
        for key, value in (("max_pe", max_pe), ("max_pb", max_pb)):
            if value is not None:
                if not math.isfinite(value) or value <= 0:
                    raise ValueError(f"{key} must be finite and positive")
                module_cfg.setdefault("relative", {})[key] = value
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        subject_row = await asyncio.to_thread(
            query_service.get_latest_valuation_history_row,
            normalized_id,
            include_details=True,
            calc_method=identity["calc_method"],
            calc_version=identity["calc_version"],
            parameter_hash=identity["parameter_hash"],
            parameter_hashes=identity.get("compatible_parameter_hashes"),
        )
        industry_membership = await asyncio.to_thread(
            query_service.get_industry_membership,
            normalized_id,
            include_snapshot=True,
        )

        peer_rows: list[Dict[str, Any]] = []
        relative_cfg = module_cfg.get("relative", {})
        if industry_membership is not None:
            benchmark_context = valuation_service.resolve_relative_benchmark_context(
                industry_membership
            )
            require_authoritative = bool(relative_cfg.get("require_authoritative", True))
            membership_eligible = (
                not require_authoritative
                or industry_membership.get("mapping_status") == "authoritative"
            )
        else:
            benchmark_context = {}
            membership_eligible = False

        if (
            membership_eligible
            and benchmark_context.get("supported")
            and benchmark_context.get("benchmark_code")
        ):
            peer_rows = await asyncio.to_thread(
                storage.get_latest_peer_valuation_rows,
                benchmark_context["benchmark_code"],
                exclude_instrument_id=normalized_id,
                taxonomy_system=industry_membership.get("taxonomy_system", "sw"),
                taxonomy_version=industry_membership.get("taxonomy_version"),
                benchmark_field=benchmark_context["benchmark_field"],
                limit=int(relative_cfg.get("max_peer_rows", 20)),
                include_details=True,
                calc_method=identity["calc_method"],
                calc_version=identity["calc_version"],
                parameter_hash=identity["parameter_hash"],
                parameter_hashes=identity.get("compatible_parameter_hashes"),
            )

        result = valuation_service.build_relative_valuation(
            instrument=instrument,
            subject_row=subject_row,
            industry_membership=industry_membership,
            peer_rows=peer_rows,
        )
        result["industry_index_benchmark"] = await (
            self._get_research_industry_index_benchmark_for_membership(
                storage,
                industry_membership,
                benchmark_context.get("benchmark_field"),
                include_payload=False,
            )
        )
        return result

    async def get_research_dcf_valuation(
        self,
        instrument_id: str,
        *,
        growth_rate: Optional[float] = None,
        discount_rate: Optional[float] = None,
        terminal_growth: Optional[float] = None,
        projection_years: Optional[int] = None,
        model_profile: Optional[str] = None,
        model_strategy: Optional[str] = None,
        valuation_date: Optional[str] = None,
        scenario_set: Optional[str] = None,
        terminal_method: Optional[str] = None,
        cash_flow_model: Optional[str] = None,
        include_forecast_rows: bool = True,
        include_sensitivity: bool = True,
        include_lineage: bool = True,
        include_model_comparison: bool = False,
        include_workbook: bool = False,
        workbook_style: Optional[str] = None,
        force_model: bool = False,
        research_mode: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 DCF 估值。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_valuation_date = str(
            valuation_date or get_shanghai_time().date().isoformat()
        )[:10]

        financial_history: List[Dict[str, Any]] = []
        if hasattr(storage, "get_financial_statement_bundles"):
            financial_history = await asyncio.to_thread(
                self._run_financial_storage_call,
                storage,
                "get_financial_statement_bundles",
                normalized_id,
                include_statements=False,
                limit=80 if valuation_date is not None else 16,
            )
            if not isinstance(financial_history, list):
                financial_history = []
        if not financial_history:
            latest_bundle = await asyncio.to_thread(
                self._run_financial_storage_call,
                storage,
                "get_financial_statement_bundle",
                normalized_id,
                include_statements=False,
            )
            if isinstance(latest_bundle, dict):
                financial_history = [latest_bundle]
        if not financial_history:
            return None

        from research.dcf_input_governance import (
            derive_cash_and_debt,
            derive_capital_expenditure,
            enrich_instrument_with_industry,
            select_financial_bundle_as_of,
        )

        financial_bundle = select_financial_bundle_as_of(
            financial_history,
            valuation_date=target_valuation_date,
            exchange=instrument.get("exchange"),
        )
        if financial_bundle is None:
            # Compatibility for synthetic/test bundles without top-level period metadata.
            financial_bundle = deepcopy(financial_history[0])

        industry_membership = await self._get_dcf_industry_membership(
            storage,
            normalized_id,
            valuation_date=target_valuation_date,
            historical_request=valuation_date is not None,
        )
        instrument = enrich_instrument_with_industry(instrument, industry_membership)
        if industry_membership:
            financial_bundle["dcf_industry_membership"] = deepcopy(industry_membership)
            lineage = financial_bundle.get("lineage")
            if not isinstance(lineage, dict):
                lineage = {}
                financial_bundle["lineage"] = lineage
            lineage["industry_membership"] = {
                "taxonomy_system": industry_membership.get("taxonomy_system"),
                "taxonomy_version": industry_membership.get("taxonomy_version"),
                "industry_code": industry_membership.get("industry_code"),
                "sw_l1_code": industry_membership.get("sw_l1_code"),
                "sw_l2_code": industry_membership.get("sw_l2_code"),
                "sw_l3_code": industry_membership.get("sw_l3_code"),
                "mapping_status": industry_membership.get("mapping_status"),
                "effective_date": industry_membership.get("effective_date"),
                "source": industry_membership.get("source"),
                "source_mode": industry_membership.get("source_mode"),
                "data_as_of": industry_membership.get("data_as_of"),
            }

        business_profile_context = await self._resolve_business_profile_context(
            storage,
            normalized_id,
            valuation_date=target_valuation_date,
            industry_membership=industry_membership,
            include_candidates=False,
        )
        financial_bundle["business_profile_context"] = business_profile_context
        profile_lineage = financial_bundle.get("lineage")
        if not isinstance(profile_lineage, dict):
            profile_lineage = {}
            financial_bundle["lineage"] = profile_lineage
        profile_lineage["business_profile_context"] = {
            "profile_version": business_profile_context.get("profile_version"),
            "lineage_hash": business_profile_context.get("lineage_hash"),
            "data_available_cutoff": business_profile_context.get("data_available_cutoff"),
            "status": business_profile_context.get("status"),
        }

        report_period = str(
            financial_bundle.get("report_period")
            or (financial_bundle.get("latest_facts") or {}).get("report_period")
            or ""
        )[:10]
        if report_period:
            capex_context = derive_capital_expenditure(
                financial_history,
                selected_report_period=report_period,
            )
            financial_bundle["capital_expenditure_context"] = capex_context
            if capex_context.get("value") is not None:
                financial_bundle["capital_expenditure"] = capex_context["value"]
                latest_facts = financial_bundle.get("latest_facts")
                if not isinstance(latest_facts, dict):
                    latest_facts = {}
                    financial_bundle["latest_facts"] = latest_facts
                latest_facts.setdefault(
                    "capital_expenditure",
                    capex_context["value"],
                )
                capex_lineage = financial_bundle.get("lineage")
                if not isinstance(capex_lineage, dict):
                    capex_lineage = {}
                    financial_bundle["lineage"] = capex_lineage
                capex_lineage["capital_expenditure"] = capex_context

        balance_sheet_context = derive_cash_and_debt(financial_bundle)
        financial_bundle["cash_and_debt_context"] = balance_sheet_context
        for field_name in (
            "cash_and_equivalents",
            "total_debt",
            "lease_liabilities",
        ):
            if balance_sheet_context.get(field_name) is not None:
                financial_bundle[field_name] = balance_sheet_context[field_name]
                latest_facts = financial_bundle.get("latest_facts")
                if not isinstance(latest_facts, dict):
                    latest_facts = {}
                    financial_bundle["latest_facts"] = latest_facts
                latest_facts[field_name] = balance_sheet_context[field_name]
        balance_lineage = financial_bundle.get("lineage")
        if not isinstance(balance_lineage, dict):
            balance_lineage = {}
            financial_bundle["lineage"] = balance_lineage
        balance_lineage["cash_and_debt"] = balance_sheet_context

        financial_bundle = await self._enrich_dcf_bundle_with_local_shares(
            storage,
            normalized_id,
            financial_bundle,
            valuation_date=target_valuation_date,
        )
        financial_bundle = await asyncio.to_thread(
            self._enrich_dcf_bundle_with_broker_risk_control_facts,
            storage,
            normalized_id,
            financial_bundle,
        )

        latest_quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            end_date=(
                datetime.fromisoformat(target_valuation_date)
                + timedelta(days=1)
                - timedelta(microseconds=1)
            ),
            limit=1,
            return_format="pandas",
        )
        latest_close = None
        if latest_quotes is not None and not latest_quotes.empty:
            latest_close = float(latest_quotes.iloc[0]["close"])

        overrides = {
            key: value
            for key, value in {
                "growth_rate": growth_rate,
                "discount_rate": discount_rate,
                "terminal_growth": terminal_growth,
                "projection_years": projection_years,
                "model_profile": model_profile,
                "model_strategy": model_strategy,
                "valuation_date": target_valuation_date,
                "scenario_set": scenario_set,
                "terminal_method": terminal_method,
                "cash_flow_model": cash_flow_model,
                "include_forecast_rows": include_forecast_rows,
                "include_sensitivity": include_sensitivity,
                "include_lineage": include_lineage,
                "include_model_comparison": include_model_comparison,
                "include_workbook": include_workbook,
                "workbook_style": workbook_style,
                "force_model": force_model,
                "research_mode": research_mode,
            }.items()
            if value is not None
        }
        overrides["business_profile_context"] = business_profile_context
        risk_free_rate_context = await self._get_dcf_risk_free_rate_context(
            storage,
            valuation_date=target_valuation_date,
            exchange=instrument.get("exchange"),
            currency=str(financial_bundle.get("currency") or "CNY"),
        )
        if risk_free_rate_context and risk_free_rate_context.get("value") is not None:
            overrides["risk_free_rate"] = risk_free_rate_context["value"]
            overrides["risk_free_rate_source"] = risk_free_rate_context.get("source")
            overrides["risk_free_rate_source_profile"] = risk_free_rate_context.get(
                "source_profile"
            )
            overrides["risk_free_rate_quality_flag"] = risk_free_rate_context.get(
                "quality_flag"
            )
            overrides["risk_free_rate_as_of_date"] = risk_free_rate_context.get(
                "as_of_date"
            )
            overrides["risk_free_rate_last_updated_at"] = risk_free_rate_context.get(
                "last_updated_at"
            )
            overrides["risk_free_rate_lineage_hash"] = risk_free_rate_context.get(
                "lineage_hash"
            )
            overrides["risk_free_rate_metadata"] = risk_free_rate_context
        dcf_beta_cfg = module_cfg.get("dcf", {}).get("beta", {})
        if "beta" not in overrides and dcf_beta_cfg.get("enabled", True):
            try:
                beta_payload = await self.get_research_beta(
                    normalized_id,
                    benchmark_family=dcf_beta_cfg.get("benchmark_family", "market_default"),
                    benchmark_instrument_id=dcf_beta_cfg.get("benchmark_instrument_id"),
                    window_days=int(dcf_beta_cfg.get("window_days", 252)),
                    as_of_date=date.fromisoformat(target_valuation_date),
                    include_details=False,
                )
            except RuntimeError:
                beta_payload = None
            if beta_payload:
                beta_result = next(
                    (
                        item
                        for item in beta_payload.get("items", [])
                        if item.get("status") == "success" and item.get("beta") is not None
                    ),
                    None,
                )
                if beta_result:
                    overrides["beta"] = float(beta_result["beta"])
                    overrides["beta_source"] = "beta_on_demand"
                    overrides["beta_quality_flag"] = beta_result.get("quality_flag")
                    overrides["beta_interpretation_flags"] = beta_result.get(
                        "interpretation_flags"
                    ) or []
                    overrides["beta_r_squared"] = beta_result.get("r_squared")
                    overrides["beta_p_value"] = beta_result.get("p_value_beta")
                    overrides["beta_benchmark"] = {
                        "benchmark_family": beta_result.get("benchmark_family"),
                        "benchmark_instrument_id": beta_result.get("benchmark_instrument_id"),
                        "benchmark_name": beta_result.get("benchmark_name"),
                        "window_days": beta_result.get("window_days"),
                        "as_of_date": beta_result.get("as_of_date"),
                    }

        explicit_commodity_price_assumption = (
            "commodity_price_assumption" in overrides
        )
        explicit_cycle_index_level = "cycle_index_level" in overrides
        futures_cycle_context = await self._get_dcf_futures_cycle_context(
            normalized_id,
            valuation_date=target_valuation_date,
            industry_membership=industry_membership,
            business_profile_context=business_profile_context,
        )
        if futures_cycle_context:
            overrides.setdefault(
                "commodity_price_assumption",
                futures_cycle_context.get("commodity_price_assumption"),
            )
            overrides.setdefault(
                "cycle_index_level",
                futures_cycle_context.get("cycle_index_level"),
            )
            overrides["futures_cycle_context"] = futures_cycle_context

        special_commodity_context = await self._get_dcf_special_commodity_context(
            valuation_date=overrides.get("valuation_date"),
            target_currency="CNY",
            business_profile_context=business_profile_context,
        )
        if special_commodity_context:
            overrides["special_commodity_market_data_context"] = special_commodity_context
            if special_commodity_context.get("status") == "ready":
                overrides["commodity_cycle_context"] = special_commodity_context
                if not explicit_commodity_price_assumption:
                    overrides["commodity_price_assumption"] = (
                        special_commodity_context.get("commodity_price_assumption")
                    )
                if not explicit_cycle_index_level:
                    overrides["cycle_index_level"] = special_commodity_context.get(
                        "cycle_index_level"
                    )
        elif futures_cycle_context:
            overrides["commodity_cycle_context"] = futures_cycle_context

        fx_context = await self._get_dcf_fx_context(
            valuation_date=overrides.get("valuation_date"),
            research_mode=research_mode,
        )
        if fx_context:
            for assumption_key, assumption in (fx_context.get("assumptions") or {}).items():
                if assumption.get("value") is None:
                    continue
                overrides[assumption_key] = assumption["value"]
                overrides[f"{assumption_key}_source"] = assumption.get("source")
                overrides[f"{assumption_key}_quality_flag"] = assumption.get("quality_flag")
                overrides[f"{assumption_key}_fallback_used"] = assumption.get("fallback_used", False)
                overrides[f"{assumption_key}_as_of_date"] = assumption.get("as_of_date")
                overrides[f"{assumption_key}_last_updated_at"] = assumption.get("last_updated_at")
                overrides[f"{assumption_key}_lineage_hash"] = assumption.get("lineage_hash")
                overrides[f"{assumption_key}_metadata"] = assumption.get("metadata") or {}
            overrides["fx_market_data_context"] = fx_context

        cache_key = self._build_dcf_run_cache_key(
            normalized_id,
            financial_bundle,
            latest_close,
            overrides,
        )
        cached_result = self._get_dcf_run_cache(cache_key, module_cfg)
        if cached_result is not None:
            return cached_result

        from research.valuation_service import ResearchValuationService

        valuation_service = ResearchValuationService(module_cfg)
        result = valuation_service.run_dcf(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            overrides=overrides,
        )
        result = deepcopy(result)
        result["business_profile_context"] = business_profile_context
        if futures_cycle_context:
            cyclical_diagnostics = result.setdefault("cyclical_model_diagnostics", {})
            if isinstance(cyclical_diagnostics, dict):
                cyclical_diagnostics["futures_market_data"] = futures_cycle_context
        if special_commodity_context:
            result = deepcopy(result)
            cyclical_diagnostics = result.setdefault("cyclical_model_diagnostics", {})
            if isinstance(cyclical_diagnostics, dict):
                cyclical_diagnostics["special_commodity_market_data"] = special_commodity_context
            if special_commodity_context.get("blockers"):
                result.setdefault("warnings", [])
                for blocker in special_commodity_context.get("blockers") or []:
                    warning = f"special_commodity_market_data_{blocker}"
                    if warning not in result["warnings"]:
                        result["warnings"].append(warning)
        if fx_context:
            result = deepcopy(result)
            result["fx_market_data"] = fx_context
            if fx_context.get("blockers"):
                result.setdefault("warnings", [])
                for blocker in fx_context.get("blockers") or []:
                    warning = f"fx_market_data_{blocker}"
                    if warning not in result["warnings"]:
                        result["warnings"].append(warning)
        if isinstance(result.get("warnings"), list):
            result["warnings"] = list(dict.fromkeys(result["warnings"]))
        self._store_dcf_run_cache(cache_key, result, module_cfg)
        return result

    async def _get_dcf_industry_membership(
        self,
        storage: Any,
        instrument_id: str,
        *,
        valuation_date: str,
        historical_request: bool,
    ) -> Optional[Dict[str, Any]]:
        """Resolve authoritative Shenwan membership for the DCF valuation date."""
        if historical_request and hasattr(storage, "get_industry_membership_as_of"):
            historical = await asyncio.to_thread(
                storage.get_industry_membership_as_of,
                instrument_id,
                valuation_date,
                taxonomy_system="sw",
                include_snapshot=True,
            )
            normalized = await self._normalize_dcf_historical_industry_membership(
                storage,
                historical,
            )
            if normalized:
                return normalized
            return None
        if not hasattr(storage, "get_industry_membership"):
            return None
        return await asyncio.to_thread(
            storage.get_industry_membership,
            instrument_id,
            include_snapshot=False,
        )

    async def _resolve_business_profile_context(
        self,
        storage: Any,
        instrument_id: str,
        *,
        valuation_date: str,
        industry_membership: Optional[Dict[str, Any]],
        include_candidates: bool,
    ) -> Dict[str, Any]:
        """Return schema-compatible fallback context after legacy BP retirement."""
        from research.company_profile.legacy_context_fallback import (
            build_empty_business_profile_context,
        )

        del storage, industry_membership, include_candidates
        return build_empty_business_profile_context(
            instrument_id,
            as_of_date=valuation_date,
            warning="legacy_business_profile_retired",
        )

    async def _normalize_dcf_historical_industry_membership(
        self,
        storage: Any,
        historical: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(historical, dict):
            return None
        if historical.get("sw_l1_name"):
            return historical
        if not hasattr(storage, "list_industry_taxonomy_records"):
            return None

        taxonomy_system = str(historical.get("taxonomy_system") or "sw")
        taxonomy_version = str(historical.get("taxonomy_version") or "")
        industry_code = str(
            historical.get("mapped_industry_code")
            or historical.get("official_industry_code")
            or ""
        )
        if not industry_code:
            return None
        nodes: Dict[int, Dict[str, Any]] = {}
        current_code: Optional[str] = industry_code
        while current_code and len(nodes) < 3:
            rows = await asyncio.to_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=taxonomy_system,
                taxonomy_version=taxonomy_version,
                industry_code=current_code,
                active_only=False,
                limit=1,
            )
            if not rows:
                return None
            node = rows[0]
            nodes[int(node.get("industry_level") or 0)] = node
            current_code = node.get("parent_code")
        if not nodes:
            return None

        leaf = nodes[max(nodes)]
        normalized = deepcopy(historical)
        normalized.update(
            {
                "industry_code": leaf.get("industry_code"),
                "industry_name": leaf.get("industry_name"),
                "industry_level": leaf.get("industry_level"),
                "parent_code": leaf.get("parent_code"),
                "mapping_status": "authoritative",
                "sw_l1_code": (nodes.get(1) or {}).get("industry_code"),
                "sw_l1_name": (nodes.get(1) or {}).get("industry_name"),
                "sw_l2_code": (nodes.get(2) or {}).get("industry_code"),
                "sw_l2_name": (nodes.get(2) or {}).get("industry_name"),
                "sw_l3_code": (nodes.get(3) or {}).get("industry_code"),
                "sw_l3_name": (nodes.get(3) or {}).get("industry_name"),
            }
        )
        return normalized

    async def _enrich_dcf_bundle_with_local_shares(
        self,
        storage: Any,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        *,
        valuation_date: str,
    ) -> Dict[str, Any]:
        """Attach the latest locally available share count to the DCF bundle."""
        if not hasattr(storage, "get_latest_valuation_input"):
            return financial_bundle
        try:
            valuation_input = await asyncio.to_thread(
                storage.get_latest_valuation_input,
                instrument_id,
                as_of_date=valuation_date,
                include_diagnostics=True,
            )
        except Exception:
            return financial_bundle
        if not isinstance(valuation_input, dict):
            return financial_bundle
        try:
            shares = float(valuation_input.get("shares_outstanding"))
        except (TypeError, ValueError):
            return financial_bundle
        if shares <= 0:
            return financial_bundle

        enriched = deepcopy(financial_bundle)
        enriched["shares_outstanding"] = shares
        latest_facts = enriched.setdefault("latest_facts", {})
        if isinstance(latest_facts, dict):
            latest_facts["shares_outstanding"] = shares
        lineage = enriched.get("lineage")
        if not isinstance(lineage, dict):
            lineage = {}
            enriched["lineage"] = lineage
        share_lineage = {
            "value": shares,
            "as_of_date": valuation_input.get("as_of_date"),
            "data_as_of": valuation_input.get("data_as_of"),
            "source": valuation_input.get("source"),
            "source_mode": valuation_input.get("source_mode"),
            "input_kind": valuation_input.get("input_kind"),
            "unit": valuation_input.get("unit"),
            "quality_flag": "local_point_in_time_valuation_input",
        }
        share_lineage["lineage_hash"] = self._stable_hash(share_lineage)
        lineage["shares_outstanding"] = share_lineage
        return enriched

    async def _get_dcf_risk_free_rate_context(
        self,
        storage: Any,
        *,
        valuation_date: str,
        exchange: Optional[str],
        currency: str,
    ) -> Optional[Dict[str, Any]]:
        """Resolve the local China 10Y yield for RMB A-share DCF."""
        if str(exchange or "").upper() not in {"SSE", "SZSE", "BSE"}:
            return None
        if str(currency or "CNY").upper() != "CNY":
            return None
        if not (
            hasattr(storage, "list_risk_free_rate_series")
            and hasattr(storage, "get_risk_free_rate_observations")
        ):
            return None
        series_rows = await asyncio.to_thread(storage.list_risk_free_rate_series)
        if not isinstance(series_rows, list):
            return None
        series = next(
            (
                item
                for item in series_rows
                if item.get("series_id") == "china_treasury_10y"
            ),
            None,
        )
        if not series:
            return None
        observations = await asyncio.to_thread(
            storage.get_risk_free_rate_observations,
            "china_treasury_10y",
            start_date=(
                date.fromisoformat(valuation_date) - timedelta(days=31)
            ).isoformat(),
            end_date=valuation_date,
        )
        if not isinstance(observations, list):
            return None
        if not observations:
            observations = await asyncio.to_thread(
                storage.get_risk_free_rate_observations,
                "china_treasury_10y",
                end_date=valuation_date,
            )
            if not isinstance(observations, list):
                return None
        eligible = [
            item
            for item in observations
            if item.get("value") is not None
            and str(item.get("observation_date") or "")[:10] <= valuation_date
        ]
        if not eligible:
            return None
        observation = max(
            eligible,
            key=lambda item: str(item.get("observation_date") or ""),
        )
        raw_value = float(observation["value"])
        unit = str(series.get("unit") or "")
        decimal_value = raw_value / 100.0 if unit == "percent_annual" else raw_value
        context = {
            "assumption_key": "risk_free_rate_rmb_10y",
            "series_id": "china_treasury_10y",
            "value": decimal_value,
            "raw_value": raw_value,
            "unit": "rate_decimal_annual",
            "raw_unit": unit,
            "currency": series.get("currency") or "CNY",
            "tenor": series.get("tenor") or "10Y",
            "as_of_date": observation.get("observation_date"),
            "last_updated_at": series.get("updated_at"),
            "source": observation.get("source") or series.get("source"),
            "source_mode": observation.get("source_mode") or series.get("source_mode"),
            "source_profile": series.get("source_profile"),
            "quality_flag": "local_interests_db_observation",
            "fallback_used": False,
            "database": "interests.db",
        }
        context["lineage_hash"] = self._stable_hash(context)
        return context

    async def _get_dcf_special_commodity_context(
        self,
        *,
        valuation_date: Optional[str],
        target_currency: Optional[str] = None,
        business_profile_context: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return company-bound, point-in-time special-commodity DCF inputs."""
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        special_cfg = (module_cfg or {}).get("special_commodity_market_data", {})
        if not special_cfg or not special_cfg.get("enabled", False):
            return None
        company_mappings = [
            item
            for item in (
                business_profile_context.get("executable_exposure_mappings")
                if isinstance(business_profile_context, dict)
                else []
            )
            if isinstance(item, dict)
            and item.get("source") == "approved_company_business_profile"
        ]
        mappings = [
            item
            for item in company_mappings
            if item.get("market_data_family") == "special_commodity"
        ]
        if not mappings:
            return None
        raw_valuation_time = str(
            valuation_date or get_shanghai_time().date().isoformat()
        )
        target_date = raw_valuation_time[:10]
        if "T" in raw_valuation_time or " " in raw_valuation_time:
            valuation_cutoff = datetime.fromisoformat(
                raw_valuation_time.replace("Z", "+00:00")
            )
            if valuation_cutoff.tzinfo is None or valuation_cutoff.utcoffset() is None:
                raise ValueError("commodity valuation timestamp must be timezone-aware")
        else:
            valuation_cutoff = datetime.combine(
                date.fromisoformat(target_date),
                datetime.max.time(),
                tzinfo=get_shanghai_time().tzinfo,
            )
        valuation_cutoff_iso = valuation_cutoff.isoformat()
        selected_series_ids = sorted(
            {
                str(series_id)
                for mapping in mappings
                for series_id in [
                    mapping.get("revenue_series_id"),
                    *(mapping.get("cost_series_ids") or []),
                ]
                if series_id
            }
        )
        blockers: List[str] = []
        warnings: List[str] = []
        if len(selected_series_ids) != 1:
            blockers.append("multiple_company_special_commodity_series_require_spread")
        if len(mappings) != 1:
            blockers.append("multiple_company_special_commodity_mappings_require_review")
        if any(
            item.get("market_data_family") != "special_commodity"
            for item in company_mappings
        ):
            blockers.append("multiple_company_market_families_require_spread")
        selected_mapping = mappings[0] if len(mappings) == 1 else None
        if (
            isinstance(selected_mapping, dict)
            and selected_mapping.get("exposure_role")
            in {"feedstock_cost", "energy_cost"}
        ):
            blockers.append(
                "special_commodity_cost_leg_requires_cross_market_spread_resolver"
                if selected_mapping.get("spread_ids")
                else "cost_only_special_commodity_requires_approved_spread"
            )
        try:
            storage = self._require_special_commodity_storage()
        except Exception as exc:
            return {
                "status": "blocked",
                "source_policy": "local_commodity_db_only",
                "blockers": ["special_commodity_market_data_unavailable"],
                "warnings": [str(exc)],
                "valuation_date": target_date,
                "exposure_mappings": mappings,
            }

        def _load_series_diagnostics() -> tuple[Dict[str, Any], List[str]]:
            output: Dict[str, Any] = {}
            local_blockers: List[str] = []
            diagnostic_cfg = (module_cfg or {}).get("diagnostics", {})
            configured_lookbacks = diagnostic_cfg.get("lookback_years") or [3]
            lookback_years = min(int(item) for item in configured_lookbacks)
            min_observation_ratio = float(
                diagnostic_cfg.get("min_observation_ratio", 0.7)
            )
            start_date = (
                date.fromisoformat(target_date)
                - timedelta(days=int(365.25 * lookback_years))
            ).isoformat()
            for series_id in selected_series_ids:
                series = storage.get_series(series_id)
                if not series or not series.get("active"):
                    local_blockers.append(f"inactive_or_missing_series:{series_id}")
                    continue
                observations = storage.read_observations(
                    series_id=series_id,
                    start_date=start_date,
                    end_date=target_date,
                    available_at_lte=valuation_cutoff_iso,
                )
                numeric: List[Dict[str, Any]] = []
                for item in observations:
                    try:
                        value = float(item.get("value"))
                    except (TypeError, ValueError):
                        continue
                    if (
                        not math.isfinite(value)
                        or str(item.get("observation_date") or "")[:10]
                        > target_date
                    ):
                        continue
                    numeric.append(item)
                if not numeric:
                    local_blockers.append(
                        f"temporal_availability_missing:{series_id}"
                    )
                    continue
                latest = max(
                    numeric,
                    key=lambda item: (
                        str(item.get("observation_date") or ""),
                        str(item.get("source_profile") or ""),
                    ),
                )
                values = sorted(float(item["value"]) for item in numeric)
                latest_value = float(latest["value"])
                count = len(values)
                observations_per_year = {
                    "daily": 252,
                    "weekly": 52,
                    "ten_day": 36,
                    "monthly": 12,
                    "quarterly": 4,
                    "annual": 1,
                }.get(str(series.get("frequency") or "").lower())
                expected_count = (
                    observations_per_year * lookback_years
                    if observations_per_year
                    else count
                )
                min_required = max(
                    2,
                    int(expected_count * min_observation_ratio),
                )
                if count < min_required:
                    local_blockers.append(
                        "insufficient_cycle_observations:"
                        f"{series_id}:{count}/{min_required}"
                    )
                midpoint = count // 2
                median = (
                    values[midpoint]
                    if count % 2
                    else (values[midpoint - 1] + values[midpoint]) / 2.0
                )
                mean = sum(values) / count
                percentile = sum(value <= latest_value for value in values) / count
                latest_identity = {
                    key: latest.get(key)
                    for key in (
                        "series_id",
                        "observation_date",
                        "source_profile",
                        "value",
                        "currency",
                        "unit",
                        "quality_flag",
                        "raw_payload_hash",
                        "row_version",
                        "available_at",
                        "availability_quality",
                        "release_status",
                    )
                }
                output[series_id] = {
                    "series": series,
                    "latest_observation": latest_identity,
                    "diagnostic": {
                        "series_id": series_id,
                        "as_of_date": latest.get("observation_date"),
                        "latest_price": latest_value,
                        "mean_price": mean,
                        "median_price": median,
                        "percentile": percentile,
                        "mean_deviation_pct": (
                            (latest_value - mean) / mean if mean else None
                        ),
                        "cycle_state": (
                            "high"
                            if percentile >= 0.75
                            else "low" if percentile <= 0.25 else "normal"
                        ),
                        "lookback_years": lookback_years,
                        "observation_count": count,
                        "min_required_observations": min_required,
                        "history_coverage_ratio": min(
                            1.0,
                            count / expected_count if expected_count else 0.0,
                        ),
                        "availability_quality": latest.get(
                            "availability_quality"
                        ),
                        "available_at": latest.get("available_at"),
                    },
                }
            return output, local_blockers

        diagnostics_by_series, series_blockers = await asyncio.to_thread(
            _load_series_diagnostics
        )
        blockers.extend(series_blockers)
        selected_series_id = (
            selected_series_ids[0] if len(selected_series_ids) == 1 else None
        )
        selected_payload = diagnostics_by_series.get(selected_series_id or "")
        selected_diagnostic = (
            selected_payload.get("diagnostic")
            if isinstance(selected_payload, dict)
            else None
        )
        selected_observation = (
            selected_payload.get("latest_observation")
            if isinstance(selected_payload, dict)
            else None
        )
        commodity_price_assumption = (
            selected_diagnostic.get("latest_price")
            if isinstance(selected_diagnostic, dict)
            else None
        )
        fx_checks: List[Dict[str, Any]] = []
        target = str(target_currency or "").upper() or None
        observation_currency = str(
            (selected_observation or {}).get("currency") or ""
        ).upper()
        if (
            commodity_price_assumption is not None
            and target
            and observation_currency
            and observation_currency != target
        ):
            try:
                fx_storage = self._require_fx_storage()
                fx_cfg = self.research_config.modules.get("fx_market_data", {})
                from research.fx_market_data import FxReadService

                converted = await asyncio.to_thread(
                    FxReadService(fx_storage, fx_cfg).convert,
                    from_currency=observation_currency,
                    to_currency=target,
                    amount=float(commodity_price_assumption),
                    observation_date=str(
                        (selected_observation or {}).get("observation_date") or ""
                    ),
                    max_lag_days=None,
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
                    "series_id": selected_series_id,
                    "observation_date": (selected_observation or {}).get(
                        "observation_date"
                    ),
                    "from_currency": observation_currency,
                    "to_currency": target,
                    "fx_conversion": converted,
                }
            )
            if converted.get("success"):
                commodity_price_assumption = converted.get("converted_amount")
            else:
                blockers.append("requires_fx_conversion")
                commodity_price_assumption = None
        model_eligible = not blockers
        context = {
            "status": "ready" if model_eligible else "blocked",
            "valuation_date": target_date,
            "source_policy": "local_commodity_db_only",
            "mapping_scope": "approved_company_business_profile",
            "mapping_scope_id": (
                business_profile_context.get("instrument_id")
                if isinstance(business_profile_context, dict)
                else None
            ),
            "target_currency": target,
            "selected_series_id": selected_series_id,
            "selected_mapping": selected_mapping,
            "exposure_mappings": mappings,
            "diagnostics_by_series": {
                series_id: payload["diagnostic"]
                for series_id, payload in diagnostics_by_series.items()
            },
            "diagnostic": selected_diagnostic,
            "commodity_price_assumption": (
                commodity_price_assumption if model_eligible else None
            ),
            "cycle_index_level": (
                selected_diagnostic.get("percentile")
                if model_eligible and isinstance(selected_diagnostic, dict)
                else None
            ),
            "price_percentile": (
                selected_diagnostic.get("percentile")
                if isinstance(selected_diagnostic, dict)
                else None
            ),
            "cycle_state": (
                selected_diagnostic.get("cycle_state")
                if isinstance(selected_diagnostic, dict)
                else None
            ),
            "latest_observation": selected_observation,
            "fx_checks": fx_checks,
            "blockers": sorted(set(blockers)),
            "warnings": sorted(set(warnings)),
        }
        context["lineage_hash"] = self._stable_hash(context)
        return context

    async def _get_dcf_fx_context(
        self,
        *,
        valuation_date: Optional[str],
        research_mode: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Return local FX assumptions for DCF without remote fetches."""
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "source_policy": "local_fx_db_only",
                "blockers": ["fx_market_data_disabled"],
                "warnings": [],
                "assumptions": {},
                "research_mode": research_mode,
            }
        target_date = str(valuation_date or get_shanghai_time().date().isoformat())[:10]
        quality_cfg = module_cfg.get("quality") or {}
        max_lag_days = int(quality_cfg.get("max_stale_observation_days") or 5)
        assumptions: Dict[str, Dict[str, Any]] = {}
        blockers: List[str] = []
        warnings: List[str] = []
        try:
            storage = self._require_fx_storage()
            from research.fx_market_data import FxReadService
            from research.fx_market_data import build_dcf_fx_context_from_local_service

            service = FxReadService(storage, module_cfg)
            return await asyncio.to_thread(
                build_dcf_fx_context_from_local_service,
                service,
                module_cfg,
                valuation_date=target_date,
                research_mode=research_mode,
            )
        except Exception as e:
            blockers.append("fx_market_data_unavailable")
            warnings.append(str(e))
        status = "ready" if not blockers else ("research_fallback_required" if research_mode else "blocked")
        return {
            "status": status,
            "valuation_date": target_date,
            "source_policy": "local_fx_db_only",
            "max_lag_days": max_lag_days,
            "assumptions": assumptions,
            "blockers": blockers,
            "warnings": warnings,
            "research_mode": research_mode,
        }

    async def _get_dcf_futures_cycle_context(
        self,
        instrument_id: str,
        *,
        valuation_date: Optional[str] = None,
        industry_membership: Optional[Dict[str, Any]] = None,
        business_profile_context: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return compact local futures diagnostics for DCF, if configured."""
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not module_cfg.get("enabled", False):
            return None
        try:
            research_storage = self._require_research_storage()
            if industry_membership is None:
                industry_membership = await asyncio.to_thread(
                    research_storage.get_industry_membership,
                    instrument_id,
                    include_snapshot=False,
                )
        except Exception:
            industry_membership = None
        try:
            payload = await self.get_local_futures_cycle_inputs_for_dcf(
                instrument_id,
                industry_membership=industry_membership,
                as_of_date=valuation_date,
                governed_exposure_mappings=(
                    business_profile_context.get("executable_exposure_mappings")
                    if isinstance(business_profile_context, dict)
                    else None
                ),
            )
        except RuntimeError:
            return None
        if payload.get("status") != "success":
            return None
        diagnostics_by_series = payload.get("diagnostics_by_series") or {}
        eligible_mappings = sorted(
            payload.get("mappings") or [],
            key=lambda item: (
                -self._dcf_mapping_strength(item.get("transmission_strength")),
                str(item.get("exposure_role") or ""),
                str(item.get("mapping_id") or ""),
            ),
        )
        if not eligible_mappings:
            return None
        selected_mapping = eligible_mappings[0]
        top_strength = self._dcf_mapping_strength(
            selected_mapping.get("transmission_strength")
        )
        equally_material = [
            item for item in eligible_mappings
            if self._dcf_mapping_strength(item.get("transmission_strength"))
            == top_strength
        ]
        if len(equally_material) > 1:
            return None
        selected_series_id = selected_mapping.get("revenue_series_id") or next(
            iter(selected_mapping.get("cost_series_ids") or []), None
        )
        selected_diagnostic = None
        for series_id in [selected_series_id]:
            diagnostics = diagnostics_by_series.get(series_id) or []
            if not isinstance(diagnostics, list) or not diagnostics:
                continue
            selected_diagnostic = next(
                (
                    item for item in diagnostics
                    if item.get("lookback_years") == 10 and item.get("percentile") is not None
                ),
                None,
            ) or next(
                (item for item in diagnostics if item.get("percentile") is not None),
                diagnostics[0],
            )
            break
        if not selected_diagnostic:
            return None
        selected_series_diagnostics = diagnostics_by_series.get(selected_series_id) or []
        diagnostics_summary = {
            str(item.get("lookback_years")): {
                "latest_price": item.get("latest_price"),
                "mean_price": item.get("mean_price"),
                "median_price": item.get("median_price"),
                "percentile": item.get("percentile"),
                "mean_deviation_pct": item.get("mean_deviation_pct"),
                "cycle_state": item.get("cycle_state"),
                "as_of_date": item.get("as_of_date"),
                "history_coverage_ratio": item.get("history_coverage_ratio"),
                "observation_count": item.get("observation_count"),
            }
            for item in selected_series_diagnostics
            if item.get("lookback_years") is not None
        }
        return {
            "status": "success",
            "instrument_id": instrument_id,
            "mapping_scope": payload.get("mapping_scope"),
            "mapping_scope_id": payload.get("mapping_scope_id"),
            "selected_series_id": selected_series_id,
            "commodity_price_assumption": selected_diagnostic.get("latest_price"),
            "cycle_index_level": selected_diagnostic.get("percentile"),
            "midcycle_price_candidate": selected_diagnostic.get("mean_price")
            or selected_diagnostic.get("median_price"),
            "price_percentile": selected_diagnostic.get("percentile"),
            "cycle_state": selected_diagnostic.get("cycle_state"),
            "diagnostic_as_of_date": selected_diagnostic.get("as_of_date"),
            "diagnostic_lookback_years": selected_diagnostic.get("lookback_years"),
            "diagnostics_summary": diagnostics_summary,
            "diagnostic": selected_diagnostic,
            "selected_mapping": selected_mapping,
            "economic_role": selected_mapping.get("exposure_role"),
            "exposure_mappings": payload.get("mappings") or [],
            "diagnostics_by_series": diagnostics_by_series,
            "input_gaps": payload.get("input_gaps") or [],
            "source_policy": "local_futures_db_only",
            "business_profile_version": (
                business_profile_context.get("profile_version")
                if isinstance(business_profile_context, dict)
                else None
            ),
            "business_profile_lineage_hash": (
                business_profile_context.get("lineage_hash")
                if isinstance(business_profile_context, dict)
                else None
            ),
        }

    @staticmethod
    def _dcf_mapping_strength(value: Any) -> float:
        """Normalize the persisted categorical/decimal mapping materiality."""
        if isinstance(value, str):
            normalized = value.strip().lower()
            categorical = {"low": 0.25, "medium": 0.5, "high": 0.75}
            if normalized in categorical:
                return categorical[normalized]
            value = normalized
        try:
            return float(value or 0.0)
        except (TypeError, ValueError):
            return 0.0

    def _enrich_dcf_bundle_with_broker_risk_control_facts(
        self,
        storage: Any,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Merge local broker risk-control canonical facts into the DCF input bundle."""
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            BROKER_RISK_CONTROL_CANONICAL_FACTS,
            BROKER_RISK_CONTROL_SOURCE_PROFILE,
        )

        if not hasattr(storage, "get_financial_numeric_facts"):
            return financial_bundle
        enriched = deepcopy(financial_bundle)
        latest_facts = enriched.setdefault("latest_facts", {})
        if not isinstance(latest_facts, dict):
            latest_facts = {}
            enriched["latest_facts"] = latest_facts
        lineage = enriched.setdefault("lineage", {})
        if not isinstance(lineage, dict):
            lineage = {}
            enriched["lineage"] = lineage
        selected_rows: Dict[str, Dict[str, Any]] = {}
        for canonical_name in BROKER_RISK_CONTROL_CANONICAL_FACTS:
            if (
                latest_facts.get(canonical_name) is not None
                or enriched.get(canonical_name) is not None
            ):
                # Canonical structured facts are authoritative. PDF-derived
                # broker facts are only a fallback and must not add lineage.
                continue
            try:
                rows = self._run_financial_storage_call(
                    storage,
                    "get_financial_numeric_facts",
                    instrument_id,
                    include_history=True,
                    canonical_fact_name=canonical_name,
                    limit=8,
                )
            except Exception:
                continue
            if not isinstance(rows, list):
                continue
            eligible_rows = [
                row
                for row in rows
                if self._broker_risk_control_fact_is_current_eligible(
                    instrument_id,
                    row,
                )
            ]
            row = self._select_latest_broker_risk_control_fact(eligible_rows)
            if row is None:
                continue
            selected_rows[canonical_name] = row
            latest_facts.setdefault(canonical_name, row.get("fact_value"))
            enriched.setdefault(canonical_name, row.get("fact_value"))

        if not selected_rows:
            return enriched

        facts_lineage = {}
        for canonical_name, row in selected_rows.items():
            raw_fact = row.get("raw_fact") or {}
            dimensions = row.get("dimensions") or {}
            source_file_id = row.get("source_file_id")
            manifest = self._find_financial_source_manifest(
                storage,
                instrument_id=instrument_id,
                report_period=row.get("report_period"),
                source=row.get("source"),
                source_file_id=source_file_id,
            )
            facts_lineage[canonical_name] = {
                "canonical_fact_name": canonical_name,
                "report_period": row.get("report_period"),
                "source_profile": raw_fact.get("source_profile"),
                "source": row.get("source"),
                "source_mode": row.get("source_mode"),
                "source_file_id": source_file_id,
                "unit": row.get("unit"),
                "canonical_unit": row.get("canonical_unit"),
                "data_available_date": (
                    row.get("data_available_date")
                    or (manifest or {}).get("published_at")
                    or (manifest or {}).get("downloaded_at")
                ),
                "parser_version": row.get("parser_version"),
                "report_scope": dimensions.get("report_scope") or raw_fact.get("report_scope"),
                "physical_table": row.get("physical_table"),
            }
        lineage["broker_risk_control"] = {
            "source_profile": "broker_regulatory_financial_facts",
            "primary_source_profile": BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            "supplementary_source_profile": BROKER_RISK_CONTROL_SOURCE_PROFILE,
            "facts": facts_lineage,
        }
        net_capital_lineage = facts_lineage.get("net_capital") or {}
        if net_capital_lineage:
            latest_facts.setdefault(
                "net_capital_report_scope",
                net_capital_lineage.get("report_scope"),
            )
            enriched.setdefault("net_capital_report_scope", net_capital_lineage.get("report_scope"))
            latest_facts.setdefault(
                "net_capital_data_available_date",
                net_capital_lineage.get("data_available_date"),
            )
        return enriched

    def _broker_risk_control_fact_is_current_eligible(
        self,
        instrument_id: str,
        row: Dict[str, Any],
    ) -> bool:
        """Fail closed for annual-report PDF facts under a pending decision."""
        from research.announcement_assets.models import EffectiveDecisionState
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
        )

        raw_fact = row.get("raw_fact") or {}
        if not isinstance(raw_fact, dict) or raw_fact.get(
            "source_profile"
        ) != BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE:
            return True
        report_period = str(row.get("report_period") or "")
        try:
            fiscal_year = int(report_period[:4])
        except (TypeError, ValueError):
            return False
        try:
            access = self._get_announcement_asset_access(initialize_schema=False)
            if not access.repository.schema_initialized():
                return False
            report = access.repository.get_effective_report(
                instrument_id,
                fiscal_year,
            )
        except (AttributeError, OSError, RuntimeError, ValueError):
            return False
        if report is None:
            return False
        if report.decision_state in {
            EffectiveDecisionState.AMBIGUOUS,
            EffectiveDecisionState.PROVISIONAL,
        }:
            return False
        source_asset_id = str(
            raw_fact.get("annual_report_asset_id")
            or raw_fact.get("source_asset_id")
            or ""
        )
        if not source_asset_id:
            return False
        if source_asset_id != report.asset_id:
            return False
        source_observation_version = str(
            raw_fact.get("annual_report_observation_version") or ""
        )
        if (
            source_observation_version
            and source_observation_version != str(report.version_id)
        ):
            return False
        source_content_hash = str(
            raw_fact.get("annual_report_content_hash") or ""
        ).lower()
        return not source_content_hash or source_content_hash == str(
            report.content_hash or ""
        ).lower()

    def _select_latest_broker_risk_control_fact(
        self,
        rows: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            BROKER_RISK_CONTROL_SOURCE_PROFILE,
        )

        research_config = getattr(self, "research_config", None)
        modules = getattr(research_config, "modules", {}) or {}
        financial_cfg = modules.get("financial_statements", {})
        broker_cfg = modules.get(
            "broker_risk_control_reports",
            financial_cfg.get("broker_risk_control_reports", {}),
        )
        source_priority = tuple(
            str(item)
            for item in broker_cfg.get(
                "source_priority",
                (
                    BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
                    BROKER_RISK_CONTROL_SOURCE_PROFILE,
                ),
            )
        )
        priority_by_profile = {
            profile: len(source_priority) - index
            for index, profile in enumerate(source_priority)
        }

        def _source_priority(row: Dict[str, Any]) -> int:
            raw_fact = row.get("raw_fact") or {}
            return priority_by_profile.get(str(raw_fact.get("source_profile") or ""), 0)

        candidates = [
            row for row in rows if row.get("fact_value") is not None and row.get("report_period")
        ]
        if not candidates:
            return None
        return max(
            candidates,
            key=lambda row: (
                str(row.get("report_period") or ""),
                _source_priority(row),
                str(row.get("updated_at") or ""),
            ),
        )

    @staticmethod
    def _find_financial_source_manifest(
        storage: Any,
        *,
        instrument_id: str,
        report_period: Optional[str],
        source: Optional[str],
        source_file_id: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        if not hasattr(storage, "get_financial_source_file_manifests"):
            return None
        try:
            manifests = DataManager._run_financial_storage_call(
                storage,
                "get_financial_source_file_manifests",
                instrument_id=instrument_id,
                report_period=report_period,
                source=source,
            )
        except Exception:
            return None
        if not isinstance(manifests, list):
            return None
        for manifest in manifests:
            if manifest.get("source_file_id") == source_file_id:
                return manifest
        return manifests[0] if manifests else None

    async def get_research_dcf_assumptions(
        self,
        *,
        market: str = "SSE",
        currency: str = "CNY",
    ) -> Dict[str, Any]:
        """读取专业 DCF 本地假设参数。"""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        assumptions = engine.get_assumptions(market=market, currency=currency)
        return {
            "market": market,
            "currency": currency,
            "assumptions": list(assumptions.values()),
            "source_registry": engine.list_assumption_sources(),
        }

    async def refresh_research_dcf_assumptions(
        self,
        *,
        source_profile: str = "manual_config",
        timeout_seconds: Optional[int] = None,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """显式刷新专业 DCF 假设参数。

        当前阶段只暴露本地 source registry 和刷新诊断，不在 DCF 计算路径
        里隐式访问外部数据源。
        """
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return engine.refresh_assumptions(
            source_profile=source_profile,
            timeout_seconds=timeout_seconds,
            dry_run=dry_run,
        )

    async def get_research_dcf_workbook_artifact(self, artifact_id: str) -> Optional[Path]:
        """Resolve a DCF workbook artifact inside the configured report directory."""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")
        if not artifact_id.startswith("dcf_"):
            raise ValueError("invalid DCF workbook artifact id")
        allowed_chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
        if any(ch not in allowed_chars for ch in artifact_id):
            raise ValueError("invalid DCF workbook artifact id")

        dcf_cfg = module_cfg.get("dcf", {}) if isinstance(module_cfg, dict) else {}
        professional = dcf_cfg.get("professional", {}) if isinstance(dcf_cfg, dict) else {}
        workbook_cfg = professional.get("workbook") or dcf_cfg.get("workbook") or {}
        artifact_dir = Path(workbook_cfg.get("artifact_dir", "data/reports/dcf_workbooks"))
        candidate = (artifact_dir / f"{artifact_id}.xlsx").resolve()
        root = artifact_dir.resolve()
        if root not in candidate.parents:
            raise ValueError("invalid DCF workbook artifact path")
        if not candidate.exists() or not candidate.is_file():
            return None
        return candidate

    def _build_dcf_run_cache_key(
        self,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Dict[str, Any],
    ) -> str:
        payload = {
            "instrument_id": instrument_id,
            "financial_bundle_hash": self._stable_hash(financial_bundle),
            "latest_close": latest_close,
            "overrides": overrides,
        }
        return self._stable_hash(payload)

    def _get_dcf_run_cache(
        self,
        cache_key: str,
        module_cfg: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        cache_cfg = self._dcf_cache_config(module_cfg)
        if not cache_cfg.get("enabled", False):
            return None
        entry = self._dcf_run_cache.get(cache_key)
        if not entry:
            return None
        now = datetime.now(timezone.utc)
        if entry["expires_at_dt"] <= now:
            self._dcf_run_cache.pop(cache_key, None)
            return None
        result = deepcopy(entry["result"])
        result["cache_info"] = {
            "enabled": True,
            "cache_hit": True,
            "cache_key": cache_key,
            "cached_at": entry["cached_at"],
            "created_at": entry["cached_at"],
            "expires_at": entry["expires_at"],
            "input_hash": entry.get("input_hash"),
            "parameter_hash": entry.get("parameter_hash"),
            "entry_count": len(self._dcf_run_cache),
            "invalidation_policy": entry["invalidation_policy"],
        }
        return result

    def _store_dcf_run_cache(
        self,
        cache_key: str,
        result: Dict[str, Any],
        module_cfg: Dict[str, Any],
    ) -> None:
        cache_cfg = self._dcf_cache_config(module_cfg)
        if not cache_cfg.get("enabled", False):
            if isinstance(result, dict):
                result["cache_info"] = {"enabled": False, "cache_hit": False}
            return
        now = datetime.now(timezone.utc).replace(microsecond=0)
        ttl_hours = int(cache_cfg.get("ttl_hours", 24) or 24)
        expires_at_dt = now + timedelta(hours=ttl_hours)
        cache_result = deepcopy(result)
        cache_result["cache_info"] = {
            "enabled": True,
            "cache_hit": False,
            "cache_key": cache_key,
            "cached_at": now.isoformat(),
            "created_at": now.isoformat(),
            "expires_at": expires_at_dt.isoformat(),
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "entry_count": len(self._dcf_run_cache) + (0 if cache_key in self._dcf_run_cache else 1),
            "invalidation_policy": "financial_bundle_hash/latest_close/overrides_identity_change",
        }
        result["cache_info"] = deepcopy(cache_result["cache_info"])
        self._dcf_run_cache[cache_key] = {
            "created_at": now.isoformat(),
            "cached_at": now.isoformat(),
            "expires_at": expires_at_dt.isoformat(),
            "expires_at_dt": expires_at_dt,
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "invalidation_policy": cache_result["cache_info"]["invalidation_policy"],
            "summary": self._dcf_run_cache_summary(cache_result),
            "result": cache_result,
        }
        self._trim_dcf_run_cache(cache_cfg)

    def _dcf_run_cache_summary(self, result: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "instrument_id": result.get("instrument_id"),
            "model_profile": result.get("model_profile"),
            "status": result.get("status"),
            "valuation_date": result.get("valuation_date"),
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "assumption_snapshot": result.get("assumptions"),
            "forecast_rows": result.get("forecast_rows", []),
            "sensitivity": result.get("sensitivity", []),
            "workbook": result.get("workbook"),
        }

    def _trim_dcf_run_cache(self, cache_cfg: Dict[str, Any]) -> None:
        max_entries = int(cache_cfg.get("max_entries", 128) or 128)
        while len(self._dcf_run_cache) > max_entries:
            oldest_key = min(
                self._dcf_run_cache,
                key=lambda key: self._dcf_run_cache[key]["created_at"],
            )
            self._dcf_run_cache.pop(oldest_key, None)

    @staticmethod
    def _dcf_cache_config(module_cfg: Dict[str, Any]) -> Dict[str, Any]:
        dcf_cfg = module_cfg.get("dcf", {}) if isinstance(module_cfg, dict) else {}
        professional = dcf_cfg.get("professional", {}) if isinstance(dcf_cfg, dict) else {}
        cache_cfg = professional.get("bounded_cache") or dcf_cfg.get("bounded_cache") or {}
        return cache_cfg if isinstance(cache_cfg, dict) else {}

    @staticmethod
    def _stable_hash(payload: Any) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:16]

    async def get_research_dcf_model_profiles(self) -> Dict[str, Any]:
        """读取专业 DCF 模型 profile 注册表。"""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return {"model_profiles": engine.list_model_profiles()}

    async def get_research_dcf_input_gaps(
        self,
        instrument_id: str,
        *,
        model_profile: str = "nonfinancial_fcff.v1",
    ) -> Optional[Dict[str, Any]]:
        """读取专业 DCF 输入缺口。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        financial_bundle = await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "get_financial_statement_bundle",
            normalized_id,
            include_statements=False,
        )
        if financial_bundle is None:
            financial_bundle = {"instrument_id": normalized_id}

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return engine.build_input_gaps(
            instrument=instrument,
            financial_bundle=financial_bundle,
            model_profile=model_profile,
        )

    async def get_research_dcf_readiness(
        self,
        instrument_id: str,
    ) -> Optional[Dict[str, Any]]:
        """读取单公司专业 DCF profile readiness。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        financial_bundle = await asyncio.to_thread(
            self._run_financial_storage_call,
            storage,
            "get_financial_statement_bundle",
            normalized_id,
            include_statements=False,
        )
        if financial_bundle is None:
            financial_bundle = {"instrument_id": normalized_id}

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        profile_rows = []
        for profile in engine.list_model_profiles():
            profile_name = profile["model_profile"]
            gaps = engine.build_input_gaps(
                instrument=instrument,
                financial_bundle=financial_bundle,
                model_profile=profile_name,
            )
            implementation_status = profile.get("implementation_status", "unknown")
            blockers = [f"missing_{item['field']}" for item in gaps["missing_fields"]]
            if implementation_status != "implemented":
                blockers.append("model_profile_not_implemented")
            profile_rows.append(
                {
                    "model_profile": profile_name,
                    "implementation_status": implementation_status,
                    "supported_company_types": profile.get("supported_company_types", []),
                    "ready": gaps["ready"] and implementation_status == "implemented",
                    "missing_fields": gaps["missing_fields"],
                    "blockers": blockers,
                    "warnings": [] if implementation_status == "implemented" else ["guardrail_only"],
                }
            )

        return {
            "instrument_id": instrument.get("instrument_id", normalized_id),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "ready": any(item["ready"] for item in profile_rows),
            "profiles": profile_rows,
            "coverage_diagnostics": {
                "profile_count": len(profile_rows),
                "implemented_profile_count": sum(
                    1 for item in profile_rows if item["implementation_status"] == "implemented"
                ),
                "ready_profile_count": sum(1 for item in profile_rows if item["ready"]),
            },
        }

    async def get_research_analyst_coverage(
        self,
        instrument_id: str,
        *,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 analyst coverage。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("analyst_forecasts", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research analyst_forecasts module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService

        query_service = ResearchQueryService(storage)
        forecast = await asyncio.to_thread(
            query_service.get_latest_analyst_forecast,
            normalized_id,
            include_details=include_details,
        )
        if forecast is None:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "analyst_forecasts",
                instrument.get("exchange"),
            ):
                return self._build_empty_analyst_coverage_response(
                    instrument,
                    include_details=include_details,
                )
            return None

        forecast["status"] = "success"
        forecast["missing_reason"] = None
        return forecast

    async def get_research_reports(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 20,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 research reports。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("research_reports", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research research_reports module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService

        query_service = ResearchQueryService(storage)
        rows = await asyncio.to_thread(
            query_service.list_research_reports,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            limit=limit,
            include_details=include_details,
        )
        if not rows:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "research_reports",
                instrument.get("exchange"),
            ):
                return self._build_empty_reports_response(instrument)
            return None

        return {
            "instrument_id": normalized_id,
            "symbol": rows[0].get("symbol"),
            "exchange": rows[0].get("exchange"),
            "data_points": len(rows),
            "window_start": rows[-1].get("publish_date"),
            "window_end": rows[0].get("publish_date"),
            "items": rows,
        }

    async def get_research_sentiment_events(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        event_types: Optional[List[str]] = None,
        limit: int = 50,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 sentiment events。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("sentiment_events", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research sentiment_events module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService

        query_service = ResearchQueryService(storage)
        rows = await asyncio.to_thread(
            query_service.list_sentiment_events,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            event_types=event_types,
            limit=limit,
            include_details=include_details,
        )
        if not rows:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "sentiment_events",
                instrument.get("exchange"),
            ):
                return self._build_empty_sentiment_events_response(instrument)
            return None

        return {
            "instrument_id": normalized_id,
            "symbol": rows[0].get("symbol"),
            "exchange": rows[0].get("exchange"),
            "data_points": len(rows),
            "window_start": rows[-1].get("event_date"),
            "window_end": rows[0].get("event_date"),
            "items": rows,
        }

    async def get_research_risk(
        self,
        instrument_id: str,
        *,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 risk snapshot。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("risk", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research risk module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService
        from research.risk_service import ResearchRiskService

        query_service = ResearchQueryService(storage)
        snapshot = await asyncio.to_thread(
            query_service.get_latest_risk_snapshot,
            normalized_id,
            include_details=include_details,
        )
        if snapshot is None:
            return None

        risk_service = ResearchRiskService(module_cfg)
        return risk_service.build_response(snapshot)

    async def get_research_beta(
        self,
        instrument_id: str,
        *,
        benchmark_family: str = "market_default",
        benchmark_instrument_id: Optional[str] = None,
        window_days: Optional[int] = None,
        as_of_date: Optional[date] = None,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """按需实时计算 benchmark-aware beta。"""
        module_cfg = self.research_config.modules.get("beta", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research beta module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        windows = (
            [int(window_days)]
            if window_days is not None
            else [int(item) for item in module_cfg.get("windows", [60, 120, 252])]
        )
        if not windows or any(item < 2 for item in windows):
            raise ValueError("window_days must be at least 2")

        stock_adjustment = self._normalize_research_adjustment(
            str(module_cfg.get("stock_adjustment", "qfq"))
        )
        benchmark_adjustment = str(module_cfg.get("benchmark_adjustment", "none"))
        quote_limit_days = max(
            int(module_cfg.get("quote_limit_days", 0) or 0),
            max(windows) + 40,
        )
        end_datetime = None
        if as_of_date is not None:
            end_datetime = datetime(
                as_of_date.year,
                as_of_date.month,
                as_of_date.day,
                23,
                59,
                59,
            )

        raw_stock_quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            end_date=end_datetime,
            limit=quote_limit_days,
            return_format="pandas",
        )
        stock_quotes = raw_stock_quotes
        applied_stock_adjustment = "none"
        if raw_stock_quotes is not None and not raw_stock_quotes.empty:
            stock_quotes, applied_stock_adjustment = await self._apply_research_adjustment(
                raw_stock_quotes,
                normalized_id,
                instrument,
                stock_adjustment,
            )

        benchmarks = await self._resolve_research_beta_benchmarks(
            instrument,
            benchmark_family=benchmark_family,
            benchmark_instrument_id=benchmark_instrument_id,
        )
        if not benchmarks:
            benchmarks = [
                {
                    "benchmark_family": benchmark_family or "custom",
                    "benchmark_instrument_id": benchmark_instrument_id or "",
                    "benchmark_name": None,
                    "selection_rule": "benchmark_not_resolved",
                    "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
                }
            ]

        from research.beta_service import ResearchBetaService

        service = ResearchBetaService(module_cfg)
        items: List[Dict[str, Any]] = []
        benchmark_cache: Dict[str, Optional[pd.DataFrame]] = {}
        for benchmark in benchmarks:
            benchmark_quotes = await self._get_research_beta_benchmark_quotes(
                benchmark,
                quote_limit_days=quote_limit_days,
                end_date=end_datetime,
                cache=benchmark_cache,
            )
            for result in service.build_results(
                stock_quotes=stock_quotes,
                benchmark_quotes=benchmark_quotes,
                instrument=instrument,
                benchmark=benchmark,
                windows=windows,
                stock_adjustment=applied_stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
            ):
                items.append(
                    self._research_beta_result_to_dict(
                        result,
                        include_details=include_details,
                    )
                )
        self._attach_research_beta_window_stability_flags(items)

        return {
            "instrument_id": normalized_id,
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "benchmark_family": benchmark_family,
            "benchmark_instrument_id": benchmark_instrument_id,
            "window_days": window_days,
            "windows": windows,
            "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
            "data_points": len(items),
            "items": items,
        }

    async def _resolve_research_beta_benchmarks(
        self,
        instrument: Dict[str, Any],
        *,
        benchmark_family: str,
        benchmark_instrument_id: Optional[str],
    ) -> List[Dict[str, Any]]:
        family = (benchmark_family or "market_default").strip()
        if benchmark_instrument_id:
            return [
                {
                    "benchmark_family": "custom" if family == "all" else family,
                    "benchmark_instrument_id": benchmark_instrument_id,
                    "benchmark_name": None,
                    "selection_rule": "explicit_benchmark_instrument_id",
                }
            ]

        beta_cfg = self.research_config.modules.get("beta", {})
        if family == "market_default":
            board = self._resolve_research_beta_board_benchmark(instrument)
            if board:
                return [
                    {
                        **board,
                        "benchmark_family": "market_default",
                        "selection_rule": f"market_default_from_{board.get('selection_rule')}",
                    }
                ]
            broad = beta_cfg.get("benchmarks", {}).get("market_broad", [])
            if broad:
                item = broad[0]
                return [
                    {
                        "benchmark_family": "market_default",
                        "benchmark_instrument_id": item.get("instrument_id"),
                        "benchmark_name": item.get("name"),
                        "selection_rule": "fallback_first_market_broad",
                    }
                ]
        if family == "market_broad":
            return [
                {
                    "benchmark_family": "market_broad",
                    "benchmark_instrument_id": item.get("instrument_id"),
                    "benchmark_name": item.get("name"),
                    "selection_rule": "configured_market_broad",
                }
                for item in beta_cfg.get("benchmarks", {}).get("market_broad", [])
                if item.get("instrument_id")
            ]
        if family == "board":
            board = self._resolve_research_beta_board_benchmark(instrument)
            return [] if board is None else [board]
        if family == "industry_sw_l2":
            return [await self._resolve_research_beta_industry_benchmark(instrument)]
        if family == "all":
            candidates: List[Dict[str, Any]] = []
            for target_family in ["market_default", "board", "market_broad", "industry_sw_l2"]:
                candidates.extend(
                    await self._resolve_research_beta_benchmarks(
                        instrument,
                        benchmark_family=target_family,
                        benchmark_instrument_id=None,
                    )
                )
            return self._dedupe_research_beta_benchmarks(candidates)
        if family == "custom":
            raise ValueError("benchmark_instrument_id is required when benchmark_family=custom")
        raise ValueError(
            "benchmark_family must be one of market_default, market_broad, board, industry_sw_l2, custom, all"
        )

    @staticmethod
    def _dedupe_research_beta_benchmarks(
        benchmarks: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        deduped: List[Dict[str, Any]] = []
        seen: set[str] = set()
        for benchmark in benchmarks:
            benchmark_id = str(benchmark.get("benchmark_instrument_id") or "")
            key = benchmark_id or (
                f"{benchmark.get('benchmark_family')}:{benchmark.get('selection_rule')}"
            )
            if key in seen:
                continue
            seen.add(key)
            deduped.append(benchmark)
        return deduped

    def _resolve_research_beta_board_benchmark(
        self,
        instrument: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        beta_cfg = self.research_config.modules.get("beta", {})
        symbol = str(instrument.get("symbol") or "")
        exchange = str(instrument.get("exchange") or "")
        for rule in beta_cfg.get("board_benchmark_rules", []):
            exchanges = rule.get("exchanges") or []
            prefixes = rule.get("symbol_prefixes") or []
            if exchanges and exchange not in exchanges:
                continue
            if prefixes and not any(symbol.startswith(str(prefix)) for prefix in prefixes):
                continue
            return {
                "benchmark_family": "board",
                "benchmark_instrument_id": rule.get("benchmark_instrument_id"),
                "benchmark_name": rule.get("benchmark_name"),
                "selection_rule": rule.get("name", "configured_board_rule"),
            }
        return None

    async def _resolve_research_beta_industry_benchmark(
        self,
        instrument: Dict[str, Any],
    ) -> Dict[str, Any]:
        if self.research_storage is None:
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": None,
                "selection_rule": "research_storage_required_for_industry_beta",
            }
        membership = await asyncio.to_thread(
            self.research_storage.get_industry_membership,
            instrument["instrument_id"],
            include_snapshot=False,
        )
        if not membership or membership.get("mapping_status") != "authoritative":
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": None,
                "selection_rule": "authoritative_sw_l2_membership_required",
            }
        sw_index_code = membership.get("sw_l2_index_code")
        sw_l2_name = membership.get("sw_l2_name")
        if not sw_index_code and sw_l2_name:
            sw_index_code = await asyncio.to_thread(
                self._lookup_research_beta_industry_index_code_by_name,
                sw_l2_name,
            )
        if not sw_index_code:
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": sw_l2_name,
                "selection_rule": "industry_benchmark_index_code_not_available",
            }
        return {
            "benchmark_family": "industry_sw_l2",
            "benchmark_instrument_id": str(sw_index_code),
            "benchmark_name": sw_l2_name,
            "selection_rule": "authoritative_sw_l2_membership",
            "taxonomy_system": membership.get("taxonomy_system", "sw"),
            "taxonomy_version": membership.get("taxonomy_version", "sw_2021"),
        }

    def _lookup_research_beta_industry_index_code_by_name(
        self,
        sw_l2_name: str,
    ) -> Optional[str]:
        if self.research_storage is None:
            return None
        normalized = str(sw_l2_name or "").replace("Ⅱ", "").replace("II", "").strip()
        if not normalized:
            return None
        with self.research_storage.get_connection() as conn:
            self.research_storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT sw_index_code
                FROM industry_index_analysis_daily
                WHERE sw_index_name = ?
                   OR REPLACE(REPLACE(sw_index_name, 'Ⅱ', ''), 'II', '') = ?
                GROUP BY sw_index_code
                ORDER BY COUNT(*) DESC
                LIMIT 1
                """,
                (sw_l2_name, normalized),
            ).fetchone()
        return None if row is None else str(row["sw_index_code"])

    async def _get_research_beta_benchmark_quotes(
        self,
        benchmark: Dict[str, Any],
        *,
        quote_limit_days: int,
        end_date: Optional[datetime],
        cache: Dict[str, Optional[pd.DataFrame]],
    ) -> Optional[pd.DataFrame]:
        benchmark_id = benchmark.get("benchmark_instrument_id")
        if not benchmark_id:
            return None
        family = benchmark.get("benchmark_family")
        cache_key = f"{family}:{benchmark_id}:{quote_limit_days}:{end_date}"
        if cache_key in cache:
            return cache[cache_key]
        if family == "industry_sw_l2":
            if self.research_storage is None:
                cache[cache_key] = None
                return None
            end_date_text = None if end_date is None else end_date.date().isoformat()
            rows = await asyncio.to_thread(
                self.research_storage.list_industry_index_analysis_daily,
                taxonomy_system=str(benchmark.get("taxonomy_system", "sw")),
                taxonomy_version=str(benchmark.get("taxonomy_version", "sw_2021")),
                sw_index_code=str(benchmark_id),
                end_date=end_date_text,
                limit=quote_limit_days,
                include_payload=False,
            )
            if not rows:
                cache[cache_key] = None
                return None
            frame = pd.DataFrame(
                [
                    {
                        "time": item.get("trade_date"),
                        "close": item.get("close_index"),
                    }
                    for item in rows
                ]
            )
            cache[cache_key] = frame
            return frame

        frame = await self.db_ops.get_daily_data(
            instrument_id=str(benchmark_id),
            end_date=end_date,
            limit=quote_limit_days,
            return_format="pandas",
        )
        cache[cache_key] = frame
        return frame

    @staticmethod
    def _research_beta_result_to_dict(
        result: Any,
        *,
        include_details: bool,
    ) -> Dict[str, Any]:
        data = dict(result.__dict__)
        details = data.pop("details_json", {})
        if include_details:
            data["diagnostics"] = details
        return data

    @staticmethod
    def _attach_research_beta_window_stability_flags(
        items: List[Dict[str, Any]],
    ) -> None:
        grouped: Dict[tuple[str, str], List[Dict[str, Any]]] = {}
        for item in items:
            if item.get("status") != "success" or item.get("beta") is None:
                continue
            key = (
                str(item.get("benchmark_family") or ""),
                str(item.get("benchmark_instrument_id") or ""),
            )
            grouped.setdefault(key, []).append(item)

        for group_items in grouped.values():
            if len(group_items) < 2:
                continue
            betas = [float(item["beta"]) for item in group_items]
            beta_range = max(betas) - min(betas)
            if beta_range < 0.4:
                continue
            for item in group_items:
                flags = list(item.get("interpretation_flags") or [])
                if "unstable_across_windows" not in flags:
                    flags.append("unstable_across_windows")
                item["interpretation_flags"] = flags
                diagnostics = item.get("diagnostics")
                if isinstance(diagnostics, dict):
                    diagnostics["beta_range_across_returned_windows"] = beta_range

    async def get_research_company_overview(
        self,
        instrument_id: str,
        *,
        include_profile_snapshot: bool = False,
        include_industry_snapshot: bool = False,
        include_financial_snapshot: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 company overview。"""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService

        service = ResearchQueryService(storage)
        overview = await asyncio.to_thread(
            service.get_company_overview,
            normalized_id,
            include_profile_snapshot=include_profile_snapshot,
            include_industry_snapshot=include_industry_snapshot,
            include_financial_snapshot=include_financial_snapshot,
        )
        if overview is not None:
            return overview

        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and (
            self._module_allows_optional_empty_exchange(
                "company_profile",
                instrument.get("exchange"),
            )
            or self._module_allows_optional_empty_exchange(
                "industry",
                instrument.get("exchange"),
            )
            or self._module_allows_optional_empty_exchange(
                "financial_summary",
                instrument.get("exchange"),
            )
        ):
            return self._build_empty_company_overview_response(
                instrument,
                include_profile_snapshot=include_profile_snapshot,
                include_industry_snapshot=include_industry_snapshot,
                include_financial_snapshot=include_financial_snapshot,
            )
        return None

    async def get_research_technical_summary(
        self,
        instrument_id: str,
        *,
        adjust: str = "qfq",
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 technical summary。"""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")

        technical_config = self.research_config.modules.get("technical", {})
        if not technical_config.get("enabled", False):
            raise RuntimeError("research technical module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        requested_adjustment = self._normalize_research_adjustment(
            adjust or technical_config.get("default_adjustment", "qfq")
        )
        summary_config = technical_config.get("summary", {})
        lookback_bars = int(summary_config.get("lookback_bars", 180))

        quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            limit=lookback_bars,
            return_format="pandas",
        )
        if quotes is None or quotes.empty:
            return None

        processed_quotes, applied_adjustment = await self._apply_research_adjustment(
            quotes,
            normalized_id,
            instrument,
            requested_adjustment,
        )

        from research.technical_service import ResearchTechnicalAnalysisService

        service = ResearchTechnicalAnalysisService(summary_config)
        return service.build_summary(
            processed_quotes,
            instrument,
            requested_adjustment=requested_adjustment,
            applied_adjustment=applied_adjustment,
        )

    async def get_research_technical_indicators(
        self,
        instrument_id: str,
        *,
        adjust: str = "qfq",
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        limit: int = 120,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 technical indicators 时间序列。"""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")

        technical_config = self.research_config.modules.get("technical", {})
        if not technical_config.get("enabled", False):
            raise RuntimeError("research technical module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        requested_adjustment = self._normalize_research_adjustment(
            adjust or technical_config.get("default_adjustment", "qfq")
        )
        summary_config = technical_config.get("summary", {})
        lookback_bars = int(summary_config.get("lookback_bars", 180))

        query_limit = limit if start_date or end_date else max(limit, lookback_bars)
        quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            start_date=start_date,
            end_date=end_date,
            limit=query_limit,
            return_format="pandas",
        )
        if quotes is None or quotes.empty:
            return None

        processed_quotes, applied_adjustment = await self._apply_research_adjustment(
            quotes,
            normalized_id,
            instrument,
            requested_adjustment,
        )

        from research.technical_service import ResearchTechnicalAnalysisService

        service = ResearchTechnicalAnalysisService(summary_config)
        return service.build_indicator_series(
            processed_quotes,
            instrument,
            requested_adjustment=requested_adjustment,
            applied_adjustment=applied_adjustment,
            limit=limit,
        )

    async def _apply_research_adjustment(
        self,
        quotes: pd.DataFrame,
        instrument_id: str,
        instrument: Dict[str, Any],
        adjustment: str,
    ) -> Tuple[pd.DataFrame, str]:
        """Apply the requested adjustment for research technical calculations."""
        from utils.adjustment import AdjustmentEngine

        records = quotes.to_dict("records")
        instrument_type = str(instrument.get("type", "")).lower()

        if adjustment in {"qfq", "hfq"} and instrument_type == "stock":
            factors = await self.get_cached_adjustment_factors(instrument_id)
            if factors:
                adjusted_records = AdjustmentEngine.apply_adjustment(
                    records,
                    factors,
                    adjustment,
                )
                return pd.DataFrame(adjusted_records), adjustment

        return pd.DataFrame(AdjustmentEngine.no_adjust(records)), "none"

    @staticmethod
    def _normalize_research_adjustment(adjustment: str) -> str:
        normalized = (adjustment or "qfq").lower().strip()
        if normalized in {"qfq", "forward"}:
            return "qfq"
        if normalized in {"hfq", "backward"}:
            return "hfq"
        if normalized == "none":
            return "none"
        raise ValueError("adjust must be one of qfq, hfq, none")

    async def close(self) -> None:
        """安全关闭所有数据源连接，防止协程退出时 ResourceWarning"""
        if self._llm_client is not None:
            try:
                await self._llm_client.close()
                dm_logger.info("[DataManager] Common LLM client closed safely.")
            except Exception as e:
                dm_logger.error(f"[DataManager] Error closing LLM client: {e}")
            finally:
                self._llm_client = None

        # The client owns only its transport. Shared pool/provider registries
        # are application-owned and must be drained once the data manager is
        # the lifecycle owner, after all LLM work has stopped.
        try:
            from utils.llm import shutdown_shared_llm_resources

            await shutdown_shared_llm_resources()
            dm_logger.info("[DataManager] Shared LLM coordinators closed safely.")
        except Exception as e:
            dm_logger.error(f"[DataManager] Error closing shared LLM coordinators: {e}")

        if hasattr(self, 'source_factory') and self.source_factory:
            try:
                await self.source_factory.close_all()
                dm_logger.info("[DataManager] All data sources closed safely.")
            except Exception as e:
                dm_logger.error(f"[DataManager] Error closing data sources: {e}")

        try:
            db = getattr(self.db_ops, "db", None)
            if db is not None and hasattr(db, "close_async"):
                await db.close_async()
        except Exception as e:
            dm_logger.error(f"[DataManager] Error closing database connections: {e}")
        self._initialized = False
        self._init_components.clear()

    @log_execution('DataManager', 'download_all_historical_data')
    async def download_all_historical_data(
        self, exchanges: Optional[List[str]] = None, start_date: Optional[date] = None,
        end_date: Optional[date] = None, resume: bool = True,
        quality_threshold: float = 0.7, force_update_calendar: bool = True,
        instrument_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        if getattr(self, 'is_running', False):
            dm_logger.warning("download already in progress")
            return {}
        self.is_running = True
        try:
            return await self._get_quote_maintenance_service().download_all_historical_data(
                exchanges=exchanges, start_date=start_date, end_date=end_date,
                resume=resume, quality_threshold=quality_threshold,
                force_update_calendar=force_update_calendar, instrument_types=instrument_types,
            )
        finally:
            self.is_running = False

    async def _update_trading_calendar(self, exchange: str, start_date: date, end_date: date):
        return await self._get_quote_maintenance_service()._update_trading_calendar(
            exchange, start_date, end_date
        )

    @staticmethod
    def _has_configured_calendar_callable(obj: Any, attr: str) -> bool:
        from unittest.mock import NonCallableMock
        if obj is None:
            return False
        if isinstance(obj, NonCallableMock) and attr not in getattr(obj, '__dict__', {}):
            return False
        fn = getattr(obj, attr, None)
        if not callable(fn):
            return False
        if isinstance(fn, NonCallableMock):
            return (
                getattr(fn, 'side_effect', None) is not None
                or not isinstance(getattr(fn, 'return_value', None), NonCallableMock)
            )
        return True

    def _supports_strict_equity_calendar(self) -> bool:
        """True when db_ops or source_factory exposes strict three-state calendar reads."""
        sf = getattr(self, 'source_factory', None)
        if sf is not None:
            from unittest.mock import NonCallableMock
            if not isinstance(sf, NonCallableMock):
                checker = getattr(sf, '_supports_strict_calendar_statuses', None)
                if callable(checker) and checker():
                    return True
            elif self._has_configured_calendar_callable(sf, 'resolve_trading_calendar_statuses'):
                return True
        db_ops = getattr(self, 'db_ops', None)
        return (
            self._has_configured_calendar_callable(db_ops, 'resolve_trading_calendar_statuses')
            or self._has_configured_calendar_callable(db_ops, 'get_trading_calendar_records_strict')
        )

    async def resolve_equity_calendar_statuses(
        self,
        exchange: str,
        dates: Any,
        *,
        bypass_cache: bool = False,
    ) -> Dict[date, Any]:
        """Batch-resolve three-state equity calendar statuses via factory or db_ops."""
        sf = getattr(self, 'source_factory', None)
        if self._has_configured_calendar_callable(sf, 'resolve_trading_calendar_statuses'):
            return await sf.resolve_trading_calendar_statuses(
                exchange, dates, bypass_cache=bypass_cache
            )
        return await self.db_ops.resolve_trading_calendar_statuses(exchange, dates)

    async def _gate_and_save_daily_quotes(
        self, quotes: List[Dict[str, Any]], *, exchange: str,
        start_date: Optional[date] = None, end_date: Optional[date] = None,
        instrument_type: Optional[str] = None, return_stats: bool = False,
        calendar_statuses: Optional[Dict[date, Any]] = None,
    ):
        return await self._get_quote_preparation_service().gate_and_save_daily_quotes(
            quotes, exchange=exchange, start_date=start_date, end_date=end_date,
            instrument_type=instrument_type, return_stats=return_stats,
            calendar_statuses=calendar_statuses,
        )

    async def _get_exchange_processed_count(self, exchange: str) -> int:
        """获取指定交易所已处理的股票数量"""
        try:
            # 查询该交易所有数据的股票数量
            query = """
            SELECT COUNT(DISTINCT dq.instrument_id) as processed_count
            FROM daily_quotes dq
            JOIN instruments i ON dq.instrument_id = i.instrument_id
            WHERE i.exchange = ? AND i.is_active = 1
            """
            result = await self.db_ops.execute_query(query, (exchange,))
            return result[0]['processed_count'] if result else 0
        except Exception as e:
            dm_logger.warning(f"Failed to get processed count for {exchange}: {e}")
            return 0

    async def _download_exchange_precise(
        self, exchange: str, instruments: List[Dict], start_date: date,
        end_date: date, quality_threshold: float, resume: bool = False,
    ):
        return await self._get_quote_maintenance_service()._download_exchange_precise(
            exchange, instruments, start_date, end_date, quality_threshold, resume=resume
        )

    async def _download_batch_precise(
        self, instruments: List[Dict], exchange: str, start_date: date,
        end_date: date, quality_threshold: float, resume: bool = False,
    ):
        return await self._get_quote_maintenance_service()._download_batch_precise(
            instruments, exchange, start_date, end_date, quality_threshold, resume=resume
        )

    async def _download_instrument_by_trading_days(
        self, instrument: Dict, exchange: str, trading_days: List[date],
        quality_threshold: float, start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ):
        return await self._get_quote_maintenance_service()._download_instrument_by_trading_days(
            instrument, exchange, trading_days, quality_threshold,
            start_date=start_date, end_date=end_date,
        )

    async def _improve_data_quality(self, data: List[Dict], instrument: Dict,
                                  trading_days: List[date]) -> List[Dict]:
        """标准数据质量处理和衍生字段计算"""
        improved_data = []

        # 按时间排序以便正确计算衍生字段
        sorted_data = sorted(data, key=lambda x: x['time'])

        for i, quote in enumerate(sorted_data):
            try:
                # 基本数据验证
                if self._validate_quote_data(quote):
                    # 确保基本字段
                    quote['instrument_id'] = instrument['instrument_id']
                    quote['batch_id'] = self.progress.batch_id

                    # 计算衍生字段
                    self._calculate_derived_fields(quote, i, sorted_data, instrument)

                    # 数据质量评分和完整性检查
                    quote['is_complete'] = self._check_data_completeness(quote)
                    quote['quality_score'] = self._calculate_quality_score(quote, instrument)

                    # 检查是否为交易日（仅用于质量控制）
                    time_val = quote.get('time')
                    if isinstance(time_val, datetime):
                        quote_date = time_val.date()
                    elif isinstance(time_val, date):
                        quote_date = time_val
                    else:
                        dm_logger.warning(f"Invalid time type for {instrument.get('instrument_id')}: {type(time_val)}")
                        continue # 跳过此条记录

                    is_trading_day = quote_date in trading_days
                    if not is_trading_day and quote.get('tradestatus', 1) == 1:
                        # 如果不是交易日但交易状态显示正常，标记为异常
                        quote['quality_score'] = max(0.0, quote['quality_score'] - 0.3)

                    improved_data.append(quote)
                else:
                    self.progress.quality_issues += 1

            except Exception as e:
                dm_logger.warning(f"Failed to improve quote data: {e}")
                self.progress.quality_issues += 1

        return improved_data

    def _calculate_derived_fields(
        self, quote: Dict, index: int, sorted_quotes: List[Dict], instrument: Dict
    ) -> Dict:
        return self._get_quote_preparation_service().calculate_derived_fields(
            quote, index, sorted_quotes, instrument
        )

    def _check_data_completeness(self, quote: Dict) -> bool:
        return self._get_quote_preparation_service().check_data_completeness(quote)

  
    def _validate_quote_data(self, quote: Dict) -> bool:
        return self._get_quote_preparation_service().validate_quote_data(quote)

    def _prepare_daily_quote_rows(
        self, data: List[Dict[str, Any]], instrument: Dict[str, Any]
    ) -> Tuple[List[Dict[str, Any]], int]:
        batch_id = getattr(getattr(self, 'progress', None), 'batch_id', None)
        return self._get_quote_preparation_service().prepare_daily_quote_rows(
            data, instrument, batch_id=batch_id
        )

    def _calculate_quality_score(self, quote: Dict, instrument: Dict) -> float:
        return self._get_quote_preparation_service().calculate_quality_score(quote, instrument)

    async def _post_download_analysis(self, exchanges: List[str], start_date: date, end_date: date):
        return await self._get_quote_maintenance_service()._post_download_analysis(
            exchanges, start_date, end_date
        )

    def _get_repair_universe_governance_config(self) -> Dict[str, Any]:
        return self._get_repair_universe_governor().get_repair_universe_governance_config()

    @staticmethod
    def _normalize_repair_universe_mode(mode: Optional[str], *, dry_run: bool = False) -> str:
        from quote_maintenance.repair_universe import RepairUniverseGovernor
        return RepairUniverseGovernor.normalize_repair_universe_mode(mode, dry_run=dry_run)

    def _build_repair_universe_diagnostics(
        self, *, mode: str, start_date: Optional[date], end_date: Optional[date],
        override_lifecycle_filter: bool = False, enabled: bool = True,
    ) -> Dict[str, Any]:
        return self._get_repair_universe_governor().build_repair_universe_diagnostics(
            mode=mode, start_date=start_date, end_date=end_date,
            override_lifecycle_filter=override_lifecycle_filter, enabled=enabled,
        )

    def _record_repair_degraded_fallback(
        self, diagnostics: Dict[str, Any], instrument: Dict[str, Any], window: Dict[str, Any]
    ) -> None:
        return self._get_repair_universe_governor().record_repair_degraded_fallback(
            diagnostics, instrument, window
        )

    def _record_repair_universe_skip(
        self, diagnostics: Dict[str, Any], *, reason: str,
        instrument: Optional[Dict[str, Any]] = None, gap: Optional[DataGapInfo] = None,
        gap_segments: int = 0, missing_days: int = 0,
        start_date: Optional[date] = None, end_date: Optional[date] = None,
        detail: Optional[str] = None, evidence: Optional[Dict[str, Any]] = None,
    ) -> None:
        return self._get_repair_universe_governor().record_repair_universe_skip(
            diagnostics, reason=reason, instrument=instrument, gap=gap,
            gap_segments=gap_segments, missing_days=missing_days,
            start_date=start_date, end_date=end_date, detail=detail, evidence=evidence,
        )

    def _record_repair_universe_clip(
        self, diagnostics: Dict[str, Any], *, reason: str,
        instrument: Dict[str, Any], start_date: Optional[date],
        end_date: Optional[date], evidence: Optional[Dict[str, Any]] = None,
    ) -> None:
        return self._get_repair_universe_governor().record_repair_universe_clip(
            diagnostics, reason=reason, instrument=instrument,
            start_date=start_date, end_date=end_date, evidence=evidence,
        )

    def _validate_repair_universe_override(
        self, *, override_lifecycle_filter: bool,
        instrument_ids: Optional[List[str]] = None,
        limit: Optional[int] = None, config: Optional[Dict[str, Any]] = None,
    ) -> None:
        return self._get_repair_universe_governor().validate_repair_universe_override(
            override_lifecycle_filter=override_lifecycle_filter,
            instrument_ids=instrument_ids, limit=limit, config=config,
        )

    @staticmethod
    def _instrument_types_for_governance_scopes(
        scopes: Optional[List[str]], fallback: List[str]
    ) -> List[str]:
        from quote_maintenance.repair_universe import RepairUniverseGovernor
        return RepairUniverseGovernor.instrument_types_for_governance_scopes(scopes, fallback)

    async def _run_repair_current_master_refresh(
        self, *, job_name: str, exchanges: List[str], instrument_types: List[str],
        target_date: date, scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return await self._get_repair_universe_governor().run_repair_current_master_refresh(
            job_name=job_name, exchanges=exchanges, instrument_types=instrument_types,
            target_date=target_date, scopes=scopes,
        )

    async def _load_index_lifecycle_evidence_by_instrument(
        self, exchanges: List[str], states: List[str]
    ) -> Dict[str, Dict[str, Any]]:
        return await self._get_repair_universe_governor().load_index_lifecycle_evidence_by_instrument(
            exchanges, states
        )

    def _normalize_index_lifecycle_evidence(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return self._get_repair_universe_governor().normalize_index_lifecycle_evidence(row)

    async def _load_first_quote_dates_by_instrument(
        self, instrument_ids: List[str]
    ) -> Dict[str, date]:
        return await self._get_repair_universe_governor().load_first_quote_dates_by_instrument(
            instrument_ids
        )

    def _resolve_repair_window_for_instrument(
        self, instrument: Dict[str, Any], *, start_date: Optional[date], end_date: date,
        mode: str, config: Dict[str, Any],
        lifecycle_evidence: Optional[Dict[str, Any]] = None,
        latest_quote_date: Optional[date] = None,
        first_quote_date: Optional[date] = None,
        override_lifecycle_filter: bool = False,
    ) -> Dict[str, Any]:
        return self._get_repair_universe_governor().resolve_repair_window_for_instrument(
            instrument, start_date=start_date, end_date=end_date, mode=mode, config=config,
            lifecycle_evidence=lifecycle_evidence, latest_quote_date=latest_quote_date,
            first_quote_date=first_quote_date, override_lifecycle_filter=override_lifecycle_filter,
        )

    async def filter_repair_universe(
        self, instruments: List[Dict[str, Any]], *, start_date: Optional[date],
        end_date: date, mode: Optional[str] = None,
        instrument_ids: Optional[List[str]] = None,
        override_lifecycle_filter: bool = False, limit: Optional[int] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        return await self._get_repair_universe_governor().filter_repair_universe(
            instruments, start_date=start_date, end_date=end_date, mode=mode,
            instrument_ids=instrument_ids, override_lifecycle_filter=override_lifecycle_filter,
            limit=limit, dry_run=dry_run,
        )

    async def _is_gap_lifecycle_eligible(
        self, gap: DataGapInfo, instrument: Dict[str, Any], *,
        mode: str = 'historical_backfill', override_lifecycle_filter: bool = False,
    ):
        return await self._get_repair_universe_governor().is_gap_lifecycle_eligible(
            gap, instrument, mode=mode, override_lifecycle_filter=override_lifecycle_filter
        )

    async def detect_data_gaps(
        self, exchanges: List[str], start_date: date, end_date: date, *,
        instrument_types: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        repair_universe_mode: Optional[str] = None,
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        dry_run: bool = False, force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
        include_diagnostics: bool = False,
    ):
        return await self._get_gap_repair_service().detect_data_gaps(
            exchanges, start_date, end_date, instrument_types=instrument_types,
            instrument_ids=instrument_ids, repair_universe_mode=repair_universe_mode,
            override_lifecycle_filter=override_lifecycle_filter,
            repair_universe_limit=repair_universe_limit, dry_run=dry_run,
            force_current_master_refresh=force_current_master_refresh,
            current_master_refresh_scopes=current_master_refresh_scopes,
            include_diagnostics=include_diagnostics,
        )

    async def _detect_instrument_gaps(self, instrument: Dict, start_date: date, end_date: date):
        return await self._get_gap_repair_service()._detect_instrument_gaps(
            instrument, start_date, end_date
        )

    def _merge_consecutive_dates_with_details(self, dates: List[date]):
        return self._get_gap_repair_service()._merge_consecutive_dates_with_details(dates)

    def _assess_gap_severity(self, gap_days: int) -> str:
        from quote_maintenance.gap_repair_service import GapRepairService
        return GapRepairService.assess_gap_severity(gap_days)

    def _get_gap_recommendation(self, gap_days: int) -> str:
        from quote_maintenance.gap_repair_service import GapRepairService
        return GapRepairService.get_gap_recommendation(gap_days)

    def build_gap_skip_key(self, instrument_id: str, gap_start: date, gap_end: date) -> str:
        from quote_maintenance.gap_repair_service import GapRepairService
        return GapRepairService.build_gap_skip_key(instrument_id, gap_start, gap_end)

    def is_gap_skipped(self, skip_set: Set[str], instrument_id: str, gap_start: date, gap_end: date) -> bool:
        from quote_maintenance.gap_repair_service import GapRepairService
        return GapRepairService.is_gap_skipped(skip_set, instrument_id, gap_start, gap_end)

    async def load_gap_skip_set(self, min_fail_count: int = 1, ttl_days: int = 30) -> Set[str]:
        return await self._get_gap_repair_service().load_gap_skip_set(
            min_fail_count=min_fail_count, ttl_days=ttl_days
        )

    async def record_gap_skip(
        self, instrument_id: str, gap_start: date, gap_end: date, reason: str = 'no_data'
    ) -> None:
        return await self._get_gap_repair_service().record_gap_skip(
            instrument_id, gap_start, gap_end, reason=reason
        )

    async def _generate_analysis_report(self, gaps: List[DataGapInfo]) -> Dict[str, Any]:
        return await self._get_gap_repair_service().generate_analysis_report(gaps)

    async def fill_data_gaps(
        self, exchange: str = None, severity_filter: List[str] = None,
        start_date: Optional[date] = None, end_date: Optional[date] = None,
        instrument_ids: Optional[List[str]] = None,
        gap_type_filter: Optional[List[str]] = None,
        max_gap_days: Optional[int] = None, dry_run: bool = False,
        repair_universe_mode: Optional[str] = None,
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        force_current_master_refresh: bool = False,
    ) -> Dict[str, Any]:
        return await self._get_gap_repair_service().fill_data_gaps(
            exchange=exchange, severity_filter=severity_filter,
            start_date=start_date, end_date=end_date, instrument_ids=instrument_ids,
            gap_type_filter=gap_type_filter, max_gap_days=max_gap_days, dry_run=dry_run,
            repair_universe_mode=repair_universe_mode,
            override_lifecycle_filter=override_lifecycle_filter,
            repair_universe_limit=repair_universe_limit,
            force_current_master_refresh=force_current_master_refresh,
        )

    async def _fill_single_gap(self, gap: DataGapInfo) -> bool:
        return await self._get_gap_repair_service().fill_single_gap(gap)

    async def get_quotes(
        self, instrument_id: Optional[str] = None, symbol: Optional[str] = None,
        start_date: Optional[datetime] = None, end_date: Optional[datetime] = None,
        include_quality: bool = True, return_format: str = 'pandas',
    ):
        return await self._get_quote_maintenance_service().get_quotes(
            instrument_id=instrument_id, symbol=symbol,
            start_date=start_date, end_date=end_date,
            include_quality=include_quality, return_format=return_format,
        )

    async def download_single_instrument_data(
        self, instrument_id: str, instrument_info: dict,
        start_date: date, end_date: date, resume: bool = True,
    ) -> bool:
        return await self._get_quote_maintenance_service().download_single_instrument_data(
            instrument_id, instrument_info, start_date, end_date, resume=resume
        )

    async def get_system_status(self) -> Dict[str, Any]:
        """获取标准系统状态"""
        try:
            db_stats = await self.db_ops.get_database_statistics(fast_mode=True)
            source_health = await self.source_factory.health_check_all()
            try:
                change_watermarks = await self.db_ops.get_change_watermark_health()
            except Exception as watermark_e:
                dm_logger.warning(
                    "[DataManager] Failed to collect change watermark health: %s",
                    watermark_e,
                )
                change_watermarks = {"status": "error", "error": str(watermark_e)}

            return {
                'data_manager': {
                    'is_running': self.is_running,
                    'download_progress': {
                        'batch_id': self.progress.batch_id,
                        'total_instruments': self.progress.total_instruments,
                        'processed_instruments': self.progress.processed_instruments,
                        'success_rate': self.progress.get_success_rate(),
                        'quality_score': self.progress.get_data_quality_score(),
                        'data_gaps_detected': self.progress.data_gaps_detected,
                        'elapsed_time': str(self.progress.get_elapsed_time())
                    }
                },
                'database': db_stats,
                'change_watermarks': change_watermarks,
                'data_sources': source_health,
                'timestamp': get_shanghai_time()
            }

        except Exception as e:
            dm_logger.error(f"[DataManager] Failed to get system status: {e}")
            return {'error': str(e)}

    async def _generate_download_report(self, exchanges: List[str]) -> Dict[str, Any]:
        return await self._get_quote_maintenance_service().generate_download_report(exchanges)

    async def _generate_daily_update_report(
        self, exchanges: List[str], target_date: date, update_results: dict
    ) -> Dict[str, Any]:
        return await self._get_quote_maintenance_service().generate_daily_update_report(
            exchanges, target_date, update_results
        )

    def _get_instrument_master_sync_config(self) -> Dict[str, Any]:
        """Return current A-share instrument master sync config with conservative defaults."""
        defaults = {
            'enabled': True,
            'run_before_daily_update': True,
            'skip_for_backfill': True,
            'continue_on_failure': True,
            'timeout_sec': 180,
            'freshness_threshold_hours': 48,
            'pytdx_validation_enabled': False,
            'exchanges': ['SSE', 'SZSE', 'BSE'],
            'bse_delisting_check_enabled': True,
            'bse_delisting_scan_days': 730,
            'bse_delisting_scan_max_pages': 30,
        }

        raw_config = self.data_config.get('instrument_master_sync')
        if not isinstance(raw_config, dict):
            raw_config = self.config.get_nested('data_config.instrument_master_sync', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _get_instrument_master_governance_config(self) -> Dict[str, Any]:
        """Return shared master-governance config while preserving sync defaults."""
        sync_config = self._get_instrument_master_sync_config()
        defaults: Dict[str, Any] = {
            'enabled': sync_config.get('enabled', True),
            'reuse_fresh_master': True,
            'skip_for_backfill': sync_config.get('skip_for_backfill', True),
            'continue_on_failure': sync_config.get('continue_on_failure', True),
            'timeout_sec': sync_config.get('timeout_sec', 180),
            'freshness_threshold_hours': sync_config.get('freshness_threshold_hours', 48),
            'pytdx_validation_enabled': sync_config.get('pytdx_validation_enabled', False),
            'supported_exchanges': sync_config.get('exchanges', ['SSE', 'SZSE', 'BSE']),
            'force_refresh_job_names': ['daily_data_update', 'industry_standard_sync'],
            'current_job_names': [
                'daily_data_update',
                'hk_daily_data_update',
                'industry_shadow_sync',
                'industry_standard_sync',
                'financial_summary_shadow_sync',
                'financial_statements_shadow_sync',
                'shareholder_shadow_sync',
                'shareholder_incremental_sync',
                'financial_disclosure_incremental_sync',
                'financial_disclosure_reconciliation_sync',
                'analyst_forecast_shadow_sync',
                'research_report_shadow_sync',
                'sentiment_event_shadow_sync',
                'technical_snapshot_refresh',
                'risk_snapshot_rebuild',
                'valuation_history_rebuild',
                'valuation_input_sync',
            ],
        }

        raw_config = self.data_config.get('instrument_master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self.config.get_nested('data_config.instrument_master_governance', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _get_master_governance_config(self) -> Dict[str, Any]:
        """Return modular master-governance config with legacy-compatible defaults."""
        legacy = self._get_instrument_master_governance_config()
        index_config = self._get_index_master_governance_config()
        hkex_config = self._get_hkex_instrument_master_sync_config()
        defaults: Dict[str, Any] = {
            'enabled': legacy.get('enabled', True),
            'policies': {
                'a_share_stock': {'enabled': legacy.get('enabled', True)},
                'a_share_index': {'enabled': index_config.get('enabled', False)},
                'hkex_instrument': {'enabled': hkex_config.get('enabled', False)},
            },
            'job_requirements': {},
        }
        raw_config = self.data_config.get('master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self.config.get_nested('data_config.master_governance', {})
        if isinstance(raw_config, dict):
            merged = dict(defaults)
            merged.update({k: v for k, v in raw_config.items() if k not in {'policies', 'job_requirements'}})
            policies = dict(defaults['policies'])
            for scope, scope_config in (raw_config.get('policies') or {}).items():
                if isinstance(scope_config, dict):
                    policies[str(scope)] = {**policies.get(str(scope), {}), **scope_config}
            merged['policies'] = policies
            merged['job_requirements'] = raw_config.get('job_requirements') or {}
            return merged
        return defaults

    def _build_master_governance_orchestrator(self) -> MasterGovernanceOrchestrator:
        """Create a modular governance orchestrator bound to this DataManager."""
        legacy_config = self._get_instrument_master_governance_config()
        index_config = self._get_index_master_governance_config()
        hkex_config = self._get_hkex_instrument_master_sync_config()
        registry = PolicyRegistry([
            AShareStockPolicy(self, legacy_config),
            AShareIndexPolicy(self, index_config),
            HKEXInstrumentPolicy(self, hkex_config),
        ])
        modular_config = self._get_master_governance_config()
        return MasterGovernanceOrchestrator(
            registry=registry,
            policy_config=modular_config.get('policies') or {},
        )

    def _build_master_governance_requirements(
        self,
        *,
        job_name: str,
        exchanges: Optional[List[str]],
        instrument_types: Optional[List[str]] = None,
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> List[MasterGovernanceRequirement]:
        """Resolve explicit modular requirements, falling back to legacy policy."""
        modular_config = self._get_master_governance_config()
        legacy_config = self._get_instrument_master_governance_config()
        if not modular_config.get('enabled', True):
            return []

        default_continue = (
            continue_on_failure
            if continue_on_failure is not None
            else legacy_config.get('continue_on_failure', True)
        )
        configured_requirements = (
            (modular_config.get('job_requirements') or {}).get(job_name)
        )
        resolved_runtime_exchanges = self._resolve_master_governance_exchanges(exchanges)
        requested_runtime_types = {
            str(item).lower()
            for item in (instrument_types or [])
            if str(item).strip()
        }
        local_today = get_shanghai_time().date()
        historical_job = job_type in {'historical', 'backfill', 'point_in_time'}
        if target_date is not None and target_date < local_today:
            historical_job = True
        if configured_requirements:
            requirements: List[MasterGovernanceRequirement] = []
            for raw in configured_requirements:
                requirement = MasterGovernanceRequirement.from_config(
                    raw,
                    job_name=job_name,
                    job_type=job_type,
                    target_date=target_date,
                    default_continue_on_error=default_continue,
                )
                if requested_runtime_types and not (
                    set(requirement.instrument_types) & requested_runtime_types
                ):
                    continue
                if resolved_runtime_exchanges:
                    scoped = [
                        exchange for exchange in requirement.exchanges
                        if exchange in set(resolved_runtime_exchanges)
                    ]
                    if not scoped:
                        continue
                    requirement = replace(requirement, exchanges=scoped)
                if historical_job and legacy_config.get('skip_for_backfill', True) and not force_refresh:
                    requirement = replace(requirement, mode='skip_for_backfill')
                elif force_refresh and 'force_refresh' in SUPPORTED_MODES_BY_SCOPE.get(requirement.scope, set()):
                    requirement = replace(requirement, mode='force_refresh')
                if timeout_sec is not None:
                    requirement = replace(requirement, timeout_sec=timeout_sec)
                requirements.append(requirement)
            return requirements

        resolved_exchanges = resolved_runtime_exchanges
        requested_types = {
            str(item).lower()
            for item in (instrument_types or ['stock'])
            if str(item).strip()
        }

        def _mode(default_force: bool = False) -> str:
            if historical_job and legacy_config.get('skip_for_backfill', True) and not force_refresh:
                return 'skip_for_backfill'
            return 'force_refresh' if (force_refresh or default_force) else 'freshness_gated'

        force_refresh_job_names = self._get_instrument_master_force_refresh_job_names()
        default_force = job_name in force_refresh_job_names and not historical_job
        requirements = []
        a_share_exchanges = [ex for ex in resolved_exchanges if ex in ('SSE', 'SZSE', 'BSE')]
        if a_share_exchanges and ('stock' in requested_types or not requested_types):
            requirements.append(MasterGovernanceRequirement(
                scope='a_share_stock',
                exchanges=a_share_exchanges,
                instrument_types=['stock'],
                mode=_mode(default_force),
                target_date=target_date,
                job_name=job_name,
                job_type=job_type,
                continue_on_error=bool(default_continue),
                timeout_sec=timeout_sec if timeout_sec is not None else legacy_config.get('timeout_sec'),
                freshness_threshold_hours=(
                    freshness_threshold_hours
                    if freshness_threshold_hours is not None
                    else legacy_config.get('freshness_threshold_hours')
                ),
                include_pytdx_validation=(
                    include_pytdx_validation
                    if include_pytdx_validation is not None
                    else legacy_config.get('pytdx_validation_enabled', False)
                ),
                legacy_fallback=True,
            ))

        index_config = self._get_index_master_governance_config()
        index_exchanges = [ex for ex in resolved_exchanges if ex in ('SSE', 'SZSE')]
        if (
            index_exchanges
            and 'index' in requested_types
            and index_config.get('enabled', False)
            and index_config.get('run_before_daily_update', True)
        ):
            requirements.append(MasterGovernanceRequirement(
                scope='a_share_index',
                exchanges=index_exchanges,
                instrument_types=['index'],
                mode=_mode(False),
                target_date=target_date,
                job_name=job_name,
                job_type=job_type,
                continue_on_error=bool(index_config.get('continue_on_failure', default_continue)),
                timeout_sec=index_config.get('timeout_sec'),
                freshness_threshold_hours=index_config.get('freshness_threshold_hours'),
                legacy_fallback=True,
            ))

        hkex_config = self._get_hkex_instrument_master_sync_config()
        if 'HKEX' in resolved_exchanges and hkex_config.get('enabled', False):
            hkex_mode = 'skip_for_backfill' if _mode(False) == 'skip_for_backfill' else hkex_config.get('mode', 'audit_only')
            requirements.append(MasterGovernanceRequirement(
                scope='hkex_instrument',
                exchanges=['HKEX'],
                instrument_types=['stock'],
                mode=hkex_mode,
                target_date=target_date,
                job_name=job_name,
                job_type=job_type,
                continue_on_error=bool(hkex_config.get('continue_on_failure', default_continue)),
                timeout_sec=timeout_sec if timeout_sec is not None else hkex_config.get('timeout_sec'),
                legacy_fallback=True,
            ))
        return requirements

    async def run_master_governance(
        self,
        requirements: List[MasterGovernanceRequirement],
    ) -> Dict[str, Any]:
        """Run modular master governance for explicit requirements."""
        orchestrator = self._build_master_governance_orchestrator()
        return await orchestrator.run(requirements)

    async def run_master_governance_for_job(
        self,
        *,
        job_name: str,
        exchanges: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Resolve and run master governance requirements for a business job."""
        requirements = self._build_master_governance_requirements(
            job_name=job_name,
            exchanges=exchanges,
            instrument_types=instrument_types,
            job_type=job_type,
            target_date=target_date,
            force_refresh=force_refresh,
            include_pytdx_validation=include_pytdx_validation,
            timeout_sec=timeout_sec,
            freshness_threshold_hours=freshness_threshold_hours,
            continue_on_failure=continue_on_failure,
        )
        if not requirements:
            started_at = get_shanghai_time()
            return {
                'status': 'skipped',
                'action': 'skipped',
                'reason': 'no_master_governance_requirements',
                'job_name': job_name,
                'job_type': job_type,
                'started_at': started_at.isoformat(),
                'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0,
                'summary': {
                    'exchanges': [],
                    'added_instruments': 0,
                    'deactivated_instruments': 0,
                    'active_count': 0,
                },
                'exchanges': {},
                'children': [],
                'warnings': [],
                'errors': [],
            }
        result = await self.run_master_governance(requirements)
        result['job_name'] = job_name
        result['job_type'] = job_type
        return result

    def _get_index_master_governance_config(self) -> Dict[str, Any]:
        """Return A-share index master-governance config with conservative defaults."""
        default_master_admission = {
            'canonical_key': 'instrument_id',
            'duplicate_key_policy': 'skip_ambiguous',
            'ambiguous_duplicate_action': 'skip',
            'collapse_identical_duplicates': True,
            'conflict_signature_fields': [
                'name',
                'market',
                'industry',
                'sector',
                'metadata.cni_code',
                'metadata.full_name',
            ],
        }
        defaults: Dict[str, Any] = {
            'enabled': False,
            'run_before_daily_update': True,
            'exchanges': ['SSE', 'SZSE'],
            'official_sources': ['cnindex', 'csindex'],
            'freshness_threshold_hours': 48,
            'stale_no_quote_trading_days': 10,
            'skip_stale_no_quote': True,
            'write_stale_no_quote': False,
            'allow_series_inference': True,
            'sample_limit': 10,
            'continue_on_failure': True,
            'timeout_sec': 120,
            'master_admission': default_master_admission,
        }
        raw_config = self.data_config.get('index_master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self.config.get_nested('data_config.index_master_governance', {})
        if isinstance(raw_config, dict):
            raw_admission = raw_config.get('master_admission')
            defaults.update(raw_config)
            if isinstance(raw_admission, dict):
                defaults['master_admission'] = {
                    **default_master_admission,
                    **raw_admission,
                }
        return defaults

    @staticmethod
    def _get_nested_mapping_value(row: Dict[str, Any], path: str) -> Any:
        value: Any = row
        for part in str(path).split('.'):
            if isinstance(value, dict):
                value = value.get(part)
            else:
                return None
        return value

    def _apply_index_master_admission_rules(
        self,
        rows: List[Dict[str, Any]],
        *,
        config: Dict[str, Any],
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Apply configurable master-data admission rules before writing instruments."""
        admission = config.get('master_admission') or {}
        canonical_key = admission.get('canonical_key') or 'instrument_id'
        duplicate_policy = str(admission.get('duplicate_key_policy') or 'skip_ambiguous').lower()
        ambiguous_action = str(admission.get('ambiguous_duplicate_action') or 'skip').lower()
        collapse_identical = bool(admission.get('collapse_identical_duplicates', True))
        signature_fields = admission.get('conflict_signature_fields') or [
            'name',
            'market',
            'industry',
            'sector',
            'metadata.cni_code',
            'metadata.full_name',
        ]

        rows_by_key: Dict[str, List[Dict[str, Any]]] = {}
        missing_key_count = 0
        for row in rows or []:
            key = self._get_nested_mapping_value(row, canonical_key)
            if not key:
                missing_key_count += 1
                continue
            rows_by_key.setdefault(str(key), []).append(row)

        admitted_rows: List[Dict[str, Any]] = []
        ambiguous_groups: List[Dict[str, Any]] = []
        handled_ambiguous_groups: List[Dict[str, Any]] = []
        collapsed_duplicate_rows = 0
        forced_kept_groups = 0

        for key, rows_for_key in rows_by_key.items():
            if len(rows_for_key) == 1:
                admitted_rows.append(rows_for_key[0])
                continue

            signatures = {
                tuple(
                    str(self._get_nested_mapping_value(row, field) or '')
                    for field in signature_fields
                )
                for row in rows_for_key
            }
            if collapse_identical and len(signatures) == 1:
                admitted_rows.append(rows_for_key[-1])
                collapsed_duplicate_rows += len(rows_for_key) - 1
                continue

            if duplicate_policy in {'keep_first', 'first'}:
                admitted_rows.append(rows_for_key[0])
                forced_kept_groups += 1
                continue
            if duplicate_policy in {'keep_last', 'last'}:
                admitted_rows.append(rows_for_key[-1])
                forced_kept_groups += 1
                continue

            handled_group = self._classify_index_duplicate_group(
                key=key,
                rows_for_key=rows_for_key,
                sample_limit=sample_limit,
            )
            if handled_group.get('handled'):
                admitted_rows.extend(handled_group.get('rows') or [])
                handled_ambiguous_groups.append(handled_group)
                continue

            ambiguous_groups.append({
                'key': key,
                'row_count': len(rows_for_key),
                'samples': [
                    {
                        'instrument_id': row.get('instrument_id'),
                        'symbol': row.get('symbol'),
                        'name': row.get('name'),
                        'market': row.get('market'),
                        'industry': row.get('industry'),
                        'cni_code': (row.get('metadata') or {}).get('cni_code'),
                    }
                    for row in rows_for_key[:max(1, min(sample_limit or 5, 5))]
                ],
            })
            if ambiguous_action != 'skip':
                # Conservative fallback: unsupported ambiguous actions do not write unclear master rows.
                continue

        return {
            'rows': admitted_rows,
            'missing_key_count': missing_key_count,
            'ambiguous_groups': ambiguous_groups,
            'handled_ambiguous_groups': handled_ambiguous_groups,
            'collapsed_duplicate_rows': collapsed_duplicate_rows,
            'forced_kept_groups': forced_kept_groups,
        }

    def _classify_index_duplicate_group(
        self,
        *,
        key: str,
        rows_for_key: List[Dict[str, Any]],
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Classify official index duplicate keys into deterministic outcomes.

        CNIndex publishes multiple identity namespaces. If a duplicate group can be
        reduced to one quote-capable row or one metadata-only representative, it is
        handled and should not become an operator warning.
        """
        quote_rows = [
            row for row in rows_for_key
            if self._is_quote_capable_index_master_row(row)
        ]
        metadata_rows = [
            row for row in rows_for_key
            if self._is_metadata_only_index_master_row(row)
        ]
        sample_rows = [
            {
                'instrument_id': row.get('instrument_id'),
                'symbol': row.get('symbol'),
                'name': row.get('name'),
                'source': row.get('source'),
                'status': row.get('status'),
                'szse_quote_code': (row.get('metadata') or {}).get('szse_quote_code'),
                'cni_code': (row.get('metadata') or {}).get('cni_code'),
            }
            for row in rows_for_key[:max(1, min(sample_limit or 5, 5))]
        ]
        if len(quote_rows) == 1:
            return {
                'handled': True,
                'key': key,
                'classification': 'single_quote_capable_identity',
                'row_count': len(rows_for_key),
                'rows': [quote_rows[0]],
                'samples': sample_rows,
            }
        if len(quote_rows) > 1:
            preferred_row, classification = self._select_preferred_quote_variant(
                quote_rows,
                key=key,
            )
            if preferred_row is not None:
                return {
                    'handled': True,
                    'key': key,
                    'classification': classification,
                    'row_count': len(rows_for_key),
                    'rows': [preferred_row],
                    'samples': sample_rows,
                }
        if not quote_rows and len(metadata_rows) == len(rows_for_key):
            # Keep one representative metadata row for auditability. The metadata-only
            # status keeps it out of tradable daily quote universes.
            return {
                'handled': True,
                'key': key,
                'classification': 'metadata_only_duplicate_identity',
                'row_count': len(rows_for_key),
                'rows': [rows_for_key[-1]],
                'samples': sample_rows,
            }
        return {
            'handled': False,
            'key': key,
            'classification': 'unclassified_duplicate_identity',
            'row_count': len(rows_for_key),
            'rows': [],
            'samples': sample_rows,
        }

    @staticmethod
    def _select_preferred_quote_variant(
        rows: List[Dict[str, Any]],
        *,
        key: str,
    ) -> tuple[Optional[Dict[str, Any]], str]:
        """Pick a deterministic quote identity when official variants share one quote code.

        CNIndex can publish price-return, total-return, and HKD variants under the
        same exchange quote code. The daily quote universe needs one canonical row;
        source-specific identities remain auditable through metadata/evidence.
        """
        if not rows:
            return None, ''

        def _metadata(row: Dict[str, Any]) -> Dict[str, Any]:
            return row.get('metadata') or {}

        price_rows = [
            row for row in rows
            if str(_metadata(row).get('price_return_type') or '').strip() == '价格指数'
        ]
        if len(price_rows) == 1:
            return price_rows[0], 'preferred_price_return_quote_identity'

        cny_rows = [
            row for row in rows
            if '港币' not in str(row.get('name') or '')
            and '港币' not in str(_metadata(row).get('full_name') or '')
        ]
        if len(cny_rows) == 1:
            return cny_rows[0], 'preferred_non_hkd_quote_identity'

        exact_symbol_rows = [
            row for row in rows
            if str(row.get('source_symbol') or row.get('symbol') or '') == str(row.get('symbol') or '')
        ]
        if len(exact_symbol_rows) == 1:
            return exact_symbol_rows[0], 'preferred_exchange_code_quote_identity'

        source_symbol_rows = [
            row for row in rows
            if str(row.get('source_symbol') or '') == str(key).split('.')[0]
        ]
        if len(source_symbol_rows) == 1:
            return source_symbol_rows[0], 'preferred_canonical_source_symbol_identity'

        return None, ''

    @staticmethod
    def _is_metadata_only_index_master_row(row: Dict[str, Any]) -> bool:
        if str(row.get('type') or '').lower() != 'index':
            return False
        status = str(row.get('status') or '').lower()
        if status == 'metadata_only':
            return True
        metadata = row.get('metadata') or {}
        source = str(row.get('source') or '').lower()
        if source == 'cnindex' and not metadata.get('szse_quote_code'):
            return True
        return row.get('is_active') in (False, 0, '0', 'false', 'False') and row.get('trading_status') in (0, '0', False)

    @staticmethod
    def _is_quote_capable_index_master_row(row: Dict[str, Any]) -> bool:
        if str(row.get('type') or '').lower() != 'index':
            return False
        if str(row.get('status') or '').lower() in {'metadata_only', 'inactive', 'calculation_terminated'}:
            return False
        metadata = row.get('metadata') or {}
        source = str(row.get('source') or '').lower()
        instrument_id = str(row.get('instrument_id') or '')
        if source == 'cnindex':
            quote_code = str(metadata.get('szse_quote_code') or '')
            return bool(
                len(quote_code) == 6
                and quote_code.isdigit()
                and instrument_id == f'{quote_code}.SZ'
            )
        if source == 'csindex':
            return instrument_id.upper().endswith(('.SH', '.SZ')) and bool(row.get('admission_evidence'))
        return row.get('is_active') in (True, 1, '1', 'true', 'True')

    def _csindex_has_active_admission(
        self,
        row: Dict[str, Any],
        *,
        snapshots_before: Dict[str, Dict[str, Any]],
        config: Dict[str, Any],
        local_quote_ids: Optional[Set[str]] = None,
    ) -> tuple[bool, str]:
        """Return whether a CSIndex full-list row may enter active quote universe."""
        instrument_id = str(row.get('instrument_id') or '')
        symbol = str(row.get('symbol') or row.get('source_symbol') or '')
        exchange = str(row.get('exchange') or 'SSE').upper()
        snapshot = snapshots_before.get(exchange) or {}
        if instrument_id in (snapshot.get('all_ids') or set()):
            return True, 'local_master_identity'
        if instrument_id in (local_quote_ids or set()):
            return True, 'local_quote_history'

        admission = config.get('master_admission') or {}
        whitelist = set(str(item) for item in (
            config.get('csindex_active_admission_whitelist')
            or admission.get('csindex_active_admission_whitelist')
            or []
        ))
        if instrument_id in whitelist or symbol in whitelist:
            return True, 'configured_whitelist'

        metadata = row.get('metadata') or {}
        evidence = metadata.get('quote_admission_evidence') or row.get('admission_evidence')
        if evidence in {'official_recent_quote', 'fallback_recent_quote', 'local_quote_history'}:
            return True, str(evidence)
        return False, 'reference_only_no_quote_evidence'

    async def _get_existing_quote_instrument_ids(self, instrument_ids: List[str]) -> Set[str]:
        """Return instrument IDs with any local quote rows, batched for admission checks."""
        candidate_ids = sorted({str(item) for item in instrument_ids or [] if item})
        if not candidate_ids:
            return set()
        found_ids: Set[str] = set()
        chunk_size = 500
        for offset in range(0, len(candidate_ids), chunk_size):
            chunk = candidate_ids[offset:offset + chunk_size]
            params = {f'id_{idx}': instrument_id for idx, instrument_id in enumerate(chunk)}
            placeholders = ','.join(f':id_{idx}' for idx in range(len(chunk)))
            rows = await self.db_ops.execute_read_query(
                f"""
                SELECT DISTINCT instrument_id
                FROM daily_quotes
                WHERE instrument_id IN ({placeholders})
                """,
                params,
            )
            for row in rows or []:
                if row.get('instrument_id'):
                    found_ids.add(str(row.get('instrument_id')))
        return found_ids

    async def _filter_index_rows_colliding_with_stock_ids(
        self,
        rows: List[Dict[str, Any]],
        *,
        result: Dict[str, Any],
        sample_limit: int,
    ) -> List[Dict[str, Any]]:
        """Drop index upserts that would overwrite existing stock instrument IDs."""
        candidate_ids = sorted({
            str(row.get('instrument_id'))
            for row in rows or []
            if str(row.get('type') or '').lower() == 'index' and row.get('instrument_id')
        })
        if not candidate_ids:
            return rows

        stock_ids: Set[str] = set()
        chunk_size = 200
        for offset in range(0, len(candidate_ids), chunk_size):
            chunk = candidate_ids[offset:offset + chunk_size]
            params = {f'id_{idx}': instrument_id for idx, instrument_id in enumerate(chunk)}
            placeholders = ','.join(f':id_{idx}' for idx in range(len(chunk)))
            found = await self.db_ops.execute_read_query(
                f"""
                SELECT instrument_id
                FROM instruments
                WHERE type = 'stock'
                  AND instrument_id IN ({placeholders})
                """,
                params,
            )
            for row in found or []:
                if row.get('instrument_id'):
                    stock_ids.add(str(row.get('instrument_id')))

        if not stock_ids:
            return rows

        kept: List[Dict[str, Any]] = []
        summary = result.setdefault('summary', {})
        summary['stock_collision_index_rows_skipped'] = (
            int(summary.get('stock_collision_index_rows_skipped', 0) or 0)
            + len(stock_ids)
        )
        for row in rows:
            instrument_id = str(row.get('instrument_id') or '')
            if instrument_id in stock_ids and str(row.get('type') or '').lower() == 'index':
                if len(summary.setdefault('handled_samples', [])) < sample_limit:
                    summary['handled_samples'].append({
                        'instrument_id': instrument_id,
                        'state': 'stock_collision_skipped',
                        'source': row.get('source'),
                        'name': row.get('name'),
                    })
                continue
            kept.append(row)
        return kept

    def _get_instrument_master_force_refresh_job_names(self) -> set[str]:
        """Return job names that must bypass local master freshness reuse."""
        config = self._get_instrument_master_governance_config()
        return {
            str(item).strip()
            for item in (config.get('force_refresh_job_names') or [])
            if str(item).strip()
        }

    def _get_hkex_instrument_master_sync_config(self) -> Dict[str, Any]:
        """Return HKEX-specific master sync config with audit-first defaults."""
        defaults: Dict[str, Any] = {
            'enabled': False,
            'mode': 'audit_only',
            'timeout_sec': 120,
            'official_securities_list_url': 'https://www.hkex.com.hk/eng/services/trading/securities/securitieslists/ListOfSecurities.xlsx',
            'official_securities_list_file': '',
            'hkexnews_active_list_url': 'https://www.hkexnews.hk/ncms/script/eds/activestock_sehk_e.json',
            'hkexnews_active_list_file': '',
            'hkexnews_delisted_list_url': 'https://www.hkexnews.hk/ncms/script/eds/inactivestock_sehk_e.json',
            'hkexnews_delisted_list_file': '',
            'hkexnews_suspension_main_board_url': 'https://www2.hkexnews.hk/-/media/HKEXnews/Homepage/Exchange-Reports/Prolonged-Suspension-Status-Report/psuspenrep_mb.pdf',
            'hkexnews_suspension_gem_url': 'https://www2.hkexnews.hk/-/media/HKEXnews/Homepage/Exchange-Reports/Prolonged-Suspension-Status-Report/psuspenrep_gem.pdf',
            'hkexnews_suspension_main_board_file': '',
            'hkexnews_suspension_gem_file': '',
            'manual_review_file': 'data/hkex_manual_review.json',
            'akshare_spot_file': '',
            'eastmoney_profile_file': '',
            'fetch_supplemental_live': False,
            'write_review_discrepancies': True,
            'allowed_product_types': ['ordinary_equity', 'reit', 'etf'],
            'pdf_profile': '',
            'trading_status_announcement_scan_enabled': True,
            'trading_status_lookback_months': 8,
            'trading_status_scan_max_pages': 20,
        }
        raw_config = self.data_config.get('hkex_instrument_master_sync')
        if not isinstance(raw_config, dict):
            raw_config = self.config.get_nested('data_config.hkex_instrument_master_sync', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _resolve_master_governance_exchanges(
        self,
        exchanges: Optional[List[str]],
    ) -> List[str]:
        """Resolve a job exchange list for master governance."""
        if exchanges:
            return list(exchanges)

        research_markets = getattr(self.research_config, 'markets', None)
        if research_markets:
            return list(research_markets)

        config = self._get_instrument_master_governance_config()
        return list(config.get('supported_exchanges') or ['SSE', 'SZSE', 'BSE'])

    def _parse_master_updated_at(self, value: Optional[Any]) -> Optional[datetime]:
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
            if parsed.tzinfo is not None:
                parsed = parsed.replace(tzinfo=None)
            return parsed
        except Exception:
            return None

    async def _build_fresh_master_governance_result(
        self,
        *,
        exchanges: List[str],
        freshness_threshold_hours: Optional[float],
        job_name: str,
        job_type: str,
        started_at: datetime,
        unsupported_exchanges: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return a fresh-governance payload when all supported exchanges are fresh."""
        if not exchanges or freshness_threshold_hours is None:
            return None

        from instrument_master_delisting import reusable_terminal_verifications
        terminal_verifications = await reusable_terminal_verifications(
            self.db_ops, exchanges, float(freshness_threshold_hours),
        )
        if terminal_verifications is None:
            return None

        now = datetime.now()
        exchange_results: Dict[str, Dict[str, Any]] = {}
        active_count = 0
        warnings: List[str] = []

        for exchange in exchanges:
            snapshot = await self._get_instrument_master_snapshot(exchange)
            latest_raw = snapshot.get('freshness', {}).get('latest_updated_at')
            latest = self._parse_master_updated_at(latest_raw)
            freshness = dict(snapshot.get('freshness') or {})
            if latest is None:
                return None
            age_hours = (now - latest).total_seconds() / 3600
            freshness['age_hours'] = round(age_hours, 2)
            if age_hours > float(freshness_threshold_hours):
                return None

            active_count += int(snapshot.get('active_count', 0) or 0)
            terminal_verification = terminal_verifications[exchange]
            terminal_warnings = list(terminal_verification.get('warnings') or [])
            warnings.extend(f"{exchange}: {value}" for value in terminal_warnings)
            exchange_results[exchange] = {
                'status': 'warning' if terminal_warnings else 'fresh',
                'reason': 'master_data_within_freshness_window',
                'before': {},
                'after': {
                    'total_count': snapshot.get('total_count', 0),
                    'active_count': snapshot.get('active_count', 0),
                    'inactive_count': snapshot.get('inactive_count', 0),
                    'status_counts': snapshot.get('status_counts', {}),
                    'source_counts': snapshot.get('source_counts', {}),
                },
                'fetched_count': 0,
                'source_usage': {},
                'added_count': 0,
                'deactivated_count': 0,
                'added_samples': [],
                'deactivated_samples': [],
                'freshness': freshness,
                'pytdx_validation': None,
                'delisting_reconciliation': terminal_verification.get('summary') or {},
                'warnings': terminal_warnings,
                'errors': [],
            }

        unsupported = list(unsupported_exchanges or [])
        for exchange in unsupported:
            warnings.append(f"{exchange}: unsupported market for instrument master governance")

        finished_at = get_shanghai_time()
        status = 'warning' if warnings else 'fresh'
        return {
            'status': status,
            'action': 'reused_fresh_master',
            'reason': 'master_data_within_freshness_window',
            'job_name': job_name,
            'job_type': job_type,
            'started_at': started_at.isoformat(),
            'finished_at': finished_at.isoformat(),
            'elapsed_sec': round((finished_at - started_at).total_seconds(), 3),
            'source_priority': ['local_freshness', 'exchange_official', 'baostock', 'akshare', 'pytdx_validation_only'],
            'exchanges': exchange_results,
            'unsupported_exchanges': unsupported,
            'summary': {
                'exchanges': exchanges,
                'added_instruments': 0,
                'deactivated_instruments': 0,
                'active_count': active_count,
            },
            'warnings': warnings,
            'errors': [],
        }

    async def ensure_instrument_master_fresh(
        self,
        exchanges: Optional[List[str]] = None,
        *,
        job_name: str = 'unknown',
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Shared pre-run governance for current instrument master freshness.

        This is the only production pre-run entry point for master freshness.
        It delegates actual A-share source collection and merge semantics to
        sync_instrument_master() so quote, research, and financial jobs share
        one master-data implementation.
        """
        started_at = get_shanghai_time()
        config = self._get_instrument_master_governance_config()

        if not config.get('enabled', True):
            return {
                'status': 'skipped',
                'action': 'skipped',
                'reason': 'disabled_by_config',
                'job_name': job_name,
                'job_type': job_type,
                'started_at': started_at.isoformat(),
                'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0,
                'exchanges': {},
                'unsupported_exchanges': [],
                'summary': {'exchanges': [], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 0},
                'warnings': [],
                'errors': [],
            }

        resolved_exchanges = self._resolve_master_governance_exchanges(exchanges)
        result = await self.run_master_governance_for_job(
            job_name=job_name,
            exchanges=resolved_exchanges,
            instrument_types=['stock'],
            job_type=job_type,
            target_date=target_date,
            force_refresh=force_refresh,
            include_pytdx_validation=include_pytdx_validation,
            timeout_sec=timeout_sec,
            freshness_threshold_hours=freshness_threshold_hours,
            continue_on_failure=continue_on_failure,
        )
        if (
            result.get('reason') == 'no_master_governance_requirements'
            and resolved_exchanges
        ):
            unsupported_exchanges = list(resolved_exchanges)
            return {
                'status': 'skipped',
                'action': 'skipped',
                'reason': 'no_supported_exchange_in_update_scope',
                'job_name': job_name,
                'job_type': job_type,
                'started_at': started_at.isoformat(),
                'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0,
                'exchanges': {},
                'unsupported_exchanges': unsupported_exchanges,
                'summary': {'exchanges': [], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 0},
                'warnings': [f"{ex}: unsupported market for instrument master governance" for ex in unsupported_exchanges],
                'errors': [],
            }
        return result

    async def _get_instrument_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Read a compact stock master snapshot for one exchange."""
        rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, symbol, name, exchange, type, status, is_active,
                   listed_date, delisted_date, source, updated_at
            FROM instruments
            WHERE exchange = :exchange AND type = 'stock'
            """,
            {'exchange': exchange},
        )

        all_ids: Set[str] = set()
        active_ids: Set[str] = set()
        rows_by_id: Dict[str, Dict[str, Any]] = {}
        updated_values: List[str] = []
        status_counts: Dict[str, int] = {}
        source_counts: Dict[str, int] = {}

        for row in rows:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            all_ids.add(instrument_id)
            rows_by_id[instrument_id] = row

            is_active = row.get('is_active')
            if is_active in (True, 1, '1', 'true', 'True'):
                active_ids.add(instrument_id)

            status = str(row.get('status') or 'unknown')
            source = str(row.get('source') or 'unknown')
            status_counts[status] = status_counts.get(status, 0) + 1
            source_counts[source] = source_counts.get(source, 0) + 1

            updated_at = row.get('updated_at')
            if updated_at:
                updated_values.append(str(updated_at))

        updated_values.sort()
        return {
            'exchange': exchange,
            'total_count': len(all_ids),
            'active_count': len(active_ids),
            'inactive_count': max(0, len(all_ids) - len(active_ids)),
            'all_ids': all_ids,
            'active_ids': active_ids,
            'rows_by_id': rows_by_id,
            'status_counts': status_counts,
            'source_counts': source_counts,
            'freshness': {
                'oldest_updated_at': updated_values[0] if updated_values else None,
                'latest_updated_at': updated_values[-1] if updated_values else None,
            },
        }

    async def _get_index_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Read a compact index master snapshot for one exchange."""
        rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, symbol, name, exchange, type, status, is_active,
                   trading_status, listed_date, delisted_date, source, updated_at
            FROM instruments
            WHERE exchange = :exchange AND type = 'index'
            """,
            {'exchange': exchange},
        )

        all_ids: Set[str] = set()
        active_ids: Set[str] = set()
        rows_by_id: Dict[str, Dict[str, Any]] = {}
        updated_values: List[str] = []
        status_counts: Dict[str, int] = {}
        source_counts: Dict[str, int] = {}

        for row in rows:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            all_ids.add(instrument_id)
            rows_by_id[instrument_id] = row

            is_active = row.get('is_active')
            if is_active in (True, 1, '1', 'true', 'True'):
                active_ids.add(instrument_id)

            status = str(row.get('status') or 'unknown')
            source = str(row.get('source') or 'unknown')
            status_counts[status] = status_counts.get(status, 0) + 1
            source_counts[source] = source_counts.get(source, 0) + 1

            updated_at = row.get('updated_at')
            if updated_at:
                updated_values.append(str(updated_at))

        updated_values.sort()
        return {
            'exchange': exchange,
            'total_count': len(all_ids),
            'active_count': len(active_ids),
            'inactive_count': max(0, len(all_ids) - len(active_ids)),
            'all_ids': all_ids,
            'active_ids': active_ids,
            'rows_by_id': rows_by_id,
            'status_counts': status_counts,
            'source_counts': source_counts,
            'freshness': {
                'oldest_updated_at': updated_values[0] if updated_values else None,
                'latest_updated_at': updated_values[-1] if updated_values else None,
            },
        }

    def _summarize_instrument_source_usage(self, instruments: List[Dict[str, Any]]) -> Dict[str, int]:
        usage: Dict[str, int] = {}
        for instrument in instruments or []:
            source = str(instrument.get('source') or 'unknown')
            usage[source] = usage.get(source, 0) + 1
        return usage

    def _infer_stock_source_authority(self, instruments: List[Dict[str, Any]]) -> str:
        authorities = Counter(
            str(item.get('source_authority') or '')
            for item in instruments or []
            if item.get('source_authority')
        )
        if authorities:
            return authorities.most_common(1)[0][0]
        source_usage = self._summarize_instrument_source_usage(instruments)
        if any(str(source).endswith('_official') or source == 'exchange_official' for source in source_usage):
            return 'official'
        if source_usage.get('baostock'):
            return 'baostock_fallback'
        if source_usage.get('akshare'):
            return 'akshare_fallback'
        return 'degraded' if instruments else 'degraded'

    def _build_a_share_stock_metadata_rows(
        self,
        instruments: List[Dict[str, Any]],
        *,
        source_diagnostics: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        diagnostics = source_diagnostics or {}
        rows: List[Dict[str, Any]] = []
        for instrument in instruments or []:
            instrument_id = instrument.get('instrument_id')
            if not instrument_id:
                continue
            metadata = instrument.get('metadata') if isinstance(instrument.get('metadata'), dict) else {}
            rows.append({
                'instrument_id': instrument_id,
                'exchange': instrument.get('exchange'),
                'product_type': 'stock',
                'research_scope': 'include',
                'canonical_instrument_id': instrument_id,
                'is_canonical': True,
                'counter_currency': instrument.get('currency') or 'CNY',
                'official_lifecycle_source': instrument.get('official_lifecycle_source'),
                'source_url': instrument.get('source_url'),
                'raw_snapshot_hash': instrument.get('raw_snapshot_hash'),
                'parser_version': instrument.get('parser_version'),
                'metadata': {
                    **metadata,
                    'source_authority': instrument.get('source_authority'),
                    'selected_source': diagnostics.get('selected_source'),
                    'selected_source_authority': diagnostics.get('selected_source_authority'),
                    'fallback_sources': diagnostics.get('fallback_sources') or [],
                    'fallback_reason': diagnostics.get('fallback_reason'),
                },
            })
        return rows

    def _build_a_share_stock_discrepancy_rows(
        self,
        *,
        exchange: str,
        before: Dict[str, Any],
        instruments: List[Dict[str, Any]],
        source_diagnostics: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        diagnostics = source_diagnostics or {}
        authority = diagnostics.get('selected_source_authority') or self._infer_stock_source_authority(instruments)
        if authority not in {'official', 'official_with_fallback_fields'}:
            return []

        official_ids = {
            item.get('instrument_id')
            for item in instruments or []
            if item.get('instrument_id')
        }
        rows: List[Dict[str, Any]] = []
        missing_ids = (
            (before.get('active_ids') or set()) - official_ids
            if diagnostics.get('official_current_list_complete') else set()
        )
        for instrument_id in sorted(missing_ids):
            rows.append({
                'instrument_id': instrument_id,
                'reason': 'official_current_list_missing_no_terminal_evidence',
                'source_authority': authority,
                'exchange': exchange,
            })
            if len(rows) >= 500:
                break
        for instrument_id in diagnostics.get('fallback_only_ids') or []:
            rows.append({
                'instrument_id': instrument_id,
                'reason': 'fallback_current_list_only_not_admitted_without_official_evidence',
                'source_authority': authority,
                'exchange': exchange,
            })
            if len(rows) >= 1000:
                break
        return rows

    async def _validate_instrument_master_with_pytdx(
        self,
        exchange: str,
        active_ids: Set[str],
    ) -> Dict[str, Any]:
        """Compare pytdx current-list coverage without mutating authoritative fields."""
        result = {
            'status': 'skipped',
            'source': 'pytdx',
            'count': 0,
            'missing_in_db_count': 0,
            'missing_in_pytdx_count': 0,
            'missing_in_db_samples': [],
            'missing_in_pytdx_samples': [],
            'warnings': [],
            'errors': [],
        }

        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory
            self.source_factory = await get_data_source_factory(self.db_ops)

        pytdx_source = None
        if hasattr(self.source_factory, '_get_source_instance'):
            pytdx_source = self.source_factory._get_source_instance('pytdx', region='a_stock')
        if pytdx_source is None:
            result['warnings'].append('pytdx source unavailable')
            return result

        try:
            instruments = await pytdx_source.get_instrument_list(exchange)
            pytdx_ids = {
                inst.get('instrument_id')
                for inst in (instruments or [])
                if inst.get('instrument_id')
            }
            missing_in_db = sorted(pytdx_ids - active_ids)
            missing_in_pytdx = sorted(active_ids - pytdx_ids)
            result.update({
                'status': 'success',
                'count': len(pytdx_ids),
                'missing_in_db_count': len(missing_in_db),
                'missing_in_pytdx_count': len(missing_in_pytdx),
                'missing_in_db_samples': missing_in_db[:20],
                'missing_in_pytdx_samples': missing_in_pytdx[:20],
            })
            if missing_in_db or missing_in_pytdx:
                result['status'] = 'warning'
                result['warnings'].append('pytdx current-list differs from authoritative master data')
        except Exception as exc:
            result['status'] = 'error'
            result['errors'].append(str(exc))

        return result

    @staticmethod
    def _normalize_cninfo_title(title: Optional[str]) -> str:
        """Normalize CNInfo highlighted titles before keyword classification."""
        text = str(title or "")
        return (
            text.replace("<em>", "")
            .replace("</em>", "")
            .replace("&nbsp;", " ")
            .strip()
        )

    @classmethod
    def _classify_bse_delisting_title(cls, title: Optional[str]) -> str:
        """Classify BSE delisting announcement titles for master-data mutation."""
        text = cls._normalize_cninfo_title(title)
        if not text:
            return "irrelevant"
        if any(keyword in text for keyword in ("收购", "交易进展", "公开摘牌方式")):
            return "irrelevant"
        if "摘牌" in text and ("股票" in text or "终止上市" in text):
            return "confirmed_delisted"
        if "终止上市暨摘牌" in text or "退市整理期届满" in text:
            return "confirmed_delisted"
        if any(
            keyword in text
            for keyword in (
                "拟终止",
                "可能被终止上市",
                "退市风险",
                "风险提示",
                "事先告知书",
            )
        ):
            return "risk_only"
        if "终止上市决定" in text or "将被终止上市" in text:
            return "decision_pending_effective_date"
        return "irrelevant"

    @staticmethod
    def _announcement_local_date(value: Optional[str]) -> Optional[date]:
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                parsed = parsed.astimezone(timezone(timedelta(hours=8))).replace(tzinfo=None)
            return parsed.date()
        except Exception:
            return None

    async def _load_a_share_terminal_announcements(self, exchange, targets):
        """Read bounded official attachments through the existing acquisition service."""
        from instrument_master_delisting import scan_terminal_announcements
        service = self._build_official_announcement_acquisition_service(
            request_timeout_seconds=20.0, request_interval_seconds=0.2,
        )
        config = self._get_instrument_master_sync_config()
        options = {}
        if exchange == 'BSE':
            options = {
                'scan_days': int(config.get('bse_delisting_scan_days', 730)),
                'max_pages': max(1, int(config.get('bse_delisting_scan_max_pages', 30))),
            }
        return await asyncio.to_thread(scan_terminal_announcements, service, exchange, targets, **options)

    def _read_hkex_master_file(self, file_path: Optional[str]) -> Optional[str]:
        if not file_path:
            return None
        path = Path(str(file_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        if not path.exists():
            return None
        return path.read_text(encoding="utf-8-sig")

    def _read_hkex_master_binary_file(self, file_path: Optional[str]) -> Optional[bytes]:
        if not file_path:
            return None
        path = Path(str(file_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        if not path.exists():
            return None
        return path.read_bytes()

    def _get_hkex_manual_review_path(self) -> Path:
        config = self._get_hkex_instrument_master_sync_config()
        file_path = config.get('manual_review_file') or 'data/hkex_manual_review.json'
        path = Path(str(file_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        return path

    def _load_hkex_manual_review_entries(self) -> Tuple[Path, List[Dict[str, Any]]]:
        path = self._get_hkex_manual_review_path()
        entries: List[Dict[str, Any]] = []
        if path.exists():
            try:
                payload = json.loads(path.read_text(encoding='utf-8-sig') or '[]')
                if isinstance(payload, dict):
                    payload = payload.get('reviews') or payload.get('rows') or payload.get('data') or []
                if isinstance(payload, list):
                    entries = [item for item in payload if isinstance(item, dict)]
            except Exception as exc:
                raise ValueError(f"invalid HKEX manual review file {path}: {exc}") from exc
        return path, entries

    async def get_hkex_manual_review_evidence(self, *, limit: int = 100) -> Dict[str, Any]:
        """Return recently stored HKEX manual-review lifecycle evidence."""
        path, entries = self._load_hkex_manual_review_entries()
        bounded = entries[-max(1, min(int(limit), 1000)) :]
        return {
            'status': 'success',
            'path': str(path),
            'total': len(entries),
            'entries': bounded,
        }

    async def append_hkex_manual_review_evidence(
        self,
        *,
        instrument_id: str,
        action: str,
        effective_date: Optional[Any] = None,
        reason: str = '',
        evidence_url: str = '',
        reviewed_by: str = '',
    ) -> Dict[str, Any]:
        """Append one operator-reviewed HKEX lifecycle evidence row."""
        from data_sources.hkex_instrument_master import hkex_instrument_id, normalize_hkex_code

        normalized_code = normalize_hkex_code(instrument_id)
        normalized_id = hkex_instrument_id(normalized_code)
        if not normalized_id:
            raise ValueError("instrument_id or stock code is required")

        normalized_action = str(action or '').strip().lower()
        aliases = {
            'delist': 'delisted',
            'deactivate': 'delisted',
            'inactive': 'delisted',
            'suspend': 'suspended',
            'reactivate': 'active',
            'activate': 'active',
        }
        normalized_action = aliases.get(normalized_action, normalized_action)
        if normalized_action not in {'active', 'suspended', 'delisted'}:
            raise ValueError("action must be one of active, suspended, delisted")

        effective_date_text = ''
        if effective_date:
            if isinstance(effective_date, (datetime, date)):
                effective_date_text = effective_date.date().isoformat() if isinstance(effective_date, datetime) else effective_date.isoformat()
            else:
                effective_date_text = str(effective_date).strip()[:10]
                try:
                    datetime.fromisoformat(effective_date_text)
                except ValueError as exc:
                    raise ValueError("effective_date must use YYYY-MM-DD format") from exc

        path = self._get_hkex_manual_review_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        _, entries = self._load_hkex_manual_review_entries()
        entry = {
            'instrument_id': normalized_id,
            'code': normalized_code,
            'action': normalized_action,
            'effective_date': effective_date_text,
            'reason': str(reason or '').strip(),
            'evidence_url': str(evidence_url or '').strip(),
            'reviewed_by': str(reviewed_by or '').strip(),
            'reviewed_at': get_shanghai_time().isoformat(),
        }
        entries.append(entry)
        tmp_path = path.with_suffix(path.suffix + '.tmp')
        tmp_path.write_text(json.dumps(entries, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
        tmp_path.replace(path)
        return {
            'status': 'success',
            'path': str(path),
            'entry': entry,
            'total': len(entries),
        }

    async def _get_hkex_local_master_rows(self) -> List[Dict[str, Any]]:
        rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, symbol, name, exchange, type, status, is_active,
                   listed_date, delisted_date, source, source_symbol, currency,
                   market, industry, sector, trading_status, updated_at
            FROM instruments
            WHERE exchange = 'HKEX' AND type = 'stock'
            """
        )
        return await self._attach_hkex_local_expected_resume_dates(rows)

    async def _attach_hkex_local_expected_resume_dates(
        self,
        rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Restore dated product-cessation windows from last official metadata."""
        from data_sources.hkex_instrument_master import (
            HKEX_PRODUCT_CESSATION_SOURCE,
            hkex_row_expected_resume_date,
        )

        missing_ids = [
            str(row.get('instrument_id'))
            for row in rows or []
            if str(row.get('source') or '') == HKEX_PRODUCT_CESSATION_SOURCE
            and row.get('trading_status') in (0, '0', False)
            and hkex_row_expected_resume_date(row) is None
            and row.get('instrument_id')
        ]
        if not missing_ids:
            return rows
        try:
            placeholders = ', '.join(f':resume_id_{index}' for index in range(len(missing_ids)))
            params = {
                f'resume_id_{index}': instrument_id
                for index, instrument_id in enumerate(missing_ids)
            }
            metadata_rows = await self.db_ops.execute_read_query(
                f"""
                SELECT instrument_id, metadata_json
                FROM instrument_master_metadata
                WHERE instrument_id IN ({placeholders})
                """,
                params,
            )
        except Exception:
            return rows
        dates_by_id: Dict[str, str] = {}
        for meta in metadata_rows or []:
            try:
                payload = json.loads(meta.get('metadata_json') or '{}')
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            resume_date = hkex_row_expected_resume_date(payload)
            instrument_id = str(meta.get('instrument_id') or '')
            if instrument_id and resume_date is not None:
                dates_by_id[instrument_id] = resume_date.isoformat()
        for row in rows or []:
            instrument_id = str(row.get('instrument_id') or '')
            if instrument_id in dates_by_id and hkex_row_expected_resume_date(row) is None:
                row['expected_resume_date'] = dates_by_id[instrument_id]
        return rows

    async def _get_hkex_quote_availability_rows(self, *, stale_days: int = 14) -> List[Dict[str, Any]]:
        rows = await self.db_ops.execute_read_query(
            """
            SELECT i.instrument_id, MAX(q.time) AS last_quote
            FROM instruments i
            LEFT JOIN daily_quotes q ON q.instrument_id = i.instrument_id
            WHERE i.exchange = 'HKEX' AND i.type = 'stock'
            GROUP BY i.instrument_id
            """
        )
        cutoff = get_shanghai_time().date() - timedelta(days=stale_days)
        for row in rows:
            last_quote = row.get('last_quote')
            parsed_date = self._parse_master_updated_at(last_quote)
            row['quote_stale'] = parsed_date is None or parsed_date.date() < cutoff
        return rows

    async def _scan_hkex_trading_status_announcements(
        self,
        config: Dict[str, Any],
    ):
        """Scan HKEXnews halt and eligibility headlines through the shared announcement service."""
        from research.announcements import AnnouncementQuery, AnnouncementScope
        from research.announcements.categories import (
            HKEX_TRADING_ELIGIBILITY_CATEGORIES,
            HKEX_TRADING_STATUS_CATEGORIES,
        )
        from data_sources.hkex_instrument_master import (
            build_hkex_trading_eligibility_snapshot,
            build_hkex_trading_status_snapshot,
        )

        lookback_months = max(1, int(config.get('trading_status_lookback_months', 8)))
        end_dt = get_shanghai_time().date()
        start_year = end_dt.year
        start_month = end_dt.month - lookback_months
        while start_month <= 0:
            start_month += 12
            start_year -= 1
        start_dt = date(start_year, start_month, 1)
        service = self._build_official_announcement_acquisition_service(
            request_timeout_seconds=20.0,
            request_interval_seconds=0.15,
        )
        records_by_id: Dict[str, Any] = {}
        scan_categories = HKEX_TRADING_STATUS_CATEGORIES + HKEX_TRADING_ELIGIBILITY_CATEGORIES
        scan_errors: List[str] = []
        stop_reasons: List[str] = []
        scan_complete = True
        scan_status = 'success'
        for category in scan_categories:
            try:
                route_result = await asyncio.to_thread(
                    service.acquire,
                    AnnouncementQuery(
                        purpose_key="instrument_master_hkex_trading_status",
                        scope=AnnouncementScope(
                            exchange="HKEX",
                            market="HKEX",
                            category=category,
                            start_date=start_dt.isoformat(),
                            end_date=end_dt.isoformat(),
                            page_size=100,
                            max_pages=int(config.get('trading_status_scan_max_pages', 20)),
                        ),
                    ),
                )
            except Exception as exc:
                scan_complete = False
                scan_status = 'failed' if scan_status == 'success' and not records_by_id else 'degraded'
                scan_errors.append(f'{category}: {exc}')
                continue
            scan_result = getattr(route_result, "scan_result", None)
            if scan_result is None:
                scan_complete = False
                scan_status = 'degraded'
                scan_errors.append(f'{category}: missing scan_result')
                continue
            result_status = str(getattr(scan_result, 'status', '') or '')
            if result_status not in {'success', 'success_empty'}:
                scan_complete = False
                if result_status == 'failed' and scan_status == 'success' and not records_by_id:
                    scan_status = 'failed'
                else:
                    scan_status = 'degraded'
            if not bool(getattr(scan_result, 'is_complete', True)):
                scan_complete = False
                if scan_status == 'success':
                    scan_status = 'degraded'
            stop_reason = str(getattr(scan_result, 'stop_reason', '') or '')
            if stop_reason and stop_reason != 'complete':
                stop_reasons.append(f'{category}:{stop_reason}')
            scan_errors.extend(getattr(scan_result, 'errors', ()) or ())
            for record in getattr(scan_result, "records", ()) or ():
                if getattr(record, "source_announcement_id", None):
                    records_by_id[record.source_announcement_id] = record
        if scan_errors and not records_by_id:
            scan_status = 'failed'
        elif scan_errors and scan_status == 'success':
            scan_status = 'degraded'
        records = records_by_id.values()
        return {
            'snapshots': [
                build_hkex_trading_eligibility_snapshot(records, as_of=end_dt),
                build_hkex_trading_status_snapshot(records, as_of=end_dt),
            ],
            'scan': {
                'status': scan_status,
                'is_complete': bool(scan_complete and scan_status in {'success', 'success_empty'}),
                'errors': scan_errors,
                'stop_reason': (
                    '; '.join(stop_reasons)
                    if stop_reasons
                    else ('complete' if scan_complete else 'incomplete')
                ),
            },
        }

    @staticmethod
    def _unwrap_hkex_trading_status_scan(raw: Any) -> Tuple[List[Any], Dict[str, Any]]:
        """Accept the current scan report or legacy snapshot-list mocks."""
        if isinstance(raw, dict) and 'snapshots' in raw:
            snapshots = raw.get('snapshots') or []
            if not isinstance(snapshots, (list, tuple)):
                snapshots = [snapshots]
            scan = dict(raw.get('scan') or {})
            if 'is_complete' not in scan:
                scan['is_complete'] = str(scan.get('status') or '') in {
                    'success',
                    'success_empty',
                }
            if 'status' not in scan:
                scan['status'] = 'success' if scan.get('is_complete') else 'degraded'
            return [item for item in snapshots if item is not None], scan
        if raw is None:
            return [], {'status': 'success', 'is_complete': True}
        if not isinstance(raw, (list, tuple)):
            raw = [raw]
        return [item for item in raw if item is not None], {
            'status': 'success',
            'is_complete': True,
        }

    async def _fetch_hkex_instrument_master_sources(
        self,
        config: Dict[str, Any],
        *,
        timeout_sec: Optional[float],
    ) -> Dict[str, Any]:
        from data_sources.hkex_instrument_master import (
            HKEXManualReviewProvider,
            HKEXNewsStockListProvider,
            HKEXSecuritiesListProvider,
            HKEXSuspensionReportProvider,
            HKEXSupplementalAdapter,
            infer_prolonged_suspension_markets,
        )

        result: Dict[str, Any] = {
            'snapshots': [],
            'official_active_rows': [],
            'official_delisted_rows': [],
            'supplemental_rows': [],
            'suspension_rows': [],
            'untradable_rows': [],
            'trading_status_scan': None,
            'prolonged_suspension_markets': {},
            'warnings': [],
            'errors': [],
        }
        effective_timeout = float(timeout_sec or config.get('timeout_sec') or 60)

        try:
            raw = self._read_hkex_master_file(config.get('official_securities_list_file'))
            provider = HKEXSecuritiesListProvider(
                source_url=config.get('official_securities_list_url') or ''
            )
            if raw is not None:
                snapshot = provider.parse_csv(raw)
            elif config.get('official_securities_list_url'):
                snapshot = await asyncio.to_thread(provider.fetch_csv, timeout_sec=effective_timeout)
            else:
                snapshot = None
                result['warnings'].append('HKEX official securities-list source not configured')
            if snapshot is not None:
                result['snapshots'].append(snapshot)
                result['official_active_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['errors'].append(f"HKEX official securities-list fetch/parse failed: {exc}")

        try:
            raw = self._read_hkex_master_file(config.get('hkexnews_active_list_file'))
            provider = HKEXNewsStockListProvider(
                source_url=config.get('hkexnews_active_list_url') or ''
            )
            if raw is not None:
                snapshot = provider.parse_html(raw, lifecycle_status='active')
            elif config.get('hkexnews_active_list_url'):
                snapshot = await asyncio.to_thread(
                    provider.fetch_html,
                    lifecycle_status='active',
                    timeout_sec=effective_timeout,
                )
            else:
                snapshot = None
            if snapshot is not None:
                result['snapshots'].append(snapshot)
                result['official_active_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['errors'].append(f"HKEXnews active-list fetch/parse failed: {exc}")

        try:
            raw = self._read_hkex_master_file(config.get('hkexnews_delisted_list_file'))
            provider = HKEXNewsStockListProvider(
                source_url=config.get('hkexnews_delisted_list_url') or ''
            )
            if raw is not None:
                snapshot = provider.parse_html(raw, lifecycle_status='delisted')
            elif config.get('hkexnews_delisted_list_url'):
                snapshot = await asyncio.to_thread(
                    provider.fetch_html,
                    lifecycle_status='delisted',
                    timeout_sec=effective_timeout,
                )
            else:
                snapshot = None
            if snapshot is not None:
                result['snapshots'].append(snapshot)
                result['official_delisted_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['errors'].append(f"HKEXnews delisted-list fetch/parse failed: {exc}")

        try:
            raw = self._read_hkex_master_file(config.get('manual_review_file'))
            if raw is not None:
                snapshot = HKEXManualReviewProvider(
                    source_url=config.get('manual_review_file') or 'manual_review_file'
                ).parse(raw)
                result['snapshots'].append(snapshot)
                for row in snapshot.rows:
                    status = str(row.get('status') or '').lower()
                    if status == 'delisted':
                        result['official_delisted_rows'].append(row)
                    elif status == 'suspended':
                        result['suspension_rows'].append(row)
                        result['official_active_rows'].append(row)
                    elif status == 'active':
                        result['official_active_rows'].append(row)
        except Exception as exc:
            result['errors'].append(f"HKEX manual review evidence parse failed: {exc}")

        for config_file_key, config_url_key, market in (
            (
                'hkexnews_suspension_main_board_file',
                'hkexnews_suspension_main_board_url',
                'Main Board',
            ),
            ('hkexnews_suspension_gem_file', 'hkexnews_suspension_gem_url', 'GEM'),
        ):
            if not (config.get(config_file_key) or config.get(config_url_key)):
                result['prolonged_suspension_markets'][market] = {
                    'status': 'not_configured',
                    'row_count': 0,
                }
                continue
            try:
                provider = HKEXSuspensionReportProvider(
                    source_url=config.get(config_url_key) or config.get(config_file_key) or '',
                    market=market,
                    profile_name=str(config.get('pdf_profile') or '').strip() or None,
                )
                raw_pdf = self._read_hkex_master_binary_file(config.get(config_file_key))
                if raw_pdf is not None:
                    snapshot = provider.parse_pdf(raw_pdf)
                elif config.get(config_url_key):
                    snapshot = await asyncio.to_thread(
                        provider.fetch_pdf,
                        timeout_sec=effective_timeout,
                    )
                else:
                    snapshot = None
                if snapshot is None:
                    result['prolonged_suspension_markets'][market] = {
                        'status': 'not_configured',
                        'row_count': 0,
                    }
                    continue
                result['snapshots'].append(snapshot)
                ledger = infer_prolonged_suspension_markets([snapshot])
                result['prolonged_suspension_markets'].update(ledger)
                if snapshot.rows:
                    result['suspension_rows'].extend(snapshot.rows)
                    result['official_active_rows'].extend(snapshot.rows)
                if ledger[market]['status'] == 'incomplete':
                    result['warnings'].append(
                        f"HKEX suspension report contains unverified pages ({market}); "
                        "treating absence of a stock as inconclusive"
                    )
                elif not snapshot.rows:
                    result['warnings'].append(
                        f"HKEX suspension report parsed 0 rows ({market}); "
                        "treating source as unavailable"
                    )
            except Exception as exc:
                result['prolonged_suspension_markets'][market] = {
                    'status': 'failed',
                    'row_count': 0,
                }
                result['warnings'].append(f"HKEX suspension report fetch/parse failed ({market}): {exc}")

        if config.get('trading_status_announcement_scan_enabled', True):
            try:
                from data_sources.hkex_instrument_master import HKEX_TRADING_HALT_SOURCE

                raw_scan = await self._scan_hkex_trading_status_announcements(config)
                snapshots, scan_report = self._unwrap_hkex_trading_status_scan(raw_scan)
                result['trading_status_scan'] = scan_report
                if not scan_report.get('is_complete') or scan_report.get('status') not in {
                    'success',
                    'success_empty',
                }:
                    result['warnings'].append(
                        "HKEXnews trading-status announcement scan is incomplete; "
                        "keeping existing untradable trading_status"
                    )
                for snapshot in snapshots:
                    if snapshot is None:
                        continue
                    result['snapshots'].append(snapshot)
                    result['official_active_rows'].extend(snapshot.rows)
                    if getattr(snapshot, 'source', None) == HKEX_TRADING_HALT_SOURCE:
                        result['suspension_rows'].extend(
                            row
                            for row in snapshot.rows
                            if str(row.get('status') or '').lower() == 'suspended'
                        )
                    else:
                        result['untradable_rows'].extend(snapshot.rows)
            except Exception as exc:
                result['warnings'].append(
                    f"HKEXnews trading-status announcement scan failed: {exc}"
                )
                result['trading_status_scan'] = {
                    'status': 'failed',
                    'is_complete': False,
                    'errors': [str(exc)],
                    'stop_reason': 'request_failed',
                }
        else:
            result['trading_status_scan'] = {
                'status': 'disabled',
                'is_complete': False,
                'errors': [],
                'stop_reason': 'scan_disabled',
            }

        try:
            raw = self._read_hkex_master_file(config.get('akshare_spot_file'))
            if raw is not None:
                snapshot = HKEXSupplementalAdapter.parse_akshare_spot_csv(raw)
                result['snapshots'].append(snapshot)
                result['supplemental_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['warnings'].append(f"AkShare HKEX supplemental fixture parse failed: {exc}")

        try:
            raw = self._read_hkex_master_file(config.get('eastmoney_profile_file'))
            if raw is not None:
                snapshot = HKEXSupplementalAdapter.parse_eastmoney_profile_csv(raw)
                result['snapshots'].append(snapshot)
                result['supplemental_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['warnings'].append(f"Eastmoney HKEX supplemental fixture parse failed: {exc}")

        if config.get('fetch_supplemental_live'):
            try:
                if self.source_factory is None:
                    from data_sources.source_factory import get_data_source_factory
                    self.source_factory = await get_data_source_factory(self.db_ops)
                live_rows = await self.source_factory.get_instrument_list(
                    'HKEX',
                    force_refresh=True,
                    instrument_types=['stock'],
                )
                for row in live_rows or []:
                    item = dict(row)
                    item['lifecycle_authoritative'] = False
                    item['source'] = item.get('source') or 'hkex_supplemental_live'
                    result['supplemental_rows'].append(item)
            except Exception as exc:
                result['warnings'].append(f"HKEX supplemental live fetch failed: {exc}")

        return result

    def _merge_hkex_official_active_rows(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        from data_sources.hkex_instrument_master import (
            HKEX_LISTING_ACTIVE_SOURCES,
            overlay_hkex_lifecycle_fields,
        )

        preserve_from_primary = {
            'product_type',
            'research_scope',
            'is_research_equity',
            'currency',
            'category',
            'sub_category',
            'isin',
            'canonical_instrument_id',
            'is_canonical',
            'counter_currency',
        }
        merged: Dict[str, Dict[str, Any]] = {}
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            existing = merged.get(instrument_id, {})
            existing_source = existing.get('source')
            incoming_source = row.get('source')
            combined = overlay_hkex_lifecycle_fields(
                existing,
                row,
                as_of=get_shanghai_time().date(),
            )
            combined['listing_source_present'] = bool(
                existing.get('listing_source_present')
                or existing_source in HKEX_LISTING_ACTIVE_SOURCES
                or incoming_source in HKEX_LISTING_ACTIVE_SOURCES
            )
            for key in preserve_from_primary:
                if (
                    existing_source == 'hkex_securities_list'
                    and incoming_source == 'hkexnews_active_list'
                    and existing.get(key) not in (None, '')
                ):
                    combined[key] = existing[key]
            merged[instrument_id] = combined
        return list(merged.values())

    def _build_hkex_metadata_rows(
        self,
        *,
        rows: List[Dict[str, Any]],
        snapshots: List[Any],
        local_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        from data_sources.hkex_instrument_master import (
            build_dual_counter_map,
            hkex_row_expected_resume_date,
        )

        snapshot_by_source = {
            snapshot.source: snapshot
            for snapshot in snapshots or []
            if getattr(snapshot, 'source', None)
        }
        local_by_id = {
            row.get('instrument_id'): row
            for row in (local_rows or [])
            if row.get('instrument_id')
        }
        dual_map = build_dual_counter_map(rows)
        metadata_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            item = dict(row)
            item.update(dual_map.get(instrument_id) or {
                'canonical_instrument_id': instrument_id,
                'is_canonical': True,
                'counter_currency': row.get('currency'),
            })
            if hkex_row_expected_resume_date(item) is None:
                local_resume = hkex_row_expected_resume_date(local_by_id.get(instrument_id))
                if local_resume is not None:
                    item['expected_resume_date'] = local_resume.isoformat()
            snapshot = snapshot_by_source.get(row.get('source'))
            if snapshot is not None:
                item['raw_snapshot_hash'] = snapshot.raw_snapshot_hash
                item['parser_version'] = snapshot.parser_version
                item['source_url'] = snapshot.source_url
            metadata_rows.append(item)
        return metadata_rows

    def _filter_hkex_safe_write_rows(
        self,
        rows: List[Dict[str, Any]],
        *,
        config: Dict[str, Any],
        metadata_rows: List[Dict[str, Any]],
        local_rows: Optional[List[Dict[str, Any]]] = None,
        preserve_untradable: bool = False,
    ) -> List[Dict[str, Any]]:
        metadata_by_id = {row.get('instrument_id'): row for row in metadata_rows if row.get('instrument_id')}
        local_by_id = {
            row.get('instrument_id'): row
            for row in (local_rows or [])
            if row.get('instrument_id')
        }
        from data_sources.hkex_instrument_master import (
            HKEX_PRODUCT_CESSATION_SOURCE,
            is_hkex_sticky_untradable_local,
            prolonged_suspension_market_from_row,
        )
        allowed_product_types = set(config.get('allowed_product_types') or ['ordinary_equity', 'reit', 'etf'])
        valid_fields = {
            'instrument_id', 'symbol', 'name', 'exchange', 'type', 'currency',
            'listed_date', 'delisted_date', 'issue_date', 'industry', 'sector',
            'market', 'status', 'is_active', 'is_st', 'trading_status', 'source',
            'source_symbol', 'lot_size', 'tick_size',
        }
        safe_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            meta = metadata_by_id.get(instrument_id, {})
            product_type = meta.get('product_type') or row.get('product_type')
            if product_type not in allowed_product_types:
                continue
            if meta.get('is_canonical') is False:
                continue
            official_status = str(row.get('status') or 'active').lower()
            is_official_suspended = official_status == 'suspended'
            item = {
                'instrument_id': instrument_id,
                'symbol': row.get('symbol'),
                'name': row.get('name') or instrument_id,
                'exchange': 'HKEX',
                'type': 'stock',
                'currency': row.get('currency') or meta.get('counter_currency') or 'HKD',
                'status': 'suspended' if is_official_suspended else 'active',
                'is_active': True,
                'trading_status': (
                    0
                    if is_official_suspended or row.get('trading_status') in (0, '0', False)
                    else 1
                ),
            }
            local = local_by_id.get(instrument_id) or {}
            if preserve_untradable and local.get('trading_status') in (0, '0', False):
                item['trading_status'] = 0
            item = {
                **item,
                'source': row.get('source') or 'hkex_securities_list',
                'source_symbol': row.get('source_symbol') or row.get('symbol'),
            }
            if is_hkex_sticky_untradable_local(
                local,
                official=row,
                as_of=get_shanghai_time().date(),
            ):
                item['trading_status'] = 0
                item['source'] = HKEX_PRODUCT_CESSATION_SOURCE
            market = prolonged_suspension_market_from_row(row)
            if market:
                item['market'] = market
            if row.get('listed_date'):
                item['listed_date'] = row.get('listed_date')
            if row.get('lot_size') is not None:
                item['lot_size'] = row.get('lot_size')
            if row.get('tick_size') is not None:
                item['tick_size'] = row.get('tick_size')
            safe_rows.append({key: value for key, value in item.items() if key in valid_fields})
        return safe_rows

    async def sync_hkex_instrument_master(
        self,
        *,
        mode: Optional[str] = None,
        timeout_sec: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Refresh/audit HKEX stock master data using HKEX-specific source authority."""
        from data_sources.hkex_instrument_master import (
            HKEXLifecyclePolicy,
            HKEXSourceEvidencePolicy,
            build_quote_availability_diagnostics,
            hkex_official_row_is_untradable,
            hkex_source_usage_key,
            prolonged_suspension_market_from_row,
            should_write_hkex_reactivation,
        )

        config = self._get_hkex_instrument_master_sync_config()
        started_at = get_shanghai_time()
        selected_mode = (mode or config.get('mode') or 'audit_only').strip().lower()
        if selected_mode not in {'audit_only', 'safe_write', 'lifecycle_write'}:
            selected_mode = 'audit_only'

        result: Dict[str, Any] = {
            'status': 'success',
            'started_at': started_at.isoformat(),
            'finished_at': None,
            'elapsed_sec': 0.0,
            'mode': selected_mode,
            'source_priority': [
                'hkex_securities_list',
                'hkexnews_active_list',
                'hkexnews_delisted_list',
                'akshare_eastmoney_diagnostics_only',
                'yfinance_local_quote_diagnostics_only',
            ],
            'exchanges': {},
            'summary': {
                'exchanges': ['HKEX'],
                'added_instruments': 0,
                'deactivated_instruments': 0,
                'suspended_instruments': 0,
                'reactivated_instruments': 0,
                'active_count': 0,
                'review_required': 0,
            },
            'warnings': [],
            'errors': [],
        }

        if not config.get('enabled', False):
            result.update({
                'status': 'skipped',
                'reason': 'hkex_instrument_master_sync_disabled',
                'finished_at': get_shanghai_time().isoformat(),
            })
            result['elapsed_sec'] = round((get_shanghai_time() - started_at).total_seconds(), 3)
            return result

        before = await self._get_instrument_master_snapshot('HKEX')
        local_rows = await self._get_hkex_local_master_rows()
        quote_rows = await self._get_hkex_quote_availability_rows(
            stale_days=int(config.get('quote_stale_days', 14))
        )
        source_bundle = await self._fetch_hkex_instrument_master_sources(
            config,
            timeout_sec=timeout_sec if timeout_sec is not None else config.get('timeout_sec'),
        )
        official_active_rows = self._merge_hkex_official_active_rows(
            source_bundle.get('official_active_rows') or []
        )
        official_delisted_rows = source_bundle.get('official_delisted_rows') or []
        metadata_rows = self._build_hkex_metadata_rows(
            rows=official_active_rows,
            snapshots=source_bundle.get('snapshots') or [],
            local_rows=local_rows,
        )
        decisions = HKEXLifecyclePolicy.build_decisions(
            local_rows=local_rows,
            official_active_rows=official_active_rows,
            official_delisted_rows=official_delisted_rows,
            supplemental_rows=source_bundle.get('supplemental_rows') or [],
        )
        source_evidence_policy = HKEXSourceEvidencePolicy.assess(
            snapshots=source_bundle.get('snapshots') or [],
            errors=source_bundle.get('errors') or [],
            official_active_rows=official_active_rows,
            official_delisted_rows=official_delisted_rows,
            trading_status_scan=source_bundle.get('trading_status_scan'),
            prolonged_suspension_markets=source_bundle.get('prolonged_suspension_markets'),
        )
        quote_diagnostics = build_quote_availability_diagnostics(
            local_rows=quote_rows,
            yfinance_rows=[],
        )
        preserve_untradable = not source_evidence_policy.get(
            'untradable_restore_allowed',
            False,
        )
        safe_write_preview_rows = self._filter_hkex_safe_write_rows(
            decisions.get('insert_candidates', []) + decisions.get('metadata_update_candidates', []),
            config=config,
            metadata_rows=metadata_rows,
            local_rows=local_rows,
            preserve_untradable=preserve_untradable,
        )
        allowed_lifecycle_ids = {
            row.get('instrument_id')
            for row in self._filter_hkex_safe_write_rows(
                official_active_rows,
                config=config,
                metadata_rows=metadata_rows,
            )
            if row.get('instrument_id')
        }
        allowed_reactivation_count = sum(
            1
            for item in decisions.get('reactivation_candidates', [])
            if should_write_hkex_reactivation(
                item,
                source_evidence_policy,
                allowed_lifecycle_ids,
            )
        )
        allowed_suspension_count = sum(
            1
            for item in decisions.get('suspension_candidates', [])
            if item.get('instrument_id') in allowed_lifecycle_ids
        )

        result['warnings'].extend(source_bundle.get('warnings') or [])
        result['errors'].extend(source_bundle.get('errors') or [])
        if not official_active_rows:
            result['warnings'].append(
                'HKEX official active source returned no rows; '
                'active/safe-write/reactivation disabled'
            )
        if source_evidence_policy.get('active_fallback_used'):
            result['warnings'].append(
                'HKEX primary securities-list source unavailable; using HKEXnews active fallback for audit only'
            )
        if result['errors']:
            result['status'] = 'error'
        elif result['warnings']:
            result['status'] = 'warning'

        metadata_saved = 0
        review_saved = 0
        written_rows = 0
        excluded_count = 0
        delisted_count = 0
        suspended_count = 0
        reactivated_count = 0
        if (
            selected_mode in {'safe_write', 'lifecycle_write'}
            and source_evidence_policy.get('safe_write_allowed')
            and official_active_rows
        ):
            safe_rows = safe_write_preview_rows
            if safe_rows:
                saved = await self.db_ops.save_instruments_batch(safe_rows)
                written_rows = len(safe_rows) if saved else 0
            if hasattr(self.db_ops, 'save_instrument_master_metadata_batch'):
                metadata_saved = await self.db_ops.save_instrument_master_metadata_batch(metadata_rows)
            if hasattr(self.db_ops, 'mark_instruments_excluded'):
                from data_sources.hkex_instrument_master import (
                    hkex_local_ids_outside_research_scope,
                )

                excluded_ids = [
                    row.get('instrument_id')
                    for row in metadata_rows
                    if row.get('instrument_id')
                    and row.get('research_scope') == 'exclude'
                ]
                excluded_ids.extend(hkex_local_ids_outside_research_scope(local_rows))
                excluded_count = await self.db_ops.mark_instruments_excluded(
                    excluded_ids,
                    source='hkex_product_scope_exclusion',
                )

        if (
            config.get('write_review_discrepancies', True)
            and selected_mode in {'safe_write', 'lifecycle_write'}
            and hasattr(self.db_ops, 'save_instrument_master_discrepancies')
        ):
            review_saved = await self.db_ops.save_instrument_master_discrepancies(
                decisions.get('review_required', []),
                exchange='HKEX',
                run_id=started_at.strftime('hkex_master_%Y%m%d_%H%M%S'),
            )

        if selected_mode == 'lifecycle_write':
            if source_evidence_policy.get('delisting_write_allowed'):
                for item in decisions.get('delisting_candidates', []):
                    official = item.get('official') or {}
                    updated = await self.db_ops.mark_instrument_delisted(
                        item.get('instrument_id'),
                        delisted_date=official.get('delisted_date'),
                        source=official.get('source') or 'hkexnews_delisted_list',
                    )
                    if updated:
                        delisted_count += 1
            if official_active_rows:
                for item in decisions.get('reactivation_candidates', []):
                    if not should_write_hkex_reactivation(
                        item,
                        source_evidence_policy,
                        allowed_lifecycle_ids,
                    ):
                        continue
                    if not hasattr(self.db_ops, 'mark_instrument_active'):
                        continue
                    official = item.get('official') or {}
                    updated = await self.db_ops.mark_instrument_active(
                        item.get('instrument_id'),
                        source=official.get('source') or 'hkex_securities_list',
                        listed_date=official.get('listed_date'),
                    )
                    if updated:
                        reactivated_count += 1
                for item in decisions.get('suspension_candidates', []):
                    if not source_evidence_policy.get('suspension_write_allowed'):
                        continue
                    if item.get('instrument_id') not in allowed_lifecycle_ids:
                        continue
                    official = item.get('official') or {}
                    if not hasattr(self.db_ops, 'mark_instrument_suspended'):
                        continue
                    suspend_kwargs = {
                        'source': official.get('source') or 'hkex_official_suspension',
                    }
                    market = prolonged_suspension_market_from_row(official)
                    if market:
                        suspend_kwargs['market'] = market
                    updated = await self.db_ops.mark_instrument_suspended(
                        item.get('instrument_id'),
                        **suspend_kwargs,
                    )
                    if updated:
                        suspended_count += 1
                if (
                    hasattr(self.db_ops, 'mark_instrument_untradable')
                    and source_evidence_policy.get('trading_status_scan_complete', True)
                ):
                    for row in official_active_rows:
                        instrument_id = row.get('instrument_id')
                        if instrument_id not in allowed_lifecycle_ids:
                            continue
                        if str(row.get('status') or '').lower() != 'active':
                            continue
                        if not hkex_official_row_is_untradable(row):
                            continue
                        await self.db_ops.mark_instrument_untradable(
                            instrument_id,
                            source=row.get('source') or 'hkexnews_trading_arrangement',
                        )

        after = await self._get_instrument_master_snapshot('HKEX')
        source_usage: Dict[str, int] = {}
        for snapshot in source_bundle.get('snapshots') or []:
            usage_key = hkex_source_usage_key(snapshot)
            if usage_key:
                source_usage[usage_key] = snapshot.diagnostics.get('row_count', 0)
        exchange_result = {
            'status': result['status'],
            'mode': selected_mode,
            'before': {
                'total_count': before['total_count'],
                'active_count': before['active_count'],
                'inactive_count': before['inactive_count'],
                'status_counts': before['status_counts'],
                'source_counts': before['source_counts'],
            },
            'after': {
                'total_count': after['total_count'],
                'active_count': after['active_count'],
                'inactive_count': after['inactive_count'],
                'status_counts': after['status_counts'],
                'source_counts': after['source_counts'],
            },
            'source_usage': source_usage,
            'source_evidence_policy': source_evidence_policy,
            'official_active_count': len(official_active_rows),
            'official_delisted_count': len(official_delisted_rows),
            'trading_status_scan': source_bundle.get('trading_status_scan') or {},
            'official_suspension_count': len(source_bundle.get('suspension_rows') or []),
            'supplemental_count': len(source_bundle.get('supplemental_rows') or []),
            'decision_counts': decisions.get('counts', {}),
            'safe_write_preview_count': len(safe_write_preview_rows),
            'allowed_reactivation_count': allowed_reactivation_count,
            'allowed_suspension_count': allowed_suspension_count,
            'quote_availability': quote_diagnostics,
            'written_rows': written_rows,
            'metadata_saved': metadata_saved,
            'excluded_count': excluded_count,
            'review_discrepancies_saved': review_saved,
            'delisted_count': delisted_count,
            'suspended_count': suspended_count,
            'reactivated_count': reactivated_count,
            'review_required_samples': decisions.get('review_required', [])[:20],
            'warnings': result['warnings'],
            'errors': result['errors'],
        }
        result['exchanges']['HKEX'] = exchange_result
        result['summary'].update({
            'added_instruments': max(0, after['total_count'] - before['total_count']),
            'deactivated_instruments': delisted_count,
            'suspended_instruments': suspended_count,
            'reactivated_instruments': reactivated_count,
            'active_count': after['active_count'],
            'review_required': decisions.get('counts', {}).get('review_required', 0),
        })
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    async def sync_instrument_master(
        self,
        exchanges: Optional[List[str]] = None,
        *,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[int] = None,
        enrich_from_backup_sources: bool = True,
        audit_only: bool = False,
    ) -> Dict[str, Any]:
        """Refresh A-share stock master data and return structured diagnostics."""
        config = self._get_instrument_master_sync_config()
        sync_exchanges = exchanges or config.get('exchanges') or ['SSE', 'SZSE', 'BSE']
        sync_exchanges = [ex for ex in sync_exchanges if ex in ('SSE', 'SZSE', 'BSE')]
        include_pytdx = (
            config.get('pytdx_validation_enabled', True)
            if include_pytdx_validation is None
            else include_pytdx_validation
        )
        effective_timeout = timeout_sec if timeout_sec is not None else config.get('timeout_sec')
        freshness_hours = (
            freshness_threshold_hours
            if freshness_threshold_hours is not None
            else config.get('freshness_threshold_hours')
        )

        started_at = get_shanghai_time()
        result: Dict[str, Any] = {
            'status': 'success',
            'started_at': started_at.isoformat(),
            'finished_at': None,
            'elapsed_sec': 0.0,
            'source_priority': ['exchange_official', 'baostock', 'akshare', 'pytdx_validation_only'],
            'exchanges': {},
            'summary': {
                'exchanges': sync_exchanges,
                'added_instruments': 0,
                'deactivated_instruments': 0,
                'bse_delisting_confirmed': 0,
                'metadata_rows_saved': 0,
                'discrepancy_rows_saved': 0,
                'active_count': 0,
                'source_authority': {},
            },
            'warnings': [],
            'errors': [],
        }

        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory
            self.source_factory = await get_data_source_factory(self.db_ops)

        for exchange in sync_exchanges:
            exchange_result: Dict[str, Any] = {
                'status': 'success',
                'before': {},
                'after': {},
                'fetched_count': 0,
                'source_usage': {},
                'source_authority': None,
                'source_diagnostics': {},
                'metadata_rows_saved': 0,
                'discrepancy_rows_saved': 0,
                'added_count': 0,
                'deactivated_count': 0,
                'added_samples': [],
                'deactivated_samples': [],
                'freshness': {},
                'pytdx_validation': None,
                'warnings': [],
                'errors': [],
            }
            try:
                before = await self._get_instrument_master_snapshot(exchange)
                fetch_options = {"persist": False} if audit_only else {}
                fetch_coro = self.source_factory.get_instrument_list(
                    exchange,
                    force_refresh=True,
                    instrument_types=['stock'],
                    enrich_from_backup_sources=enrich_from_backup_sources,
                    **fetch_options,
                )
                if effective_timeout:
                    instruments = await asyncio.wait_for(fetch_coro, timeout=effective_timeout)
                else:
                    instruments = await fetch_coro

                source_diagnostics = {}
                if hasattr(self.source_factory, 'get_last_instrument_list_diagnostics'):
                    source_diagnostics = self.source_factory.get_last_instrument_list_diagnostics(
                        exchange,
                        ['stock'],
                    )
                source_authority = (
                    source_diagnostics.get('selected_source_authority')
                    if isinstance(source_diagnostics, dict) else None
                ) or self._infer_stock_source_authority(instruments)

                from instrument_master_delisting import AShareDelistingReconciler
                delisting_reconciliation = await AShareDelistingReconciler(
                    self.db_ops, self.source_factory, self._load_a_share_terminal_announcements,
                ).reconcile(exchange, before, instruments or [], source_diagnostics,
                            audit_only=audit_only, freshness_hours=freshness_hours or 48,
                            enabled=exchange != 'BSE' or bool(config.get('bse_delisting_check_enabled', True)))
                bse_delisting = None
                official_absent_delisting = None  # compatibility report field; name-only writes retired
                after = await self._get_instrument_master_snapshot(exchange)

                if exchange == 'BSE':
                    current_ids = {row.get('instrument_id') for row in instruments or []}
                    missing = before['active_ids'] - current_ids
                    remaining = sorted(missing & after['active_ids'])
                    newly_inactive = before['active_ids'] - after['active_ids']
                    bse_delisting = {
                        **delisting_reconciliation,
                        'enabled': bool(config.get('bse_delisting_check_enabled', True)),
                        'candidate_count': len(missing),
                        'confirmed_count': delisting_reconciliation['deactivated_count'],
                        'risk_only_count': delisting_reconciliation.get('risk_only_count', 0),
                        'updated_samples': [row for row in delisting_reconciliation['samples']
                                            if row['instrument_id'] in newly_inactive],
                        'unconfirmed_count': len(remaining), 'unconfirmed_samples': remaining[:20],
                    }

                added_ids = sorted(after['all_ids'] - before['all_ids'])
                deactivated_ids = sorted(before['active_ids'] - after['active_ids'])
                source_usage = self._summarize_instrument_source_usage(instruments)
                metadata_rows_saved = 0
                discrepancy_rows_saved = 0
                metadata_saver = getattr(self.db_ops, 'save_instrument_master_metadata_batch', None)
                if instruments and callable(metadata_saver) and not audit_only:
                    maybe_saved = metadata_saver(
                        self._build_a_share_stock_metadata_rows(
                            instruments,
                            source_diagnostics=source_diagnostics,
                        )
                    )
                    if inspect.isawaitable(maybe_saved):
                        metadata_rows_saved = await maybe_saved
                    else:
                        try:
                            metadata_rows_saved = int(maybe_saved or 0)
                        except (TypeError, ValueError):
                            metadata_rows_saved = 0

                discrepancy_rows = self._build_a_share_stock_discrepancy_rows(
                    exchange=exchange,
                    before=before,
                    instruments=instruments or [],
                    source_diagnostics=source_diagnostics,
                )
                discrepancy_saver = getattr(self.db_ops, 'save_instrument_master_discrepancies', None)
                if discrepancy_rows and callable(discrepancy_saver):
                    maybe_saved = discrepancy_saver(
                        discrepancy_rows,
                        exchange=exchange,
                        run_id=f"a_share_stock_master:{started_at.isoformat()}",
                    )
                    if inspect.isawaitable(maybe_saved):
                        discrepancy_rows_saved = await maybe_saved
                    else:
                        try:
                            discrepancy_rows_saved = int(maybe_saved or 0)
                        except (TypeError, ValueError):
                            discrepancy_rows_saved = 0

                exchange_result.update({
                    'before': {
                        'total_count': before['total_count'],
                        'active_count': before['active_count'],
                        'inactive_count': before['inactive_count'],
                        'status_counts': before['status_counts'],
                    },
                    'after': {
                        'total_count': after['total_count'],
                        'active_count': after['active_count'],
                        'inactive_count': after['inactive_count'],
                        'status_counts': after['status_counts'],
                        'source_counts': after['source_counts'],
                    },
                    'fetched_count': len(instruments or []),
                    'source_usage': source_usage,
                    'source_authority': source_authority,
                    'source_diagnostics': source_diagnostics,
                    'metadata_rows_saved': metadata_rows_saved,
                    'discrepancy_rows_saved': discrepancy_rows_saved,
                    'added_count': len(added_ids),
                    'deactivated_count': len(deactivated_ids),
                    'added_samples': added_ids[:20],
                    'deactivated_samples': deactivated_ids[:20],
                    'freshness': after['freshness'],
                    'bse_delisting': bse_delisting,
                    'official_absent_delisting': official_absent_delisting,
                    'delisting_reconciliation': delisting_reconciliation,
                    'audit_only': audit_only,
                })

                if delisting_reconciliation:
                    exchange_result['warnings'].extend(delisting_reconciliation['warnings'])
                    exchange_result['errors'].extend(delisting_reconciliation['errors'])
                    if delisting_reconciliation['status'] != 'success':
                        exchange_result['status'] = delisting_reconciliation['status']
                if not instruments:
                    exchange_result['status'] = 'warning'
                    exchange_result['warnings'].append('empty instrument list from primary route')
                if source_authority in {'baostock_fallback', 'akshare_fallback', 'degraded'}:
                    exchange_result['warnings'].append(
                        f"official exchange source did not provide authoritative rows; source_authority={source_authority}"
                    )
                    exchange_result['status'] = 'warning'

                if include_pytdx:
                    pytdx_result = await self._validate_instrument_master_with_pytdx(
                        exchange,
                        after['active_ids'],
                    )
                    exchange_result['pytdx_validation'] = pytdx_result
                    if pytdx_result.get('status') in ('warning', 'error'):
                        exchange_result['warnings'].extend(pytdx_result.get('warnings', []))
                        exchange_result['errors'].extend(pytdx_result.get('errors', []))
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = pytdx_result['status']

                if freshness_hours and after['freshness'].get('latest_updated_at'):
                    try:
                        latest = datetime.fromisoformat(str(after['freshness']['latest_updated_at']).replace('Z', '+00:00'))
                        if latest.tzinfo is not None:
                            latest = latest.replace(tzinfo=None)
                        age_hours = (datetime.now() - latest).total_seconds() / 3600
                        exchange_result['freshness']['age_hours'] = round(age_hours, 2)
                        if age_hours > float(freshness_hours):
                            exchange_result['warnings'].append(
                                f"master data freshness exceeds {freshness_hours}h"
                            )
                            if exchange_result['status'] == 'success':
                                exchange_result['status'] = 'warning'
                    except Exception:
                        exchange_result['warnings'].append('unable to parse master data freshness timestamp')
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = 'warning'

                result['summary']['added_instruments'] += exchange_result['added_count']
                result['summary']['deactivated_instruments'] += exchange_result['deactivated_count']
                if bse_delisting:
                    result['summary']['bse_delisting_confirmed'] += int(
                        bse_delisting.get('confirmed_count', 0) or 0
                    )
                    if bse_delisting.get('warnings'):
                        exchange_result['warnings'].extend(bse_delisting['warnings'])
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = 'warning'
                    if bse_delisting.get('errors'):
                        exchange_result['errors'].extend(bse_delisting['errors'])
                        exchange_result['status'] = 'error'
                result['summary']['active_count'] += exchange_result['after'].get('active_count', 0)
                result['summary']['metadata_rows_saved'] += metadata_rows_saved
                result['summary']['discrepancy_rows_saved'] += discrepancy_rows_saved
                if source_authority:
                    authority_counts = result['summary'].setdefault('source_authority', {})
                    authority_counts[source_authority] = authority_counts.get(source_authority, 0) + 1

            except asyncio.TimeoutError:
                exchange_result['status'] = 'error'
                exchange_result['errors'].append(f'instrument master sync timed out after {effective_timeout}s')
            except Exception as exc:
                exchange_result['status'] = 'error'
                exchange_result['errors'].append(str(exc))

            if exchange_result['warnings']:
                result['warnings'].extend([f"{exchange}: {w}" for w in exchange_result['warnings']])
            if exchange_result['errors']:
                result['errors'].extend([f"{exchange}: {e}" for e in exchange_result['errors']])
            result['exchanges'][exchange] = exchange_result

        if result['errors']:
            result['status'] = 'error'
        elif result['warnings']:
            result['status'] = 'warning'

        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    @staticmethod
    def _date_text(value: Any) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        text = str(value).strip()
        return text[:10] if text else None

    @staticmethod
    def _date_from_any(value: Any) -> Optional[date]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        try:
            return datetime.fromisoformat(str(value)[:10]).date()
        except Exception:
            return None

    @staticmethod
    def _bounded_samples(items: List[Dict[str, Any]], limit: int = 10) -> List[Dict[str, Any]]:
        samples: List[Dict[str, Any]] = []
        for item in items[: max(0, int(limit or 0))]:
            samples.append({
                'instrument_id': item.get('instrument_id'),
                'symbol': item.get('symbol'),
                'name': item.get('name'),
                'exchange': item.get('exchange'),
                'listed_date': DataManager._date_text(item.get('listed_date')),
                'delisted_date': DataManager._date_text(item.get('delisted_date')),
                'quote_rows': int(item.get('quote_rows') or 0),
                'first_quote_date': DataManager._date_text(item.get('first_quote_date')),
                'last_quote_date': DataManager._date_text(item.get('last_quote_date')),
                'coverage_status': item.get('coverage_status'),
            })
        return samples

    async def get_delisted_a_share_quote_backfill_coverage(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        include_already_covered: bool = False,
        limit: Optional[int] = None,
        sample_limit: int = 10,
    ) -> Dict[str, Any]:
        """Return local coverage evidence for delisted A-share quote backfill."""
        candidates = await self.db_ops.get_delisted_a_share_quote_backfill_candidates(
            exchanges=exchanges,
            delisted_year_start=delisted_year_start,
            delisted_year_end=delisted_year_end,
            instrument_ids=instrument_ids,
            include_already_covered=include_already_covered,
            limit=limit,
        )
        by_year = await self.db_ops.get_delisted_a_share_quote_coverage_by_year(
            exchanges=exchanges,
            delisted_year_start=delisted_year_start,
            delisted_year_end=delisted_year_end,
        )
        status_counts = Counter(str(item.get('coverage_status') or 'unknown') for item in candidates)
        return {
            'status': 'success',
            'target_count': len(candidates),
            'coverage_status_counts': dict(status_counts),
            'coverage_by_year': by_year,
            'samples': self._bounded_samples(candidates, sample_limit),
        }

    async def run_delisted_a_share_quote_backfill(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None,
        delisted_start_date: Optional[Union[str, date, datetime]] = None,
        delisted_end_date: Optional[Union[str, date, datetime]] = None,
        instrument_ids: Optional[List[str]] = None,
        include_already_covered: bool = False,
        limit: Optional[int] = None,
        dry_run: bool = True,
        per_instrument_timeout_sec: Optional[int] = None,
        fail_fast: bool = False,
        sample_limit: int = 10,
        progress_log_every: int = 25,
    ) -> Dict[str, Any]:
        """Backfill historical quotes for locally known delisted A-share stocks."""
        started_at = get_shanghai_time()
        candidates = await self.db_ops.get_delisted_a_share_quote_backfill_candidates(
            exchanges=exchanges,
            delisted_year_start=delisted_year_start,
            delisted_year_end=delisted_year_end,
            delisted_start_date=delisted_start_date,
            delisted_end_date=delisted_end_date,
            instrument_ids=instrument_ids,
            include_already_covered=include_already_covered,
            limit=limit,
        )
        coverage_before = await self.db_ops.get_delisted_a_share_quote_coverage_by_year(
            exchanges=exchanges,
            delisted_year_start=delisted_year_start,
            delisted_year_end=delisted_year_end,
        )
        result: Dict[str, Any] = {
            'operation': 'delisted_a_share_quote_backfill',
            'dry_run': bool(dry_run),
            'started_at': started_at.isoformat(),
            'filters': {
                'exchanges': exchanges or ['SSE', 'SZSE', 'BSE'],
                'delisted_year_start': delisted_year_start,
                'delisted_year_end': delisted_year_end,
                'delisted_start_date': self._date_text(delisted_start_date),
                'delisted_end_date': self._date_text(delisted_end_date),
                'instrument_ids': instrument_ids or [],
                'include_already_covered': include_already_covered,
                'limit': limit,
            },
            'target_count': len(candidates),
            'processed_count': 0,
            'already_covered_count': 0,
            'saved_rows': 0,
            'source_empty_count': 0,
            'failure_count': 0,
            'timeout_count': 0,
            'skipped_lifecycle_count': 0,
            'coverage_before': coverage_before,
            'samples': {
                'targets': self._bounded_samples(candidates, sample_limit),
                'source_empty': [],
                'failures': [],
                'skipped_lifecycle': [],
                'saved': [],
            },
            'errors': [],
        }

        if dry_run:
            result['status'] = 'dry_run'
            result['finished_at'] = get_shanghai_time().isoformat()
            return result

        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory

            self.source_factory = await get_data_source_factory(self.db_ops)

        sample_limit = max(0, int(sample_limit or 0))
        for idx, instrument in enumerate(candidates, start=1):
            instrument_id = instrument.get('instrument_id')
            listed = self._date_from_any(instrument.get('listed_date'))
            delisted = self._date_from_any(instrument.get('delisted_date'))
            if not listed or not delisted or listed > delisted:
                result['skipped_lifecycle_count'] += 1
                if len(result['samples']['skipped_lifecycle']) < sample_limit:
                    result['samples']['skipped_lifecycle'].append(self._bounded_samples([instrument], 1)[0])
                continue

            if instrument.get('coverage_status') == 'covered' and not include_already_covered:
                result['already_covered_count'] += 1
                continue

            async def _fetch() -> list:
                return await self.source_factory.get_daily_data(
                    instrument.get('exchange'),
                    instrument_id,
                    instrument.get('symbol'),
                    datetime.combine(listed, datetime.min.time()),
                    datetime.combine(delisted, datetime.max.time()),
                    instrument_type='stock',
                    source_symbol=instrument.get('source_symbol') or '',
                )

            try:
                if per_instrument_timeout_sec:
                    rows = await asyncio.wait_for(_fetch(), timeout=per_instrument_timeout_sec)
                else:
                    rows = await _fetch()
                result['processed_count'] += 1
                if rows:
                    _save_ok, _filter_res = await self._gate_and_save_daily_quotes(
                        rows,
                        exchange=instrument.get('exchange') or '',
                        start_date=listed,
                        end_date=delisted,
                        instrument_type='stock',
                    )
                    admitted_rows = _filter_res.admitted
                    result['saved_rows'] += len(admitted_rows)
                    if admitted_rows and len(result['samples']['saved']) < sample_limit:
                        result['samples']['saved'].append({
                            'instrument_id': instrument_id,
                            'symbol': instrument.get('symbol'),
                            'name': instrument.get('name'),
                            'exchange': instrument.get('exchange'),
                            'rows': len(admitted_rows),
                            'start_date': listed.isoformat(),
                            'end_date': delisted.isoformat(),
                        })
                else:
                    result['source_empty_count'] += 1
                    if len(result['samples']['source_empty']) < sample_limit:
                        result['samples']['source_empty'].append(self._bounded_samples([instrument], 1)[0])
            except asyncio.TimeoutError:
                result['processed_count'] += 1
                result['timeout_count'] += 1
                result['failure_count'] += 1
                message = f"{instrument_id}: timeout after {per_instrument_timeout_sec}s"
                result['errors'].append(message)
                if len(result['samples']['failures']) < sample_limit:
                    failure = self._bounded_samples([instrument], 1)[0]
                    failure['error'] = message
                    result['samples']['failures'].append(failure)
                if fail_fast:
                    break
            except Exception as exc:
                result['processed_count'] += 1
                result['failure_count'] += 1
                message = f"{instrument_id}: {exc}"
                result['errors'].append(message)
                if len(result['samples']['failures']) < sample_limit:
                    failure = self._bounded_samples([instrument], 1)[0]
                    failure['error'] = str(exc)
                    result['samples']['failures'].append(failure)
                if fail_fast:
                    break

            if progress_log_every and idx % int(progress_log_every) == 0:
                dm_logger.info(
                    "[DataManager] Delisted A-share quote backfill progress: %s/%s saved_rows=%s empty=%s failures=%s",
                    idx,
                    len(candidates),
                    result['saved_rows'],
                    result['source_empty_count'],
                    result['failure_count'],
                )

        result['coverage_after'] = await self.db_ops.get_delisted_a_share_quote_coverage_by_year(
            exchanges=exchanges,
            delisted_year_start=delisted_year_start,
            delisted_year_end=delisted_year_end,
        )
        result['status'] = 'success' if result['failure_count'] == 0 else 'warning'
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    def _build_index_metadata_rows(
        self,
        rows: List[Dict[str, Any]],
        *,
        raw_snapshot_hash: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        metadata_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            metadata_rows.append({
                'instrument_id': instrument_id,
                'exchange': row.get('exchange') or 'SZSE',
                'product_type': 'index',
                'research_scope': 'include',
                'canonical_instrument_id': instrument_id,
                'is_canonical': True,
                'counter_currency': row.get('currency') or 'CNY',
                'official_lifecycle_source': row.get('official_lifecycle_source'),
                'source_url': row.get('source_url'),
                'raw_snapshot_hash': raw_snapshot_hash or row.get('raw_snapshot_hash'),
                'parser_version': row.get('parser_version'),
                'metadata': row.get('metadata') or {},
            })
        return metadata_rows

    async def sync_index_master(
        self,
        exchanges: Optional[List[str]] = None,
        *,
        target_date: Optional[date] = None,
        timeout_sec: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Govern A-share index master data and lifecycle states before quote updates."""
        config = self._get_index_master_governance_config()
        started_at = get_shanghai_time()
        configured_exchanges = [str(ex).upper() for ex in (config.get('exchanges') or ['SSE', 'SZSE'])]
        sync_exchanges = [
            str(ex).upper()
            for ex in (exchanges or configured_exchanges)
            if str(ex).upper() in set(configured_exchanges)
        ]
        sample_limit = max(0, int(config.get('sample_limit', 10) or 0))
        effective_timeout = timeout_sec if timeout_sec is not None else config.get('timeout_sec')

        result: Dict[str, Any] = {
            'status': 'success',
            'action': 'index_master_governance',
            'started_at': started_at.isoformat(),
            'finished_at': None,
            'elapsed_sec': 0.0,
            'source_priority': list(config.get('official_sources') or ['cnindex', 'csindex']),
            'exchanges': {},
            'summary': {
                'exchanges': sync_exchanges,
                'master_rows_saved': 0,
                'evidence_rows_saved': 0,
                'direct_terminated_count': 0,
                'inferred_terminated_count': 0,
                'stale_no_quote_count': 0,
                'stale_no_quote_written_count': 0,
                'terminal_boundary_inferred_count': 0,
                'terminal_boundary_missing_count': 0,
                'metadata_only_legacy_deactivated_count': 0,
                'invalid_quote_code_deactivated_count': 0,
                'reactivated_count': 0,
                'lifecycle_skip_count': 0,
                'active_count': 0,
                'ambiguous_master_duplicate_groups_skipped': 0,
                'handled_ambiguous_master_duplicate_groups': 0,
                'collapsed_duplicate_master_rows': 0,
                'csindex_active_admitted_count': 0,
                'csindex_reference_only_count': 0,
                'stock_collision_index_rows_skipped': 0,
                'source_usage': {},
                'samples': [],
                'handled_samples': [],
            },
            'warnings': [],
            'errors': [],
        }

        if not config.get('enabled', False):
            result.update({
                'status': 'skipped',
                'reason': 'disabled_by_config',
                'finished_at': get_shanghai_time().isoformat(),
            })
            return result
        if not sync_exchanges:
            result.update({
                'status': 'skipped',
                'reason': 'no_supported_exchange_in_update_scope',
                'finished_at': get_shanghai_time().isoformat(),
            })
            return result

        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory
            self.source_factory = await get_data_source_factory(self.db_ops)

        def _source(base_name: str):
            if hasattr(self.source_factory, 'get_source_instance'):
                return self.source_factory.get_source_instance(base_name, region='a_stock')
            return self.source_factory._get_source_instance(base_name, region='a_stock')

        cnindex_source = _source('cnindex')
        csindex_source = _source('csindex')
        if cnindex_source is None:
            result['warnings'].append('cnindex source unavailable for index governance')
        if 'SSE' in sync_exchanges and csindex_source is None:
            result['warnings'].append('csindex source unavailable for SSE/CSI index governance')

        snapshots_before: Dict[str, Dict[str, Any]] = {
            exchange: await self._get_index_master_snapshot(exchange)
            for exchange in sync_exchanges
        }

        official_rows: List[Dict[str, Any]] = []
        cnindex_snapshot = None
        if cnindex_source is not None and any(ex in sync_exchanges for ex in ('SZSE', 'SSE')):
            try:
                fetch_coro = cnindex_source.get_index_master_snapshot()
                cnindex_snapshot = (
                    await asyncio.wait_for(fetch_coro, timeout=effective_timeout)
                    if effective_timeout else await fetch_coro
                )
                official_rows.extend([
                    row for row in (cnindex_snapshot.rows or [])
                    if row.get('exchange') in sync_exchanges
                ])
                result['summary']['source_usage']['cnindex'] = len(official_rows)
            except asyncio.TimeoutError:
                result['warnings'].append(f'cnindex index master fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'cnindex index master fetch failed: {exc}')

        csindex_snapshot = None
        if csindex_source is not None and 'SSE' in sync_exchanges:
            try:
                fetch_coro = csindex_source.get_index_master_snapshot()
                csindex_snapshot = (
                    await asyncio.wait_for(fetch_coro, timeout=effective_timeout)
                    if effective_timeout else await fetch_coro
                )
                csindex_rows = [
                    row for row in (csindex_snapshot.rows or [])
                    if row.get('exchange') in sync_exchanges
                ]
                result['summary']['source_usage']['csindex'] = len(csindex_rows)
                csindex_local_quote_ids = await self._get_existing_quote_instrument_ids([
                    str(row.get('instrument_id') or '')
                    for row in csindex_rows
                ])
                for row in csindex_rows:
                    admitted, evidence = self._csindex_has_active_admission(
                        row,
                        snapshots_before=snapshots_before,
                        config=config,
                        local_quote_ids=csindex_local_quote_ids,
                    )
                    if not admitted:
                        result['summary']['csindex_reference_only_count'] += 1
                        if len(result['summary']['handled_samples']) < sample_limit:
                            result['summary']['handled_samples'].append({
                                'instrument_id': row.get('instrument_id'),
                                'state': 'csindex_reference_only',
                                'source': 'csindex',
                                'reason': evidence,
                            })
                        continue
                    admitted_row = dict(row)
                    admitted_row['admission_evidence'] = evidence
                    metadata = dict(admitted_row.get('metadata') or {})
                    metadata['admission_evidence'] = evidence
                    admitted_row['metadata'] = metadata
                    official_rows.append(admitted_row)
                    result['summary']['csindex_active_admitted_count'] += 1
            except asyncio.TimeoutError:
                result['warnings'].append(f'csindex index master fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'csindex index master fetch failed: {exc}')

        if official_rows:
            admission_result = self._apply_index_master_admission_rules(
                official_rows,
                config=config,
                sample_limit=sample_limit,
            )
            ambiguous_groups = admission_result['ambiguous_groups']
            if admission_result['missing_key_count']:
                result['warnings'].append(
                    f"cnindex index master snapshot has {admission_result['missing_key_count']} rows missing admission key"
                )
            if admission_result['collapsed_duplicate_rows']:
                result['summary']['collapsed_duplicate_master_rows'] += admission_result['collapsed_duplicate_rows']
            handled_groups = admission_result.get('handled_ambiguous_groups') or []
            if handled_groups:
                result['summary']['handled_ambiguous_master_duplicate_groups'] += len(handled_groups)
                for group in handled_groups[:sample_limit]:
                    if len(result['summary']['handled_samples']) >= sample_limit:
                        break
                    result['summary']['handled_samples'].append({
                        'instrument_id': group.get('key'),
                        'state': 'handled_ambiguous_master_duplicate',
                        'classification': group.get('classification'),
                        'row_count': group.get('row_count'),
                    })
            if ambiguous_groups:
                result['summary']['ambiguous_master_duplicate_groups_skipped'] += len(ambiguous_groups)
                sample_ids = ','.join(
                    sorted(str(group['key']) for group in ambiguous_groups)[:sample_limit or 5]
                )
                result['warnings'].append(
                    f'index master admission has {len(ambiguous_groups)} unhandled ambiguous duplicate key groups: {sample_ids}'
                )
            official_rows = admission_result['rows']
            official_rows = await self._filter_index_rows_colliding_with_stock_ids(
                official_rows,
                result=result,
                sample_limit=sample_limit,
            )
            if official_rows:
                saved = await self.db_ops.save_instruments_batch(official_rows)
                if saved:
                    result['summary']['master_rows_saved'] += len(official_rows)
                else:
                    result['warnings'].append('index master rows were not saved')
                metadata_rows = self._build_index_metadata_rows(
                    official_rows,
                    raw_snapshot_hash=(
                        getattr(cnindex_snapshot, 'raw_snapshot_hash', None)
                        or getattr(csindex_snapshot, 'raw_snapshot_hash', None)
                    ),
                )
                result['summary']['metadata_rows_saved'] = await self.db_ops.save_instrument_master_metadata_batch(
                    metadata_rows
                )
                legacy_metadata_only_rows: List[Dict[str, Any]] = []
                seen_legacy_metadata_ids: Set[str] = set()
                for row in official_rows:
                    if str(row.get('exchange') or '').upper() != 'SZSE':
                        continue
                    if str(row.get('source') or '').lower() != 'cnindex':
                        continue
                    metadata = row.get('metadata') or {}
                    if metadata.get('szse_quote_code'):
                        continue
                    code = str(row.get('source_symbol') or row.get('symbol') or '').strip()
                    if len(code) != 6 or not code.isdigit():
                        continue
                    legacy_id = f'{code}.SZ'
                    if legacy_id == row.get('instrument_id'):
                        continue
                    before_row = (
                        snapshots_before.get('SZSE', {})
                        .get('rows_by_id', {})
                        .get(legacy_id)
                    )
                    if not before_row:
                        continue
                    if str(before_row.get('source') or '').lower() != 'cnindex':
                        continue
                    seen_legacy_metadata_ids.add(legacy_id)
                    legacy_metadata_only_rows.append({
                        'instrument_id': legacy_id,
                        'symbol': code,
                        'exchange': 'SZSE',
                        'lifecycle_state': 'metadata_only',
                        'event_type': 'cnindex_metadata_only_identity',
                        'confidence': 'official_master_metadata_only',
                        'source': 'cnindex_index_list',
                        'parser_version': row.get('parser_version'),
                        'raw_snapshot_hash': getattr(cnindex_snapshot, 'raw_snapshot_hash', None),
                        'diagnostics': {
                            'canonical_metadata_instrument_id': row.get('instrument_id'),
                            'name': row.get('name'),
                            'market': row.get('market'),
                            'industry': row.get('industry'),
                            'sector': row.get('sector'),
                            'cni_code': metadata.get('cni_code'),
                        },
                    })
                persisted_metadata_only_rows = await self.db_ops.execute_read_query(
                    """
                    SELECT i.instrument_id, i.symbol, i.name, i.exchange, i.market,
                           i.industry, i.sector, i.source, m.metadata_json
                    FROM instruments i
                    JOIN instrument_master_metadata m
                      ON m.instrument_id = i.instrument_id
                    WHERE i.exchange = 'SZSE'
                      AND i.type = 'index'
                      AND i.is_active = 1
                      AND COALESCE(i.trading_status, 1) = 1
                      AND lower(COALESCE(i.source, '')) IN ('cnindex', 'cnindex_index_list')
                      AND i.instrument_id = i.symbol || '.SZ'
                      AND COALESCE(json_extract(m.metadata_json, '$.metadata.szse_quote_code'), '') = ''
                      AND COALESCE(json_extract(m.metadata_json, '$.metadata.cni_code'), '') != ''
                    """
                )
                for persisted in persisted_metadata_only_rows or []:
                    legacy_id = persisted.get('instrument_id')
                    if not legacy_id or legacy_id in seen_legacy_metadata_ids:
                        continue
                    try:
                        metadata_payload = json.loads(persisted.get('metadata_json') or '{}')
                    except Exception:
                        metadata_payload = {}
                    metadata = metadata_payload.get('metadata') if isinstance(metadata_payload, dict) else {}
                    if not isinstance(metadata, dict):
                        metadata = {}
                    cni_code = metadata.get('cni_code')
                    seen_legacy_metadata_ids.add(legacy_id)
                    legacy_metadata_only_rows.append({
                        'instrument_id': legacy_id,
                        'symbol': persisted.get('symbol'),
                        'exchange': persisted.get('exchange') or 'SZSE',
                        'lifecycle_state': 'metadata_only',
                        'event_type': 'cnindex_metadata_only_identity',
                        'confidence': 'official_master_metadata_only',
                        'source': 'cnindex_index_list',
                        'parser_version': metadata_payload.get('parser_version') if isinstance(metadata_payload, dict) else None,
                        'raw_snapshot_hash': metadata_payload.get('raw_snapshot_hash') if isinstance(metadata_payload, dict) else None,
                        'diagnostics': {
                            'canonical_metadata_instrument_id': cni_code,
                            'name': persisted.get('name'),
                            'market': persisted.get('market') or metadata.get('index_family'),
                            'industry': persisted.get('industry') or metadata.get('index_category'),
                            'sector': persisted.get('sector') or metadata.get('coverage_scope'),
                            'cni_code': cni_code,
                        },
                    })
                if legacy_metadata_only_rows:
                    result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(
                        legacy_metadata_only_rows
                    )
                    for row in legacy_metadata_only_rows:
                        ok = await self.db_ops.mark_index_lifecycle_state(
                            row.get('instrument_id'),
                            lifecycle_state='metadata_only',
                            source='cnindex_index_list',
                        )
                        if ok:
                            result['summary']['metadata_only_legacy_deactivated_count'] += 1
                            if len(result['summary']['samples']) < sample_limit:
                                result['summary']['samples'].append({
                                    'instrument_id': row.get('instrument_id'),
                                    'state': 'metadata_only',
                                    'confidence': row.get('confidence'),
                                    'canonical_metadata_instrument_id': row.get('diagnostics', {}).get('canonical_metadata_instrument_id'),
                                })
                invalid_quote_code_rows: List[Dict[str, Any]] = []
                for instrument_id, before_row in (
                    snapshots_before.get('SZSE', {}).get('rows_by_id', {}) or {}
                ).items():
                    if str(before_row.get('source') or '').lower() not in {'cnindex', 'cnindex_index_list'}:
                        continue
                    if before_row.get('is_active') not in (True, 1, '1', 'true', 'True'):
                        continue
                    if before_row.get('trading_status') in (0, '0', False):
                        continue
                    if not str(instrument_id).upper().endswith('.SZ'):
                        continue
                    quote_symbol = str(instrument_id).rsplit('.', 1)[0]
                    if len(quote_symbol) == 6 and quote_symbol.isdigit():
                        continue
                    invalid_quote_code_rows.append({
                        'instrument_id': instrument_id,
                        'symbol': before_row.get('symbol') or quote_symbol,
                        'exchange': 'SZSE',
                        'lifecycle_state': 'metadata_only',
                        'event_type': 'cnindex_invalid_quote_code_identity',
                        'confidence': 'invalid_exchange_quote_code',
                        'source': 'cnindex_index_list',
                        'parser_version': 'official-index-source-v1',
                        'diagnostics': {
                            'name': before_row.get('name'),
                            'source': before_row.get('source'),
                            'quote_symbol': quote_symbol,
                            'reason': 'szse_quote_code_must_be_six_digits',
                        },
                    })
                if invalid_quote_code_rows:
                    result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(
                        invalid_quote_code_rows
                    )
                    for row in invalid_quote_code_rows:
                        ok = await self.db_ops.mark_index_lifecycle_state(
                            row.get('instrument_id'),
                            lifecycle_state='metadata_only',
                            source='cnindex_index_list',
                        )
                        if ok:
                            result['summary']['invalid_quote_code_deactivated_count'] += 1
                            if len(result['summary']['samples']) < sample_limit:
                                result['summary']['samples'].append({
                                    'instrument_id': row.get('instrument_id'),
                                    'state': 'metadata_only',
                                    'confidence': row.get('confidence'),
                                    'reason': row.get('diagnostics', {}).get('reason'),
                                })

        evidence_rows: List[Dict[str, Any]] = []
        if cnindex_source is not None:
            try:
                fetch_coro = cnindex_source.get_lifecycle_evidence()
                evidence_rows = (
                    await asyncio.wait_for(fetch_coro, timeout=effective_timeout)
                    if effective_timeout else await fetch_coro
                )
            except asyncio.TimeoutError:
                result['warnings'].append(f'cnindex lifecycle evidence fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'cnindex lifecycle evidence fetch failed: {exc}')

        direct_evidence = [
            row for row in evidence_rows
            if row.get('exchange') in sync_exchanges
            and row.get('lifecycle_state') == 'calculation_terminated'
        ]

        def _quote_candidate_ids(row: Dict[str, Any]) -> List[str]:
            exchange_suffix = {
                'SSE': 'SH',
                'SZSE': 'SZ',
                'BSE': 'BJ',
            }.get(str(row.get('exchange') or '').upper())
            candidates: List[str] = []

            def _add(candidate: Any) -> None:
                text = str(candidate or '').strip().upper()
                if text and text not in candidates:
                    candidates.append(text)

            _add(row.get('instrument_id'))
            if exchange_suffix:
                for key in ('matched_code', 'symbol'):
                    code = str(row.get(key) or '').strip()
                    if len(code) == 6 and code.isdigit():
                        _add(f'{code}.{exchange_suffix}')
            return candidates

        direct_evidence_missing_boundary: List[Dict[str, Any]] = []
        for row in direct_evidence:
            if self._date_from_any(row.get('last_quote_date')):
                continue
            effective_date = self._date_from_any(row.get('effective_date'))
            latest_quote = None
            latest_quote_instrument_id = None
            for candidate_id in _quote_candidate_ids(row):
                try:
                    candidate_latest = await self.db_ops.get_latest_quote_date(candidate_id)
                except Exception:
                    candidate_latest = None
                candidate_date = self._date_from_any(candidate_latest)
                if not candidate_date:
                    continue
                latest_quote = candidate_latest
                latest_quote_instrument_id = candidate_id
                break
            latest_date = self._date_from_any(latest_quote)
            if latest_date and (effective_date is None or latest_date <= effective_date):
                row['last_quote_date'] = latest_date
                row['confidence'] = 'direct_lifecycle_local_quote_boundary'
                diagnostics = row.get('diagnostics') if isinstance(row.get('diagnostics'), dict) else {}
                row['diagnostics'] = {
                    **diagnostics,
                    'terminal_boundary_inference': 'local_latest_quote_on_or_before_effective_date',
                    'latest_quote_date': latest_date.isoformat(),
                    'quote_boundary_instrument_id': latest_quote_instrument_id,
                }
                result['summary']['terminal_boundary_inferred_count'] += 1
            else:
                direct_evidence_missing_boundary.append(row)
        if direct_evidence_missing_boundary:
            result['summary']['terminal_boundary_missing_count'] += len(
                direct_evidence_missing_boundary
            )
            result['warnings'].append(
                "index terminal quote boundary missing for "
                f"{len(direct_evidence_missing_boundary)} direct lifecycle evidence rows"
            )
        if direct_evidence:
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(
                direct_evidence
            )

        direct_applied = 0
        for row in direct_evidence:
            ok = await self.db_ops.mark_index_lifecycle_state(
                row.get('instrument_id'),
                lifecycle_state='calculation_terminated',
                source=row.get('source') or 'cnindex_announcement',
                effective_date=row.get('effective_date'),
                last_quote_date=row.get('last_quote_date'),
            )
            if ok:
                direct_applied += 1
                if len(result['summary']['samples']) < sample_limit:
                    result['summary']['samples'].append({
                        'instrument_id': row.get('instrument_id'),
                        'state': 'calculation_terminated',
                        'confidence': row.get('confidence') or 'direct',
                        'effective_date': self._date_text(row.get('effective_date')),
                        'evidence_url': row.get('evidence_url'),
                    })
        result['summary']['direct_terminated_count'] = direct_applied

        inferred_rows: List[Dict[str, Any]] = []
        if config.get('allow_series_inference', True):
            current_ids: Set[str] = set()
            for exchange in sync_exchanges:
                current_ids.update((await self._get_index_master_snapshot(exchange))['all_ids'])
            for row in direct_evidence:
                code = str(row.get('matched_code') or row.get('symbol') or '').strip()
                if len(code) != 6 or not code.startswith('9'):
                    continue
                paired_code = '4' + code[1:]
                paired_id = f'{paired_code}.SZ'
                if paired_id not in current_ids and not any(item.get('instrument_id') == paired_id for item in official_rows):
                    continue
                latest_quote = await self.db_ops.get_latest_quote_date(paired_id)
                effective_date = self._date_from_any(row.get('effective_date'))
                latest_date = self._date_from_any(latest_quote)
                if effective_date is None or latest_date is None:
                    continue
                if latest_date > effective_date:
                    continue
                inferred_rows.append({
                    'instrument_id': paired_id,
                    'symbol': paired_code,
                    'exchange': 'SZSE',
                    'lifecycle_state': 'calculation_terminated',
                    'event_type': 'series_inferred_calculation_terminated',
                    'effective_date': effective_date,
                    'last_quote_date': latest_date,
                    'announcement_date': row.get('announcement_date'),
                    'announcement_title': row.get('announcement_title'),
                    'evidence_url': row.get('evidence_url'),
                    'matched_code': code,
                    'confidence': 'series_inferred',
                    'source': 'cnindex_announcement_series_inference',
                    'parser_version': row.get('parser_version'),
                    'raw_snapshot_hash': row.get('raw_snapshot_hash'),
                    'diagnostics': {
                        'direct_code': code,
                        'paired_code': paired_code,
                        'latest_quote_date': latest_date.isoformat(),
                    },
                })

        if inferred_rows:
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(
                inferred_rows
            )
        inferred_applied = 0
        for row in inferred_rows:
            ok = await self.db_ops.mark_index_lifecycle_state(
                row.get('instrument_id'),
                lifecycle_state='calculation_terminated',
                source=row.get('source') or 'cnindex_announcement_series_inference',
                effective_date=row.get('effective_date'),
                last_quote_date=row.get('last_quote_date'),
            )
            if ok:
                inferred_applied += 1
                if len(result['summary']['samples']) < sample_limit:
                    result['summary']['samples'].append({
                        'instrument_id': row.get('instrument_id'),
                        'state': 'calculation_terminated',
                        'confidence': 'series_inferred',
                        'effective_date': self._date_text(row.get('effective_date')),
                        'last_quote_date': self._date_text(row.get('last_quote_date')),
                    })
        result['summary']['inferred_terminated_count'] = inferred_applied

        stale_rows: List[Dict[str, Any]] = []
        stale_days = int(config.get('stale_no_quote_trading_days', 10) or 10)
        reference_date = target_date or get_shanghai_time().date()
        cutoff_date = reference_date - timedelta(days=stale_days)
        for exchange in sync_exchanges:
            snapshot = await self._get_index_master_snapshot(exchange)
            for instrument_id in sorted(snapshot['active_ids']):
                latest_quote = await self.db_ops.get_latest_quote_date(instrument_id)
                latest_date = self._date_from_any(latest_quote)
                if latest_date is None or latest_date >= cutoff_date:
                    continue
                stale_rows.append({
                    'instrument_id': instrument_id,
                    'symbol': (snapshot['rows_by_id'].get(instrument_id) or {}).get('symbol'),
                    'exchange': exchange,
                    'lifecycle_state': 'stale_no_quote',
                    'event_type': 'stale_no_quote',
                    'last_quote_date': latest_date,
                    'confidence': 'quote_gap',
                    'source': 'local_quote_freshness',
                    'diagnostics': {
                        'cutoff_date': cutoff_date.isoformat(),
                        'reference_date': reference_date.isoformat(),
                    },
                })

        result['summary']['stale_no_quote_count'] = len(stale_rows)
        if stale_rows and config.get('write_stale_no_quote', False):
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(
                stale_rows
            )
            for row in stale_rows:
                ok = await self.db_ops.mark_index_lifecycle_state(
                    row.get('instrument_id'),
                    lifecycle_state='stale_no_quote',
                    source='local_quote_freshness',
                    last_quote_date=row.get('last_quote_date'),
                )
                if ok:
                    result['summary']['stale_no_quote_written_count'] += 1
        for row in stale_rows[:sample_limit]:
            if len(result['summary']['samples']) >= sample_limit:
                break
            result['summary']['samples'].append({
                'instrument_id': row.get('instrument_id'),
                'state': 'stale_no_quote',
                'confidence': row.get('confidence'),
                'last_quote_date': self._date_text(row.get('last_quote_date')),
            })

        reactivated = 0
        if cnindex_source is not None:
            stale_marked = await self.db_ops.execute_read_query(
                """
                SELECT instrument_id, symbol
                FROM instruments
                WHERE type = 'index' AND status = 'stale_no_quote'
                ORDER BY updated_at ASC
                LIMIT :limit
                """,
                {'limit': sample_limit},
            )
            for row in stale_marked:
                instrument_id = row.get('instrument_id')
                symbol = row.get('symbol') or instrument_id
                try:
                    rows = await cnindex_source.get_daily_data(
                        instrument_id,
                        symbol,
                        datetime.combine(reference_date, datetime.min.time()),
                        datetime.combine(reference_date, datetime.max.time()),
                        instrument_type='index',
                    )
                except Exception:
                    rows = []
                if rows:
                    ok = await self.db_ops.mark_index_lifecycle_state(
                        instrument_id,
                        lifecycle_state='active_quote',
                        source='cnindex_quote_recheck',
                        last_quote_date=reference_date,
                    )
                    if ok:
                        reactivated += 1
        result['summary']['reactivated_count'] = reactivated

        for exchange in sync_exchanges:
            after = await self._get_index_master_snapshot(exchange)
            before = snapshots_before.get(exchange, {})
            result['summary']['active_count'] += int(after.get('active_count', 0) or 0)
            result['exchanges'][exchange] = {
                'status': 'success',
                'before': {
                    'total_count': before.get('total_count', 0),
                    'active_count': before.get('active_count', 0),
                    'status_counts': before.get('status_counts', {}),
                },
                'after': {
                    'total_count': after.get('total_count', 0),
                    'active_count': after.get('active_count', 0),
                    'inactive_count': after.get('inactive_count', 0),
                    'status_counts': after.get('status_counts', {}),
                    'source_counts': after.get('source_counts', {}),
                },
                'warnings': [],
                'errors': [],
            }

        result['summary']['lifecycle_skip_count'] = (
            result['summary']['direct_terminated_count']
            + result['summary']['inferred_terminated_count']
            + result['summary']['stale_no_quote_written_count']
            + result['summary']['metadata_only_legacy_deactivated_count']
            + result['summary']['invalid_quote_code_deactivated_count']
        )
        if result['warnings']:
            result['status'] = 'warning'
        if result['errors']:
            result['status'] = 'error'
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    async def _maybe_sync_instrument_master_before_daily_update(
        self,
        exchanges: List[str],
        target_date: date,
        instrument_types: Optional[List[str]] = None,
        job_name: str = 'daily_data_update',
    ) -> Dict[str, Any]:
        """Compatibility wrapper for daily update master governance."""
        config = self._get_instrument_master_sync_config()
        force_refresh_job_names = self._get_instrument_master_force_refresh_job_names()

        if not config.get('enabled', True) or not config.get('run_before_daily_update', True):
            return {
                'status': 'skipped',
                'reason': 'disabled_by_config',
                'exchanges': {},
                'warnings': [],
                'errors': [],
            }

        local_today = get_shanghai_time().date()
        current_retry_start = local_today - timedelta(days=1)
        force_refresh = (
            'daily_data_update' in force_refresh_job_names
            and target_date >= current_retry_start
        )

        result = await self.run_master_governance_for_job(
            job_name=job_name,
            exchanges=exchanges,
            instrument_types=instrument_types or ['stock', 'index'],
            job_type='current',
            target_date=target_date,
            force_refresh=force_refresh,
            include_pytdx_validation=config.get('pytdx_validation_enabled', True),
            continue_on_failure=config.get('continue_on_failure', True),
        )
        if result.get('reason') == 'historical_current_master_governance_skipped':
            result['reason'] = 'historical_backfill_current_master_sync_skipped'
        return result

    def _get_daily_update_catchup_config(self) -> Dict[str, Any]:
        return self._get_quote_preparation_service().get_daily_update_catchup_config()

    def _get_daily_update_unresolved_retry_config(self) -> Dict[str, Any]:
        return self._get_quote_preparation_service().get_daily_update_unresolved_retry_config()

    def _get_daily_update_official_retry_config(self) -> Dict[str, Any]:
        return self._get_quote_preparation_service().get_daily_update_unresolved_retry_config()

    @staticmethod
    def _empty_official_retry_stats() -> Dict[str, Any]:
        return {
            'attempted': 0,
            'recovered': 0,
            'still_unresolved': 0,
            'quotes_added': 0,
            'capped': False,
            'sources': [],
            'recovered_samples': [],
        }

    @staticmethod
    def _remove_integrity_sample(
        integrity_stats: Dict[str, Any],
        instrument_id: str,
    ) -> None:
        samples = integrity_stats.get('samples')
        if not isinstance(samples, list):
            return
        integrity_stats['samples'] = [
            sample
            for sample in samples
            if not (
                isinstance(sample, dict)
                and sample.get('instrument_id') == instrument_id
            )
        ]

    @staticmethod
    def _patch_integrity_sample(
        integrity_stats: Dict[str, Any],
        instrument_id: str,
        patch: Dict[str, Any],
    ) -> None:
        samples = integrity_stats.get('samples')
        if not isinstance(samples, list):
            return
        for sample in samples:
            if isinstance(sample, dict) and sample.get('instrument_id') == instrument_id:
                sample.update(patch)

    async def _retry_empty_unresolved_official_daily(
        self, *, candidates: List[Dict[str, Any]], update_results: Dict[str, Any],
        retry_config: Dict[str, Any], per_instrument_timeout_sec: Optional[int],
        catchup_sample_limit: int,
    ) -> Dict[str, Any]:
        return await self._get_quote_maintenance_service()._retry_empty_unresolved_official_daily(
            candidates=candidates, update_results=update_results,
            retry_config=retry_config, per_instrument_timeout_sec=per_instrument_timeout_sec,
            catchup_sample_limit=catchup_sample_limit,
        )

    @staticmethod
    def _coerce_date(value: Any) -> Optional[date]:
        """Normalize common DB/config date values to ``date``."""
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        try:
            return pd.to_datetime(value).date()
        except Exception:
            return None

    async def _resolve_a_share_previous_trading_day(
        self,
        exchange: str,
        target_date: date,
    ) -> Optional[date]:
        """Load the official previous trading day for A-share daily catch-up."""
        getter = getattr(self.db_ops, 'get_previous_trading_day', None)
        if not inspect.iscoroutinefunction(getter):
            return None
        try:
            previous_trading_day = self._coerce_date(await getter(exchange, target_date))
        except Exception as exc:
            dm_logger.warning(
                "[DataManager] Failed to load previous trading day for %s %s: %s",
                exchange,
                target_date,
                exc,
            )
            return None
        if previous_trading_day is None:
            dm_logger.warning(
                "[DataManager] Previous trading day unknown for %s %s; skip short-gap catch-up",
                exchange,
                target_date,
            )
        return previous_trading_day

    def _resolve_daily_update_fetch_window(
        self, *, exchange: str, target_date: date,
        latest_quote_date: Optional[datetime], listed_date: Optional[Any],
        instrument_type: str = 'stock', catchup_config: Dict[str, Any],
        previous_trading_day: Optional[date] = None,
    ) -> Dict[str, Any]:
        return self._get_quote_preparation_service().resolve_daily_update_fetch_window(
            exchange=exchange, target_date=target_date,
            latest_quote_date=latest_quote_date, listed_date=listed_date,
            instrument_type=instrument_type, catchup_config=catchup_config,
            previous_trading_day=previous_trading_day,
        )

    async def _ensure_research_job_instrument_master_governance(
        self,
        *,
        exchanges: Optional[List[str]],
        job_name: str,
        job_type: str = 'current',
    ) -> Dict[str, Any]:
        """Run shared master governance before research jobs resolve universes."""
        force_refresh_job_names = self._get_instrument_master_force_refresh_job_names()
        return await self.run_master_governance_for_job(
            job_name=job_name,
            exchanges=exchanges,
            instrument_types=['stock'],
            job_type=job_type,
            force_refresh=job_name in force_refresh_job_names,
        )

    def _attach_instrument_master_governance(
        self,
        result: Dict[str, Any],
        governance: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Attach governance diagnostics without changing domain-specific fields."""
        if isinstance(result, dict) and governance is not None:
            result['instrument_master_governance'] = governance
        return result

    async def resolve_hkex_current_universe(
        self,
        *,
        governance: Optional[Dict[str, Any]] = None,
        ensure_governance: bool = True,
        allowed_product_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Resolve the shared HKEX current research universe after master governance."""
        if governance is None and ensure_governance:
            governance = await self.run_master_governance_for_job(
                job_name='hkex_current_universe_resolver',
                exchanges=['HKEX'],
                instrument_types=['stock'],
                job_type='current',
            )

        instruments = await self.db_ops.get_active_instruments(
            'HKEX',
            instrument_types=['stock'],
        )
        allowed_types = set(
            allowed_product_types
            or self._get_hkex_instrument_master_sync_config().get(
                'allowed_product_types',
                ['ordinary_equity', 'reit', 'etf'],
            )
        )

        metadata_rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, product_type, research_scope,
                   canonical_instrument_id, is_canonical, counter_currency
            FROM instrument_master_metadata
            WHERE exchange = 'HKEX'
            """
        )
        metadata_by_id = {
            row.get('instrument_id'): row
            for row in metadata_rows or []
            if row.get('instrument_id')
        }

        resolved: List[Dict[str, Any]] = []
        excluded_count = 0
        for instrument in instruments or []:
            item = dict(instrument)
            metadata = metadata_by_id.get(item.get('instrument_id'))
            if metadata:
                product_type = metadata.get('product_type')
                is_canonical = metadata.get('is_canonical') in (True, 1, '1')
                if product_type not in allowed_types or not is_canonical:
                    excluded_count += 1
                    continue
                item['hkex_master_metadata'] = metadata
            resolved.append(item)

        warnings: List[str] = []
        readiness = 'ready'
        governance_status = governance.get('status') if isinstance(governance, dict) else None
        if governance_status in {'warning', 'error', 'skipped'}:
            readiness = 'degraded'
            warnings.append(f"HKEX master governance status is {governance_status}")
        if not metadata_rows:
            readiness = 'degraded'
            warnings.append('HKEX product metadata unavailable; falling back to active instruments')

        return {
            'status': 'success',
            'exchange': 'HKEX',
            'readiness': readiness,
            'instruments': resolved,
            'instrument_count': len(resolved),
            'excluded_count': excluded_count,
            'governance': governance,
            'warnings': warnings,
        }

    async def _save_progress(self):
        """保存标准进度到文件"""
        try:
            progress_data = {
                'batch_id': self.progress.batch_id,
                'total_instruments': self.progress.total_instruments,
                'processed_instruments': self.progress.processed_instruments,
                'successful_downloads': self.progress.successful_downloads,
                'failed_downloads': self.progress.failed_downloads,
                'total_quotes': self.progress.total_quotes,
                'trading_days_processed': self.progress.trading_days_processed,
                'total_trading_days': self.progress.total_trading_days,
                'data_gaps_detected': self.progress.data_gaps_detected,
                'quality_issues': self.progress.quality_issues,
                'start_time': self.progress.start_time.isoformat(),
                'current_exchange': self.progress.current_exchange,
                'errors': self.progress.errors[-50:]
            }

            with open(self.progress_file, 'w', encoding='utf-8') as f:
                json.dump(progress_data, f, ensure_ascii=False, indent=2)

        except Exception as e:
            dm_logger.error(f"[DataManager] Failed to save progress: {e}")

    async def _load_progress(self):
        """加载标准进度文件"""
        try:
            if os.path.exists(self.progress_file):
                with open(self.progress_file, 'r', encoding='utf-8') as f:
                    progress_data = json.load(f)

                self.progress = DownloadProgress(
                    batch_id=progress_data.get('batch_id', datetime.now().strftime('%Y%m%d_%H%M%S')),
                    total_instruments=progress_data.get('total_instruments', 0),
                    processed_instruments=progress_data.get('processed_instruments', 0),
                    successful_downloads=progress_data.get('successful_downloads', 0),
                    failed_downloads=progress_data.get('failed_downloads', 0),
                    total_quotes=progress_data.get('total_quotes', 0),
                    trading_days_processed=progress_data.get('trading_days_processed', 0),
                    total_trading_days=progress_data.get('total_trading_days', 0),
                    data_gaps_detected=progress_data.get('data_gaps_detected', 0),
                    quality_issues=progress_data.get('quality_issues', 0),
                    start_time=datetime.fromisoformat(progress_data['start_time']),
                    current_exchange=progress_data.get('current_exchange', ''),
                    errors=progress_data.get('errors', [])
                )

                dm_logger.info(f"[DataManager] progress loaded: {self.progress.processed_instruments}/{self.progress.total_instruments}")

        except Exception as e:
            dm_logger.error(f"[DataManager] Failed to load progress: {e}")

    def _format_response(self, data: pd.DataFrame, format_type: str) -> Union[pd.DataFrame, List[Dict[str, Any]], str]:
        """格式化响应数据"""
        if data is None:
            return None
        if format_type == 'pandas':
            return data
        elif format_type == 'json':
            return data if isinstance(data, list) else data.to_dict('records')
        elif format_type == 'csv':
            return data.to_csv(index=False)
        else:
            return data

    async def _apply_quote_filters(self, data: Any, filters: Dict[str, Any]) -> Any:
        from quote_maintenance.quote_preparation import QuotePreparationService
        return await QuotePreparationService(
            db_ops=getattr(self, 'db_ops', None)
        ).apply_quote_filters(data, filters)

    async def _generate_quote_statistics(self, data: Any) -> Dict[str, Any]:
        from quote_maintenance.quote_preparation import QuotePreparationService
        return await QuotePreparationService(
            db_ops=getattr(self, 'db_ops', None)
        ).generate_quote_statistics(data)

    async def _batch_sync_adjustment_factors(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.batch_sync_adjustment_factors`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").batch_sync_adjustment_factors(*args, **kwargs)

    @staticmethod
    def _is_index_instrument(instrument: Optional[Mapping[str, Any]]) -> bool:
        return str((instrument or {}).get('type') or '').lower() == 'index'

    @staticmethod
    def _adjust_daily_instrument_failure_counts(
        exchange_result: MutableMapping[str, Any],
        update_results: MutableMapping[str, Any],
        instrument: Optional[Mapping[str, Any]],
        delta: int,
    ) -> None:
        from quote_maintenance.quote_preparation import QuotePreparationService
        QuotePreparationService.adjust_daily_instrument_failure_counts(
            exchange_result, update_results, instrument, delta
        )

    @staticmethod
    def _quote_exchange_blocks_stock_watermark(quote_state: Mapping[str, Any]) -> bool:
        from quote_maintenance.quote_preparation import QuotePreparationService
        return QuotePreparationService.quote_exchange_blocks_stock_watermark(quote_state)

    async def _is_latest_quote_suspended(
        self, instrument_id: str, latest_quote_date: Optional[Union[date, datetime]]
    ) -> bool:
        from quote_maintenance.quote_preparation import QuotePreparationService
        return await QuotePreparationService(
            db_ops=getattr(self, 'db_ops', None)
        ).is_latest_quote_suspended(instrument_id, latest_quote_date)

    @staticmethod
    def _sum_exchange_stat(
        exchange_stats: Mapping[str, Any],
        exchanges: Sequence[str],
        key: str,
    ) -> int:
        total = 0
        for exchange in exchanges:
            state = exchange_stats.get(exchange)
            if isinstance(state, Mapping):
                total += int(state.get(key) or 0)
        return total

    async def _record_a_share_quote_composite_watermark(
        self, *, target_date: date, exchanges: Sequence[str],
        update_results: Mapping[str, Any],
    ) -> Optional[Dict[str, Any]]:
        return await self._get_quote_preparation_service().record_a_share_quote_composite_watermark(
            target_date=target_date, exchanges=exchanges, update_results=update_results
        )

    async def _canonical_predecessor_readiness(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.canonical_predecessor_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").canonical_predecessor_readiness(*args, **kwargs)

    @staticmethod
    def _build_factor_target_dates(*args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_actions.factor_sync.build_factor_target_dates`` (Stage 4B sunset)."""
        from corporate_actions.factor_sync import build_factor_target_dates
        return build_factor_target_dates(*args, **kwargs)

    async def _query_ex_dividend_symbols(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.query_ex_dividend_symbols`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").query_ex_dividend_symbols(*args, **kwargs)

    @staticmethod
    def _normalize_ex_dividend_discovery(*args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_actions.factor_sync.normalize_ex_dividend_discovery`` (Stage 4B sunset)."""
        from corporate_actions.factor_sync import normalize_ex_dividend_discovery
        return normalize_ex_dividend_discovery(*args, **kwargs)

    async def _tdx_factor_audit(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.tdx_factor_audit`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").tdx_factor_audit(*args, **kwargs)

    async def sync_all_adjustment_factors(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.sync_all_adjustment_factors`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").sync_all_adjustment_factors(*args, **kwargs)

    async def rebuild_a_share_adjustment_factor_governance(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.rebuild_a_share_adjustment_factor_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").rebuild_a_share_adjustment_factor_governance(*args, **kwargs)

    async def backfill_adjustment_factors(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.backfill_adjustment_factors`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").backfill_adjustment_factors(*args, **kwargs)

    @staticmethod
    def _build_tdx_raw_event_row(*args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_actions.policies.build_tdx_raw_event_row`` (Stage 4B sunset)."""
        from corporate_actions.policies import build_tdx_raw_event_row
        return build_tdx_raw_event_row(*args, **kwargs)

    async def get_tdx_xdxr_pending_factor_summary(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_read_service.get_tdx_xdxr_pending_factor_summary`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_read_service").get_tdx_xdxr_pending_factor_summary(*args, **kwargs)

    @staticmethod
    def _corporate_action_report_periods(*args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_actions.policies.corporate_action_report_periods`` (Stage 4B sunset)."""
        from corporate_actions.policies import corporate_action_report_periods
        return corporate_action_report_periods(*args, **kwargs)

    async def backfill_a_share_cninfo_corporate_actions(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.backfill_a_share_cninfo_corporate_actions`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").backfill_a_share_cninfo_corporate_actions(*args, **kwargs)

    async def promote_a_share_canonical_adjustment_factor_candidate(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``canonical_promotion_service.promote_a_share_canonical_adjustment_factor_candidate`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "canonical_promotion_service").promote_a_share_canonical_adjustment_factor_candidate(*args, **kwargs)

    async def maintain_a_share_canonical_adjustment_factor_storage(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``canonical_promotion_service.maintain_a_share_canonical_adjustment_factor_storage`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "canonical_promotion_service").maintain_a_share_canonical_adjustment_factor_storage(*args, **kwargs)

    async def _promote_a_share_canonical_adjustment_factor_candidate(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``canonical_promotion_service._promote_a_share_canonical_adjustment_factor_candidate`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "canonical_promotion_service")._promote_a_share_canonical_adjustment_factor_candidate(*args, **kwargs)

    async def rebuild_cninfo_primary_adjustment_factors(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``adjustment_factor_service.rebuild_cninfo_primary_adjustment_factors`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "adjustment_factor_service").rebuild_cninfo_primary_adjustment_factors(*args, **kwargs)

    async def _load_cninfo_daily_retry_instrument_ids(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._load_cninfo_daily_retry_instrument_ids`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._load_cninfo_daily_retry_instrument_ids(*args, **kwargs)

    async def _load_cninfo_daily_event_instrument_ids(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._load_cninfo_daily_event_instrument_ids`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._load_cninfo_daily_event_instrument_ids(*args, **kwargs)

    async def _load_daily_factor_cutoff_deferred_instrument_ids(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._load_daily_factor_cutoff_deferred_instrument_ids`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._load_daily_factor_cutoff_deferred_instrument_ids(*args, **kwargs)

    async def _scan_cninfo_daily_announcement_activity(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._scan_cninfo_daily_announcement_activity`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._scan_cninfo_daily_announcement_activity(*args, **kwargs)

    def _persist_cninfo_daily_announcement_activity(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._persist_cninfo_daily_announcement_activity`` (Stage 4B sunset)."""
        return DataManager._resolve_ca_service(self, "corporate_action_observation_service")._persist_cninfo_daily_announcement_activity(*args, **kwargs)

    async def discover_a_share_cninfo_daily_candidates(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.discover_a_share_cninfo_daily_candidates`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").discover_a_share_cninfo_daily_candidates(*args, **kwargs)

    async def _load_cninfo_daily_semantic_events(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._load_cninfo_daily_semantic_events`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._load_cninfo_daily_semantic_events(*args, **kwargs)

    async def _govern_cninfo_daily_anomalies(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._govern_cninfo_daily_anomalies`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._govern_cninfo_daily_anomalies(*args, **kwargs)

    async def _govern_cninfo_daily_structured_anomalies(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._govern_cninfo_daily_structured_anomalies`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._govern_cninfo_daily_structured_anomalies(*args, **kwargs)

    async def _merge_promoted_canonical_target(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``canonical_promotion_service._merge_promoted_canonical_target`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "canonical_promotion_service")._merge_promoted_canonical_target(*args, **kwargs)

    async def _refresh_bse_official_recent_corporate_actions(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._refresh_bse_official_recent_corporate_actions`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._refresh_bse_official_recent_corporate_actions(*args, **kwargs)

    async def maintain_a_share_cninfo_primary_factors(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.maintain_a_share_cninfo_primary_factors`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").maintain_a_share_cninfo_primary_factors(*args, **kwargs)

    async def _fetch_eastmoney_corporate_action_rows(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._fetch_eastmoney_corporate_action_rows`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._fetch_eastmoney_corporate_action_rows(*args, **kwargs)

    async def _scan_official_corporate_action_announcements(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service._scan_official_corporate_action_announcements`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service")._scan_official_corporate_action_announcements(*args, **kwargs)

    async def reset_cninfo_corporate_action_resolution_governance(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service.reset_cninfo_corporate_action_resolution_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service").reset_cninfo_corporate_action_resolution_governance(*args, **kwargs)

    async def _load_cninfo_resolution_governance_inventory(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service.load_cninfo_resolution_governance_inventory`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service").load_cninfo_resolution_governance_inventory(*args, **kwargs)

    async def _review_cninfo_asymmetric_passthrough_batch(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service._review_cninfo_asymmetric_passthrough_batch`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service")._review_cninfo_asymmetric_passthrough_batch(*args, **kwargs)

    async def _review_cninfo_tdx_asymmetric_match_batch(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service._review_cninfo_tdx_asymmetric_match_batch`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service")._review_cninfo_tdx_asymmetric_match_batch(*args, **kwargs)

    async def govern_cninfo_corporate_action_resolutions(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service.govern_cninfo_corporate_action_resolutions`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service").govern_cninfo_corporate_action_resolutions(*args, **kwargs)

    async def discover_cninfo_special_action_effective_dates(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.discover_cninfo_special_action_effective_dates`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").discover_cninfo_special_action_effective_dates(*args, **kwargs)

    async def _assert_current_cninfo_corporate_action_identity(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._assert_current_cninfo_corporate_action_identity`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._assert_current_cninfo_corporate_action_identity(*args, **kwargs)

    async def _maybe_auto_promote_cninfo_analysis(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._maybe_auto_promote_cninfo_analysis`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._maybe_auto_promote_cninfo_analysis(*args, **kwargs)

    def _revalidate_resumable_cninfo_analysis(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._revalidate_resumable_cninfo_analysis`` (Stage 4B sunset)."""
        return DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._revalidate_resumable_cninfo_analysis(*args, **kwargs)

    async def _persist_revalidated_cninfo_analysis(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._persist_revalidated_cninfo_analysis`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._persist_revalidated_cninfo_analysis(*args, **kwargs)

    async def _load_cninfo_document_context_repair_source(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._load_cninfo_document_context_repair_source`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._load_cninfo_document_context_repair_source(*args, **kwargs)

    @staticmethod
    def _select_cninfo_document_context_repair_pages(*args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_actions.resolution_candidate_helpers.select_cninfo_document_context_repair_pages`` (Stage 4B sunset)."""
        from corporate_actions.resolution_candidate_helpers import select_cninfo_document_context_repair_pages
        return select_cninfo_document_context_repair_pages(*args, **kwargs)

    async def _run_cninfo_candidate_resolution_pipeline(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service._run_cninfo_candidate_resolution_pipeline`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service")._run_cninfo_candidate_resolution_pipeline(*args, **kwargs)

    async def analyze_cninfo_corporate_action_candidates(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_resolution_service.analyze_cninfo_corporate_action_candidates`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_resolution_service").analyze_cninfo_corporate_action_candidates(*args, **kwargs)

    async def review_cninfo_asymmetric_manual_override(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service.review_cninfo_asymmetric_manual_override`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_asymmetric_manual_override(*args, **kwargs)

    async def review_cninfo_tdx_asymmetric_operator_approval(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service.review_cninfo_tdx_asymmetric_operator_approval`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_tdx_asymmetric_operator_approval(*args, **kwargs)

    async def review_cninfo_corporate_action_terminal_disposition(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service.review_cninfo_corporate_action_terminal_disposition`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_corporate_action_terminal_disposition(*args, **kwargs)

    async def review_cninfo_corporate_action_resolution(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service.review_cninfo_corporate_action_resolution`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_corporate_action_resolution(*args, **kwargs)

    async def review_cninfo_corporate_action_resolutions_batch(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_review_service.review_cninfo_corporate_action_resolutions_batch`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_review_service").review_cninfo_corporate_action_resolutions_batch(*args, **kwargs)

    async def validate_a_share_corporate_actions(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.validate_a_share_corporate_actions`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").validate_a_share_corporate_actions(*args, **kwargs)

    async def reconcile_tdx_xdxr_history(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.reconcile_tdx_xdxr_history`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").reconcile_tdx_xdxr_history(*args, **kwargs)

    async def backfill_tdx_xdxr_history(self, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``corporate_action_observation_service.backfill_tdx_xdxr_history`` (Stage 4B sunset)."""
        return await DataManager._resolve_ca_service(self, "corporate_action_observation_service").backfill_tdx_xdxr_history(*args, **kwargs)

    async def update_daily_data(
        self, exchanges: Optional[List[str]] = None, target_date: Optional[date] = None,
        per_instrument_timeout_sec: Optional[int] = None,
        progress_log_every: int = 200, progress_log_interval_sec: int = 300,
        instrument_types: Optional[List[str]] = None, run_factor_audit: bool = True,
        master_governance_job_name: str = 'daily_data_update',
    ) -> Dict[str, Any]:
        return await self._get_quote_maintenance_service().update_daily_data(
            exchanges=exchanges, target_date=target_date,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            progress_log_every=progress_log_every,
            progress_log_interval_sec=progress_log_interval_sec,
            instrument_types=instrument_types, run_factor_audit=run_factor_audit,
            master_governance_job_name=master_governance_job_name,
        )

    async def update_daily_data_range(
        self, exchanges: Optional[List[str]] = None,
        start_date: Optional[date] = None, end_date: Optional[date] = None,
        per_instrument_timeout_sec: Optional[int] = None,
        progress_log_every: int = 200, progress_log_interval_sec: int = 300,
        instrument_types: Optional[List[str]] = None, run_factor_audit: bool = False,
        repair_universe_mode: str = 'historical_backfill',
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        instrument_ids: Optional[List[str]] = None,
        instrument_date_ranges: Optional[Dict[str, Dict[str, Any]]] = None,
        sync_adjustment_factors: bool = True, factor_sync_reason: str = 'daily',
        force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return await self._get_quote_maintenance_service().update_daily_data_range(
            exchanges=exchanges, start_date=start_date, end_date=end_date,
            per_instrument_timeout_sec=per_instrument_timeout_sec,
            progress_log_every=progress_log_every,
            progress_log_interval_sec=progress_log_interval_sec,
            instrument_types=instrument_types, run_factor_audit=run_factor_audit,
            repair_universe_mode=repair_universe_mode,
            override_lifecycle_filter=override_lifecycle_filter,
            repair_universe_limit=repair_universe_limit, instrument_ids=instrument_ids,
            instrument_date_ranges=instrument_date_ranges,
            sync_adjustment_factors=sync_adjustment_factors,
            factor_sync_reason=factor_sync_reason,
            force_current_master_refresh=force_current_master_refresh,
            current_master_refresh_scopes=current_master_refresh_scopes,
        )

    def get_top_affected_stocks(self, gaps: List[DataGapInfo], limit: int = 10) -> List[Dict[str, Any]]:
        from quote_maintenance.gap_repair_service import GapRepairService
        return GapRepairService.get_top_affected_stocks(gaps, limit=limit)


# 全局标准数据管理器实例
data_manager = DataManager()
