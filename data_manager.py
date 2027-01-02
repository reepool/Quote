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


COMPAT_SUNSET_REGISTRY: Dict[str, Tuple[str, ...]] = {
    "industry_read_service": ("_build_empty_industry_response", "_build_manual_override_suggestion", "_classify_official_override_review_status", "_configured_official_mapping_overrides", "_enrich_unmapped_backlog_item", "_get_research_industry_index_benchmark_for_membership", "_industry_index_analysis_field_units", "_official_mapping_backlog_review_config", "_require_research_industry_standard_config", "get_research_industry", "get_research_industry_as_of", "get_research_industry_index_analysis_latest", "get_research_industry_index_analysis_latest_by_taxonomy", "get_research_industry_standard_coverage_gaps", "get_research_industry_standard_readiness", "get_research_official_industry_code_mapping", "get_research_official_mapping_override_review", "get_research_risk_free_rate", "list_research_industry_component_sets", "list_research_industry_index_analysis", "list_research_industry_taxonomy", "list_research_official_industry_code_mappings", "list_research_official_mapping_override_candidates", "list_research_risk_free_rate_series", "list_research_unmapped_official_industry_code_backlog",),
    "financial_read_service": ("_build_empty_financial_statements_response", "_build_empty_financial_summary_response", "_build_empty_shareholder_response", "_build_financial_statements_service_layer_response", "_financial_statement_service_layer_config", "_financial_statement_service_layers_have_data", "_fiscal_quarter_from_report_period", "_fiscal_year_from_report_period", "_flatten_financial_service_layer_facts", "_get_research_financial_statement_service_layers", "_latest_remote_extension_report_period", "_require_research_shareholders_config", "_resolve_research_financial_statement_profile", "_run_financial_storage_call", "get_research_financial_statements", "get_research_financial_statements_history", "get_research_financial_statements_readiness", "get_research_financial_summary", "get_research_industry_memberships_as_of", "get_research_metadata_readiness", "get_research_shareholder_readiness", "get_research_shareholders", "get_research_technical_cache_readiness", "get_research_valuation_readiness",),
    "company_and_analytics_read_service": ("_apply_research_adjustment", "_attach_research_beta_window_stability_flags", "_build_empty_analyst_coverage_response", "_build_empty_company_overview_response", "_build_empty_company_profile_response", "_build_empty_reports_response", "_build_empty_sentiment_events_response", "_count_research_target_instruments_by_exchange", "_dedupe_research_beta_benchmarks", "_empty_placeholder_timestamps", "_get_research_beta_benchmark_quotes", "_get_research_instrument_info", "_is_research_target_instrument", "_list_research_target_instrument_ids_by_exchange", "_load_research_storage_state", "_lookup_research_beta_industry_index_code_by_name", "_module_allows_optional_empty_exchange", "_normalize_research_adjustment", "_research_beta_result_to_dict", "_resolve_research_beta_benchmarks", "_resolve_research_beta_board_benchmark", "_resolve_research_beta_industry_benchmark", "get_research_analyst_coverage", "get_research_beta", "get_research_business_profile_review_queue", "get_research_company_business_profile", "get_research_company_business_profile_history", "get_research_company_commodity_exposures", "get_research_company_overview", "get_research_company_profile", "get_research_reports", "get_research_risk", "get_research_sentiment_events", "get_research_technical_indicators", "get_research_technical_summary",),
    "dcf_context_assembler": ("_broker_risk_control_fact_is_current_eligible", "_dcf_futures_industry_mapping_candidates", "_dcf_mapping_strength", "_enrich_dcf_bundle_with_broker_risk_control_facts", "_enrich_dcf_bundle_with_local_shares", "_find_financial_source_manifest", "_get_dcf_futures_cycle_context", "_get_dcf_fx_context", "_get_dcf_industry_membership", "_get_dcf_risk_free_rate_context", "_get_dcf_special_commodity_context", "_load_futures_exposure_mappings_for_dcf", "_normalize_dcf_historical_industry_membership", "_resolve_business_profile_context", "_select_latest_broker_risk_control_fact", "get_local_futures_cycle_inputs_for_dcf",),
    "dcf_orchestration_service": ("_build_dcf_run_cache_key", "_dcf_cache_config", "_dcf_run_cache_summary", "_get_dcf_run_cache", "_stable_hash", "_store_dcf_run_cache", "_trim_dcf_run_cache", "get_research_dcf_assumptions", "get_research_dcf_input_gaps", "get_research_dcf_model_profiles", "get_research_dcf_readiness", "get_research_dcf_valuation", "get_research_dcf_workbook_artifact", "get_research_relative_valuation", "get_research_valuation_history", "get_research_valuation_percentile", "refresh_research_dcf_assumptions",),
    "announcement_asset_orchestration_service": ("_announcement_asset_bounded_config", "_announcement_asset_master_refresh_evidence", "_announcement_asset_timestamp", "_bind_announcement_asset_routes", "_get_announcement_asset_access", "_get_announcement_asset_scheduler_commands", "_materialize_announcement_asset_universe", "_produce_announcement_asset_listed_security_census", "_refresh_announcement_asset_listed_security_census", "_refresh_announcement_asset_master_data", "_run_announcement_asset_operation", "_start_and_execute_announcement_asset_job", "cancel_shared_annual_report_asset_request", "ensure_shared_annual_report", "get_shared_annual_report_asset", "get_shared_annual_report_asset_request", "get_shared_annual_report_content", "get_shared_annual_report_exact_observation_content", "get_shared_annual_report_readiness", "list_shared_annual_report_assets", "resume_shared_annual_report_pending_work", "run_annual_report_asset_daily_update", "run_annual_report_asset_latest_backfill",),
    "industry_orchestration_service": ("_build_index_analysis_chunked_result", "_iter_backfill_date_chunks", "_parse_backfill_date", "_run_industry_index_analysis_backfill_chunked", "rebuild_official_industry_standard", "run_industry_index_analysis_backfill", "run_industry_index_analysis_sync", "run_industry_official_mapping_refresh", "run_industry_shadow_sync", "run_industry_standard_gap_fill_sync", "run_industry_standard_sync", "sync_risk_free_rate",),
    "financial_orchestration_service": ("run_analyst_forecast_shadow_sync", "run_broker_risk_control_incremental_sync", "run_financial_disclosure_incremental_sync", "run_financial_disclosure_reconciliation_sync", "run_financial_l1_full_import", "run_financial_statements_shadow_sync", "run_financial_summary_shadow_sync", "run_research_report_shadow_sync", "run_risk_snapshot_rebuild", "run_sentiment_event_shadow_sync", "run_shareholder_incremental_sync", "run_shareholder_shadow_sync", "run_technical_snapshot_refresh", "run_valuation_history_rebuild", "run_valuation_input_sync",),
    "futures_orchestration_service": ("get_research_company_futures_exposure", "get_research_futures_calendar", "get_research_futures_calendar_evidence", "get_research_futures_contract_prices", "get_research_futures_contracts", "get_research_futures_cycle_diagnostics", "get_research_futures_default_prices", "get_research_futures_dictionary", "get_research_futures_instrument_detail", "get_research_futures_instruments", "get_research_futures_mapping", "get_research_futures_prices", "get_research_futures_readiness", "get_research_futures_series", "get_research_futures_source_manifests", "get_research_futures_spread_values", "get_research_futures_spreads", "get_research_futures_target_dates", "get_research_futures_trading_day_governance", "recompute_futures_spreads", "refresh_futures_cycle_diagnostics", "run_futures_market_data_sync", "run_futures_master_discovery_governance", "run_futures_master_governance", "run_futures_official_calendar_backfill", "run_futures_trading_day_governance",),
    "fx_and_commodity_orchestration_service": ("convert_research_fx_rate", "get_research_fx_dictionary", "get_research_fx_index_observations", "get_research_fx_indices", "get_research_fx_rates", "get_research_fx_readiness", "get_research_fx_series", "get_special_commodity_diagnostics", "get_special_commodity_dictionary", "get_special_commodity_indicators", "get_special_commodity_observations", "get_special_commodity_policy_candidates", "get_special_commodity_policy_events", "get_special_commodity_series", "get_special_commodity_series_candidates", "get_special_commodity_source_documents", "review_special_commodity_policy_candidate", "run_fx_calendar_governance", "run_fx_derivation_sync", "run_fx_master_sync", "run_fx_quality_check", "run_fx_rate_backfill", "run_fx_rate_sync", "run_special_commodity_calendar_governance", "run_special_commodity_master_sync", "run_special_commodity_policy_discovery", "run_special_commodity_price_sync", "run_special_commodity_series_catalog_sync",),
    "instrument_master_service": ("_announcement_local_date", "_attach_instrument_master_governance", "_bounded_samples", "_build_a_share_stock_discrepancy_rows", "_build_a_share_stock_metadata_rows", "_build_fresh_master_governance_result", "_build_master_governance_orchestrator", "_build_master_governance_requirements", "_classify_bse_delisting_title", "_date_from_any", "_date_text", "_ensure_research_job_instrument_master_governance", "_get_instrument_master_force_refresh_job_names", "_get_instrument_master_governance_config", "_get_instrument_master_snapshot", "_get_instrument_master_sync_config", "_get_master_governance_config", "_infer_stock_source_authority", "_load_a_share_terminal_announcements", "_maybe_sync_instrument_master_before_daily_update", "_normalize_cninfo_title", "_parse_master_updated_at", "_resolve_a_share_previous_trading_day", "_resolve_master_governance_exchanges", "_summarize_instrument_source_usage", "_validate_instrument_master_with_pytdx", "ensure_instrument_master_fresh", "run_master_governance", "run_master_governance_for_job", "sync_instrument_master",),
    "index_master_service": ("_apply_index_master_admission_rules", "_build_index_metadata_rows", "_classify_index_duplicate_group", "_csindex_has_active_admission", "_filter_index_rows_colliding_with_stock_ids", "_get_existing_quote_instrument_ids", "_get_index_master_governance_config", "_get_index_master_snapshot", "_get_nested_mapping_value", "_is_metadata_only_index_master_row", "_is_quote_capable_index_master_row", "_select_preferred_quote_variant", "sync_index_master",),
    "hkex_master_service": ("_attach_hkex_local_expected_resume_dates", "_build_hkex_metadata_rows", "_fetch_hkex_instrument_master_sources", "_filter_hkex_safe_write_rows", "_get_hkex_instrument_master_sync_config", "_get_hkex_local_master_rows", "_get_hkex_manual_review_path", "_get_hkex_quote_availability_rows", "_load_hkex_manual_review_entries", "_merge_hkex_official_active_rows", "_read_hkex_master_binary_file", "_read_hkex_master_file", "_scan_hkex_trading_status_announcements", "_unwrap_hkex_trading_status_scan", "append_hkex_manual_review_evidence", "get_hkex_manual_review_evidence", "resolve_hkex_current_universe", "sync_hkex_instrument_master",),
    "delisted_quote_backfill_service": ("get_delisted_a_share_quote_backfill_coverage", "run_delisted_a_share_quote_backfill",),
}

class DataManager:
    """标准数据管理器"""

    def __init__(self):
        self.config = config_manager
        self.research_config = self.config.get_research_config()
        self.telegram_enabled = self.config.get_settings().telegram.enabled
        self.data_config = self.config.get("data_config", {}) or {}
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
        self.telegram_enabled = self.config.get_settings().telegram.enabled
        self.data_config = self.config.get("data_config", {}) or {}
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

    @staticmethod
    def _dm_overrides(target: Any, keys: Sequence[str]) -> Dict[str, Any]:
        """Collect instance-level monkeypatch overrides (never class forwarders)."""
        inst = getattr(target, "__dict__", {})
        hooks: Dict[str, Any] = {}
        for hk in keys:
            if hk in inst and callable(inst[hk]):
                hooks[hk] = inst[hk]
            elif f"_{hk}" in inst and callable(inst[f"_{hk}"]):
                hooks[hk] = inst[f"_{hk}"]
        return hooks

    @staticmethod
    def _resolve_dm_service(target: Any, prop_name: str) -> Any:
        return getattr(target, prop_name) if isinstance(target, DataManager) else getattr(DataManager, prop_name).fget(target)

    @staticmethod
    def _dm_self_hook(target: Any, name: str) -> Any:
        fn = getattr(target, name, None)
        if callable(fn):
            return fn
        raw = inspect.getattr_static(DataManager, name, None)
        if isinstance(raw, staticmethod):
            return raw.__func__
        cls_fn = getattr(DataManager, name, None)
        return (lambda *a, **kw: cls_fn(target, *a, **kw)) if callable(cls_fn) else None

    @staticmethod
    def _sync_announcement_state_in(target: Any, svc: Any) -> None:
        inst = getattr(target, "__dict__", {})
        for attr in (
            "_announcement_asset_access", "_announcement_asset_access_signature",
            "_announcement_asset_scheduler_commands", "_announcement_asset_scheduler_commands_signature",
        ):
            if attr in inst:
                setattr(svc, attr, inst[attr])

    @staticmethod
    def _sync_announcement_state_out(target: Any, svc: Any) -> None:
        for attr in (
            "_announcement_asset_access", "_announcement_asset_access_signature",
            "_announcement_asset_scheduler_commands", "_announcement_asset_scheduler_commands_signature",
        ):
            setattr(target, attr, getattr(svc, attr, None))

    @property
    def industry_read_service(self):
        """Lazy IndustryReadService wired to live storage & instance-only overrides."""
        from research.industry_read_service import IndustryReadService
        hooks = DataManager._dm_overrides(self, (
            "build_empty_industry_response", "classify_official_override_review_status",
            "configured_official_mapping_overrides", "count_research_target_instruments_by_exchange",
            "enrich_unmapped_backlog_item", "get_research_instrument_info",
            "get_research_official_mapping_override_review", "industry_index_analysis_field_units",
            "is_research_target_instrument", "list_research_official_mapping_override_candidates",
            "list_research_target_instrument_ids_by_exchange", "list_research_unmapped_official_industry_code_backlog",
            "load_research_storage_state", "module_allows_optional_empty_exchange",
            "official_mapping_backlog_review_config", "require_research_industry_standard_config",
            "require_research_storage",
        ))
        hooks.setdefault("require_research_storage", DataManager._dm_self_hook(self, "_require_research_storage"))
        for nm in (
            "is_research_target_instrument", "get_research_instrument_info",
            "list_research_target_instrument_ids_by_exchange", "count_research_target_instruments_by_exchange",
            "module_allows_optional_empty_exchange", "load_research_storage_state",
        ):
            hooks.setdefault(nm, getattr(DataManager._resolve_dm_service(self, "company_and_analytics_read_service"), f"_{nm}"))
        return IndustryReadService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def financial_read_service(self):
        """Lazy FinancialReadService wired to live storage & instance-only overrides."""
        from research.financial_read_service import FinancialReadService
        hooks = DataManager._dm_overrides(self, (
            "build_empty_financial_statements_response", "build_empty_financial_summary_response",
            "build_empty_shareholder_response", "build_financial_statements_service_layer_response",
            "count_research_target_instruments_by_exchange", "empty_placeholder_timestamps",
            "financial_statement_service_layer_config", "financial_statement_service_layers_have_data",
            "get_research_financial_statement_service_layers", "get_research_financial_statements_readiness",
            "get_research_industry_standard_readiness", "get_research_instrument_info",
            "is_research_target_instrument", "list_research_target_instrument_ids_by_exchange",
            "load_research_storage_state", "module_allows_optional_empty_exchange",
            "normalize_research_adjustment", "require_research_shareholders_config",
            "require_research_storage", "resolve_research_financial_statement_profile",
            "run_financial_storage_call",
        ))
        hooks.setdefault("require_research_storage", DataManager._dm_self_hook(self, "_require_research_storage"))
        hooks.setdefault("get_research_industry_standard_readiness", lambda *a, **kw: DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_standard_readiness(*a, **kw))
        for nm in (
            "is_research_target_instrument", "get_research_instrument_info",
            "list_research_target_instrument_ids_by_exchange", "count_research_target_instruments_by_exchange",
            "module_allows_optional_empty_exchange", "load_research_storage_state",
            "empty_placeholder_timestamps", "normalize_research_adjustment",
        ):
            hooks.setdefault(nm, getattr(DataManager._resolve_dm_service(self, "company_and_analytics_read_service"), f"_{nm}"))
        return FinancialReadService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def company_and_analytics_read_service(self):
        """Lazy CompanyAndAnalyticsReadService wired to live storage & instance-only overrides."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        hooks = DataManager._dm_overrides(self, (
            "apply_research_adjustment", "attach_research_beta_window_stability_flags",
            "build_empty_analyst_coverage_response", "build_empty_company_overview_response",
            "build_empty_company_profile_response", "build_empty_financial_statements_response",
            "build_empty_financial_summary_response", "build_empty_industry_response",
            "build_empty_reports_response", "build_empty_sentiment_events_response",
            "build_empty_shareholder_response", "count_research_target_instruments_by_exchange",
            "empty_placeholder_timestamps", "get_announcement_asset_access",
            "get_cached_adjustment_factors", "get_dcf_industry_membership",
            "get_research_beta_benchmark_quotes", "get_research_company_business_profile",
            "get_research_instrument_info", "is_research_target_instrument",
            "list_research_target_instrument_ids_by_exchange", "lookup_research_beta_industry_index_code_by_name",
            "module_allows_optional_empty_exchange", "normalize_research_adjustment",
            "optional_research_storage", "require_research_storage",
            "research_beta_result_to_dict", "resolve_business_profile_context",
            "resolve_research_beta_benchmarks", "resolve_research_beta_board_benchmark",
            "resolve_research_beta_industry_benchmark",
        ))
        hooks.setdefault("require_research_storage", DataManager._dm_self_hook(self, "_require_research_storage"))
        hooks.setdefault("build_empty_industry_response", lambda *a, **kw: DataManager._resolve_dm_service(self, "industry_read_service")._build_empty_industry_response(*a, **kw))
        for nm in ("build_empty_financial_summary_response", "build_empty_financial_statements_response", "build_empty_shareholder_response"):
            hooks.setdefault(nm, lambda *a, _nm=nm, **kw: getattr(DataManager._resolve_dm_service(self, "financial_read_service"), f"_{_nm}")(*a, **kw))
        hooks.setdefault("get_announcement_asset_access", lambda **kw: DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")._get_announcement_asset_access(**kw))
        hooks.setdefault("get_dcf_industry_membership", lambda *a, **kw: DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_industry_membership(*a, **kw))
        hooks.setdefault("resolve_business_profile_context", lambda *a, **kw: DataManager._resolve_dm_service(self, "dcf_context_assembler")._resolve_business_profile_context(*a, **kw))
        inst = getattr(self, "__dict__", {})
        ca_reader = inst.get("get_cached_adjustment_factors") or (lambda iid: DataManager._resolve_dm_service(self, "corporate_action_read_service").get_cached_adjustment_factors(iid))
        hooks.setdefault("get_cached_adjustment_factors", ca_reader)
        return CompanyAndAnalyticsReadService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            data_config=getattr(self, "data_config", None) or {},
            adjustment_factor_reader=ca_reader,
            hooks=hooks,
        )

    @property
    def dcf_context_assembler(self):
        """Lazy DcfContextAssembler wired to domain storage providers & instance-only overrides."""
        from research.dcf_context_assembler import DcfContextAssembler
        hooks = DataManager._dm_overrides(self, (
            "_broker_risk_control_fact_is_current_eligible", "_dcf_futures_industry_mapping_candidates",
            "_dcf_mapping_strength", "_find_financial_source_manifest",
            "_load_futures_exposure_mappings_for_dcf", "_normalize_dcf_historical_industry_membership",
            "_select_latest_broker_risk_control_fact", "get_announcement_asset_access",
            "get_local_futures_cycle_inputs_for_dcf", "run_financial_storage_call",
            "require_research_storage", "require_futures_storage", "require_fx_storage",
            "require_special_commodity_storage", "stable_hash", "to_thread",
        ))
        hooks.setdefault("get_announcement_asset_access", lambda **kw: DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")._get_announcement_asset_access(**kw))
        hooks.setdefault("run_financial_storage_call", lambda *a, **kw: DataManager._resolve_dm_service(self, "financial_read_service")._run_financial_storage_call(*a, **kw))
        return DcfContextAssembler(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            futures_storage_provider=lambda: getattr(self, "futures_storage", None),
            fx_storage_provider=lambda: getattr(self, "fx_storage", None),
            special_commodity_storage_provider=lambda: getattr(self, "special_commodity_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def dcf_orchestration_service(self):
        """Lazy DcfOrchestrationService sharing _dcf_run_cache by reference."""
        from research.dcf_orchestration_service import DcfOrchestrationService
        inst = getattr(self, "__dict__", {})
        cache = inst.setdefault("_dcf_run_cache", {})
        hooks = DataManager._dm_overrides(self, (
            "_build_dcf_run_cache_key", "_dcf_cache_config", "_dcf_run_cache_summary",
            "_enrich_dcf_bundle_with_broker_risk_control_facts", "_enrich_dcf_bundle_with_local_shares",
            "_get_dcf_futures_cycle_context", "_get_dcf_fx_context", "_get_dcf_industry_membership",
            "_get_dcf_risk_free_rate_context", "_get_dcf_run_cache", "_get_dcf_special_commodity_context",
            "_resolve_business_profile_context", "_stable_hash", "_store_dcf_run_cache",
            "_trim_dcf_run_cache", "get_research_beta",
            "get_research_industry_index_benchmark_for_membership", "require_research_storage",
            "run_financial_storage_call", "to_thread",
        ))
        hooks.setdefault("require_research_storage", DataManager._dm_self_hook(self, "_require_research_storage"))
        hooks.setdefault("run_financial_storage_call", lambda *a, **kw: DataManager._resolve_dm_service(self, "financial_read_service")._run_financial_storage_call(*a, **kw))
        hooks.setdefault("get_research_beta", lambda *a, **kw: DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_beta(*a, **kw))
        hooks.setdefault("get_research_industry_index_benchmark_for_membership", lambda *a, **kw: DataManager._resolve_dm_service(self, "industry_read_service")._get_research_industry_index_benchmark_for_membership(*a, **kw))
        return DcfOrchestrationService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            context_assembler=DataManager._resolve_dm_service(self, "dcf_context_assembler"),
            dcf_run_cache=cache,
            hooks=hooks,
        )

    @property
    def announcement_asset_orchestration_service(self):
        """Lazy AnnouncementAssetOrchestrationService synchronized with DataManager state."""
        from research.announcement_asset_orchestration import AnnouncementAssetOrchestrationService
        inst = getattr(self, "__dict__", {})
        hooks = DataManager._dm_overrides(self, (
            "_announcement_asset_bounded_config", "_announcement_asset_master_refresh_evidence",
            "_announcement_asset_timestamp", "_bind_announcement_asset_routes",
            "_get_announcement_asset_access", "_get_announcement_asset_scheduler_commands",
            "_materialize_announcement_asset_universe", "_produce_announcement_asset_listed_security_census",
            "_refresh_announcement_asset_listed_security_census", "_refresh_announcement_asset_master_data",
            "_run_announcement_asset_operation", "_start_and_execute_announcement_asset_job",
            "build_official_announcement_acquisition_service", "run_master_governance", "to_thread",
        ))
        hooks.setdefault("run_master_governance", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service").run_master_governance(*a, **kw))
        svc = AnnouncementAssetOrchestrationService(
            getattr(self, "db_ops", None),
            config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {},
            research_config=getattr(self, "research_config", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            official_announcement_service_builder=inst.get("_build_official_announcement_acquisition_service") or getattr(self, "_build_official_announcement_acquisition_service", None),
            hooks=hooks,
            on_state_changed=lambda s: DataManager._sync_announcement_state_out(self, s),
        )
        DataManager._sync_announcement_state_in(self, svc)
        return svc

    @property
    def industry_orchestration_service(self):
        """Lazy IndustryOrchestrationService wired to live storage & instance-only overrides."""
        from research.industry_orchestration_service import IndustryOrchestrationService
        hooks = DataManager._dm_overrides(self, (
            "_attach_instrument_master_governance", "_ensure_research_job_instrument_master_governance",
            "_require_research_storage", "_run_industry_index_analysis_backfill_chunked",
            "get_research_industry_standard_coverage_gaps", "get_research_industry_standard_readiness",
            "rebuild_official_industry_standard_manager", "run_industry_index_analysis_backfill",
            "run_industry_standard_sync",
        ))
        hooks.setdefault("_require_research_storage", DataManager._dm_self_hook(self, "_require_research_storage"))
        hooks.setdefault("_attach_instrument_master_governance", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._attach_instrument_master_governance(*a, **kw))
        hooks.setdefault("_ensure_research_job_instrument_master_governance", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._ensure_research_job_instrument_master_governance(*a, **kw))
        hooks.setdefault("get_research_industry_standard_coverage_gaps", lambda *a, **kw: DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_standard_coverage_gaps(*a, **kw))
        hooks.setdefault("get_research_industry_standard_readiness", lambda *a, **kw: DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_standard_readiness(*a, **kw))
        return IndustryOrchestrationService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def financial_orchestration_service(self):
        """Lazy FinancialOrchestrationService wired to live storage & instance-only overrides."""
        from research.financial_orchestration_service import FinancialOrchestrationService
        hooks = DataManager._dm_overrides(self, (
            "_apply_research_adjustment", "_attach_instrument_master_governance",
            "_ensure_research_job_instrument_master_governance", "_get_announcement_asset_access",
            "_normalize_research_adjustment",
        ))
        hooks.setdefault("_attach_instrument_master_governance", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._attach_instrument_master_governance(*a, **kw))
        hooks.setdefault("_ensure_research_job_instrument_master_governance", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._ensure_research_job_instrument_master_governance(*a, **kw))
        hooks.setdefault("_get_announcement_asset_access", lambda *a, **kw: DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")._get_announcement_asset_access(*a, **kw))
        hooks.setdefault("_apply_research_adjustment", lambda *a, **kw: DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._apply_research_adjustment(*a, **kw))
        hooks.setdefault("_normalize_research_adjustment", lambda *a, **kw: DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._normalize_research_adjustment(*a, **kw))
        return FinancialOrchestrationService(
            getattr(self, "db_ops", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            data_config=getattr(self, "data_config", None),
            hooks=hooks,
        )

    @property
    def futures_orchestration_service(self):
        """Lazy FuturesOrchestrationService wired to live futures storage & overrides."""
        from research.futures_orchestration_service import FuturesOrchestrationService
        hooks = DataManager._dm_overrides(self, (
            "_initialize_futures_storage", "_load_futures_exposure_mappings_for_dcf",
            "_require_futures_storage",
        ))
        hooks.setdefault("_initialize_futures_storage", DataManager._dm_self_hook(self, "_initialize_futures_storage"))
        hooks.setdefault("_require_futures_storage", DataManager._dm_self_hook(self, "_require_futures_storage"))
        hooks.setdefault("_load_futures_exposure_mappings_for_dcf", lambda *a, **kw: DataManager._resolve_dm_service(self, "dcf_context_assembler")._load_futures_exposure_mappings_for_dcf(*a, **kw))
        return FuturesOrchestrationService(
            getattr(self, "db_ops", None),
            futures_storage_provider=lambda: getattr(self, "futures_storage", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def fx_and_commodity_orchestration_service(self):
        """Lazy FxAndCommodityOrchestrationService wired to FX & commodity storage."""
        from research.fx_and_commodity_orchestration_service import FxAndCommodityOrchestrationService
        hooks = DataManager._dm_overrides(self, (
            "_initialize_fx_storage", "_initialize_special_commodity_storage",
            "_require_fx_storage", "_require_special_commodity_storage", "run_fx_rate_sync",
        ))
        hooks.setdefault("_initialize_fx_storage", DataManager._dm_self_hook(self, "_initialize_fx_storage"))
        hooks.setdefault("_initialize_special_commodity_storage", DataManager._dm_self_hook(self, "_initialize_special_commodity_storage"))
        hooks.setdefault("_require_fx_storage", DataManager._dm_self_hook(self, "_require_fx_storage"))
        hooks.setdefault("_require_special_commodity_storage", DataManager._dm_self_hook(self, "_require_special_commodity_storage"))
        return FxAndCommodityOrchestrationService(
            getattr(self, "db_ops", None),
            fx_storage_provider=lambda: getattr(self, "fx_storage", None),
            special_commodity_storage_provider=lambda: getattr(self, "special_commodity_storage", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def delisted_quote_backfill_service(self):
        """Lazy DelistedQuoteBackfillService wired to live source_factory & overrides."""
        from quote_maintenance.delisted_quote_backfill_service import DelistedQuoteBackfillService
        hooks = DataManager._dm_overrides(self, ("_gate_and_save_daily_quotes",))
        hooks.setdefault("_gate_and_save_daily_quotes", DataManager._dm_self_hook(self, "_gate_and_save_daily_quotes"))
        return DelistedQuoteBackfillService(
            getattr(self, "db_ops", None),
            source_factory=getattr(self, "source_factory", None),
            source_factory_provider=lambda: getattr(self, "source_factory", None),
            hooks=hooks,
        )

    @property
    def index_master_service(self):
        """Lazy IndexMasterService wired to live source_factory & instance-only overrides."""
        from quote_maintenance.index_master_service import IndexMasterService
        hooks = DataManager._dm_overrides(self, (
            "_apply_index_master_admission_rules", "_build_index_metadata_rows",
            "_classify_index_duplicate_group", "_csindex_has_active_admission",
            "_date_from_any", "_date_text", "_filter_index_rows_colliding_with_stock_ids",
            "_get_existing_quote_instrument_ids", "_get_index_master_governance_config",
            "_get_index_master_snapshot", "_is_metadata_only_index_master_row",
            "_is_quote_capable_index_master_row",
        ))
        return IndexMasterService(
            getattr(self, "db_ops", None),
            source_factory=getattr(self, "source_factory", None),
            source_factory_provider=lambda: getattr(self, "source_factory", None),
            config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {},
            hooks=hooks,
        )

    @property
    def hkex_master_service(self):
        """Lazy HkexMasterService wired to live source_factory & instance-only overrides."""
        from quote_maintenance.hkex_master_service import HkexMasterService
        hooks = DataManager._dm_overrides(self, (
            "_attach_hkex_local_expected_resume_dates", "_build_hkex_metadata_rows",
            "_build_official_announcement_acquisition_service", "_fetch_hkex_instrument_master_sources",
            "_filter_hkex_safe_write_rows", "_get_hkex_instrument_master_sync_config",
            "_get_hkex_local_master_rows", "_get_hkex_manual_review_path",
            "_get_hkex_quote_availability_rows", "_get_instrument_master_snapshot",
            "_load_hkex_manual_review_entries", "_merge_hkex_official_active_rows",
            "_parse_master_updated_at", "_read_hkex_master_binary_file",
            "_read_hkex_master_file", "_scan_hkex_trading_status_announcements",
            "run_master_governance_for_job",
        ))
        hooks.setdefault("_build_official_announcement_acquisition_service", DataManager._dm_self_hook(self, "_build_official_announcement_acquisition_service"))
        hooks.setdefault("_get_instrument_master_snapshot", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._get_instrument_master_snapshot(*a, **kw))
        hooks.setdefault("_parse_master_updated_at", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service")._parse_master_updated_at(*a, **kw))
        hooks.setdefault("run_master_governance_for_job", lambda *a, **kw: DataManager._resolve_dm_service(self, "instrument_master_service").run_master_governance_for_job(*a, **kw))
        return HkexMasterService(
            getattr(self, "db_ops", None),
            source_factory=getattr(self, "source_factory", None),
            source_factory_provider=lambda: getattr(self, "source_factory", None),
            config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {},
            research_config=getattr(self, "research_config", None),
            hooks=hooks,
        )

    @property
    def instrument_master_service(self):
        """Lazy InstrumentMasterService with policy_host=self for master policy compatibility."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        hooks = DataManager._dm_overrides(self, (
            "_build_fresh_master_governance_result", "_build_master_governance_orchestrator",
            "_build_master_governance_requirements", "_build_official_announcement_acquisition_service",
            "_coerce_date", "_get_hkex_instrument_master_sync_config", "_get_index_master_governance_config",
            "_get_instrument_master_force_refresh_job_names", "_get_instrument_master_governance_config",
            "_get_instrument_master_snapshot", "_get_instrument_master_sync_config", "_get_master_governance_config",
            "_load_a_share_terminal_announcements", "_parse_master_updated_at",
            "_resolve_master_governance_exchanges", "_validate_instrument_master_with_pytdx",
            "run_master_governance", "run_master_governance_for_job",
            "sync_hkex_instrument_master", "sync_index_master", "sync_instrument_master",
        ))
        hooks.setdefault("_build_official_announcement_acquisition_service", DataManager._dm_self_hook(self, "_build_official_announcement_acquisition_service"))
        hooks.setdefault("_coerce_date", DataManager._dm_self_hook(self, "_coerce_date"))
        hooks.setdefault("sync_index_master", lambda *a, **kw: DataManager._resolve_dm_service(self, "index_master_service").sync_index_master(*a, **kw))
        hooks.setdefault("sync_hkex_instrument_master", lambda *a, **kw: DataManager._resolve_dm_service(self, "hkex_master_service").sync_hkex_instrument_master(*a, **kw))
        return InstrumentMasterService(
            getattr(self, "db_ops", None),
            source_factory=getattr(self, "source_factory", None),
            source_factory_provider=lambda: getattr(self, "source_factory", None),
            config=getattr(self, "config", None),
            data_config=getattr(self, "data_config", None) or {},
            research_config=getattr(self, "research_config", None),
            research_storage_provider=lambda: getattr(self, "research_storage", None),
            policy_host=self,
            delisted_backfill_service=DataManager._resolve_dm_service(self, "delisted_quote_backfill_service"),
            hooks=hooks,
        )



    def _get_announcement_asset_access(self, *, initialize_schema: bool=False):
        """Thin forwarder -> ``announcement_asset_orchestration_service._get_announcement_asset_access`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._get_announcement_asset_access(initialize_schema=initialize_schema)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    @staticmethod
    def _bind_announcement_asset_routes(acquisition_service: Any, config: Any):
        """Thin forwarder -> ``announcement_asset_orchestration_service._bind_announcement_asset_routes`` (Stage 4B sunset)."""
        from research.announcement_asset_orchestration import AnnouncementAssetOrchestrationService
        return AnnouncementAssetOrchestrationService._bind_announcement_asset_routes(acquisition_service, config)

    def _get_announcement_asset_scheduler_commands(self, *, initialize_schema: bool=False):
        """Thin forwarder -> ``announcement_asset_orchestration_service._get_announcement_asset_scheduler_commands`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._get_announcement_asset_scheduler_commands(initialize_schema=initialize_schema)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    @staticmethod
    def _announcement_asset_bounded_config(config: Any, operation: Any) -> Any:
        """Thin forwarder -> ``announcement_asset_orchestration_service._announcement_asset_bounded_config`` (Stage 4B sunset)."""
        from research.announcement_asset_orchestration import AnnouncementAssetOrchestrationService
        return AnnouncementAssetOrchestrationService._announcement_asset_bounded_config(config, operation)

    @staticmethod
    def _announcement_asset_timestamp(value: Any) -> Optional[str]:
        """Thin forwarder -> ``announcement_asset_orchestration_service._announcement_asset_timestamp`` (Stage 4B sunset)."""
        from research.announcement_asset_orchestration import AnnouncementAssetOrchestrationService
        return AnnouncementAssetOrchestrationService._announcement_asset_timestamp(value)

    @staticmethod
    def _announcement_asset_master_refresh_evidence(*, repository: Any, config: Any) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``announcement_asset_orchestration_service._announcement_asset_master_refresh_evidence`` (Stage 4B sunset)."""
        from research.announcement_asset_orchestration import AnnouncementAssetOrchestrationService
        return AnnouncementAssetOrchestrationService._announcement_asset_master_refresh_evidence(repository=repository, config=config)

    def _refresh_announcement_asset_master_data(self, *, repository: Any, config: Any, operation_id: str) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service._refresh_announcement_asset_master_data`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._refresh_announcement_asset_master_data(repository=repository, config=config, operation_id=operation_id)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    def _materialize_announcement_asset_universe(self, *, repository: Any, config: Any, snapshot_at: str):
        """Thin forwarder -> ``announcement_asset_orchestration_service._materialize_announcement_asset_universe`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._materialize_announcement_asset_universe(repository=repository, config=config, snapshot_at=snapshot_at)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def _produce_announcement_asset_listed_security_census(
        self, *, repository: Any, config: Any, snapshot_at: str, source: Any=None
    ):
        """Thin forwarder -> ``announcement_asset_orchestration_service._produce_announcement_asset_listed_security_census`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc._produce_announcement_asset_listed_security_census(repository=repository, config=config, snapshot_at=snapshot_at, source=source)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    def _refresh_announcement_asset_listed_security_census(self, *, repository: Any, config: Any, snapshot_at: str) -> None:
        """Thin forwarder -> ``announcement_asset_orchestration_service._refresh_announcement_asset_listed_security_census`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._refresh_announcement_asset_listed_security_census(repository=repository, config=config, snapshot_at=snapshot_at)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    def _run_announcement_asset_operation(self, operation: Any) -> Any:
        """Thin forwarder -> ``announcement_asset_orchestration_service._run_announcement_asset_operation`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return _svc._run_announcement_asset_operation(operation)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def _start_and_execute_announcement_asset_job(
        self, job_name: str, *, trigger_kind: str, scope: Optional[Mapping[str, Any]]=None,
        bounds: Optional[Mapping[str, int]]=None, action_flags: Optional[Mapping[str, bool]]=None,
        principal_id: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service._start_and_execute_announcement_asset_job`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc._start_and_execute_announcement_asset_job(job_name, trigger_kind=trigger_kind, scope=scope, bounds=bounds, action_flags=action_flags, principal_id=principal_id)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def run_annual_report_asset_latest_backfill(
        self, *, as_of: Optional[str]=None, bounds: Optional[Mapping[str, int]]=None,
        trigger_kind: str='manual', principal_id: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.run_annual_report_asset_latest_backfill`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.run_annual_report_asset_latest_backfill(as_of=as_of, bounds=bounds, trigger_kind=trigger_kind, principal_id=principal_id)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def run_annual_report_asset_daily_update(
        self, *, run_cutoff: Optional[str]=None, bounds: Optional[Mapping[str, int]]=None,
        trigger_kind: str='cron', expected_schedule: Optional[Mapping[str, Any]]=None,
        principal_id: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.run_annual_report_asset_daily_update`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.run_annual_report_asset_daily_update(run_cutoff=run_cutoff, bounds=bounds, trigger_kind=trigger_kind, expected_schedule=expected_schedule, principal_id=principal_id)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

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
        """Thin forwarder -> ``company_and_analytics_read_service._load_research_storage_state`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._load_research_storage_state(loader)

    def _require_research_industry_standard_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service._require_research_industry_standard_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "industry_read_service")._require_research_industry_standard_config()

    @staticmethod
    def _industry_index_analysis_field_units() -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service._industry_index_analysis_field_units`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._industry_index_analysis_field_units()

    @staticmethod
    def _is_research_target_instrument(instrument: Dict[str, Any]) -> bool:
        """Thin forwarder -> ``company_and_analytics_read_service._is_research_target_instrument`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._is_research_target_instrument(instrument)

    async def _list_research_target_instrument_ids_by_exchange(self, exchange: str) -> List[str]:
        """Thin forwarder -> ``company_and_analytics_read_service._list_research_target_instrument_ids_by_exchange`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._list_research_target_instrument_ids_by_exchange(exchange)

    async def _count_research_target_instruments_by_exchange(
        self, exchanges: List[str], *, excluded_exchanges: Optional[Set[str]]=None
    ) -> Tuple[Dict[str, int], int]:
        """Thin forwarder -> ``company_and_analytics_read_service._count_research_target_instruments_by_exchange`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._count_research_target_instruments_by_exchange(exchanges, excluded_exchanges=excluded_exchanges)

    def _require_research_shareholders_config(self, *, require_snapshot_api: bool=False) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._require_research_shareholders_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._require_research_shareholders_config(require_snapshot_api=require_snapshot_api)

    async def _get_research_instrument_info(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service._get_research_instrument_info`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._get_research_instrument_info(instrument_id)

    def _module_allows_optional_empty_exchange(self, module_name: str, exchange: Optional[str]) -> bool:
        """Thin forwarder -> ``company_and_analytics_read_service._module_allows_optional_empty_exchange`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._module_allows_optional_empty_exchange(module_name, exchange)

    @staticmethod
    def _empty_placeholder_timestamps() -> tuple[str, str, str]:
        """Thin forwarder -> ``company_and_analytics_read_service._empty_placeholder_timestamps`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._empty_placeholder_timestamps()

    def _build_empty_company_profile_response(self, instrument: Dict[str, Any], *, include_snapshot: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._build_empty_company_profile_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._build_empty_company_profile_response(instrument, include_snapshot=include_snapshot)

    def _build_empty_industry_response(self, instrument: Dict[str, Any], *, include_snapshot: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service._build_empty_industry_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "industry_read_service")._build_empty_industry_response(instrument, include_snapshot=include_snapshot)

    def _build_empty_financial_summary_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._build_empty_financial_summary_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._build_empty_financial_summary_response(instrument, include_snapshot=include_snapshot)

    def _build_empty_shareholder_response(self, instrument: Dict[str, Any], *, include_snapshot: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._build_empty_shareholder_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._build_empty_shareholder_response(instrument, include_snapshot=include_snapshot)

    def _build_empty_financial_statements_response(
        self, instrument: Dict[str, Any], *, include_statements: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._build_empty_financial_statements_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._build_empty_financial_statements_response(instrument, include_statements=include_statements)

    def _build_empty_analyst_coverage_response(self, instrument: Dict[str, Any], *, include_details: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._build_empty_analyst_coverage_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._build_empty_analyst_coverage_response(instrument, include_details=include_details)

    def _build_empty_reports_response(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._build_empty_reports_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._build_empty_reports_response(instrument)

    def _build_empty_sentiment_events_response(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._build_empty_sentiment_events_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._build_empty_sentiment_events_response(instrument)

    def _build_empty_company_overview_response(
        self, instrument: Dict[str, Any], *, include_profile_snapshot: bool,
        include_industry_snapshot: bool, include_financial_snapshot: bool
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._build_empty_company_overview_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._build_empty_company_overview_response(instrument, include_profile_snapshot=include_profile_snapshot, include_industry_snapshot=include_industry_snapshot, include_financial_snapshot=include_financial_snapshot)

    async def list_shared_annual_report_assets(
        self, *, instrument_id: Optional[str]=None, fiscal_year: Optional[int]=None,
        source: Optional[str]=None, source_announcement_id: Optional[str]=None,
        integrity: Optional[str]=None, acquisition_status: Optional[str]=None,
        effective_state: Optional[str]=None, asset_availability: Optional[str]=None, limit: int=100,
        offset: int=0
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.list_shared_annual_report_assets`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.list_shared_annual_report_assets(instrument_id=instrument_id, fiscal_year=fiscal_year, source=source, source_announcement_id=source_announcement_id, integrity=integrity, acquisition_status=acquisition_status, effective_state=effective_state, asset_availability=asset_availability, limit=limit, offset=offset)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_shared_annual_report_asset(
        self, instrument_id: str, *, fiscal_year: Optional[int]=None, knowledge_cutoff: Optional[str]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.get_shared_annual_report_asset`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.get_shared_annual_report_asset(instrument_id, fiscal_year=fiscal_year, knowledge_cutoff=knowledge_cutoff)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def ensure_shared_annual_report(self, request: Any) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.ensure_shared_annual_report`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.ensure_shared_annual_report(request)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_shared_annual_report_asset_request(self, asset_request_id: str, *, principal: str) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.get_shared_annual_report_asset_request`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.get_shared_annual_report_asset_request(asset_request_id, principal=principal)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def cancel_shared_annual_report_asset_request(self, asset_request_id: str, *, principal: str) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.cancel_shared_annual_report_asset_request`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.cancel_shared_annual_report_asset_request(asset_request_id, principal=principal)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_shared_annual_report_readiness(self, *, operator: bool=False) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.get_shared_annual_report_readiness`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.get_shared_annual_report_readiness(operator=operator)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_shared_annual_report_content(self, asset_id: str, *, audit_access: bool=False) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.get_shared_annual_report_content`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.get_shared_annual_report_content(asset_id, audit_access=audit_access)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_shared_annual_report_exact_observation_content(
        self, request: Any, *, authorized_internal: bool=False, audit_access: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.get_shared_annual_report_exact_observation_content`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.get_shared_annual_report_exact_observation_content(request, authorized_internal=authorized_internal, audit_access=audit_access)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def resume_shared_annual_report_pending_work(self, *, limit: int=100) -> Dict[str, Any]:
        """Thin forwarder -> ``announcement_asset_orchestration_service.resume_shared_annual_report_pending_work`` (Stage 4B sunset)."""
        _svc = DataManager._resolve_dm_service(self, "announcement_asset_orchestration_service")
        try:
            return await _svc.resume_shared_annual_report_pending_work(limit=limit)
        finally:
            DataManager._sync_announcement_state_out(self, _svc)

    async def get_research_company_profile(
        self, instrument_id: str, *, include_snapshot: bool=True, as_of_date: Optional[str]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_company_profile`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_company_profile(instrument_id, include_snapshot=include_snapshot, as_of_date=as_of_date)

    async def get_research_company_business_profile(
        self, instrument_id: str, *, as_of_date: Optional[str]=None, include_candidates: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_company_business_profile`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_company_business_profile(instrument_id, as_of_date=as_of_date, include_candidates=include_candidates)

    async def get_research_company_business_profile_history(self, instrument_id: str, *, limit: int=5000) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_company_business_profile_history`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_company_business_profile_history(instrument_id, limit=limit)

    async def get_research_company_commodity_exposures(
        self, instrument_id: str, *, as_of_date: Optional[str]=None, include_candidates: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_company_commodity_exposures`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_company_commodity_exposures(instrument_id, as_of_date=as_of_date, include_candidates=include_candidates)

    async def get_research_business_profile_review_queue(
        self, *, instrument_id: Optional[str]=None, record_type: Optional[str]=None, limit: int=200
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_business_profile_review_queue`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_business_profile_review_queue(instrument_id=instrument_id, record_type=record_type, limit=limit)

    async def run_industry_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def run_industry_standard_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        instrument_ids_by_exchange: Optional[Dict[str, List[str]]]=None, budget_mode: Optional[str]=None,
        allow_paid_proxy: Optional[bool]=None, force_component_refresh: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_standard_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_standard_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, instrument_ids_by_exchange=instrument_ids_by_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy, force_component_refresh=force_component_refresh)

    async def rebuild_official_industry_standard(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None, drop_existing: bool=True,
        drop_source_files: bool=False, force_refresh: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.rebuild_official_industry_standard`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").rebuild_official_industry_standard(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy, drop_existing=drop_existing, drop_source_files=drop_source_files, force_refresh=force_refresh)

    async def run_industry_index_analysis_sync(
        self, *, index_types: Optional[List[str]]=None, limit_per_type: Optional[int]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, latest_date: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_index_analysis_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_index_analysis_sync(index_types=index_types, limit_per_type=limit_per_type, start_date=start_date, end_date=end_date, latest_date=latest_date)

    async def run_industry_index_analysis_backfill(
        self, *, start_date: str, end_date: str, index_types: Optional[List[str]]=None,
        limit_per_type: Optional[int]=None, source: str='akshare', mode: str='direct',
        chunk_frequency: Optional[str]=None, split_index_types: bool=True, stop_on_error: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_index_analysis_backfill`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_index_analysis_backfill(start_date=start_date, end_date=end_date, index_types=index_types, limit_per_type=limit_per_type, source=source, mode=mode, chunk_frequency=chunk_frequency, split_index_types=split_index_types, stop_on_error=stop_on_error)

    async def _run_industry_index_analysis_backfill_chunked(
        self, *, start_date: str, end_date: str, index_types: Optional[List[str]],
        limit_per_type: Optional[int], source: str, mode: str, chunk_frequency: str,
        split_index_types: bool, stop_on_error: bool, index_cfg: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service._run_industry_index_analysis_backfill_chunked`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service")._run_industry_index_analysis_backfill_chunked(start_date=start_date, end_date=end_date, index_types=index_types, limit_per_type=limit_per_type, source=source, mode=mode, chunk_frequency=chunk_frequency, split_index_types=split_index_types, stop_on_error=stop_on_error, index_cfg=index_cfg)

    @staticmethod
    def _parse_backfill_date(value: str) -> date:
        """Thin forwarder -> ``industry_orchestration_service._parse_backfill_date`` (Stage 4B sunset)."""
        from research.industry_orchestration_service import IndustryOrchestrationService
        return IndustryOrchestrationService._parse_backfill_date(value)

    @staticmethod
    def _iter_backfill_date_chunks(start: date, end: date, frequency: str):
        """Thin forwarder -> ``industry_orchestration_service._iter_backfill_date_chunks`` (Stage 4B sunset)."""
        from research.industry_orchestration_service import IndustryOrchestrationService
        return IndustryOrchestrationService._iter_backfill_date_chunks(start, end, frequency)

    @staticmethod
    def _build_index_analysis_chunked_result(
        *, start: date, end: date, chunk_frequency: str, split_index_types: bool, source: str, mode: str,
        rows_written: int, chunks: List[Dict[str, Any]], failures: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service._build_index_analysis_chunked_result`` (Stage 4B sunset)."""
        from research.industry_orchestration_service import IndustryOrchestrationService
        return IndustryOrchestrationService._build_index_analysis_chunked_result(start=start, end=end, chunk_frequency=chunk_frequency, split_index_types=split_index_types, source=source, mode=mode, rows_written=rows_written, chunks=chunks, failures=failures)

    async def run_industry_official_mapping_refresh(
        self, *, exchanges: Optional[List[str]]=None, budget_mode: Optional[str]=None,
        allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_official_mapping_refresh`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_official_mapping_refresh(exchanges=exchanges, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def get_research_industry_standard_coverage_gaps(
        self, *, exchanges: Optional[List[str]]=None, taxonomy_system: Optional[str]=None,
        taxonomy_version: Optional[str]=None, missing_limit_per_exchange: Optional[int]=None,
        include_missing_instrument_ids: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.get_research_industry_standard_coverage_gaps`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_standard_coverage_gaps(exchanges=exchanges, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, missing_limit_per_exchange=missing_limit_per_exchange, include_missing_instrument_ids=include_missing_instrument_ids)

    async def run_industry_standard_gap_fill_sync(
        self, *, exchanges: Optional[List[str]]=None, taxonomy_system: Optional[str]=None,
        taxonomy_version: Optional[str]=None, missing_limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.run_industry_standard_gap_fill_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").run_industry_standard_gap_fill_sync(exchanges=exchanges, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, missing_limit_per_exchange=missing_limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def get_research_industry(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.get_research_industry`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry(instrument_id, include_snapshot=include_snapshot)

    async def get_research_industry_as_of(
        self, instrument_id: str, as_of_date: str, *, taxonomy_system: Optional[str]=None,
        include_snapshot: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.get_research_industry_as_of`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_as_of(instrument_id, as_of_date, taxonomy_system=taxonomy_system, include_snapshot=include_snapshot)

    async def get_research_risk_free_rate(
        self, series_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None, offset: int=0, order: str='asc'
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.get_research_risk_free_rate`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_risk_free_rate(series_id, start_date=start_date, end_date=end_date, limit=limit, offset=offset, order=order)

    async def list_research_risk_free_rate_series(self) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.list_research_risk_free_rate_series`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_risk_free_rate_series()

    async def sync_risk_free_rate(self, *, data_as_of: Optional[str]=None, include_multi_tenor: bool=False, lookback_days: int=30) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_orchestration_service.sync_risk_free_rate`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_orchestration_service").sync_risk_free_rate(data_as_of=data_as_of, include_multi_tenor=include_multi_tenor, lookback_days=lookback_days)

    async def list_research_industry_taxonomy(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        industry_level: Optional[int]=None, parent_code: Optional[str]=None,
        industry_code: Optional[str]=None, sw_index_code: Optional[str]=None, active_only: bool=True,
        limit: int=100, offset: int=0
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_industry_taxonomy`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_industry_taxonomy(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level, parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code, active_only=active_only, limit=limit, offset=offset)

    async def list_research_industry_component_sets(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        industry_code: Optional[str]=None, sw_index_code: Optional[str]=None,
        max_age_days: Optional[int]=None, limit: int=100, offset: int=0, include_symbols: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_industry_component_sets`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_industry_component_sets(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code, sw_index_code=sw_index_code, max_age_days=max_age_days, limit=limit, offset=offset, include_symbols=include_symbols)

    async def list_research_industry_index_analysis(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        sw_index_code: Optional[str]=None, index_type: Optional[str]=None, trade_date: Optional[str]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, limit: int=100, offset: int=0,
        include_payload: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_industry_index_analysis`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_industry_index_analysis(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code, index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date, limit=limit, offset=offset, include_payload=include_payload)

    async def get_research_industry_index_analysis_latest(
        self, sw_index_code: str, *, taxonomy_system: Optional[str]=None,
        taxonomy_version: Optional[str]=None, include_payload: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.get_research_industry_index_analysis_latest`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_index_analysis_latest(sw_index_code, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, include_payload=include_payload)

    async def get_research_industry_index_analysis_latest_by_taxonomy(
        self, industry_code: str, *, taxonomy_system: Optional[str]=None,
        taxonomy_version: Optional[str]=None, include_payload: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.get_research_industry_index_analysis_latest_by_taxonomy`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_index_analysis_latest_by_taxonomy(industry_code, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, include_payload=include_payload)

    async def _get_research_industry_index_benchmark_for_membership(
        self, storage: Any, industry_membership: Optional[Dict[str, Any]], benchmark_field: Optional[str],
        *, include_payload: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service._get_research_industry_index_benchmark_for_membership`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service")._get_research_industry_index_benchmark_for_membership(storage, industry_membership, benchmark_field, include_payload=include_payload)

    async def list_research_official_industry_code_mappings(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        mapping_status: Optional[str]=None, source: Optional[str]=None, source_mode: Optional[str]=None,
        max_age_days: Optional[int]=None, limit: int=100, offset: int=0, include_mapping: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_official_industry_code_mappings`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_official_industry_code_mappings(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status, source=source, source_mode=source_mode, max_age_days=max_age_days, limit=limit, offset=offset, include_mapping=include_mapping)

    async def get_research_official_industry_code_mapping(
        self, official_industry_code: str, *, taxonomy_system: Optional[str]=None,
        taxonomy_version: Optional[str]=None, include_mapping: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service.get_research_official_industry_code_mapping`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_official_industry_code_mapping(official_industry_code, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, include_mapping=include_mapping)

    async def list_research_unmapped_official_industry_code_backlog(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None,
        limit: int=100, offset: int=0, include_mapping: bool=True, override_candidate_ready_only: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_unmapped_official_industry_code_backlog`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_unmapped_official_industry_code_backlog(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days, limit=limit, offset=offset, include_mapping=include_mapping, override_candidate_ready_only=override_candidate_ready_only)

    async def list_research_official_mapping_override_candidates(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None,
        limit: int=100, offset: int=0, include_mapping: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.list_research_official_mapping_override_candidates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").list_research_official_mapping_override_candidates(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days, limit=limit, offset=offset, include_mapping=include_mapping)

    async def get_research_official_mapping_override_review(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None,
        source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None,
        include_mapping: bool=True, attention_only: bool=False, review_status: Optional[List[str]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.get_research_official_mapping_override_review`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_official_mapping_override_review(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days, include_mapping=include_mapping, attention_only=attention_only, review_status=review_status)

    async def get_research_industry_standard_readiness(
        self, *, taxonomy_system: Optional[str]=None, taxonomy_version: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service.get_research_industry_standard_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "industry_read_service").get_research_industry_standard_readiness(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    @staticmethod
    def _official_mapping_backlog_review_config(standard_cfg: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service._official_mapping_backlog_review_config`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._official_mapping_backlog_review_config(standard_cfg)

    @staticmethod
    def _configured_official_mapping_overrides(standard_cfg: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service._configured_official_mapping_overrides`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._configured_official_mapping_overrides(standard_cfg)

    @staticmethod
    def _classify_official_override_review_status(
        *, configured_override: Optional[Dict[str, Any]], ready_candidate: Optional[Dict[str, Any]],
        applied_override: Optional[Dict[str, Any]]
    ) -> Tuple[str, str]:
        """Thin forwarder -> ``industry_read_service._classify_official_override_review_status`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._classify_official_override_review_status(configured_override=configured_override, ready_candidate=ready_candidate, applied_override=applied_override)

    @staticmethod
    def _enrich_unmapped_backlog_item(item: Dict[str, Any], review_cfg: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``industry_read_service._enrich_unmapped_backlog_item`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._enrich_unmapped_backlog_item(item, review_cfg)

    @staticmethod
    def _build_manual_override_suggestion(
        item: Dict[str, Any], *, best_candidate: Optional[Dict[str, Any]], override_candidate_ready: bool
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``industry_read_service._build_manual_override_suggestion`` (Stage 4B sunset)."""
        from research.industry_read_service import IndustryReadService
        return IndustryReadService._build_manual_override_suggestion(item, best_candidate=best_candidate, override_candidate_ready=override_candidate_ready)

    async def run_financial_summary_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_financial_summary_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_financial_summary_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def run_shareholder_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None,
        write_policy: str='refresh_all'
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_shareholder_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_shareholder_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy, write_policy=write_policy)

    async def run_shareholder_incremental_sync(
        self, *, exchanges: Optional[List[str]]=None, lookback_days: Optional[int]=None,
        overlap_days: Optional[int]=None, page_size: Optional[int]=None,
        max_pages_per_market: Optional[int]=None, max_candidates: Optional[int]=None,
        pending_recheck_days: Optional[int]=None, budget_mode: Optional[str]=None,
        allow_paid_proxy: Optional[bool]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_shareholder_incremental_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_shareholder_incremental_sync(exchanges=exchanges, lookback_days=lookback_days, overlap_days=overlap_days, page_size=page_size, max_pages_per_market=max_pages_per_market, max_candidates=max_candidates, pending_recheck_days=pending_recheck_days, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy, dry_run=dry_run)

    async def get_research_shareholder_readiness(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_shareholder_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_shareholder_readiness()

    async def get_research_financial_statements_readiness(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_financial_statements_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_financial_statements_readiness()

    async def get_research_valuation_readiness(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_valuation_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_valuation_readiness()

    async def get_research_metadata_readiness(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_metadata_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_metadata_readiness()

    async def get_research_technical_cache_readiness(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_technical_cache_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_technical_cache_readiness()

    async def run_financial_statements_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None,
        report_periods: Optional[List[str]]=None, sync_mode: str='backfill', force_full: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_financial_statements_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_financial_statements_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy, report_periods=report_periods, sync_mode=sync_mode, force_full=force_full)

    async def run_financial_l1_full_import(
        self, *, exchanges: Optional[List[str]]=None, report_periods: Optional[List[str]]=None,
        period_window: str='latest', rolling_quarters: int=10, baseline_report_period: str='2024Q1',
        latest_report_period: Optional[str]=None, db_path: Optional[str]=None,
        log_dir: Optional[str]=None, limit_per_exchange: Optional[int]=None, batch_size: int=20,
        resume: bool=False, request_interval_seconds: float=0.2, request_timeout_seconds: float=20.0,
        financial_disclosure_events_path: Optional[str]=None, manifest_only: bool=False,
        start_batch: Optional[int]=None, end_batch: Optional[int]=None, max_batches: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_financial_l1_full_import`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_financial_l1_full_import(exchanges=exchanges, report_periods=report_periods, period_window=period_window, rolling_quarters=rolling_quarters, baseline_report_period=baseline_report_period, latest_report_period=latest_report_period, db_path=db_path, log_dir=log_dir, limit_per_exchange=limit_per_exchange, batch_size=batch_size, resume=resume, request_interval_seconds=request_interval_seconds, request_timeout_seconds=request_timeout_seconds, financial_disclosure_events_path=financial_disclosure_events_path, manifest_only=manifest_only, start_batch=start_batch, end_batch=end_batch, max_batches=max_batches)

    async def run_financial_disclosure_incremental_sync(
        self, *, exchanges: Optional[List[str]]=None, lookback_days: Optional[int]=None,
        overlap_days: Optional[int]=None, page_size: Optional[int]=None,
        max_pages_per_market: Optional[int]=None, max_candidates: Optional[int]=None,
        pending_recheck_days: Optional[int]=None, target_instrument_ids: Optional[List[str]]=None,
        target_symbols: Optional[List[str]]=None, announcement_search_key: Optional[str]=None,
        report_periods: Optional[List[str]]=None, period_window: str='latest', rolling_quarters: int=10,
        baseline_report_period: str='2024Q1', latest_report_period: Optional[str]=None,
        db_path: Optional[str]=None, request_interval_seconds: float=0.2,
        request_timeout_seconds: float=20.0, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_financial_disclosure_incremental_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_financial_disclosure_incremental_sync(exchanges=exchanges, lookback_days=lookback_days, overlap_days=overlap_days, page_size=page_size, max_pages_per_market=max_pages_per_market, max_candidates=max_candidates, pending_recheck_days=pending_recheck_days, target_instrument_ids=target_instrument_ids, target_symbols=target_symbols, announcement_search_key=announcement_search_key, report_periods=report_periods, period_window=period_window, rolling_quarters=rolling_quarters, baseline_report_period=baseline_report_period, latest_report_period=latest_report_period, db_path=db_path, request_interval_seconds=request_interval_seconds, request_timeout_seconds=request_timeout_seconds, dry_run=dry_run)

    async def run_broker_risk_control_incremental_sync(
        self, *, exchanges: Optional[List[str]]=None, lookback_days: Optional[int]=None,
        overlap_days: Optional[int]=None, page_size: Optional[int]=None, max_pages: Optional[int]=None,
        per_instrument_page_size: Optional[int]=None, per_instrument_max_pages: Optional[int]=None,
        limit_instruments: Optional[int]=None, instrument_ids: Optional[List[str]]=None,
        report_period_types: Optional[List[str]]=None, source_profile: Optional[str]=None,
        include_standalone_supplement: Optional[bool]=None, archive_root: Optional[str]=None,
        dry_run: bool=False, scan_only: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_broker_risk_control_incremental_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_broker_risk_control_incremental_sync(exchanges=exchanges, lookback_days=lookback_days, overlap_days=overlap_days, page_size=page_size, max_pages=max_pages, per_instrument_page_size=per_instrument_page_size, per_instrument_max_pages=per_instrument_max_pages, limit_instruments=limit_instruments, instrument_ids=instrument_ids, report_period_types=report_period_types, source_profile=source_profile, include_standalone_supplement=include_standalone_supplement, archive_root=archive_root, dry_run=dry_run, scan_only=scan_only)

    async def run_financial_disclosure_reconciliation_sync(
        self, *, exchanges: Optional[List[str]]=None, report_periods: Optional[List[str]]=None,
        period_window: str='latest', rolling_quarters: int=10, baseline_report_period: str='2024Q1',
        latest_report_period: Optional[str]=None, max_candidates: Optional[int]=None,
        pending_recheck_days: Optional[int]=None, target_instrument_ids: Optional[List[str]]=None,
        target_symbols: Optional[List[str]]=None, db_path: Optional[str]=None,
        request_interval_seconds: float=0.2, request_timeout_seconds: float=20.0, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_financial_disclosure_reconciliation_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_financial_disclosure_reconciliation_sync(exchanges=exchanges, report_periods=report_periods, period_window=period_window, rolling_quarters=rolling_quarters, baseline_report_period=baseline_report_period, latest_report_period=latest_report_period, max_candidates=max_candidates, pending_recheck_days=pending_recheck_days, target_instrument_ids=target_instrument_ids, target_symbols=target_symbols, db_path=db_path, request_interval_seconds=request_interval_seconds, request_timeout_seconds=request_timeout_seconds, dry_run=dry_run)

    async def run_analyst_forecast_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_analyst_forecast_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_analyst_forecast_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def run_research_report_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_research_report_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_research_report_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def run_sentiment_event_shadow_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        budget_mode: Optional[str]=None, allow_paid_proxy: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_sentiment_event_shadow_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_sentiment_event_shadow_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, budget_mode=budget_mode, allow_paid_proxy=allow_paid_proxy)

    async def run_valuation_history_rebuild(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        target_instrument_ids: Optional[List[str]]=None, allow_disabled_module: bool=False,
        quote_limit_days: Optional[int]=None, window_mode: str='trading_days',
        write_policy: str='missing_only', progress_log_every: int=200
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_valuation_history_rebuild`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_valuation_history_rebuild(exchanges=exchanges, limit_per_exchange=limit_per_exchange, target_instrument_ids=target_instrument_ids, allow_disabled_module=allow_disabled_module, quote_limit_days=quote_limit_days, window_mode=window_mode, write_policy=write_policy, progress_log_every=progress_log_every)

    async def run_valuation_input_sync(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        source: Optional[str]=None, source_mode: Optional[str]=None, sync_mode: str='incremental',
        start_date: Optional[str]=None, end_date: Optional[str]=None,
        target_instrument_ids: Optional[List[str]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_valuation_input_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_valuation_input_sync(exchanges=exchanges, limit_per_exchange=limit_per_exchange, source=source, source_mode=source_mode, sync_mode=sync_mode, start_date=start_date, end_date=end_date, target_instrument_ids=target_instrument_ids)

    async def run_risk_snapshot_rebuild(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_risk_snapshot_rebuild`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_risk_snapshot_rebuild(exchanges=exchanges, limit_per_exchange=limit_per_exchange)

    async def run_technical_snapshot_refresh(
        self, *, exchanges: Optional[List[str]]=None, limit_per_exchange: Optional[int]=None,
        adjustment: Optional[str]=None, period: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_orchestration_service.run_technical_snapshot_refresh`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_orchestration_service").run_technical_snapshot_refresh(exchanges=exchanges, limit_per_exchange=limit_per_exchange, adjustment=adjustment, period=period)

    async def run_futures_market_data_sync(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, mode: str='direct', dry_run: bool=False,
        official_provider: Optional[Any]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.run_futures_market_data_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").run_futures_market_data_sync(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types, start_date=start_date, end_date=end_date, mode=mode, dry_run=dry_run, official_provider=official_provider)

    async def run_fx_master_sync(self) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_master_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_master_sync()

    async def run_fx_calendar_governance(
        self, *, source_profiles: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_calendar_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_calendar_governance(source_profiles=source_profiles, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_fx_rate_sync(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        series_ids: Optional[List[str]]=None, start_date: Optional[str]=None, end_date: Optional[str]=None,
        dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_rate_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_rate_sync(scope_id=scope_id, scope_ids=scope_ids, series_ids=series_ids, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_fx_rate_backfill(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        series_ids: Optional[List[str]]=None, start_date: Optional[str]=None, end_date: Optional[str]=None,
        dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_rate_backfill`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_rate_backfill(scope_id=scope_id, scope_ids=scope_ids, series_ids=series_ids, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_special_commodity_master_sync(self) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_special_commodity_master_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_special_commodity_master_sync()

    async def run_special_commodity_price_sync(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        venues: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        commodity_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        frequencies: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_special_commodity_price_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_special_commodity_price_sync(scope_id=scope_id, scope_ids=scope_ids, venues=venues, categories=categories, commodity_ids=commodity_ids, series_ids=series_ids, frequencies=frequencies, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_special_commodity_calendar_governance(
        self, *, scope_id: Optional[str]=None, series_ids: Optional[List[str]]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_special_commodity_calendar_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_special_commodity_calendar_governance(scope_id=scope_id, series_ids=series_ids, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def get_special_commodity_dictionary(self) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_dictionary`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_dictionary()

    async def get_special_commodity_series(self, *, active_only: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_series`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_series(active_only=active_only)

    async def get_special_commodity_observations(
        self, *, series_id: str, start_date: Optional[str]=None, end_date: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_observations`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_observations(series_id=series_id, start_date=start_date, end_date=end_date)

    async def get_special_commodity_diagnostics(
        self, *, target_currency: Optional[str]=None, max_fx_lag_days: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_diagnostics`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_diagnostics(target_currency=target_currency, max_fx_lag_days=max_fx_lag_days)

    async def get_special_commodity_policy_events(self, *, commodity_id: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_policy_events`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_policy_events(commodity_id=commodity_id)

    async def run_special_commodity_policy_discovery(
        self, *, adapter_id: str='ndrc', start_date: Optional[str]=None, end_date: Optional[str]=None,
        dry_run: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_special_commodity_policy_discovery`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_special_commodity_policy_discovery(adapter_id=adapter_id, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def get_special_commodity_policy_candidates(self, *, review_status: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_policy_candidates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_policy_candidates(review_status=review_status)

    async def review_special_commodity_policy_candidate(
        self, *, candidate_ref: str, decision: str, reviewer: str='operator', notes: str='',
        promote: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.review_special_commodity_policy_candidate`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").review_special_commodity_policy_candidate(candidate_ref=candidate_ref, decision=decision, reviewer=reviewer, notes=notes, promote=promote)

    async def get_special_commodity_source_documents(self, *, source_profile: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_source_documents`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_source_documents(source_profile=source_profile)

    async def get_special_commodity_indicators(
        self, *, category: Optional[str]=None, series_id: Optional[str]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_indicators`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_indicators(category=category, series_id=series_id, start_date=start_date, end_date=end_date)

    async def run_special_commodity_series_catalog_sync(self, *, dry_run: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_special_commodity_series_catalog_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_special_commodity_series_catalog_sync(dry_run=dry_run)

    async def get_special_commodity_series_candidates(
        self, *, rollout_state: Optional[str]=None, category: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_special_commodity_series_candidates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_special_commodity_series_candidates(rollout_state=rollout_state, category=category)

    async def run_fx_derivation_sync(
        self, *, start_date: Optional[str]=None, end_date: Optional[str]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_derivation_sync`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_derivation_sync(start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_fx_quality_check(self, *, as_of_date: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.run_fx_quality_check`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").run_fx_quality_check(as_of_date=as_of_date)

    async def get_research_fx_readiness(self, *, as_of_date: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_readiness(as_of_date=as_of_date)

    async def get_research_fx_dictionary(self) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_dictionary`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_dictionary()

    async def get_research_fx_series(self, *, active_only: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_series`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_series(active_only=active_only)

    async def get_research_fx_rates(
        self, *, series_id: str, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_rates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_rates(series_id=series_id, start_date=start_date, end_date=end_date, limit=limit)

    async def convert_research_fx_rate(
        self, *, from_currency: str, to_currency: str, amount: float=1.0,
        observation_date: Optional[str]=None, max_lag_days: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.convert_research_fx_rate`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").convert_research_fx_rate(from_currency=from_currency, to_currency=to_currency, amount=amount, observation_date=observation_date, max_lag_days=max_lag_days)

    async def get_research_fx_indices(self, *, index_id: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_indices`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_indices(index_id=index_id)

    async def get_research_fx_index_observations(
        self, *, series_id: str, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``fx_and_commodity_orchestration_service.get_research_fx_index_observations`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "fx_and_commodity_orchestration_service").get_research_fx_index_observations(series_id=series_id, start_date=start_date, end_date=end_date, limit=limit)

    async def run_futures_trading_day_governance(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.run_futures_trading_day_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").run_futures_trading_day_governance(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types, start_date=start_date, end_date=end_date, dry_run=dry_run)

    async def run_futures_official_calendar_backfill(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=False, max_days: Optional[int]=None,
        official_provider: Optional[Any]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.run_futures_official_calendar_backfill`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").run_futures_official_calendar_backfill(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types, start_date=start_date, end_date=end_date, dry_run=dry_run, max_days=max_days, official_provider=official_provider)

    async def run_futures_master_governance(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=True, max_days: Optional[int]=None,
        official_provider: Optional[Any]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.run_futures_master_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").run_futures_master_governance(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types, start_date=start_date, end_date=end_date, dry_run=dry_run, max_days=max_days, official_provider=official_provider)

    async def run_futures_master_discovery_governance(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None, start_date: Optional[str]=None,
        end_date: Optional[str]=None, dry_run: bool=True, max_days: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.run_futures_master_discovery_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").run_futures_master_discovery_governance(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types, start_date=start_date, end_date=end_date, dry_run=dry_run, max_days=max_days)

    async def refresh_futures_cycle_diagnostics(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.refresh_futures_cycle_diagnostics`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").refresh_futures_cycle_diagnostics(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types)

    async def recompute_futures_spreads(self) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.recompute_futures_spreads`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").recompute_futures_spreads()

    async def get_research_futures_readiness(
        self, *, scope_id: Optional[str]=None, scope_ids: Optional[List[str]]=None,
        exchanges: Optional[List[str]]=None, categories: Optional[List[str]]=None,
        instrument_ids: Optional[List[str]]=None, series_ids: Optional[List[str]]=None,
        series_types: Optional[List[str]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_readiness(scope_id=scope_id, scope_ids=scope_ids, exchanges=exchanges, categories=categories, instrument_ids=instrument_ids, series_ids=series_ids, series_types=series_types)

    async def get_research_futures_instruments(self, *, active_only: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_instruments`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_instruments(active_only=active_only)

    async def get_research_futures_dictionary(self) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_dictionary`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_dictionary()

    async def get_research_futures_instrument_detail(self, instrument_id: str) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_instrument_detail`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_instrument_detail(instrument_id)

    async def get_research_futures_contracts(
        self, *, instrument_id: Optional[str]=None, exchange: Optional[str]=None,
        contract_month: Optional[str]=None, active_only: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_contracts`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_contracts(instrument_id=instrument_id, exchange=exchange, contract_month=contract_month, active_only=active_only)

    async def get_research_futures_contract_prices(
        self, contract_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_contract_prices`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_contract_prices(contract_id, start_date=start_date, end_date=end_date, limit=limit)

    async def get_research_futures_series(
        self, *, instrument_id: Optional[str]=None, series_type: Optional[str]=None,
        source_profile: Optional[str]=None, active_only: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_series`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_series(instrument_id=instrument_id, series_type=series_type, source_profile=source_profile, active_only=active_only)

    async def get_research_futures_default_prices(
        self, *, instrument_id: str, series_type: Optional[str]=None, source_profile: Optional[str]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, limit: Optional[int]=None,
        include_lineage: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_default_prices`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_default_prices(instrument_id=instrument_id, series_type=series_type, source_profile=source_profile, start_date=start_date, end_date=end_date, limit=limit, include_lineage=include_lineage)

    async def get_research_futures_mapping(
        self, series_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_mapping`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_mapping(series_id, start_date=start_date, end_date=end_date, limit=limit)

    async def get_research_futures_calendar(
        self, *, exchange: Optional[str]=None, instrument_id: Optional[str]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, trading_only: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_calendar`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_calendar(exchange=exchange, instrument_id=instrument_id, start_date=start_date, end_date=end_date, trading_only=trading_only)

    async def get_research_futures_trading_day_governance(
        self, *, exchange: Optional[str]=None, start_date: Optional[str]=None, end_date: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_trading_day_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_trading_day_governance(exchange=exchange, start_date=start_date, end_date=end_date)

    async def get_research_futures_calendar_evidence(
        self, *, exchange: Optional[str]=None, parse_status: Optional[str]=None,
        review_status: Optional[str]='review_required', limit: Optional[int]=100
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_calendar_evidence`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_calendar_evidence(exchange=exchange, parse_status=parse_status, review_status=review_status, limit=limit)

    async def get_research_futures_target_dates(
        self, *, exchange: Optional[str]=None, instrument_id: Optional[str]=None,
        start_date: Optional[str]=None, end_date: Optional[str]=None, purpose: str='api', dry_run: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_target_dates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_target_dates(exchange=exchange, instrument_id=instrument_id, start_date=start_date, end_date=end_date, purpose=purpose, dry_run=dry_run)

    async def get_research_futures_source_manifests(self, *, enabled_only: bool=False) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_source_manifests`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_source_manifests(enabled_only=enabled_only)

    async def get_research_futures_prices(
        self, series_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_prices`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_prices(series_id, start_date=start_date, end_date=end_date, limit=limit)

    async def get_research_futures_cycle_diagnostics(self, series_id: str, *, as_of_date: Optional[str]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_cycle_diagnostics`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_cycle_diagnostics(series_id, as_of_date=as_of_date)

    async def get_research_futures_spreads(self, *, active_only: bool=True) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_spreads`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_spreads(active_only=active_only)

    async def get_research_futures_spread_values(
        self, spread_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None,
        limit: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_futures_spread_values`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_futures_spread_values(spread_id, start_date=start_date, end_date=end_date, limit=limit)

    async def get_research_company_futures_exposure(self, instrument_id: str) -> Dict[str, Any]:
        """Thin forwarder -> ``futures_orchestration_service.get_research_company_futures_exposure`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "futures_orchestration_service").get_research_company_futures_exposure(instrument_id)

    async def get_local_futures_cycle_inputs_for_dcf(
        self, instrument_id: str, *, industry_membership: Optional[Dict[str, Any]]=None,
        as_of_date: Optional[str]=None, governed_exposure_mappings: Optional[List[Dict[str, Any]]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_context_assembler.get_local_futures_cycle_inputs_for_dcf`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler").get_local_futures_cycle_inputs_for_dcf(instrument_id, industry_membership=industry_membership, as_of_date=as_of_date, governed_exposure_mappings=governed_exposure_mappings)

    def _load_futures_exposure_mappings_for_dcf(
        self, storage: Any, instrument_id: str, *, industry_membership: Optional[Dict[str, Any]],
        governed_exposure_mappings: Optional[List[Dict[str, Any]]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_context_assembler._load_futures_exposure_mappings_for_dcf`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_context_assembler")._load_futures_exposure_mappings_for_dcf(storage, instrument_id, industry_membership=industry_membership, governed_exposure_mappings=governed_exposure_mappings)

    @staticmethod
    def _dcf_futures_industry_mapping_candidates(industry_membership: Optional[Dict[str, Any]]) -> List[str]:
        """Thin forwarder -> ``dcf_context_assembler._dcf_futures_industry_mapping_candidates`` (Stage 4B sunset)."""
        from research.dcf_context_assembler import DcfContextAssembler
        return DcfContextAssembler._dcf_futures_industry_mapping_candidates(industry_membership)

    async def get_research_financial_summary(
        self, instrument_id: str, *, include_snapshot: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``financial_read_service.get_research_financial_summary`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_financial_summary(instrument_id, include_snapshot=include_snapshot)

    async def get_research_shareholders(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``financial_read_service.get_research_shareholders`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_shareholders(instrument_id, include_snapshot=include_snapshot)

    async def get_research_financial_statements(
        self, instrument_id: str, *, include_statements: bool=True, view: str='full',
        fields: Optional[List[str]]=None, report_period: Optional[str]=None,
        requested_canonical_facts: Optional[List[str]]=None, profile: Optional[str]=None,
        mapping_version: Optional[str]=None, include_local_core: bool=False,
        include_industry_facts: bool=False, allow_remote_extension: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``financial_read_service.get_research_financial_statements`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_financial_statements(instrument_id, include_statements=include_statements, view=view, fields=fields, report_period=report_period, requested_canonical_facts=requested_canonical_facts, profile=profile, mapping_version=mapping_version, include_local_core=include_local_core, include_industry_facts=include_industry_facts, allow_remote_extension=allow_remote_extension)

    async def get_research_financial_statements_history(
        self, instrument_id: str, *, include_statements: bool=False, view: str='full',
        fields: Optional[List[str]]=None, period_window: str='latest', rolling_quarters: int=12,
        report_periods: Optional[List[str]]=None, requested_canonical_facts: Optional[List[str]]=None,
        profile: Optional[str]=None, mapping_version: Optional[str]=None, include_local_core: bool=False,
        include_industry_facts: bool=False, allow_remote_extension: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``financial_read_service.get_research_financial_statements_history`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_financial_statements_history(instrument_id, include_statements=include_statements, view=view, fields=fields, period_window=period_window, rolling_quarters=rolling_quarters, report_periods=report_periods, requested_canonical_facts=requested_canonical_facts, profile=profile, mapping_version=mapping_version, include_local_core=include_local_core, include_industry_facts=include_industry_facts, allow_remote_extension=allow_remote_extension)

    async def get_research_industry_memberships_as_of(
        self, as_of_date: str, *, taxonomy_system: Optional[str]=None, exchange: Optional[str]=None,
        limit: int=2000, offset: int=0
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service.get_research_industry_memberships_as_of`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service").get_research_industry_memberships_as_of(as_of_date, taxonomy_system=taxonomy_system, exchange=exchange, limit=limit, offset=offset)

    def _financial_statement_service_layer_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._financial_statement_service_layer_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._financial_statement_service_layer_config()

    async def _get_research_financial_statement_service_layers(
        self, storage: Any, instrument_id: str, *, bundle: Optional[Dict[str, Any]]=None,
        instrument: Optional[Dict[str, Any]]=None, report_period: Optional[str]=None,
        requested_canonical_facts: Optional[List[str]]=None, profile: Optional[str]=None,
        mapping_version: Optional[str]=None, include_local_core: bool=False,
        include_industry_facts: bool=False, allow_remote_extension: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._get_research_financial_statement_service_layers`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service")._get_research_financial_statement_service_layers(storage, instrument_id, bundle=bundle, instrument=instrument, report_period=report_period, requested_canonical_facts=requested_canonical_facts, profile=profile, mapping_version=mapping_version, include_local_core=include_local_core, include_industry_facts=include_industry_facts, allow_remote_extension=allow_remote_extension)

    @staticmethod
    def _run_financial_storage_call(storage: Any, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """Thin forwarder -> ``financial_read_service._run_financial_storage_call`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._run_financial_storage_call(storage, method_name, *args, **kwargs)

    async def _resolve_research_financial_statement_profile(
        self, storage: Any, instrument_id: str, *, instrument: Optional[Dict[str, Any]]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``financial_read_service._resolve_research_financial_statement_profile`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "financial_read_service")._resolve_research_financial_statement_profile(storage, instrument_id, instrument=instrument)

    @staticmethod
    def _financial_statement_service_layers_have_data(service_layers: Dict[str, Any]) -> bool:
        """Thin forwarder -> ``financial_read_service._financial_statement_service_layers_have_data`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._financial_statement_service_layers_have_data(service_layers)

    def _build_financial_statements_service_layer_response(
        self, instrument_id: str, instrument: Optional[Dict[str, Any]], service_layers: Dict[str, Any], *,
        report_period: Optional[str]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._build_financial_statements_service_layer_response`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "financial_read_service")._build_financial_statements_service_layer_response(instrument_id, instrument, service_layers, report_period=report_period)

    @staticmethod
    def _flatten_financial_service_layer_facts(service_layers: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``financial_read_service._flatten_financial_service_layer_facts`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._flatten_financial_service_layer_facts(service_layers)

    @staticmethod
    def _latest_remote_extension_report_period(service_layers: Dict[str, Any]) -> Optional[str]:
        """Thin forwarder -> ``financial_read_service._latest_remote_extension_report_period`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._latest_remote_extension_report_period(service_layers)

    @staticmethod
    def _fiscal_year_from_report_period(report_period: Optional[str]) -> Optional[int]:
        """Thin forwarder -> ``financial_read_service._fiscal_year_from_report_period`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._fiscal_year_from_report_period(report_period)

    @staticmethod
    def _fiscal_quarter_from_report_period(report_period: Optional[str]) -> Optional[int]:
        """Thin forwarder -> ``financial_read_service._fiscal_quarter_from_report_period`` (Stage 4B sunset)."""
        from research.financial_read_service import FinancialReadService
        return FinancialReadService._fiscal_quarter_from_report_period(report_period)

    async def get_research_valuation_history(
        self, instrument_id: str, *, start_date: Optional[date]=None, end_date: Optional[date]=None,
        limit: int=120, include_details: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_valuation_history`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_valuation_history(instrument_id, start_date=start_date, end_date=end_date, limit=limit, include_details=include_details)

    async def get_research_valuation_percentile(
        self, instrument_id: str, *, as_of_date: Optional[date]=None, quarters: int=12,
        metrics: Optional[List[str]]=None, min_points: int=60, negative_policy: str='flag',
        include_series: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_valuation_percentile`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_valuation_percentile(instrument_id, as_of_date=as_of_date, quarters=quarters, metrics=metrics, min_points=min_points, negative_policy=negative_policy, include_series=include_series)

    async def get_research_relative_valuation(
        self, instrument_id: str, *, max_pe: Optional[float]=None, max_pb: Optional[float]=None, as_of_date: Optional[str]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_relative_valuation`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_relative_valuation(instrument_id, max_pe=max_pe, max_pb=max_pb, as_of_date=as_of_date)

    async def get_research_dcf_valuation(
        self, instrument_id: str, *, growth_rate: Optional[float]=None,
        discount_rate: Optional[float]=None, terminal_growth: Optional[float]=None,
        projection_years: Optional[int]=None, model_profile: Optional[str]=None,
        model_strategy: Optional[str]=None, valuation_date: Optional[str]=None,
        scenario_set: Optional[str]=None, terminal_method: Optional[str]=None,
        cash_flow_model: Optional[str]=None, include_forecast_rows: bool=True,
        include_sensitivity: bool=True, include_lineage: bool=True, include_model_comparison: bool=False,
        include_workbook: bool=False, workbook_style: Optional[str]=None, force_model: bool=False,
        research_mode: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_valuation`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_valuation(instrument_id, growth_rate=growth_rate, discount_rate=discount_rate, terminal_growth=terminal_growth, projection_years=projection_years, model_profile=model_profile, model_strategy=model_strategy, valuation_date=valuation_date, scenario_set=scenario_set, terminal_method=terminal_method, cash_flow_model=cash_flow_model, include_forecast_rows=include_forecast_rows, include_sensitivity=include_sensitivity, include_lineage=include_lineage, include_model_comparison=include_model_comparison, include_workbook=include_workbook, workbook_style=workbook_style, force_model=force_model, research_mode=research_mode)

    async def _get_dcf_industry_membership(
        self, storage: Any, instrument_id: str, *, valuation_date: str, historical_request: bool
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._get_dcf_industry_membership`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_industry_membership(storage, instrument_id, valuation_date=valuation_date, historical_request=historical_request)

    async def _resolve_business_profile_context(
        self, storage: Any, instrument_id: str, *, valuation_date: str,
        industry_membership: Optional[Dict[str, Any]], include_candidates: bool
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_context_assembler._resolve_business_profile_context`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._resolve_business_profile_context(storage, instrument_id, valuation_date=valuation_date, industry_membership=industry_membership, include_candidates=include_candidates)

    async def _normalize_dcf_historical_industry_membership(
        self, storage: Any, historical: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._normalize_dcf_historical_industry_membership`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._normalize_dcf_historical_industry_membership(storage, historical)

    async def _enrich_dcf_bundle_with_local_shares(
        self, storage: Any, instrument_id: str, financial_bundle: Dict[str, Any], *, valuation_date: str
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_context_assembler._enrich_dcf_bundle_with_local_shares`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._enrich_dcf_bundle_with_local_shares(storage, instrument_id, financial_bundle, valuation_date=valuation_date)

    async def _get_dcf_risk_free_rate_context(
        self, storage: Any, *, valuation_date: str, exchange: Optional[str], currency: str
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._get_dcf_risk_free_rate_context`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_risk_free_rate_context(storage, valuation_date=valuation_date, exchange=exchange, currency=currency)

    async def _get_dcf_special_commodity_context(
        self, *, valuation_date: Optional[str], target_currency: Optional[str]=None,
        business_profile_context: Optional[Dict[str, Any]]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._get_dcf_special_commodity_context`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_special_commodity_context(valuation_date=valuation_date, target_currency=target_currency, business_profile_context=business_profile_context)

    async def _get_dcf_fx_context(self, *, valuation_date: Optional[str], research_mode: bool=False) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._get_dcf_fx_context`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_fx_context(valuation_date=valuation_date, research_mode=research_mode)

    async def _get_dcf_futures_cycle_context(
        self, instrument_id: str, *, valuation_date: Optional[str]=None,
        industry_membership: Optional[Dict[str, Any]]=None,
        business_profile_context: Optional[Dict[str, Any]]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._get_dcf_futures_cycle_context`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_context_assembler")._get_dcf_futures_cycle_context(instrument_id, valuation_date=valuation_date, industry_membership=industry_membership, business_profile_context=business_profile_context)

    @staticmethod
    def _dcf_mapping_strength(value: Any) -> float:
        """Thin forwarder -> ``dcf_context_assembler._dcf_mapping_strength`` (Stage 4B sunset)."""
        from research.dcf_context_assembler import DcfContextAssembler
        return DcfContextAssembler._dcf_mapping_strength(value)

    def _enrich_dcf_bundle_with_broker_risk_control_facts(
        self, storage: Any, instrument_id: str, financial_bundle: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_context_assembler._enrich_dcf_bundle_with_broker_risk_control_facts`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_context_assembler")._enrich_dcf_bundle_with_broker_risk_control_facts(storage, instrument_id, financial_bundle)

    def _broker_risk_control_fact_is_current_eligible(self, instrument_id: str, row: Dict[str, Any]) -> bool:
        """Thin forwarder -> ``dcf_context_assembler._broker_risk_control_fact_is_current_eligible`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_context_assembler")._broker_risk_control_fact_is_current_eligible(instrument_id, row)

    def _select_latest_broker_risk_control_fact(self, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._select_latest_broker_risk_control_fact`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_context_assembler")._select_latest_broker_risk_control_fact(rows)

    @staticmethod
    def _find_financial_source_manifest(
        storage: Any, *, instrument_id: str, report_period: Optional[str], source: Optional[str],
        source_file_id: Optional[str]
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_context_assembler._find_financial_source_manifest`` (Stage 4B sunset)."""
        from research.dcf_context_assembler import DcfContextAssembler
        return DcfContextAssembler._find_financial_source_manifest(storage, instrument_id=instrument_id, report_period=report_period, source=source, source_file_id=source_file_id)

    async def get_research_dcf_assumptions(self, *, market: str='SSE', currency: str='CNY') -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_assumptions`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_assumptions(market=market, currency=currency)

    async def refresh_research_dcf_assumptions(
        self, *, source_profile: str='manual_config', timeout_seconds: Optional[int]=None,
        dry_run: bool=True
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_orchestration_service.refresh_research_dcf_assumptions`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").refresh_research_dcf_assumptions(source_profile=source_profile, timeout_seconds=timeout_seconds, dry_run=dry_run)

    async def get_research_dcf_workbook_artifact(self, artifact_id: str) -> Optional[Path]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_workbook_artifact`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_workbook_artifact(artifact_id)

    def _build_dcf_run_cache_key(
        self, instrument_id: str, financial_bundle: Dict[str, Any], latest_close: Optional[float],
        overrides: Dict[str, Any]
    ) -> str:
        """Thin forwarder -> ``dcf_orchestration_service._build_dcf_run_cache_key`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_orchestration_service")._build_dcf_run_cache_key(instrument_id, financial_bundle, latest_close, overrides)

    def _get_dcf_run_cache(self, cache_key: str, module_cfg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service._get_dcf_run_cache`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_orchestration_service")._get_dcf_run_cache(cache_key, module_cfg)

    def _store_dcf_run_cache(self, cache_key: str, result: Dict[str, Any], module_cfg: Dict[str, Any]) -> None:
        """Thin forwarder -> ``dcf_orchestration_service._store_dcf_run_cache`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_orchestration_service")._store_dcf_run_cache(cache_key, result, module_cfg)

    def _dcf_run_cache_summary(self, result: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_orchestration_service._dcf_run_cache_summary`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_orchestration_service")._dcf_run_cache_summary(result)

    def _trim_dcf_run_cache(self, cache_cfg: Dict[str, Any]) -> None:
        """Thin forwarder -> ``dcf_orchestration_service._trim_dcf_run_cache`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "dcf_orchestration_service")._trim_dcf_run_cache(cache_cfg)

    @staticmethod
    def _dcf_cache_config(module_cfg: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_orchestration_service._dcf_cache_config`` (Stage 4B sunset)."""
        from research.dcf_orchestration_service import DcfOrchestrationService
        return DcfOrchestrationService._dcf_cache_config(module_cfg)

    @staticmethod
    def _stable_hash(payload: Any) -> str:
        """Thin forwarder -> ``dcf_orchestration_service._stable_hash`` (Stage 4B sunset)."""
        from research.dcf_orchestration_service import DcfOrchestrationService
        return DcfOrchestrationService._stable_hash(payload)

    async def get_research_dcf_model_profiles(self) -> Dict[str, Any]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_model_profiles`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_model_profiles()

    async def get_research_dcf_input_gaps(
        self, instrument_id: str, *, model_profile: str='nonfinancial_fcff.v1'
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_input_gaps`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_input_gaps(instrument_id, model_profile=model_profile)

    async def get_research_dcf_readiness(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``dcf_orchestration_service.get_research_dcf_readiness`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "dcf_orchestration_service").get_research_dcf_readiness(instrument_id)

    async def get_research_analyst_coverage(self, instrument_id: str, *, include_details: bool=True) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_analyst_coverage`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_analyst_coverage(instrument_id, include_details=include_details)

    async def get_research_reports(
        self, instrument_id: str, *, start_date: Optional[date]=None, end_date: Optional[date]=None,
        limit: int=20, include_details: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_reports`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_reports(instrument_id, start_date=start_date, end_date=end_date, limit=limit, include_details=include_details)

    async def get_research_sentiment_events(
        self, instrument_id: str, *, start_date: Optional[date]=None, end_date: Optional[date]=None,
        event_types: Optional[List[str]]=None, limit: int=50, include_details: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_sentiment_events`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_sentiment_events(instrument_id, start_date=start_date, end_date=end_date, event_types=event_types, limit=limit, include_details=include_details)

    async def get_research_risk(self, instrument_id: str, *, include_details: bool=True) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_risk`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_risk(instrument_id, include_details=include_details)

    async def get_research_beta(
        self, instrument_id: str, *, benchmark_family: str='market_default',
        benchmark_instrument_id: Optional[str]=None, window_days: Optional[int]=None,
        as_of_date: Optional[date]=None, include_details: bool=True
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_beta`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_beta(instrument_id, benchmark_family=benchmark_family, benchmark_instrument_id=benchmark_instrument_id, window_days=window_days, as_of_date=as_of_date, include_details=include_details)

    async def _resolve_research_beta_benchmarks(
        self, instrument: Dict[str, Any], *, benchmark_family: str, benchmark_instrument_id: Optional[str]
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service._resolve_research_beta_benchmarks`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._resolve_research_beta_benchmarks(instrument, benchmark_family=benchmark_family, benchmark_instrument_id=benchmark_instrument_id)

    @staticmethod
    def _dedupe_research_beta_benchmarks(benchmarks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service._dedupe_research_beta_benchmarks`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._dedupe_research_beta_benchmarks(benchmarks)

    def _resolve_research_beta_board_benchmark(self, instrument: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service._resolve_research_beta_board_benchmark`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._resolve_research_beta_board_benchmark(instrument)

    async def _resolve_research_beta_industry_benchmark(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._resolve_research_beta_industry_benchmark`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._resolve_research_beta_industry_benchmark(instrument)

    def _lookup_research_beta_industry_index_code_by_name(self, sw_l2_name: str) -> Optional[str]:
        """Thin forwarder -> ``company_and_analytics_read_service._lookup_research_beta_industry_index_code_by_name`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._lookup_research_beta_industry_index_code_by_name(sw_l2_name)

    async def _get_research_beta_benchmark_quotes(
        self, benchmark: Dict[str, Any], *, quote_limit_days: int, end_date: Optional[datetime],
        cache: Dict[str, Optional[pd.DataFrame]]
    ) -> Optional[pd.DataFrame]:
        """Thin forwarder -> ``company_and_analytics_read_service._get_research_beta_benchmark_quotes`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._get_research_beta_benchmark_quotes(benchmark, quote_limit_days=quote_limit_days, end_date=end_date, cache=cache)

    @staticmethod
    def _research_beta_result_to_dict(result: Any, *, include_details: bool) -> Dict[str, Any]:
        """Thin forwarder -> ``company_and_analytics_read_service._research_beta_result_to_dict`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._research_beta_result_to_dict(result, include_details=include_details)

    @staticmethod
    def _attach_research_beta_window_stability_flags(items: List[Dict[str, Any]]) -> None:
        """Thin forwarder -> ``company_and_analytics_read_service._attach_research_beta_window_stability_flags`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._attach_research_beta_window_stability_flags(items)

    async def get_research_company_overview(
        self, instrument_id: str, *, include_profile_snapshot: bool=False,
        include_industry_snapshot: bool=False, include_financial_snapshot: bool=False
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_company_overview`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_company_overview(instrument_id, include_profile_snapshot=include_profile_snapshot, include_industry_snapshot=include_industry_snapshot, include_financial_snapshot=include_financial_snapshot)

    async def get_research_technical_summary(self, instrument_id: str, *, adjust: str='qfq') -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_technical_summary`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_technical_summary(instrument_id, adjust=adjust)

    async def get_research_technical_indicators(
        self, instrument_id: str, *, adjust: str='qfq', start_date: Optional[datetime]=None,
        end_date: Optional[datetime]=None, limit: int=120
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``company_and_analytics_read_service.get_research_technical_indicators`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service").get_research_technical_indicators(instrument_id, adjust=adjust, start_date=start_date, end_date=end_date, limit=limit)

    async def _apply_research_adjustment(
        self, quotes: pd.DataFrame, instrument_id: str, instrument: Dict[str, Any], adjustment: str
    ) -> Tuple[pd.DataFrame, str]:
        """Thin forwarder -> ``company_and_analytics_read_service._apply_research_adjustment`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "company_and_analytics_read_service")._apply_research_adjustment(quotes, instrument_id, instrument, adjustment)

    @staticmethod
    def _normalize_research_adjustment(adjustment: str) -> str:
        """Thin forwarder -> ``company_and_analytics_read_service._normalize_research_adjustment`` (Stage 4B sunset)."""
        from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
        return CompanyAndAnalyticsReadService._normalize_research_adjustment(adjustment)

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
        """Thin forwarder -> ``instrument_master_service._get_instrument_master_sync_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._get_instrument_master_sync_config()

    def _get_instrument_master_governance_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._get_instrument_master_governance_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._get_instrument_master_governance_config()

    def _get_master_governance_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._get_master_governance_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._get_master_governance_config()

    def _build_master_governance_orchestrator(self) -> MasterGovernanceOrchestrator:
        """Thin forwarder -> ``instrument_master_service._build_master_governance_orchestrator`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._build_master_governance_orchestrator()

    def _build_master_governance_requirements(
        self, *, job_name: str, exchanges: Optional[List[str]], instrument_types: Optional[List[str]]=None,
        job_type: str='current', target_date: Optional[date]=None, force_refresh: bool=False,
        include_pytdx_validation: Optional[bool]=None, timeout_sec: Optional[int]=None,
        freshness_threshold_hours: Optional[float]=None, continue_on_failure: Optional[bool]=None
    ) -> List[MasterGovernanceRequirement]:
        """Thin forwarder -> ``instrument_master_service._build_master_governance_requirements`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._build_master_governance_requirements(job_name=job_name, exchanges=exchanges, instrument_types=instrument_types, job_type=job_type, target_date=target_date, force_refresh=force_refresh, include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec, freshness_threshold_hours=freshness_threshold_hours, continue_on_failure=continue_on_failure)

    async def run_master_governance(self, requirements: List[MasterGovernanceRequirement]) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service.run_master_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service").run_master_governance(requirements)

    async def run_master_governance_for_job(
        self, *, job_name: str, exchanges: Optional[List[str]]=None,
        instrument_types: Optional[List[str]]=None, job_type: str='current',
        target_date: Optional[date]=None, force_refresh: bool=False,
        include_pytdx_validation: Optional[bool]=None, timeout_sec: Optional[int]=None,
        freshness_threshold_hours: Optional[float]=None, continue_on_failure: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service.run_master_governance_for_job`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service").run_master_governance_for_job(job_name=job_name, exchanges=exchanges, instrument_types=instrument_types, job_type=job_type, target_date=target_date, force_refresh=force_refresh, include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec, freshness_threshold_hours=freshness_threshold_hours, continue_on_failure=continue_on_failure)

    def _get_index_master_governance_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``index_master_service._get_index_master_governance_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "index_master_service")._get_index_master_governance_config()

    @staticmethod
    def _get_nested_mapping_value(row: Dict[str, Any], path: str) -> Any:
        """Thin forwarder -> ``index_master_service._get_nested_mapping_value`` (Stage 4B sunset)."""
        from quote_maintenance.index_master_service import IndexMasterService
        return IndexMasterService._get_nested_mapping_value(row, path)

    def _apply_index_master_admission_rules(
        self, rows: List[Dict[str, Any]], *, config: Dict[str, Any], sample_limit: int
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``index_master_service._apply_index_master_admission_rules`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "index_master_service")._apply_index_master_admission_rules(rows, config=config, sample_limit=sample_limit)

    def _classify_index_duplicate_group(
        self, *, key: str, rows_for_key: List[Dict[str, Any]], sample_limit: int
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``index_master_service._classify_index_duplicate_group`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "index_master_service")._classify_index_duplicate_group(key=key, rows_for_key=rows_for_key, sample_limit=sample_limit)

    @staticmethod
    def _select_preferred_quote_variant(rows: List[Dict[str, Any]], *, key: str) -> tuple[Optional[Dict[str, Any]], str]:
        """Thin forwarder -> ``index_master_service._select_preferred_quote_variant`` (Stage 4B sunset)."""
        from quote_maintenance.index_master_service import IndexMasterService
        return IndexMasterService._select_preferred_quote_variant(rows, key=key)

    @staticmethod
    def _is_metadata_only_index_master_row(row: Dict[str, Any]) -> bool:
        """Thin forwarder -> ``index_master_service._is_metadata_only_index_master_row`` (Stage 4B sunset)."""
        from quote_maintenance.index_master_service import IndexMasterService
        return IndexMasterService._is_metadata_only_index_master_row(row)

    @staticmethod
    def _is_quote_capable_index_master_row(row: Dict[str, Any]) -> bool:
        """Thin forwarder -> ``index_master_service._is_quote_capable_index_master_row`` (Stage 4B sunset)."""
        from quote_maintenance.index_master_service import IndexMasterService
        return IndexMasterService._is_quote_capable_index_master_row(row)

    def _csindex_has_active_admission(
        self, row: Dict[str, Any], *, snapshots_before: Dict[str, Dict[str, Any]], config: Dict[str, Any],
        local_quote_ids: Optional[Set[str]]=None
    ) -> tuple[bool, str]:
        """Thin forwarder -> ``index_master_service._csindex_has_active_admission`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "index_master_service")._csindex_has_active_admission(row, snapshots_before=snapshots_before, config=config, local_quote_ids=local_quote_ids)

    async def _get_existing_quote_instrument_ids(self, instrument_ids: List[str]) -> Set[str]:
        """Thin forwarder -> ``index_master_service._get_existing_quote_instrument_ids`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "index_master_service")._get_existing_quote_instrument_ids(instrument_ids)

    async def _filter_index_rows_colliding_with_stock_ids(
        self, rows: List[Dict[str, Any]], *, result: Dict[str, Any], sample_limit: int
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``index_master_service._filter_index_rows_colliding_with_stock_ids`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "index_master_service")._filter_index_rows_colliding_with_stock_ids(rows, result=result, sample_limit=sample_limit)

    def _get_instrument_master_force_refresh_job_names(self) -> set[str]:
        """Thin forwarder -> ``instrument_master_service._get_instrument_master_force_refresh_job_names`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._get_instrument_master_force_refresh_job_names()

    def _get_hkex_instrument_master_sync_config(self) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service._get_hkex_instrument_master_sync_config`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._get_hkex_instrument_master_sync_config()

    def _resolve_master_governance_exchanges(self, exchanges: Optional[List[str]]) -> List[str]:
        """Thin forwarder -> ``instrument_master_service._resolve_master_governance_exchanges`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._resolve_master_governance_exchanges(exchanges)

    def _parse_master_updated_at(self, value: Optional[Any]) -> Optional[datetime]:
        """Thin forwarder -> ``instrument_master_service._parse_master_updated_at`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._parse_master_updated_at(value)

    async def _build_fresh_master_governance_result(
        self, *, exchanges: List[str], freshness_threshold_hours: Optional[float], job_name: str,
        job_type: str, started_at: datetime, unsupported_exchanges: Optional[List[str]]=None
    ) -> Optional[Dict[str, Any]]:
        """Thin forwarder -> ``instrument_master_service._build_fresh_master_governance_result`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._build_fresh_master_governance_result(exchanges=exchanges, freshness_threshold_hours=freshness_threshold_hours, job_name=job_name, job_type=job_type, started_at=started_at, unsupported_exchanges=unsupported_exchanges)

    async def ensure_instrument_master_fresh(
        self, exchanges: Optional[List[str]]=None, *, job_name: str='unknown', job_type: str='current',
        target_date: Optional[date]=None, force_refresh: bool=False,
        include_pytdx_validation: Optional[bool]=None, timeout_sec: Optional[int]=None,
        freshness_threshold_hours: Optional[float]=None, continue_on_failure: Optional[bool]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service.ensure_instrument_master_fresh`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service").ensure_instrument_master_fresh(exchanges, job_name=job_name, job_type=job_type, target_date=target_date, force_refresh=force_refresh, include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec, freshness_threshold_hours=freshness_threshold_hours, continue_on_failure=continue_on_failure)

    async def _get_instrument_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._get_instrument_master_snapshot`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._get_instrument_master_snapshot(exchange)

    async def _get_index_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Thin forwarder -> ``index_master_service._get_index_master_snapshot`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "index_master_service")._get_index_master_snapshot(exchange)

    def _summarize_instrument_source_usage(self, instruments: List[Dict[str, Any]]) -> Dict[str, int]:
        """Thin forwarder -> ``instrument_master_service._summarize_instrument_source_usage`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._summarize_instrument_source_usage(instruments)

    def _infer_stock_source_authority(self, instruments: List[Dict[str, Any]]) -> str:
        """Thin forwarder -> ``instrument_master_service._infer_stock_source_authority`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._infer_stock_source_authority(instruments)

    def _build_a_share_stock_metadata_rows(
        self, instruments: List[Dict[str, Any]], *, source_diagnostics: Optional[Dict[str, Any]]=None
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``instrument_master_service._build_a_share_stock_metadata_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._build_a_share_stock_metadata_rows(instruments, source_diagnostics=source_diagnostics)

    def _build_a_share_stock_discrepancy_rows(
        self, *, exchange: str, before: Dict[str, Any], instruments: List[Dict[str, Any]],
        source_diagnostics: Optional[Dict[str, Any]]=None
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``instrument_master_service._build_a_share_stock_discrepancy_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._build_a_share_stock_discrepancy_rows(exchange=exchange, before=before, instruments=instruments, source_diagnostics=source_diagnostics)

    async def _validate_instrument_master_with_pytdx(self, exchange: str, active_ids: Set[str]) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._validate_instrument_master_with_pytdx`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._validate_instrument_master_with_pytdx(exchange, active_ids)

    @staticmethod
    def _normalize_cninfo_title(title: Optional[str]) -> str:
        """Thin forwarder -> ``instrument_master_service._normalize_cninfo_title`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._normalize_cninfo_title(title)

    @classmethod
    def _classify_bse_delisting_title(cls, title: Optional[str]) -> str:
        """Thin forwarder -> ``instrument_master_service._classify_bse_delisting_title`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._classify_bse_delisting_title(title)

    @staticmethod
    def _announcement_local_date(value: Optional[str]) -> Optional[date]:
        """Thin forwarder -> ``instrument_master_service._announcement_local_date`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._announcement_local_date(value)

    async def _load_a_share_terminal_announcements(self, exchange, targets):
        """Thin forwarder -> ``instrument_master_service._load_a_share_terminal_announcements`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._load_a_share_terminal_announcements(exchange, targets)

    def _read_hkex_master_file(self, file_path: Optional[str]) -> Optional[str]:
        """Thin forwarder -> ``hkex_master_service._read_hkex_master_file`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._read_hkex_master_file(file_path)

    def _read_hkex_master_binary_file(self, file_path: Optional[str]) -> Optional[bytes]:
        """Thin forwarder -> ``hkex_master_service._read_hkex_master_binary_file`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._read_hkex_master_binary_file(file_path)

    def _get_hkex_manual_review_path(self) -> Path:
        """Thin forwarder -> ``hkex_master_service._get_hkex_manual_review_path`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._get_hkex_manual_review_path()

    def _load_hkex_manual_review_entries(self) -> Tuple[Path, List[Dict[str, Any]]]:
        """Thin forwarder -> ``hkex_master_service._load_hkex_manual_review_entries`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._load_hkex_manual_review_entries()

    async def get_hkex_manual_review_evidence(self, *, limit: int=100) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service.get_hkex_manual_review_evidence`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service").get_hkex_manual_review_evidence(limit=limit)

    async def append_hkex_manual_review_evidence(
        self, *, instrument_id: str, action: str, effective_date: Optional[Any]=None, reason: str='',
        evidence_url: str='', reviewed_by: str=''
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service.append_hkex_manual_review_evidence`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service").append_hkex_manual_review_evidence(instrument_id=instrument_id, action=action, effective_date=effective_date, reason=reason, evidence_url=evidence_url, reviewed_by=reviewed_by)

    async def _get_hkex_local_master_rows(self) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._get_hkex_local_master_rows`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service")._get_hkex_local_master_rows()

    async def _attach_hkex_local_expected_resume_dates(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._attach_hkex_local_expected_resume_dates`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service")._attach_hkex_local_expected_resume_dates(rows)

    async def _get_hkex_quote_availability_rows(self, *, stale_days: int=14) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._get_hkex_quote_availability_rows`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service")._get_hkex_quote_availability_rows(stale_days=stale_days)

    async def _scan_hkex_trading_status_announcements(self, config: Dict[str, Any]):
        """Thin forwarder -> ``hkex_master_service._scan_hkex_trading_status_announcements`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service")._scan_hkex_trading_status_announcements(config)

    @staticmethod
    def _unwrap_hkex_trading_status_scan(raw: Any) -> Tuple[List[Any], Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._unwrap_hkex_trading_status_scan`` (Stage 4B sunset)."""
        from quote_maintenance.hkex_master_service import HkexMasterService
        return HkexMasterService._unwrap_hkex_trading_status_scan(raw)

    async def _fetch_hkex_instrument_master_sources(
        self, config: Dict[str, Any], *, timeout_sec: Optional[float]
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service._fetch_hkex_instrument_master_sources`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service")._fetch_hkex_instrument_master_sources(config, timeout_sec=timeout_sec)

    def _merge_hkex_official_active_rows(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._merge_hkex_official_active_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._merge_hkex_official_active_rows(rows)

    def _build_hkex_metadata_rows(
        self, *, rows: List[Dict[str, Any]], snapshots: List[Any],
        local_rows: Optional[List[Dict[str, Any]]]=None
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._build_hkex_metadata_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._build_hkex_metadata_rows(rows=rows, snapshots=snapshots, local_rows=local_rows)

    def _filter_hkex_safe_write_rows(
        self, rows: List[Dict[str, Any]], *, config: Dict[str, Any], metadata_rows: List[Dict[str, Any]],
        local_rows: Optional[List[Dict[str, Any]]]=None, preserve_untradable: bool=False
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``hkex_master_service._filter_hkex_safe_write_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "hkex_master_service")._filter_hkex_safe_write_rows(rows, config=config, metadata_rows=metadata_rows, local_rows=local_rows, preserve_untradable=preserve_untradable)

    async def sync_hkex_instrument_master(self, *, mode: Optional[str]=None, timeout_sec: Optional[int]=None) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service.sync_hkex_instrument_master`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service").sync_hkex_instrument_master(mode=mode, timeout_sec=timeout_sec)

    async def sync_instrument_master(
        self, exchanges: Optional[List[str]]=None, *, include_pytdx_validation: Optional[bool]=None,
        timeout_sec: Optional[int]=None, freshness_threshold_hours: Optional[int]=None,
        enrich_from_backup_sources: bool=True, audit_only: bool=False
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service.sync_instrument_master`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service").sync_instrument_master(exchanges, include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec, freshness_threshold_hours=freshness_threshold_hours, enrich_from_backup_sources=enrich_from_backup_sources, audit_only=audit_only)

    @staticmethod
    def _date_text(value: Any) -> Optional[str]:
        """Thin forwarder -> ``instrument_master_service._date_text`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._date_text(value)

    @staticmethod
    def _date_from_any(value: Any) -> Optional[date]:
        """Thin forwarder -> ``instrument_master_service._date_from_any`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._date_from_any(value)

    @staticmethod
    def _bounded_samples(items: List[Dict[str, Any]], limit: int=10) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``instrument_master_service._bounded_samples`` (Stage 4B sunset)."""
        from quote_maintenance.instrument_master_service import InstrumentMasterService
        return InstrumentMasterService._bounded_samples(items, limit)

    async def get_delisted_a_share_quote_backfill_coverage(
        self, *, exchanges: Optional[List[str]]=None, delisted_year_start: Optional[int]=None,
        delisted_year_end: Optional[int]=None, instrument_ids: Optional[List[str]]=None,
        include_already_covered: bool=False, limit: Optional[int]=None, sample_limit: int=10
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``delisted_quote_backfill_service.get_delisted_a_share_quote_backfill_coverage`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "delisted_quote_backfill_service").get_delisted_a_share_quote_backfill_coverage(exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end, instrument_ids=instrument_ids, include_already_covered=include_already_covered, limit=limit, sample_limit=sample_limit)

    async def run_delisted_a_share_quote_backfill(
        self, *, exchanges: Optional[List[str]]=None, delisted_year_start: Optional[int]=None,
        delisted_year_end: Optional[int]=None,
        delisted_start_date: Optional[Union[str, date, datetime]]=None,
        delisted_end_date: Optional[Union[str, date, datetime]]=None,
        instrument_ids: Optional[List[str]]=None, include_already_covered: bool=False,
        limit: Optional[int]=None, dry_run: bool=True, per_instrument_timeout_sec: Optional[int]=None,
        fail_fast: bool=False, sample_limit: int=10, progress_log_every: int=25
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``delisted_quote_backfill_service.run_delisted_a_share_quote_backfill`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "delisted_quote_backfill_service").run_delisted_a_share_quote_backfill(exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end, delisted_start_date=delisted_start_date, delisted_end_date=delisted_end_date, instrument_ids=instrument_ids, include_already_covered=include_already_covered, limit=limit, dry_run=dry_run, per_instrument_timeout_sec=per_instrument_timeout_sec, fail_fast=fail_fast, sample_limit=sample_limit, progress_log_every=progress_log_every)

    def _build_index_metadata_rows(
        self, rows: List[Dict[str, Any]], *, raw_snapshot_hash: Optional[str]=None
    ) -> List[Dict[str, Any]]:
        """Thin forwarder -> ``index_master_service._build_index_metadata_rows`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "index_master_service")._build_index_metadata_rows(rows, raw_snapshot_hash=raw_snapshot_hash)

    async def sync_index_master(
        self, exchanges: Optional[List[str]]=None, *, target_date: Optional[date]=None,
        timeout_sec: Optional[int]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``index_master_service.sync_index_master`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "index_master_service").sync_index_master(exchanges, target_date=target_date, timeout_sec=timeout_sec)

    async def _maybe_sync_instrument_master_before_daily_update(
        self, exchanges: List[str], target_date: date, instrument_types: Optional[List[str]]=None,
        job_name: str='daily_data_update'
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._maybe_sync_instrument_master_before_daily_update`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._maybe_sync_instrument_master_before_daily_update(exchanges, target_date, instrument_types, job_name)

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

    async def _resolve_a_share_previous_trading_day(self, exchange: str, target_date: date) -> Optional[date]:
        """Thin forwarder -> ``instrument_master_service._resolve_a_share_previous_trading_day`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._resolve_a_share_previous_trading_day(exchange, target_date)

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
        self, *, exchanges: Optional[List[str]], job_name: str, job_type: str='current'
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._ensure_research_job_instrument_master_governance`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "instrument_master_service")._ensure_research_job_instrument_master_governance(exchanges=exchanges, job_name=job_name, job_type=job_type)

    def _attach_instrument_master_governance(
        self, result: Dict[str, Any], governance: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``instrument_master_service._attach_instrument_master_governance`` (Stage 4B sunset)."""
        return DataManager._resolve_dm_service(self, "instrument_master_service")._attach_instrument_master_governance(result, governance)

    async def resolve_hkex_current_universe(
        self, *, governance: Optional[Dict[str, Any]]=None, ensure_governance: bool=True,
        allowed_product_types: Optional[List[str]]=None
    ) -> Dict[str, Any]:
        """Thin forwarder -> ``hkex_master_service.resolve_hkex_current_universe`` (Stage 4B sunset)."""
        return await DataManager._resolve_dm_service(self, "hkex_master_service").resolve_hkex_current_universe(governance=governance, ensure_governance=ensure_governance, allowed_product_types=allowed_product_types)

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
