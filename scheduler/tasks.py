"""Thin scheduler task facade and backward-compatible re-export registry.

All domain execution adapters live under ``scheduler.adapters/``; all pure
report formatting lives in ``scheduler.report_projector``,
``scheduler.report_formatters_*``, and ``research.futures.reporting``.

Existing imports and monkeypatches targeting ``scheduler.tasks.<symbol>`` are
preserved because adapter mixins resolve monkeypatchable collaborators through
``scheduler.adapters.base`` against ``sys.modules["scheduler.tasks"]``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import threading
import time as time_module
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from data_manager import DataManager, data_manager
from instrument_master_governance import MasterGovernanceRequirement
from research.backtest_data.corporate_action_history_backfill import (
    CanonicalCorporateActionHistoryBackfill,
)
from research.backtest_data.corporate_action_projection import (
    CanonicalCorporateActionProjector,
)
from research.backtest_data.financial_store import FinancialVintageStore
from research.backtest_data.index_constituent_history_backfill import (
    SUPPORTED_INDEXES,
    CoreIndexConstituentHistoryBackfill,
)
from research.backtest_data.maintenance import BacktestDataMaintenance
from research.backtest_data.rollout import BacktestRolloutPolicy
from research.futures.reporting import (
    _format_futures_market_data_scheduler_report,
    _format_futures_market_data_scheduler_reports,
    _futures_result_exchange_label,
    _futures_series_exchange,
    _summarize_futures_master_governance_results,
)
from scheduler.adapters import (
    BaseSchedulerAdapterMixin,
    CorporateActionsAdapterMixin,
    CorporateActionsCninfoAdapterMixin,
    FinancialsAdapterMixin,
    FinancialsDisclosureAdapterMixin,
    MarketDataAdapterMixin,
    MarketDataFuturesAdapterMixin,
    MasterTasksAdapterMixin,
    OperationsTasksAdapterMixin,
    QuoteBackfillAdapterMixin,
    QuoteTasksAdapterMixin,
    ResearchCompanyAdapterMixin,
    ResearchTasksAdapterMixin,
    _aggregate_special_commodity_scope_results,
    _apply_hkex_gap_guard,
    _ca_task_target,
    _disabled_backtest_stage,
    _domain_task_target,
    _quote_database_path,
    _resolve_special_commodity_monthly_sync_window,
    _resolve_special_commodity_scope_run_window,
    _resolve_special_commodity_sync_window,
    _resolve_special_commodity_task_window,
    _run_backtest_stage,
    _run_index_constituent_history_stage,
    _special_commodity_scope_run_due,
)
from scheduler.database_backup import (
    BACKUP_STATUS_FAILED,
    BACKUP_STATUS_SKIPPED,
    BACKUP_STATUS_SUCCESS,
    DatabaseBackupResult,
    DatabaseBackupRunResult,
    DatabaseBackupService,
)
from scheduler.job_config import JobConfig
from scheduler.report_projector import (
    ReportProjector,
    _annual_report_asset_reason_text,
    _annual_report_asset_report_data,
    _attach_instrument_master_governance_report,
    _business_profile_completed_items,
    _CANONICAL_BLOCKER_ZH,
    _CNINFO_DAILY_STATUS_MARK,
    _CNINFO_DAILY_STATUS_ZH,
    _daily_count,
    _daily_exchanges_zh,
    _daily_short_date,
    _daily_short_datetime,
    _daily_status_mark,
    _daily_status_zh,
    _EXCHANGE_ZH,
    _financial_vintage_stage_report,
    _format_a_share_canonical_factor_promotion_report,
    _format_a_share_canonical_factor_selection_report,
    _format_a_share_canonical_storage_report,
    _format_a_share_cninfo_corporate_action_report,
    _format_a_share_corporate_action_validation_report,
    _format_a_share_factor_rebuild_report,
    _format_a_share_historical_backfill_report,
    _format_broker_risk_control_scheduler_report,
    _format_canonical_corporate_action_history_report,
    _format_cninfo_access_report_line,
    _format_cninfo_corporate_action_llm_report,
    _format_cninfo_primary_daily_report,
    _format_cninfo_primary_factor_report,
    _format_cninfo_problem_detail_messages,
    _format_cninfo_resolution_governance_report,
    _format_cninfo_resolution_reset_report,
    _format_cninfo_special_action_discovery_report,
    _format_database_backup_notification,
    _format_financial_disclosure_scheduler_report,
    _format_financial_l1_import_scheduler_report,
    _format_fx_market_data_scheduler_report,
    _format_industry_index_analysis_scheduler_report,
    _format_industry_standard_scheduler_report,
    _format_instrument_master_governance_summary,
    _format_llm_rpm,
    _format_repair_universe_summary,
    _format_risk_free_rate_sync_report,
    _format_scheduler_status,
    _format_seconds_for_report,
    _format_shareholder_incremental_scheduler_report,
    _format_shareholder_shadow_scheduler_report,
    _format_source_mode,
    _format_special_commodity_scheduler_report,
    _format_special_commodity_warning,
    _format_valuation_history_scheduler_report,
    _format_valuation_input_scheduler_report,
    _join_zh,
    _unmapped_100ppi_names,
    report_projector,
)
from utils import config_manager, scheduler_logger
from utils.a_share_historical_backfill import (
    A_SHARE_BACKFILL_DEFAULT_SCOPES,
    A_SHARE_BACKFILL_OPTIONAL_SCOPES,
    A_SHARE_EXCHANGE_INCEPTION,
    AShareBackfillCheckpointStore,
    coerce_date,
    evaluate_calendar_coverage,
    normalize_a_share_backfill_parameters,
    normalize_string_list,
    serialize_checkpoint_parameters,
)
from utils.cache import cache_manager
from utils.date_utils import DateUtils, get_shanghai_time


class ScheduledTasks(
    BaseSchedulerAdapterMixin,
    QuoteTasksAdapterMixin,
    QuoteBackfillAdapterMixin,
    MasterTasksAdapterMixin,
    CorporateActionsAdapterMixin,
    CorporateActionsCninfoAdapterMixin,
    FinancialsAdapterMixin,
    FinancialsDisclosureAdapterMixin,
    ResearchTasksAdapterMixin,
    ResearchCompanyAdapterMixin,
    MarketDataAdapterMixin,
    MarketDataFuturesAdapterMixin,
    OperationsTasksAdapterMixin,
):
    """Scheduled task registry composed from thin domain adapter mixins."""


# Global singleton instance
scheduled_tasks = ScheduledTasks()

__all__ = [
    "A_SHARE_BACKFILL_DEFAULT_SCOPES",
    "A_SHARE_BACKFILL_OPTIONAL_SCOPES",
    "A_SHARE_EXCHANGE_INCEPTION",
    "AShareBackfillCheckpointStore",
    "BACKUP_STATUS_FAILED",
    "BACKUP_STATUS_SKIPPED",
    "BACKUP_STATUS_SUCCESS",
    "BacktestDataMaintenance",
    "BacktestRolloutPolicy",
    "CanonicalCorporateActionHistoryBackfill",
    "CanonicalCorporateActionProjector",
    "CoreIndexConstituentHistoryBackfill",
    "DataManager",
    "DatabaseBackupResult",
    "DatabaseBackupRunResult",
    "DatabaseBackupService",
    "DateUtils",
    "FinancialVintageStore",
    "JobConfig",
    "MasterGovernanceRequirement",
    "ReportProjector",
    "SUPPORTED_INDEXES",
    "ScheduledTasks",
    "_aggregate_special_commodity_scope_results",
    "_annual_report_asset_reason_text",
    "_annual_report_asset_report_data",
    "_apply_hkex_gap_guard",
    "_attach_instrument_master_governance_report",
    "_business_profile_completed_items",
    "_ca_task_target",
    "_CANONICAL_BLOCKER_ZH",
    "_CNINFO_DAILY_STATUS_MARK",
    "_CNINFO_DAILY_STATUS_ZH",
    "_daily_count",
    "_daily_exchanges_zh",
    "_daily_short_date",
    "_daily_short_datetime",
    "_daily_status_mark",
    "_daily_status_zh",
    "_disabled_backtest_stage",
    "_domain_task_target",
    "_EXCHANGE_ZH",
    "_financial_vintage_stage_report",
    "_format_a_share_canonical_factor_promotion_report",
    "_format_a_share_canonical_factor_selection_report",
    "_format_a_share_canonical_storage_report",
    "_format_a_share_cninfo_corporate_action_report",
    "_format_a_share_corporate_action_validation_report",
    "_format_a_share_factor_rebuild_report",
    "_format_a_share_historical_backfill_report",
    "_format_broker_risk_control_scheduler_report",
    "_format_canonical_corporate_action_history_report",
    "_format_cninfo_access_report_line",
    "_format_cninfo_corporate_action_llm_report",
    "_format_cninfo_primary_daily_report",
    "_format_cninfo_primary_factor_report",
    "_format_cninfo_problem_detail_messages",
    "_format_cninfo_resolution_governance_report",
    "_format_cninfo_resolution_reset_report",
    "_format_cninfo_special_action_discovery_report",
    "_format_database_backup_notification",
    "_format_financial_disclosure_scheduler_report",
    "_format_financial_l1_import_scheduler_report",
    "_format_futures_market_data_scheduler_report",
    "_format_futures_market_data_scheduler_reports",
    "_format_fx_market_data_scheduler_report",
    "_format_industry_index_analysis_scheduler_report",
    "_format_industry_standard_scheduler_report",
    "_format_instrument_master_governance_summary",
    "_format_llm_rpm",
    "_format_repair_universe_summary",
    "_format_risk_free_rate_sync_report",
    "_format_scheduler_status",
    "_format_seconds_for_report",
    "_format_shareholder_incremental_scheduler_report",
    "_format_shareholder_shadow_scheduler_report",
    "_format_source_mode",
    "_format_special_commodity_scheduler_report",
    "_format_special_commodity_warning",
    "_format_valuation_history_scheduler_report",
    "_format_valuation_input_scheduler_report",
    "_futures_result_exchange_label",
    "_futures_series_exchange",
    "_join_zh",
    "_quote_database_path",
    "_resolve_special_commodity_monthly_sync_window",
    "_resolve_special_commodity_scope_run_window",
    "_resolve_special_commodity_sync_window",
    "_resolve_special_commodity_task_window",
    "_run_backtest_stage",
    "_run_index_constituent_history_stage",
    "_special_commodity_scope_run_due",
    "_summarize_futures_master_governance_results",
    "_unmapped_100ppi_names",
    "asyncio",
    "cache_manager",
    "coerce_date",
    "config_manager",
    "data_manager",
    "date",
    "datetime",
    "evaluate_calendar_coverage",
    "get_shanghai_time",
    "hashlib",
    "json",
    "normalize_a_share_backfill_parameters",
    "normalize_string_list",
    "os",
    "report_projector",
    "scheduled_tasks",
    "scheduler_logger",
    "serialize_checkpoint_parameters",
    "subprocess",
    "sys",
    "threading",
    "time",
    "time_module",
    "timedelta",
    "Union",
]
