"""Domain adapter mixins composed into ``scheduler.tasks.ScheduledTasks``."""

from scheduler.adapters.base import (
    BaseSchedulerAdapterMixin,
    _ca_task_target,
    _domain_task_target,
    _quote_database_path,
    get_asyncio,
    get_backtest_data_maintenance,
    get_backtest_rollout_policy,
    get_cache_manager,
    get_config_manager,
    get_core_index_constituent_history_backfill,
    get_data_manager,
    get_date_utils,
    get_quote_database_path,
    get_scheduler_logger,
    get_subprocess,
)
from scheduler.adapters.corporate_actions import CorporateActionsAdapterMixin
from scheduler.adapters.corporate_actions_cninfo import (
    CorporateActionsCninfoAdapterMixin,
)
from scheduler.adapters.financials import FinancialsAdapterMixin
from scheduler.adapters.financials_disclosure import FinancialsDisclosureAdapterMixin
from scheduler.adapters.market_data import (
    MarketDataAdapterMixin,
    _aggregate_special_commodity_scope_results,
    _resolve_special_commodity_monthly_sync_window,
    _resolve_special_commodity_scope_run_window,
    _resolve_special_commodity_sync_window,
    _resolve_special_commodity_task_window,
    _special_commodity_scope_run_due,
)
from scheduler.adapters.market_data_futures import MarketDataFuturesAdapterMixin
from scheduler.adapters.master import MasterTasksAdapterMixin
from scheduler.adapters.operations import OperationsTasksAdapterMixin
from scheduler.adapters.quotes import QuoteTasksAdapterMixin
from scheduler.adapters.quotes_backfill import QuoteBackfillAdapterMixin
from scheduler.adapters.quotes_stages import (
    _apply_hkex_gap_guard,
    _disabled_backtest_stage,
    _run_backtest_stage,
    _run_index_constituent_history_stage,
    get_run_backtest_stage,
    get_run_index_constituent_history_stage,
)
from scheduler.adapters.research import ResearchTasksAdapterMixin
from scheduler.adapters.research_company import ResearchCompanyAdapterMixin

__all__ = [
    "BaseSchedulerAdapterMixin",
    "CorporateActionsAdapterMixin",
    "CorporateActionsCninfoAdapterMixin",
    "FinancialsAdapterMixin",
    "FinancialsDisclosureAdapterMixin",
    "MarketDataAdapterMixin",
    "MarketDataFuturesAdapterMixin",
    "MasterTasksAdapterMixin",
    "OperationsTasksAdapterMixin",
    "QuoteBackfillAdapterMixin",
    "QuoteTasksAdapterMixin",
    "ResearchCompanyAdapterMixin",
    "ResearchTasksAdapterMixin",
    "_aggregate_special_commodity_scope_results",
    "_apply_hkex_gap_guard",
    "_ca_task_target",
    "_disabled_backtest_stage",
    "_domain_task_target",
    "_quote_database_path",
    "_resolve_special_commodity_monthly_sync_window",
    "_resolve_special_commodity_scope_run_window",
    "_resolve_special_commodity_sync_window",
    "_resolve_special_commodity_task_window",
    "_run_backtest_stage",
    "_run_index_constituent_history_stage",
    "_special_commodity_scope_run_due",
    "get_asyncio",
    "get_backtest_data_maintenance",
    "get_backtest_rollout_policy",
    "get_cache_manager",
    "get_config_manager",
    "get_core_index_constituent_history_backfill",
    "get_data_manager",
    "get_date_utils",
    "get_quote_database_path",
    "get_run_backtest_stage",
    "get_run_index_constituent_history_stage",
    "get_scheduler_logger",
    "get_subprocess",
]
