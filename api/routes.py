"""Thin API router assembly and compatibility barrel for ``api.routers``.

All domain endpoints live in ``api/routers/*``. This module mounts domain
routers in route-precedence order and re-exports handlers and patched globals
(``data_manager``, ``config_manager``, store/service helpers) for compatibility.
"""

from fastapi import APIRouter

from data_manager import DataManager, data_manager  # noqa: F401
from utils import config_manager  # noqa: F401

from .data_query_contract import DataQueryRoute
from .routers import DOMAIN_ROUTERS
from .routers.common import (  # noqa: F401
    _backtest_financial_store,
    _backtest_quotes_store,
    _ca_read_service,
    _ca_review_target,
    _normalize_optional_query,
    _pit_panel_store,
    _query_default,
    _research_service_target,
    _resolve_adjustment_factor_series_version,
    _run_data_task_workload,
    get_backtest_query_service,
)
from .routers.backtest_data import (  # noqa: F401
    get_backtest_data_capabilities, get_backtest_index_constituents,
    get_backtest_market_state, get_backtest_price_limits,
    get_financial_facts_as_of, list_canonical_corporate_actions,
)
from .routers.financials import (  # noqa: F401
    get_financial_pit_cross_section, get_financial_pit_panel,
    get_financial_pit_coverage, get_financial_pit_changes,
    get_industries_as_of, get_research_financial_summary,
    get_research_shareholders, get_research_shareholder_readiness,
    get_research_financial_statements, get_research_financial_statements_history,
    get_research_valuation_history, get_research_financial_statements_readiness,
    get_research_valuation_readiness, get_research_relative_valuation,
    get_research_valuation_percentile, get_research_dcf_valuation,
    get_research_dcf_model_profiles, get_research_dcf_assumptions,
    refresh_research_dcf_assumptions, download_research_dcf_workbook,
    get_research_dcf_readiness, get_research_dcf_input_gaps,
)
from .routers.system import (  # noqa: F401
    health_check, get_system_status,
    get_worker_runs,
)
from .routers.instruments import (  # noqa: F401
    get_instruments, get_instrument_by_symbol,
    get_hkex_master_review_required, list_hkex_manual_review_evidence,
    append_hkex_manual_review_evidence, get_instrument_by_id,
)
from .routers.research_industry import (  # noqa: F401
    get_research_company_industry, get_research_company_industry_as_of,
    list_research_risk_free_rate_series, get_research_risk_free_rate,
    get_research_industry_standard_readiness, list_research_industry_taxonomy,
    list_research_industry_component_sets, list_research_industry_index_analysis,
    get_research_industry_index_analysis_latest, get_research_industry_index_analysis_latest_by_taxonomy,
    list_research_official_industry_mappings, get_research_official_industry_mapping,
    list_research_official_industry_mapping_backlog, list_research_official_mapping_override_candidates,
    get_research_official_mapping_override_review,
)
from .routers.research_commodity import (  # noqa: F401
    get_research_special_commodity_dictionary, get_research_special_commodity_series,
    get_research_special_commodity_observations, get_research_special_commodity_diagnostics,
    get_research_special_commodity_policy_events, get_research_special_commodity_policy_candidates,
    review_research_special_commodity_policy_candidate_by_ref, review_research_special_commodity_policy_candidate,
    get_research_special_commodity_source_documents, get_research_special_commodity_indicators,
    get_research_special_commodity_series_candidates, run_research_special_commodity_series_catalog_sync,
    run_research_special_commodity_policy_discovery, run_research_special_commodity_price_sync,
    run_research_special_commodity_calendar_governance, get_research_futures_readiness,
    get_research_futures_instruments, get_research_futures_dictionary,
    get_research_futures_instrument_detail, get_research_futures_contracts,
    get_research_futures_contract_prices, get_research_futures_series,
    get_research_futures_default_prices, get_research_futures_calendar,
    get_research_futures_trading_day_governance, run_research_futures_official_calendar_backfill,
    get_research_futures_calendar_evidence, get_research_futures_target_dates,
    get_research_futures_source_manifests, get_research_futures_mapping,
    get_research_futures_prices, get_research_futures_cycle_diagnostics,
    get_research_futures_spreads, get_research_futures_spread_values,
    get_research_company_futures_exposure,
)
from .routers.research import (  # noqa: F401
    get_research_company_overview, get_research_company_profile,
    get_research_company_business_profile, get_research_company_business_profile_history,
    get_research_company_commodity_exposures, get_research_business_profile_review_queue,
    get_research_metadata_readiness, get_research_technical_cache_readiness,
    get_research_fx_readiness, get_research_fx_dictionary,
    get_research_fx_series, get_research_fx_rates,
    convert_research_fx_rate, get_research_fx_indices,
    get_research_fx_index_observations, get_research_analyst_coverage,
    get_research_reports, get_research_sentiment_events,
    get_research_beta, get_research_risk,
    get_research_technical_summary, get_research_technical_indicators,
)
from .routers.quotes import (  # noqa: F401
    get_latest_change_watermark, get_data_changes,
    get_daily_quote_changes, get_daily_quotes,
    get_quotes_coverage, get_latest_quotes,
)
from .routers.corporate_actions import (  # noqa: F401
    get_xdxr_audit_events, get_adjustment_factor_observations,
    get_official_corporate_action_observations, get_official_corporate_action_coverage,
    get_corporate_action_effective_date_evidence, get_corporate_action_resolution_states,
    get_corporate_action_document_artifacts, get_corporate_action_llm_analyses,
    get_corporate_action_resolution_review_queue, get_corporate_action_resolution_reviews,
    get_corporate_action_resolved_terms, review_corporate_action_resolution,
    review_corporate_action_asymmetric_override, review_corporate_action_resolutions_batch,
    get_canonical_adjustment_factors, get_adjustment_factor_quality,
    get_adjustment_factor_decisions,
)
from .routers.market_data import (  # noqa: F401
    update_data, download_historical_data,
    get_download_progress, get_data_gaps,
    fill_data_gaps, get_data_quality_report,
    get_trading_calendar, get_next_trading_day,
    get_previous_trading_day, get_data_statistics,
    validate_data,
)

router = APIRouter(route_class=DataQueryRoute)
for _domain_router in DOMAIN_ROUTERS:
    router.include_router(_domain_router)
