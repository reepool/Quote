"""Modular official domestic futures exchange daily-bar provider package."""

from __future__ import annotations

from research.providers.official_futures_pkg.common import (
    OFFICIAL_FUTURES_PARSER_VERSION,
    OfficialFuturesContractBar,
    OfficialFuturesDailyProbeResult,
    OfficialFuturesFailureClassification,
    OfficialFuturesSourceUnavailable,
    _bar_quality_flag,
    _compact_date,
    _contract_variety,
    _date_key,
    _default_dce_chrome_path,
    _first_number,
    _first_text,
    _hash_payload,
    _is_official_closed_response,
    _is_official_untraded_empty_ohlc_with_settlement,
    _number,
    _official_daily_url,
    _quality_warnings,
    _row_text,
    _sanitize_official_futures_error_text,
    _select_main_contract,
    _series_exchange,
    _series_variety,
    _source_interface_for_exchange,
    _today_key,
    _truncate_route_error_detail,
    classify_official_futures_failure,
    logger,
)
from research.providers.official_futures_pkg.dce_browser import DceOfficialBrowserClient
from research.providers.official_futures_pkg.exchange_czce import (
    _czce_listing_context,
    _is_czce_product_link,
    _normalize_czce_product_title,
)
from research.providers.official_futures_pkg.exchange_dce import (
    _is_dce_product_link_title,
    _normalize_dce_product_title,
)
from research.providers.official_futures_pkg.exchange_generic_specs import (
    _generic_product_symbol_hint,
    _is_generic_product_link,
)
from research.providers.official_futures_pkg.exchange_gfex import _gfex_meta_content
from research.providers.official_futures_pkg.exchange_shfe_ine import _shfe_page_list_value
from research.providers.official_futures_pkg.html_helpers import (
    _HtmlLinkExtractor,
    _HtmlTextExtractor,
    _as_string_list,
    _category_from_adapter_rules,
    _field_after_label,
    _find_safeline_pow_suffix,
    _first_quality_product_name,
    _handle_safeline_js_challenge,
    _html_links,
    _html_meta_refresh_url,
    _html_text_chunks,
    _is_low_quality_product_name,
    _is_shfe_family_non_futures_row,
    _is_standard_futures_contract_row,
    _looks_like_transient_challenge_shell,
    _looks_like_waf_challenge,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _product_name_from_page_context,
    _strip_futures_product_suffix,
)
from research.providers.official_futures_pkg.provider import OfficialFuturesMarketDataProvider

__all__ = [
    "OFFICIAL_FUTURES_PARSER_VERSION",
    "OfficialFuturesContractBar",
    "OfficialFuturesDailyProbeResult",
    "OfficialFuturesFailureClassification",
    "OfficialFuturesMarketDataProvider",
    "OfficialFuturesSourceUnavailable",
    "DceOfficialBrowserClient",
    "classify_official_futures_failure",
    "logger",
]
