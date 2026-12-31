"""Official domestic futures exchange daily-bar provider (compatibility facade).

Implementation lives under ``research.providers.official_futures_pkg``; this
module preserves the historical import path and monkeypatch surface.
"""

from __future__ import annotations

import time

from research.providers.dce_browser_proxy import DceBrowserProxyForwarder
from research.providers.nodriver_session import (
    reclaim_nodriver_user_data_dir,
    start_nodriver_with_reclaim,
)
from research.providers.official_futures_pkg import (
    OFFICIAL_FUTURES_PARSER_VERSION,
    DceOfficialBrowserClient,
    OfficialFuturesContractBar,
    OfficialFuturesDailyProbeResult,
    OfficialFuturesFailureClassification,
    OfficialFuturesMarketDataProvider,
    OfficialFuturesSourceUnavailable,
    _HtmlLinkExtractor,
    _HtmlTextExtractor,
    _as_string_list,
    _bar_quality_flag,
    _category_from_adapter_rules,
    _compact_date,
    _contract_variety,
    _czce_listing_context,
    _date_key,
    _default_dce_chrome_path,
    _field_after_label,
    _find_safeline_pow_suffix,
    _first_number,
    _first_quality_product_name,
    _first_text,
    _generic_product_symbol_hint,
    _gfex_meta_content,
    _handle_safeline_js_challenge,
    _hash_payload,
    _html_links,
    _html_meta_refresh_url,
    _html_text_chunks,
    _is_czce_product_link,
    _is_dce_product_link_title,
    _is_generic_product_link,
    _is_low_quality_product_name,
    _is_official_closed_response,
    _is_official_untraded_empty_ohlc_with_settlement,
    _is_shfe_family_non_futures_row,
    _is_standard_futures_contract_row,
    _looks_like_transient_challenge_shell,
    _looks_like_waf_challenge,
    _normalize_czce_product_title,
    _normalize_dce_product_title,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _number,
    _official_daily_url,
    _product_name_from_page_context,
    _quality_warnings,
    _row_text,
    _sanitize_official_futures_error_text,
    _select_main_contract,
    _series_exchange,
    _series_variety,
    _shfe_page_list_value,
    _source_interface_for_exchange,
    _strip_futures_product_suffix,
    _today_key,
    _truncate_route_error_detail,
    classify_official_futures_failure,
    logger,
)
from utils.http_transport import HttpTlsConfig, create_requests_session, request_get, request_post
from utils.proxy_patch_runtime import AkshareProxyLease, acquire_akshare_proxy_lease

__all__ = [
    "OFFICIAL_FUTURES_PARSER_VERSION",
    "OfficialFuturesContractBar",
    "OfficialFuturesDailyProbeResult",
    "OfficialFuturesFailureClassification",
    "OfficialFuturesMarketDataProvider",
    "OfficialFuturesSourceUnavailable",
    "DceOfficialBrowserClient",
    "DceBrowserProxyForwarder",
    "AkshareProxyLease",
    "HttpTlsConfig",
    "acquire_akshare_proxy_lease",
    "classify_official_futures_failure",
    "create_requests_session",
    "logger",
    "reclaim_nodriver_user_data_dir",
    "request_get",
    "request_post",
    "start_nodriver_with_reclaim",
    "time",
]
