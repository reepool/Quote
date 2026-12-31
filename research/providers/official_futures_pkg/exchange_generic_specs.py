"""Generic/config-driven official futures product-spec scraping and merging."""

from __future__ import annotations

import re
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

import requests

from research.futures_market_data import FuturesProductSpec
from research.providers.official_futures_pkg.common import (
    OfficialFuturesSourceUnavailable,
    _first_number,
    _number,
    _sanitize_official_futures_error_text,
    logger,
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.exchange_shfe_ine import _shfe_page_list_value
from research.providers.official_futures_pkg.html_helpers import (
    _as_string_list,
    _category_from_adapter_rules,
    _field_after_label,
    _first_quality_product_name,
    _handle_safeline_js_challenge,
    _html_links,
    _html_meta_refresh_url,
    _html_text_chunks,
    _is_low_quality_product_name,
    _looks_like_waf_challenge,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _product_name_from_page_context,
    _strip_futures_product_suffix,
)
from utils.http_transport import create_requests_session, request_get


def _is_generic_product_link(exchange: str, href: str, title: str) -> bool:
    exchange_key = str(exchange or "").upper()
    href_l = str(href or "").lower()
    title_text = str(title or "").strip()
    if not href_l or not title_text:
        return False
    excluded = (
        "行情",
        "统计",
        "公告",
        "新闻",
        "规则",
        "会员",
        "交割",
        "结算",
        "风险",
        "投资者",
        "下载",
        "english",
        "期权",
    )
    if any(token in title_text for token in excluded):
        return False
    if href_l.startswith("javascript:") or href_l.startswith("mailto:"):
        return False
    if exchange_key in {"SHFE", "INE"}:
        return bool(re.search(r"/products/futures/.*/[a-z]{1,3}_f/?$", href_l))
    if exchange_key == "CZCE":
        return "/cn/sspz/" in href_l or "/cn/jysj/pz/" in href_l
    return False


def _generic_product_symbol_hint(href: str, title: str) -> str:
    title_text = str(title or "").strip().upper()
    match = re.search(r"\b[A-Z]{1,3}\b", title_text)
    if match:
        return match.group(0)
    path_match = re.search(r"/([A-Z]{1,3})_F/?$", str(href or "").upper())
    if path_match:
        return path_match.group(1)
    path_tokens = [
        token
        for token in re.split(r"[/_.-]+", str(href or "").upper())
        if token
    ]
    for token in reversed(path_tokens):
        if re.fullmatch(r"[A-Z]{1,3}", token):
            return token
    return ""


class OfficialFuturesGenericSpecsMixin:
    """Generic/CFFEX/config-driven product-spec scraping and merging."""

    def fetch_exchange_product_specs_sync(
        self,
        exchange: str,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        """Fetch exchange-normalized root-product specifications when available."""
        exchange_key = str(exchange or "").upper()
        if exchange_key == "DCE" and self.dce_browser_enabled:
            future = self._get_dce_executor().submit(
                self._fetch_exchange_product_specs_sync,
                exchange_key,
                target_symbols,
            )
            return future.result()
        return self._fetch_exchange_product_specs_sync(exchange_key, target_symbols)

    def _fetch_exchange_product_specs_sync(
        self,
        exchange: str,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = str(exchange or "").upper()
        if exchange_key == "DCE":
            configured = self._configured_product_specs(exchange_key)
            payload = self._get_dce_browser_client().fetch_contract_info_payload()
            contract_specs = self._parse_dce_contract_info_payload(payload)
            try:
                official_pages = self._fetch_dce_product_page_specs(
                    {
                        **configured,
                        **contract_specs,
                    },
                    target_symbols=target_symbols,
                )
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning("[OfficialFutures] DCE product page specs unavailable: %s", exc)
                official_pages = {}
            specs = self._merge_product_specs(configured, contract_specs)
            specs = self._merge_product_specs(specs, official_pages)
            if specs:
                return specs
        if exchange_key == "GFEX":
            configured = self._configured_product_specs(exchange_key)
            try:
                official_pages = self._fetch_gfex_product_page_specs(target_symbols=target_symbols)
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning("[OfficialFutures] GFEX product page specs unavailable: %s", exc)
                official_pages = {}
            specs = self._merge_product_specs(configured, official_pages)
            if specs:
                return specs
        if exchange_key == "SHFE":
            configured = self._configured_product_specs(exchange_key)
            try:
                official_pages = self._fetch_shfe_product_page_specs(target_symbols=target_symbols)
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning("[OfficialFutures] SHFE product page specs unavailable: %s", exc)
                official_pages = {}
            specs = self._merge_product_specs(configured, official_pages)
            if specs:
                return specs
        if exchange_key == "CZCE":
            configured = self._configured_product_specs(exchange_key)
            try:
                reference_specs = self._fetch_czce_reference_data_product_specs(target_symbols=target_symbols)
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning("[OfficialFutures] CZCE reference-data product specs unavailable: %s", exc)
                reference_specs = {}
            try:
                listed_pages = self._fetch_czce_listed_product_page_specs(
                    target_specs={
                        **configured,
                        **reference_specs,
                    },
                    target_symbols=target_symbols,
                )
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning("[OfficialFutures] CZCE listed-product page specs unavailable: %s", exc)
                listed_pages = {}
            specs = self._merge_product_specs(configured, listed_pages)
            specs = self._merge_product_specs(specs, reference_specs)
            if specs:
                return specs
        if exchange_key == "INE":
            configured = self._configured_product_specs(exchange_key)
            try:
                official_pages = self._fetch_generic_product_page_specs(
                    exchange_key,
                    target_symbols=target_symbols,
                )
            except OfficialFuturesSourceUnavailable as exc:
                logger.warning(
                    "[OfficialFutures] %s product page specs unavailable: %s",
                    exchange_key,
                    exc,
                )
                official_pages = {}
            specs = self._merge_product_specs(configured, official_pages)
            if specs:
                return specs
        raise OfficialFuturesSourceUnavailable(f"official product spec unavailable for exchange: {exchange_key}")

    @staticmethod
    def _merge_product_specs(
        base: Mapping[str, FuturesProductSpec],
        override: Mapping[str, FuturesProductSpec],
    ) -> Dict[str, FuturesProductSpec]:
        merged: Dict[str, FuturesProductSpec] = {}
        for symbol in sorted(set(base) | set(override)):
            left = base.get(symbol)
            right = override.get(symbol)
            if left is None and right is not None:
                merged[symbol] = right
                continue
            if right is None and left is not None:
                merged[symbol] = left
                continue
            if left is None or right is None:
                continue
            field_sources: Dict[str, Any] = {}
            for field_name in ("name", "category", "currency", "unit", "contract_multiplier", "tick_size"):
                right_value = getattr(right, field_name)
                left_value = getattr(left, field_name)
                use_left_value = (
                    field_name == "name"
                    and right_value not in (None, "")
                    and left_value not in (None, "")
                    and _is_low_quality_product_name(right_value)
                )
                if right_value not in (None, "") and not use_left_value:
                    source = (right.field_sources or {}).get(field_name)
                    if source:
                        field_sources[field_name] = source
                elif left_value not in (None, ""):
                    source = (left.field_sources or {}).get(field_name)
                    if source:
                        field_sources[field_name] = source
            evidence = {
                **dict(left.evidence or {}),
                **dict(right.evidence or {}),
                "merged_sources": [
                    item for item in [
                        left.source_profile,
                        right.source_profile,
                    ] if item
                ],
            }
            complete = bool(
                (right.name or left.name)
                and (right.category or left.category)
                and (right.currency or left.currency)
                and (right.unit or left.unit)
            )
            merged[symbol] = FuturesProductSpec(
                exchange=right.exchange or left.exchange,
                symbol=symbol,
                name=(
                    left.name
                    if right.name and left.name and _is_low_quality_product_name(right.name)
                    else right.name or left.name
                ),
                category=right.category or left.category,
                currency=right.currency or left.currency or "CNY",
                unit=right.unit or left.unit,
                contract_multiplier=right.contract_multiplier
                if right.contract_multiplier is not None
                else left.contract_multiplier,
                tick_size=right.tick_size if right.tick_size is not None else left.tick_size,
                source_profile=right.source_profile or left.source_profile,
                source_interface=right.source_interface or left.source_interface,
                source_url=right.source_url or left.source_url,
                quality_flag="official_product_spec_complete" if complete else "official_product_spec_partial",
                evidence=evidence,
                field_sources=field_sources,
            )
        return merged

    def _fetch_generic_product_page_specs(
        self,
        exchange: str,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = str(exchange or "").upper()
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get(exchange_key) or {})
        configured_pages = adapter_cfg.get("product_rule_pages") or {}
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        page_map = {
            str(symbol).upper(): str(url)
            for symbol, url in (configured_pages.items() if isinstance(configured_pages, Mapping) else [])
            if str(symbol).strip()
            and str(url).strip()
            and (not target_symbol_set or str(symbol).upper() in target_symbol_set)
        }
        listing_pages = _as_string_list(
            adapter_cfg.get("listed_products_page")
            or self.GENERIC_LISTED_PRODUCTS_PAGES.get(exchange_key)
            or ""
        )
        failures: Dict[str, str] = {}
        with create_requests_session(tls_config=self.tls_config, headers=self.DEFAULT_HEADERS) as session:
            for discovery_url in listing_pages:
                try:
                    discovery_html = self._request_exchange_product_rule_page(
                        session,
                        exchange_key,
                        discovery_url,
                        "listed_products",
                    )
                    existing_urls = {str(url).rstrip("/") for url in page_map.values()}
                    for symbol_hint, url in self._discover_generic_product_rule_pages(
                        discovery_html,
                        exchange=exchange_key,
                        base_url=discovery_url,
                    ).items():
                        if target_symbol_set and symbol_hint not in target_symbol_set:
                            continue
                        if str(url).rstrip("/") in existing_urls:
                            continue
                        page_map.setdefault(symbol_hint, url)
                        existing_urls.add(str(url).rstrip("/"))
                except Exception as exc:
                    failures[f"{exchange_key}:listed_products:{discovery_url}"] = str(exc)
            specs: Dict[str, FuturesProductSpec] = {}
            for symbol_hint, url in sorted(page_map.items()):
                try:
                    html = self._request_exchange_product_rule_page(
                        session,
                        exchange_key,
                        url,
                        symbol_hint,
                    )
                    spec = self._parse_generic_product_page_html(
                        html,
                        exchange=exchange_key,
                        symbol=str(symbol_hint or ""),
                        source_url=url,
                        adapter_cfg=adapter_cfg,
                    )
                except Exception as exc:
                    failures[f"{exchange_key}:{symbol_hint}"] = str(exc)
                    continue
                if not spec.symbol:
                    continue
                if target_symbol_set and spec.symbol.upper() not in target_symbol_set:
                    continue
                specs[spec.symbol.upper()] = spec
        if failures:
            logger.warning("[OfficialFutures] %s product page spec partial failures=%s", exchange_key, failures)
        return specs

    def _discover_generic_product_rule_pages(
        self,
        html: str,
        *,
        exchange: str,
        base_url: str,
    ) -> Dict[str, str]:
        exchange_key = str(exchange or "").upper()
        pages: Dict[str, str] = {}
        for item in _html_links(html, base_url=base_url):
            href = str(item.get("href") or "").strip()
            title = str(item.get("text") or "").strip()
            if not href or not title:
                continue
            if not _is_generic_product_link(exchange_key, href, title):
                continue
            symbol_hint = _generic_product_symbol_hint(href, title)
            if not symbol_hint:
                symbol_hint = f"__PAGE_{len(pages) + 1}__"
            pages.setdefault(symbol_hint, href)
        return pages

    def _request_exchange_product_rule_page(
        self,
        session: requests.Session,
        exchange: str,
        url: str,
        symbol: str,
    ) -> str:
        exchange_key = str(exchange or "").upper()
        last_error: Optional[Exception] = None
        current_url = str(url or "")
        redirect_count = 0
        generic_failures = 0
        max_steps = self.retry_attempts + 8
        for attempt in range(1, max_steps + 1):
            self._wait_for_request_slot(exchange_key)
            try:
                response = resolve_facade_attr("request_get", request_get)(
                    current_url,
                    session=session,
                    tls_config=self.tls_config,
                    headers=self.DEFAULT_HEADERS,
                    timeout=self.timeout_seconds,
                )
                if _handle_safeline_js_challenge(session, response):
                    logger.info(
                        "[OfficialFutures] solved safeline product-page challenge exchange=%s symbol=%s url=%s",
                        exchange_key,
                        symbol,
                        current_url,
                    )
                    continue
                if self._is_challenge_response(response) or _looks_like_waf_challenge(getattr(response, "text", "")):
                    browser_html = self._fetch_product_rule_page_via_browser_if_supported(
                        exchange_key,
                        current_url,
                        symbol,
                    )
                    if browser_html:
                        return browser_html
                    raise OfficialFuturesSourceUnavailable(
                        f"{exchange_key.lower()}_product_page_challenge symbol={symbol}"
                    )
                response.raise_for_status()
                response.encoding = response.apparent_encoding or response.encoding
                refresh_url = _html_meta_refresh_url(response.text, base_url=current_url)
                if refresh_url and refresh_url != current_url and redirect_count < 5:
                    redirect_count += 1
                    current_url = refresh_url
                    logger.info(
                        "[OfficialFutures] product-page meta refresh exchange=%s symbol=%s next_url=%s",
                        exchange_key,
                        symbol,
                        current_url,
                    )
                    continue
                return response.text
            except Exception as exc:
                last_error = exc
                generic_failures += 1
                if generic_failures >= self.retry_attempts:
                    break
                if self.retry_backoff_seconds > 0:
                    sleep_seconds = self.retry_backoff_seconds * generic_failures
                    self._increment_metric(exchange_key, "retry_backoff_count", 1)
                    self._increment_metric(exchange_key, "retry_backoff_seconds", sleep_seconds)
                    time.sleep(sleep_seconds)
        raise OfficialFuturesSourceUnavailable(
            f"official {exchange_key} product page request failed symbol={symbol} url={url}: {last_error}"
        )

    def _fetch_product_rule_page_via_browser_if_supported(self, exchange: str, url: str, symbol: str) -> str:
        exchange_key = str(exchange or "").upper()
        if exchange_key not in {"SHFE", "INE", "CZCE"}:
            return ""
        try:
            html = self._get_product_page_browser_client().fetch_unprotected_page_html(
                str(url or "")
            )
        except Exception as exc:
            logger.warning(
                "[OfficialFutures] browser product-page fallback failed exchange=%s symbol=%s url=%s error=%s",
                exchange_key,
                symbol,
                url,
                exc,
            )
            return ""
        if not html or _looks_like_waf_challenge(html):
            logger.warning(
                "[OfficialFutures] browser product-page fallback returned challenge/empty exchange=%s symbol=%s url=%s",
                exchange_key,
                symbol,
                url,
            )
            return ""
        logger.info(
            "[OfficialFutures] browser product-page fallback succeeded exchange=%s symbol=%s url=%s html_len=%s",
            exchange_key,
            symbol,
            url,
            len(html),
        )
        return html

    def _parse_generic_product_page_html(
        self,
        html: str,
        *,
        exchange: str,
        symbol: str,
        source_url: str,
        adapter_cfg: Mapping[str, Any],
    ) -> FuturesProductSpec:
        exchange_key = str(exchange or "").upper()
        texts = _html_text_chunks(html)
        field_map = {
            "product_name": _first_quality_product_name(
                _shfe_page_list_value(html, "Product"),
                _shfe_page_list_value(html, "Underlying"),
                _field_after_label(texts, ("交易品种", "品种名称", "合约标的物", "合约标的", "标的物")),
                _product_name_from_page_context(texts, source_url=source_url, symbol=symbol),
            ),
            "trade_unit": _shfe_page_list_value(html, "ContractSize")
            or _shfe_page_list_value(html, "ContractMultiplier")
            or _field_after_label(texts, ("交易单位", "合约单位")),
            "quote_unit": _shfe_page_list_value(html, "PriceQuotation")
            or _field_after_label(texts, ("报价单位", "计价单位")),
            "tick_size": _shfe_page_list_value(html, "MinimumPriceFluctuation")
            or _field_after_label(texts, ("最小变动价位", "最小变动单位", "最小价格波动")),
            "trade_code": _shfe_page_list_value(html, "ContractSymbol")
            or _field_after_label(texts, ("交易代码", "合约代码", "品种代码", "代码")),
            "listing_exchange": _shfe_page_list_value(html, "ListingExchange"),
            "data_standard": _shfe_page_list_value(html, "data_standard"),
        }
        raw_symbol = str(field_map.get("trade_code") or "").strip().upper()
        if not raw_symbol and not str(symbol or "").startswith("__PAGE_"):
            raw_symbol = str(symbol or "").strip().upper()
        product_symbol = re.sub(r"[^A-Z]", "", raw_symbol)
        name = str(field_map.get("product_name") or "").strip()
        if _is_low_quality_product_name(name):
            name = _product_name_from_page_context(texts, source_url=source_url, symbol=product_symbol or symbol)
        quote_unit_text = str(field_map.get("quote_unit") or "").strip()
        unit = _normalize_domestic_quote_unit(quote_unit_text)
        currency = "CNY" if unit.startswith("CNY/") or "人民币" in quote_unit_text or "元" in quote_unit_text else ""
        multiplier = _first_number(field_map.get("trade_unit"))
        tick_size = _first_number(field_map.get("tick_size"))
        category, category_source = _category_from_adapter_rules(
            adapter_cfg,
            symbol=product_symbol,
            name=name,
            source_url=source_url,
            page_text=" ".join(texts[:300]),
        )
        field_sources = {
            field_name: {
                "source_type": "official_product_rule_page",
                "source_ref": source_url,
                "quality_flag": "official_product_rule_page",
            }
            for field_name, value in (
                ("name", name),
                ("currency", currency),
                ("unit", unit),
                ("contract_multiplier", multiplier),
                ("tick_size", tick_size),
            )
            if value not in (None, "")
        }
        if category:
            field_sources["category"] = {
                "source_type": "governed_rule_metadata",
                "source_ref": category_source,
                "quality_flag": "governed_rule_verified",
            }
        return FuturesProductSpec(
            exchange=exchange_key,
            symbol=product_symbol,
            name=name,
            category=category,
            currency=currency or "CNY",
            unit=unit,
            contract_multiplier=multiplier,
            tick_size=tick_size,
            source_profile="exchange_official_product_rule_page",
            source_interface=f"official_{exchange_key.lower()}_product_page",
            source_url=source_url,
            quality_flag="official_product_spec_partial",
            evidence={
                "field_map": {key: value for key, value in field_map.items() if value},
                "source_limitations": [
                    f"{exchange_key.lower()}_product_page_category_uses_governed_rules"
                    if category
                    else f"{exchange_key.lower()}_product_page_does_not_provide_project_category"
                ],
                "category_rule_source": category_source if category else "",
            },
            field_sources=field_sources,
        )

    def _configured_product_specs(self, exchange: str) -> Dict[str, FuturesProductSpec]:
        """Return governed product-rule metadata as normalized spec seed evidence."""
        exchange_key = str(exchange or "").upper()
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get(exchange_key) or {})
        known_products = adapter_cfg.get("known_products") or {}
        if not isinstance(known_products, Mapping):
            return {}
        specs: Dict[str, FuturesProductSpec] = {}
        for symbol, payload in known_products.items():
            if not isinstance(payload, Mapping):
                continue
            symbol_key = str(symbol or "").upper()
            if not symbol_key:
                continue
            source_ref = str(payload.get("source_url") or "config/11_futures.json")
            field_sources = {
                field_name: {
                    "source_type": "governed_rule_metadata",
                    "source_ref": source_ref,
                    "quality_flag": "governed_rule_verified",
                }
                for field_name in ("name", "category", "currency", "unit")
                if payload.get(field_name) not in (None, "")
            }
            specs[symbol_key] = FuturesProductSpec(
                exchange=exchange_key,
                symbol=symbol_key,
                name=str(payload.get("name") or ""),
                category=str(payload.get("category") or ""),
                currency=str(payload.get("currency") or "CNY"),
                unit=str(payload.get("unit") or ""),
                contract_multiplier=_number(payload.get("contract_multiplier")),
                tick_size=_number(payload.get("tick_size")),
                source_profile="governed_product_rule_metadata",
                source_interface="config_11_futures_master_data_discovery",
                source_url=source_ref,
                quality_flag="governed_rule_verified",
                evidence={
                    "source_limitations": [
                        "governed_local_rule_metadata_not_raw_official_payload",
                    ],
                },
                field_sources=field_sources,
            )
        return specs
