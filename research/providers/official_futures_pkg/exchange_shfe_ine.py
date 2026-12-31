"""SHFE and INE official futures payload parsers and product-spec helpers."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

from research.futures_market_data import (
    DEFAULT_P0_FUTURES_INSTRUMENTS,
    FuturesProductSpec,
    infer_contract_month,
)
from research.providers.official_futures_pkg.common import (
    OfficialFuturesContractBar,
    OfficialFuturesSourceUnavailable,
    _bar_quality_flag,
    _date_key,
    _first_number,
    _first_text,
    _number,
    _quality_warnings,
    _row_text,
    logger,
)
from research.providers.official_futures_pkg.html_helpers import (
    _as_string_list,
    _category_from_adapter_rules,
    _field_after_label,
    _first_quality_product_name,
    _html_links,
    _html_text_chunks,
    _is_low_quality_product_name,
    _is_shfe_family_non_futures_row,
    _is_standard_futures_contract_row,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _product_name_from_page_context,
    _strip_futures_product_suffix,
)
from utils.http_transport import create_requests_session


def _shfe_page_list_value(html: Any, key: str) -> str:
    text = str(html or "")
    pattern = r"[\"']" + re.escape(str(key)) + r"[\"']\s*:\s*[\"']([^\"']*)[\"']"
    match = re.search(pattern, text)
    if not match:
        return ""
    return match.group(1).strip()


class OfficialFuturesShfeIneMixin:
    """SHFE/INE daily payload parsing and product-specification scraping."""

    def _fetch_shfe_product_page_specs(
        self,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = "SHFE"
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
        if not target_symbol_set and not page_map:
            logger.info(
                "[OfficialFutures] SHFE product page specs require target symbols; skip broad discovery"
            )
            return {}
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
                    discovered_pages = self._discover_shfe_product_rule_pages(
                        discovery_html,
                        base_url=discovery_url,
                    )
                    for symbol_hint, url in discovered_pages.items():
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
                    spec = self._parse_shfe_product_page_html(
                        html,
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
            logger.warning("[OfficialFutures] SHFE product page spec partial failures=%s", failures)
        return specs

    def _discover_shfe_product_rule_pages(
        self,
        html: str,
        *,
        base_url: str,
    ) -> Dict[str, str]:
        pages: Dict[str, str] = {}
        for item in _html_links(html, base_url=base_url):
            href = str(item.get("href") or "").strip()
            title = str(item.get("text") or "").strip()
            if not href or not title:
                continue
            match = re.search(r"/products/futures/.*/([a-z]{1,3})_f/?$", href.lower())
            if not match:
                continue
            if any(token in title for token in ("期货", "历史", "附件", "附表", "手册", "规则", "仓库", "数据")):
                continue
            symbol_hint = match.group(1).upper()
            pages.setdefault(symbol_hint, href)
        return pages

    def _parse_shfe_product_page_html(
        self,
        html: str,
        *,
        symbol: str,
        source_url: str,
        adapter_cfg: Mapping[str, Any],
    ) -> FuturesProductSpec:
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
            or _field_after_label(texts, ("最小变动价位", "最小变动单位")),
            "trade_code": _shfe_page_list_value(html, "ContractSymbol")
            or _field_after_label(texts, ("交易代码", "合约代码")),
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
            exchange="SHFE",
            symbol=product_symbol,
            name=name,
            category=category,
            currency=currency or "CNY",
            unit=unit,
            contract_multiplier=multiplier,
            tick_size=tick_size,
            source_profile="exchange_official_product_rule_page",
            source_interface="official_shfe_product_page",
            source_url=source_url,
            quality_flag="official_product_spec_partial",
            evidence={
                "field_map": {key: value for key, value in field_map.items() if value},
                "source_limitations": [
                    "shfe_product_page_category_uses_governed_rules"
                    if category
                    else "shfe_product_page_does_not_provide_project_category",
                ],
                "category_rule_source": category_source if category else "",
            },
            field_sources=field_sources,
        )

    def _parse_shfe_payload(
        self,
        payload: Mapping[str, Any],
        *,
        trade_date: str,
        exchange: str,
    ) -> List[OfficialFuturesContractBar]:
        rows = payload.get("o_curinstrument") or []
        parsed: List[OfficialFuturesContractBar] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            delivery = str(row.get("DELIVERYMONTH") or "").strip()
            product_name = str(row.get("PRODUCTNAME") or "")
            if delivery in {"", "小计", "合计"} or "总计" in product_name:
                continue
            variety = _first_text(row, ("PRODUCTGROUPID", "PRODUCTID")).split("_")[0].upper()
            row_exchange = self._exchange_for_root_symbol(variety, default_exchange=exchange)
            contract = f"{variety}{delivery}".upper()
            if not _is_standard_futures_contract_row(row_exchange, variety, contract, row):
                continue
            interface = (
                "official_ine_daily_kx_dat"
                if row_exchange == "INE"
                else "official_shfe_daily_kx_dat"
            )
            parsed.append(
                OfficialFuturesContractBar(
                    exchange=row_exchange,
                    trade_date=_date_key(trade_date),
                    variety=variety,
                    contract=contract,
                    open=_number(row.get("OPENPRICE")),
                    high=_number(row.get("HIGHESTPRICE")),
                    low=_number(row.get("LOWESTPRICE")),
                    close=_number(row.get("CLOSEPRICE")),
                    settlement=_number(row.get("SETTLEMENTPRICE")),
                    volume=_number(row.get("VOLUME")),
                    open_interest=_number(row.get("OPENINTEREST")),
                    amount=_number(row.get("TURNOVER")),
                    source_interface=interface,
                    raw_payload=dict(row),
                    warnings=_quality_warnings(row, amount_unit="exchange_reported"),
                )
            )
        return parsed

    def _exchange_for_root_symbol(self, symbol: str, *, default_exchange: str) -> str:
        symbol_key = str(symbol or "").upper().strip()
        if not symbol_key:
            return str(default_exchange or "").upper()
        return self._root_symbol_exchange_lookup().get(symbol_key, str(default_exchange or "").upper())

    def _root_symbol_exchange_lookup(self) -> Dict[str, str]:
        """Build a governed root-symbol exchange map from registry and discovery config.

        SHFE and INE official pages share the same data family in practice.
        The parser therefore needs exchange ownership evidence before daily rows
        are used by master-data governance or continuous-series construction.
        """
        if self._root_symbol_exchange_map is not None:
            return self._root_symbol_exchange_map
        exchange_by_symbol: Dict[str, str] = {}

        def add(symbol: Any, exchange: Any) -> None:
            symbol_key = str(symbol or "").upper().strip()
            exchange_key = str(exchange or "").upper().strip()
            if not symbol_key or not exchange_key:
                return
            exchange_by_symbol.setdefault(symbol_key, exchange_key)

        for item in DEFAULT_P0_FUTURES_INSTRUMENTS:
            if not isinstance(item, Mapping):
                continue
            add(item.get("symbol"), item.get("exchange"))

        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapters = discovery_cfg.get("adapters") or {}
        if isinstance(adapters, Mapping):
            for exchange, adapter_cfg in adapters.items():
                exchange_key = str(exchange or "").upper()
                if not isinstance(adapter_cfg, Mapping):
                    continue
                known_products = adapter_cfg.get("known_products") or {}
                if isinstance(known_products, Mapping):
                    for symbol in known_products:
                        add(symbol, exchange_key)
                product_rule_pages = adapter_cfg.get("product_rule_pages") or {}
                if isinstance(product_rule_pages, Mapping):
                    for symbol in product_rule_pages:
                        add(symbol, exchange_key)
                category_rules = adapter_cfg.get("category_rules") or {}
                if isinstance(category_rules, Mapping):
                    for values in category_rules.values():
                        for token in _as_string_list(values):
                            token_key = str(token or "").upper().strip()
                            if re.fullmatch(r"[A-Z]{1,4}", token_key):
                                add(token_key, exchange_key)

        self._root_symbol_exchange_map = exchange_by_symbol
        return exchange_by_symbol
