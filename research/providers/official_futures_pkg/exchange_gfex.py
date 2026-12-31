"""GFEX official futures payload parsers and product-spec helpers."""

from __future__ import annotations

import re
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

import requests

from research.futures_market_data import (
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
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.html_helpers import (
    _category_from_adapter_rules,
    _field_after_label,
    _first_quality_product_name,
    _handle_safeline_js_challenge,
    _html_links,
    _html_meta_refresh_url,
    _html_text_chunks,
    _is_low_quality_product_name,
    _is_standard_futures_contract_row,
    _looks_like_waf_challenge,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _strip_futures_product_suffix,
)
from utils.http_transport import create_requests_session, request_get


def _gfex_meta_content(html: str, name: str) -> str:
    pattern = (
        r"<meta[^>]+name=[\"']"
        + re.escape(name)
        + r"[\"'][^>]+content=[\"']([^\"']+)[\"'][^>]*>"
    )
    match = re.search(pattern, str(html or ""), flags=re.IGNORECASE)
    return match.group(1).strip() if match else ""


class OfficialFuturesGfexMixin:
    """GFEX daily payload parsing and product-specification scraping."""

    def _fetch_gfex_product_page_specs(
        self,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get("GFEX") or {})
        configured_pages = adapter_cfg.get("product_rule_pages") or {}
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        page_map = {
            **{
                str(symbol).upper(): str(url)
                for symbol, url in (configured_pages.items() if isinstance(configured_pages, Mapping) else [])
                if str(symbol).strip() and str(url).strip()
                and (not target_symbol_set or str(symbol).upper() in target_symbol_set)
            },
        }
        specs: Dict[str, FuturesProductSpec] = {}
        failures: Dict[str, str] = {}
        with create_requests_session(tls_config=self.tls_config, headers=self.GFEX_PRODUCT_PAGE_HEADERS) as session:
            if not target_symbol_set or len(page_map) < len(target_symbol_set):
                discovery_url = str(adapter_cfg.get("listed_products_page") or self.GFEX_LISTED_PRODUCTS_PAGE)
                try:
                    discovery_html = self._request_gfex_product_rule_page(
                        session,
                        discovery_url,
                        "listed_products",
                    )
                    existing_urls = {str(url).rstrip("/") for url in page_map.values()}
                    for symbol_hint, url in self._discover_gfex_product_rule_pages(
                        discovery_html,
                        base_url=discovery_url,
                    ).items():
                        if str(url).rstrip("/") in existing_urls:
                            continue
                        page_map.setdefault(symbol_hint, url)
                        existing_urls.add(str(url).rstrip("/"))
                except Exception as exc:
                    logger.warning("[OfficialFutures] GFEX product page auto-discovery unavailable: %s", exc)
            for symbol, url in sorted(page_map.items()):
                try:
                    html = self._request_gfex_product_rule_page(session, url, symbol)
                    spec = self._parse_gfex_product_page_html(
                        html,
                        symbol=symbol,
                        source_url=url,
                        adapter_cfg=adapter_cfg,
                    )
                except Exception as exc:
                    failures[symbol] = str(exc)
                    continue
                if spec.symbol:
                    specs[spec.symbol] = spec
        if failures:
            logger.warning("[OfficialFutures] GFEX product page spec partial failures=%s", failures)
        return specs

    def _discover_gfex_product_rule_pages(self, html: str, *, base_url: str) -> Dict[str, str]:
        links = _html_links(html, base_url=base_url)
        pages: Dict[str, str] = {}
        for item in links:
            href = str(item.get("href") or "").strip()
            title = str(item.get("text") or "").strip()
            if not href or not title:
                continue
            if "redirect_firstchannel" in href.lower():
                continue
            if "/gfex/" not in href.lower() or not href.lower().endswith("/sspz.shtml"):
                continue
            if title in {"上市品种", "品种/指数"}:
                continue
            pages.setdefault(title, href)
        return pages

    def _request_gfex_product_rule_page(self, session: requests.Session, url: str, symbol: str) -> str:
        last_error: Optional[Exception] = None
        challenge_retry_limit = self._challenge_retry_attempts_for_exchange("GFEX")
        max_attempts = self.retry_attempts + challenge_retry_limit + 1
        generic_failures = 0
        challenge_retries = 0
        for attempt in range(1, max_attempts + 1):
            self._wait_for_request_slot("GFEX")
            try:
                response = resolve_facade_attr("request_get", request_get)(
                    url,
                    session=session,
                    tls_config=self.tls_config,
                    headers=self.GFEX_PRODUCT_PAGE_HEADERS,
                    timeout=self.timeout_seconds,
                )
                if getattr(response, "status_code", None) == 567:
                    self._increment_metric("GFEX", "challenge_count", 1)
                    raise OfficialFuturesSourceUnavailable(
                        f"gfex_product_page_challenge symbol={symbol} http_status=567"
                    )
                response.raise_for_status()
                response.encoding = response.apparent_encoding or response.encoding
                return response.text
            except Exception as exc:
                last_error = exc
                if "gfex_product_page_challenge" in str(exc).lower():
                    if challenge_retries >= challenge_retry_limit:
                        break
                    challenge_retries += 1
                    backoff = self._challenge_backoff_for_exchange("GFEX")
                    if backoff > 0:
                        sleep_seconds = backoff * challenge_retries
                        self._increment_metric("GFEX", "challenge_backoff_count", 1)
                        self._increment_metric("GFEX", "challenge_backoff_seconds", sleep_seconds)
                        time.sleep(sleep_seconds)
                    continue
                generic_failures += 1
                if generic_failures >= self.retry_attempts:
                    break
                if self.retry_backoff_seconds > 0:
                    sleep_seconds = self.retry_backoff_seconds * generic_failures
                    self._increment_metric("GFEX", "retry_backoff_count", 1)
                    self._increment_metric("GFEX", "retry_backoff_seconds", sleep_seconds)
                    time.sleep(sleep_seconds)
        raise OfficialFuturesSourceUnavailable(
            f"official GFEX product page request failed symbol={symbol} url={url}: {last_error}"
        )

    def _parse_gfex_product_page_html(
        self,
        html: str,
        *,
        symbol: str,
        source_url: str,
        adapter_cfg: Optional[Mapping[str, Any]] = None,
    ) -> FuturesProductSpec:
        texts = _html_text_chunks(html)
        field_map = {
            "product_name": _field_after_label(texts, ("交易品种",)) or _gfex_meta_content(html, "ColumnName"),
            "trade_unit": _field_after_label(texts, ("交易单位",)),
            "quote_unit": _field_after_label(texts, ("报价单位",)),
            "tick_size": _field_after_label(texts, ("最小变动价位",)),
            "trade_code": _field_after_label(texts, ("交易代码",)),
        }
        raw_symbol = str(field_map.get("trade_code") or "").strip().upper()
        if not raw_symbol and not str(symbol or "").startswith("__PAGE_"):
            raw_symbol = str(symbol or "").strip().upper()
        product_symbol = re.sub(r"[^A-Z]", "", raw_symbol)
        name = str(field_map.get("product_name") or "").strip()
        quote_unit_text = str(field_map.get("quote_unit") or "").strip()
        unit = _normalize_domestic_quote_unit(quote_unit_text)
        currency = "CNY" if unit.startswith("CNY/") or "人民币" in quote_unit_text or "元" in quote_unit_text else ""
        multiplier = _first_number(field_map.get("trade_unit"))
        tick_size = _first_number(field_map.get("tick_size"))
        category, category_source = _category_from_adapter_rules(
            adapter_cfg or {},
            symbol=product_symbol,
            name=name,
            source_url=source_url,
            page_text=" ".join(texts[:300]),
        )
        source_ref = source_url
        field_sources = {
            field_name: {
                "source_type": "official_product_rule_page",
                "source_ref": source_ref,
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
            exchange="GFEX",
            symbol=product_symbol,
            name=name,
            category=category,
            currency=currency or "CNY",
            unit=unit,
            contract_multiplier=multiplier,
            tick_size=tick_size,
            source_profile="exchange_official_product_rule_page",
            source_interface="official_gfex_product_page",
            source_url=source_url,
            quality_flag="official_product_spec_complete" if category and name and unit and currency else "official_product_spec_partial",
            evidence={
                "field_map": {key: value for key, value in field_map.items() if value},
                "source_limitations": [
                    "gfex_product_page_category_uses_governed_rules"
                    if category
                    else "gfex_product_page_does_not_provide_project_category"
                ],
                "category_rule_source": category_source if category else "",
            },
            field_sources=field_sources,
        )

    def _parse_gfex_payload(
        self,
        payload: Mapping[str, Any],
        *,
        trade_date: str,
    ) -> List[OfficialFuturesContractBar]:
        rows = payload.get("data") or []
        parsed: List[OfficialFuturesContractBar] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            variety_text = str(row.get("variety") or "")
            variety = str(row.get("varietyOrder") or "").strip().upper()
            delivery = str(row.get("delivMonth") or "").strip()
            if not variety or not delivery or "小计" in variety_text or "总计" in variety_text:
                continue
            contract = f"{variety}{delivery}".upper()
            if not _is_standard_futures_contract_row("GFEX", variety, contract, row):
                continue
            parsed.append(
                OfficialFuturesContractBar(
                    exchange="GFEX",
                    trade_date=_date_key(trade_date),
                    variety=variety,
                    contract=contract,
                    open=_number(row.get("open")),
                    high=_number(row.get("high")),
                    low=_number(row.get("low")),
                    close=_number(row.get("close")),
                    settlement=_number(row.get("clearPrice")),
                    volume=_number(row.get("volumn")),
                    open_interest=_number(row.get("openInterest")),
                    amount=_number(row.get("turnover")),
                    source_interface="official_gfex_ti_day_quotes",
                    raw_payload=dict(row),
                    warnings=_quality_warnings(row, amount_unit="exchange_reported"),
                )
            )
        return parsed
