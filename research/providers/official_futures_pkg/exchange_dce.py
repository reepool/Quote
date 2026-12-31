"""DCE official futures payload parsers, direct HTTP request, and product-spec helpers."""

from __future__ import annotations

import json
import re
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
    _compact_date,
    _contract_variety,
    _date_key,
    _first_number,
    _first_text,
    _is_official_closed_response,
    _number,
    _quality_warnings,
    _row_text,
    logger,
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.html_helpers import (
    _field_after_label,
    _first_quality_product_name,
    _html_links,
    _html_text_chunks,
    _is_standard_futures_contract_row,
    _normalize_domestic_quote_unit,
    _normalize_label,
    _strip_futures_product_suffix,
)
from utils.http_transport import request_post


def _normalize_dce_product_title(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    text = re.sub(r"\s+", "", text)
    replacements = (
        ("（", "("),
        ("）", ")"),
        ("１", "1"),
        ("２", "2"),
        ("３", "3"),
        ("４", "4"),
        ("５", "5"),
        ("６", "6"),
        ("７", "7"),
        ("８", "8"),
        ("９", "9"),
        ("０", "0"),
    )
    for old, new in replacements:
        text = text.replace(old, new)
    for token in (
        "期货/期权",
        "期货期权",
        "月均价期货",
        "月均价",
        "期货",
        "期权",
        "合约",
        "专区",
    ):
        text = text.replace(token, "")
    text = re.sub(r"[/／()（）,，、·]", "", text)
    return text.lower()


def _is_dce_product_link_title(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    excluded = (
        "行情",
        "统计",
        "参数",
        "日历",
        "交割",
        "业务",
        "规则",
        "公告",
        "指数",
        "工具",
        "会员",
        "新闻",
        "数据",
    )
    if any(token in text for token in excluded):
        return False
    return "期货" in text or "期权" in text


class OfficialFuturesDceMixin:
    """DCE daily payload parsing, direct request, and product-specification scraping."""

    def _fetch_dce_product_page_specs(
        self,
        target_specs: Optional[Mapping[str, FuturesProductSpec]] = None,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get("DCE") or {})
        configured_pages = adapter_cfg.get("product_rule_pages") or {}
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        page_map = {
            str(symbol).upper(): str(url)
            for symbol, url in (configured_pages.items() if isinstance(configured_pages, Mapping) else [])
            if str(symbol).strip() and str(url).strip()
            and (not target_symbol_set or str(symbol).upper() in target_symbol_set)
        }
        if not target_symbol_set and not page_map:
            return {}
        client = self._get_dce_browser_client()
        discovery_url = str(adapter_cfg.get("listed_products_page") or self.DCE_LISTED_PRODUCTS_PAGE)
        try:
            discovery_html = client.fetch_page_html(discovery_url)
            discovery_targets = {
                symbol: spec for symbol, spec in (target_specs or {}).items()
                if not target_symbol_set or str(symbol or spec.symbol or "").upper() in target_symbol_set
            }
            for symbol, url in self._discover_dce_product_rule_pages(
                discovery_html,
                discovery_targets,
                base_url=discovery_url,
            ).items():
                page_map.setdefault(symbol, url)
        except Exception as exc:
            logger.warning("[OfficialFutures] DCE product page auto-discovery unavailable: %s", exc)
        if not page_map:
            return {}
        specs: Dict[str, FuturesProductSpec] = {}
        failures: Dict[str, str] = {}
        for symbol, url in sorted(page_map.items()):
            symbol_key = str(symbol or "").upper().strip()
            if not symbol_key or not str(url or "").strip():
                continue
            try:
                html = client.fetch_page_html(str(url))
                spec = self._parse_dce_product_page_html(html, symbol=symbol_key, source_url=str(url))
            except Exception as exc:
                failures[symbol_key] = str(exc)
                continue
            if spec.symbol:
                specs[spec.symbol] = spec
        if failures:
            logger.warning("[OfficialFutures] DCE product page spec partial failures=%s", failures)
        return specs

    def _discover_dce_product_rule_pages(
        self,
        html: str,
        target_specs: Mapping[str, FuturesProductSpec],
        *,
        base_url: str,
    ) -> Dict[str, str]:
        links = _html_links(html, base_url=base_url)
        product_links = [
            item for item in links
            if _is_dce_product_link_title(item.get("text", ""))
            and "/dce/channel/list/" in str(item.get("href", ""))
        ]
        pages: Dict[str, str] = {}
        for symbol, spec in target_specs.items():
            symbol_key = str(symbol or spec.symbol or "").upper()
            if not symbol_key:
                continue
            name = str(spec.name or "").strip()
            if not name:
                continue
            expected = _normalize_dce_product_title(name)
            if not expected:
                continue
            matches = [
                item for item in product_links
                if expected and expected in _normalize_dce_product_title(item.get("text", ""))
            ]
            if not matches:
                continue
            # Prefer the shorter title when duplicate desktop/mobile nav links exist.
            best = sorted(matches, key=lambda item: (len(str(item.get("text") or "")), str(item.get("href") or "")))[0]
            pages[symbol_key] = str(best.get("href") or "")
        return pages

    def _parse_dce_product_page_html(self, html: str, *, symbol: str, source_url: str) -> FuturesProductSpec:
        texts = _html_text_chunks(html)
        field_map = {
            "product_name": _field_after_label(texts, ("交易品种", "品种名称")),
            "trade_unit": _field_after_label(texts, ("交易单位", "合约单位")),
            "quote_unit": _field_after_label(texts, ("报价单位",)),
            "tick_size": _field_after_label(texts, ("最小变动价位", "最小变动单位")),
            "trade_code": _field_after_label(texts, ("交易代码", "合约代码")),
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
        return FuturesProductSpec(
            exchange="DCE",
            symbol=product_symbol,
            name=name,
            currency=currency or "CNY",
            unit=unit,
            contract_multiplier=multiplier,
            tick_size=tick_size,
            source_profile="exchange_official_product_rule_page",
            source_interface="official_dce_product_page",
            source_url=source_url,
            quality_flag="official_product_spec_partial",
            evidence={
                "field_map": {key: value for key, value in field_map.items() if value},
                "source_limitations": [
                    "dce_product_page_does_not_provide_project_category",
                ],
            },
            field_sources=field_sources,
        )

    def _parse_dce_contract_info_payload(self, payload: Mapping[str, Any]) -> Dict[str, FuturesProductSpec]:
        rows = payload.get("data") or []
        specs: Dict[str, FuturesProductSpec] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            contract = str(row.get("contractId") or "").strip().upper()
            symbol = str(row.get("varietyOrder") or "").strip().upper()
            if not symbol:
                symbol = _contract_variety(contract)
            if not symbol:
                continue
            name = str(row.get("variety") or "").strip()
            if "小计" in name or "总计" in name:
                continue
            multiplier = _number(row.get("unit"))
            tick = _number(row.get("tick"))
            existing = specs.get(symbol)
            evidence_rows = list((existing.evidence or {}).get("sample_rows") or []) if existing else []
            if len(evidence_rows) < 3:
                evidence_rows.append({
                    key: row.get(key)
                    for key in (
                        "contractId",
                        "variety",
                        "varietyOrder",
                        "unit",
                        "tick",
                        "startTradeDate",
                        "endTradeDate",
                        "endDeliveryDate",
                    )
                    if key in row
                })
            specs[symbol] = FuturesProductSpec(
                exchange="DCE",
                symbol=symbol,
                name=name or (existing.name if existing else ""),
                currency="CNY",
                contract_multiplier=(
                    multiplier
                    if multiplier is not None
                    else (existing.contract_multiplier if existing else None)
                ),
                tick_size=tick if tick is not None else (existing.tick_size if existing else None),
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_contract_info",
                source_url="http://www.dce.com.cn/dcereport/publicweb/tradepara/contractInfo",
                quality_flag="official_product_spec_partial",
                evidence={
                    "source_limitations": [
                        "dce_contract_info_unit_is_contract_trading_unit_not_quote_unit",
                        "dce_contract_info_does_not_provide_project_category",
                    ],
                    "sample_rows": evidence_rows,
                },
            )
        return specs

    def _request_dce_payload_direct(self, session: requests.Session, trade_date: str) -> Any:
        response = resolve_facade_attr("request_post", request_post)(
            "http://www.dce.com.cn/dcereport/publicweb/dailystat/dayQuotes",
            session=session,
            tls_config=self.tls_config,
            json={
                "contractId": "",
                "lang": None,
                "optionSeries": "",
                "statisticsType": 0,
                "tradeDate": _compact_date(trade_date),
                "tradeType": "0",
                "varietyId": "all",
            },
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        payload = response.json()
        if isinstance(payload, Mapping) and payload.get("success") is False:
            raise OfficialFuturesSourceUnavailable(
                "official DCE /dcereport/publicweb/dailystat/dayQuotes "
                f"business failure: {payload.get('msg') or payload.get('code')}"
            )
        return payload

    def _parse_dce_payload(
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
            variety_name = str(row.get("variety") or "")
            contract = str(row.get("contractId") or "").strip().upper()
            if not contract or "小计" in variety_name or "总计" in variety_name:
                continue
            variety = _contract_variety(contract)
            if not _is_standard_futures_contract_row("DCE", variety, contract, row):
                continue
            parsed.append(
                OfficialFuturesContractBar(
                    exchange="DCE",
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
                    source_interface="official_dce_day_quotes",
                    raw_payload=dict(row),
                    warnings=_quality_warnings(row, amount_unit="exchange_reported"),
                )
            )
        return parsed
