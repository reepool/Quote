"""CZCE official futures text/XML parsers and product-spec helpers."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from datetime import date, timedelta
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
    _contract_variety,
    _date_key,
    _first_number,
    _number,
    _quality_warnings,
    _sanitize_official_futures_error_text,
    logger,
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.html_helpers import (
    _as_string_list,
    _category_from_adapter_rules,
    _html_links,
    _html_text_chunks,
    _is_low_quality_product_name,
    _is_standard_futures_contract_row,
    _normalize_domestic_quote_unit,
    _strip_futures_product_suffix,
)
from utils.http_transport import create_requests_session, request_get


def _normalize_czce_product_title(value: Any) -> str:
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
        ("０", "0"),
    )
    for old, new in replacements:
        text = text.replace(old, new)
    aliases = {
        "瓶片": "瓶级聚酯切片",
        "短纤": "涤纶短纤",
        "pta": "精对苯二甲酸",
        "玻璃": "平板玻璃",
        "白糖": "白砂糖",
        "强麦": "优质强筋小麦",
        "普麦": "普通小麦",
        "菜粕": "菜籽粕",
        "菜油": "菜籽油",
        "早籼": "早籼稻",
        "晚籼": "晚籼稻",
        "粳稻": "粳稻谷",
        "苹果": "鲜苹果",
        "红枣": "干制红枣",
        "花生": "花生仁",
    }
    for token in (
        "期货/期权",
        "期货期权",
        "期货",
        "期权",
        "合约",
        "品种",
        "上市",
    ):
        text = text.replace(token, "")
    text = re.sub(r"[/／()（）,，、·]", "", text)
    normalized = text.lower()
    return aliases.get(normalized, normalized)


def _is_czce_product_link(href: Any, title: Any) -> bool:
    href_l = str(href or "").lower()
    title_text = str(title or "").strip()
    if not href_l or not title_text:
        return False
    if "/cn/sspz/" not in href_l:
        return False
    if "h077002" not in href_l:
        return False
    if title_text in {"上市品种", "品种/期权"}:
        return False
    excluded = (
        "业务细则",
        "交易规则",
        "交割",
        "风控",
        "仓单",
        "公告",
        "行情",
        "统计",
        "历史",
        "下载",
    )
    if any(token in title_text for token in excluded):
        return False
    return "期货" in title_text


def _czce_listing_context(html: Any, *, href: str, title: str) -> str:
    text = str(html or "")
    needles = [href, title]
    for needle in needles:
        if not needle:
            continue
        index = text.find(needle)
        if index < 0:
            continue
        start = max(0, index - 3000)
        end = min(len(text), index + 1000)
        return re.sub(r"\s+", " ", text[start:end]).strip()
    return ""


class OfficialFuturesCzceMixin:
    """CZCE daily text parsing, reference XML, and product-specification scraping."""

    def _fetch_czce_reference_data_product_specs(
        self,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = "CZCE"
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get(exchange_key) or {})
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        last_error = ""
        today = date.today()
        for offset in range(0, 14):
            ref_date = today - timedelta(days=offset)
            compact = ref_date.strftime("%Y%m%d")
            url = (
                f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{compact[:4]}/"
                f"{compact}/FutureDataReferenceData.xml"
            )
            try:
                response = resolve_facade_attr("request_get", request_get)(
                    url,
                    tls_config=self.tls_config,
                    headers=self.DEFAULT_HEADERS,
                    timeout=self.timeout_seconds,
                )
                response.raise_for_status()
                text = str(response.text or "")
                if "<Contract>" not in text:
                    last_error = f"empty/non-reference xml date={compact} status={response.status_code}"
                    continue
                specs = self._parse_czce_reference_data_xml(
                    text,
                    source_url=url,
                    adapter_cfg=adapter_cfg,
                    target_symbols=target_symbol_set,
                )
                if specs:
                    return specs
                last_error = f"no matching product specs date={compact}"
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                continue
        raise OfficialFuturesSourceUnavailable(f"official CZCE reference-data product specs unavailable: {last_error}")

    def _fetch_czce_listed_product_page_specs(
        self,
        target_specs: Optional[Mapping[str, FuturesProductSpec]] = None,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = "CZCE"
        discovery_cfg = self.module_cfg.get("master_data_discovery") or {}
        adapter_cfg = ((discovery_cfg.get("adapters") or {}).get(exchange_key) or {})
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        targets = {
            str(symbol or spec.symbol or "").upper(): spec
            for symbol, spec in (target_specs or {}).items()
            if str(symbol or spec.symbol or "").strip()
            and (not target_symbol_set or str(symbol or spec.symbol or "").upper() in target_symbol_set)
        }
        if not targets:
            return {}
        listing_pages = _as_string_list(
            adapter_cfg.get("listed_products_page")
            or self.GENERIC_LISTED_PRODUCTS_PAGES.get(exchange_key)
            or ""
        )
        specs: Dict[str, FuturesProductSpec] = {}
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
                    discovered_pages = self._discover_czce_product_rule_pages(
                        discovery_html,
                        targets,
                        base_url=discovery_url,
                        adapter_cfg=adapter_cfg,
                    )
                    specs.update(discovered_pages)
                except Exception as exc:
                    failures[f"{exchange_key}:listed_products:{discovery_url}"] = str(exc)
        if failures:
            logger.warning("[OfficialFutures] CZCE listed-product page spec partial failures=%s", failures)
        return specs

    def _parse_czce_reference_data_xml(
        self,
        xml_text: str,
        *,
        source_url: str,
        adapter_cfg: Mapping[str, Any],
        target_symbols: Optional[set[str]] = None,
    ) -> Dict[str, FuturesProductSpec]:
        target_symbol_set = {str(symbol or "").upper() for symbol in (target_symbols or set()) if str(symbol).strip()}
        try:
            root = ET.fromstring(str(xml_text or ""))
        except ET.ParseError as exc:
            raise OfficialFuturesSourceUnavailable(f"official CZCE reference-data XML parse failed: {exc}") from exc
        best_rows: Dict[str, Dict[str, str]] = {}
        for record in root.findall(".//Contract"):
            row = {
                str(child.tag or ""): str(child.text or "").strip()
                for child in list(record)
            }
            symbol = str(row.get("PrdCd") or "").upper()
            product_type = str(row.get("PrdTp") or "")
            if not symbol or "期货" not in product_type:
                continue
            if target_symbol_set and symbol not in target_symbol_set:
                continue
            best_rows.setdefault(symbol, row)
        specs: Dict[str, FuturesProductSpec] = {}
        for symbol, row in sorted(best_rows.items()):
            name = _strip_futures_product_suffix(row.get("Name"))
            quote_unit_text = str(row.get("TckSz") or "")
            unit = _normalize_domestic_quote_unit(quote_unit_text)
            if not unit:
                unit = _normalize_domestic_quote_unit(row.get("MsrmntUnt"))
            currency = str(row.get("TrdCcyCd") or row.get("ClrngCcyCd") or "CNY").upper()
            if unit and "/" in unit:
                currency = unit.split("/", 1)[0]
            multiplier = _first_number(row.get("CtrSz"))
            tick_size = _first_number(row.get("TckSz"))
            category, category_source = _category_from_adapter_rules(
                adapter_cfg,
                symbol=symbol,
                name=name,
                source_url=source_url,
                page_text=" ".join(str(value or "") for value in row.values()),
            )
            field_sources = {
                field_name: {
                    "source_type": "official_reference_data_xml",
                    "source_ref": source_url,
                    "quality_flag": "official_reference_data",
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
            specs[symbol] = FuturesProductSpec(
                exchange="CZCE",
                symbol=symbol,
                name=name,
                category=category,
                currency=currency or "CNY",
                unit=unit,
                contract_multiplier=multiplier,
                tick_size=tick_size,
                source_profile="exchange_official_reference_data_xml",
                source_interface="official_czce_reference_data_xml",
                source_url=source_url,
                quality_flag="official_product_spec_partial",
                evidence={
                    "field_map": {key: value for key, value in row.items() if value},
                    "source_limitations": [
                        "czce_reference_data_category_uses_governed_rules"
                        if category
                        else "czce_reference_data_does_not_provide_project_category",
                    ],
                    "category_rule_source": category_source if category else "",
                },
                field_sources=field_sources,
            )
        return specs

    def _discover_czce_product_rule_pages(
        self,
        html: str,
        target_specs: Mapping[str, FuturesProductSpec],
        *,
        base_url: str,
        adapter_cfg: Mapping[str, Any],
    ) -> Dict[str, FuturesProductSpec]:
        links = _html_links(html, base_url=base_url)
        product_links = [
            item for item in links
            if _is_czce_product_link(item.get("href", ""), item.get("text", ""))
        ]
        specs: Dict[str, FuturesProductSpec] = {}
        for symbol, target in sorted(target_specs.items()):
            symbol_key = str(symbol or target.symbol or "").upper().strip()
            if not symbol_key:
                continue
            expected_name = _normalize_czce_product_title(target.name)
            if not expected_name:
                continue
            matches = [
                item for item in product_links
                if expected_name and expected_name in _normalize_czce_product_title(item.get("text", ""))
            ]
            if not matches:
                continue
            best = sorted(matches, key=lambda item: (len(str(item.get("text") or "")), str(item.get("href") or "")))[0]
            href = str(best.get("href") or "")
            title = _strip_futures_product_suffix(best.get("text"))
            category, category_source = _category_from_adapter_rules(
                adapter_cfg,
                symbol=symbol_key,
                name=target.name or title,
                source_url=href,
                page_text=_czce_listing_context(html, href=href, title=str(best.get("text") or "")),
            )
            field_sources = {
                "name": {
                    "source_type": "official_product_listing_page",
                    "source_ref": href,
                    "quality_flag": "official_product_listing_page",
                }
            }
            if category:
                field_sources["category"] = {
                    "source_type": "governed_rule_metadata",
                    "source_ref": category_source,
                    "quality_flag": "governed_rule_verified",
                }
            specs[symbol_key] = FuturesProductSpec(
                exchange="CZCE",
                symbol=symbol_key,
                name=target.name or title,
                category=category,
                currency="",
                unit="",
                source_profile="exchange_official_product_listing_page",
                source_interface="official_czce_listed_products_page",
                source_url=href,
                quality_flag="official_product_spec_partial",
                evidence={
                    "listed_product_title": str(best.get("text") or ""),
                    "listed_product_url": href,
                    "listed_product_context": _czce_listing_context(
                        html,
                        href=href,
                        title=str(best.get("text") or ""),
                    )[:500],
                    "source_limitations": [
                        "czce_listed_product_page_provides_product_entry_not_full_contract_specs",
                    ],
                    "category_rule_source": category_source if category else "",
                },
                field_sources=field_sources,
            )
        return specs

    def _parse_czce_text(self, text: str, *, trade_date: str) -> List[OfficialFuturesContractBar]:
        parsed: List[OfficialFuturesContractBar] = []
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith("小") or "合约" in line or "品种" in line:
                continue
            delimiter = "|" if "|" in line else ","
            cells = [item.strip().replace(",", "") for item in line.split(delimiter)]
            if len(cells) < 11:
                continue
            contract = cells[0].upper()
            if not re.match(r"^[A-Z]{1,3}[0-9]{3,4}$", contract):
                continue
            variety = _contract_variety(contract)
            raw_payload = {"cells": cells}
            if not _is_standard_futures_contract_row("CZCE", variety, contract, raw_payload):
                continue
            parsed.append(
                OfficialFuturesContractBar(
                    exchange="CZCE",
                    trade_date=_date_key(trade_date),
                    variety=variety,
                    contract=contract,
                    open=_number(cells[2]),
                    high=_number(cells[3]),
                    low=_number(cells[4]),
                    close=_number(cells[5]),
                    settlement=_number(cells[6]),
                    volume=_number(cells[9]),
                    open_interest=_number(cells[10]),
                    amount=_number(cells[12] if len(cells) > 12 else None),
                    source_interface="official_czce_future_data_daily_txt",
                    raw_payload=raw_payload,
                    warnings=["amount_unit_exchange_reported"],
                )
            )
        return parsed
