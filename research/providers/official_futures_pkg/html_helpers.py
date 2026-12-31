"""HTML parsing, product-text normalization, WAF challenge, and row-filter helpers."""

from __future__ import annotations

import hashlib
import re
from html.parser import HTMLParser
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

from research.providers.official_futures_pkg.common import _first_text, _row_text, logger


class _HtmlTextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.texts: List[str] = []

    def handle_data(self, data: str) -> None:
        text = re.sub(r"\s+", " ", str(data or "")).strip()
        if text:
            self.texts.append(text)


def _html_text_chunks(html: str) -> List[str]:
    parser = _HtmlTextExtractor()
    parser.feed(str(html or ""))
    return parser.texts


class _HtmlLinkExtractor(HTMLParser):
    def __init__(self, *, base_url: str = "") -> None:
        super().__init__()
        self.base_url = base_url
        self.links: List[Dict[str, str]] = []
        self._current: Optional[Dict[str, str]] = None

    def handle_starttag(self, tag: str, attrs: List[tuple[str, Optional[str]]]) -> None:
        if tag.lower() != "a":
            return
        attr_map = {str(key).lower(): str(value or "") for key, value in attrs}
        href = attr_map.get("href") or attr_map.get("data-nl-url") or ""
        self._current = {
            "href": urljoin(self.base_url, href) if href else "",
            "text": "",
        }

    def handle_data(self, data: str) -> None:
        if self._current is None:
            return
        text = re.sub(r"\s+", " ", str(data or "")).strip()
        if text:
            self._current["text"] = (self._current.get("text", "") + " " + text).strip()

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() != "a" or self._current is None:
            return
        if self._current.get("href") or self._current.get("text"):
            self.links.append(self._current)
        self._current = None


def _html_links(html: str, *, base_url: str = "") -> List[Dict[str, str]]:
    parser = _HtmlLinkExtractor(base_url=base_url)
    parser.feed(str(html or ""))
    return parser.links


def _normalize_label(value: Any) -> str:
    return re.sub(r"[\s：:]+", "", str(value or "").strip())


def _strip_futures_product_suffix(value: Any) -> str:
    text = str(value or "").strip()
    for suffix in ("期货/期权", "期货期权", "期货", "期权"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
            break
    return text.strip()


def _is_low_quality_product_name(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return True
    normalized = re.sub(r"\s+", "", text)
    return normalized in {"物", "品种", "合约", "期货"}


def _product_name_from_page_context(
    texts: Sequence[str],
    *,
    source_url: str = "",
    symbol: str = "",
) -> str:
    symbol_key = str(symbol or "").upper().strip()
    url_text = str(source_url or "").lower()
    candidates: List[str] = []
    for index, text in enumerate(texts):
        item = str(text or "").strip()
        if not item:
            continue
        normalized = re.sub(r"\s+", "", item)
        if not normalized:
            continue
        if symbol_key and symbol_key in normalized.upper():
            candidates.append(item)
        if normalized in {"指数", "航运指数"} and index + 1 < len(texts):
            next_item = str(texts[index + 1] or "").strip()
            if next_item and not _is_low_quality_product_name(next_item):
                candidates.append(next_item)
    if "/index_f/" in url_text:
        for item in candidates:
            normalized = re.sub(r"\s+", "", item)
            if len(normalized) >= 2 and normalized not in {"指数", "航运指数"}:
                return item
    for item in candidates:
        if not _is_low_quality_product_name(item):
            return item
    return ""


def _first_quality_product_name(*values: Any) -> str:
    for value in values:
        text = str(value or "").strip()
        if text and not _is_low_quality_product_name(text):
            return text
    return ""


def _field_after_label(texts: Sequence[str], labels: Sequence[str]) -> str:
    normalized_labels = {_normalize_label(item) for item in labels}
    for index, text in enumerate(texts):
        normalized = _normalize_label(text)
        for label in normalized_labels:
            if normalized == label:
                for value in texts[index + 1:]:
                    candidate = str(value or "").strip()
                    if candidate and _normalize_label(candidate) not in normalized_labels:
                        return candidate
            if normalized.startswith(label) and len(normalized) > len(label):
                return normalized[len(label):].strip()
    return ""


def _normalize_domestic_quote_unit(value: Any) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return ""
    if "美元" in text or "usd" in text:
        currency = "USD"
    elif "元" in text or "人民币" in text or "cny" in text:
        currency = "CNY"
    else:
        currency = "CNY"
    if "桶" in text or "barrel" in text or "bbl" in text:
        unit = "barrel"
    elif "千克" in text or "kg" in text:
        unit = "kg"
    elif "克" in text or "gram" in text or "/g" in text:
        unit = "gram"
    elif "立方米" in text:
        unit = "cubic_meter"
    elif "张" in text or "sheet" in text:
        unit = "sheet"
    elif "吨" in text or "ton" in text:
        unit = "ton"
    elif "指数点" in text or re.search(r"(^|[/（(])点($|[）)])", text) or "point" in text:
        return "index_point"
    else:
        return ""
    return f"{currency}/{unit}"


def _as_string_list(value: Any) -> List[str]:
    if value in (None, ""):
        return []
    if isinstance(value, str):
        return [value] if value.strip() else []
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        return [str(item) for item in value if str(item or "").strip()]
    return [str(value)]


def _category_from_adapter_rules(
    adapter_cfg: Mapping[str, Any],
    *,
    symbol: str,
    name: str,
    source_url: str,
    page_text: str,
) -> tuple[str, str]:
    rules = adapter_cfg.get("category_rules") or {}
    # Product pages often include full navigation menus for every listed
    # contract. Category inference must use the current product identity only,
    # otherwise unrelated nav text can misclassify new products. Prefer exact
    # root-symbol rules, then product-name rules, and only then broad URL hints.
    symbol_l = str(symbol or "").lower()
    name_l = str(name or "").lower()
    source_url_l = str(source_url or "").lower()
    if isinstance(rules, Mapping):
        iterable = [
            {"category": category, "keywords": keywords}
            for category, keywords in rules.items()
        ]
    elif isinstance(rules, Sequence) and not isinstance(rules, (str, bytes, bytearray)):
        iterable = [item for item in rules if isinstance(item, Mapping)]
    else:
        iterable = []
    normalized_rules: List[tuple[str, List[str]]] = []
    for rule in iterable:
        category = str(rule.get("category") or "").strip()
        keywords = rule.get("keywords") or []
        if isinstance(keywords, str):
            keywords = [keywords]
        normalized_rules.append((category, [str(keyword or "").strip() for keyword in keywords]))
    for category, keywords in normalized_rules:
        for token in keywords:
            token_l = token.lower()
            if token_l and re.fullmatch(r"[a-z]{1,4}", token_l) and symbol_l == token_l:
                return category, f"config/11_futures.json category_rules keyword={token}"
    for category, keywords in normalized_rules:
        for token in keywords:
            token_l = token.lower()
            if token_l and not re.fullmatch(r"[a-z]{1,4}", token_l) and token_l in name_l:
                return category, f"config/11_futures.json category_rules keyword={token}"
    for category, keywords in normalized_rules:
        for token in keywords:
            token_l = token.lower()
            if token_l and not re.fullmatch(r"[a-z]{1,4}", token_l) and token_l in source_url_l:
                return category, f"config/11_futures.json category_rules keyword={token}"
    return "", ""


def _looks_like_waf_challenge(text: Any) -> bool:
    if _looks_like_transient_challenge_shell(text):
        return True
    value = str(text or "")[:5000].lower()
    return any(
        token in value
        for token in (
            "web 应用防火墙",
            "safeline_bot_challenge",
            "js-challenge",
            "slidercontainer",
            "captcha",
        )
    )


def _looks_like_transient_challenge_shell(text: Any) -> bool:
    value = str(text or "")
    if not value.strip():
        return False
    value_l = value[:5000].lower()
    if len(value) > 5000:
        return False
    challenge_tokens = (
        "$_ts",
        "oaozrcpvukpe",
        "/b5sapuotxhib/",
        "web 应用防火墙",
        "safeline_bot_challenge",
        "js-challenge",
        "captcha",
    )
    return any(token in value_l for token in challenge_tokens)


def _html_meta_refresh_url(html: Any, *, base_url: str) -> str:
    text = str(html or "")
    match = re.search(
        r"<meta[^>]+http-equiv=[\"']?refresh[\"']?[^>]+content=[\"'][^\"']*url\s*=\s*([^\"'>;]+)",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        match = re.search(
            r"<meta[^>]+content=[\"'][^\"']*url\s*=\s*([^\"'>;]+)[\"'][^>]+http-equiv=[\"']?refresh[\"']?",
            text,
            flags=re.IGNORECASE,
        )
    if not match:
        return ""
    return urljoin(base_url, match.group(1).strip())


def _handle_safeline_js_challenge(session: requests.Session, response: requests.Response) -> bool:
    """Solve Safeline's lightweight JavaScript proof-of-work challenge when present."""
    text = str(getattr(response, "text", "") or "")
    if "safeline_bot_challenge" not in text or "safeline_bot_challenge_ans" not in text:
        return False
    prefix_match = re.search(r"var\s+prefix\s*=\s*['\"]([^'\"]+)['\"]", text)
    bits_match = re.search(r"var\s+leading_zero_bit\s*=\s*(\d+)", text)
    if not prefix_match or not bits_match:
        return False
    challenge_cookie = ""
    try:
        challenge_cookie = session.cookies.get("safeline_bot_challenge") or ""
    except Exception:
        challenge_cookie = ""
    if not challenge_cookie:
        for cookie in getattr(response, "cookies", []) or []:
            if getattr(cookie, "name", "") == "safeline_bot_challenge":
                challenge_cookie = str(getattr(cookie, "value", "") or "")
                break
    if not challenge_cookie:
        return False
    prefix = prefix_match.group(1)
    leading_zero_bit = int(bits_match.group(1))
    suffix = _find_safeline_pow_suffix(prefix, leading_zero_bit)
    if suffix is None:
        return False
    answer = f"{challenge_cookie}{suffix}"
    domain = getattr(response, "url", "") or ""
    session.cookies.set("safeline_bot_challenge_ans", answer, path="/")
    logger.debug("[OfficialFutures] safeline challenge solved url=%s suffix=%s", domain, suffix)
    return True


def _find_safeline_pow_suffix(prefix: str, leading_zero_bit: int, *, max_attempts: int = 2_000_000) -> Optional[str]:
    target = "0" * max(0, int(leading_zero_bit))
    for counter in range(max_attempts):
        suffix = format(counter, "x")
        digest = hashlib.sha1(f"{prefix}{suffix}".encode("utf-8")).digest()
        bits = "".join(f"{byte:08b}" for byte in digest)
        if bits.startswith(target):
            return suffix
    return None


def _is_standard_futures_contract_row(
    exchange: str,
    variety: str,
    contract: str,
    row: Mapping[str, Any],
) -> bool:
    """Return whether a parsed official row is a standard futures contract row.

    Exchange parsers normalize source-specific fields first, then call this
    gate before emitting `OfficialFuturesContractBar`. The shared contract keeps
    master-data governance free of exchange-specific pseudo-row handling.
    """
    exchange_key = str(exchange or "").upper().strip()
    variety_key = str(variety or "").upper().strip()
    contract_key = str(contract or "").upper().strip()
    if not exchange_key or not variety_key or not contract_key:
        return False
    if not re.fullmatch(r"[A-Z]{1,6}[0-9]{3,4}", contract_key):
        return False
    row_text = _row_text(
        row,
        (
            "PRODUCTNAME",
            "PRODUCTGROUPNAME",
            "INSTRUMENTNAME",
            "PRODUCTID",
            "PRODUCTGROUPID",
            "variety",
            "contractId",
        ),
    )
    if any(token in row_text for token in ("小计", "合计", "总计", "期转现", "期权", "仓单")):
        return False
    if exchange_key in {"SHFE", "INE"} and _is_shfe_family_non_futures_row(variety_key, row):
        return False
    return True


def _is_shfe_family_non_futures_row(variety: str, row: Mapping[str, Any]) -> bool:
    """Identify SHFE/INE pseudo rows that are not listed futures contracts.

    SHFE-family daily files can include exchange-for-physical rows such as
    AGEFP/AUEFP and INE trade-at-settlement rows such as SC_TAS. They are not
    standalone listed futures products and must not share futures storage keys.
    """
    variety_key = str(variety or "").upper().strip()
    if len(variety_key) > 3 and variety_key.endswith("EFP"):
        return True
    identifiers = {
        str(row.get(key) or "").upper().strip()
        for key in ("PRODUCTID", "PRODUCTGROUPID")
    }
    if any(identifier == "TAS" or identifier.endswith("_TAS") for identifier in identifiers):
        return True
    text = _row_text(
        row,
        (
            "PRODUCTNAME",
            "PRODUCTGROUPNAME",
            "INSTRUMENTNAME",
            "PRODUCTID",
            "PRODUCTGROUPID",
        ),
    )
    return "期转现" in text
