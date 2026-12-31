"""Parsing, normalization, semantic-binding, and economic derivation helpers for CNInfo LLM resolution."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from copy import deepcopy
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping, Optional, Sequence

from .cninfo_corporate_action_documents import normalize_page_text
from .cninfo_llm_schemas import (
    DERIVATION_TOLERANCE,
    MAX_ECONOMIC_DERIVATIONS,
    MAX_SEMANTIC_BINDING_CHARACTERS,
    _CURRENCY_ALIASES,
    _ECONOMIC_FIELD_ALIASES,
    _ECONOMIC_TERM_FIELDS,
    _ECONOMIC_VALUE_PATTERNS,
    _EVENT_TYPE_ALIASES,
    _RIGHTS_PRICE_UNIT_ALIASES,
    _SHARE_UNIT_ALIASES,
)

def _date_patterns(value: Optional[str]) -> tuple[str, ...]:
    if not value:
        return ()
    try:
        parsed = date.fromisoformat(str(value)[:10])
    except ValueError:
        return ()
    inline_gap = r"[ \t\u00a0\u3000]*"

    def _digits(value: int, *, width: Optional[int] = None) -> str:
        forms = {str(value)}
        if width is not None:
            forms.add(f"{value:0{width}d}")
        return "(?:" + "|".join(
            inline_gap.join(re.escape(character) for character in form)
            for form in sorted(forms)
        ) + ")"

    year = _digits(parsed.year)
    month = _digits(parsed.month, width=2)
    day = _digits(parsed.day, width=2)
    return (
        rf"(?<!\d){year}{inline_gap}年{inline_gap}{month}{inline_gap}月"
        rf"{inline_gap}{day}{inline_gap}日(?!\d)",
        rf"(?<!\d){year}{inline_gap}-{inline_gap}{month}{inline_gap}-"
        rf"{inline_gap}{day}(?!\d)",
    )


def _date_in_text(value: Optional[str], text: str) -> bool:
    patterns = _date_patterns(value)
    return any(re.search(pattern, text) for pattern in patterns)


def official_quote_supports_date(value: Optional[str], text: str) -> bool:
    """Check an ISO date against normalized official text, including OCR spacing."""
    return _date_in_text(value, normalize_page_text(text))


# Legacy v1/v2 semantic gates only. The v3 path uses LLM semantic decisions.
_DATE_ROLE_PATTERNS = {
    "ex_date": r"(?:除权(?:除息)?日?|ex[-_ ]?date)",
    "ex_dividend_date": r"(?:除权除息日?|除息日?|ex[-_ ]?dividend)",
    "implementation_date": r"(?:实施日|实施日期|方案实施|implementation date)",
    "record_date": r"(?:股权登记日|record date)",
    "payment_date": r"(?:红利发放日|派息日|payment date)",
    "share_arrival_date": r"(?:股份到账日|到账日|share arrival date)",
    "listing_date": r"(?:上市流通日|上市日|listing date)",
    "resumption_date": r"(?:复牌日|恢复交易日|resumption date)",
    "consideration_payment_date": r"(?:对价支付日|支付对价|consideration payment date)",
}


def _date_role_in_text(date_type: Any, text: str) -> bool:
    pattern = _DATE_ROLE_PATTERNS.get(str(date_type or "").strip())
    return bool(pattern and re.search(pattern, text, re.IGNORECASE))


def _date_role_and_date_in_text(date_type: Any, value: Optional[str], text: str) -> bool:
    """Require the semantic role and its date in one bounded text clause."""
    role_pattern = _DATE_ROLE_PATTERNS.get(str(date_type or "").strip())
    date_patterns = _date_patterns(value)
    if not role_pattern or not date_patterns:
        return False
    clauses = [
        clause.strip()
        for clause in re.split(r"[。；;，,、\n]+", text)
        if clause.strip()
    ]
    return any(
        re.search(role_pattern, clause, re.IGNORECASE)
        and any(re.search(date_pattern, clause) for date_pattern in date_patterns)
        for clause in clauses
    )


def _contains_uncertain_language(text: str) -> bool:
    return bool(re.search(
        r"(?:预计|拟于|拟在|计划于|计划在|待定|待确认|可能于|取消|终止|不实施)",
        text,
    ))


def _economic_terms_valid(value: Any) -> bool:
    if not isinstance(value, Mapping):
        return False
    share_terms = {"cash_dividend", "bonus_shares", "capitalization_shares", "rights_shares"}
    required_terms = share_terms | {"rights_price"}
    if not required_terms.issubset(value):
        return False
    for name in required_terms:
        term = value.get(name)
        if term is None:
            continue
        if not isinstance(term, Mapping):
            return False
        try:
            number = float(term.get("value"))
        except (TypeError, ValueError):
            return False
        if not math.isfinite(number) or number < 0:
            return False
        allowed = (
            {"per_share", "per_10_shares"}
            if name in share_terms
            else {"currency_per_share"}
        )
        if term.get("unit") not in allowed:
            return False
        if name in {"cash_dividend", "rights_price"}:
            currency = term.get("currency")
            normalized_currency = (
                str(currency).strip().upper() if currency is not None else None
            )
            if normalized_currency not in {None, "CNY"}:
                return False
    return True


def normalize_analysis_result(result: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize representation aliases without creating business facts."""
    normalized = deepcopy(dict(result))
    event_type = normalized.get("event_type")
    if isinstance(event_type, str):
        alias = _EVENT_TYPE_ALIASES.get(event_type.strip().lower())
        if alias:
            normalized["event_type"] = alias

    economic_terms = normalized.get("economic_terms")
    if isinstance(economic_terms, Mapping):
        normalized_terms = dict(economic_terms)
        for name in _ECONOMIC_TERM_FIELDS:
            term = normalized_terms.get(name)
            if not isinstance(term, Mapping):
                continue
            normalized_term = dict(term)
            unit = normalized_term.get("unit")
            if isinstance(unit, str):
                stripped_unit = re.sub(r"\s+", " ", unit.strip())
                aliases = (
                    _RIGHTS_PRICE_UNIT_ALIASES
                    if name == "rights_price"
                    else _SHARE_UNIT_ALIASES
                )
                canonical_unit = aliases.get(stripped_unit)
                if canonical_unit is None:
                    canonical_unit = aliases.get(stripped_unit.lower())
                if canonical_unit:
                    normalized_term["unit"] = canonical_unit
            currency = normalized_term.get("currency")
            if isinstance(currency, str):
                canonical_currency = _CURRENCY_ALIASES.get(currency.strip())
                if canonical_currency is None:
                    canonical_currency = _CURRENCY_ALIASES.get(currency.strip().upper())
                if canonical_currency:
                    normalized_term["currency"] = canonical_currency
            normalized_terms[name] = normalized_term
        normalized["economic_terms"] = normalized_terms

    alternative_dates = normalized.get("alternative_dates")
    if isinstance(alternative_dates, list):
        normalized_dates = []
        for item in alternative_dates:
            if not isinstance(item, Mapping):
                normalized_dates.append(item)
                continue
            normalized_item = dict(item)
            if "date_type" not in normalized_item and "type" in normalized_item:
                normalized_item["date_type"] = normalized_item.pop("type")
            normalized_dates.append(normalized_item)
        normalized["alternative_dates"] = normalized_dates
    return normalized


def _decimal(value: Any) -> Optional[Decimal]:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if not parsed.is_finite() or parsed < 0:
        return None
    return parsed


def _decimal_text(value: Decimal) -> str:
    text = format(value.normalize(), "f")
    return "0" if text in {"", "-0"} else text


def _decimal_close(left: Decimal, right: Decimal) -> bool:
    tolerance = max(
        DERIVATION_TOLERANCE,
        max(abs(left), abs(right)) * DERIVATION_TOLERANCE,
    )
    return abs(left - right) <= tolerance


# Legacy v2 primitive validation only. Do not extend these for v3 wording.
_PRIMITIVE_TYPE_PATTERNS = {
    "cash_total": r"(?:现金(?:红利|股利|对价)|派(?:发)?现金|现金总额|现金金额|派息)",
    "cash_ratio": r"(?:派(?:发)?(?:现金)?(?:红利|股利)?|现金(?:红利|股利|对价)|股息)",
    "bonus_share_total": r"(?:送(?:红)?股?|送股总数|送出股份)",
    "bonus_ratio": r"(?:送(?:红)?股?|送股比例)",
    "capitalization_share_total": r"(?:转增(?:股份|股本)?|转增总数)",
    "capitalization_ratio": r"(?:转增(?:股份|股本)?|转增比例)",
    "rights_share_total": r"(?:配(?:售)?股?|配售股份)",
    "rights_ratio": r"(?:配(?:售)?股?|配售比例)",
    "rights_price": r"(?:配股价|配股价格|每股配股价)",
    "base_share_count": r"(?:股本|股份总数|实施基数|计股基数)",
}
# Legacy v2 scope validation only. V3 scope meaning is verified by the LLM pass.
_SCOPE_PATTERNS = {
    "all_shareholders": r"(?:全体(?:A股)?股东|全体股东)",
    "circulating_shareholders": r"(?:全体)?流通股股东",
    "eligible_shareholders": r"(?:符合[^。；;\n]{0,30}条件的?股东|有权参与[^。；;\n]{0,20}股东|实施对象)",
    "rights_eligible_shareholders": r"(?:有权参加配股的?股东|配股对象|配股股权登记日[^。；;\n]{0,30}股东)",
}
_FACT_TYPE_ALLOWED_UNITS = {
    "cash_total": {"CNY", "10k_CNY"},
    "cash_ratio": {"CNY_per_share", "CNY_per_10_shares"},
    "bonus_share_total": {"shares", "10k_shares"},
    "bonus_ratio": {"per_share", "per_10_shares"},
    "capitalization_share_total": {"shares", "10k_shares"},
    "capitalization_ratio": {"per_share", "per_10_shares"},
    "rights_share_total": {"shares", "10k_shares"},
    "rights_ratio": {"per_share", "per_10_shares"},
    "rights_price": {"CNY_per_share"},
    "base_share_count": {"shares", "10k_shares"},
}
_RATIO_FACT_TYPES = {
    "cash_ratio", "bonus_ratio", "capitalization_ratio", "rights_ratio",
}
_TOTAL_FACT_TYPES = {
    "cash_total", "bonus_share_total", "capitalization_share_total",
    "rights_share_total", "base_share_count",
}
_TOTAL_CONTEXT_PATTERN = re.compile(
    r"(?:总额|总数|数量|合计|共计|累计|共|基数|总股本|股本总额)"
)


def _matching_decimal_spans(text: str, expected: Decimal) -> list[tuple[int, int]]:
    token_pattern = re.compile(
        r"(?<!\d)\d(?:[\d,， \t\u00a0\u3000]*\d)?"
        r"(?:[ \t\u00a0\u3000]*\.[ \t\u00a0\u3000]*"
        r"\d(?:[\d \t\u00a0\u3000]*\d)?)?(?!\d)"
    )
    matches: list[tuple[int, int]] = []
    for match in token_pattern.finditer(text):
        compact = re.sub(r"[,， \t\u00a0\u3000]", "", match.group(0))
        actual = _decimal(compact)
        if actual is not None and actual == expected:
            matches.append(match.span())
    return matches


def _value_suffix_pattern(fact_type: str, unit: str) -> Optional[str]:
    if unit == "10k_CNY":
        return r"\s*万元"
    if unit == "CNY":
        return r"\s*(?:人民币)?元"
    if unit == "10k_shares":
        return r"\s*万股"
    if unit == "shares":
        return r"\s*股"
    if fact_type == "cash_ratio":
        return r"\s*(?:人民币)?元"
    if fact_type in {"bonus_ratio", "capitalization_ratio", "rights_ratio"}:
        return r"\s*股"
    if fact_type == "rights_price":
        return r"\s*(?:人民币)?元(?:\s*/\s*股)?"
    return None


def _primitive_value_bound_to_type(
    *,
    fact_type: str,
    unit: str,
    value: Decimal,
    clause: str,
) -> bool:
    action_pattern = _PRIMITIVE_TYPE_PATTERNS.get(fact_type)
    suffix_pattern = _value_suffix_pattern(fact_type, unit)
    if not action_pattern or not suffix_pattern:
        return False
    for start, end in _matching_decimal_spans(clause, value):
        suffix = clause[end:min(len(clause), end + 20)]
        if not re.match(suffix_pattern, suffix, re.IGNORECASE):
            continue
        prefix = clause[max(0, start - 48):start]
        context = clause[max(0, start - 48):min(len(clause), end + 16)]
        if not re.search(action_pattern, context, re.IGNORECASE):
            continue
        if fact_type in _RATIO_FACT_TYPES:
            if unit in {"per_10_shares", "CNY_per_10_shares"}:
                basis_ok = bool(re.search(r"每\s*(?:10|十)\s*股", prefix))
            else:
                basis_ok = bool(
                    re.search(r"每\s*(?:1|一)?\s*股", prefix)
                    or re.search(r"/\s*股", suffix)
                )
            if not basis_ok:
                continue
        if (
            fact_type in _TOTAL_FACT_TYPES
            and unit in {"CNY", "shares"}
            and not _TOTAL_CONTEXT_PATTERN.search(prefix)
        ):
            continue
        return True
    return False


def _primitive_supported_by_quote(primitive: Mapping[str, Any], quote: str) -> bool:
    value = _decimal(primitive.get("value"))
    fact_type = str(primitive.get("fact_type") or "").strip()
    unit = str(primitive.get("unit") or "").strip()
    scope = str(primitive.get("beneficiary_scope") or "").strip()
    if (
        value is None
        or scope == "unknown"
        or unit not in _FACT_TYPE_ALLOWED_UNITS.get(fact_type, set())
    ):
        return False
    scope_pattern = _SCOPE_PATTERNS.get(scope)
    if not scope_pattern:
        return False
    clauses = [
        clause.strip()
        for clause in re.split(r"[。；;\n]+", quote)
        if clause.strip()
    ]
    return any(
        _primitive_value_bound_to_type(
            fact_type=fact_type,
            unit=unit,
            value=value,
            clause=clause,
        )
        and re.search(scope_pattern, clause, re.IGNORECASE)
        for clause in clauses
    )


def _normalize_primitive_value(
    primitive: Mapping[str, Any],
) -> Optional[tuple[Decimal, str]]:
    value = _decimal(primitive.get("value"))
    fact_type = str(primitive.get("fact_type") or "").strip()
    unit = str(primitive.get("unit") or "").strip()
    if value is None or unit not in _FACT_TYPE_ALLOWED_UNITS.get(fact_type, set()):
        return None
    if unit == "10k_CNY":
        return value * Decimal("10000"), "CNY"
    if unit == "10k_shares":
        return value * Decimal("10000"), "shares"
    if unit in {"per_10_shares", "CNY_per_10_shares"}:
        normalized_unit = "CNY_per_share" if unit.startswith("CNY") else "per_share"
        return value / Decimal("10"), normalized_unit
    if unit in {"CNY", "shares", "per_share", "CNY_per_share"}:
        return value, unit
    return None


def _validated_date_facts(
    value: Any,
    quotes_by_id: Mapping[str, str],
) -> tuple[list[dict[str, Any]], bool]:
    if not isinstance(value, list):
        return [], False
    validated_by_identity: dict[tuple[str, str], dict[str, Any]] = {}
    all_valid = True
    for item in value:
        if not isinstance(item, Mapping):
            all_valid = False
            continue
        fact = dict(item)
        fact_date = str(fact.get("date") or "").strip()
        date_type = str(fact.get("date_type") or "").strip()
        evidence_ids = tuple(
            str(item_id).strip()
            for item_id in (fact.get("evidence_ids") or [])
            if str(item_id).strip()
        )
        identity = (fact_date, date_type)
        supporting_evidence_ids = [
            item_id for item_id in evidence_ids
            if item_id in quotes_by_id
            and _date_role_and_date_in_text(
                date_type, fact_date, quotes_by_id[item_id]
            )
        ]
        if not supporting_evidence_ids or date_type == "unknown":
            all_valid = False
            continue
        existing = validated_by_identity.get(identity)
        if existing is None:
            fact["evidence_ids"] = list(dict.fromkeys(supporting_evidence_ids))
            validated_by_identity[identity] = fact
            continue
        existing["evidence_ids"] = list(dict.fromkeys([
            *(existing.get("evidence_ids") or []),
            *supporting_evidence_ids,
        ]))
    return list(validated_by_identity.values()), all_valid


def _factor_date_priority(
    event_type: Any,
    *,
    source_profile: Optional[str],
    action_type: Optional[str],
) -> tuple[str, ...]:
    normalized_event = str(event_type or "").strip()
    if str(source_profile or "").strip() == "cninfo_allotment" or str(
        action_type or ""
    ).strip() == "rights":
        return ("ex_date",)
    if normalized_event == "share_reform":
        return (
            "ex_date", "ex_dividend_date", "resumption_date",
            "implementation_date", "consideration_payment_date",
        )
    if normalized_event == "restructuring_capitalization":
        return (
            "ex_date", "ex_dividend_date", "implementation_date",
            "listing_date", "resumption_date",
        )
    return ("ex_date", "ex_dividend_date")


def _select_canonical_date_fact(
    facts: Sequence[Mapping[str, Any]],
    *,
    event_type: Any,
    source_profile: Optional[str],
    action_type: Optional[str],
) -> tuple[Optional[dict[str, Any]], list[str]]:
    dates_by_role: dict[str, set[str]] = defaultdict(set)
    for fact in facts:
        dates_by_role[_date_semantic_role(fact.get("date_type"))].add(
            str(fact.get("date") or "").strip()
        )
    conflicts = [
        f"date role {role} has conflicting dates: {', '.join(sorted(values))}"
        for role, values in dates_by_role.items()
        if role and len(values) > 1
    ]
    if conflicts:
        return None, conflicts
    for role in _factor_date_priority(
        event_type, source_profile=source_profile, action_type=action_type
    ):
        matching = [
            dict(fact) for fact in facts
            if str(fact.get("date_type") or "").strip() == role
        ]
        if matching:
            return matching[0], []
    return None, []


def _validated_economic_primitives(
    value: Any,
    quotes_by_id: Mapping[str, str],
) -> tuple[list[dict[str, Any]], bool]:
    if not isinstance(value, list):
        return [], False
    validated_by_signature: dict[tuple[str, Decimal, str, str], dict[str, Any]] = {}
    all_valid = True
    fact_id_signatures: dict[str, tuple[str, Decimal, str, str]] = {}
    for item in value:
        if not isinstance(item, Mapping):
            all_valid = False
            continue
        primitive = dict(item)
        fact_id = str(primitive.get("fact_id") or "").strip()
        evidence_ids = tuple(
            str(item_id).strip()
            for item_id in (primitive.get("evidence_ids") or [])
            if str(item_id).strip()
        )
        normalized_value = _normalize_primitive_value(primitive)
        supporting_evidence_ids = [
            item_id for item_id in evidence_ids
            if item_id in quotes_by_id
            and _primitive_supported_by_quote(primitive, quotes_by_id[item_id])
        ]
        if (
            not fact_id
            or normalized_value is None
            or not supporting_evidence_ids
        ):
            all_valid = False
            continue
        normalized_number, normalized_unit = normalized_value
        signature = (
            str(primitive.get("fact_type") or ""),
            normalized_number,
            normalized_unit,
            str(primitive.get("beneficiary_scope") or ""),
        )
        prior_signature = fact_id_signatures.get(fact_id)
        if prior_signature is not None and prior_signature != signature:
            all_valid = False
            continue
        fact_id_signatures[fact_id] = signature
        existing = validated_by_signature.get(signature)
        if existing is not None:
            existing["evidence_ids"] = list(dict.fromkeys([
                *(existing.get("evidence_ids") or []),
                *supporting_evidence_ids,
            ]))
            continue
        primitive["evidence_ids"] = list(dict.fromkeys(supporting_evidence_ids))
        primitive["_normalized_value"], primitive["_normalized_unit"] = normalized_value
        validated_by_signature[signature] = primitive
    return list(validated_by_signature.values()), all_valid


def _semantic_span(value: Any) -> str:
    return normalize_page_text(str(value or "")).strip()


def _span_occurrences(text: str, span: str) -> list[tuple[int, int]]:
    if not span:
        return []
    occurrences: list[tuple[int, int]] = []
    start = 0
    while True:
        index = text.find(span, start)
        if index < 0:
            break
        occurrences.append((index, index + len(span)))
        start = index + 1
    return occurrences


def _evidence_decimal(value: Any) -> Optional[Decimal]:
    text = _semantic_span(value)
    compact = re.sub(r"[,，\s\u00a0\u3000]", "", text)
    if not re.fullmatch(r"\d+(?:\.\d+)?", compact):
        return None
    return _decimal(compact)


def _split_value_and_trailing_unit(
    unit: str,
    value_text: str,
    unit_text: str,
) -> Optional[tuple[Decimal, str]]:
    """Accept natural Chinese phrasing like value_text='14 股' with unit_text='每 10 股'."""
    compact_value = re.sub(r"[,，\s\u00a0\u3000]", "", value_text)
    compact_unit = re.sub(r"\s+", "", unit_text)
    if unit in {"per_10_shares", "per_share"}:
        match = re.fullmatch(r"(\d+(?:\.\d+)?)(股(?:份)?)", compact_value)
        if not match:
            return None
        basis_pattern = (
            r"每(?:持有)?(?:10|十)股"
            if unit == "per_10_shares"
            else r"每(?:(?:1|一))?股"
        )
        if not re.fullmatch(basis_pattern, compact_unit):
            return None
        parsed = _decimal(match.group(1))
        return (parsed, match.group(2)) if parsed is not None else None
    if unit in {"CNY_per_10_shares", "CNY_per_share"}:
        match = re.fullmatch(
            r"(\d+(?:\.\d+)?)(人民币元|元人民币|元)",
            compact_value,
        )
        if not match:
            return None
        basis_pattern = (
            r"每(?:持有)?(?:10|十)股"
            if unit == "CNY_per_10_shares"
            else r"每(?:(?:1|一))?股"
        )
        if not re.fullmatch(basis_pattern, compact_unit):
            return None
        parsed = _decimal(match.group(1))
        return (parsed, match.group(2)) if parsed is not None else None
    return None


def _basis_matches_unit(
    unit: str,
    basis_text: Any,
    unit_text: str,
    relation_text: Any = None,
) -> bool:
    basis = re.sub(r"\s+", "", _semantic_span(basis_text))
    relation = re.sub(r"\s+", "", _semantic_span(relation_text))
    unit_contexts = [value for value in (basis, relation) if value]
    compact_unit = re.sub(r"\s+", "", unit_text)
    if unit in {"per_10_shares", "CNY_per_10_shares"}:
        return any(
            re.search(r"每(?:持有)?(?:10|十)股", value)
            for value in unit_contexts
        )
    if unit in {"per_share", "CNY_per_share"}:
        return bool(
            any(
                re.search(r"每(?:(?:1|一))?股", value)
                and not re.search(r"每(?:持有)?(?:10|十)股", value)
                for value in unit_contexts
            )
            or re.search(r"/股$", compact_unit)
        )
    return basis_text in {None, ""}


def _unit_text_matches(
    unit: str,
    unit_text: Any,
    basis_text: Any,
    relation_text: Any = None,
) -> bool:
    compact = re.sub(r"\s+", "", _semantic_span(unit_text))
    currency_unit = re.sub(
        r"[（(](?:含税|不含税|税前|税后)[）)]$",
        "",
        compact,
    )
    if unit == "10k_CNY":
        return currency_unit in {"万元", "人民币万元"}
    if unit == "CNY":
        return currency_unit in {"元", "人民币元", "元人民币"}
    if unit == "10k_shares":
        return bool(re.fullmatch(r"(?:[\u4e00-\u9fffA-Za-z]{0,12})万股(?:份)?", compact))
    if unit == "shares":
        return bool(re.fullmatch(r"(?:[\u4e00-\u9fffA-Za-z]{0,12})股(?:份)?", compact))
    if unit in {"CNY_per_share", "CNY_per_10_shares"}:
        return currency_unit in {
            "元", "人民币元", "元人民币", "元/股", "人民币元/股",
        } and (
            _basis_matches_unit(unit, basis_text, currency_unit, relation_text)
        )
    if unit in {"per_share", "per_10_shares"}:
        share_unit = bool(
            compact == "股/股"
            or re.fullmatch(
                r"(?:[\u4e00-\u9fffA-Za-z]{0,12})股(?:份)?"
                r"(?:/股)?",
                compact,
            )
        )
        return share_unit and _basis_matches_unit(
            unit,
            basis_text,
            compact,
            relation_text,
        )
    return False


def _date_semantic_binding_supported(
    fact: Mapping[str, Any],
    binding: Mapping[str, Any],
    quotes_by_id: Mapping[str, str],
) -> bool:
    evidence_id = str(binding.get("evidence_id") or "").strip()
    quote = quotes_by_id.get(evidence_id)
    role_text = _semantic_span(binding.get("role_text"))
    date_text = _semantic_span(binding.get("date_text"))
    if not quote or not role_text or not date_text:
        return False
    role_positions = _span_occurrences(quote, role_text)
    date_positions = _span_occurrences(quote, date_text)
    if not role_positions or not date_positions:
        return False
    if not _date_in_text(str(fact.get("date") or ""), date_text):
        return False
    return any(
        max(role_end, date_end) - min(role_start, date_start)
        <= MAX_SEMANTIC_BINDING_CHARACTERS
        for role_start, role_end in role_positions
        for date_start, date_end in date_positions
    )


def _economic_semantic_binding_supported(
    primitive: Mapping[str, Any],
    binding: Mapping[str, Any],
    quotes_by_id: Mapping[str, str],
) -> bool:
    evidence_id = str(binding.get("evidence_id") or "").strip()
    quote = quotes_by_id.get(evidence_id)
    subject_text = _semantic_span(binding.get("subject_text"))
    relation_text = _semantic_span(binding.get("relation_text"))
    value_text = _semantic_span(binding.get("value_text"))
    unit_text = _semantic_span(binding.get("unit_text"))
    basis_value = binding.get("basis_text")
    basis_text = _semantic_span(basis_value) if basis_value is not None else ""
    spans = [subject_text, relation_text, value_text, unit_text]
    if basis_text:
        spans.append(basis_text)
    if not quote or any(not span for span in spans):
        return False
    positions = {span: _span_occurrences(quote, span) for span in spans}
    if any(not items for items in positions.values()):
        return False
    value = _decimal(primitive.get("value"))
    if value is None:
        return False
    unit = str(primitive.get("unit") or "").strip()
    inline_unit_split = None
    parsed_value = _evidence_decimal(value_text)
    if parsed_value is None:
        inline_unit_split = _split_value_and_trailing_unit(
            unit, value_text, unit_text
        )
        if inline_unit_split is None or inline_unit_split[0] != value:
            return False
    elif parsed_value != value:
        return False
    if inline_unit_split is None and not _unit_text_matches(
        unit, unit_text, basis_value, relation_text
    ):
        return False
    if inline_unit_split is not None and basis_text:
        compact_basis = re.sub(r"\s+", "", basis_text)
        has_per_10 = bool(re.search(r"每(?:持有)?(?:10|十)股", compact_basis))
        has_per_1 = bool(re.search(r"每(?:(?:1|一))?股", compact_basis)) and not has_per_10
        if unit in {"per_10_shares", "CNY_per_10_shares"} and has_per_1:
            return False
        if unit in {"per_share", "CNY_per_share"} and has_per_10:
            return False
    for relation_start, relation_end in positions[relation_text]:
        for value_start, value_end in positions[value_text]:
            if inline_unit_split is None:
                if relation_end <= value_start:
                    relation_gap = value_start - relation_end
                elif value_end <= relation_start:
                    relation_gap = relation_start - value_end
                else:
                    continue
            else:
                if relation_end <= value_start:
                    relation_gap = value_start - relation_end
                elif value_end <= relation_start:
                    relation_gap = relation_start - value_end
                elif relation_start <= value_start and value_end <= relation_end:
                    relation_gap = 0
                else:
                    continue
            if relation_gap > 160:
                continue
            for unit_start, unit_end in positions[unit_text]:
                if inline_unit_split is None:
                    if value_end > unit_start or unit_start - value_end > 24:
                        continue
                else:
                    if unit_end > value_start or value_start - unit_end > 40:
                        continue
                binding_positions = [
                    (relation_start, relation_end),
                    (value_start, value_end),
                    (unit_start, unit_end),
                ]
                span_min = min(start for start, _ in binding_positions)
                span_max = max(end for _, end in binding_positions)
                subject_nearby = any(
                    max(subject_end, span_max) - min(subject_start, span_min)
                    <= MAX_SEMANTIC_BINDING_CHARACTERS
                    for subject_start, subject_end in positions[subject_text]
                )
                if not subject_nearby:
                    continue
                if basis_text:
                    basis_nearby = any(
                        basis_end <= value_start
                        and value_start - basis_start
                        <= MAX_SEMANTIC_BINDING_CHARACTERS
                        for basis_start, basis_end in positions[basis_text]
                    )
                    if not basis_nearby:
                        continue
                if max(end for _, end in binding_positions) - min(
                    start for start, _ in binding_positions
                ) <= MAX_SEMANTIC_BINDING_CHARACTERS:
                    return True
    return False


_DIRECT_PRIMITIVE_FIELDS = {
    "cash_ratio": "cash_dividend",
    "bonus_ratio": "bonus_shares",
    "capitalization_ratio": "capitalization_shares",
    "rights_ratio": "rights_shares",
    "rights_price": "rights_price",
}
_TOTAL_PRIMITIVE_FIELDS = {
    "cash_total": "cash_dividend",
    "bonus_share_total": "bonus_shares",
    "capitalization_share_total": "capitalization_shares",
    "rights_share_total": "rights_shares",
}
_DISTRIBUTED_PAIRS = (
    ("bonus_share_total", "bonus_ratio"),
    ("capitalization_share_total", "capitalization_ratio"),
    ("rights_share_total", "rights_ratio"),
)


def _derivation_row(
    *,
    formula_id: str,
    inputs: Sequence[Mapping[str, Any]],
    normalized_inputs: Mapping[str, Decimal],
    output_field: str,
    output_value: Decimal,
    output_unit: str,
) -> dict[str, Any]:
    unique_inputs: list[Mapping[str, Any]] = []
    seen_fact_ids: set[str] = set()
    for item in inputs:
        fact_id = str(item.get("fact_id") or "")
        if not fact_id or fact_id in seen_fact_ids:
            continue
        seen_fact_ids.add(fact_id)
        unique_inputs.append(item)
    return {
        "formula_id": formula_id,
        "input_fact_ids": [str(item.get("fact_id")) for item in unique_inputs],
        "normalized_inputs": {
            name: _decimal_text(value) for name, value in normalized_inputs.items()
        },
        "output_field": output_field,
        "output_value": _decimal_text(output_value),
        "output_unit": output_unit,
        "tolerance": _decimal_text(DERIVATION_TOLERANCE),
        "evidence_ids": sorted({
            str(evidence_id)
            for item in unique_inputs
            for evidence_id in (item.get("evidence_ids") or [])
            if str(evidence_id)
        }),
    }


def _derive_economic_terms(
    primitives: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Decimal], list[str]]:
    by_type: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for primitive in primitives:
        by_type[str(primitive.get("fact_type") or "")].append(primitive)
    derivations: list[dict[str, Any]] = []
    candidates: dict[str, list[tuple[Decimal, dict[str, Any]]]] = defaultdict(list)
    derivation_signatures: set[tuple[Any, ...]] = set()
    derivation_limit_exceeded = False

    def add_derivation(row: dict[str, Any]) -> bool:
        nonlocal derivation_limit_exceeded
        signature = (
            row["formula_id"],
            tuple(row["input_fact_ids"]),
            row["output_field"],
            row["output_value"],
        )
        if signature in derivation_signatures:
            return True
        if len(derivations) >= MAX_ECONOMIC_DERIVATIONS:
            derivation_limit_exceeded = True
            return False
        derivation_signatures.add(signature)
        derivations.append(row)
        return True

    for fact_type, output_field in _DIRECT_PRIMITIVE_FIELDS.items():
        for primitive in by_type.get(fact_type, []):
            value = primitive["_normalized_value"]
            unit = primitive["_normalized_unit"]
            expected_unit = "CNY_per_share" if output_field in {
                "cash_dividend", "rights_price"
            } else "per_share"
            if unit != expected_unit:
                continue
            row = _derivation_row(
                formula_id=f"direct_{fact_type}_normalization_v1",
                inputs=[primitive],
                normalized_inputs={fact_type: value},
                output_field=output_field,
                output_value=value,
                output_unit=(
                    "currency_per_share" if output_field == "rights_price" else "per_share"
                ),
            )
            if add_derivation(row):
                candidates[output_field].append((value, row))

    base_candidates: list[tuple[Decimal, str, dict[str, Any]]] = []
    base_candidate_keys: set[tuple[Decimal, str]] = set()
    for primitive in by_type.get("base_share_count", []):
        if primitive["_normalized_unit"] != "shares":
            continue
        value = primitive["_normalized_value"]
        if value <= 0:
            continue
        row = _derivation_row(
            formula_id="direct_base_share_count_v1",
            inputs=[primitive],
            normalized_inputs={"base_share_count": value},
            output_field="base_shares",
            output_value=value,
            output_unit="shares",
        )
        scope = str(primitive.get("beneficiary_scope"))
        if add_derivation(row) and (value, scope) not in base_candidate_keys:
            base_candidate_keys.add((value, scope))
            base_candidates.append((value, scope, row))

    for total_type, ratio_type in _DISTRIBUTED_PAIRS:
        for total in by_type.get(total_type, []):
            for ratio in by_type.get(ratio_type, []):
                scope = str(total.get("beneficiary_scope") or "")
                if scope != str(ratio.get("beneficiary_scope") or "") or scope == "unknown":
                    continue
                total_value = total["_normalized_value"]
                ratio_value = ratio["_normalized_value"]
                if (
                    total["_normalized_unit"] != "shares"
                    or ratio["_normalized_unit"] != "per_share"
                    or ratio_value <= 0
                ):
                    continue
                base_value = total_value / ratio_value
                row = _derivation_row(
                    formula_id=f"{total_type}_over_{ratio_type}_base_v1",
                    inputs=[total, ratio],
                    normalized_inputs={total_type: total_value, ratio_type: ratio_value},
                    output_field="base_shares",
                    output_value=base_value,
                    output_unit="shares",
                )
                if (
                    add_derivation(row)
                    and (base_value, scope) not in base_candidate_keys
                ):
                    base_candidate_keys.add((base_value, scope))
                    base_candidates.append((base_value, scope, row))

    for total_type, output_field in _TOTAL_PRIMITIVE_FIELDS.items():
        for total in by_type.get(total_type, []):
            expected_unit = "CNY" if total_type == "cash_total" else "shares"
            if total["_normalized_unit"] != expected_unit:
                continue
            total_scope = str(total.get("beneficiary_scope") or "")
            for base_value, base_scope, base_row in base_candidates:
                if total_scope != base_scope or total_scope == "unknown" or base_value <= 0:
                    continue
                output_value = total["_normalized_value"] / base_value
                base_input_ids = set(base_row["input_fact_ids"])
                base_inputs = [
                    primitive for primitive in primitives
                    if str(primitive.get("fact_id")) in base_input_ids
                ]
                inputs = [total, *base_inputs]
                normalized_inputs = {
                    total_type: total["_normalized_value"],
                    "base_shares": base_value,
                }
                normalized_inputs.update({
                    f"fact:{primitive.get('fact_id')}": primitive["_normalized_value"]
                    for primitive in base_inputs
                    if str(primitive.get("fact_id")) != str(total.get("fact_id"))
                })
                row = _derivation_row(
                    formula_id=f"{total_type}_over_derived_base_v1",
                    inputs=inputs,
                    normalized_inputs=normalized_inputs,
                    output_field=output_field,
                    output_value=output_value,
                    output_unit="per_share",
                )
                if add_derivation(row):
                    candidates[output_field].append((output_value, row))

    resolved: dict[str, Decimal] = {}
    conflicts: list[str] = []
    for output_field, values in candidates.items():
        distinct: list[Decimal] = []
        for value, _ in values:
            if not any(_decimal_close(value, known) for known in distinct):
                distinct.append(value)
        if len(distinct) > 1:
            conflicts.append(
                f"deterministic formulas disagree for {output_field}: "
                + ", ".join(_decimal_text(value) for value in distinct)
            )
        elif distinct:
            resolved[output_field] = distinct[0]
    if derivation_limit_exceeded:
        conflicts.insert(
            0,
            "deterministic derivation catalog exceeded the bounded limit; "
            "automatic economic resolution was disabled",
        )
        resolved = {}
    return derivations, resolved, conflicts


def _normalize_term_per_share(name: str, term: Any) -> Optional[Decimal]:
    if not isinstance(term, Mapping):
        return None
    value = _decimal(term.get("value"))
    if value is None:
        return None
    unit = str(term.get("unit") or "")
    if name == "rights_price":
        return value if unit == "currency_per_share" else None
    if unit == "per_10_shares":
        return value / Decimal("10")
    return value if unit == "per_share" else None


def _canonicalize_effective_date_semantics(
    result: Mapping[str, Any],
    *,
    source_profile: Optional[str],
    action_type: Optional[str],
    official_date_text: str,
) -> dict[str, Any]:
    """Replace an incompatible date role with a supported same-day role."""
    normalized = deepcopy(dict(result))
    event_type = normalized.get("event_type")
    effective_date_type = normalized.get("effective_date_type")
    if _effective_date_type_compatible(
        event_type,
        effective_date_type,
        source_profile=source_profile,
        action_type=action_type,
    ):
        return normalized
    effective_date = str(normalized.get("effective_date") or "").strip()
    if not effective_date:
        return normalized
    alternatives = normalized.get("alternative_dates")
    if not isinstance(alternatives, list):
        return normalized
    priority = {
        name: index
        for index, name in enumerate((
            "ex_date",
            "ex_dividend_date",
            "resumption_date",
            "implementation_date",
            "consideration_payment_date",
            "listing_date",
        ))
    }
    compatible = [
        item for item in alternatives
        if isinstance(item, Mapping)
        and str(item.get("date") or "").strip() == effective_date
        and _date_in_text(effective_date, official_date_text)
        and _date_role_in_text(item.get("date_type"), official_date_text)
        and _effective_date_type_compatible(
            event_type,
            item.get("date_type"),
            source_profile=source_profile,
            action_type=action_type,
        )
    ]
    compatible.sort(
        key=lambda item: priority.get(str(item.get("date_type") or "").strip(), 999)
    )
    if compatible:
        selected = compatible[0]
        normalized["effective_date_type"] = str(
            selected.get("date_type") or ""
        ).strip()
        date_basis = str(selected.get("date_basis") or "").strip()
        if date_basis:
            normalized["date_basis"] = date_basis
    return normalized


def canonical_supported_economic_fields(value: Any) -> set[str]:
    fields = {
        str(item).strip()
        for item in (value if isinstance(value, list) else [])
        if str(item).strip()
    }
    return {
        canonical
        for canonical, aliases in _ECONOMIC_FIELD_ALIASES.items()
        if fields & aliases
    }


def _economic_value_in_quote(
    name: str,
    term: Mapping[str, Any],
    quote: str,
) -> bool:
    try:
        expected = float(term.get("value"))
    except (TypeError, ValueError):
        return False
    expected_values = {expected}
    ten_share_basis = bool(re.search(
        r"(?:(?:每\s*)?10\s*股?|(?:每\s*)?十\s*股)\s*(?=送|转|派|配)",
        quote,
    ))
    one_share_basis = bool(re.search(r"(?:每\s*)?(?:1|一)\s*股", quote))
    unit = str(term.get("unit") or "")
    if name != "rights_price" and unit == "per_share" and ten_share_basis:
        expected_values.add(expected * 10.0)
    if name != "rights_price" and unit == "per_10_shares" and one_share_basis:
        expected_values.add(expected / 10.0)
    for pattern in _ECONOMIC_VALUE_PATTERNS.get(name, ()):
        for match in re.finditer(pattern, quote):
            try:
                actual = float(match.group(1))
            except (TypeError, ValueError):
                continue
            if any(
                math.isclose(actual, candidate, rel_tol=1e-9, abs_tol=1e-9)
                for candidate in expected_values
            ):
                return True
    return False


def _event_type_compatible(
    event_type: Any,
    *,
    source_profile: Optional[str],
    action_type: Optional[str],
    official_text: str = "",
    candidate_titles: Sequence[str] = (),
) -> bool:
    normalized_event = str(event_type or "").strip()
    normalized_profile = str(source_profile or "").strip()
    normalized_action = str(action_type or "").strip()
    if normalized_event == "unknown":
        return False
    if normalized_profile == "cninfo_allotment" or normalized_action == "rights":
        return normalized_event in {"rights_issue", "mixed"}
    if normalized_action == "mixed_distribution" and normalized_event == "share_reform":
        official_context = " ".join([official_text, *candidate_titles])
        identifies_share_reform = bool(re.search(
            r"(?:股权分置改革|股改).{0,40}(?:实施|对价|复牌)|"
            r"(?:实施|对价|复牌).{0,40}(?:股权分置改革|股改)",
            official_context,
        ))
        if identifies_share_reform:
            return True
    allowed_by_action = {
        "dividend": {"dividend", "mixed"},
        "bonus": {"bonus_issue", "mixed"},
        "capitalization": {
            "capitalization",
            "restructuring_capitalization",
            "mixed",
        },
        "mixed_distribution": {"mixed"},
    }
    if normalized_action in allowed_by_action:
        return normalized_event in allowed_by_action[normalized_action]
    if normalized_profile == "cninfo_dividend":
        return normalized_event != "rights_issue"
    return bool(normalized_event)


def _effective_date_type_compatible(
    event_type: Any,
    effective_date_type: Any,
    *,
    source_profile: Optional[str],
    action_type: Optional[str],
) -> bool:
    normalized_event = str(event_type or "").strip()
    normalized_date_type = str(effective_date_type or "").strip()
    normalized_profile = str(source_profile or "").strip()
    normalized_action = str(action_type or "").strip()
    if normalized_profile == "cninfo_allotment" or normalized_action == "rights":
        return normalized_date_type == "ex_date"
    if normalized_event == "share_reform":
        return normalized_date_type in {
            "ex_date",
            "implementation_date",
            "resumption_date",
            "consideration_payment_date",
        }
    if normalized_event == "restructuring_capitalization":
        return normalized_date_type in {
            "ex_date",
            "implementation_date",
            "listing_date",
            "resumption_date",
        }
    return normalized_date_type in {"ex_date", "ex_dividend_date"}


def _date_semantic_role(value: Any) -> str:
    normalized = str(value or "").strip()
    if normalized in {"ex_date", "ex_dividend_date"}:
        return "ex_date"
    return normalized


def _has_same_role_date_conflict(
    effective_date: Any,
    effective_date_type: Any,
    alternative_dates: Any,
) -> bool:
    if not isinstance(alternative_dates, list):
        return False
    dates_by_role: dict[str, set[str]] = defaultdict(set)
    primary_role = _date_semantic_role(effective_date_type)
    primary_date = str(effective_date or "").strip()
    if primary_role and primary_date:
        dates_by_role[primary_role].add(primary_date)
    for item in alternative_dates:
        if not isinstance(item, Mapping):
            return True
        role = _date_semantic_role(item.get("date_type"))
        related_date = str(item.get("date") or "").strip()
        if not role or not related_date:
            return True
        dates_by_role[role].add(related_date)
    return any(len(values) > 1 for values in dates_by_role.values())
