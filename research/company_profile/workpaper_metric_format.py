"""Versioned opt-in preservation of source-native unnormalized metrics.

This is a local format operation, not a source or semantic approval. Callers
must still apply the ordinary typed fact, source binding and review contracts.
"""
from __future__ import annotations

import re
from collections.abc import Mapping
from copy import deepcopy
from decimal import Decimal

METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v1"
RAW_NULL_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v2.raw-null-accounting"
GROUPED_DECIMAL_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v3.grouped-decimal"
LOCAL_METRIC_PRESERVATION_POLICY = "source_metric_unparsed_value_null.v4.local-preservation"
EXACT_DECIMAL_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"
LOCAL_PRESERVATION_POLICIES = (LOCAL_METRIC_PRESERVATION_POLICY, EXACT_DECIMAL_METRIC_FORMAT_POLICY)
METRIC_FORMAT_POLICIES = (
    METRIC_FORMAT_POLICY,
    RAW_NULL_METRIC_FORMAT_POLICY,
    GROUPED_DECIMAL_METRIC_FORMAT_POLICY,
    LOCAL_METRIC_PRESERVATION_POLICY,
    EXACT_DECIMAL_METRIC_FORMAT_POLICY,
)
METRIC_FORMAT_FLAG = "workpaper_metric_format_policy"
_DIRECTIONAL_PERCENT = re.compile(r"(?:同比)?(?:下降|增长)[0-9]+(?:\.[0-9]+)?%")
_DECIMAL_STRING = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_LOCAL_REASON = "程序说明：本地格式不能安全标准化；保留原始方向表达，不推断数值或符号。"
_RAW_NULL_REASON = "程序说明：模型未提供标准化数值及说明；保留原文和null，未判断来源不确定的原因。"
_ACCOUNTING_REASON = "程序说明：原会计括号写法与模型明确负值提案一致；保留原文和null，未作数值标准化。"
_ACCOUNTING_NUMBER = re.compile(r"(?:\((\d+|\d{1,3}(?:,\d{3})+)(\.\d+)?\)|（(\d+|\d{1,3}(?:,\d{3})+)(\.\d+)?）)")
_GROUPED_DECIMAL = re.compile(r"[+-]?[1-9][0-9]{0,2}(?:,[0-9]{3})+(?:\.[0-9]+)?")
_PLAIN_DECIMAL = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?")
_EXACT_RAW_WITH_UNIT = re.compile(
    r"^([+-]?(?:[1-9][0-9]{0,2}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?)\s*(万亿元|亿元|百万元|万元|千元|元|%|％)$"
)
LOCAL_PRESERVATION_REASON = "程序说明：v4单指标格式保真；保留原文和null，不推断数值或符号。"


def local_metric_qualifier(raw):
    """Only the bounded source spellings observed by the workpaper owner."""
    raw = raw.strip()
    if raw.startswith(("近", "约")):
        return "approximate"
    if raw.startswith(("超", "突破")) or re.search(r"\d余", raw):
        return "greater_than"
    return "exact"


def check_local_metric_units(metric):
    """Also run before null return: uncertainty cannot relabel a magnitude."""
    from .workpaper import _money_unit_spelling

    unit, source = metric.get("unit"), metric.get("source_unit")
    raw = metric.get("raw_value")
    if isinstance(raw, str) and "人民币" in raw and metric.get("currency") not in (None, "人民币", "CNY", "RMB"):
        raise ValueError("currency conflicts with the explicit raw value")
    if isinstance(raw, str) and (match := re.search(r"(人民币)?(万亿元|亿元|百万元|万元|千元|元)(人民币)?$", raw.strip())):
        declared = {scale for u in (unit, source) if (scale := _money_unit_spelling(u))}
        if declared and declared != {match[2]}:
            raise ValueError("source_unit cannot relabel the raw monetary magnitude")
    if unit is not None and source is not None and unit != source:
        if not (isinstance(unit, str) and isinstance(source, str) and (
            (source, unit) == ("个百分点", "百分点")
            or ((source, unit) in {("%", "百分点"), ("％", "百分点")}
             and (metric.get("value") is not None or isinstance(raw, str) and raw.endswith("个百分点")))
            or bool(_money_unit_spelling(unit) and _money_unit_spelling(unit) == _money_unit_spelling(source))
            or source.replace("／", "/") == unit.replace("／", "/"))):
            raise ValueError("source_unit cannot relabel a numeric magnitude")


def _local_number(text, metric):
    """Read a literal proposal for comparison only, never assign its value."""
    from .workpaper import _money_unit_spelling

    text = text.strip()
    if _ACCOUNTING_NUMBER.fullmatch(text):
        return -Decimal(text[1:-1].replace(",", ""))
    text = re.sub(r"^(?:超过|突破|近|约|超)\s*", "", text)
    negative = re.match(r"^(?:同比)?下降", text)
    text = re.sub(r"^(?:同比)?(?:下降|增长)", "", text)
    unit = metric.get("source_unit") or metric.get("unit")
    if unit:
        if not isinstance(unit, str):
            return None
        text = text.replace("／", "/")
        suffix = unit.replace("／", "/")
        # A repeated '%' is display decoration, never percentage points.
        if suffix in {"%", "％"}:
            text = text.rstrip("%％").strip()
        elif text.endswith(suffix):
            text = text[:-len(suffix)].strip()
        elif (match := re.search(r"(万亿元|亿元|百万元|万元|千元|元)$", text)):
            if not (_money_unit_spelling(unit) and _money_unit_spelling(unit) == match[1]):
                return None
            text = text[:match.start()].strip()
        elif text.endswith(("万", "亿")) and unit.startswith(text[-1]):
            # Observed 1,971万 beside 万人次; no magnitude conversion.
            text = text[:-1].strip()
    text = text.removesuffix("余").strip()
    # Arabic ordinal spelling is comparison-only; preserved values remain null.
    if re.fullmatch(r"第[0-9]+", text):
        text = text[1:]
    if not (_PLAIN_DECIMAL.fullmatch(text) or _GROUPED_DECIMAL.fullmatch(text)):
        return None
    value = Decimal(text.replace(",", ""))
    return -value if negative else value


def _preserve_local_metric(metric):
    """Salvage known formatting only after checking the explicit proposal."""
    from pydantic import ValidationError
    from .workpaper import WorkpaperMetric

    try:
        check_local_metric_units(metric)
        WorkpaperMetric.model_validate(metric, context={"source_spelling_v24": True})
    except ValidationError as exc:
        allowed = ("metric qualifier must match original raw value", "metric values must be decimal strings",
                   "normalized value must preserve the original value and unit",
                   "unnormalized metric requires an uncertainty reason", "unknown unit requires a null normalized value")
        if any(error["type"] != "value_error" or not any(
            message in error["msg"] for message in allowed) for error in exc.errors()):
            return False
    except ValueError:
        return False
    else:
        if metric.get("value") is not None:
            return False
        # New raw/null values still acquire a durable marker for unit checks.
    raw, value = metric.get("raw_value"), metric.get("value")
    if not isinstance(raw, str) or not raw.strip() or metric.get("qualifier", "exact") not in {
        "exact", "approximate", "greater_than"
    }:
        return False
    if metric.get("qualifier", "exact") not in {"exact", local_metric_qualifier(raw)}:
        return False
    if (metric.get("unit") == "百分点" and metric.get("source_unit") in {"%", "％"}
        and not raw.endswith("个百分点")):
        return False  # A format fallback cannot decide a rate/point interpretation.
    if value is not None:
        if not isinstance(value, str):
            return False
        reference, proposal = _local_number(raw, metric), _local_number(value, metric)
        if reference is None or proposal is None or reference != proposal:
            if not (raw.strip() in {"-", "不适用", "扭亏"} and value.strip() == raw.strip()):
                return False
    reason = metric.get("uncertainty_reason")
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        return False
    metric.update(value=None, qualifier=local_metric_qualifier(raw),
        uncertainty_reason="；".join(dict.fromkeys(filter(None, (reason, LOCAL_PRESERVATION_REASON)))))
    return True


def _same_unit_grouped_value(metric):
    """Remove only proper value grouping backed by its unchanged raw number.

    This is not a source verdict: the two callers still run their ordinary
    typed fact and cited-source checks after this mechanical operation.
    """
    raw, value = metric.get("raw_value"), metric.get("value")
    unit, source = metric.get("unit"), metric.get("source_unit")
    if (not isinstance(value, str) or not _GROUPED_DECIMAL.fullmatch(value)
        or not isinstance(raw, str) or not isinstance(unit, str) or not unit.strip()
        or source is not None and (not isinstance(source, str) or not source.strip())
        or metric.get("qualifier", "exact") != "exact"):
        return None
    if source is not None and source != unit:
        from .workpaper import _money_unit_spelling

        if not (_money_unit_spelling(unit) and _money_unit_spelling(unit) == _money_unit_spelling(source)):
            return None  # No magnitude conversion or percent/points relabelling.
    number = raw.strip()
    raw_unit = source or unit
    if number.endswith(raw_unit):
        number = number[:-len(raw_unit)].strip()
    if not (_GROUPED_DECIMAL.fullmatch(number) or _PLAIN_DECIMAL.fullmatch(number)):
        return None  # No broken grouping, line joins, exponent, direction or guessed sign.
    plain = value.replace(",", "")
    return plain if Decimal(number.replace(",", "")) == Decimal(plain) else None


def _compatible_units(metric):
    from .workpaper import _money_unit_spelling

    unit, source = metric.get("unit"), metric.get("source_unit")
    if unit is None or source is None or unit == source:
        return True
    return isinstance(unit, str) and isinstance(source, str) and (
        (unit, source) in {("百分点", "%"), ("百分点", "％"), ("百分点", "个百分点")}
        or bool(_money_unit_spelling(unit) and _money_unit_spelling(unit) == _money_unit_spelling(source)))


def _exact_decimal_v5_normalize(metric, fact_id, index):
    """Deterministic zero-inference v5 normalization for omitted value/unit on exact decimals.

    Never guesses a sign, converts magnitude, splits compound cells, or overrides
    an explicit uncertainty_reason or non-exact qualifier. Callers still enforce
    WorkpaperMetric validation and strict _check_fact_source / unit checks.
    """
    from .workpaper import _money_unit_spelling

    raw = metric.get("raw_value")
    if (
        metric.get("value") is not None
        or metric.get("uncertainty_reason") is not None
        or metric.get("qualifier", "exact") != "exact"
        or not isinstance(raw, str)
        or not raw.strip()
        or local_metric_qualifier(raw) != "exact"
    ):
        return None
    try:
        check_local_metric_units(metric)
    except ValueError:
        return None

    unit, source_unit = metric.get("unit"), metric.get("source_unit")
    stripped_raw = raw.strip()

    # Case A: declared compatible unit, omitted value.
    if (
        isinstance(unit, str)
        and unit.strip()
        and (source_unit is None or (isinstance(source_unit, str) and source_unit.strip()))
        and (
            _compatible_units(metric)
            or (isinstance(source_unit, str) and source_unit.replace("／", "/") == unit.replace("／", "/"))
        )
        and not (unit == "百分点" and source_unit in {"%", "％"})
    ):
        candidate = stripped_raw.replace("／", "/")
        remaining = None
        if _PLAIN_DECIMAL.fullmatch(candidate) or _GROUPED_DECIMAL.fullmatch(candidate):
            remaining = candidate
        else:
            allowed_suffixes: set[str] = set()
            for u in (source_unit, unit):
                if isinstance(u, str) and u.strip():
                    allowed_suffixes.add(u.strip().replace("／", "/"))
            if unit in {"%", "％"} or source_unit in {"%", "％"}:
                allowed_suffixes.update({"%", "％"})
            if unit == "百分点" and source_unit in (None, "百分点", "个百分点"):
                allowed_suffixes.update({"个百分点", "百分点"})
            money_scale = _money_unit_spelling(source_unit or unit)
            if money_scale:
                allowed_suffixes.update({money_scale, f"人民币{money_scale}", f"{money_scale}人民币"})
            for suffix in sorted(allowed_suffixes, key=len, reverse=True):
                if candidate.endswith(suffix):
                    head = candidate[: -len(suffix)].strip()
                    if _PLAIN_DECIMAL.fullmatch(head) or _GROUPED_DECIMAL.fullmatch(head):
                        remaining = head
                        break
        if remaining is not None:
            plain = remaining.replace(",", "")
            metric["value"] = plain
            return (
                f"事实{fact_id}.metrics.{index}：程序格式规范化（v5）："
                f"value=null→{plain}；仅由精确原文与已声明兼容单位提取纯十进制值，"
                "原raw/单位/期间/引用未改，非新的模型源核或语义接受。"
            )
        return None

    # Case B: omitted BOTH value and unit, exact single number + unambiguous trailing monetary/percent unit.
    if unit is None and source_unit is None:
        matched = _EXACT_RAW_WITH_UNIT.fullmatch(stripped_raw)
        if matched is not None:
            plain = matched.group(1).replace(",", "")
            norm_unit = "%" if matched.group(2) == "％" else matched.group(2)
            metric["value"] = plain
            metric["unit"] = norm_unit
            return (
                f"事实{fact_id}.metrics.{index}：程序格式规范化（v5）："
                f"value=null→{plain}，unit=null→{norm_unit}；"
                "仅由精确单数字及无歧义尾部单位分离规范化，原raw/期间/引用未改，仍须通过严格源核验。"
            )
    return None


def normalize_directional_metric_format(raw_fact, *, policy=None):
    """Copy one raw fact, preserving narrow source phrases with null values.

    No policy means no change; v1 keeps its directional-percent behavior. V2
    additionally supplies a program-only explanation for raw/null or preserves
    complete accounting parentheses beside an agreeing explicit negative value.
    V3 also removes proper value grouping only beside an agreeing same-unit raw
    number; it preserves the sign/decimal spelling and records the operation.
    V4 additionally preserves recognized decoration/qualifier spellings at the
    original metric index, after checking the proposal and explicit units.
    V5 additionally extracts deterministic exact decimals (and unambiguous
    trailing monetary/percent units when both value and unit were omitted)
    before falling back to v4 preservation; strict source/unit checks remain.
    All other fields survive typed/source checks; none are dropped or guessed.
    """
    if policy not in (None, *METRIC_FORMAT_POLICIES):
        raise ValueError(f"unknown workpaper metric format policy: {policy!r}")
    copied = deepcopy(raw_fact)
    if policy is None or not isinstance(copied, Mapping):
        return copied, ()
    metrics = copied.get("metrics")
    if not isinstance(metrics, (tuple, list)):
        return copied, ()
    notes = []
    for index, metric in enumerate(metrics):
        if not isinstance(metric, dict):
            continue
        raw, value = metric.get("raw_value"), metric.get("value")
        if policy in (
            GROUPED_DECIMAL_METRIC_FORMAT_POLICY,
            LOCAL_METRIC_PRESERVATION_POLICY,
            EXACT_DECIMAL_METRIC_FORMAT_POLICY,
        ):
            plain = _same_unit_grouped_value(metric)
            if plain is not None:
                metric["value"] = plain
                notes.append(f"事实{copied.get('fact_id', '未知编号')}.metrics.{index}：程序格式规范化："
                    f"value={value}→{plain}；仅去除正确三位千分组，原raw/单位/符号/期间/引用未改，"
                    "非新的模型源核或语义接受。")
                continue
        if policy == EXACT_DECIMAL_METRIC_FORMAT_POLICY:
            v5_note = _exact_decimal_v5_normalize(metric, copied.get("fact_id", "未知编号"), index)
            if v5_note is not None:
                notes.append(v5_note)
                continue
            if _preserve_local_metric(metric):
                notes.append(f"事实{copied.get('fact_id', '未知编号')}.metrics.{index}：{LOCAL_PRESERVATION_REASON}")
            continue
        if policy == LOCAL_METRIC_PRESERVATION_POLICY:
            if _preserve_local_metric(metric):
                notes.append(f"事实{copied.get('fact_id', '未知编号')}.metrics.{index}：{LOCAL_PRESERVATION_REASON}")
            continue  # Do not inherit legacy direction/null shortcuts on conflicts.
        if policy in (RAW_NULL_METRIC_FORMAT_POLICY, GROUPED_DECIMAL_METRIC_FORMAT_POLICY) and isinstance(raw, str) and raw.strip() and _compatible_units(metric):
            reason = metric.get("uncertainty_reason")
            local_reason = None
            if value is None and reason is None:
                # Do not repair wrong types, qualifiers, units or other fields;
                # the unchanged strict model and source checks still own them.
                local_reason = _RAW_NULL_REASON
            elif (isinstance(value, str) and _DECIMAL_STRING.fullmatch(value)
                  and Decimal(value) < 0 and _ACCOUNTING_NUMBER.fullmatch(raw)
                  and metric.get("qualifier", "exact") == "exact"
                  and (reason is None or isinstance(reason, str) and bool(reason))):
                amount = Decimal(raw[1:-1].replace(",", ""))
                if -amount == Decimal(value):
                    local_reason = _ACCOUNTING_REASON
            if local_reason:
                metric["value"] = None
                metric["uncertainty_reason"] = "；".join(filter(None, (reason, local_reason)))
                notes.append(f"事实{copied.get('fact_id', '未知编号')}.metrics.{index}：{local_reason}")
                continue
        if not isinstance(raw, str) or not _DIRECTIONAL_PERCENT.fullmatch(raw):
            continue
        if (not isinstance(value, str) or not _DECIMAL_STRING.fullmatch(value)
            or metric.get("unit") != "%" or metric.get("source_unit") not in (None, "%")
            or metric.get("qualifier", "exact") != "exact"
            or (metric.get("uncertainty_reason") is not None
                and (not isinstance(metric["uncertainty_reason"], str) or not metric["uncertainty_reason"]))):
            continue
        metric["value"] = None
        metric["uncertainty_reason"] = "；".join(filter(None, (metric.get("uncertainty_reason"), _LOCAL_REASON)))
        notes.append(f"事实{copied.get('fact_id', '未知编号')}.metrics.{index}：{_LOCAL_REASON}")
    return copied, tuple(notes)
