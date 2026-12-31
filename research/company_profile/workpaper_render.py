"""Workpaper draft wire normalization, binding, metric standardization, and Markdown rendering."""

from __future__ import annotations

import re
from .models import ReportIdentity
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pydantic import ValidationError
from typing import Literal

from .workpaper_validation import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    ELEMENT_LABELS,
    FEATURE_ELEMENT,
    SUPPLY_CHAIN_LABELS,
    WORKPAPER_STAGE_PROMPT_VERSION,
    WorkpaperElement,
    WorkpaperElements,
    WorkpaperEvidence,
    WorkpaperFact,
    WorkpaperMetric,
    WorkpaperSupplyChain,
    _Model,
    _check_fact_source,
    _source_spelling_enabled,
    qualify_workpaper_display,
    workpaper_element_payloads,
    workpaper_elements,
    workpaper_validation_context,
)
from .workpaper_schema import (
    CompanyProfileWorkpaper,
    WorkpaperGenerationMetadata,
    WorkpaperReadingScope,
    _independent_fact_schema,
    extraction_calls,
)


class WorkpaperDraftResponse(_Model):
    """LLM response before local evidence binding and report identity binding."""

    schema_version: Literal["company_profile_workpaper_draft.v1"] = (
        "company_profile_workpaper_draft.v1"
    )
    elements: WorkpaperElements
    limitations: tuple[str, ...] = ()
    supply_chain: WorkpaperSupplyChain | None = None
    company_features: WorkpaperElement | None = None

def workpaper_draft_wire_schema(*, business_role_policy=None) -> dict:
    """Keep required business fields typed, without losing optional/raw extras."""
    schema = WorkpaperDraftResponse.model_json_schema()
    schema["$defs"]["WorkpaperElements"]["additionalProperties"] = True
    # Preserve the intended shape as a model hint; malformed optional content
    # must reach the adapter receipt before it is locally withheld.
    schema["properties"]["supply_chain"]["anyOf"].append({})
    schema["properties"][FEATURE_ELEMENT]["anyOf"].append({})
    if business_role_policy == BUSINESS_ROLE_INDEPENDENT_CORE_POLICY:
        _independent_fact_schema(schema)
        element = schema["$defs"]["WorkpaperElement"]
        schema["$defs"]["WorkpaperIndependentElement"] = {
            **element,
            "properties": {**element["properties"], "narrative_facts": {
                "type": "array", "items": {"$ref": "#/$defs/WorkpaperNarrativeFact"}}},
            "required": [*element.get("required", ()), "narrative_facts"],
        }
        for name in ELEMENT_LABELS:
            schema["$defs"]["WorkpaperElements"]["properties"][name] = {"$ref": "#/$defs/WorkpaperIndependentElement"}
    return schema

def _flatten_independent_narratives(data):
    """Flatten only authored objects; isolate bad objects without rewriting them."""
    payload = dict(data)
    elements = payload.get("elements")
    if not isinstance(elements, Mapping):
        return payload
    # Check raw identities BEFORE withholding anything, including optional content.
    groups = list(elements.values())
    if isinstance(payload.get("supply_chain"), Mapping):
        groups.extend(payload["supply_chain"].values())
    groups.append(payload.get(FEATURE_ELEMENT))
    seen = set()
    for group in groups:
        if not isinstance(group, Mapping):
            continue
        for key in ("facts", "narrative_facts"):
            values = group.get(key)
            if not isinstance(values, (list, tuple)):
                continue
            for fact in values:
                fid = fact.get("fact_id") if isinstance(fact, Mapping) else None
                if isinstance(fid, str):
                    if fid in seen:
                        raise ValueError(f"duplicate fact ID across independent groups: {fid}")
                    seen.add(fid)
    cleaned = dict(elements)
    for name in ELEMENT_LABELS:
        element = cleaned.get(name)
        if not isinstance(element, Mapping) or not isinstance(element.get("facts", ()), (list, tuple)):
            continue
        narratives = element.get("narrative_facts")
        notes, kept = [], []
        if not isinstance(narratives, (list, tuple)) or not narratives:
            notes.append("独立业务叙述缺项：narrative_facts未提供、为空或格式错误；不代表核心完整。")
        for key, values in (("facts", element.get("facts", ())), ("narrative_facts", narratives if isinstance(narratives, (list, tuple)) else ())):
            for fact in values:
                if key == "facts":
                    # Existing explicit metric formatting must run BEFORE ordinary
                    # typed validation (e.g. safely recover a grouped Decimal).
                    kept.append(fact)
                    continue
                try:
                    if key == "narrative_facts" and (
                        not isinstance(fact, Mapping)
                        or ("metrics" in fact and fact["metrics"] not in ([], ()))
                    ):
                        raise ValueError("narrative_facts requires omitted or empty metrics=[]; original metrics not cleared")
                    WorkpaperFact.model_validate(fact)
                except (ValueError, TypeError) as exc:
                    fid = fact.get("fact_id", "未知编号") if isinstance(fact, Mapping) else "未知编号"
                    reason = str(exc) if not isinstance(exc, ValidationError) else str(exc.errors(include_input=False, include_url=False))
                    notes.append(f"独立wire格式隔离：{key}事实{fid}未采用；{reason}；原内容保留在模型回执。")
                else:
                    kept.append(fact)
        cleaned[name] = {k: v for k, v in element.items() if k != "narrative_facts"}
        cleaned[name].update(facts=kept, limitations=[*(element.get("limitations") or ()), *notes])
        if not kept and element.get("status") == "observed":
            cleaned[name]["status"] = "unclear"
    payload["elements"] = cleaned
    return payload

def normalize_workpaper_draft(data, *, metric_format_policy=None, business_role_policy=None, prompt_version=None):
    """Withhold observed local failures, never guess missing facts or metric meaning."""
    from .workpaper_metric_format import METRIC_FORMAT_POLICIES, normalize_directional_metric_format

    if metric_format_policy not in (None, *METRIC_FORMAT_POLICIES):
        raise ValueError(f"unknown workpaper metric format policy: {metric_format_policy!r}")
    if not isinstance(data, Mapping):
        return data
    if business_role_policy == BUSINESS_ROLE_INDEPENDENT_CORE_POLICY:
        data = _flatten_independent_narratives(data)
    payload = dict(data)
    if metric_format_policy is not None:
        groups = []
        for container_name in ("elements", "supply_chain"):
            container = payload.get(container_name)
            if isinstance(container, Mapping):
                payload[container_name] = dict(container)
                groups.extend((payload[container_name], name) for name in container)
        if payload.get(FEATURE_ELEMENT) is not None:
            groups.append((payload, FEATURE_ELEMENT))
        for container, name in groups:
            element = container[name]
            if not isinstance(element, Mapping) or not isinstance(element.get("facts"), (tuple, list)):
                continue
            facts, notes = [], []
            for raw_fact in element["facts"]:
                fact, local_notes = normalize_directional_metric_format(raw_fact, policy=metric_format_policy)
                facts.append(fact)
                notes.extend(local_notes)
            container[name] = {**element, "facts": facts,
                               "limitations": [*(element.get("limitations") or ()), *notes]}
    limitations = list(payload.get("limitations") or ())
    elements = payload.get("elements")
    if isinstance(elements, Mapping):
        unknown = set(elements) - ELEMENT_LABELS.keys()
        if unknown:
            payload["elements"] = {k: v for k, v in elements.items() if k in ELEMENT_LABELS}
            limitations.append("未归类要素字段未作结论采用，原内容保留在模型回执：" + "、".join(sorted(unknown)))
        cleaned = dict(payload.get("elements", elements))
        for name, element in cleaned.items():
            if not isinstance(element, Mapping) or not isinstance(element.get("facts"), (list, tuple)):
                continue  # Other contract errors still fail the typed response.
            kept, rejected = [], []
            for fact in element["facts"]:
                try:
                    WorkpaperFact.model_validate(fact, context=workpaper_validation_context(prompt_version, metric_format_policy))
                except ValidationError as exc:
                    errors = exc.errors(include_input=False, include_url=False)
                    if business_role_policy != BUSINESS_ROLE_INDEPENDENT_CORE_POLICY and not all(error["loc"] and error["loc"][0] == "metrics" for error in errors):
                        kept.append(fact)
                        continue
                    reason = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in errors)
                    fid = fact.get("fact_id", "未知编号") if isinstance(fact, Mapping) else "未知编号"
                    rejected.append(f"指标格式隔离：事实{fid}未作为结论采用；{reason}；原内容保留在模型回执。")
                    continue
                kept.append(fact)
            if rejected:
                cleaned[name] = {**element, "facts": kept,
                    "status": "unclear" if not kept else element.get("status"),
                    "limitations": [*(element.get("limitations") or ()), *rejected]}
        payload["elements"] = cleaned
    if payload.get("supply_chain") is not None:
        try:
            WorkpaperSupplyChain.model_validate(payload["supply_chain"], context=workpaper_validation_context(prompt_version, metric_format_policy))
        except (ValidationError, ValueError, TypeError):
            payload["supply_chain"] = None
            limitations.append("可选供应链结构无法解析，未作为结论采用；原内容保留在模型回执。")
    feature = payload.get(FEATURE_ELEMENT)
    if feature is not None:
        try:
            if isinstance(feature, Mapping) and isinstance(feature.get("facts"), (list, tuple)):
                original_groups = list(elements.values()) if isinstance(elements, Mapping) else []
                if isinstance(data.get("supply_chain"), Mapping):
                    original_groups.extend(data["supply_chain"].values())
                reserved_ids = {f.get("fact_id") for group in original_groups if isinstance(group, Mapping)
                                and isinstance(group.get("facts"), (list, tuple)) for f in group["facts"]
                                if isinstance(f, Mapping) and isinstance(f.get("fact_id"), str)}
                kept, rejected = [], []
                for fact in feature["facts"]:
                    try:
                        WorkpaperFact.model_validate(fact, context=workpaper_validation_context(prompt_version, metric_format_policy))
                        if fact["fact_id"] in reserved_ids:
                            raise ValueError("duplicate baseline/feature identity")
                    except (ValidationError, ValueError, TypeError):
                        identity = fact.get("fact_id", "未知编号") if isinstance(fact, Mapping) else "未知编号"
                        rejected.append(f"特色事实{identity}格式错误，未采用；原内容保留在模型回执。")
                    else:
                        kept.append(fact)
                feature = {**feature, "facts": kept,
                           "limitations": [*(feature.get("limitations") or ()), *rejected]}
                if rejected and not kept:
                    feature["status"] = "unclear"
            payload[FEATURE_ELEMENT] = WorkpaperElement.model_validate(feature, context=workpaper_validation_context(prompt_version, metric_format_policy)).model_dump(mode="json")
        except (ValidationError, ValueError, TypeError):
            payload[FEATURE_ELEMENT] = None
            limitations.append("可选公司特色结构无法解析，未采用；基础画像保留，原内容保留在模型回执。")
    payload["limitations"] = limitations
    return payload

def bind_workpaper_draft(
    response: WorkpaperDraftResponse,
    *,
    report: ReportIdentity,
    reading_scope: WorkpaperReadingScope,
    evidence: Sequence[WorkpaperEvidence],
    origin: Literal["llm_generated", "controlled_fixture"] = "llm_generated",
    generation: WorkpaperGenerationMetadata | None = None,
) -> CompanyProfileWorkpaper:
    """Bind a model's evidence IDs to the immutable local source packet."""
    allowed = {item.evidence_id for item in evidence}
    for name in ELEMENT_LABELS:
        for fact in getattr(response.elements, name).facts:
            if set(fact.evidence_ids) - allowed:
                raise ValueError(f"model cited evidence outside the supplied packet: {fact.fact_id}")
    # A bad metric must not erase the other business content already returned.
    # Withhold the entire affected fact rather than guessing its sign/unit or
    # retaining a possibly wrong number in the narrative without its metric.
    sources = {item.evidence_id: item for item in evidence}
    source_spelling = bool(generation and generation.prompt_version == WORKPAPER_STAGE_PROMPT_VERSION)
    cleaned_elements = {}
    binding_notes = [note for name in ELEMENT_LABELS
                     for note in getattr(response.elements, name).limitations
                     if note.startswith("指标格式隔离：") or "程序格式规范化（v5）：" in note]
    if response.supply_chain is not None:
        binding_notes.extend(
            note for name in SUPPLY_CHAIN_LABELS
            for note in getattr(response.supply_chain, name).limitations
            if "程序格式规范化（v5）：" in note
        )
    if response.company_features is not None:
        binding_notes.extend(
            note for note in response.company_features.limitations
            if "程序格式规范化（v5）：" in note
        )
    for name in ELEMENT_LABELS:
        element = getattr(response.elements, name)
        kept, rejected = [], []
        for fact in element.facts:
            try:
                display_notes = _check_fact_source(fact, sources, check_units=True, source_spelling=source_spelling)
            except ValueError as exc:
                rejected.append(f"事实{fact.fact_id}已隔离，未作为结论采用：{exc}")
                continue
            if display_notes:
                fact = qualify_workpaper_display(fact, display_notes)
                binding_notes.extend(display_notes)
            kept.append(fact)
        cleaned_elements[name] = element.model_copy(update={
            "facts": tuple(kept),
            "status": "unclear" if rejected and not kept else element.status,
            "limitations": (*element.limitations, *rejected),
        })
        binding_notes.extend(rejected)
    elements = response.elements.model_copy(update=cleaned_elements)
    supply_chain = response.supply_chain
    if supply_chain is not None:
        sources = {item.evidence_id: item for item in evidence}
        used_ids = {fact.fact_id for name in ELEMENT_LABELS for fact in getattr(response.elements, name).facts}
        cleaned = {}
        for name in SUPPLY_CHAIN_LABELS:
            element = getattr(supply_chain, name)
            kept, rejected = [], []
            for fact in element.facts:
                try:
                    if fact.fact_id in used_ids:
                        raise ValueError("duplicate fact identity")
                    display_notes = _check_fact_source(fact, sources, check_units=True, source_spelling=source_spelling)
                except ValueError as exc:
                    rejected.append(f"可选事实{fact.fact_id}未纳入：{exc}")
                    continue
                if display_notes:
                    fact = qualify_workpaper_display(fact, display_notes)
                    binding_notes.extend(display_notes)
                kept.append(fact)
                used_ids.add(fact.fact_id)
            cleaned[name] = element.model_copy(update={
                "facts": tuple(kept),
                "status": "unclear" if rejected and not kept else element.status,
                "limitations": (*element.limitations, *rejected),
            })
            binding_notes.extend(rejected)
        supply_chain = WorkpaperSupplyChain(**cleaned)
    company_features = response.company_features
    if company_features is not None:
        binding_notes.extend(note for note in company_features.limitations
                             if note.startswith("特色事实") and "格式错误" in note)
        used_ids = {f.fact_id for name in ELEMENT_LABELS for f in getattr(response.elements, name).facts}
        if response.supply_chain is not None:
            used_ids.update(f.fact_id for name in SUPPLY_CHAIN_LABELS for f in getattr(response.supply_chain, name).facts)
        kept, rejected = [], []
        for fact in company_features.facts:
            try:
                if fact.fact_id in used_ids:
                    raise ValueError("duplicate fact identity")
                display_notes = _check_fact_source(fact, sources, check_units=True, source_spelling=source_spelling)
            except ValueError as exc:
                rejected.append(f"特色事实{fact.fact_id}未纳入：{exc}")
                continue
            if display_notes:
                fact = qualify_workpaper_display(fact, display_notes)
                binding_notes.extend(display_notes)
            kept.append(fact)
            used_ids.add(fact.fact_id)
        company_features = company_features.model_copy(update={
            "facts": tuple(kept),
            "status": "unclear" if rejected and not kept else company_features.status,
            "limitations": (*company_features.limitations, *rejected),
        })
        binding_notes.extend(rejected)
    return standardize_workpaper_metrics(CompanyProfileWorkpaper(
        origin=origin,
        report=report,
        reading_scope=reading_scope,
        elements=elements,
        evidence=tuple(evidence),
        limitations=response.limitations,
        supply_chain=supply_chain,
        company_features=company_features,
        generation=generation,
        standardization_notes=tuple(binding_notes),
    ))

def standardize_workpaper_metrics(paper: CompanyProfileWorkpaper) -> CompanyProfileWorkpaper:
    """Normalize only explicit metric semantics; never rewrite legacy files on read."""
    payload = paper.model_dump(mode="json")
    notes = list(paper.standardization_notes)
    sources = {e.evidence_id: "".join("".join(s.quote.split()) for s in e.source_spans) for e in paper.evidence}
    for element in workpaper_element_payloads(payload).values():
        for fact in element["facts"]:
            context = "".join(sources[eid] for eid in fact["evidence_ids"])
            for metric in fact["metrics"]:
                label = f"{fact['fact_id']}/{metric['name']}"
                if metric["unit"] == "个百分点":
                    metric.update(source_unit=metric["source_unit"] or "个百分点", unit="百分点")
                    notes.append(f"{label}：个百分点与百分点为同义单位，保留原文/来源单位，未改数值。")
                if (metric.get("uncertainty_reason") or "").startswith("程序说明："):
                    notes.append(f"{label}：{metric['uncertainty_reason']}")
                if metric["unit"] in {"%", "％", "百分点", "基点", "bp", "bps"} and metric["currency"] is not None:
                    notes.append(f"{label}：无量纲比例清除币种{metric['currency']}，原数值不变。")
                    metric["currency"] = None
                is_margin_delta = "毛利率" in metric["name"] and any(
                    word in metric["name"] for word in ("比上年增减", "同比变动", "同比变化"))
                points_in_answer = re.search(r"(-?\d+(?:\.\d+)?)\s*个百分点", fact["text"])
                if (metric["value"] is not None and metric["unit"] == "%" and is_margin_delta and points_in_answer
                    and Decimal(points_in_answer.group(1)) == Decimal(metric["value"])
                    and all(word in context for word in ("毛利率", "比上年", "增减"))):
                    metric.update(source_unit="%", unit="百分点")
                    notes.append(f"{label}：来源表印示%，按已明确的毛利率差值规范为百分点；保留原值及来源单位。")
    payload["standardization_notes"] = list(dict.fromkeys(notes))
    return CompanyProfileWorkpaper.model_validate(payload)

def _metric_display(metric: WorkpaperMetric) -> str:
    """Display an already validated raw value without repeating its exact unit."""
    raw_value = metric.raw_value.strip()
    unit = (metric.unit or "").strip()
    if metric.value is None:
        source_unit = metric.source_unit or unit
        original = raw_value if not source_unit or raw_value.endswith(source_unit) else f"{raw_value} {source_unit}"
        return f"{original}（不确定：{metric.uncertainty_reason}；未标准化）"
    qualification = {"exact": "", "approximate": "（约数，非精确值）", "greater_than": "（下限，非精确值）"}[metric.qualifier]
    reason = metric.uncertainty_reason or ("指标主体范围未明确" if metric.subject_scope == "unclear" else None)
    if reason:
        qualification += f"（不确定：{reason}）"
    if metric.source_unit and metric.source_unit != unit:
        prefix = raw_value[:2 if raw_value.startswith("突破") else 1] if metric.qualifier != "exact" else ""
        return f"{prefix}{metric.value} {unit}（原文{metric.raw_value}）{qualification}"
    return (raw_value if raw_value.endswith(unit) else f"{raw_value} {unit}") + qualification

def render_workpaper(workpaper: CompanyProfileWorkpaper, *, delivery: Mapping | None = None) -> str:
    """Render only the structured workpaper; never synthesize a second answer."""
    report = workpaper.report
    validation_context = {"source_spelling_v24": _source_spelling_enabled(workpaper)}
    origin = {
        "human_reference": "人工原文参考底稿（非模型成绩）",
        "llm_generated": "真实模型底稿（待核，不代表正式公司可用）",
        "controlled_fixture": "受控工程输入（非真实模型结果）",
    }[workpaper.origin]
    if workpaper.generation is not None and workpaper.generation.local_format_normalization is not None:
        origin = (
            "真实模型原内容，经本地格式标准化的待核候选（原抽取失败，未二次审核）"
            if workpaper.quality_review is None else
            "真实模型原内容，经本地格式标准化并接续源复核的候选（原抽取失败，仍非正式可信发布）"
        )
    out = [
        f"# {report.instrument_id}｜{report.report_period} 公司画像底稿",
        "",
        origin,
        "",
        f"来源版本：`{report.document_version}`。发布时点：{report.published_at}。",
        "",
    ]
    delivery_by_id = {entry["fact_id"]: entry for entry in delivery["facts"]} if delivery is not None else None
    if delivery is not None:
        out.extend(["研究分级不等于正式可信发布；以下普通正文不含隔离、仅源参考或重复对象。原底稿及后文复核记录保留审计。", ""])
        out.append("；".join(f"{delivery['labels'][state]} {count}" for state, count in delivery["counts"].items()))
        out.append(f"待核合计（含限用中的待核）：{delivery['pending_review_count']}。")
        out.append("")
        if workpaper.use_review is not None:
            out.extend([f"独立使用审核：{workpaper.use_review.reviewer}；依据：{workpaper.use_review.reference}；hash `{workpaper.use_review.reference_sha256}`。", ""])
    labels = dict(ELEMENT_LABELS)
    if workpaper.company_features is not None:
        labels[FEATURE_ELEMENT] = "公司特色与自主发现（可选）"
    elements = workpaper_elements(workpaper)
    for name, label in labels.items():
        element = elements[name]
        out.extend([f"## {label}", ""])
        for fact in element.facts:
            entry = delivery_by_id[fact.fact_id] if delivery_by_id is not None else None
            if entry is not None and entry["fact"] is None:
                continue
            if entry is not None:
                fact = WorkpaperFact.model_validate(entry["fact"], context=validation_context)
            refs = "、".join(f"[{value}](#{value.lower()})" for value in fact.evidence_ids)
            uncertain = f"【不确定：{fact.uncertainty_reason or '主体范围未明确'}】" if fact.uncertainty_reason or fact.subject_scope == "unclear" else ""
            label = f"【{entry['label']}】" if entry is not None else ""
            out.append(f"- {label}{uncertain}{fact.text}（{refs}）")
            if entry is not None and entry["state"] in {"pending", "limited"}:
                out.append("  - 使用限制：" + "；".join(entry["reasons"]))
            metrics = (WorkpaperMetric.model_validate(item, context=validation_context) for item in entry["fact"]["metrics"]) if entry else fact.metrics
            for metric in metrics:
                out.append(f"  - {metric.name}：{_metric_display(metric)}；{metric.period}，{metric.subject_scope}。")
        for limitation in element.limitations:
            out.append(f"- 限制：{limitation}")
        out.append("")
    if workpaper.supply_chain is not None:
        out.extend(["## 供应链信息（可选加分项）", "", "未获取到的信息不影响基础画像交付；以下内容仍待核。", ""])
        for name, label in SUPPLY_CHAIN_LABELS.items():
            element = getattr(workpaper.supply_chain, name)
            out.extend([f"### {label}", ""])
            for fact in element.facts:
                entry = delivery_by_id[fact.fact_id] if delivery_by_id is not None else None
                if entry is not None and entry["fact"] is None:
                    continue
                if entry is not None:
                    fact = WorkpaperFact.model_validate(entry["fact"], context=validation_context)
                refs = "、".join(f"[{value}](#{value.lower()})" for value in fact.evidence_ids)
                uncertain = f"【不确定：{fact.uncertainty_reason or '主体范围未明确'}】" if fact.uncertainty_reason or fact.subject_scope == "unclear" else ""
                label = f"【{entry['label']}】" if entry is not None else ""
                out.append(f"- {label}{uncertain}{fact.text}（{refs}）")
                if entry is not None and entry["state"] in {"pending", "limited"}:
                    out.append("  - 使用限制：" + "；".join(entry["reasons"]))
                metrics = (WorkpaperMetric.model_validate(item, context=validation_context) for item in entry["fact"]["metrics"]) if entry else fact.metrics
                for metric in metrics:
                    out.append(f"  - {metric.name}：{_metric_display(metric)}；{metric.period}，{metric.subject_scope}。")
            out.extend(f"- 限制：{limit}" for limit in element.limitations)
            out.append("")
    if delivery is not None and delivery.get("suggested_acquisitions"):
        out.extend(["## 建议获取（不阻塞画像交付）", ""])
        for suggestion in delivery["suggested_acquisitions"]:
            element_label = ELEMENT_LABELS.get(suggestion["element"], suggestion["element"])
            out.append(f"- {element_label}：{suggestion['reason']}")
        out.append("")
    out.extend(["## 阅读范围与取舍", "", workpaper.reading_scope.selection_rationale, ""])
    for section in workpaper.reading_scope.sections:
        out.append(f"- {' / '.join(section.section_path)}，物理页{section.start_page}—{section.end_page}：{section.rationale}")
    out.extend(["", "停止理由：" + workpaper.reading_scope.stop_reason, ""])
    for scope in workpaper.reading_scope.unread_or_deferred:
        out.append("- 未读/后置：" + scope)
    for limitation in workpaper.limitations:
        out.append("- 限制：" + limitation)
    if delivery is not None:
        restricted = [e for e in delivery["facts"] if e["fact"] is None]
        if restricted:
            out.extend(["", "## 限用与隔离（不作普通结论）", ""])
            for entry in restricted:
                out.append(f"- {entry['fact_id']} / {entry['label']}：{'；'.join(entry['reasons'])}")
    if workpaper.generation is not None:
        out.extend(["", "## 模型处理记录", ""])
        if workpaper.generation.local_complete_consumption is not None:
            consumption = workpaper.generation.local_complete_consumption
            out.append(f"完整保存响应本地消费：未新增供应商调用或费用，原抽取合同仍为{consumption.original_contract_status}；本地待核候选与后续源审分列。")
            out.append(f"- 本地消费策略：`{consumption.policy}`；原始正文hash：`{consumption.original_content_sha256}`；消费对象hash：`{consumption.normalized_object_sha256}`。")
        if workpaper.generation.local_format_normalization is not None:
            normalization = workpaper.generation.local_format_normalization
            out.append(
                "本地格式标准化候选：未新增模型调用，原抽取合同仍为rejected，尚未进行二次审核。"
                if workpaper.quality_review is None else
                "本地格式标准化步骤未调用模型，原抽取合同仍为rejected；后续源复核调用及结果单列如下。"
            )
            out.append(f"- 标准化策略：`{normalization.policy}`；操作：{'、'.join(normalization.operations)}。")
            out.append(f"- 原始正文hash：`{normalization.original_content_sha256}`；标准化对象hash：`{normalization.normalized_object_sha256}`。")
        phase_calls = extraction_calls(workpaper.generation)
        labeled_calls = [("选章", workpaper.generation.selection)]
        if len(phase_calls) == 1:
            labeled_calls.append(("正文抽取", phase_calls[0]))
        else:
            labeled_calls.extend((f"正文抽取-阶段{idx}", call) for idx, call in enumerate(phase_calls, 1))
        for label, call in labeled_calls:
            model = call.model or "模型未知"
            source = call.source_label or "来源未知"
            profile = call.selected_profile or call.logical_profile or "profile未知"
            if call.scope_kind == "report_heading_index":
                scope = f"报告标题索引（{call.heading_count if call.heading_count is not None else '未知'}个候选章节）"
            else:
                pages = ",".join(str(page) for page in call.physical_pages) or "未知"
                scope = f"章节 {', '.join(call.section_ids) or '未知'}；物理页 {pages}"
            usage = call.usage
            usage_text = (
                f"输入/输出/合计 {usage.input_tokens}/{usage.output_tokens}/{usage.total_tokens}"
                if usage.total_tokens is not None else "usage未知"
            )
            effort = f"；requested_reasoning={call.reasoning_effort}" if call.reasoning_effort else ""
            if call.reported_model is not None:
                effort += f"；reported_model={call.reported_model}"
            out.append(f"- {label}：{model}（{source}，{profile}），{scope}；{usage_text}；finish={call.finish_reason or '未知'}{effort}。")
        out.append(f"- 提示版本：`{workpaper.generation.prompt_version}`；预处理：`{workpaper.generation.preprocessing_version}`。")
    if workpaper.quality_review is not None:
        review = workpaper.quality_review
        out.extend(["", "## 原文复核（开发结果仍待正式核验）", "", f"复核状态：`{review.status}`。"])
        out.append(f"- 已检查原事实：{len(review.checked_fact_ids)}条；范围限于本次所选原文，不是全报告完整性保证。")
        out.append(f"- 原始底稿哈希：`{review.original_draft_hash}`。")
        for call in review.calls:
            out.append(
                f"- {call.purpose}：{call.model or '未知'}（{call.source_label or '未知'}）；"
                f"requested_reasoning={call.reasoning_effort or '未知'}；usage={call.usage.total_tokens}；"
                f"{'继承历史回执，非本次调用' if call.request_id in review.retained_request_ids else '本次调用'}。"
            )
            if call.request_id in review.locally_revalidated_request_ids:
                out.append("  - 历史合同状态仍为rejected；本次仅本地重校验候选有效，不是新的模型通过。")
        for finding in review.findings:
            refs = "、".join(f"[{value}](#{value.lower()})" for value in finding.evidence_ids)
            out.append(f"- {finding.severity} / {finding.issue_type} / {finding.resolution}：{finding.explanation}（{refs}）")
            if finding.original_fact is not None:
                out.append(f"  - 原事实（已保留审计）：{finding.original_fact.text}")
            if finding.related_fact_id is not None:
                out.append(f"  - 补充关联原事实：{finding.related_fact_id}；本意见不撤回或替换该原事实，其他纠错意见仍有效。")
            if finding.revised_fact is not None:
                out.append(f"  - 修订候选（尚非可信发布）：{finding.revised_fact.text}")
        if review.error:
            out.append(f"- 复核未完成：{review.error}")
    if workpaper.standardization_notes:
        out.extend(["", "## 程序处理说明", ""])
        out.extend(f"- {note}" for note in workpaper.standardization_notes)
    out.extend(["", "## 来源", ""])
    for item in workpaper.evidence:
        out.extend([f"### {item.evidence_id}", "", " / ".join(item.section_path)])
        for span in item.source_spans:
            quote = " ".join(span.quote.split())
            out.extend(["", f"物理页{span.page}，字符{span.start}—{span.end}：", "", f"> {quote}"])
        if item.table_context:
            out.extend(["", "表格口径：" + item.table_context])
        out.append("")
    return "\n".join(out).rstrip() + "\n"
