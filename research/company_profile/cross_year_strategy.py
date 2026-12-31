"""Cross-year tiered update strategies (Mode I1 / F1 / F2) & upward-only escalation.

Provides:
- ``plan_i1_navigation_reuse``: ≥85% heading-match navigation reuse with
  new-subsection expansion auto-append & restructuring/M&A pre-escalation;
- ``build_i1_prior_context``: strictly number-free prior entity checklist +
  active open gaps + prior expected-plan re-evaluation hints;
- ``build_cross_year_processing_context``: enforces zero prior context for F2;
- ``Mode F1`` / ``Mode F2`` selection & extraction prompt overlays;
- ``partition_facts_diff_weighted``: 100%-covered diff-weighted v19 sharding;
- ``evaluate_mid_run_escalation``: upward-only ``I1 -> F1 -> F2`` guard.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from .workpaper_schema import CompanyProfileWorkpaper
from .workpaper_validation import WorkpaperFact, workpaper_elements

CrossYearMode = Literal["I1", "F1", "F2"]

NAVIGATION_REUSE_MIN_COVERAGE = 0.85
NAVIGATION_REUSE_SOURCE_LABEL = "local:i1_navigation_reuse"
NAVIGATION_REUSE_MODEL = "deterministic_navigation_reuse"

_RESTRUCTURING_HEADING_MARKERS = ("重大资产重组", "重大资产置换", "反向收购", "借壳", "重组上市")
_MA_DIVESTITURE_HEADING_MARKERS = (
    "非同一控制下企业合并",
    "处置子公司",
    "终止经营情况",
    "持有待售资产及终止经营",
    "重大资产和股权出售",
    "重大资产出售",
)
_FIXED_INCOME_ROW_MARKERS = (
    "终止经营净利润",
    "按持续经营分类",
    "按经营持续性分类",
    "持续经营净利润",
)
_ACCOUNTING_POLICY_PATH_MARKERS = ("重要会计政策", "会计政策及会计估计", "会计处理方法")
_ZERO_OR_BLANK_ROW_RE = re.compile(r"(?:\s|^)(?:[-—–]+|0(?:\.0+)?)(?:\s+(?:[-—–]+|0(?:\.0+)?))*\s*$")
_EXPANSION_SUBSECTION_MARKERS = (
    "人工智能", "AI", "新业务", "海外", "新产品", "分部", "子公司", "新能源", "机器人", "算力", "出海",
)
_RISK_QUALIFIER_MARKERS = ("不适用", "约", "近", "超", "母公司", "集团", "预计", "拟")
_NEGATION_RE = re.compile(r"[☑√✓■●]\s*不适用|(?:报告期内无|未发生|不适用)")
_AFFIRM_BOX_RE = re.compile(r"[☑√✓■●]\s*适用")
_WS_RE = re.compile(r"\s+")
_NUM_STRIP_RE = re.compile(
    r"(?:\d+(?:[.,]\d+)?\s*(?:%|％|亿元|万元|千元|元|美元|港元|欧元|吨|万台|台|件|套|家|项|年|月|日|个|倍|BP|bp)?)"
)
_CURRENCY_UNIT_RE = re.compile(r"(?:亿元|万元|千元|人民币|美元|港元|欧元|%|％)")
_ENTITY_SPLIT_RE = re.compile(r"[、，,；;。：:（）()\[\]「」『』“”\"'/|]+")
_PROSE_STOPWORDS = frozenset(
    {
        "公司", "本公司", "报告期内", "主要", "业务", "包括", "实现", "占", "占比", "同比",
        "增长", "下降", "收入", "营业收入", "毛利率", "通过", "提供", "用于", "以及", "及其他",
        "等", "为", "和", "与", "及", "在", "于", "按", "对", "向", "从", "由", "并", "已", "将",
        "仍", "较", "上年", "本期", "上期", "合计", "其中", "分别", "产品", "服务",
    }
)

F1_SELECTION_OVERLAY = (
    "Mode F1 (Tier 2 structural change): prioritize sections disclosing major business changes, "
    "M&A/divestitures, consolidation-scope changes, segment/product notes, and discontinued operations."
)
F1_EXTRACTION_OVERLAY = (
    "Mode F1 (Tier 2 structural change, S2a–S2f): record explicit consolidation start dates for "
    "partial-period M&A acquisitions (partial_period_consolidation), flag same-control restatements "
    "(same_control_restated), flag revenue recognition changes such as gross-to-net method shifts "
    "(accounting_reclassification), and mark loss-of-control dates for divested subsidiaries."
)
F2_SELECTION_OVERLAY = (
    "Mode F2 (Tier 3 regime reset / clean-slate build): ignore any prior shell business structure. "
    "Select complete current-report sections covering post-restructuring principal business, "
    "statutory consolidated revenue mix, and ongoing post-restructuring business mix."
)
F2_EXTRACTION_OVERLAY = (
    "Mode F2 (Tier 3 regime reset, clean-slate): build strictly from the current report with ZERO "
    "prior-shell assumptions. If this is a restructuring transition year, explicitly separate "
    "statutory consolidated revenue mix from post-restructuring ongoing business mix (dual basis) "
    "and note the effective closing date."
)
I1_EXTRACTION_OVERLAY = (
    "Mode I1 (routine cross-year refresh): extract 100% fresh facts and numbers ONLY from the "
    "current report's source_text. prior_entity_checklist is a number-free entity cue list to avoid "
    "missing existing lines—NEVER copy prior descriptions, and verify every entity fresh in the new "
    "report. Re-evaluate prior_open_gaps and prior_pending_plans honestly against current disclosures."
)


@dataclass(frozen=True)
class I1NavigationPlan:
    reuse_accepted: bool
    title_coverage: float
    selected_section_ids: tuple[str, ...] = ()
    appended_new_subsection_ids: tuple[str, ...] = ()
    escalation_mode: CrossYearMode | None = None
    escalation_reason: str | None = None
    fallback_reason: str | None = None
    total_selected_characters: int = 0
    matched_titles: tuple[str, ...] = ()
    missing_titles: tuple[str, ...] = ()


@dataclass(frozen=True)
class I1PriorContext:
    prior_entity_checklist: tuple[str, ...] = ()
    prior_open_gaps: tuple[str, ...] = ()
    prior_pending_plans: tuple[str, ...] = ()
    sanitized_verified_no_digits: bool = True

    def as_payload(self) -> dict[str, Any]:
        return {
            "prior_entity_checklist": list(self.prior_entity_checklist),
            "prior_open_gaps": list(self.prior_open_gaps),
            "prior_pending_plans": list(self.prior_pending_plans),
        }


@dataclass(frozen=True)
class CrossYearProcessingContext:
    mode: CrossYearMode
    prior_context_omitted: bool
    i1_prior_context: I1PriorContext | None = None
    selection_overlay: str = ""
    extraction_overlay: str = ""
    regime_id: str | None = None
    is_transition_year: bool = False
    transition_year_warning: str | None = None


@dataclass(frozen=True)
class MidRunEscalationResult:
    initial_mode: CrossYearMode
    target_mode: CrossYearMode
    escalated: bool
    reasons: tuple[str, ...] = field(default_factory=tuple)


def _norm_title(text: str) -> str:
    return _WS_RE.sub("", str(text or "")).strip().lower()


def _path_key(path: Sequence[str]) -> str:
    return "/".join(_norm_title(p) for p in path if str(p).strip())


def _is_negated_heading(title: str) -> bool:
    if _AFFIRM_BOX_RE.search(title) and not _NEGATION_RE.search(title):
        return False
    return bool(_NEGATION_RE.search(title))


def _section_path(sec: Any) -> tuple[str, ...]:
    if isinstance(sec, Mapping):
        raw = sec.get("section_path") or ()
    else:
        raw = getattr(sec, "section_path", ()) or ()
    return tuple(str(x) for x in raw)


def _section_id(sec: Any) -> str:
    return str(sec.get("section_id") if isinstance(sec, Mapping) else getattr(sec, "section_id"))


def _section_chars(sec: Any) -> int:
    if isinstance(sec, Mapping):
        return int(sec.get("characters") or 0)
    return int(getattr(sec, "characters", 0) or 0)


def _sections_overlap(sec_a: Any, sec_b: Any) -> bool:
    path_a = tuple(_norm_title(x) for x in _section_path(sec_a))
    path_b = tuple(_norm_title(x) for x in _section_path(sec_b))
    if not path_a or not path_b:
        return False
    shorter = min(len(path_a), len(path_b))
    return path_a[:shorter] == path_b[:shorter]


def plan_i1_navigation_reuse(
    prior_sections: Sequence[Any],
    new_index: Sequence[Any],
    *,
    prior_index_titles: Sequence[str] | None = None,
    max_section_characters: int = 80_000,
    max_selected_total_characters: int = 120_000,
    min_coverage: float = NAVIGATION_REUSE_MIN_COVERAGE,
) -> I1NavigationPlan:
    """Evaluate deterministic navigation reuse for ``Mode I1`` (0 LLM)."""
    if not prior_sections or not new_index:
        return I1NavigationPlan(
            reuse_accepted=False,
            title_coverage=0.0,
            fallback_reason="empty_prior_or_new_sections",
        )

    new_by_path: dict[str, Any] = {}
    new_by_leaf: dict[str, list[Any]] = {}
    for sec in new_index:
        pk = _path_key(_section_path(sec))
        if pk and pk not in new_by_path:
            new_by_path[pk] = sec
        leaf = _norm_title(_section_path(sec)[-1]) if _section_path(sec) else ""
        if leaf:
            new_by_leaf.setdefault(leaf, []).append(sec)

    known_prior_keys = {_path_key(_section_path(s)) for s in prior_sections}
    known_prior_leaves = {_norm_title(t) for t in (prior_index_titles or ())} | {
        _norm_title(_section_path(s)[-1]) for s in prior_sections if _section_path(s)
    }

    # Pre-extraction escalation check on newly appearing headings.
    for sec in new_index:
        pk = _path_key(_section_path(sec))
        leaf = _norm_title(_section_path(sec)[-1]) if _section_path(sec) else ""
        if pk in known_prior_keys or (prior_index_titles is not None and leaf in known_prior_leaves):
            continue
        title_text = " / ".join(_section_path(sec))
        leaf_text = _section_path(sec)[-1] if _section_path(sec) else ""
        if _is_negated_heading(title_text):
            continue
        # Skip blank/zero table-row pseudo-headings and fixed income-statement line items.
        if (
            _ZERO_OR_BLANK_ROW_RE.search(leaf_text)
            or any(fm in leaf_text for fm in _FIXED_INCOME_ROW_MARKERS)
        ):
            continue
        # Match restructuring/M&A markers strictly on the newly appearing leaf heading
        # so an existing parent node never re-triggers escalation on unrelated children.
        if any(m in leaf_text for m in _RESTRUCTURING_HEADING_MARKERS):
            return I1NavigationPlan(
                reuse_accepted=False,
                title_coverage=0.0,
                escalation_mode="F2",
                escalation_reason=f"new_restructuring_heading:{title_text[:80]}",
                fallback_reason="pre_extraction_escalated_to_f2",
            )
        in_accounting_policy = any(pm in title_text for pm in _ACCOUNTING_POLICY_PATH_MARKERS)
        if not in_accounting_policy and any(m in leaf_text for m in _MA_DIVESTITURE_HEADING_MARKERS):
            return I1NavigationPlan(
                reuse_accepted=False,
                title_coverage=0.0,
                escalation_mode="F1",
                escalation_reason=f"new_ma_or_divestiture_heading:{title_text[:80]}",
                fallback_reason="pre_extraction_escalated_to_f1",
            )

    matched_secs: list[Any] = []
    matched_titles: list[str] = []
    missing_titles: list[str] = []
    seen_sids: set[str] = set()
    for psec in prior_sections:
        ppath = _section_path(psec)
        pk = _path_key(ppath)
        target = new_by_path.get(pk)
        if target is None and ppath:
            leaf = _norm_title(ppath[-1])
            cands = new_by_leaf.get(leaf) or []
            if len(cands) == 1:
                target = cands[0]
        if target is not None:
            tid = _section_id(target)
            if tid not in seen_sids and not any(_sections_overlap(target, ex) for ex in matched_secs):
                matched_secs.append(target)
                seen_sids.add(tid)
            matched_titles.append(" / ".join(ppath))
        else:
            missing_titles.append(" / ".join(ppath))

    coverage = len(matched_titles) / len(prior_sections)
    if coverage < min_coverage:
        return I1NavigationPlan(
            reuse_accepted=False,
            title_coverage=round(coverage, 4),
            fallback_reason=f"title_coverage_below_threshold:{coverage:.2f}",
            matched_titles=tuple(matched_titles),
            missing_titles=tuple(missing_titles),
        )

    # Check per-section and aggregate char budgets.
    total_chars = sum(_section_chars(s) for s in matched_secs)
    if any(_section_chars(s) > max_section_characters for s in matched_secs):
        return I1NavigationPlan(
            reuse_accepted=False,
            title_coverage=round(coverage, 4),
            fallback_reason="matched_section_exceeds_char_limit",
            total_selected_characters=total_chars,
            matched_titles=tuple(matched_titles),
            missing_titles=tuple(missing_titles),
        )
    if len(matched_secs) >= 2 and total_chars > max_selected_total_characters:
        return I1NavigationPlan(
            reuse_accepted=False,
            title_coverage=round(coverage, 4),
            fallback_reason="matched_sections_exceed_aggregate_budget",
            total_selected_characters=total_chars,
            matched_titles=tuple(matched_titles),
            missing_titles=tuple(missing_titles),
        )

    # Auto-append newly appearing business expansion subsections within budget (no overlap!).
    appended_ids: list[str] = []
    for sec in new_index:
        pk = _path_key(_section_path(sec))
        leaf = _norm_title(_section_path(sec)[-1]) if _section_path(sec) else ""
        if pk in known_prior_keys or (prior_index_titles is not None and leaf in known_prior_leaves):
            continue
        title_text = " / ".join(_section_path(sec))
        leaf_text = _section_path(sec)[-1] if _section_path(sec) else ""
        if _is_negated_heading(title_text):
            continue
        if not any(m in leaf_text for m in _EXPANSION_SUBSECTION_MARKERS):
            continue
        sid = _section_id(sec)
        chars = _section_chars(sec)
        if sid in seen_sids or chars > max_section_characters:
            continue
        if any(_sections_overlap(sec, ex) for ex in matched_secs):
            continue
        if total_chars + chars > max_selected_total_characters:
            continue
        matched_secs.append(sec)
        seen_sids.add(sid)
        appended_ids.append(sid)
        total_chars += chars

    return I1NavigationPlan(
        reuse_accepted=True,
        title_coverage=round(coverage, 4),
        selected_section_ids=tuple(_section_id(s) for s in matched_secs),
        appended_new_subsection_ids=tuple(appended_ids),
        total_selected_characters=total_chars,
        matched_titles=tuple(matched_titles),
        missing_titles=tuple(missing_titles),
    )


def build_deterministic_selection_receipt(
    *,
    request_id: str,
    selected_section_ids: Sequence[str],
    title_coverage: float,
    appended_new_subsection_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """Build an auditable deterministic ``select_profile_sections`` receipt for I1 reuse."""
    import json

    rationale = (
        f"I1 navigation reuse accepted (title_coverage={title_coverage:.2%}, "
        f"appended_new={len(appended_new_subsection_ids)})."
    )
    payload = {
        "selected_section_ids": list(selected_section_ids),
        "rationale": rationale,
        "deferred": [],
        "stop_reason": "deterministic_navigation_reuse",
    }
    raw_content = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    req_hash = hashlib.sha256(
        json.dumps({"request_id": request_id, "selected_section_ids": list(selected_section_ids)}).encode("utf-8")
    ).hexdigest()
    resp_hash = hashlib.sha256(raw_content.encode("utf-8")).hexdigest()
    return {
        "purpose": "select_profile_sections",
        "request_id": request_id,
        "request_hash": req_hash,
        "response_hash": resp_hash,
        "response_payload": payload,
        "raw_content": raw_content,
        "contract_status": "accepted",
        "finish_reason": "stop",
        "model": NAVIGATION_REUSE_MODEL,
        "source_label": NAVIGATION_REUSE_SOURCE_LABEL,
        "logical_profile": "navigation_reuse",
        "selected_profile": "i1_navigation_reuse",
        "route_fingerprint": req_hash[:16],
        "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
    }


def _strip_numbers_to_entity_tokens(text: str) -> list[str]:
    """Extract pure business/product entity labels stripped of ALL digits, amounts, and prose."""
    cleaned = _NUM_STRIP_RE.sub(" ", text or "")
    cleaned = _CURRENCY_UNIT_RE.sub(" ", cleaned)
    tokens: list[str] = []
    for part in _ENTITY_SPLIT_RE.split(cleaned):
        tok = part.strip(" -—·•\t\r\n")
        if not tok or len(tok) < 2 or len(tok) > 24:
            continue
        if any(ch.isdigit() for ch in tok):
            continue
        if tok in _PROSE_STOPWORDS:
            continue
        if tok not in tokens:
            tokens.append(tok)
    return tokens


def build_i1_prior_context(
    prior_paper: CompanyProfileWorkpaper | None,
    *,
    prior_open_gaps: Sequence[str] = (),
    prior_pending_plans: Sequence[str] = (),
    max_entities: int = 40,
) -> I1PriorContext:
    """Build strictly number-free entity checklist + open-gap & expected-plan hints for ``Mode I1``."""
    entities: list[str] = []
    if prior_paper is not None:
        elems = workpaper_elements(prior_paper)
        for ename in ("business_structure", "products_services", "scale_and_mix", "revenue_model"):
            bucket = elems.get(ename)
            if bucket is None:
                continue
            for fact in bucket.facts:
                # Never copy prior prose, numbers, or review comments — extract short entity nouns only.
                for tok in _strip_numbers_to_entity_tokens(fact.text):
                    if tok not in entities:
                        entities.append(tok)
                    if len(entities) >= max_entities:
                        break
                if len(entities) >= max_entities:
                    break
            if len(entities) >= max_entities:
                break

    # Defensive hard assertion: zero digits may ever survive in prior_entity_checklist.
    sanitized = tuple(e for e in entities if not any(ch.isdigit() for ch in e))
    if any(any(ch.isdigit() for ch in e) for e in sanitized):
        raise ValueError("I1 prior_entity_checklist leaked numeric tokens")

    gaps = tuple(str(g).strip()[:160] for g in prior_open_gaps if str(g).strip())
    plans = tuple(str(p).strip()[:160] for p in prior_pending_plans if str(p).strip())
    return I1PriorContext(
        prior_entity_checklist=sanitized,
        prior_open_gaps=gaps,
        prior_pending_plans=plans,
        sanitized_verified_no_digits=True,
    )


def build_cross_year_processing_context(
    mode: CrossYearMode,
    *,
    prior_paper: CompanyProfileWorkpaper | None = None,
    prior_open_gaps: Sequence[str] = (),
    prior_pending_plans: Sequence[str] = (),
    regime_id: str | None = None,
    is_transition_year: bool = False,
    transition_year_warning: str | None = None,
) -> CrossYearProcessingContext:
    """Build typed mode-specific prompt & context payload enforcing strict F2 isolation."""
    if mode == "F2":
        extra = f"\n{transition_year_warning}" if transition_year_warning else ""
        return CrossYearProcessingContext(
            mode="F2",
            prior_context_omitted=True,
            i1_prior_context=None,
            selection_overlay=F2_SELECTION_OVERLAY,
            extraction_overlay=F2_EXTRACTION_OVERLAY + extra,
            regime_id=regime_id,
            is_transition_year=is_transition_year,
            transition_year_warning=transition_year_warning,
        )
    if mode == "F1":
        return CrossYearProcessingContext(
            mode="F1",
            prior_context_omitted=True,
            i1_prior_context=None,
            selection_overlay=F1_SELECTION_OVERLAY,
            extraction_overlay=F1_EXTRACTION_OVERLAY,
            regime_id=regime_id,
            is_transition_year=False,
        )
    i1_ctx = build_i1_prior_context(
        prior_paper,
        prior_open_gaps=prior_open_gaps,
        prior_pending_plans=prior_pending_plans,
    )
    return CrossYearProcessingContext(
        mode="I1",
        prior_context_omitted=False,
        i1_prior_context=i1_ctx,
        selection_overlay="",
        extraction_overlay=I1_EXTRACTION_OVERLAY,
        regime_id=regime_id,
        is_transition_year=False,
    )


def partition_facts_diff_weighted(
    current_paper: CompanyProfileWorkpaper,
    prior_paper: CompanyProfileWorkpaper | Mapping[str, Any] | None = None,
    *,
    prior_fact_texts: Sequence[str] | None = None,
    default_shard_size: int = 8,
) -> list[list[tuple[str, WorkpaperFact]]]:
    """Partition 100% of facts into tight (risky/numeric/changed) and wide (stable qualitative) shards."""
    if default_shard_size < 1:
        raise ValueError("default_shard_size must be positive")
    prior_texts: set[str] = set()
    has_prior = prior_paper is not None or prior_fact_texts is not None
    if prior_fact_texts is not None:
        for txt in prior_fact_texts:
            prior_texts.add(_WS_RE.sub("", str(txt or "")))
    if prior_paper is not None:
        paper_obj = (
            CompanyProfileWorkpaper.model_validate(prior_paper)
            if isinstance(prior_paper, Mapping)
            else prior_paper
        )
        for _ename, elem in workpaper_elements(paper_obj).items():
            for fact in elem.facts:
                prior_texts.add(_WS_RE.sub("", fact.text))

    tight: list[tuple[str, WorkpaperFact]] = []
    wide: list[tuple[str, WorkpaperFact]] = []
    for ename, elem in workpaper_elements(current_paper).items():
        for fact in elem.facts:
            is_numeric = bool(fact.metrics)
            is_changed = has_prior and (_WS_RE.sub("", fact.text) not in prior_texts)
            is_volatile_elem = ename in {"material_changes", "operating_drivers"}
            has_risk_qual = any(m in fact.text for m in _RISK_QUALIFIER_MARKERS)
            if is_numeric or is_changed or is_volatile_elem or has_risk_qual:
                tight.append((ename, fact))
            else:
                wide.append((ename, fact))

    wide_size = 2 * default_shard_size
    shards: list[list[tuple[str, WorkpaperFact]]] = []
    for i in range(0, len(tight), default_shard_size):
        shards.append(tight[i : i + default_shard_size])
    for i in range(0, len(wide), wide_size):
        shards.append(wide[i : i + wide_size])
    return shards


def evaluate_mid_run_escalation(
    current_mode: CrossYearMode,
    *,
    new_core_segment: bool = False,
    core_product_churn_ratio: float = 0.0,
    primary_category_replaced: bool = False,
    disappearance_linked_to_restructuring: bool = False,
    regime_reset_detected: bool = False,
) -> MidRunEscalationResult:
    """Enforce upward-only escalation ``I1 -> F1 -> F2``; never downgrade ``F1`` or ``F2``."""
    reasons: list[str] = []
    if regime_reset_detected or disappearance_linked_to_restructuring:
        if regime_reset_detected:
            reasons.append("regime_reset_detected")
        if disappearance_linked_to_restructuring:
            reasons.append("disappearance_linked_to_restructuring")
        if current_mode != "F2":
            return MidRunEscalationResult(
                initial_mode=current_mode,
                target_mode="F2",
                escalated=True,
                reasons=tuple(reasons),
            )
        return MidRunEscalationResult(initial_mode=current_mode, target_mode="F2", escalated=False)

    if current_mode == "F2":
        return MidRunEscalationResult(initial_mode="F2", target_mode="F2", escalated=False)

    if new_core_segment:
        reasons.append("new_core_segment")
    if core_product_churn_ratio > 0.30:
        reasons.append(f"core_product_churn_ratio:{core_product_churn_ratio:.2f}")
    if primary_category_replaced:
        reasons.append("primary_category_replaced")

    if reasons and current_mode == "I1":
        return MidRunEscalationResult(
            initial_mode="I1",
            target_mode="F1",
            escalated=True,
            reasons=tuple(reasons),
        )
    # Never downgrade F1 -> I1 even when no structural triggers fire.
    return MidRunEscalationResult(initial_mode=current_mode, target_mode=current_mode, escalated=False)
