"""Independent decoupled cross-year semantic reconciler & disappearance sweep guard.

Compares projected effective prior-year facts (consolidated base + same-report
enrichments, excluding ``withheld`` / ``duplicate`` / ``source_only``) against
current-year effective facts across the 7 lifecycle states, runs a 0-LLM full-PDF
keyword sweep on every disappeared core fact, persists decoupled
``company_profile_evolution.v1`` (``evolution_kind="cross_year"``) ledgers, and
executes idempotent zero-re-extraction ``reconcile_only`` batch backfills.
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from .contracts import SemanticProvider
from .evolution import (
    RECONCILIATION_POLICY_VERSION,
    EvolutionItem,
    ProfileEvolutionRecord,
    ProfileEvolutionSummary,
    compute_evolution_id,
    workpaper_canonical_sha256,
)
from .logical_view import fiscal_year_from_period, parse_shanghai_date
from .read_plans import _record_processing_identity
from .revision_diff import consolidate_prior_snapshot_for_revision
from .runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
from .workpaper_delivery import project_workpaper_delivery
from .workpaper_schema import CompanyProfileWorkpaper, workpaper_fact_hash
from .workpaper_validation import WorkpaperFact, workpaper_elements

logger = logging.getLogger("research.company_profile.cross_year_reconciler")

CROSS_YEAR_RECONCILIATION_POLICY_VERSION = "cross_year_semantic_reconcile.v1"

_EXCLUDED_DELIVERY_STATES = frozenset({"withheld", "duplicate", "source_only"})
_CORE_ELEMENTS = frozenset({"business_structure", "products_services", "revenue_model", "scale_and_mix"})

_MA_MARKERS = ("非同一控制下企业合并", "收购", "并购", "纳入合并范围", "取得控制权")
_ORGANIC_MARKERS = ("新研发", "自主研发", "量产", "投产", "新开拓", "新推出", "商业化落地")
_COVERAGE_FILL_MARKERS = ("上年同期", "上期", "一直从事", "长期以来", "持续经营")
_RECLASS_MARKERS = ("净额法", "总额法", "重分类", "会计政策变更", "准则变更")
_SAME_CONTROL_MARKERS = ("同一控制下企业合并", "同一控制重述", "追溯调整")
_PARTIAL_PERIOD_MARKERS = ("自购买日起", "纳入合并期间", "非完整年度", "过渡期")
_RETIREMENT_MARKERS = ("剥离", "出售", "终止经营", "停产", "退出", "关停", "注销", "清算", "不再经营")

_WS_RE = re.compile(r"\s+")
_TOKEN_RE = re.compile(r"[\u4e00-\u9fffA-Za-z]{2,12}")
_STOP_KEYWORDS = frozenset(
    {
        "公司", "本公司", "报告期内", "报告期", "主要", "业务", "产品", "服务", "收入", "营业收入",
        "销售", "生产", "提供", "实现", "同比", "增长", "下降", "占比", "毛利率", "万元", "亿元",
        "其中", "合计", "包括", "通过", "以及", "用于", "领域", "客户", "市场", "模式", "经营",
        "集团", "合并", "年度", "本期", "上期", "同期",
    }
)


_EDGE_CHARS = frozenset("年月日期份占为的等及和与")


def _extract_keywords(text: str) -> list[str]:
    """Extract distinctive Chinese/Latin entity keywords (stripping stopword/time/function affixes)."""
    kws: list[str] = []
    # Sort stopwords longest-first so prefixes like "报告期内"/"本公司"/"公司" strip cleanly.
    sorted_stops = sorted(_STOP_KEYWORDS, key=len, reverse=True)
    for raw_tok in _TOKEN_RE.findall(text or ""):
        tok = raw_tok
        changed = True
        while changed and len(tok) >= 2:
            changed = False
            for sw in sorted_stops:
                if tok.startswith(sw) and len(tok) - len(sw) >= 2:
                    tok = tok[len(sw) :]
                    changed = True
                    break
                if tok.endswith(sw) and len(tok) - len(sw) >= 2:
                    tok = tok[: -len(sw)]
                    changed = True
                    break
            if not changed and len(tok) >= 3 and tok[0] in _EDGE_CHARS and not tok.startswith("占有"):
                tok = tok[1:]
                changed = True
            if not changed and len(tok) >= 3 and tok[-1] in _EDGE_CHARS:
                tok = tok[:-1]
                changed = True
        if tok in _STOP_KEYWORDS or tok.isdigit() or len(tok) < 2:
            continue
        if tok not in kws:
            kws.append(tok)
        # For long continuous Chinese phrases, also emit distinctive 4-char sliding stems.
        if len(tok) > 6 and all("\u4e00" <= ch <= "\u9fff" for ch in tok):
            for idx in range(0, len(tok) - 3):
                stem = tok[idx : idx + 4]
                if stem not in _STOP_KEYWORDS and stem not in kws:
                    kws.append(stem)
    return kws[:12]


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _has_nonzero_prior_comparative(fact: WorkpaperFact) -> bool:
    for m in fact.metrics:
        basis = str(getattr(m, "comparison_basis", "") or "")
        period = str(getattr(m, "period", "") or "")
        raw_val = str(getattr(m, "raw_value", "") or getattr(m, "value", "") or "")
        if ("上年" in basis or "上期" in basis or "上年" in period) and any(
            ch in raw_val for ch in "123456789"
        ):
            return True
    if any(mk in fact.text for mk in _COVERAGE_FILL_MARKERS):
        if any(ch in fact.text for ch in "123456789"):
            return True
        if "一直从事" in fact.text or "长期以来" in fact.text:
            return True
    return False


def _detect_new_subtype(fact: WorkpaperFact) -> str:
    if _has_nonzero_prior_comparative(fact):
        return "prior_year_coverage_fill"
    if any(mk in fact.text for mk in _MA_MARKERS):
        return "ma_acquisition"
    if any(mk in fact.text for mk in _ORGANIC_MARKERS):
        return "organic_expansion"
    return "newly_observed_origin_unclear"


def _detect_non_comparable_reason(fact: WorkpaperFact) -> str | None:
    if any(mk in fact.text for mk in _RECLASS_MARKERS):
        return "accounting_reclassification"
    if any(mk in fact.text for mk in _SAME_CONTROL_MARKERS):
        return "same_control_restated"
    if any(mk in fact.text for mk in _PARTIAL_PERIOD_MARKERS):
        return "partial_period_consolidation"
    return None


def extract_projected_effective_facts(
    records: Sequence[Any],
    root_record: Any,
    *,
    record_identity_fn: Callable[[Any], Mapping[str, Any]] = _record_processing_identity,
) -> tuple[CompanyProfileWorkpaper, str, dict[str, tuple[str, WorkpaperFact]]]:
    """Consolidate base + same-report enrichments and return projected effective facts only.

    Strictly excludes ``withheld``, ``duplicate``, and ``source_only`` facts.
    """
    consolidated = consolidate_prior_snapshot_for_revision(
        records, root_record, record_identity_fn=record_identity_fn
    )
    paper = consolidated.paper
    delivery = project_workpaper_delivery(paper)
    excluded_ids = {
        str(entry["fact_id"])
        for entry in delivery.get("facts") or ()
        if str(entry.get("state") or "") in _EXCLUDED_DELIVERY_STATES
    }
    effective: dict[str, tuple[str, WorkpaperFact]] = {}
    for elem_name, elem in workpaper_elements(paper).items():
        for fact in elem.facts:
            if fact.fact_id in excluded_ids:
                continue
            effective[fact.fact_id] = (elem_name, fact)
    return paper, consolidated.primary_work_id, effective


def run_unexplained_disappearance_guard(
    disappeared_facts: Sequence[tuple[str, WorkpaperFact]],
    new_full_pages: Sequence[Mapping[str, Any]],
    *,
    current_facts: Mapping[str, tuple[str, WorkpaperFact]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Run 0-LLM full-PDF keyword sweep across ALL pages for disappeared core facts.

    Returns ``(check_results, omission_enrichment_targets, disappearance_alerts)``.
    """
    cur_kw_index = [
        (fid, ename, fact, set(_extract_keywords(fact.text)))
        for fid, (ename, fact) in (current_facts or {}).items()
    ]
    checks: list[dict[str, Any]] = []
    omissions: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []

    for elem_name, fact in disappeared_facts:
        keywords = _extract_keywords(fact.text)
        kw_set = set(keywords)
        # First check whether the fact merged/renamed into an existing current fact.
        best_merge: tuple[float, str] | None = None
        covering_fact_ids: list[str] = []
        covered_kws: list[str] = []
        for cur_fid, cur_elem, _cf, cur_kws in cur_kw_index:
            if cur_elem != elem_name and elem_name in _CORE_ELEMENTS and cur_elem not in _CORE_ELEMENTS:
                continue
            score = _jaccard(kw_set, cur_kws)
            overlap = (len(kw_set & cur_kws) / min(len(kw_set), len(cur_kws))) if (kw_set and cur_kws) else 0.0
            combined = max(score, overlap * 0.85)
            if (score >= 0.40 or overlap >= 0.55) and (best_merge is None or combined > best_merge[0]):
                best_merge = (combined, cur_fid)

        # Fallback: 1-to-N / N-to-1 coverage across current core facts (e.g. revenue_model <-> scale_and_mix).
        if best_merge is None and keywords:
            core_cur = [
                (cur_fid, cf)
                for cur_fid, cur_elem, cf, _ck in cur_kw_index
                if elem_name not in _CORE_ELEMENTS or cur_elem in _CORE_ELEMENTS
            ]
            for kw in keywords:
                for cur_fid, cf in core_cur:
                    if kw in (cf.text or ""):
                        if kw not in covered_kws:
                            covered_kws.append(kw)
                        if cur_fid not in covering_fact_ids:
                            covering_fact_ids.append(cur_fid)
            n_kw, n_cov = len(keywords), len(covered_kws)
            if n_cov > 0 and ((n_cov / n_kw) >= 0.60 or n_cov >= 2 or (n_kw == 1 and n_cov == 1)):
                best_merge = (n_cov / n_kw, covering_fact_ids[0])

        hit_pages: list[int] = []
        hit_excerpt: str | None = None
        matched_kws: list[str] = []
        if keywords and new_full_pages:
            for page in new_full_pages:
                pno = int(page.get("page", page.get("page_number", 0)))
                txt = str(page.get("text") or "")
                if not txt:
                    continue
                page_hits = [kw for kw in keywords if kw in txt]
                # Require a meaningful entity hit (>=2 chars and at least 1 strong or 2 keywords).
                if page_hits and (len(page_hits) >= 2 or any(len(kw) >= 3 for kw in page_hits)):
                    hit_pages.append(pno)
                    for kw in page_hits:
                        if kw not in matched_kws:
                            matched_kws.append(kw)
                    if hit_excerpt is None:
                        pos = txt.find(page_hits[0])
                        hit_excerpt = _WS_RE.sub(" ", txt[max(0, pos - 20) : pos + 80]).strip()

        # Check merge/rename FIRST so a renamed fact whose keywords appear in the new PDF is never misread as omission.
        if best_merge is not None:
            verdict = "merged_or_renamed"
            detail = {
                "fact_id": fact.fact_id,
                "element": elem_name,
                "verdict": verdict,
                "merged_into_fact_id": best_merge[1],
                "keywords": keywords,
                "hit_pages": hit_pages[:10],
            }
            if covering_fact_ids:
                detail["covering_fact_ids"] = covering_fact_ids[:10]
                detail["covered_keywords"] = covered_kws
            checks.append(detail)
        elif hit_pages:
            # Substantive hit in full PDF with no current merge -> extraction omission, NOT disappearance!
            verdict = "extraction_omission_detected"
            detail = {
                "fact_id": fact.fact_id,
                "element": elem_name,
                "verdict": verdict,
                "keywords": keywords,
                "matched_keywords": matched_kws,
                "hit_pages": hit_pages[:10],
                "excerpt": hit_excerpt,
            }
            checks.append(detail)
            omissions.append(
                {
                    "element": elem_name,
                    "prior_fact_id": fact.fact_id,
                    "reason": "prior_core_business_present_in_source_but_omitted",
                    "matched_keywords": matched_kws,
                    "hit_pages": hit_pages[:10],
                    "excerpt": hit_excerpt,
                }
            )
        else:
            verdict = "unmentioned_in_new_report"
            detail = {
                "fact_id": fact.fact_id,
                "element": elem_name,
                "verdict": verdict,
                "keywords": keywords,
                "hit_pages": [],
                "reason": "no_substantive_mention_in_new_report_full_pdf",
            }
            checks.append(detail)
            alerts.append(detail)
    return checks, omissions, alerts


def _optional_llm_reconcile_hints(
    provider: SemanticProvider | None,
    *,
    instrument_id: str,
    unmatched_prior: Sequence[tuple[str, WorkpaperFact]],
    unmatched_current: Sequence[tuple[str, WorkpaperFact]],
) -> dict[str, Any]:
    """Optional single compact structured LLM verification; degrades cleanly to deterministic."""
    if provider is None or (not unmatched_prior and not unmatched_current):
        return {}
    payload = {
        "instrument_id": instrument_id,
        "unmatched_prior": [{"fact_id": f.fact_id, "element": e, "text": f.text[:160]} for e, f in unmatched_prior[:20]],
        "unmatched_current": [{"fact_id": f.fact_id, "element": e, "text": f.text[:160]} for e, f in unmatched_current[:20]],
    }
    try:
        if hasattr(provider, "workpaper_request") and callable(provider.workpaper_request):
            resp = provider.workpaper_request("reconcile_cross_year_profile", payload)
        elif hasattr(provider, "verify") and callable(provider.verify):
            resp = provider.verify(payload)
        else:
            return {}
        return dict(resp) if isinstance(resp, Mapping) else {}
    except Exception as exc:  # noqa: BLE001 - optional LLM calibration never breaks deterministic ledger
        logger.warning("optional LLM cross-year reconciliation skipped for %s: %s", instrument_id, exc)
        return {}


def reconcile_cross_year_profiles(
    *,
    instrument_id: str,
    from_work_id: str,
    from_paper: CompanyProfileWorkpaper,
    to_work_id: str,
    to_paper: CompanyProfileWorkpaper,
    from_effective_facts: Mapping[str, tuple[str, WorkpaperFact]] | None = None,
    to_effective_facts: Mapping[str, tuple[str, WorkpaperFact]] | None = None,
    new_full_pages: Sequence[Mapping[str, Any]] = (),
    update_mode: str = "I1",
    change_tier: str | None = None,
    regime_transition_summary: Mapping[str, Any] | None = None,
    provider: SemanticProvider | None = None,
    reconciliation_policy_version: str = CROSS_YEAR_RECONCILIATION_POLICY_VERSION,
) -> ProfileEvolutionRecord:
    """Reconcile two consecutive fiscal years into a ``company_profile_evolution.v1`` ledger."""
    inst = str(instrument_id).strip().upper()
    from_fy = fiscal_year_from_period(from_paper.report.report_period)
    to_fy = fiscal_year_from_period(to_paper.report.report_period)
    if from_fy is None or to_fy is None:
        raise ValueError("cannot reconcile cross-year evolution without fiscal years")
    def _default_effective_facts(paper: CompanyProfileWorkpaper) -> dict[str, tuple[str, WorkpaperFact]]:
        delivery = project_workpaper_delivery(paper)
        excluded_ids = {
            str(entry["fact_id"])
            for entry in delivery.get("facts") or ()
            if str(entry.get("state") or "") in _EXCLUDED_DELIVERY_STATES
        }
        return {
            f.fact_id: (en, f)
            for en, el in workpaper_elements(paper).items()
            for f in el.facts
            if f.fact_id not in excluded_ids
        }

    if from_effective_facts is None:
        from_effective_facts = _default_effective_facts(from_paper)
    if to_effective_facts is None:
        to_effective_facts = _default_effective_facts(to_paper)

    is_regime_reset = update_mode == "F2" or change_tier == "tier_3_regime_reset"
    eff_date = parse_shanghai_date(to_paper.report.published_at)
    from_sha = workpaper_canonical_sha256(from_paper)
    to_sha = workpaper_canonical_sha256(to_paper)
    evo_id = compute_evolution_id(
        evolution_kind="cross_year",
        from_work_id=from_work_id,
        from_workpaper_sha256=from_sha,
        to_work_id=to_work_id,
        to_workpaper_sha256=to_sha,
        reconciliation_policy_version=reconciliation_policy_version or RECONCILIATION_POLICY_VERSION,
    )

    counts: Counter[str] = Counter()
    items: list[EvolutionItem] = []
    matched_prior: set[str] = set()
    matched_cur: set[str] = set()

    # Pass 1: exact fact_id alignment.
    for fid in sorted(set(from_effective_facts) & set(to_effective_facts)):
        matched_prior.add(fid)
        matched_cur.add(fid)
        p_elem, p_fact = from_effective_facts[fid]
        c_elem, c_fact = to_effective_facts[fid]
        non_comp = _detect_non_comparable_reason(c_fact)
        if workpaper_fact_hash(p_fact) == workpaper_fact_hash(c_fact) and p_elem == c_elem:
            counts["carried_unchanged_count"] += 1
            items.append(
                EvolutionItem(
                    element=c_elem,
                    lifecycle_state="carried_unchanged",
                    logical_entity_key=fid,
                    from_fact_ids=(fid,),
                    to_fact_ids=(fid,),
                    change_summary="跨年事实内容与口径未发生实质变化。",
                    effective_date=eff_date,
                    comparable=True,
                    evidence_refs=tuple(c_fact.evidence_ids),
                )
            )
        elif non_comp is not None or (
            p_elem == c_elem and p_fact.subject_scope == c_fact.subject_scope and p_fact.metrics != c_fact.metrics
        ):
            counts["updated_metrics_count"] += 1
            items.append(
                EvolutionItem(
                    element=c_elem,
                    lifecycle_state="updated_metrics_or_details",
                    subtype=non_comp or "annual_metric_update",
                    logical_entity_key=fid,
                    from_fact_ids=(fid,),
                    to_fact_ids=(fid,),
                    change_summary="跨年事实定量指标更新。" if non_comp is None else f"会计/合并口径变化：{non_comp}。",
                    effective_date=eff_date,
                    comparable=non_comp is None,
                    non_comparable_reason=non_comp,
                    evidence_refs=tuple(c_fact.evidence_ids),
                )
            )
        else:
            counts["modified_scope_count"] += 1
            items.append(
                EvolutionItem(
                    element=c_elem,
                    lifecycle_state="modified_scope_or_role",
                    subtype="cross_year_scope_update",
                    logical_entity_key=fid,
                    from_fact_ids=(fid,),
                    to_fact_ids=(fid,),
                    change_summary="跨年事实范围、表述或业务角色调整。",
                    effective_date=eff_date,
                    comparable=non_comp is None,
                    non_comparable_reason=non_comp,
                    evidence_refs=tuple(c_fact.evidence_ids),
                )
            )

    # Pass 1B: same-element deterministic semantic pairing (independent cross-year fact_ids).
    if not is_regime_reset:
        rem_prior = [fid for fid in sorted(from_effective_facts) if fid not in matched_prior]
        rem_cur = [fid for fid in sorted(to_effective_facts) if fid not in matched_cur]
        scored_pairs: list[tuple[float, str, str]] = []
        for p_fid in rem_prior:
            p_elem, p_fact = from_effective_facts[p_fid]
            p_norm = _WS_RE.sub("", p_fact.text)
            p_kws = set(_extract_keywords(p_fact.text))
            p_metrics = {str(m.name) for m in p_fact.metrics if getattr(m, "name", None)}
            for c_fid in rem_cur:
                c_elem, c_fact = to_effective_facts[c_fid]
                if c_elem != p_elem:
                    continue
                c_norm = _WS_RE.sub("", c_fact.text)
                if p_norm and p_norm == c_norm:
                    scored_pairs.append((1.0, p_fid, c_fid))
                    continue
                c_kws = set(_extract_keywords(c_fact.text))
                c_metrics = {str(m.name) for m in c_fact.metrics if getattr(m, "name", None)}
                jac = _jaccard(p_kws, c_kws)
                ov = (len(p_kws & c_kws) / min(len(p_kws), len(c_kws))) if (p_kws and c_kws) else 0.0
                shared_m = bool(p_metrics & c_metrics)
                if jac >= 0.45 or ov >= 0.60 or (shared_m and ov >= 0.30):
                    scored_pairs.append((max(jac, ov * 0.9, 0.55 if shared_m else 0.0), p_fid, c_fid))
        scored_pairs.sort(key=lambda item: (-item[0], item[1], item[2]))
        for _score, p_fid, c_fid in scored_pairs:
            if p_fid in matched_prior or c_fid in matched_cur:
                continue
            matched_prior.add(p_fid)
            matched_cur.add(c_fid)
            p_elem, p_fact = from_effective_facts[p_fid]
            c_elem, c_fact = to_effective_facts[c_fid]
            non_comp = _detect_non_comparable_reason(c_fact)
            if workpaper_fact_hash(p_fact) == workpaper_fact_hash(c_fact):
                counts["carried_unchanged_count"] += 1
                state_name = "carried_unchanged"
                sub = "semantic_paired_unchanged"
                msg = "跨年语义配对确认内容未发生实质变化。"
            elif non_comp is not None or (
                p_fact.subject_scope == c_fact.subject_scope and p_fact.metrics != c_fact.metrics
            ):
                counts["updated_metrics_count"] += 1
                state_name = "updated_metrics_or_details"
                sub = non_comp or "annual_metric_update"
                msg = "跨年语义配对确认定量指标更新。" if non_comp is None else f"会计/合并口径变化：{non_comp}。"
            else:
                counts["modified_scope_count"] += 1
                state_name = "modified_scope_or_role"
                sub = "cross_year_scope_update"
                msg = "跨年语义配对确认范围或表述调整。"
            items.append(
                EvolutionItem(
                    element=c_elem,
                    lifecycle_state=state_name,  # type: ignore[arg-type]
                    subtype=sub,
                    logical_entity_key=c_fid,
                    from_fact_ids=(p_fid,),
                    to_fact_ids=(c_fid,),
                    change_summary=msg,
                    effective_date=eff_date,
                    comparable=non_comp is None,
                    non_comparable_reason=non_comp,
                    evidence_refs=tuple(c_fact.evidence_ids),
                )
            )

    unmatched_prior = [
        (from_effective_facts[fid][0], from_effective_facts[fid][1])
        for fid in sorted(set(from_effective_facts) - matched_prior)
    ]
    unmatched_cur = [
        (to_effective_facts[fid][0], to_effective_facts[fid][1])
        for fid in sorted(set(to_effective_facts) - matched_cur)
    ]
    llm_hints = _optional_llm_reconcile_hints(
        provider, instrument_id=inst, unmatched_prior=unmatched_prior, unmatched_current=unmatched_cur
    )
    llm_subtype_overrides = {
        str(k): str(v) for k, v in (llm_hints.get("new_fact_subtypes") or {}).items()
    }
    llm_retired_ids = {str(x) for x in (llm_hints.get("explicitly_retired_fact_ids") or ())}

    # Pass 2: classify newly introduced current facts.
    cur_text_blob = "\n".join(f.text for _en, f in to_effective_facts.values())
    for c_elem, c_fact in unmatched_cur:
        subtype = llm_subtype_overrides.get(c_fact.fact_id) or _detect_new_subtype(c_fact)
        if subtype == "prior_year_coverage_fill":
            counts["prior_year_coverage_fill_count"] += 1
        elif subtype == "ma_acquisition":
            counts["newly_introduced_ma_count"] += 1
        elif subtype == "organic_expansion":
            counts["newly_introduced_organic_count"] += 1
        items.append(
            EvolutionItem(
                element=c_elem,
                lifecycle_state="newly_introduced",
                subtype=subtype,
                logical_entity_key=c_fact.fact_id,
                from_fact_ids=(),
                to_fact_ids=(c_fact.fact_id,),
                change_summary=f"新财年首次出现的有效事实（子类：{subtype}）。",
                effective_date=eff_date,
                comparable=subtype != "ma_acquisition",
                evidence_refs=tuple(c_fact.evidence_ids),
            )
        )

    # Pass 3: classify unmatched prior facts (regime_superseded vs explicitly_retired vs full-PDF guard).
    disappeared_core: list[tuple[str, WorkpaperFact]] = []
    for p_elem, p_fact in unmatched_prior:
        if is_regime_reset and p_elem in _CORE_ELEMENTS:
            counts["regime_superseded_count"] += 1
            items.append(
                EvolutionItem(
                    element=p_elem,
                    lifecycle_state="regime_superseded",
                    subtype="regime_reset_superseded",
                    logical_entity_key=p_fact.fact_id,
                    from_fact_ids=(p_fact.fact_id,),
                    to_fact_ids=(),
                    change_summary="因重大重组/业务体系切换（Mode F2），原业务事实归入旧口径。",
                    effective_date=eff_date,
                    comparable=False,
                    non_comparable_reason="regime_reset",
                    evidence_refs=(),
                )
            )
            continue

        kws = _extract_keywords(p_fact.text)
        explicit_ret = p_fact.fact_id in llm_retired_ids or (
            any(mk in cur_text_blob for mk in _RETIREMENT_MARKERS)
            and any(kw in cur_text_blob and any(mk in cur_text_blob[max(0, cur_text_blob.find(kw) - 24) : cur_text_blob.find(kw) + 40] for mk in _RETIREMENT_MARKERS) for kw in kws)
        )
        if explicit_ret:
            counts["explicitly_retired_count"] += 1
            items.append(
                EvolutionItem(
                    element=p_elem,
                    lifecycle_state="explicitly_retired",
                    subtype="disclosed_exit_or_disposal",
                    logical_entity_key=p_fact.fact_id,
                    from_fact_ids=(p_fact.fact_id,),
                    to_fact_ids=(),
                    change_summary="新财年明确披露已剥离/停产/退出。",
                    effective_date=eff_date,
                    comparable=True,
                    evidence_refs=(),
                )
            )
        elif p_elem not in _CORE_ELEMENTS:
            # Non-core one-off events expire naturally between fiscal years (never false disappearance alert).
            counts["explicitly_retired_count"] += 1
            items.append(
                EvolutionItem(
                    element=p_elem,
                    lifecycle_state="explicitly_retired",
                    subtype="period_expired_event",
                    logical_entity_key=p_fact.fact_id,
                    from_fact_ids=(p_fact.fact_id,),
                    to_fact_ids=(),
                    change_summary="非核心期间事件随新财年自然过期。",
                    effective_date=eff_date,
                    comparable=True,
                    evidence_refs=(),
                )
            )
        else:
            disappeared_core.append((p_elem, p_fact))

    checks, omissions, alerts = run_unexplained_disappearance_guard(
        disappeared_core, new_full_pages, current_facts=to_effective_facts
    )
    for detail in checks:
        verdict = detail["verdict"]
        fid = detail["fact_id"]
        elem = detail["element"]
        if verdict == "extraction_omission_detected":
            counts["omission_detected_count"] += 1
            summary_msg = "全本 PDF 检出实质提及但当前抽取遗漏，已生成补读目标。"
        elif verdict == "merged_or_renamed":
            counts["merged_or_renamed_count"] += 1
            summary_msg = f"确认归并或更名至当前事实 {detail.get('merged_into_fact_id')}。"
        else:
            counts["unmentioned_disappearance_count"] += 1
            summary_msg = "新财年全本 PDF 未见实质提及（未捏造停产/剥离），已标记消失提示。"
        items.append(
            EvolutionItem(
                element=elem,
                lifecycle_state="unexplained_disappearance",
                subtype=verdict,
                logical_entity_key=fid,
                from_fact_ids=(fid,),
                to_fact_ids=((detail["merged_into_fact_id"],) if detail.get("merged_into_fact_id") else ()),
                change_summary=summary_msg,
                effective_date=eff_date,
                comparable=False,
                evidence_refs=(),
                full_pdf_check_result=detail,
            )
        )

    summary = ProfileEvolutionSummary(
        carried_unchanged_count=int(counts["carried_unchanged_count"]),
        updated_metrics_count=int(counts["updated_metrics_count"]),
        modified_scope_count=int(counts["modified_scope_count"]),
        newly_introduced_organic_count=int(counts["newly_introduced_organic_count"]),
        newly_introduced_ma_count=int(counts["newly_introduced_ma_count"]),
        prior_year_coverage_fill_count=int(counts["prior_year_coverage_fill_count"]),
        explicitly_retired_count=int(counts["explicitly_retired_count"]),
        regime_superseded_count=int(counts["regime_superseded_count"]),
        merged_or_renamed_count=int(counts["merged_or_renamed_count"]),
        unmentioned_disappearance_count=int(counts["unmentioned_disappearance_count"]),
        omission_detected_count=int(counts["omission_detected_count"]),
    )
    return ProfileEvolutionRecord(
        evolution_id=evo_id,
        evolution_kind="cross_year",
        instrument_id=inst,
        from_work_id=from_work_id,
        from_fiscal_year=from_fy,
        from_document_version=from_paper.report.document_version,
        from_workpaper_sha256=from_sha,
        to_work_id=to_work_id,
        to_fiscal_year=to_fy,
        to_document_version=to_paper.report.document_version,
        to_workpaper_sha256=to_sha,
        reconciliation_policy_version=reconciliation_policy_version,
        model_attribution={"mode": update_mode, "llm_used": bool(llm_hints)},
        update_mode=update_mode,
        effective_date=eff_date,
        summary=summary,
        items=tuple(items),
        cross_period_disappearance_alerts=tuple(alerts),
        omission_enrichment_targets=tuple(omissions),
        regime_transition_summary=dict(regime_transition_summary) if regime_transition_summary else None,
    )


def persist_cross_year_evolution(
    writer: CompanyProfileResearchWriter,
    record: ProfileEvolutionRecord,
) -> tuple[str | None, str | None, str, str | None]:
    """Persist cross-year ledger decoupled from V3 profile snapshots."""
    try:
        path = writer.persist_evolution(record)
        return record.evolution_id, str(path), "completed", None
    except Exception as exc:  # noqa: BLE001 - decoupled evolution persistence must not break batch/profile
        err = f"{type(exc).__name__}: {str(exc)[:240]}"
        logger.warning("cross-year evolution persist failed for %s: %s", record.evolution_id, err)
        return record.evolution_id, None, "failed_pending_retry", err


def run_batch_reconcile_only(
    *,
    fiscal_year: int,
    output_root: Path,
    instrument_ids: Sequence[str] = (),
    dry_run: bool = True,
    provider: SemanticProvider | None = None,
) -> dict[str, Any]:
    """Zero-re-extraction backfill of missing or S4d-stale ``cross_year`` evolution ledgers.

    Uses SQLite ``record_files`` + ``evolution_files`` ONLY to detect multi-year
    candidates (zero JSON reads for single-year companies).
    """
    from .read_index import _CompanyProfileReadIndex
    from .record_models import COMMON_CORE_STORAGE_NAMESPACE

    idx = _CompanyProfileReadIndex(output_root)
    idx.sync_with_details()
    if not idx.db_path.exists():
        return {
            "schema_version": "company_profile_reconcile_only.v1",
            "fiscal_year": int(fiscal_year),
            "dry_run": dry_run,
            "candidate_count": 0,
            "reconciled_count": 0,
            "skipped_up_to_date": 0,
            "failed_count": 0,
            "results": [],
        }

    wanted = {str(x).strip().upper() for x in instrument_ids if str(x).strip()}
    prior_fy = int(fiscal_year) - 1
    conn = idx._connect(idx.db_path, wal=False, readonly=True)
    try:
        base_sql = (
            "SELECT instrument_id, fiscal_year, work_id, document_version, filename, review_status,"
            "       effective_knowledge_date"
            " FROM record_files"
            " WHERE parse_status = 'valid_header'"
            "   AND review_status IN ('completed', 'completed_with_open_findings')"
            "   AND fiscal_year IN (?, ?)"
        )
        params: list[Any] = [prior_fy, int(fiscal_year)]
        if wanted:
            ph = ",".join("?" for _ in wanted)
            base_sql += f" AND instrument_id IN ({ph})"
            params.extend(sorted(wanted))
        rec_rows = conn.execute(base_sql, params).fetchall()

        evo_rows = conn.execute(
            "SELECT instrument_id, from_document_version, to_document_version"
            " FROM evolution_files"
            " WHERE parse_status = 'valid_evolution'"
            "   AND evolution_kind = 'cross_year'"
            "   AND from_fiscal_year = ? AND to_fiscal_year = ?",
            (prior_fy, int(fiscal_year)),
        ).fetchall()
    finally:
        conn.close()

    by_inst_fy: dict[tuple[str, int], list[Any]] = {}
    for row in rec_rows:
        inst = str(row["instrument_id"]).strip().upper()
        fy = int(row["fiscal_year"])
        by_inst_fy.setdefault((inst, fy), []).append(row)

    existing_evo_pairs: set[tuple[str, str, str]] = {
        (str(r["instrument_id"]).upper(), str(r["from_document_version"]), str(r["to_document_version"]))
        for r in evo_rows
    }

    candidates: list[tuple[str, list[Any], list[Any]]] = []
    skipped = 0
    all_insts = sorted({inst for inst, _fy in by_inst_fy})
    for inst in all_insts:
        p_rows = by_inst_fy.get((inst, prior_fy)) or []
        c_rows = by_inst_fy.get((inst, int(fiscal_year))) or []
        if not p_rows or not c_rows:
            continue
        p_best = sorted(p_rows, key=lambda r: (str(r["effective_knowledge_date"] or ""), str(r["work_id"])))[-1]
        c_best = sorted(c_rows, key=lambda r: (str(r["effective_knowledge_date"] or ""), str(r["work_id"])))[-1]
        pair_key = (inst, str(p_best["document_version"]), str(c_best["document_version"]))
        if pair_key in existing_evo_pairs:
            skipped += 1
            continue
        candidates.append((inst, p_rows, c_rows))

    results: list[dict[str, Any]] = []
    reconciled = 0
    failed = 0
    if not dry_run and candidates:
        ns_dir = output_root / COMMON_CORE_STORAGE_NAMESPACE
        writer = CompanyProfileResearchWriter(output_root)
        for inst, p_rows, c_rows in candidates:
            try:
                p_recs = [
                    CompanyProfileRuntimeRecordV3.model_validate_json((ns_dir / r["filename"]).read_bytes())
                    for r in p_rows
                    if (ns_dir / str(r["filename"])).is_file()
                ]
                c_recs = [
                    CompanyProfileRuntimeRecordV3.model_validate_json((ns_dir / r["filename"]).read_bytes())
                    for r in c_rows
                    if (ns_dir / str(r["filename"])).is_file()
                ]
                p_best = sorted(p_rows, key=lambda r: (str(r["effective_knowledge_date"] or ""), str(r["work_id"])))[-1]
                c_best = sorted(c_rows, key=lambda r: (str(r["effective_knowledge_date"] or ""), str(r["work_id"])))[-1]

                def _pick_root(recs_list: list[Any], best_row: Any) -> Any:
                    b_wid = str(best_row["work_id"])
                    b_ver = str(best_row["document_version"])
                    # Filter to true base roots FIRST so an enrichment/review_recovery child
                    # with a larger work_id never shadows its parent workpaper.
                    roots_for_ver = [
                        r
                        for r in recs_list
                        if r.report.document_version == b_ver
                        and not _record_processing_identity(r).get("workpaper_enrichment")
                        and not _record_processing_identity(r).get("workpaper_review_recovery")
                    ]
                    if roots_for_ver:
                        exact_root = [r for r in roots_for_ver if r.work_id == b_wid]
                        if exact_root:
                            return exact_root[0]
                        return sorted(
                            roots_for_ver,
                            key=lambda r: (str(r.report.published_at or ""), str(r.work_id)),
                        )[-1]
                    exact = [r for r in recs_list if r.work_id == b_wid]
                    if exact:
                        return exact[0]
                    return recs_list[-1]

                p_root = _pick_root(p_recs, p_best)
                c_root = _pick_root(c_recs, c_best)
                c_proc = _record_processing_identity(c_root)
                c_meta = c_proc.get("update_metadata") if isinstance(c_proc.get("update_metadata"), Mapping) else {}
                c_mode = str(c_proc.get("update_mode") or c_meta.get("actual_update_mode") or "I1")
                c_tier = c_proc.get("change_tier") or c_meta.get("change_tier")
                c_regime = c_proc.get("regime") if isinstance(c_proc.get("regime"), Mapping) else None
                p_paper, p_wid, p_eff = extract_projected_effective_facts(p_recs, p_root)
                c_paper, c_wid, c_eff = extract_projected_effective_facts(c_recs, c_root)
                evo = reconcile_cross_year_profiles(
                    instrument_id=inst,
                    from_work_id=p_wid,
                    from_paper=p_paper,
                    to_work_id=c_wid,
                    to_paper=c_paper,
                    from_effective_facts=p_eff,
                    to_effective_facts=c_eff,
                    update_mode=c_mode,
                    change_tier=str(c_tier) if c_tier else None,
                    regime_transition_summary=c_regime,
                    provider=provider,
                )
                evo_id, evo_path, recon_status, recon_err = persist_cross_year_evolution(writer, evo)
                if recon_status == "completed":
                    reconciled += 1
                else:
                    failed += 1
                results.append(
                    {
                        "instrument_id": inst,
                        "status": recon_status,
                        "evolution_id": evo_id,
                        "evolution_path": evo_path,
                        "error": recon_err,
                    }
                )
            except Exception as exc:  # noqa: BLE001 - isolate per-company backfill errors
                failed += 1
                results.append({"instrument_id": inst, "status": "failed", "error": f"{type(exc).__name__}: {exc}"})

    return {
        "schema_version": "company_profile_reconcile_only.v1",
        "fiscal_year": int(fiscal_year),
        "dry_run": dry_run,
        "candidate_count": len(candidates),
        "reconciled_count": reconciled,
        "skipped_up_to_date": skipped,
        "failed_count": failed,
        "results": results,
    }


def filter_candidates_by_update_strategy(
    candidates: Sequence[Any],
    *,
    strategy: str,
    fiscal_year: int,
    db_dir: str | Path,
    output_root: Path,
) -> list[Any]:
    """Filter pending batch candidates for ``incremental_only`` / ``full_only`` via 0-LLM triage."""
    if strategy not in {"incremental_only", "full_only"} or not candidates:
        return list(candidates)
    from .change_triage import run_batch_triage

    allowed_modes = {"I1"} if strategy == "incremental_only" else {"F1", "F2"}
    inst_ids = [str(getattr(c, "instrument_id", "")).upper() for c in candidates]
    reports, _summary = run_batch_triage(
        inst_ids,
        fiscal_year=int(fiscal_year),
        db_dir=db_dir,
        output_root=output_root,
    )
    mode_by_inst = {
        str(r.instrument_id).upper(): str(r.planned_update_mode)
        for r in reports
    }
    return [
        c
        for c in candidates
        if mode_by_inst.get(str(getattr(c, "instrument_id", "")).upper()) in allowed_modes
    ]
