"""Deterministic 0-LLM multi-source change triage engine (annual_change_triage.v1).

Evaluates 6 local read-only signal dimensions (identity/industry, control
changes, structured financials with async-lag degradation, periodic asset
events, PDF structure/phrase diff with boilerplate negation guard, and prior
baseline health) to route each company to ``Mode R0 / R1 / I1 / F1 / F2 / L0``
with zero underestimation bias.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import sqlite3
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from research.document_processing.annual_report_pdf_artifacts import (
    BusinessProfilePdfArtifact,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
)

from .lifecycle_overlay import resolve_domain_db_paths
from .logical_view import parse_shanghai_date

logger = logging.getLogger("research.company_profile.change_triage")

TRIAGE_POLICY_VERSION = "annual_change_triage.v1"
_CHUNK_SIZE = 500
_REVIEWED_STATUSES = frozenset({"completed", "completed_with_open_findings"})

_F2_PHRASES = (
    "重大资产重组",
    "重大资产置换",
    "借壳上市",
    "借壳",
    "反向收购",
    "发行股份购买资产",
    "主营业务变更",
)
_F1_PHRASES = (
    "非同一控制下企业合并",
    "同一控制下企业合并",
    "处置子公司",
    "出售子公司",
    "剥离",
    "终止经营",
    "停产",
    "新增业务",
    "新产品投产",
)
_POSITIVE_CHECK_RE = re.compile(r"[☑√✓■]\s*适用")
_UNCHECKED_NOT_APPLICABLE_RE = re.compile(r"□\s*不适用")
_NEGATION_RE = re.compile(
    r"(?:[☑√✓■]\s*不适用|不适用|报告期内无|报告期内未发生|无重大变化|不存在|未进行|筹划中|尚未完成|未实施)"
)
_INLINE_PREFIX_NEGATION_RE = re.compile(
    r"(?:报告期内无|报告期内未发生|未进行|不存在|无重大变化)\s*$"
)
_TOC_HEADING_RE = re.compile(
    r"^\s*(?:第[一二三四五六七八九十百]+[节章]|[一二三四五六七八九十]+、|\([一二三四五六七八九十]+\)|\d+[\.、]\s*)\s*\S{2,40}"
)
_REV_ROW_RE = re.compile(
    r"^\s*([\u4e00-\u9fa5A-Za-z0-9/（）()·\-]{2,20})\s+[\d,]+\.\d{2}\s+"
)
_REV_SKIP_LABELS = frozenset(
    {"合计", "总计", "小计", "分行业", "分产品", "分地区", "分销售模式", "营业收入", "项目", "类别", "主营业务", "其他业务"}
)
_CORRECTION_NOTICE_RE = re.compile(r"(?:更正|补充)公告")


@dataclass(frozen=True)
class TriageThresholds:
    """Versioned configurable thresholds for ``annual_change_triage.v1``."""

    rev_yoy_f1_abs: float = 0.50
    asset_or_intangible_growth_f1: float = 0.40
    gross_margin_shift_f1_pp: float = 10.0
    rev_yoy_f2_high: float = 1.50
    rev_yoy_f2_low: float = -0.60
    asset_ratio_f2_high: float = 2.0
    asset_ratio_f2_low: float = 0.5
    toc_jaccard_f1: float = 0.70
    revenue_table_overlap_f1: float = 0.75
    revenue_table_overlap_f2: float = 0.35
    open_core_gaps_f1: int = 2
    policy_version: str = TRIAGE_POLICY_VERSION


@dataclass(frozen=True)
class TriageSignal:
    dimension: str
    status: str  # "evaluated" | "unavailable" | "not_applicable"
    observed: dict[str, Any] = field(default_factory=dict)
    triggered_tier: str | None = None
    reason: str = ""
    evidence: tuple[str, ...] = ()


@dataclass(frozen=True)
class ChangeTriageReport:
    instrument_id: str
    fiscal_year: int
    prior_fiscal_year: int | None
    policy_version: str
    change_tier: str
    planned_update_mode: str
    is_st: bool
    degraded_dimensions: tuple[str, ...]
    negated_boilerplate_hits: tuple[str, ...]
    signals: tuple[TriageSignal, ...]
    reasons: tuple[str, ...]
    evidence_summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
            (name,),
        ).fetchone()
        is not None
    )


def _strip_st_prefix(name: str) -> str:
    return re.sub(r"^\*?ST", "", name.strip().upper()).strip()


def _normalize_sw_code(code: str | None) -> str:
    raw = str(code or "").strip()
    digits = re.sub(r"\D+", "", raw)
    return digits[:6] if len(digits) >= 6 else digits


def _extract_toc_headings(artifact: BusinessProfilePdfArtifact) -> set[str]:
    headings: set[str] = set()
    for page in artifact.pages:
        text = str(getattr(page, "text", "") or "")
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or len(stripped) > 48:
                continue
            if _TOC_HEADING_RE.match(stripped):
                normalized = re.sub(r"\s+", "", stripped)
                headings.add(normalized[:32])
    return headings


def _extract_revenue_rows(artifact: BusinessProfilePdfArtifact) -> list[str]:
    rows: list[str] = []
    seen: set[str] = set()
    in_rev_section = False
    for page in artifact.pages:
        text = str(getattr(page, "text", "") or "")
        if "营业收入构成" in text or "主营业务分行业" in text or "主营业务分产品" in text:
            in_rev_section = True
        if not in_rev_section:
            continue
        for line in text.splitlines():
            match = _REV_ROW_RE.match(line)
            if not match:
                continue
            label = match.group(1).strip()
            if label in _REV_SKIP_LABELS or label.isdigit():
                continue
            if label not in seen:
                seen.add(label)
                rows.append(label)
        if len(rows) >= 40:
            break
    return rows


def _jaccard(left: set[str], right: set[str]) -> float:
    if not left and not right:
        return 1.0
    union = left | right
    return len(left & right) / len(union) if union else 1.0


def _scan_phrases_with_negation_guard(
    texts: Sequence[str],
    phrases: Sequence[str],
) -> tuple[list[str], list[str]]:
    """Return ``(active_hits, negated_boilerplate_hits)`` with negation guarding.

    Inspects only the same-line/clause tail after the match (and direct
    same-line prefix negation like ``报告期内未发生重大资产重组``), never
    crossing backwards into a previous section's ``☑不适用`` marker. Positive
    checkmarks (``☑适用`` / ``√适用``) always win over unchecked ``□不适用``.
    """
    active: list[str] = []
    negated: list[str] = []
    seen_active: set[str] = set()
    seen_negated: set[str] = set()
    for text in texts:
        if not text:
            continue
        for phrase in phrases:
            start = 0
            while True:
                idx = text.find(phrase, start)
                if idx < 0:
                    break
                nl_before = text.rfind("\n", 0, idx)
                line_start = 0 if nl_before < 0 else nl_before + 1
                nl_after = text.find("\n", idx + len(phrase))
                line_end = len(text) if nl_after < 0 else nl_after
                after = text[idx + len(phrase) : min(len(text), max(line_end, idx + len(phrase) + 48))]
                # Stop after-window at a blank line or next numbered section heading.
                next_nl = after.find("\n")
                same_line_after = after if next_nl < 0 else after[:next_nl]
                if not same_line_after.strip() and next_nl >= 0:
                    rest = after[next_nl + 1 :]
                    rest_nl = rest.find("\n")
                    next_line = rest if rest_nl < 0 else rest[:rest_nl]
                    # Include the immediately following checkbox line only if it is a checkbox line.
                    if any(ch in next_line for ch in ("适用", "不适用")):
                        same_line_after = next_line
                prefix = text[max(line_start, idx - 16) : idx]
                is_positive = bool(_POSITIVE_CHECK_RE.search(same_line_after))
                if is_positive:
                    if phrase not in seen_active:
                        seen_active.add(phrase)
                        active.append(phrase)
                else:
                    cleaned_after = _UNCHECKED_NOT_APPLICABLE_RE.sub("", same_line_after)
                    if _NEGATION_RE.search(cleaned_after) or _INLINE_PREFIX_NEGATION_RE.search(prefix):
                        if phrase not in seen_negated:
                            seen_negated.add(phrase)
                            negated.append(phrase)
                    elif phrase not in seen_active:
                        seen_active.add(phrase)
                        active.append(phrase)
                start = idx + len(phrase)
    return active, negated


def _artifact_texts(artifact: BusinessProfilePdfArtifact) -> list[str]:
    return [str(getattr(page, "text", "") or "") for page in artifact.pages]


def _artifact_is_scanned(artifact: BusinessProfilePdfArtifact) -> bool:
    diag = getattr(artifact, "diagnostics", None) or {}
    if diag.get("document_zero_native_text"):
        return True
    engine = str(getattr(artifact, "engine_profile", "") or "").lower()
    if "ocr" in engine:
        return True
    return any(getattr(page, "native_text_status", "") == "ocr" for page in artifact.pages)


def _extract_facts_json_metric(facts_json: str | None, keys: Sequence[str]) -> float | None:
    if not facts_json:
        return None
    try:
        data = json.loads(facts_json)
    except ValueError:
        return None
    if not isinstance(data, Mapping):
        return None
    for key in keys:
        val = data.get(key)
        if val is not None and not isinstance(val, bool):
            try:
                return float(val)
            except (TypeError, ValueError):
                continue
    return None


def _ratio_change(cur: float | None, prev: float | None) -> float | None:
    if cur is None or prev is None or abs(prev) < 1e-9:
        return None
    return (cur - prev) / abs(prev)


def _evaluate_identity_and_industry(
    code: str,
    *,
    master: Mapping[str, Any] | None,
    industry_history: Sequence[Mapping[str, Any]],
    prior_year: int | None,
    target_year: int,
) -> tuple[TriageSignal, bool]:
    """Evaluate SW industry changes and non-ST name changes."""
    if master is None and not industry_history:
        return (
            TriageSignal(
                dimension="identity_and_industry",
                status="unavailable",
                reason="master_and_industry_history_unavailable",
            ),
            False,
        )

    evidence: list[str] = []
    observed: dict[str, Any] = {}
    triggered: str | None = None
    industry_changed = False

    if industry_history:
        ordered = sorted(
            industry_history,
            key=lambda r: (str(r.get("official_start_date") or ""), str(r.get("official_update_time") or "")),
        )
        codes = [_normalize_sw_code(r.get("official_industry_code")) for r in ordered]
        codes = [c for c in codes if c]
        if len(codes) >= 2:
            # Compare latest classification against classification effective on/before prior_year-12-31.
            prior_code = codes[0]
            if prior_year is not None:
                cutoff = f"{prior_year}-12-31"
                prior_candidates = [
                    _normalize_sw_code(r.get("official_industry_code"))
                    for r in ordered
                    if (parse_shanghai_date(r.get("official_start_date")) or "") <= cutoff
                ]
                prior_candidates = [c for c in prior_candidates if c]
                if prior_candidates:
                    prior_code = prior_candidates[-1]
            latest_code = codes[-1]
            latest_date = parse_shanghai_date(ordered[-1].get("official_start_date")) or ""
            observed.update(
                prior_sw_code=prior_code,
                latest_sw_code=latest_code,
                latest_sw_start_date=latest_date,
            )
            in_window = prior_year is None or (
                f"{prior_year}-01-01" <= latest_date <= f"{target_year + 1}-12-31"
            )
            if prior_code and latest_code and prior_code != latest_code and in_window:
                industry_changed = True
                if prior_code[:2] != latest_code[:2]:
                    triggered = "tier_3_regime_reset"
                    evidence.append(f"sw_l1_changed:{prior_code}->{latest_code}")
                elif prior_code[:4] != latest_code[:4]:
                    triggered = "tier_2_structural"
                    evidence.append(f"sw_l2_changed:{prior_code}->{latest_code}")
                else:
                    triggered = "tier_2_structural"
                    evidence.append(f"sw_l3_changed:{prior_code}->{latest_code}")

    if master is not None:
        observed["name"] = master.get("name")
        observed["is_st"] = bool(master.get("is_st"))
        prior_name = str(master.get("prior_name") or "").strip()
        cur_name = str(master.get("name") or "").strip()
        if prior_name and cur_name and _strip_st_prefix(prior_name) != _strip_st_prefix(cur_name):
            evidence.append(f"non_st_name_changed:{prior_name}->{cur_name}")
            if triggered is None:
                triggered = "tier_2_structural"

    return (
        TriageSignal(
            dimension="identity_and_industry",
            status="evaluated",
            observed=observed,
            triggered_tier=triggered,
            reason=",".join(evidence) if evidence else "stable",
            evidence=tuple(evidence),
        ),
        industry_changed,
    )


def _evaluate_control_changes(
    control_rows: Sequence[Mapping[str, Any]],
    *,
    prior_year: int | None,
    target_year: int,
) -> tuple[TriageSignal, bool]:
    if not control_rows:
        return (
            TriageSignal(
                dimension="control_changes",
                status="evaluated",
                observed={"count": 0},
                reason="no_control_change_recorded",
            ),
            False,
        )
    window_start = f"{prior_year}-12-31" if prior_year is not None else f"{target_year}-01-01"
    window_end = f"{target_year + 1}-05-01"
    recent = [
        row
        for row in control_rows
        if (d := parse_shanghai_date(row.get("change_date"))) is not None
        and window_start < d <= window_end
    ]
    if not recent:
        return (
            TriageSignal(
                dimension="control_changes",
                status="evaluated",
                observed={"recent_count": 0, "total_count": len(control_rows)},
                reason="no_recent_control_change",
            ),
            False,
        )
    ev = [
        f"control_change:{parse_shanghai_date(r.get('change_date'))}:{r.get('actual_controller_name') or r.get('direct_controller_name') or ''}"
        for r in recent[:3]
    ]
    return (
        TriageSignal(
            dimension="control_changes",
            status="evaluated",
            observed={"recent_count": len(recent)},
            triggered_tier="tier_2_structural",
            reason="control_change_detected",
            evidence=tuple(ev),
        ),
        True,
    )


def _evaluate_financial_mutations(
    *,
    current_row: Mapping[str, Any] | None,
    prior_row: Mapping[str, Any] | None,
    thresholds: TriageThresholds,
) -> tuple[TriageSignal, bool]:
    """Evaluate structured financial changes with explicit async-lag degradation."""
    if current_row is None:
        return (
            TriageSignal(
                dimension="financial_mutations",
                status="unavailable",
                observed={"target_row_present": False},
                reason="financial_data_not_yet_ingested",
            ),
            False,
        )
    if prior_row is None:
        return (
            TriageSignal(
                dimension="financial_mutations",
                status="unavailable",
                observed={"target_row_present": True, "prior_row_present": False},
                reason="prior_financial_row_missing",
            ),
            False,
        )

    rev_yoy = _ratio_change(current_row.get("revenue"), prior_row.get("revenue"))
    if rev_yoy is None and current_row.get("rev_yoy") is not None:
        # financials.db stores rev_yoy in percent (e.g. -9.8 means -9.8%).
        rev_yoy = float(current_row["rev_yoy"]) / 100.0
    asset_growth = _ratio_change(current_row.get("total_assets"), prior_row.get("total_assets"))
    intang_growth = _ratio_change(
        current_row.get("intangible_assets"), prior_row.get("intangible_assets")
    )
    gw_cur = _extract_facts_json_metric(current_row.get("facts_json"), ("goodwill", "商誉"))
    gw_prev = _extract_facts_json_metric(prior_row.get("facts_json"), ("goodwill", "商誉"))
    gw_growth = _ratio_change(gw_cur, gw_prev)

    def _gm_pp(row: Mapping[str, Any]) -> float | None:
        if row.get("gross_margin") is not None:
            return float(row["gross_margin"])
        rev = row.get("revenue")
        gp = row.get("gross_profit")
        if rev is not None and gp is not None and abs(float(rev)) > 1e-9:
            return (float(gp) / float(rev)) * 100.0
        return None

    gm_cur = _gm_pp(current_row)
    gm_prev = _gm_pp(prior_row)
    gm_shift = (gm_cur - gm_prev) if (gm_cur is not None and gm_prev is not None) else None
    disc_ops = _extract_facts_json_metric(
        current_row.get("facts_json"),
        ("discontinued_operations_net_profit", "终止经营净利润"),
    )

    asset_ratio = (
        float(current_row["total_assets"]) / float(prior_row["total_assets"])
        if current_row.get("total_assets") is not None
        and prior_row.get("total_assets") not in (None, 0)
        and abs(float(prior_row["total_assets"])) > 1e-9
        else None
    )
    observed = {
        "rev_yoy": None if rev_yoy is None else round(rev_yoy, 4),
        "asset_growth": None if asset_growth is None else round(asset_growth, 4),
        "intangible_growth": None if intang_growth is None else round(intang_growth, 4),
        "goodwill_growth": None if gw_growth is None else round(gw_growth, 4),
        "gross_margin_shift_pp": None if gm_shift is None else round(gm_shift, 2),
        "discontinued_ops": disc_ops,
    }
    evidence: list[str] = []
    triggered: str | None = None
    has_rev_jump = False

    extreme_rev = rev_yoy is not None and (
        rev_yoy >= thresholds.rev_yoy_f2_high or rev_yoy <= thresholds.rev_yoy_f2_low
    )
    extreme_asset = asset_ratio is not None and (
        asset_ratio >= thresholds.asset_ratio_f2_high
        or asset_ratio <= thresholds.asset_ratio_f2_low
    )
    if extreme_rev and extreme_asset:
        triggered = "tier_3_regime_reset"
        has_rev_jump = True
        evidence.append(f"extreme_rev_and_asset_reset:rev_yoy={rev_yoy:.2%},asset_ratio={asset_ratio:.2f}")
    else:
        if rev_yoy is not None and abs(rev_yoy) >= thresholds.rev_yoy_f1_abs:
            triggered = "tier_2_structural"
            has_rev_jump = True
            evidence.append(f"rev_yoy:{rev_yoy:.2%}")
        if asset_growth is not None and asset_growth >= thresholds.asset_or_intangible_growth_f1:
            triggered = "tier_2_structural"
            evidence.append(f"asset_growth:{asset_growth:.2%}")
        if intang_growth is not None and intang_growth >= thresholds.asset_or_intangible_growth_f1:
            triggered = "tier_2_structural"
            evidence.append(f"intangible_growth:{intang_growth:.2%}")
        if gw_growth is not None and gw_growth >= thresholds.asset_or_intangible_growth_f1:
            triggered = "tier_2_structural"
            evidence.append(f"goodwill_growth:{gw_growth:.2%}")
        if gm_shift is not None and abs(gm_shift) >= thresholds.gross_margin_shift_f1_pp:
            triggered = "tier_2_structural"
            evidence.append(f"gross_margin_shift_pp:{gm_shift:+.2f}")
        if disc_ops is not None and abs(disc_ops) > 1e-6:
            triggered = "tier_2_structural"
            evidence.append(f"discontinued_ops:{disc_ops}")

    return (
        TriageSignal(
            dimension="financial_mutations",
            status="evaluated",
            observed=observed,
            triggered_tier=triggered,
            reason=",".join(evidence) if evidence else "routine_financials",
            evidence=tuple(evidence),
        ),
        has_rev_jump,
    )


def _evaluate_periodic_asset_events(
    *,
    target_report: Mapping[str, Any] | None,
    decisions: Sequence[Mapping[str, Any]],
    notices: Sequence[Mapping[str, Any]],
    existing_target_versions: set[str],
    is_delisted: bool,
    include_delisted_backfill: bool,
) -> tuple[TriageSignal, bool, bool]:
    """Return ``(signal, force_lifecycle_only, is_same_year_revision)``."""
    if is_delisted and not include_delisted_backfill:
        return (
            TriageSignal(
                dimension="periodic_asset_events",
                status="evaluated",
                observed={"is_delisted": True},
                triggered_tier="lifecycle_only",
                reason="delisted_frozen",
                evidence=("delisted",),
            ),
            True,
            False,
        )
    latest_dec = decisions[0] if decisions else None
    latest_state = str(latest_dec.get("decision_state") or "") if latest_dec else ""
    latest_kind = str(latest_dec.get("decision_kind") or "") if latest_dec else ""
    rep_state = str(target_report.get("decision_state") or "") if target_report else ""
    has_current_valid_rep = bool(
        target_report is not None
        and target_report.get("availability") == "local_valid"
        and rep_state == "current"
    )
    if (
        latest_state in {"withdrawn", "withdrawn_without_replacement"}
        or (latest_kind == "withdrawn_without_replacement" and latest_state != "current" and not has_current_valid_rep)
        or rep_state in {"withdrawn", "withdrawn_without_replacement"}
    ):
        return (
            TriageSignal(
                dimension="periodic_asset_events",
                status="evaluated",
                observed={"decision_state": "withdrawn_without_replacement"},
                triggered_tier="lifecycle_only",
                reason="withdrawn_without_replacement",
                evidence=("withdrawn_without_replacement",),
            ),
            True,
            False,
        )
    if latest_state == "ambiguous" or rep_state == "ambiguous":
        return (
            TriageSignal(
                dimension="periodic_asset_events",
                status="evaluated",
                observed={"decision_state": "ambiguous"},
                triggered_tier="lifecycle_only",
                reason="ambiguous_asset_conflict",
                evidence=("ambiguous_asset_conflict",),
            ),
            True,
            False,
        )
    if target_report is None or target_report.get("availability") != "local_valid":
        return (
            TriageSignal(
                dimension="periodic_asset_events",
                status="evaluated",
                observed={"local_valid_pdf": False},
                triggered_tier="lifecycle_only",
                reason="missing_local_valid_annual_report",
                evidence=("missing_local_valid_pdf",),
            ),
            True,
            False,
        )

    variant = str(target_report.get("variant") or "original")
    content_hash = str(target_report.get("content_hash") or "")
    has_replacement_decision = any(d.get("decision_kind") == "replacement" for d in decisions)
    has_newer_hash = bool(existing_target_versions) and content_hash not in existing_target_versions
    is_revision = (variant != "original" or has_replacement_decision or bool(notices)) and has_newer_hash
    if is_revision:
        ev = []
        if variant != "original":
            ev.append(f"variant:{variant}")
        if has_replacement_decision:
            ev.append("decision_kind:replacement")
        if notices:
            ev.append(f"correction_notices:{len(notices)}")
        return (
            TriageSignal(
                dimension="periodic_asset_events",
                status="evaluated",
                observed={"variant": variant, "correction_notices": len(notices)},
                triggered_tier="tier_4_revision",
                reason="same_year_revision_detected",
                evidence=tuple(ev),
            ),
            False,
            True,
        )

    return (
        TriageSignal(
            dimension="periodic_asset_events",
            status="evaluated",
            observed={"variant": variant, "local_valid_pdf": True},
            reason="normal_effective_annual_report",
        ),
        False,
        False,
    )


def _evaluate_pdf_structure_diff(
    *,
    target_artifact: BusinessProfilePdfArtifact | None,
    prior_artifact: BusinessProfilePdfArtifact | None,
    thresholds: TriageThresholds,
) -> tuple[TriageSignal, tuple[str, ...], dict[str, Any]]:
    """Compare prior vs target PDF TOC, revenue breakdown rows, and key phrases."""
    if target_artifact is None:
        return (
            TriageSignal(
                dimension="pdf_structure_diff",
                status="unavailable",
                observed={"target_artifact": False, "prior_artifact": prior_artifact is not None},
                reason="target_pdf_artifact_unavailable",
            ),
            (),
            {"confirms_stability": False, "zero_text_change": False, "target_scanned": False},
        )

    target_texts = _artifact_texts(target_artifact)
    f2_hits, f2_neg = _scan_phrases_with_negation_guard(target_texts, _F2_PHRASES)
    f1_hits, f1_neg = _scan_phrases_with_negation_guard(target_texts, _F1_PHRASES)
    negated = tuple(dict.fromkeys([*f2_neg, *f1_neg]))
    target_scanned = _artifact_is_scanned(target_artifact)

    evidence: list[str] = []
    triggered: str | None = None
    observed: dict[str, Any] = {
        "target_page_count": target_artifact.page_count,
        "target_scanned": target_scanned,
        "negated_boilerplate_hits": list(negated),
    }
    zero_text_change = False
    confirms_stability = False

    if prior_artifact is not None:
        prior_texts = _artifact_texts(prior_artifact)
        zero_text_change = prior_texts == target_texts
        toc_j = _jaccard(_extract_toc_headings(prior_artifact), _extract_toc_headings(target_artifact))
        prior_rows = _extract_revenue_rows(prior_artifact)
        target_rows = _extract_revenue_rows(target_artifact)
        rev_overlap = (
            _jaccard(set(prior_rows), set(target_rows))
            if (prior_rows and target_rows)
            else None
        )
        top_replaced = bool(prior_rows and target_rows and prior_rows[0] != target_rows[0])
        observed.update(
            toc_jaccard=round(toc_j, 4),
            revenue_table_overlap=None if rev_overlap is None else round(rev_overlap, 4),
            top_revenue_category_changed=top_replaced,
            zero_text_change=zero_text_change,
        )
        if rev_overlap is not None and rev_overlap < thresholds.revenue_table_overlap_f2:
            triggered = "tier_3_regime_reset"
            evidence.append(f"revenue_table_overlap_low:{rev_overlap:.2f}")
        elif rev_overlap is not None and rev_overlap < thresholds.revenue_table_overlap_f1:
            triggered = triggered or "tier_2_structural"
            evidence.append(f"revenue_table_overlap_shift:{rev_overlap:.2f}")
        if top_replaced:
            if target_rows[0] not in prior_rows or prior_rows[0] not in target_rows:
                triggered = "tier_3_regime_reset"
                evidence.append(f"top_revenue_category_replaced:{prior_rows[0]}->{target_rows[0]}")
            else:
                triggered = triggered or "tier_2_structural"
                evidence.append(f"top_revenue_category_swapped:{prior_rows[0]}->{target_rows[0]}")
        if toc_j < thresholds.toc_jaccard_f1:
            triggered = triggered or "tier_2_structural"
            evidence.append(f"toc_jaccard_low:{toc_j:.2f}")
        if not f2_hits and not f1_hits and not top_replaced and toc_j >= thresholds.toc_jaccard_f1 and (
            rev_overlap is None or rev_overlap >= thresholds.revenue_table_overlap_f1
        ):
            confirms_stability = True
    else:
        observed["prior_artifact"] = False

    if f2_hits:
        triggered = "tier_3_regime_reset"
        evidence.extend(f"f2_phrase:{p}" for p in f2_hits)
    elif f1_hits:
        triggered = triggered or "tier_2_structural"
        evidence.extend(f"f1_phrase:{p}" for p in f1_hits)

    return (
        TriageSignal(
            dimension="pdf_structure_diff",
            status="evaluated",
            observed=observed,
            triggered_tier=triggered,
            reason=",".join(evidence) if evidence else ("zero_text_change" if zero_text_change else "routine_pdf"),
            evidence=tuple(evidence),
        ),
        negated,
        {
            "confirms_stability": confirms_stability,
            "zero_text_change": zero_text_change,
            "target_scanned": target_scanned,
        },
    )


def _evaluate_baseline_health(
    baseline: Mapping[str, Any] | None,
    *,
    thresholds: TriageThresholds,
) -> tuple[TriageSignal, str | None]:
    """Evaluate prior-year baseline existence and health."""
    if baseline is None:
        return (
            TriageSignal(
                dimension="baseline_health",
                status="evaluated",
                observed={"has_baseline": False},
                triggered_tier="initial",
                reason="missing_prior_baseline",
                evidence=("no_prior_profile",),
            ),
            "initial",
        )
    review_status = str(baseline.get("review_status") or "")
    core_complete = baseline.get("core_complete")
    open_core_gaps = int(baseline.get("open_core_gaps", 0) or 0)
    observed = {
        "has_baseline": True,
        "work_id": baseline.get("work_id"),
        "review_status": review_status or None,
        "core_complete": core_complete,
        "open_core_gaps": open_core_gaps,
    }
    if review_status not in _REVIEWED_STATUSES or core_complete is False:
        return (
            TriageSignal(
                dimension="baseline_health",
                status="evaluated",
                observed=observed,
                triggered_tier="tier_3_regime_reset",
                reason="unhealthy_prior_baseline",
                evidence=(f"review_status={review_status or 'none'}", f"core_complete={core_complete}"),
            ),
            "tier_3_regime_reset",
        )
    if open_core_gaps >= thresholds.open_core_gaps_f1:
        return (
            TriageSignal(
                dimension="baseline_health",
                status="evaluated",
                observed=observed,
                triggered_tier="tier_2_structural",
                reason="multiple_open_core_gaps",
                evidence=(f"open_core_gaps={open_core_gaps}",),
            ),
            None,
        )
    return (
        TriageSignal(
            dimension="baseline_health",
            status="evaluated",
            observed=observed,
            reason="healthy_baseline",
        ),
        None,
    )


class ChangeTriageEngine:
    """Deterministic, read-only, 0-LLM multi-source change triage radar."""

    def __init__(
        self,
        *,
        db_dir: str | Path | None = None,
        quotes_db: str | Path | None = None,
        research_db: str | Path | None = None,
        financials_db: str | Path | None = None,
        output_root: str | Path | None = None,
        thresholds: TriageThresholds | None = None,
        pdf_diff_mode: str = "cached_only",
        artifact_store: BusinessProfilePdfArtifactStore | None = None,
    ) -> None:
        if pdf_diff_mode not in {"cached_only", "parse_if_missing", "off"}:
            raise ValueError(f"Unsupported pdf_diff_mode: {pdf_diff_mode!r}")
        self.thresholds = thresholds or TriageThresholds()
        self.pdf_diff_mode = pdf_diff_mode
        self.output_root = Path(output_root) if output_root is not None else None
        self.quotes_db, self.research_db, self.financials_db = resolve_domain_db_paths(
            output_root,
            db_dir=db_dir,
            quotes_db=quotes_db,
            research_db=research_db,
            financials_db=financials_db,
        )
        self.artifact_store = artifact_store or BusinessProfilePdfArtifactStore()

    def _load_artifact(self, pdf_path: str | None, content_hash: str | None, asset_id: str | None) -> BusinessProfilePdfArtifact | None:
        if self.pdf_diff_mode == "off" or not pdf_path:
            return None
        path = Path(pdf_path)
        if not path.is_file():
            return None
        if content_hash:
            try:
                art_path = self.artifact_store.artifact_path(
                    path,
                    source_content_hash=content_hash,
                    extractor_version="pdfium_native",
                )
                if art_path.is_file():
                    return self.artifact_store.read_artifact(
                        art_path,
                        source_file_id=asset_id or content_hash,
                        source_pdf_path=str(path),
                        expected_content_hash=content_hash,
                    )
            except (OSError, ValueError):
                pass
        if self.pdf_diff_mode == "parse_if_missing":
            try:
                return BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native").extract_file(
                    path, source_file_id=asset_id or path.stem
                )
            except (OSError, ValueError):
                return None
        return None

    def _resolve_route(
        self,
        *,
        instrument_id: str,
        fiscal_year: int,
        prior_fiscal_year: int | None,
        is_st: bool,
        signals: tuple[TriageSignal, ...],
        force_lifecycle_only: bool,
        is_same_year_revision: bool,
        industry_changed: bool,
        control_changed: bool,
        has_rev_jump: bool,
        baseline_override: str | None,
        negated_hits: tuple[str, ...],
        pdf_meta: Mapping[str, Any],
    ) -> ChangeTriageReport:
        degraded = tuple(s.dimension for s in signals if s.status == "unavailable")
        sig_by_dim = {s.dimension: s for s in signals}
        reasons = tuple(s.reason for s in signals if s.triggered_tier is not None and s.reason)

        if force_lifecycle_only:
            change_tier, mode = "lifecycle_only", "L0"
        elif is_same_year_revision:
            change_tier = "tier_4_revision"
            pdf_sig = sig_by_dim["pdf_structure_diff"]
            if (
                pdf_sig.status == "evaluated"
                and pdf_meta.get("zero_text_change")
                and not pdf_meta.get("target_scanned")
            ):
                mode = "R0"
            elif pdf_sig.status == "evaluated" and pdf_sig.triggered_tier != "tier_3_regime_reset":
                mode = "R1"
            else:
                mode = "F1"
        elif baseline_override in {"initial", "tier_3_regime_reset"}:
            change_tier, mode = baseline_override, "F2"
        elif any(s.triggered_tier == "tier_3_regime_reset" for s in signals) or (
            control_changed and (industry_changed or has_rev_jump)
        ):
            change_tier, mode = "tier_3_regime_reset", "F2"
        elif any(s.triggered_tier == "tier_2_structural" for s in signals):
            change_tier, mode = "tier_2_structural", "F1"
        elif sig_by_dim["financial_mutations"].status == "unavailable":
            # Async financial-lag guard: never treat missing financials as calm without PDF proof.
            if sig_by_dim["pdf_structure_diff"].status == "evaluated" and pdf_meta.get("confirms_stability"):
                change_tier, mode = "tier_1_routine", "I1"
            else:
                change_tier, mode = "tier_2_structural", "F1"
                reasons = (*reasons, "async_financial_lag_without_pdf_stability_proof")
        else:
            change_tier, mode = "tier_1_routine", "I1"

        return ChangeTriageReport(
            instrument_id=instrument_id,
            fiscal_year=fiscal_year,
            prior_fiscal_year=prior_fiscal_year,
            policy_version=self.thresholds.policy_version,
            change_tier=change_tier,
            planned_update_mode=mode,
            is_st=is_st,
            degraded_dimensions=degraded,
            negated_boilerplate_hits=negated_hits,
            signals=signals,
            reasons=reasons,
            evidence_summary={
                s.dimension: list(s.evidence) for s in signals if s.evidence
            },
        )

    def triage_one(
        self,
        instrument_id: str,
        *,
        fiscal_year: int,
        prior_fiscal_year: int | None = None,
        master: Mapping[str, Any] | None = None,
        industry_history: Sequence[Mapping[str, Any]] = (),
        control_rows: Sequence[Mapping[str, Any]] = (),
        current_financial: Mapping[str, Any] | None = None,
        prior_financial: Mapping[str, Any] | None = None,
        target_report: Mapping[str, Any] | None = None,
        decisions: Sequence[Mapping[str, Any]] = (),
        notices: Sequence[Mapping[str, Any]] = (),
        existing_target_versions: set[str] | None = None,
        baseline: Mapping[str, Any] | None = None,
        target_artifact: BusinessProfilePdfArtifact | None = None,
        prior_artifact: BusinessProfilePdfArtifact | None = None,
        include_delisted_backfill: bool = False,
    ) -> ChangeTriageReport:
        """Evaluate all 6 dimensions deterministically from supplied or loaded inputs."""
        code = str(instrument_id).strip().upper()
        prior_fy = prior_fiscal_year if prior_fiscal_year is not None else fiscal_year - 1
        is_st = bool((master or {}).get("is_st")) or ("ST" in str((master or {}).get("name") or "").upper())
        is_delisted = bool(
            master
            and (
                master.get("delisted_date")
                or str(master.get("status") or "").lower() == "delisted"
                or int(master.get("is_active", 1)) == 0
            )
        )

        id_sig, ind_changed = _evaluate_identity_and_industry(
            code,
            master=master,
            industry_history=industry_history,
            prior_year=prior_fy,
            target_year=fiscal_year,
        )
        ctrl_sig, ctrl_changed = _evaluate_control_changes(
            control_rows, prior_year=prior_fy, target_year=fiscal_year
        )
        fin_sig, rev_jump = _evaluate_financial_mutations(
            current_row=current_financial,
            prior_row=prior_financial,
            thresholds=self.thresholds,
        )
        asset_sig, force_l0, is_rev = _evaluate_periodic_asset_events(
            target_report=target_report,
            decisions=decisions,
            notices=notices,
            existing_target_versions=existing_target_versions or set(),
            is_delisted=is_delisted,
            include_delisted_backfill=include_delisted_backfill,
        )
        pdf_sig, negated, pdf_meta = _evaluate_pdf_structure_diff(
            target_artifact=target_artifact,
            prior_artifact=prior_artifact,
            thresholds=self.thresholds,
        )
        base_sig, base_override = _evaluate_baseline_health(baseline, thresholds=self.thresholds)

        signals = (id_sig, ctrl_sig, fin_sig, asset_sig, pdf_sig, base_sig)
        return self._resolve_route(
            instrument_id=code,
            fiscal_year=fiscal_year,
            prior_fiscal_year=prior_fy,
            is_st=is_st,
            signals=signals,
            force_lifecycle_only=force_l0,
            is_same_year_revision=is_rev,
            industry_changed=ind_changed,
            control_changed=ctrl_changed,
            has_rev_jump=rev_jump,
            baseline_override=base_override,
            negated_hits=negated,
            pdf_meta=pdf_meta,
        )

    def triage_batch(
        self,
        instrument_ids: Sequence[str],
        *,
        fiscal_year: int,
        prior_fiscal_year: int | None = None,
        include_delisted_backfill: bool = False,
        baseline_map: Mapping[str, Mapping[str, Any]] | None = None,
        existing_target_versions_map: Mapping[str, set[str]] | None = None,
    ) -> list[ChangeTriageReport]:
        """Bulk-preload local SQLite tables (O(1) queries per 500 stocks) and triage."""
        unique_ids = list(
            dict.fromkeys(str(item).strip().upper() for item in instrument_ids if str(item).strip())
        )
        if not unique_ids:
            return []
        prior_fy = prior_fiscal_year if prior_fiscal_year is not None else fiscal_year - 1
        masters = self._bulk_load_masters(unique_ids)
        ind_hist, controls, reports, decisions, notices = self._bulk_load_research(
            unique_ids, fiscal_year=fiscal_year
        )
        fin_cur, fin_prior = self._bulk_load_financials(
            unique_ids, fiscal_year=fiscal_year, prior_fy=prior_fy
        )
        b_map = dict(baseline_map or {})
        ex_map = dict(existing_target_versions_map or {})
        if self.output_root is not None and not b_map:
            b_map, loaded_ex = self._bulk_load_index_baselines(
                unique_ids, fiscal_year=fiscal_year, prior_fy=prior_fy
            )
            for k, v in loaded_ex.items():
                ex_map.setdefault(k, set()).update(v)

        results: list[ChangeTriageReport] = []
        for code in unique_ids:
            target_rep = reports.get((code, fiscal_year))
            prior_rep = reports.get((code, prior_fy))
            t_art = (
                self._load_artifact(
                    target_rep.get("canonical_path") if target_rep else None,
                    target_rep.get("content_hash") if target_rep else None,
                    target_rep.get("asset_id") if target_rep else None,
                )
                if target_rep
                else None
            )
            p_art = (
                self._load_artifact(
                    prior_rep.get("canonical_path") if prior_rep else None,
                    prior_rep.get("content_hash") if prior_rep else None,
                    prior_rep.get("asset_id") if prior_rep else None,
                )
                if prior_rep
                else None
            )
            results.append(
                self.triage_one(
                    code,
                    fiscal_year=fiscal_year,
                    prior_fiscal_year=prior_fy,
                    master=masters.get(code),
                    industry_history=ind_hist.get(code, ()),
                    control_rows=controls.get(code, ()),
                    current_financial=fin_cur.get(code),
                    prior_financial=fin_prior.get(code),
                    target_report=target_rep,
                    decisions=decisions.get(code, ()),
                    notices=notices.get(code, ()),
                    existing_target_versions=ex_map.get(code),
                    baseline=b_map.get(code),
                    target_artifact=t_art,
                    prior_artifact=p_art,
                    include_delisted_backfill=include_delisted_backfill,
                )
            )
        return results

    def _bulk_load_masters(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        if self.quotes_db is None or not self.quotes_db.is_file():
            return {}
        out: dict[str, dict[str, Any]] = {}
        try:
            with contextlib.closing(_open_ro(self.quotes_db)) as conn:
                if not _table_exists(conn, "instruments"):
                    return {}
                for start in range(0, len(ids), _CHUNK_SIZE):
                    chunk = list(ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    sql = (
                        "SELECT instrument_id, name, is_active, is_st, status, listed_date, delisted_date"
                        f" FROM instruments WHERE instrument_id IN ({ph})"
                    )
                    for row in conn.execute(sql, chunk):
                        out[str(row["instrument_id"]).upper()] = dict(row)
        except sqlite3.Error as exc:
            logger.warning("change_triage quotes.db read failed: %s", exc)
        return out

    def _bulk_load_research(
        self, ids: Sequence[str], *, fiscal_year: int
    ) -> tuple[
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        dict[tuple[str, int], dict[str, Any]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
    ]:
        ind_hist: dict[str, list[dict[str, Any]]] = {}
        controls: dict[str, list[dict[str, Any]]] = {}
        reports: dict[tuple[str, int], dict[str, Any]] = {}
        decisions: dict[str, list[dict[str, Any]]] = {}
        notices: dict[str, list[dict[str, Any]]] = {}
        if self.research_db is None or not self.research_db.is_file():
            return ind_hist, controls, reports, decisions, notices
        try:
            with contextlib.closing(_open_ro(self.research_db)) as conn:
                for start in range(0, len(ids), _CHUNK_SIZE):
                    chunk = list(ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    if _table_exists(conn, "industry_classification_history"):
                        sql = (
                            "SELECT instrument_id, official_industry_code, official_start_date, official_update_time"
                            f" FROM industry_classification_history WHERE instrument_id IN ({ph})"
                        )
                        for row in conn.execute(sql, chunk):
                            ind_hist.setdefault(str(row["instrument_id"]).upper(), []).append(dict(row))
                    if _table_exists(conn, "shareholder_control_changes"):
                        sql = (
                            "SELECT instrument_id, change_date, actual_controller_name, direct_controller_name"
                            f" FROM shareholder_control_changes WHERE instrument_id IN ({ph})"
                        )
                        for row in conn.execute(sql, chunk):
                            controls.setdefault(str(row["instrument_id"]).upper(), []).append(dict(row))
                    if _table_exists(conn, "effective_annual_reports"):
                        has_blobs = _table_exists(conn, "official_document_blobs")
                        if has_blobs:
                            sql = (
                                "SELECT e.instrument_id, e.fiscal_year, e.asset_id, e.content_hash,"
                                " e.variant, e.decision_state, e.availability, b.canonical_path"
                                " FROM effective_annual_reports e"
                                " LEFT JOIN official_document_blobs b ON b.content_hash = e.content_hash"
                                " WHERE e.visibility_state = 'production'"
                                "   AND e.document_family = 'annual_report'"
                                "   AND e.is_full_report = 1"
                                f"   AND e.instrument_id IN ({ph})"
                                " ORDER BY e.fiscal_year DESC, e.published_at DESC"
                            )
                        else:
                            sql = (
                                "SELECT instrument_id, fiscal_year, asset_id, content_hash,"
                                " variant, decision_state, availability, NULL AS canonical_path"
                                " FROM effective_annual_reports"
                                " WHERE visibility_state = 'production'"
                                "   AND document_family = 'annual_report'"
                                "   AND is_full_report = 1"
                                f"   AND instrument_id IN ({ph})"
                                " ORDER BY fiscal_year DESC, published_at DESC"
                            )
                        for row in conn.execute(sql, chunk):
                            key = (str(row["instrument_id"]).upper(), int(row["fiscal_year"]))
                            if key not in reports:
                                reports[key] = dict(row)
                    if _table_exists(conn, "official_annual_report_decisions"):
                        dec_cols = {
                            str(r[1]) for r in conn.execute("PRAGMA table_info(official_annual_report_decisions)")
                        }
                        dec_order = (
                            "decision_sequence DESC, rowid DESC"
                            if "decision_sequence" in dec_cols
                            else "rowid DESC"
                        )
                        sql = (
                            "SELECT instrument_id, fiscal_year, decision_kind, decision_state"
                            " FROM official_annual_report_decisions"
                            f" WHERE fiscal_year = ? AND instrument_id IN ({ph})"
                            f" ORDER BY {dec_order}"
                        )
                        for row in conn.execute(sql, [fiscal_year, *chunk]):
                            decisions.setdefault(str(row["instrument_id"]).upper(), []).append(dict(row))
                    if _table_exists(conn, "official_announcements"):
                        sql = (
                            "SELECT instrument_id, title, published_at"
                            " FROM official_announcements"
                            f" WHERE instrument_id IN ({ph})"
                            "   AND (title LIKE '%更正公告%' OR title LIKE '%补充公告%')"
                        )
                        for row in conn.execute(sql, chunk):
                            title = str(row["title"] or "")
                            if _CORRECTION_NOTICE_RE.search(title) and f"{fiscal_year}" in title:
                                notices.setdefault(str(row["instrument_id"]).upper(), []).append(dict(row))
        except sqlite3.Error as exc:
            logger.warning("change_triage research.db read failed: %s", exc)
        return ind_hist, controls, reports, decisions, notices

    def _bulk_load_financials(
        self, ids: Sequence[str], *, fiscal_year: int, prior_fy: int
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        cur: dict[str, dict[str, Any]] = {}
        prev: dict[str, dict[str, Any]] = {}
        if self.financials_db is None or not self.financials_db.is_file():
            return cur, prev
        try:
            with contextlib.closing(_open_ro(self.financials_db)) as conn:
                if _table_exists(conn, "financial_pit_panel"):
                    for start in range(0, len(ids), _CHUNK_SIZE):
                        chunk = list(ids[start : start + _CHUNK_SIZE])
                        ph = ", ".join("?" for _ in chunk)
                        sql = (
                            "SELECT instrument_id, fiscal_year, revenue, gross_profit,"
                            " total_assets, intangible_assets, gross_margin, rev_yoy,"
                            " NULL AS facts_json"
                            " FROM financial_pit_panel"
                            " WHERE fiscal_quarter = 4 AND report_type = 'annual'"
                            "   AND fiscal_year IN (?, ?)"
                            f"   AND instrument_id IN ({ph})"
                        )
                        for row in conn.execute(sql, [fiscal_year, prior_fy, *chunk]):
                            code = str(row["instrument_id"]).upper()
                            fy = int(row["fiscal_year"])
                            if fy == fiscal_year:
                                cur[code] = dict(row)
                            elif fy == prior_fy:
                                prev[code] = dict(row)
                elif _table_exists(conn, "financial_core_facts_hot"):
                    for start in range(0, len(ids), _CHUNK_SIZE):
                        chunk = list(ids[start : start + _CHUNK_SIZE])
                        ph = ", ".join("?" for _ in chunk)
                        sql = (
                            "SELECT instrument_id, fiscal_year, revenue, gross_profit,"
                            " total_assets, intangible_assets, NULL AS gross_margin,"
                            " NULL AS rev_yoy, facts_json"
                            " FROM financial_core_facts_hot"
                            " WHERE fiscal_quarter = 4 AND report_type = 'annual'"
                            "   AND fiscal_year IN (?, ?)"
                            f"   AND instrument_id IN ({ph})"
                        )
                        for row in conn.execute(sql, [fiscal_year, prior_fy, *chunk]):
                            code = str(row["instrument_id"]).upper()
                            fy = int(row["fiscal_year"])
                            if fy == fiscal_year:
                                cur[code] = dict(row)
                            elif fy == prior_fy:
                                prev[code] = dict(row)
        except sqlite3.Error as exc:
            logger.warning("change_triage financials.db read failed: %s", exc)
        return cur, prev

    def _bulk_load_index_baselines(
        self, ids: Sequence[str], *, fiscal_year: int, prior_fy: int
    ) -> tuple[dict[str, dict[str, Any]], dict[str, set[str]]]:
        baselines: dict[str, dict[str, Any]] = {}
        existing_target: dict[str, set[str]] = {}
        if self.output_root is None:
            return baselines, existing_target
        from .read_index import _CompanyProfileReadIndex, _parse_record_file

        idx = _CompanyProfileReadIndex(self.output_root, research_db=self.research_db)
        synced, _ = idx.sync_with_details()
        if synced and idx.db_path.is_file():
            try:
                with contextlib.closing(_open_ro(idx.db_path)) as conn:
                    if not _table_exists(conn, "record_files"):
                        return baselines, existing_target
                    for start in range(0, len(ids), _CHUNK_SIZE):
                        chunk = list(ids[start : start + _CHUNK_SIZE])
                        ph = ", ".join("?" for _ in chunk)
                        sql = (
                            "SELECT instrument_id, fiscal_year, work_id, document_version,"
                            " review_status, is_enrichment, is_review_recovery"
                            " FROM record_files"
                            " WHERE parse_status = 'valid_header'"
                            f"   AND instrument_id IN ({ph})"
                            " ORDER BY fiscal_year DESC,"
                            "   CASE WHEN review_status IN ('completed', 'completed_with_open_findings') THEN 2"
                            "        WHEN review_status IS NOT NULL THEN 1 ELSE 0 END DESC,"
                            "   is_review_recovery DESC, is_enrichment ASC, mtime_ns DESC, filename DESC"
                        )
                        for row in conn.execute(sql, chunk):
                            code = str(row["instrument_id"]).upper()
                            fy = row["fiscal_year"]
                            ver = str(row["document_version"] or "")
                            if fy == fiscal_year and ver and row["review_status"] in _REVIEWED_STATUSES:
                                existing_target.setdefault(code, set()).add(ver)
                            if fy == prior_fy and not row["is_enrichment"] and code not in baselines:
                                baselines[code] = {
                                    "work_id": row["work_id"],
                                    "review_status": row["review_status"],
                                    "core_complete": True,
                                    "open_core_gaps": 0,
                                }
                return baselines, existing_target
            except sqlite3.Error as exc:
                logger.warning("change_triage read index baseline lookup failed: %s", exc)

        # Direct fallback when read index is absent/read-only.
        wanted = set(ids)
        rows: list[tuple[Any, ...]] = []
        if idx.namespace_root.is_dir():
            for path in sorted(idx.namespace_root.glob("*.json")):
                with contextlib.suppress(OSError):
                    st = path.stat()
                    parsed = _parse_record_file(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
                    if parsed is not None and parsed[5] == "valid_header" and str(parsed[8] or "").upper() in wanted:
                        rows.append(parsed)
        rows.sort(
            key=lambda r: (
                int(r[11] or 0),
                2 if r[14] in _REVIEWED_STATUSES else 1 if r[14] is not None else 0,
                int(r[16] or 0),
                -int(r[15] or 0),
                int(r[2] or 0),
                str(r[0]),
            ),
            reverse=True,
        )
        for row in rows:
            code = str(row[8]).upper()
            fy = row[11]
            ver = str(row[13] or "")
            if fy == fiscal_year and ver and row[14] in _REVIEWED_STATUSES:
                existing_target.setdefault(code, set()).add(ver)
            if fy == prior_fy and not row[15] and code not in baselines:
                baselines[code] = {
                    "work_id": row[7],
                    "review_status": row[14],
                    "core_complete": True,
                    "open_core_gaps": 0,
                }
        return baselines, existing_target


def summarize_triage_reports(reports: Sequence[ChangeTriageReport]) -> dict[str, Any]:
    """Aggregate deterministic mode/tier/ST/degradation distributions for reporting."""
    mode_order = ("R0", "R1", "I1", "F1", "F2", "L0")
    by_mode_counts = Counter(r.planned_update_mode for r in reports)
    by_tier_counts = Counter(r.change_tier for r in reports)
    samples: dict[str, list[str]] = {}
    for rep in reports:
        bucket = samples.setdefault(rep.planned_update_mode, [])
        if len(bucket) < 5:
            bucket.append(rep.instrument_id)
    st_count = sum(1 for r in reports if r.is_st)
    return {
        "policy_version": TRIAGE_POLICY_VERSION,
        "total_evaluated": len(reports),
        "by_mode": {m: int(by_mode_counts.get(m, 0)) for m in mode_order},
        "by_tier": dict(sorted(by_tier_counts.items())),
        "non_st_count": len(reports) - st_count,
        "st_count": st_count,
        "degraded_financial_count": sum(
            1 for r in reports if "financial_mutations" in r.degraded_dimensions
        ),
        "negated_boilerplate_total": sum(len(r.negated_boilerplate_hits) for r in reports),
        "sample_by_mode": samples,
    }


def run_batch_triage(
    instrument_ids: Sequence[str],
    *,
    fiscal_year: int,
    db_dir: str | Path = "data",
    output_root: str | Path | None = None,
    include_delisted_backfill: bool = False,
    pdf_diff_mode: str = "cached_only",
    thresholds: TriageThresholds | None = None,
) -> tuple[list[ChangeTriageReport], dict[str, Any]]:
    """Convenience entry for ``batch_runner`` ``update_strategy='triage_only'``."""
    engine = ChangeTriageEngine(
        db_dir=db_dir,
        output_root=output_root,
        thresholds=thresholds,
        pdf_diff_mode=pdf_diff_mode,
    )
    reports = engine.triage_batch(
        instrument_ids,
        fiscal_year=fiscal_year,
        include_delisted_backfill=include_delisted_backfill,
    )
    return reports, summarize_triage_reports(reports)


def format_triage_summary_lines(snapshot: Mapping[str, Any]) -> list[str]:
    """Render Telegram legacy-Markdown-safe lines for a ``triage_summary`` block."""
    triage = snapshot.get("triage_summary")
    if not isinstance(triage, Mapping):
        return []
    by_mode = triage.get("by_mode") if isinstance(triage.get("by_mode"), Mapping) else {}
    policy = triage.get("policy_version") or TRIAGE_POLICY_VERSION
    evaluated = int(triage.get("total_evaluated", 0) or 0)
    degraded = int(triage.get("degraded_financial_count", 0) or 0)
    negated = int(triage.get("negated_boilerplate_total", 0) or 0)
    non_st = int(triage.get("non_st_count", 0) or 0)
    st_cnt = int(triage.get("st_count", 0) or 0)
    lines = [
        f"分诊 (`{policy}` | 0 LLM): 评估 `{evaluated}` (非ST `{non_st}` / `ST/*ST` `{st_cnt}`)",
        (
            f"路由: `R0={int(by_mode.get('R0', 0))}` | `R1={int(by_mode.get('R1', 0))}` | "
            f"`I1={int(by_mode.get('I1', 0))}` | `F1={int(by_mode.get('F1', 0))}` | "
            f"`F2={int(by_mode.get('F2', 0))}` | `L0={int(by_mode.get('L0', 0))}`"
        ),
        f"降级/排误: `financial_lag={degraded}` | `negated_boilerplate={negated}`",
    ]
    return lines
