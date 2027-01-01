"""PDF-native S5d audit opinion extraction and BusinessRegime transition-year metadata.

Extracts standard and non-standard audit opinions directly from annual report
PDF text with CSRC checkbox negation guards (ignoring boilerplate rows such as
``非标准审计报告的说明 □适用 ☑不适用``), and constructs typed
``BusinessRegimeMetadata`` for Mode F2 restructuring/backdoor transitions.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

AuditOpinionType = Literal[
    "unqualified",
    "unqualified_with_emphasis",
    "unqualified_with_going_concern",
    "qualified",
    "adverse",
    "disclaimer",
    "unknown",
]

RegimeTransitionType = Literal[
    "initial",
    "major_asset_restructuring",
    "backdoor_listing",
    "business_model_reset",
    "asset_swap",
]

_AFFIRM_BOX_RE = re.compile(r"[☑√✓■●]\s*适用")
_NEGATE_BOX_RE = re.compile(r"[☑√✓■●]\s*不适用")
_UNCHECKED_NOT_APP_RE = re.compile(r"[□○☐]\s*不适用")
_EXPLICIT_NEG_PHRASE_RE = re.compile(
    r"(?:报告期内无|报告期内未发生|无非标准审计意见|不存在非标准审计|不适用)"
)
_BOILERPLATE_PROMPT_RE = re.compile(
    r"(?:非标准审计(?:报告|意见)(?:的说明|提示)?|会计师事务所出具非标准)"
)
_AUDIT_SECTION_TITLE_RE = re.compile(r"审计报告")
_GOING_CONCERN_RE = re.compile(
    r"与?持续经营(?:相关的|能力存在)?重大不确定性"
)
_EMPHASIS_RE = re.compile(r"强调事项段|强调事项")
_DISCLAIMER_RE = re.compile(r"无法表示意见")
_ADVERSE_RE = re.compile(r"否定意见")
_QUALIFIED_RE = re.compile(r"(?<!无)保留意见")
_STD_UNQUALIFIED_RE = re.compile(r"标准无保留意见|无保留意见")

_WARNING_OPINION_TYPES = frozenset(
    {"disclaimer", "adverse", "qualified", "unqualified_with_going_concern"}
)
_DISCLAIMER_CAUTION_TYPES = frozenset({"disclaimer", "adverse"})

_RESTRUCTURING_TRANSITION_MARKERS = (
    ("backdoor_listing", ("借壳上市", "反向收购", "重组上市")),
    ("asset_swap", ("重大资产置换",)),
    ("major_asset_restructuring", ("重大资产重组", "发行股份购买资产", "资产注入")),
)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AuditOpinionMetadata(_Model):
    """Typed S5d audit opinion extracted from annual report PDF pages."""

    opinion_type: AuditOpinionType = "unknown"
    source_reliability_warning: bool = False
    audit_disclaimer_caution: bool = False
    evidence_page: int | None = None
    excerpt: str | None = None
    extraction_method: str = "pdf_text_audit_opinion.v1"


class BusinessRegimeMetadata(_Model):
    """Typed BusinessRegime record for Mode F2 restructuring & transition-year tracking."""

    regime_id: str = Field(min_length=1)
    predecessor_regime_id: str | None = None
    regime_transition_type: RegimeTransitionType = "initial"
    effective_date: str | None = None
    knowledge_time: str | None = None
    is_transition_year: bool = False
    transition_year_warning: str | None = None
    comparison_basis: str = "statutory_consolidated"


def _page_no(page: Mapping[str, Any]) -> int:
    return int(page.get("page", page.get("page_number", 0)))


def _is_negated_boilerplate_line(line: str, match_start: int, match_end: int) -> bool:
    """Return True when a CSRC checkbox or negation clause suppresses the line/hit."""
    text = line.strip()
    if not text:
        return True
    tail = text[match_start : min(len(text), match_end + 36)]
    same_line_after = text[match_end : min(len(text), match_end + 36)]
    if _AFFIRM_BOX_RE.search(tail) or _AFFIRM_BOX_RE.search(text):
        if not _NEGATE_BOX_RE.search(same_line_after):
            return False
    if _NEGATE_BOX_RE.search(text):
        return True
    cleaned = _UNCHECKED_NOT_APP_RE.sub("", text)
    if _BOILERPLATE_PROMPT_RE.search(cleaned):
        after_prompt = _BOILERPLATE_PROMPT_RE.split(cleaned, maxsplit=1)[-1]
        if _EXPLICIT_NEG_PHRASE_RE.search(after_prompt) or after_prompt.strip("：: \t。") in {"无", "暂无", ""}:
            return True
    return False


_INTERNAL_CONTROL_MARKERS = (
    "内控审计报告", "内部控制审计报告", "内部控制情况",
    "内部控制评价", "内控评价报告", "内部控制非标准审计意见",
)
_NON_FIN_AUDIT_PAGE_RE = re.compile(
    r"(?:内部控制评价报告|内部控制审计报告|内控评价报告|内控审计报告"
    r"|内部控制非标准审计意见|非标意见所涉事项|影响消除)"
)
_UNCHECKED_OPTION_PREFIX_RE = re.compile(r"[□○☐]\s*(?:带有?|含|与)?$")
_PRIOR_YEAR_ELIM_MARKERS = ("影响消除", "已消除", "非标意见所涉事项")
_PRIOR_YEAR_RETRO_RE = re.compile(r"(?:上年度|往年)")
_CURRENT_PERIOD_RE = re.compile(r"(?:本年度|本报告期|本期)")
_STANDALONE_AUDIT_HEADING_RE = re.compile(r"^(?:[一二三四五六七八九十]+[、\.．\s]*)?审计报告$")
_AUDIT_TYPE_TABLE_RE = re.compile(r"审计意见类型")


def _compact_ws(text: str) -> str:
    return re.sub(r"\s+", "", text or "")


def _is_non_financial_audit_page(text: str) -> bool:
    return bool(_NON_FIN_AUDIT_PAGE_RE.search(_compact_ws(text)))


def _select_candidate_pages(
    pages: Sequence[Mapping[str, Any]],
    sections: Sequence[Any] | None = None,
) -> list[Mapping[str, Any]]:
    """Select ONLY authoritative zones: financial ``一、审计报告`` & ``重要提示`` (p1-p5)."""
    by_no = {_page_no(p): p for p in pages if _page_no(p) > 0}
    ordered = [pno for pno in sorted(by_no) if pno <= 5]  # Zone B: 重要提示
    if sections:  # Zone A via section index (skip 内部控制/内控)
        for sec in sections:
            get = (lambda k, d=None: sec.get(k, d)) if isinstance(sec, Mapping) else (lambda k, d=None: getattr(sec, k, d))
            title = " / ".join(str(x) for x in (get("section_path") or ()))
            if "内部控制" in title or "内控" in title or not _AUDIT_SECTION_TITLE_RE.search(title):
                continue
            start, end = int(get("start_page", 0) or 0), int(get("end_page", 0) or 0)
            for pno in range(start, min(end, start + 3) + 1):
                if pno in by_no and pno not in ordered and (
                    pno <= 5 or not _is_non_financial_audit_page(str(by_no[pno].get("text") or ""))
                ):
                    ordered.append(pno)
    for pno in sorted(by_no):  # Zone A via text markers
        if pno in ordered:
            continue
        txt = str(by_no[pno].get("text") or "")
        if not txt or _is_non_financial_audit_page(txt):
            continue
        if _AUDIT_TYPE_TABLE_RE.search(_compact_ws(txt)) or any(
            _STANDALONE_AUDIT_HEADING_RE.match(ln.strip()) for ln in txt.splitlines()
        ):
            ordered.append(pno)
    return [by_no[pno] for pno in ordered]


def _make_excerpt(line: str, max_len: int = 160) -> str:
    compact = re.sub(r"\s+", " ", line).strip()
    return compact[:max_len]


_CHECKBOX_CHAR_RE = re.compile(r"[□☑√✓○■●☐]")
_SENTENCE_END_RE = re.compile(r"[。！？；：]$")
_ITEM_START_RE = re.compile(r"^(?:[一二三四五六七八九十]+[、\.．\s]|\d+[、\.．\s]|[（(][一二三四五六七八九十\d]+[）)]|[□☑√✓○■●☐])")
_CLAUSE_SPLIT_RE = re.compile(r"(?<=[。！？；])")


def _build_logical_clauses(text: str) -> list[str]:
    """Merge PDF hard-wrapped Chinese lines into paragraphs, then split into independent clauses."""
    paragraphs: list[str] = []
    buf = ""
    for raw_line in (text or "").splitlines():
        line = raw_line.strip()
        if not line:
            if buf:
                paragraphs.append(buf)
                buf = ""
            continue
        if not buf:
            buf = line
            continue
        # Do not merge across checkbox rows, sentence endings, or numbered/itemized starts.
        if (
            _CHECKBOX_CHAR_RE.search(buf)
            or _SENTENCE_END_RE.search(buf)
            or _ITEM_START_RE.match(line)
        ):
            paragraphs.append(buf)
            buf = line
        else:
            # Join wrapped Chinese lines without inserting artificial spaces mid-word.
            buf = f"{buf}{line}"
    if buf:
        paragraphs.append(buf)

    clauses: list[str] = []
    for para in paragraphs:
        for part in _CLAUSE_SPLIT_RE.split(para):
            cleaned = part.strip()
            if cleaned:
                clauses.append(cleaned)
    return clauses


def extract_audit_opinion_from_pages(
    pages: Sequence[Mapping[str, Any]],
    *,
    sections: Sequence[Any] | None = None,
) -> AuditOpinionMetadata:
    """Classify the S5d audit opinion from annual report PDF pages (0 LLM).

    Priority: ``disclaimer > adverse > qualified > unqualified_with_going_concern
    > unqualified_with_emphasis > unqualified > unknown``.
    """
    candidates = _select_candidate_pages(pages, sections=sections)
    if not candidates:
        return AuditOpinionMetadata()

    hits: dict[str, tuple[int, str]] = {}
    for page in candidates:
        pno = _page_no(page)
        text = str(page.get("text") or "")
        if not text:
            continue
        for stripped in _build_logical_clauses(text):
            if not stripped:
                continue
            # Never confuse internal-control audit opinions or prior-year elimination notes with current financial opinions.
            if any(mk in stripped for mk in _INTERNAL_CONTROL_MARKERS):
                continue
            if any(mk in stripped for mk in _PRIOR_YEAR_ELIM_MARKERS):
                continue
            if _PRIOR_YEAR_RETRO_RE.search(stripped) and not _CURRENT_PERIOD_RE.search(stripped):
                continue
            # Check non-standard categories first, applying boilerplate negation guard.
            for label, regex in (
                ("disclaimer", _DISCLAIMER_RE),
                ("adverse", _ADVERSE_RE),
                ("qualified", _QUALIFIED_RE),
            ):
                m = regex.search(stripped)
                if not m:
                    continue
                if _is_negated_boilerplate_line(stripped, m.start(), m.end()):
                    continue
                if _UNCHECKED_OPTION_PREFIX_RE.search(stripped[: m.start()]):
                    continue
                # Guard against generic prompt lines listing all possible opinion types.
                if "意见类型" in stripped and stripped.count("、") >= 2:
                    continue
                if "无法表示意见" in stripped and "否定意见" in stripped and "保留意见" in stripped:
                    continue
                hits.setdefault(label, (pno, _make_excerpt(stripped)))

            m_gc = _GOING_CONCERN_RE.search(stripped)
            if (
                m_gc
                and not _is_negated_boilerplate_line(stripped, m_gc.start(), m_gc.end())
                and not _UNCHECKED_OPTION_PREFIX_RE.search(stripped[: m_gc.start()])
            ):
                hits.setdefault("going_concern", (pno, _make_excerpt(stripped)))

            m_emp = _EMPHASIS_RE.search(stripped)
            if (
                m_emp
                and not _is_negated_boilerplate_line(stripped, m_emp.start(), m_emp.end())
                and not _UNCHECKED_OPTION_PREFIX_RE.search(stripped[: m_emp.start()])
            ):
                if not ("不适用" in stripped and not _AFFIRM_BOX_RE.search(stripped)):
                    hits.setdefault("emphasis", (pno, _make_excerpt(stripped)))

            m_unq = _STD_UNQUALIFIED_RE.search(stripped)
            if m_unq and not _UNCHECKED_OPTION_PREFIX_RE.search(stripped[: m_unq.start()]):
                hits.setdefault("unqualified", (pno, _make_excerpt(stripped)))

    if "disclaimer" in hits:
        op_type: AuditOpinionType = "disclaimer"
        pno, exc = hits["disclaimer"]
    elif "adverse" in hits:
        op_type = "adverse"
        pno, exc = hits["adverse"]
    elif "qualified" in hits:
        op_type = "qualified"
        pno, exc = hits["qualified"]
    elif "going_concern" in hits and "unqualified" in hits:
        op_type = "unqualified_with_going_concern"
        pno, exc = hits["going_concern"]
    elif "going_concern" in hits:
        op_type = "unqualified_with_going_concern"
        pno, exc = hits["going_concern"]
    elif "emphasis" in hits and "unqualified" in hits:
        op_type = "unqualified_with_emphasis"
        pno, exc = hits["emphasis"]
    elif "unqualified" in hits:
        op_type = "unqualified"
        pno, exc = hits["unqualified"]
    else:
        return AuditOpinionMetadata()

    return AuditOpinionMetadata(
        opinion_type=op_type,
        source_reliability_warning=op_type in _WARNING_OPINION_TYPES,
        audit_disclaimer_caution=op_type in _DISCLAIMER_CAUTION_TYPES,
        evidence_page=pno,
        excerpt=exc,
    )


def detect_restructuring_transition_year(
    *,
    fiscal_year: int,
    closing_date: str | None = None,
    titles: Sequence[str] = (),
    restructuring_announced: bool = False,
) -> tuple[bool, RegimeTransitionType | None]:
    """Detect whether ``fiscal_year`` is a mid-year restructuring transition year."""
    detected_type: RegimeTransitionType | None = None
    for raw_title in titles:
        text = str(raw_title or "")
        if _NEGATE_BOX_RE.search(text) or ("不适用" in text and not _AFFIRM_BOX_RE.search(text)):
            continue
        for ttype, markers in _RESTRUCTURING_TRANSITION_MARKERS:
            if any(marker in text for marker in markers):
                detected_type = ttype  # type: ignore[assignment]
                break
        if detected_type is not None:
            break
    if detected_type is None and restructuring_announced:
        detected_type = "major_asset_restructuring"

    is_mid_year = False
    if closing_date and len(closing_date) >= 10:
        fy_prefix = f"{int(fiscal_year)}"
        if closing_date.startswith(fy_prefix) and not closing_date.startswith(f"{fy_prefix}-01-01"):
            is_mid_year = True
    is_transition = detected_type is not None and (is_mid_year or closing_date is None)
    return is_transition, detected_type


def build_regime_metadata(
    instrument_id: str,
    fiscal_year: int,
    *,
    predecessor_regime_id: str | None = None,
    regime_transition_type: RegimeTransitionType = "initial",
    effective_date: str | None = None,
    knowledge_time: str | None = None,
    is_transition_year: bool = False,
    closing_date: str | None = None,
) -> BusinessRegimeMetadata:
    """Mint a deterministic ``BusinessRegimeMetadata`` record for F2/initial regimes."""
    inst = str(instrument_id).strip().upper()
    seed = f"{inst}|{int(fiscal_year)}|{regime_transition_type}|{effective_date or ''}|{predecessor_regime_id or ''}"
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]
    regime_id = f"regime-{int(fiscal_year)}-{digest}"
    known_at = knowledge_time or datetime.now(timezone.utc).isoformat()

    if is_transition_year:
        basis = "dual_basis_statutory_and_ongoing_post_restructuring"
        close_note = f"（交割日：{closing_date}）" if closing_date else ""
        warning = (
            f"FY{int(fiscal_year)} 为重组过渡年{close_note}："
            "法定合并报表收入结构与重组后持续经营业务结构须双口径分离展示，禁止直接做跨年同比混比。"
        )
    else:
        basis = "statutory_consolidated"
        warning = None

    return BusinessRegimeMetadata(
        regime_id=regime_id,
        predecessor_regime_id=predecessor_regime_id,
        regime_transition_type=regime_transition_type,
        effective_date=effective_date or closing_date,
        knowledge_time=known_at,
        is_transition_year=is_transition_year,
        transition_year_warning=warning,
        comparison_basis=basis,
    )
