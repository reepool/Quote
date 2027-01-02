"""Local-first annual-report PDF regulatory metric extractor for banks and insurers."""

from __future__ import annotations

import io
import logging
import math
import re
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from research.providers.base import FinancialNumericFactSnapshot

LOGGER = logging.getLogger(__name__)

BANK_REGULATORY_STATEMENT_FAMILY = "bank_regulatory"
INSURANCE_REGULATORY_STATEMENT_FAMILY = "insurance_regulatory"
BANK_REGULATORY_SOURCE_PROFILE = "bank_annual_report_regulatory_pdf"
INSURANCE_REGULATORY_SOURCE_PROFILE = "insurance_annual_report_regulatory_pdf"
REGULATORY_PARSER_VERSION = "financial_regulatory_pdf.v1"

BANK_REGULATORY_CANONICAL_FACTS: Tuple[str, ...] = (
    "cet1_ratio",
    "tier1_capital_ratio",
    "capital_adequacy_ratio",
    "npl_ratio",
    "provision_coverage_ratio",
    "net_interest_margin",
    "cost_to_income_ratio",
)

INSURANCE_REGULATORY_CANONICAL_FACTS: Tuple[str, ...] = (
    "embedded_value",
    "new_business_value",
    "nbv_margin",
    "comprehensive_solvency_ratio",
    "core_solvency_ratio",
    "combined_ratio",
)

ALL_REGULATORY_CANONICAL_FACTS: Tuple[str, ...] = (
    *BANK_REGULATORY_CANONICAL_FACTS,
    *INSURANCE_REGULATORY_CANONICAL_FACTS,
)


@dataclass(frozen=True)
class RegulatoryMetricHit:
    """Single extracted regulatory indicator with page/snippet lineage."""

    canonical_fact_name: str
    value: float
    raw_value: float
    raw_unit: str
    canonical_unit: str
    page_number: int
    snippet: str
    statement_family: str
    source_profile: str
    plausibility_ok: bool = True


_UNIT_MULTIPLIERS: Dict[str, float] = {
    "万亿元": 1e12,
    "万亿": 1e12,
    "亿元": 1e8,
    "亿": 1e8,
    "百万元": 1e6,
    "百万": 1e6,
    "万元": 1e4,
    "万": 1e4,
    "元": 1.0,
}

# (canonical_name, label_regex, kind: 'ratio'|'monetary', min_bound, max_bound)
_BANK_SPECS: Tuple[Tuple[str, str, str, float, float], ...] = (
    ("cet1_ratio", r"核心一级资本充足率", "ratio", 0.03, 0.40),
    ("tier1_capital_ratio", r"(?<!核心)一级资本充足率", "ratio", 0.04, 0.45),
    ("capital_adequacy_ratio", r"(?<!核心)(?<!一级)资本充足率", "ratio", 0.05, 0.50),
    ("npl_ratio", r"不良贷款率", "ratio", 0.0, 0.25),
    ("provision_coverage_ratio", r"拨备覆盖率", "ratio", 0.50, 15.0),
    ("net_interest_margin", r"(?:净息差|净利息收益率)", "ratio", 0.0, 0.15),
    ("cost_to_income_ratio", r"成本收入比", "ratio", 0.05, 1.20),
)

_INSURANCE_SPECS: Tuple[Tuple[str, str, str, float, float], ...] = (
    ("embedded_value", r"内含价值", "monetary", 1e6, 1e14),
    ("new_business_value", r"(?:一年)?新业务价值(?!率)", "monetary", 0.0, 1e13),
    ("nbv_margin", r"新业务价值率", "ratio", 0.0, 1.50),
    ("comprehensive_solvency_ratio", r"综合偿付能力充足率", "ratio", 0.50, 10.0),
    ("core_solvency_ratio", r"核心偿付能力充足率", "ratio", 0.30, 10.0),
    ("combined_ratio", r"综合成本率", "ratio", 0.40, 1.80),
)


def _extract_pages_with_pypdfium2(
    source: str | bytes,
    *,
    source_label: str,
) -> List[Tuple[int, str]]:
    """Extract (1-based page_number, text) tuples via lazy pypdfium2."""
    import pypdfium2 as pdfium

    doc = pdfium.PdfDocument(source)
    pages: List[Tuple[int, str]] = []
    try:
        for idx in range(len(doc)):
            page = None
            textpage = None
            try:
                page = doc[idx]
                textpage = page.get_textpage()
                text = textpage.get_text_range() or ""
            except Exception as exc:  # pragma: no cover - defensive PDF page decode
                LOGGER.warning(
                    "Skipping unreadable PDF page %s in %s (pypdfium2): %s",
                    idx + 1,
                    source_label,
                    exc,
                )
                text = ""
            finally:
                if textpage is not None:
                    textpage.close()
                if page is not None:
                    page.close()
            pages.append((idx + 1, text))
    finally:
        doc.close()
    return pages


def extract_pages_from_pdf(pdf_path: Path | str) -> List[Tuple[int, str]]:
    """Extract (1-based page_number, text) tuples from a local PDF (pypdfium2 first, pypdf fallback)."""
    path = Path(pdf_path)
    if not path.is_file():
        raise FileNotFoundError(f"PDF file not found: {path}")
    try:
        return _extract_pages_with_pypdfium2(str(path), source_label=str(path))
    except ImportError:
        pass
    except Exception as exc:
        LOGGER.warning("pypdfium2 failed for %s (%s); falling back to pypdf", path, exc)

    from pypdf import PdfReader

    reader = PdfReader(str(path))
    pages: List[Tuple[int, str]] = []
    for idx, page in enumerate(reader.pages, start=1):
        try:
            text = page.extract_text() or ""
        except Exception as exc:  # pragma: no cover - defensive PDF page decode
            LOGGER.warning("Skipping unreadable PDF page %s in %s: %s", idx, path, exc)
            text = ""
        pages.append((idx, text))
    return pages


def extract_pages_from_pdf_bytes(
    pdf_bytes: bytes,
    *,
    source_label: str = "memory.pdf",
) -> List[Tuple[int, str]]:
    """Extract (1-based page_number, text) tuples from in-memory PDF bytes (pypdfium2 first, pypdf fallback)."""
    if not pdf_bytes:
        return []
    try:
        return _extract_pages_with_pypdfium2(pdf_bytes, source_label=source_label)
    except ImportError:
        pass
    except Exception as exc:
        LOGGER.warning("pypdfium2 failed for %s (%s); falling back to pypdf", source_label, exc)

    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(pdf_bytes))
    pages: List[Tuple[int, str]] = []
    for idx, page in enumerate(reader.pages, start=1):
        try:
            text = page.extract_text() or ""
        except Exception as exc:  # pragma: no cover - defensive PDF page decode
            LOGGER.warning(
                "Skipping unreadable PDF page %s in %s: %s", idx, source_label, exc
            )
            text = ""
        pages.append((idx, text))
    return pages


def _parse_number(raw: str) -> Optional[float]:
    cleaned = raw.replace(",", "").replace("，", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


_REGULATORY_BOILERPLATE: Tuple[str, ...] = (
    "最低监管要求",
    "监管要求",
    "监管标准",
    "监管底线",
    "不得低于",
    "不低于",
    "最低要求",
)

_INLINE_CONNECTOR = r"([^0-9\-\n。；;]{0,25}(?:\n[ \t]*[^0-9\-\n。；;]{0,10})?)"
_MONETARY_INLINE_UNITS = r"(万亿元|亿元|百万元|万元|元|亿|万)"
_FROM_TO_RATIO_TAIL = re.compile(
    r"\s*(?:下降|上升|降低|提高|减少|增加|回落|回升|变动|收窄|扩大|下降了|上升了)?\s*(?:至|到)\s*([\d,]+\.?\d*)\s*(%)"
)
_FROM_TO_MONETARY_TAIL = re.compile(
    r"\s*(?:下降|上升|降低|提高|减少|增加|回落|回升|变动|增长)?\s*(?:至|到)\s*([\d,]+\.?\d*)\s*(万亿元|亿元|百万元|万元|元|亿|万)"
)


def _normalize_page_text(text: str) -> str:
    """Normalize line endings, full-width spaces, and intra-number spaces."""
    normalized = text.replace("\r\n", "\n").replace("\r", "\n").replace("\u3000", " ")
    normalized = re.sub(r"(\d)\s*([.,])\s*(\d)", r"\1\2\3", normalized)
    normalized = re.sub(r"(\d)\s*([.,])\s*(\d)", r"\1\2\3", normalized)
    return normalized


def _detect_page_percentage_unit(normalized_text: str) -> bool:
    """Return True when a page declares percentage units for table rows."""
    return bool(
        re.search(r"单位\s*[：:\s]*%|百分比|[（(]\s*%\s*[）)]", normalized_text)
    )


def _is_boilerplate_match(normalized_text: str, gap: str, span: Tuple[int, int]) -> bool:
    if any(tok in gap for tok in _REGULATORY_BOILERPLATE):
        return True
    ctx_start = max(0, span[0] - 12)
    ctx_end = min(len(normalized_text), span[1] + 16)
    window = normalized_text[ctx_start:ctx_end]
    return any(tok in window for tok in _REGULATORY_BOILERPLATE)


def _is_paired_respectively(normalized_text: str, gap: str, start: int) -> bool:
    if "分别为" not in gap:
        return False
    pre_label = normalized_text[max(0, start - 16) : start]
    return bool(re.search(r"[和及]\s*$", pre_label))


def _is_inverted_kpi_tile(normalized_text: str, gap: str, start: int) -> bool:
    """Reject value-above-label KPI cards such as '1,467,876\\n百万元\\n内含价值\\n387,694\\n百万元'."""
    if "\n" not in gap or gap.strip():
        return False
    prefix = normalized_text[max(0, start - 20) : start]
    return bool(re.search(r"(?:万亿元|亿元|百万元|万元|元|亿|万|%)\s*\n\s*$", prefix))


def _detect_page_monetary_unit(normalized_text: str) -> Optional[str]:
    """Detect declared table/page monetary unit such as '单位：百万元' or '（人民币百万元）'."""
    for pat in (
        r"单位\s*[：:\s]*(?:人民币)?\s*(万亿元|亿元|百万元|万元)",
        r"[（(]\s*(?:人民币\s*)?(万亿元|亿元|百万元|万元)\s*[）)]",
    ):
        match = re.search(pat, normalized_text)
        if match:
            return match.group(1).strip()
    return None


def _build_hit(
    *,
    name: str,
    raw_num: float,
    raw_unit: str,
    kind: str,
    lo: float,
    hi: float,
    page_num: int,
    normalized_text: str,
    span: Tuple[int, int],
    statement_family: str,
    source_profile: str,
) -> Optional[RegulatoryMetricHit]:
    if kind == "ratio":
        norm_val = raw_num / 100.0
        canonical_unit = "ratio"
    else:
        mult = _UNIT_MULTIPLIERS.get(raw_unit)
        if mult is None:
            return None
        norm_val = raw_num * mult
        canonical_unit = "CNY"
    if not (lo <= norm_val <= hi):
        return None
    start = max(0, span[0] - 25)
    end = min(len(normalized_text), span[1] + 25)
    snippet = " ".join(normalized_text[start:end].split())
    return RegulatoryMetricHit(
        canonical_fact_name=name,
        value=norm_val,
        raw_value=raw_num,
        raw_unit=raw_unit,
        canonical_unit=canonical_unit,
        page_number=int(page_num),
        snippet=snippet,
        statement_family=statement_family,
        source_profile=source_profile,
        plausibility_ok=True,
    )


def _extract_from_pages(
    pages: Sequence[Tuple[int, str]],
    specs: Sequence[Tuple[str, str, str, float, float]],
    *,
    statement_family: str,
    source_profile: str,
) -> List[RegulatoryMetricHit]:
    hits: Dict[str, RegulatoryMetricHit] = {}
    for page_num, text in pages:
        if not text:
            continue
        normalized_text = _normalize_page_text(text)
        is_toc = "目录" in normalized_text
        has_pct_header = (not is_toc) and _detect_page_percentage_unit(normalized_text)
        page_money_unit = None if is_toc else _detect_page_monetary_unit(normalized_text)

        for name, label_re, kind, lo, hi in specs:
            if name in hits:
                continue
            candidates: List[Tuple[int, RegulatoryMetricHit]] = []

            if kind == "ratio":
                # 1) Explicit inline '%' (allows at most one newline inside short connector).
                inline_pat = label_re + _INLINE_CONNECTOR + r"([\d,]+\.?\d*)\s*(%)"
                for match in re.finditer(inline_pat, normalized_text):
                    gap = match.group(1)
                    if _is_paired_respectively(normalized_text, gap, match.start()):
                        continue
                    if _is_inverted_kpi_tile(normalized_text, gap, match.start()):
                        continue
                    num_str = match.group(2)
                    unit_str = match.group(3).strip()
                    span = (match.start(), match.end())
                    if re.search(r"[从由]\s*$", gap):
                        tail = normalized_text[match.end() : match.end() + 40]
                        target = _FROM_TO_RATIO_TAIL.match(tail)
                        if not target:
                            continue
                        num_str = target.group(1)
                        unit_str = target.group(2)
                        span = (match.start(), match.end() + target.end())
                    if _is_boilerplate_match(normalized_text, gap, span):
                        continue
                    raw_num = _parse_number(num_str)
                    if raw_num is None:
                        continue
                    hit = _build_hit(
                        name=name,
                        raw_num=raw_num,
                        raw_unit=unit_str,
                        kind=kind,
                        lo=lo,
                        hi=hi,
                        page_num=page_num,
                        normalized_text=normalized_text,
                        span=span,
                        statement_family=statement_family,
                        source_profile=source_profile,
                    )
                    if hit is not None:
                        candidates.append((match.start(), hit))
                        break

                # 2) Explicit table-row parenthetical unit header '(%)'.
                tbl_pct_pat = label_re + r"\s*[（(][^）)\n]{0,18}%[^）)\n]{0,4}[）)]\s*([\d,]+\.?\d*)"
                for match in re.finditer(tbl_pct_pat, normalized_text):
                    span = (match.start(), match.end())
                    if _is_boilerplate_match(normalized_text, "", span):
                        continue
                    raw_num = _parse_number(match.group(1))
                    if raw_num is None:
                        continue
                    hit = _build_hit(
                        name=name,
                        raw_num=raw_num,
                        raw_unit="%",
                        kind=kind,
                        lo=lo,
                        hi=hi,
                        page_num=page_num,
                        normalized_text=normalized_text,
                        span=span,
                        statement_family=statement_family,
                        source_profile=source_profile,
                    )
                    if hit is not None:
                        candidates.append((match.start(), hit))
                        break

                # 3) Unitless table row when page header declares percentage unit (skip TOC).
                if has_pct_header:
                    hdr_pct_pat = (
                        label_re
                        + r"(?:\s*[（(]\d{1,2}[）)])?(?:[ \t]+|[ \t]*\n[ \t]*)([\d,]+\.?\d*)"
                        + r"(?!\s*(?:%|个百分点|基点|bp|BP|年|月|日))"
                    )
                    for match in re.finditer(hdr_pct_pat, normalized_text):
                        span = (match.start(), match.end())
                        if _is_boilerplate_match(normalized_text, "", span):
                            continue
                        raw_num = _parse_number(match.group(1))
                        if raw_num is None:
                            continue
                        hit = _build_hit(
                            name=name,
                            raw_num=raw_num,
                            raw_unit="%",
                            kind=kind,
                            lo=lo,
                            hi=hi,
                            page_num=page_num,
                            normalized_text=normalized_text,
                            span=span,
                            statement_family=statement_family,
                            source_profile=source_profile,
                        )
                        if hit is not None:
                            candidates.append((match.start(), hit))
                            break
            else:
                # 1) Explicit inline monetary unit.
                inline_pat = label_re + _INLINE_CONNECTOR + r"([\d,]+\.?\d*)\s*" + _MONETARY_INLINE_UNITS
                for match in re.finditer(inline_pat, normalized_text):
                    gap = match.group(1)
                    if _is_paired_respectively(normalized_text, gap, match.start()):
                        continue
                    if _is_inverted_kpi_tile(normalized_text, gap, match.start()):
                        continue
                    num_str = match.group(2)
                    unit_str = match.group(3).strip()
                    span = (match.start(), match.end())
                    if re.search(r"[从由]\s*$", gap):
                        tail = normalized_text[match.end() : match.end() + 40]
                        target = _FROM_TO_MONETARY_TAIL.match(tail)
                        if not target:
                            continue
                        num_str = target.group(1)
                        unit_str = target.group(2)
                        span = (match.start(), match.end() + target.end())
                    if _is_boilerplate_match(normalized_text, gap, span):
                        continue
                    raw_num = _parse_number(num_str)
                    if raw_num is None:
                        continue
                    hit = _build_hit(
                        name=name,
                        raw_num=raw_num,
                        raw_unit=unit_str,
                        kind=kind,
                        lo=lo,
                        hi=hi,
                        page_num=page_num,
                        normalized_text=normalized_text,
                        span=span,
                        statement_family=statement_family,
                        source_profile=source_profile,
                    )
                    if hit is not None:
                        candidates.append((match.start(), hit))
                        break

                # 2) Unitless monetary table row scaled by declared page unit (skip TOC).
                if page_money_unit:
                    hdr_money_pat = (
                        label_re
                        + r"(?:\s*[（(][^）)\n]{0,20}[）)])?(?:[ \t]+|[ \t]*\n[ \t]*)([\d,]+\.?\d*)"
                        + r"(?!\s*(?:%|个百分点|基点|年|月|日))"
                    )
                    for match in re.finditer(hdr_money_pat, normalized_text):
                        span = (match.start(), match.end())
                        if _is_boilerplate_match(normalized_text, "", span):
                            continue
                        raw_num = _parse_number(match.group(1))
                        if raw_num is None:
                            continue
                        hit = _build_hit(
                            name=name,
                            raw_num=raw_num,
                            raw_unit=page_money_unit,
                            kind=kind,
                            lo=lo,
                            hi=hi,
                            page_num=page_num,
                            normalized_text=normalized_text,
                            span=span,
                            statement_family=statement_family,
                            source_profile=source_profile,
                        )
                        if hit is not None:
                            candidates.append((match.start(), hit))
                            break

            if candidates:
                candidates.sort(key=lambda item: item[0])
                hits[name] = candidates[0][1]

    return list(hits.values())


def extract_bank_regulatory_metrics(pages: Sequence[Tuple[int, str]]) -> List[RegulatoryMetricHit]:
    """Extract normalized bank capital adequacy and asset quality disclosures."""
    return _extract_from_pages(
        pages,
        _BANK_SPECS,
        statement_family=BANK_REGULATORY_STATEMENT_FAMILY,
        source_profile=BANK_REGULATORY_SOURCE_PROFILE,
    )


def extract_insurance_regulatory_metrics(pages: Sequence[Tuple[int, str]]) -> List[RegulatoryMetricHit]:
    """Extract normalized insurance embedded value and solvency disclosures."""
    return _extract_from_pages(
        pages,
        _INSURANCE_SPECS,
        statement_family=INSURANCE_REGULATORY_STATEMENT_FAMILY,
        source_profile=INSURANCE_REGULATORY_SOURCE_PROFILE,
    )


def extract_regulatory_metrics_from_pdf(
    pdf_path: Path | str,
    *,
    sector: str,
) -> List[RegulatoryMetricHit]:
    """Extract bank or insurance regulatory disclosures from a local annual-report PDF."""
    pages = extract_pages_from_pdf(pdf_path)
    return _dispatch_regulatory_sector(pages, sector=sector)


def extract_regulatory_metrics_from_pdf_bytes(
    pdf_bytes: bytes,
    *,
    sector: str,
    source_label: str = "memory.pdf",
) -> List[RegulatoryMetricHit]:
    """Extract bank or insurance regulatory disclosures from in-memory PDF bytes."""
    pages = extract_pages_from_pdf_bytes(pdf_bytes, source_label=source_label)
    return _dispatch_regulatory_sector(pages, sector=sector)


def _dispatch_regulatory_sector(
    pages: Sequence[Tuple[int, str]],
    *,
    sector: str,
) -> List[RegulatoryMetricHit]:
    normalized_sector = str(sector or "").strip().lower()
    if normalized_sector == "bank":
        return extract_bank_regulatory_metrics(pages)
    if normalized_sector in {"insurance", "insurer"}:
        return extract_insurance_regulatory_metrics(pages)
    raise ValueError(f"Unsupported regulatory PDF sector: {sector}")


def build_regulatory_fact_snapshots(
    hits: Iterable[RegulatoryMetricHit],
    *,
    source_file_id: str,
    instrument_id: str,
    symbol: str,
    exchange: str,
    report_period: str,
    publish_date: str,
    source: str = "local_annual_report_pdf",
    currency: str = "CNY",
) -> List[FinancialNumericFactSnapshot]:
    """Convert extracted regulatory hits into PIT FinancialNumericFactSnapshot records."""
    avail_date = str(publish_date or "").strip()[:10]
    if not avail_date:
        raise ValueError("publish_date is required for PIT regulatory facts")
    snapshots: List[FinancialNumericFactSnapshot] = []
    for hit in hits:
        snapshots.append(
            FinancialNumericFactSnapshot(
                source_file_id=source_file_id,
                instrument_id=instrument_id,
                symbol=symbol,
                exchange=exchange,
                report_period=report_period,
                fact_name=hit.canonical_fact_name,
                fact_value=float(hit.value),
                source=source,
                parser_version=REGULATORY_PARSER_VERSION,
                source_mode="local_pdf",
                report_type="annual",
                statement_family=hit.statement_family,
                canonical_fact_name=hit.canonical_fact_name,
                canonical_statement_family=hit.statement_family,
                canonical_unit=hit.canonical_unit,
                unit=hit.raw_unit,
                currency=currency,
                value_text=f"{hit.raw_value}{hit.raw_unit}",
                dimensions_json={
                    "page_number": hit.page_number,
                    "source_profile": hit.source_profile,
                    "data_available_date": avail_date,
                },
                raw_fact_json={
                    "source_profile": hit.source_profile,
                    "data_available_date": avail_date,
                    "publish_date": avail_date,
                    "page_number": hit.page_number,
                    "snippet": hit.snippet,
                    "raw_value": hit.raw_value,
                    "raw_unit": hit.raw_unit,
                    "plausibility_ok": hit.plausibility_ok,
                },
            )
        )
    return snapshots


def persist_regulatory_fact_snapshots(
    storage: Any,
    snapshots: Sequence[FinancialNumericFactSnapshot],
) -> int:
    """Persist regulatory snapshots into existing financial_numeric_facts storage."""
    if not snapshots:
        return 0
    if hasattr(storage, "upsert_financial_numeric_facts"):
        storage.upsert_financial_numeric_facts(list(snapshots))
        return len(snapshots)
    raise RuntimeError("storage does not expose upsert_financial_numeric_facts")


def enrich_dcf_bundle_with_regulatory_facts(
    storage: Any,
    instrument_id: str,
    financial_bundle: Dict[str, Any],
    *,
    valuation_date: Optional[str] = None,
) -> Dict[str, Any]:
    """Enrich DCF input bundle with PIT bank/insurance regulatory facts from local storage."""
    from research.dcf_input_governance import estimate_a_share_filing_deadline

    if not hasattr(storage, "get_financial_numeric_facts"):
        return financial_bundle

    enriched = deepcopy(financial_bundle)
    latest_facts = enriched.setdefault("latest_facts", {})
    if not isinstance(latest_facts, dict):
        latest_facts = {}
        enriched["latest_facts"] = latest_facts
    lineage = enriched.setdefault("lineage", {})
    if not isinstance(lineage, dict):
        lineage = {}
        enriched["lineage"] = lineage

    cutoff = str(valuation_date or "").strip()[:10] or None
    valid_profiles = {BANK_REGULATORY_SOURCE_PROFILE, INSURANCE_REGULATORY_SOURCE_PROFILE}
    valid_families = {BANK_REGULATORY_STATEMENT_FAMILY, INSURANCE_REGULATORY_STATEMENT_FAMILY}
    selected_lineage: Dict[str, Dict[str, Any]] = {}
    excluded_future: Dict[str, int] = {}

    for canonical_name in ALL_REGULATORY_CANONICAL_FACTS:
        if latest_facts.get(canonical_name) is not None or enriched.get(canonical_name) is not None:
            continue
        try:
            rows = storage.get_financial_numeric_facts(
                instrument_id,
                include_history=True,
                canonical_fact_name=canonical_name,
                limit=16,
            )
        except Exception:
            continue
        if not isinstance(rows, list):
            continue

        eligible: List[Tuple[str, str, Dict[str, Any]]] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            raw_fact = row.get("raw_fact") or row.get("raw_fact_json") or {}
            if not isinstance(raw_fact, Mapping):
                raw_fact = {}
            profile = str(raw_fact.get("source_profile") or "")
            family = str(row.get("statement_family") or row.get("canonical_statement_family") or "")
            if profile not in valid_profiles and family not in valid_families:
                continue
            if row.get("fact_value") is None:
                continue
            report_period = str(row.get("report_period") or "").strip()[:10]
            avail_date = str(
                row.get("data_available_date")
                or raw_fact.get("data_available_date")
                or raw_fact.get("publish_date")
                or ""
            ).strip()[:10]
            if not avail_date and report_period:
                avail_date = estimate_a_share_filing_deadline(report_period) or ""
            if cutoff is not None and (not avail_date or avail_date > cutoff):
                excluded_future[canonical_name] = excluded_future.get(canonical_name, 0) + 1
                continue
            eligible.append((report_period, avail_date, dict(row)))

        if not eligible:
            continue
        report_period, avail_date, best = max(eligible, key=lambda item: (item[0], item[1]))
        val = float(best["fact_value"])
        enriched.setdefault(canonical_name, val)
        latest_facts.setdefault(canonical_name, val)
        raw_fact = best.get("raw_fact") or best.get("raw_fact_json") or {}
        selected_lineage[canonical_name] = {
            "report_period": report_period,
            "data_available_date": avail_date,
            "source_profile": raw_fact.get("source_profile"),
            "statement_family": best.get("statement_family"),
            "page_number": raw_fact.get("page_number"),
            "snippet": raw_fact.get("snippet"),
            "canonical_unit": best.get("canonical_unit"),
            "parser_version": best.get("parser_version"),
        }

    if selected_lineage or excluded_future:
        lineage["regulatory_facts"] = {
            "valuation_date_cutoff": cutoff,
            "facts": selected_lineage,
            "excluded_future_counts": excluded_future,
        }
    return enriched


__all__ = [
    "ALL_REGULATORY_CANONICAL_FACTS",
    "BANK_REGULATORY_CANONICAL_FACTS",
    "BANK_REGULATORY_SOURCE_PROFILE",
    "BANK_REGULATORY_STATEMENT_FAMILY",
    "INSURANCE_REGULATORY_CANONICAL_FACTS",
    "INSURANCE_REGULATORY_SOURCE_PROFILE",
    "INSURANCE_REGULATORY_STATEMENT_FAMILY",
    "REGULATORY_PARSER_VERSION",
    "RegulatoryMetricHit",
    "build_regulatory_fact_snapshots",
    "enrich_dcf_bundle_with_regulatory_facts",
    "extract_bank_regulatory_metrics",
    "extract_insurance_regulatory_metrics",
    "extract_pages_from_pdf",
    "extract_pages_from_pdf_bytes",
    "extract_regulatory_metrics_from_pdf",
    "extract_regulatory_metrics_from_pdf_bytes",
    "persist_regulatory_fact_snapshots",
]
