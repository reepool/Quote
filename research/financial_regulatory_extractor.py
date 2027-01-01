"""Local-first annual-report PDF regulatory metric extractor for banks and insurers."""

from __future__ import annotations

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

# (canonical_name, regex_pattern, kind: 'ratio'|'monetary', min_bound, max_bound)
_BANK_PATTERNS: Tuple[Tuple[str, str, str, float, float], ...] = (
    ("cet1_ratio", r"核心一级资本充足率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.03, 0.40),
    ("tier1_capital_ratio", r"(?<!核心)一级资本充足率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.04, 0.45),
    ("capital_adequacy_ratio", r"(?<!核心)(?<!一级)资本充足率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.05, 0.50),
    ("npl_ratio", r"不良贷款率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.0, 0.25),
    ("provision_coverage_ratio", r"拨备覆盖率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.50, 15.0),
    ("net_interest_margin", r"(?:净息差|净利息收益率)[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.0, 0.15),
    ("cost_to_income_ratio", r"成本收入比[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.05, 1.20),
)

_INSURANCE_PATTERNS: Tuple[Tuple[str, str, str, float, float], ...] = (
    ("embedded_value", r"内含价值[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(万亿元|亿元|百万元|万元|元|亿|万)", "monetary", 1e6, 1e14),
    ("new_business_value", r"(?:一年)?新业务价值(?!率)[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(万亿元|亿元|百万元|万元|元|亿|万)", "monetary", 0.0, 1e13),
    ("nbv_margin", r"新业务价值率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.0, 1.50),
    ("comprehensive_solvency_ratio", r"综合偿付能力充足率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.50, 10.0),
    ("core_solvency_ratio", r"核心偿付能力充足率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.30, 10.0),
    ("combined_ratio", r"综合成本率[^0-9\-\n]{0,20}([\d,]+\.?\d*)\s*(%)", "ratio", 0.40, 1.80),
)


def extract_pages_from_pdf(pdf_path: Path | str) -> List[Tuple[int, str]]:
    """Extract (1-based page_number, text) tuples from a local PDF via lazy pypdf."""
    from pypdf import PdfReader

    path = Path(pdf_path)
    if not path.is_file():
        raise FileNotFoundError(f"PDF file not found: {path}")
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


def _parse_number(raw: str) -> Optional[float]:
    cleaned = raw.replace(",", "").replace("，", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def _extract_from_pages(
    pages: Sequence[Tuple[int, str]],
    patterns: Sequence[Tuple[str, str, str, float, float]],
    *,
    statement_family: str,
    source_profile: str,
) -> List[RegulatoryMetricHit]:
    hits: Dict[str, RegulatoryMetricHit] = {}
    for page_num, text in pages:
        if not text:
            continue
        normalized_text = text.replace("\u3000", " ")
        for name, pattern, kind, lo, hi in patterns:
            if name in hits:
                continue
            for match in re.finditer(pattern, normalized_text):
                raw_num = _parse_number(match.group(1))
                raw_unit = match.group(2).strip()
                if raw_num is None:
                    continue
                if kind == "ratio":
                    norm_val = raw_num / 100.0
                    canonical_unit = "ratio"
                else:
                    mult = _UNIT_MULTIPLIERS.get(raw_unit)
                    if mult is None:
                        continue
                    norm_val = raw_num * mult
                    canonical_unit = "CNY"
                if not (lo <= norm_val <= hi):
                    continue
                start = max(0, match.start() - 25)
                end = min(len(normalized_text), match.end() + 25)
                snippet = " ".join(normalized_text[start:end].split())
                hits[name] = RegulatoryMetricHit(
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
                break
    return list(hits.values())


def extract_bank_regulatory_metrics(pages: Sequence[Tuple[int, str]]) -> List[RegulatoryMetricHit]:
    """Extract normalized bank capital adequacy and asset quality disclosures."""
    return _extract_from_pages(
        pages,
        _BANK_PATTERNS,
        statement_family=BANK_REGULATORY_STATEMENT_FAMILY,
        source_profile=BANK_REGULATORY_SOURCE_PROFILE,
    )


def extract_insurance_regulatory_metrics(pages: Sequence[Tuple[int, str]]) -> List[RegulatoryMetricHit]:
    """Extract normalized insurance embedded value and solvency disclosures."""
    return _extract_from_pages(
        pages,
        _INSURANCE_PATTERNS,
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
    "extract_regulatory_metrics_from_pdf",
    "persist_regulatory_fact_snapshots",
]
