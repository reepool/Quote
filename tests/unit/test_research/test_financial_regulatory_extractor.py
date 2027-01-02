"""Unit tests for local bank and insurance annual-report PDF regulatory extraction."""

from __future__ import annotations

import pytest

from research.financial_regulatory_extractor import (
    BANK_REGULATORY_SOURCE_PROFILE,
    BANK_REGULATORY_STATEMENT_FAMILY,
    INSURANCE_REGULATORY_SOURCE_PROFILE,
    INSURANCE_REGULATORY_STATEMENT_FAMILY,
    build_regulatory_fact_snapshots,
    enrich_dcf_bundle_with_regulatory_facts,
    extract_bank_regulatory_metrics,
    extract_insurance_regulatory_metrics,
)


def test_extract_bank_regulatory_metrics_normalizes_and_validates_bounds():
    pages = [
        (
            12,
            "报告期末，本行核心一级资本充足率为13.20%，一级资本充足率14.10%，资本充足率17.45%。"
            "不良贷款率0.95%，拨备覆盖率410.25%，净息差1.68%，成本收入比31.50%。",
        ),
        (
            13,
            "干扰项：核心一级资本充足率99.00%（超界应忽略）",
        ),
    ]
    hits = {h.canonical_fact_name: h for h in extract_bank_regulatory_metrics(pages)}
    assert hits["cet1_ratio"].value == pytest.approx(0.132)
    assert hits["tier1_capital_ratio"].value == pytest.approx(0.141)
    assert hits["capital_adequacy_ratio"].value == pytest.approx(0.1745)
    assert hits["npl_ratio"].value == pytest.approx(0.0095)
    assert hits["provision_coverage_ratio"].value == pytest.approx(4.1025)
    assert hits["net_interest_margin"].value == pytest.approx(0.0168)
    assert hits["cost_to_income_ratio"].value == pytest.approx(0.315)
    assert hits["cet1_ratio"].page_number == 12
    assert "核心一级资本充足率" in hits["cet1_ratio"].snippet


def test_extract_insurance_regulatory_metrics_scales_units():
    pages = [
        (
            20,
            "集团内含价值达到14,250.5亿元，一年新业务价值450.2亿元，新业务价值率24.80%。"
            "综合偿付能力充足率218.6%，核心偿付能力充足率155.4%，综合成本率97.2%。",
        )
    ]
    hits = {h.canonical_fact_name: h for h in extract_insurance_regulatory_metrics(pages)}
    assert hits["embedded_value"].value == pytest.approx(14250.5 * 1e8)
    assert hits["embedded_value"].canonical_unit == "CNY"
    assert hits["new_business_value"].value == pytest.approx(450.2 * 1e8)
    assert hits["nbv_margin"].value == pytest.approx(0.248)
    assert hits["comprehensive_solvency_ratio"].value == pytest.approx(2.186)
    assert hits["core_solvency_ratio"].value == pytest.approx(1.554)
    assert hits["combined_ratio"].value == pytest.approx(0.972)


def test_snapshots_and_pit_dcf_bundle_enrichment():
    hits = extract_bank_regulatory_metrics([(5, "核心一级资本充足率11.50%，不良贷款率1.20%")])
    snaps = build_regulatory_fact_snapshots(
        hits,
        source_file_id="sf_1",
        instrument_id="600036.SH",
        symbol="600036",
        exchange="SSE",
        report_period="2024-12-31",
        publish_date="2025-03-26",
    )
    assert len(snaps) == 2
    assert snaps[0].statement_family == BANK_REGULATORY_STATEMENT_FAMILY
    assert snaps[0].raw_fact_json["source_profile"] == BANK_REGULATORY_SOURCE_PROFILE
    assert snaps[0].raw_fact_json["data_available_date"] == "2025-03-26"

    class _FakeStorage:
        def get_financial_numeric_facts(self, instrument_id, *, include_history=True, canonical_fact_name=None, limit=16):
            rows = [
                {
                    "report_period": "2024-12-31",
                    "data_available_date": "2025-03-26",
                    "canonical_fact_name": "cet1_ratio",
                    "fact_value": 0.115,
                    "statement_family": BANK_REGULATORY_STATEMENT_FAMILY,
                    "raw_fact": {"source_profile": BANK_REGULATORY_SOURCE_PROFILE, "page_number": 5},
                },
                {
                    "report_period": "2025-12-31",
                    "data_available_date": "2026-03-28",
                    "canonical_fact_name": "cet1_ratio",
                    "fact_value": 0.129,
                    "statement_family": BANK_REGULATORY_STATEMENT_FAMILY,
                    "raw_fact": {"source_profile": BANK_REGULATORY_SOURCE_PROFILE, "page_number": 8},
                },
            ]
            return [r for r in rows if r["canonical_fact_name"] == canonical_fact_name]

    pit_old = enrich_dcf_bundle_with_regulatory_facts(
        _FakeStorage(), "600036.SH", {}, valuation_date="2025-06-01"
    )
    assert pit_old["cet1_ratio"] == pytest.approx(0.115)
    assert pit_old["lineage"]["regulatory_facts"]["excluded_future_counts"]["cet1_ratio"] == 1

    pit_new = enrich_dcf_bundle_with_regulatory_facts(
        _FakeStorage(), "600036.SH", {}, valuation_date="2026-04-01"
    )
    assert pit_new["cet1_ratio"] == pytest.approx(0.129)


def test_extract_table_row_units_spaced_decimals_and_qualifiers():
    bank_pages = [
        (
            10,
            "主要财务指标\n核心一级资本充足率（%） 14. 86\n净息差(%) 1. 78\n"
            "不良贷款率 0. 94%\n拨备覆盖率（%） 391. 79\n",
        ),
    ]
    bank_hits = {h.canonical_fact_name: h for h in extract_bank_regulatory_metrics(bank_pages)}
    assert bank_hits["cet1_ratio"].value == pytest.approx(0.1486)
    assert bank_hits["net_interest_margin"].value == pytest.approx(0.0178)
    assert bank_hits["npl_ratio"].value == pytest.approx(0.0094)
    assert bank_hits["provision_coverage_ratio"].value == pytest.approx(3.9179)

    ins_pages = [
        (
            2,
            "目录\n（人民币百万元）\n新业务价值 99,999\n",
        ),
        (
            15,
            "关键业绩指标 （人民币百万元）\n"
            "集团综合偿付能力充足率 (%) 193. 3\n"
            "新业务价值率 （按标准保费） 28.5%\n"
            "新业务价值 36, 897\n"
            "集团内含价值 1,000, 419\n",
        ),
    ]
    ins_hits = {h.canonical_fact_name: h for h in extract_insurance_regulatory_metrics(ins_pages)}
    assert ins_hits["comprehensive_solvency_ratio"].value == pytest.approx(1.933)
    assert ins_hits["nbv_margin"].value == pytest.approx(0.285)
    assert ins_hits["new_business_value"].value == pytest.approx(36897 * 1e6)
    assert ins_hits["new_business_value"].page_number == 15
    assert ins_hits["embedded_value"].value == pytest.approx(1000419 * 1e6)
    assert ins_hits["embedded_value"].page_number == 15


def test_extract_rejects_boilerplate_fixes_from_to_and_prefers_table_order():
    bank_pages = [
        (
            5,
            "报告期内，不良贷款率从1.07%下降至0.94%。"
            "期末核心一级资本充足率达\r\n14.16%。",
        ),
        (
            16,
            "单位：百分比\n"
            "净利息收益率（4）\n1.28 1.42 1.61\n"
            "净利息差和净利息收益率分别为\n1.15%和1.28%\n"
            "一级资本充足率 16.51 17.48\n"
            "注：按权重法计算的一级资本充足率13.90%\n",
        ),
    ]
    bank_hits = {h.canonical_fact_name: h for h in extract_bank_regulatory_metrics(bank_pages)}
    assert bank_hits["npl_ratio"].value == pytest.approx(0.0094)
    assert bank_hits["cet1_ratio"].value == pytest.approx(0.1416)
    assert bank_hits["net_interest_margin"].value == pytest.approx(0.0128)
    assert bank_hits["tier1_capital_ratio"].value == pytest.approx(0.1651)

    paired_only = [(1, "净利息差和净利息收益率分别为\n1.15%和1.28%")]
    assert "net_interest_margin" not in {
        h.canonical_fact_name for h in extract_bank_regulatory_metrics(paired_only)
    }

    ins_pages = [
        (
            7,
            "1,467,876\n百万元\n内含价值\n387,694\n百万元\n总投资收益\n",
        ),
        (
            11,
            "报告期内，内含价值为1.47万亿元，稳居行业首位。\n",
        ),
        (
            51,
            "核心偿付能力充足率(%) 123.3 119.5\n"
            "(2) 上表中核心偿付能力充足率和综合偿付能力充足率的最低监管要求分别为50%、100%。\n",
        ),
    ]
    ins_hits = {h.canonical_fact_name: h for h in extract_insurance_regulatory_metrics(ins_pages)}
    assert ins_hits["embedded_value"].value == pytest.approx(1.47 * 1e12)
    assert ins_hits["embedded_value"].page_number == 11
    assert ins_hits["core_solvency_ratio"].value == pytest.approx(1.233)
    assert "comprehensive_solvency_ratio" not in ins_hits
