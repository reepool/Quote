"""Unit tests for PIT financial quality diagnostics (financial_quality.v1)."""

from __future__ import annotations

import pytest

from research.financial_quality import analyze_financial_quality


def _sample_history() -> list[dict]:
    return [
        {
            "report_period": "2024-12-31",
            "data_available_date": "2025-04-20",
            "revenue": 1000.0,
            "cost_of_revenue": 600.0,
            "gross_profit": 400.0,
            "operating_profit": 180.0,
            "sga_expense": 120.0,
            "research_and_development": 50.0,
            "interest_expense": 20.0,
            "pre_tax_profit": 160.0,
            "income_tax_expense": 40.0,
            "net_income": 120.0,
            "net_income_parent": 115.0,
            "deducted_net_income_parent": 110.0,
            "operating_cf": 150.0,
            "capital_expenditure": 50.0,
            "depreciation_and_amortization": 40.0,
            "total_assets": 1500.0,
            "current_assets": 700.0,
            "cash_and_equivalents": 200.0,
            "accounts_receivable": 150.0,
            "inventory": 120.0,
            "ppe": 500.0,
            "goodwill": 50.0,
            "total_liabilities": 600.0,
            "current_liabilities": 300.0,
            "accounts_payable": 100.0,
            "total_debt": 300.0,
            "equity": 900.0,
            "retained_earnings": 400.0,
            "market_cap": 1800.0,
        },
        {
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-30",
            "revenue": 1200.0,
            "cost_of_revenue": 700.0,
            "gross_profit": 500.0,
            "operating_profit": 220.0,
            "sga_expense": 130.0,
            "research_and_development": 60.0,
            "interest_expense": 22.0,
            "pre_tax_profit": 198.0,
            "income_tax_expense": 48.0,
            "net_income": 150.0,
            "net_income_parent": 145.0,
            "deducted_net_income_parent": 140.0,
            "operating_cf": 190.0,
            "capital_expenditure": 60.0,
            "depreciation_and_amortization": 45.0,
            "total_assets": 1700.0,
            "current_assets": 800.0,
            "cash_and_equivalents": 260.0,
            "accounts_receivable": 170.0,
            "inventory": 130.0,
            "ppe": 560.0,
            "goodwill": 50.0,
            "total_liabilities": 650.0,
            "current_liabilities": 320.0,
            "accounts_payable": 110.0,
            "total_debt": 280.0,
            "equity": 1050.0,
            "retained_earnings": 500.0,
            "market_cap": 2200.0,
        },
    ]


def test_financial_quality_computes_full_diagnostics():
    inst = {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE", "sw_l1_name": "食品饮料"}
    res = analyze_financial_quality(inst, _sample_history(), as_of_date="2026-04-30")

    assert res["status"] == "success"
    assert res["report_period"] == "2025-12-31"
    assert res["prior_report_period"] == "2024-12-31"
    assert res["earnings_quality"]["ocf_to_net_income"] == pytest.approx(190.0 / 150.0)
    assert res["earnings_quality"]["fcf_to_net_income"] == pytest.approx(130.0 / 150.0)
    assert res["dupont_3_factor"]["roe"] == pytest.approx(res["dupont_5_factor"]["roe"], rel=1e-6)
    assert res["capital_efficiency"]["roic"] > 0
    assert res["working_capital"]["ccc"] == pytest.approx(
        res["working_capital"]["dso"] + res["working_capital"]["dio"] - res["working_capital"]["dpo"]
    )
    assert res["beneish_m_score"]["status"] == "available"
    assert res["beneish_m_score"]["m_score"] is not None
    assert res["altman_z_score"]["status"] == "available"
    assert res["altman_z_score"]["zone"] == "safe"


def test_financial_quality_excludes_future_filings_pit():
    inst = {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"}
    res = analyze_financial_quality(inst, _sample_history(), as_of_date="2026-01-15")
    assert res["status"] == "success"
    assert res["report_period"] == "2024-12-31"
    assert res["excluded_future_periods"] == 1
    assert res["beneish_m_score"]["status"] == "unavailable"


def test_financial_quality_red_flags_and_financial_altman_na():
    inst = {"instrument_id": "600001.SH", "symbol": "600001", "exchange": "SSE"}
    bad = _sample_history()[1]
    bad.update(
        {
            "operating_cf": 10.0,
            "net_income": 200.0,
            "deducted_net_income_parent": 50.0,
            "operating_profit": 10.0,
            "interest_expense": 20.0,
            "goodwill": 500.0,
        }
    )
    res = analyze_financial_quality(inst, [bad], as_of_date="2026-04-30", is_financial=False)
    codes = {flag["code"] for flag in res["red_flags"]}
    assert {"weak_cash_conversion", "high_accruals", "non_recurring_profit_reliance", "weak_interest_coverage", "high_goodwill_concentration"}.issubset(codes)

    fin_res = analyze_financial_quality(inst, [bad], as_of_date="2026-04-30", is_financial=True)
    assert fin_res["altman_z_score"]["status"] == "not_applicable"


def test_financial_quality_quote_facts_json_aliases_ttm_bridge_and_annual_beneish():
    def _quote_row(rp: str, avail: str, rev: float, cogs: float, s_fee: float, m_fee: float, ni: float, ocf: float, capex: float, da: float | None = 40.0):
        cf = {"act_cash_flow_net": ocf, "pay_fixed_assets_etc_cash": capex}
        if da is not None:
            cf["depreciation_etc"] = da
        return {
            "report_period": rp,
            "data_available_date": avail,
            "facts": {
                "profit_sheet": {
                    "operating_income_total": rev,
                    "operating_costs": cogs,
                    "operating_profit": rev - cogs - s_fee - m_fee,
                    "sales_fee": s_fee,
                    "manage_fee": m_fee,
                    "profit_total": rev - cogs - s_fee - m_fee,
                    "income_tax_expense": ni * 0.25,
                    "net_profit": ni,
                    "index_deduct_holder_net_profit": ni * 0.95,
                },
                "balance_sheet": {
                    "assets_total": 2000.0,
                    "total_current_assets": 900.0,
                    "total_cash": 400.0,
                    "accounts_receivable": 120.0,
                    "inventory": 150.0,
                    "fixed_assets_total": 500.0,
                    "total_debt": 600.0,
                    "current_total_debt": 300.0,
                    "accounts_payable": 100.0,
                    "parent_holder_equity_total": 1350.0,
                    "minority_equity": 50.0,
                    "undistributed_profits": 700.0,
                    "lease_debt": 20.0,
                    "short_term_loans": 100.0,
                },
                "cash_flow_sheet": cf,
            },
        }

    history = [
        _quote_row("2024-12-31", "2025-04-01", 1000.0, 500.0, 80.0, 60.0, 270.0, 300.0, 60.0, 40.0),
        _quote_row("2025-09-30", "2025-10-28", 800.0, 400.0, 60.0, 50.0, 210.0, 240.0, 50.0, None),
        _quote_row("2025-12-31", "2026-03-30", 1200.0, 600.0, 90.0, 70.0, 330.0, 360.0, 70.0, 45.0),
        _quote_row("2026-09-30", "2026-10-29", 950.0, 470.0, 70.0, 55.0, 260.0, 290.0, 55.0, None),
    ]
    inst = {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE", "sw_l1_name": "食品饮料"}
    res = analyze_financial_quality(inst, history, as_of_date="2026-11-15")

    assert res["status"] == "success"
    assert res["report_period"] == "2026-09-30"
    assert res["flow_basis"] == "ttm_bridged"
    # TTM revenue = 950 + 1200 - 800 = 1350; TTM NI = 260 + 330 - 210 = 380
    assert res["dupont_3_factor"]["asset_turnover"] == pytest.approx(1350.0 / 2000.0)
    assert res["earnings_quality"]["ocf_to_net_income"] == pytest.approx((290.0 + 360.0 - 240.0) / 380.0)
    assert res["earnings_quality"]["accrual_ratio"] is not None
    assert res["working_capital"]["ccc"] is not None
    assert res["solvency"]["current_ratio"] == pytest.approx(900.0 / 300.0)
    # Invested capital includes debt (100) + lease (20) + equity (1350) + minority (50) - cash (400) = 1120
    assert res["capital_efficiency"]["invested_capital"] == pytest.approx(1120.0)
    assert res["capital_efficiency"]["roic"] is not None
    # Q3 D&A falls back cleanly to prior annual (45.0)
    assert res["capital_efficiency"]["capex_to_da"] == pytest.approx((55.0 + 70.0 - 50.0) / 45.0)
    assert res["altman_z_score"]["status"] == "available"
    # Beneish M-Score uses latest audited annual pair (2025-12-31 vs 2024-12-31) with both sales_fee + manage_fee
    assert res["beneish_m_score"]["status"] == "available"
    assert res["beneish_m_score"]["basis"] == "annual_audited_pair"
    assert res["beneish_m_score"]["period"] == "2025-12-31"
    assert res["beneish_m_score"]["prior_period"] == "2024-12-31"
    # Verify SG&A summed sales_fee + manage_fee: (90+70)/1200 / ((80+60)/1000)
    expected_sgai = ((90.0 + 70.0) / 1200.0) / ((80.0 + 60.0) / 1000.0)
    assert res["beneish_m_score"]["components"]["sgai"] == pytest.approx(expected_sgai)
