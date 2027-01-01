"""Unit tests for Institutional DCF v2 engine, 12 sector models, analytics, and API route."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.routers import research_engine as engine_router
from api.schemas.research_engine import ResearchDcfV2RunRequest
from research.dcf.v2 import (
    ALL_12_MODEL_PROFILES,
    DcfV2Request,
    InstitutionalDcfV2Engine,
    MultiStageAssumptions,
    TerminalValueConfig,
    check_roic_reinvestment_consistency,
    compute_dual_terminal_value,
    project_multistage_fcff,
    solve_reverse_dcf,
)


def _base_instrument(name: str = "Test Corp", **extra) -> dict:
    payload = {
        "instrument_id": "600519.SH",
        "symbol": "600519",
        "exchange": "SSE",
        "name": name,
    }
    payload.update(extra)
    return payload


def _base_bundle(**extra) -> dict:
    payload = {
        "report_period": "2025-12-31",
        "data_available_date": "2026-03-30",
        "revenue": 1000.0,
        "operating_profit": 200.0,
        "net_income": 150.0,
        "equity": 800.0,
        "operating_cf": 210.0,
        "capital_expenditure": 60.0,
        "depreciation_and_amortization": 40.0,
        "change_in_working_capital": 10.0,
        "cash_and_equivalents": 150.0,
        "total_debt": 200.0,
        "net_debt_change": 10.0,
        "dividend_payout_ratio": 0.4,
        "shares_outstanding": 10.0,
        "research_and_development": 100.0,
        "sbc_expense": 15.0,
        "net_capital": 300.0,
        "affo": 180.0,
        "embedded_value": 1000.0,
        "new_business_value": 80.0,
        "inventory": 600.0,
        "investment_property": 200.0,
        "contract_liabilities": 100.0,
    }
    payload.update(extra)
    return payload


def test_multistage_fade_and_midyear_vs_end_of_year():
    common = dict(
        scenario="base",
        starting_revenue=1000.0,
        initial_growth=0.20,
        terminal_growth=0.03,
        initial_operating_margin=0.25,
        target_operating_margin=0.18,
        tax_rate=0.25,
        depreciation_to_sales=0.04,
        capex_to_sales=0.06,
        working_capital_to_sales=0.01,
        wacc=0.10,
        explicit_years=5,
        fade_years=5,
        fade_shape="linear",
        tv_config=TerminalValueConfig(method="gordon_growth"),
        net_debt_bridge={"net_debt": 50.0},
        shares_outstanding=10.0,
        latest_close=150.0,
    )
    mid = project_multistage_fcff(discounting_convention="mid_year", **common)
    eoy = project_multistage_fcff(discounting_convention="end_of_year", **common)

    assert len(mid["forecast_rows"]) == 10
    assert mid["forecast_rows"][0]["stage"] == "explicit"
    assert mid["forecast_rows"][4]["revenue_growth"] == pytest.approx(0.20)
    assert mid["forecast_rows"][5]["stage"] == "fade"
    assert mid["forecast_rows"][9]["revenue_growth"] == pytest.approx(0.03)
    assert mid["forecast_rows"][9]["operating_margin"] == pytest.approx(0.18)
    # Mid-year discounting produces a strictly higher PV for positive cash flows
    assert mid["enterprise_value"] > eoy["enterprise_value"]
    assert mid["forecast_rows"][0]["discount_period"] == pytest.approx(0.5)
    assert eoy["forecast_rows"][0]["discount_period"] == pytest.approx(1.0)


def test_dual_terminal_value_and_cross_checks():
    tv = compute_dual_terminal_value(
        terminal_fcff=150.0,
        terminal_ebit=200.0,
        terminal_ebitda=250.0,
        wacc=0.10,
        terminal_growth=0.03,
        total_years=10,
        discounting_convention="end_of_year",
        tv_config=TerminalValueConfig(method="both", exit_ev_ebitda=10.0, gordon_weight=0.5),
    )
    assert tv["method_selected"] == "blended_dual_tv"
    assert tv["gordon_tv_undiscounted"] == pytest.approx(150.0 * 1.03 / 0.07)
    assert tv["exit_tv_undiscounted"] == pytest.approx(2500.0)
    assert tv["implied_exit_ev_ebitda_from_gordon"] == pytest.approx(tv["gordon_tv_undiscounted"] / 250.0)
    implied_g = tv["implied_terminal_growth_from_exit_multiple"]
    assert implied_g is not None
    # Verify algebraic round-trip: FCFF * (1 + g) / (WACC - g) == Exit TV
    reconstructed = 150.0 * (1.0 + implied_g) / (0.10 - implied_g)
    assert reconstructed == pytest.approx(2500.0, rel=1e-6)


def test_roic_reinvestment_consistency_flags_inconsistent_assumptions():
    warn = check_roic_reinvestment_consistency(
        terminal_growth=0.04,
        wacc=0.10,
        terminal_roic=0.03,
    )
    assert warn["status"] == "warning"
    assert "terminal_roic_below_wacc" in warn["warnings"]
    assert "terminal_reinvestment_rate_exceeds_100pct" in warn["warnings"]


def test_all_12_model_profiles_execute_cleanly():
    engine = InstitutionalDcfV2Engine()
    assert len(ALL_12_MODEL_PROFILES) == 12
    listed = engine.list_model_profiles()
    assert all(p["implementation_status"] == "implemented" for p in listed)

    for profile in ALL_12_MODEL_PROFILES:
        if profile == "broker_excess_capital.v1":
            inst = _base_instrument(instrument_id="600030.SH", symbol="600030", name="中信证券", sw_l1_name="非银金融", sw_l2_name="证券")
        else:
            inst = _base_instrument()

        sector_ov = {}
        if profile == "holdco_sotp.v1":
            sector_ov["segments"] = [
                {"name": "Core", "metric_type": "ebitda", "metric_value": 200.0, "multiple": 10.0, "ownership_pct": 0.8},
                {"name": "Tech", "metric_type": "standalone_pv", "metric_value": 500.0, "ownership_pct": 1.0},
            ]
            sector_ov["corporate_overhead_annual"] = 20.0
            sector_ov["holding_company_discount"] = 0.20

        req = DcfV2Request(
            instrument_id=inst["instrument_id"],
            valuation_date="2026-04-20",
            model_profile=profile,
            discount_rate=0.10,
            assumptions=MultiStageAssumptions(explicit_years=5, fade_years=5, terminal_growth=0.025),
            terminal_value=TerminalValueConfig(method="both", exit_ev_ebitda=10.0),
            sector_overrides=sector_ov,
        )
        res = engine.run_request(req, instrument=inst, financial_bundle=_base_bundle(), latest_close=150.0)
        assert res["calc_version"] == "professional_dcf.v2"
        assert res["model_profile"] == profile
        assert res["status"] == "success", f"Profile {profile} failed: {res.get('missing_reason')} {res.get('diagnostics')}"
        assert res["equity_value"] is not None
        assert res["missing_reason"] != "model_profile_not_implemented"


def test_high_growth_negative_starting_ebit_and_asset_light_rd_adjustments():
    engine = InstitutionalDcfV2Engine()
    hg_res = engine.run_request(
        DcfV2Request(
            instrument_id="688001.SH",
            valuation_date="2026-04-20",
            model_profile="high_growth_staged_fcff.v1",
            discount_rate=0.10,
            assumptions=MultiStageAssumptions(
                explicit_years=4, fade_years=6, initial_growth_rate=0.35, target_operating_margin=0.15, terminal_growth=0.03
            ),
        ),
        instrument=_base_instrument(instrument_id="688001.SH", symbol="688001"),
        financial_bundle=_base_bundle(operating_profit=-80.0, revenue=500.0),
        latest_close=30.0,
    )
    assert hg_res["status"] == "success"
    assert hg_res["forecast_rows"][0]["operating_margin"] < 0
    assert hg_res["forecast_rows"][-1]["operating_margin"] == pytest.approx(0.15, abs=0.01)

    al_res = engine.run_request(
        DcfV2Request(
            instrument_id="300001.SZ",
            valuation_date="2026-04-20",
            model_profile="asset_light_fcff.v1",
            discount_rate=0.10,
            sector_overrides={"research_and_development": 120.0, "rd_amortization_years": 5, "sbc_expense": 20.0},
        ),
        instrument=_base_instrument(instrument_id="300001.SZ", symbol="300001", exchange="SZSE"),
        financial_bundle=_base_bundle(operating_profit=150.0),
        latest_close=80.0,
    )
    assert al_res["status"] == "success"
    adj = al_res["asset_light_adjustments"]
    assert adj["rd_asset_capitalized"] > 0
    assert adj["sbc_expense"] == pytest.approx(20.0)


def test_bank_cet1_floor_constrains_payout_and_fail_closed_sector_blockers():
    engine = InstitutionalDcfV2Engine()
    bank_res = engine.run_request(
        DcfV2Request(
            instrument_id="600036.SH",
            valuation_date="2026-04-20",
            model_profile="bank_residual_income.v1",
            discount_rate=0.10,
            sector_overrides={
                "cet1_ratio": 0.086,
                "cet1_min_ratio": 0.085,
                "rwa_growth_rate": 0.08,
                "dividend_payout_ratio": 0.70,
            },
        ),
        instrument=_base_instrument(instrument_id="600036.SH", symbol="600036", name="招商银行"),
        financial_bundle=_base_bundle(equity=1000.0, net_income=130.0),
        latest_close=35.0,
    )
    assert bank_res["status"] == "success"
    constrained_years = bank_res["financial_model_diagnostics"]["payout_constrained_years"]
    assert constrained_years
    first_constrained = next(r for r in bank_res["forecast_rows"] if r["year"] == constrained_years[0])
    assert first_constrained["payout_capped_by_cet1"] is True
    assert first_constrained["payout_ratio"] < 0.70

    # Fail closed in production mode when domain inputs missing
    for profile, missing_overrides in (
        ("insurance_embedded_value_or_ddm.v1", {"embedded_value": None, "new_business_value": None}),
        ("real_estate_nav_dcf.v1", {"inventory": None, "total_debt": None}),
        ("holdco_sotp.v1", {}),
    ):
        res = engine.run_request(
            DcfV2Request(instrument_id="600519.SH", valuation_date="2026-04-20", model_profile=profile),
            instrument=_base_instrument(),
            financial_bundle=_base_bundle(**missing_overrides),
            latest_close=10.0,
        )
        assert res["status"] == "unavailable"


def test_reverse_dcf_and_seeded_monte_carlo_reproducibility():
    engine = InstitutionalDcfV2Engine()
    base_res = engine.run_request(
        DcfV2Request(
            instrument_id="600519.SH",
            valuation_date="2026-04-20",
            model_profile="nonfinancial_fcff.v1",
            discount_rate=0.10,
            assumptions=MultiStageAssumptions(initial_growth_rate=0.10, terminal_growth=0.025),
        ),
        instrument=_base_instrument(),
        financial_bundle=_base_bundle(),
        latest_close=100.0,
    )
    target_px = base_res["scenarios"][1]["intrinsic_value_per_share"]

    req = DcfV2Request(
        instrument_id="600519.SH",
        valuation_date="2026-04-20",
        model_profile="nonfinancial_fcff.v1",
        discount_rate=0.10,
        assumptions=MultiStageAssumptions(initial_growth_rate=0.10, terminal_growth=0.025),
        reverse_dcf={"enabled": True, "target_price": target_px},
        monte_carlo={"enabled": True, "num_trials": 300, "seed": 12345},
    )
    r1 = engine.run_request(req, instrument=_base_instrument(), financial_bundle=_base_bundle(), latest_close=target_px)
    r2 = engine.run_request(req, instrument=_base_instrument(), financial_bundle=_base_bundle(), latest_close=target_px)

    assert r1["reverse_dcf"]["converged"] is True
    assert r1["reverse_dcf"]["implied_value"] == pytest.approx(0.10, abs=1e-3)
    assert r1["monte_carlo"]["p50"] == r2["monte_carlo"]["p50"]
    assert r1["monte_carlo"]["p10"] <= r1["monte_carlo"]["p50"] <= r1["monte_carlo"]["p90"]
    assert 0.0 <= r1["monte_carlo"]["prob_undervalued"] <= 1.0


@pytest.mark.asyncio
async def test_post_research_dcf_run_route(monkeypatch):
    fake_svc = SimpleNamespace(
        get_research_dcf_v2_valuation=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "calc_method": "institutional_dcf_v2",
                "calc_version": "professional_dcf.v2",
                "status": "success",
                "model_profile": "nonfinancial_fcff.v1",
                "enterprise_value": 1000.0,
                "equity_value": 900.0,
                "input_hash": "ih",
                "parameter_hash": "ph",
            }
        )
    )
    monkeypatch.setattr(engine_router, "get_data_manager", lambda: SimpleNamespace(dcf_orchestration_service=fake_svc))
    resp = await engine_router.run_research_dcf_v2(
        ResearchDcfV2RunRequest(instrument_id="600519.SH", model_profile="nonfinancial_fcff.v1")
    )
    assert resp.status == "success"
    assert resp.calc_version == "professional_dcf.v2"
    fake_svc.get_research_dcf_v2_valuation.assert_awaited_once()
