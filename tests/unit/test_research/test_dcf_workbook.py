import zipfile
from pathlib import Path

from research.dcf_workbook import REQUIRED_SHEETS
from research.valuation_service import ResearchValuationService


def _run_workbook_dcf(tmp_path):
    service = ResearchValuationService(
        {
            "dcf": {
                "professional": {
                    "workbook": {
                        "artifact_dir": str(tmp_path),
                        "artifact_ttl_hours": 1,
                        "default_style": "consulting_clean",
                    }
                }
            }
        }
    )
    return service.run_dcf(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-30",
            "revenue": 1000.0,
            "operating_profit": 180.0,
            "capital_expenditure": 60.0,
            "depreciation_and_amortization": 40.0,
            "change_in_working_capital": 10.0,
            "cash_and_equivalents": 100.0,
            "total_debt": 200.0,
            "shares_outstanding": 10.0,
        },
        latest_close=12.0,
        overrides={"valuation_date": "2026-04-18", "include_workbook": True},
    )


def test_dcf_workbook_builder_creates_required_xlsx_sheets_and_metadata(tmp_path):
    result = _run_workbook_dcf(tmp_path)

    workbook = result["workbook"]
    assert workbook["workbook_available"] is True
    assert workbook["workbook_artifact_id"].startswith("dcf_")
    assert workbook["style"] == "consulting_clean"
    assert workbook["generated_at"] < workbook["expires_at"]
    assert set(REQUIRED_SHEETS).issubset(set(workbook["sheets"]))

    artifact_path = Path(tmp_path) / f"{workbook['workbook_artifact_id']}.xlsx"
    assert "artifact_path" not in workbook
    with zipfile.ZipFile(artifact_path) as archive:
        names = set(archive.namelist())
        assert "[Content_Types].xml" in names
        assert "xl/workbook.xml" in names
        assert "xl/styles.xml" in names
        assert "xl/worksheets/sheet1.xml" in names
        workbook_xml = archive.read("xl/workbook.xml").decode("utf-8")
        styles_xml = archive.read("xl/styles.xml").decode("utf-8")
        cover_xml = archive.read("xl/worksheets/sheet1.xml").decode("utf-8")

    for sheet_name in REQUIRED_SHEETS:
        assert f'name="{sheet_name}"' in workbook_xml
    assert "FFE2F0D9" in styles_xml
    assert "FFFFE699" in styles_xml
    assert 'state="frozen"' in cover_xml
    assert "Professional DCF Model" in cover_xml
    assert "Formula Mode" in cover_xml

    import openpyxl

    wb = openpyxl.load_workbook(artifact_path, data_only=False)
    assert list(wb.sheetnames) == list(REQUIRED_SHEETS)
    assert str(wb["WACC"]["B5"].value).startswith("=")
    assert str(wb["WACC"]["B11"].value).startswith("=")
    assert str(wb["Forecast"]["D2"].value).startswith("=")
    assert str(wb["Forecast"]["L2"].value).startswith("=")
    assert str(wb["Valuation"]["B2"].value).startswith("=")
    assert str(wb["Valuation"]["B12"].value).startswith("=")
    assert str(wb["Sensitivity"]["B3"].value).startswith("=")


def test_dcf_workbook_contains_diagnostics_for_unavailable_result(tmp_path):
    service = ResearchValuationService(
        {"dcf": {"professional": {"workbook": {"artifact_dir": str(tmp_path)}}}}
    )

    result = service.run_dcf(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-30",
            "revenue": 1000.0,
            "operating_profit": 180.0,
            "shares_outstanding": 10.0,
        },
        latest_close=12.0,
        overrides={"valuation_date": "2026-04-18", "include_workbook": True},
    )

    assert result["status"] == "unavailable"
    artifact_path = Path(tmp_path) / f"{result['workbook']['workbook_artifact_id']}.xlsx"
    with zipfile.ZipFile(artifact_path) as archive:
        workbook_xml = archive.read("xl/workbook.xml").decode("utf-8")
        diagnostics_xml = archive.read("xl/worksheets/sheet9.xml").decode("utf-8")

    assert 'name="Diagnostics"' in workbook_xml
    assert "capital_expenditure_required" in diagnostics_xml


def _eval_xlsx_sheet_formulas(wb):
    """Independent Excel formula evaluator for DCF workbook parity verification."""
    import re

    cache = {}

    def _ref_val(sheet_name, coord):
        coord = coord.replace("$", "")
        key = (sheet_name, coord)
        if key in cache:
            return cache[key]
        raw = wb[sheet_name][coord].value
        if isinstance(raw, str) and raw.startswith("="):
            val = _eval_expr(sheet_name, raw[1:])
        else:
            val = raw
        cache[key] = val
        return val

    def _eval_sum(sheet_name, arg):
        m = re.fullmatch(r"([A-Za-z0-9_]+)!([A-Z]+)(\d+):([A-Z]+)(\d+)|([A-Z]+)(\d+):([A-Z]+)(\d+)", arg.strip())
        assert m, f"Unsupported SUM range: {arg}"
        if m.group(1):
            sh, c1, r1, c2, r2 = m.group(1), m.group(2), int(m.group(3)), m.group(4), int(m.group(5))
        else:
            sh, c1, r1, c2, r2 = sheet_name, m.group(6), int(m.group(7)), m.group(8), int(m.group(9))
        assert c1 == c2
        return sum(float(_ref_val(sh, f"{c1}{r}") or 0.0) for r in range(r1, r2 + 1))

    def _split_top_level_args(text):
        args, depth, buf = [], 0, []
        for ch in text:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            if ch == "," and depth == 0:
                args.append("".join(buf))
                buf = []
            else:
                buf.append(ch)
        args.append("".join(buf))
        return args

    def _eval_expr(sheet_name, expr):
        s = expr.strip()
        # Handle IF(cond, a, b)
        if s.upper().startswith("IF(") and s.endswith(")"):
            parts = _split_top_level_args(s[3:-1])
            assert len(parts) == 3, f"Bad IF: {s}"
            cond_s = parts[0].strip()
            cond_s = cond_s.replace("<>", "!=")
            cond = bool(_eval_expr(sheet_name, cond_s))
            return _eval_expr(sheet_name, parts[1] if cond else parts[2])
        # Handle AND(a, b, ...)
        if s.upper().startswith("AND(") and s.endswith(")"):
            parts = _split_top_level_args(s[4:-1])
            return all(bool(_eval_expr(sheet_name, p)) for p in parts)
        # Handle SUM(...)
        s = re.sub(
            r"SUM\(([^)]+)\)",
            lambda m: repr(float(_eval_sum(sheet_name, m.group(1)))),
            s,
            flags=re.IGNORECASE,
        )
        # Replace Sheet!$A$1 references
        s = re.sub(
            r"([A-Za-z_][A-Za-z0-9_]*)!\$?([A-Z]+)\$?(\d+)",
            lambda m: repr(float(_ref_val(m.group(1), f"{m.group(2)}{m.group(3)}") or 0.0)),
            s,
        )
        # Replace local $A$1 references
        s = re.sub(
            r"(?<![A-Za-z0-9_!])\$?([A-Z]+)\$?(\d+)(?![A-Za-z0-9_])",
            lambda m: repr(float(_ref_val(sheet_name, f"{m.group(1)}{m.group(2)}") or 0.0)),
            s,
        )
        # Convert Excel ^ to Python ** and single = to ==
        s = s.replace("^", "**")
        s = re.sub(r"(?<![<>!=])=(?!=)", "==", s)
        return float(eval(s, {"__builtins__": {}}, {}))

    return {
        "enterprise_value": _ref_val("Valuation", "B8"),
        "equity_value": _ref_val("Valuation", "B10"),
        "pv_tv": _ref_val("Valuation", "B7"),
        "intrinsic_value_per_share": _ref_val("Valuation", "B12"),
        "_eval_cell": _ref_val,
    }


def test_dcf_workbook_live_formula_parity_across_tv_methods_and_financial_models(tmp_path):
    import openpyxl
    import pytest
    from research.dcf.v2 import (
        DcfV2Request,
        InstitutionalDcfV2Engine,
        MultiStageAssumptions,
        TerminalValueConfig,
    )

    engine = InstitutionalDcfV2Engine(
        {"workbook": {"artifact_dir": str(tmp_path), "artifact_ttl_hours": 1, "default_style": "consulting_clean"}}
    )
    base_fin = {
        "report_period": "2025-12-31",
        "data_available_date": "2026-03-30",
        "revenue": 1000.0,
        "operating_profit": 250.0,
        "net_income": 180.0,
        "equity": 1000.0,
        "capital_expenditure": 60.0,
        "depreciation_and_amortization": 40.0,
        "change_in_working_capital": 10.0,
        "cash_and_equivalents": 150.0,
        "total_debt": 200.0,
        "net_capital": 450.0,
        "shares_outstanding": 10.0,
    }
    cases = [
        (
            "fcff_gordon_eoy",
            {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
            DcfV2Request(
                instrument_id="600519.SH",
                valuation_date="2026-04-20",
                model_profile="nonfinancial_fcff.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025, discounting_convention="end_of_year"),
                terminal_value=TerminalValueConfig(method="gordon_growth"),
                include_workbook=True,
            ),
        ),
        (
            "fcff_gordon_midyear",
            {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
            DcfV2Request(
                instrument_id="600519.SH",
                valuation_date="2026-04-20",
                model_profile="nonfinancial_fcff.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025, discounting_convention="mid_year"),
                terminal_value=TerminalValueConfig(method="gordon_growth"),
                include_workbook=True,
            ),
        ),
        (
            "fcff_exit_ev_ebitda",
            {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
            DcfV2Request(
                instrument_id="600519.SH",
                valuation_date="2026-04-20",
                model_profile="nonfinancial_fcff.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025, discounting_convention="mid_year"),
                terminal_value=TerminalValueConfig(method="exit_multiple", exit_ev_ebitda=12.0),
                include_workbook=True,
            ),
        ),
        (
            "fcff_exit_ev_ebit",
            {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
            DcfV2Request(
                instrument_id="600519.SH",
                valuation_date="2026-04-20",
                model_profile="nonfinancial_fcff.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025, discounting_convention="end_of_year"),
                terminal_value=TerminalValueConfig(method="exit_multiple", exit_ev_ebit=14.0),
                include_workbook=True,
            ),
        ),
        (
            "fcff_blended",
            {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
            DcfV2Request(
                instrument_id="600519.SH",
                valuation_date="2026-04-20",
                model_profile="nonfinancial_fcff.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025, discounting_convention="mid_year"),
                terminal_value=TerminalValueConfig(method="both", exit_ev_ebitda=12.0, gordon_weight=0.5),
                include_workbook=True,
            ),
        ),
        (
            "bank_ri",
            {"instrument_id": "600036.SH", "symbol": "600036", "exchange": "SSE", "name": "招商银行", "sw_l1_name": "银行"},
            DcfV2Request(
                instrument_id="600036.SH",
                valuation_date="2026-04-20",
                model_profile="bank_residual_income.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.03, discounting_convention="end_of_year"),
                include_workbook=True,
            ),
        ),
        (
            "broker_excess_cap",
            {"instrument_id": "600030.SH", "symbol": "600030", "exchange": "SSE", "name": "中信证券", "sw_l1_name": "非银金融", "sw_l2_name": "证券"},
            DcfV2Request(
                instrument_id="600030.SH",
                valuation_date="2026-04-20",
                model_profile="broker_excess_capital.v1",
                discount_rate=0.10,
                assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.03, discounting_convention="end_of_year"),
                include_workbook=True,
            ),
        ),
    ]
    for label, inst, req in cases:
        res = engine.run_request(req, instrument=inst, financial_bundle=base_fin, latest_close=120.0)
        assert res["status"] == "success", f"{label} failed: {res.get('missing_reason')}"
        artifact_path = Path(tmp_path) / f"{res['workbook']['workbook_artifact_id']}.xlsx"
        wb = openpyxl.load_workbook(artifact_path, data_only=False)
        ev_vals = _eval_xlsx_sheet_formulas(wb)
        base_iv = res["scenarios"][1]["intrinsic_value_per_share"]
        assert ev_vals["pv_tv"] == pytest.approx(res["terminal_value"], rel=1e-4), f"{label} PV TV mismatch"
        assert ev_vals["equity_value"] == pytest.approx(res["equity_value"], rel=1e-4), f"{label} Equity mismatch"
        assert ev_vals["intrinsic_value_per_share"] == pytest.approx(base_iv, rel=1e-4), f"{label} IV/sh mismatch"
        if res.get("enterprise_value") is not None:
            assert ev_vals["enterprise_value"] == pytest.approx(res["enterprise_value"], rel=1e-4), f"{label} EV mismatch"
        eval_cell = ev_vals["_eval_cell"]
        ws_sens = wb["Sensitivity"]
        # Verify ALL 25 cells of WACC x Terminal Growth matrix match Python engine < 1e-4
        sens_wg_map = {}
        for pt in res.get("sensitivity") or []:
            rk = pt.get("discount_rate") if pt.get("discount_rate") is not None else pt.get("wacc")
            gk = pt.get("terminal_growth")
            if rk is None:
                rk = pt.get("cost_of_equity")
            if rk is not None and gk is not None and pt.get("intrinsic_value_per_share") is not None:
                sens_wg_map[(round(float(rk), 4), round(float(gk), 4))] = float(pt["intrinsic_value_per_share"])
        if label in {"fcff_gordon_eoy", "fcff_gordon_midyear"}:
            assert len(sens_wg_map) == 25
            for r_idx in range(3, 8):
                r_val = round(float(ws_sens.cell(row=r_idx, column=1).value), 4)
                for c_idx in range(2, 7):
                    g_val = round(float(ws_sens.cell(row=2, column=c_idx).value), 4)
                    coord = f"{chr(64 + c_idx)}{r_idx}"
                    got = float(eval_cell("Sensitivity", coord))
                    exp = sens_wg_map[(r_val, g_val)]
                    assert got == pytest.approx(exp, rel=1e-4), f"{label} WACCxG {coord} ({r_val},{g_val}) mismatch: {got} vs {exp}"
        if label in {"fcff_exit_ev_ebitda", "fcff_exit_ev_ebit"}:
            # Verify ALL 25 cells of second live matrix (WACC x Exit Multiple) match Python engine < 1e-4
            assert "Exit Multiple" in str(ws_sens.cell(row=9, column=1).value)
            sens_wm_map = {
                (round(float(pt["discount_rate"]), 4), round(float(pt["exit_multiple"]), 4)): float(pt["intrinsic_value_per_share"])
                for pt in (res.get("sensitivity_exit_multiple") or [])
                if pt.get("discount_rate") is not None and pt.get("exit_multiple") is not None and pt.get("intrinsic_value_per_share") is not None
            }
            assert len(sens_wm_map) == 25
            for r_idx in range(11, 16):
                r_val = round(float(ws_sens.cell(row=r_idx, column=1).value), 4)
                for c_idx in range(2, 7):
                    m_val = round(float(ws_sens.cell(row=10, column=c_idx).value), 4)
                    coord = f"{chr(64 + c_idx)}{r_idx}"
                    got = float(eval_cell("Sensitivity", coord))
                    exp = sens_wm_map[(r_val, m_val)]
                    assert got == pytest.approx(exp, rel=1e-4), f"{label} WACCxMult {coord} ({r_val},{m_val}) mismatch: {got} vs {exp}"
        if label == "fcff_blended":
            # Verify blended exit-multiple center cell matches Valuation!B12
            assert "Exit Multiple" in str(ws_sens.cell(row=9, column=1).value)
            center_val = float(eval_cell("Sensitivity", "D13"))
            assert center_val == pytest.approx(base_iv, rel=1e-4)
        if label == "broker_excess_cap":
            # Verify Sensitivity center cell (D5: base Ke, base g) matches Valuation!B12 (including excess capital)
            assert "+Valuation!$B$9" in str(ws_sens["D5"].value)
            assert float(eval_cell("Sensitivity", "D5")) == pytest.approx(base_iv, rel=1e-4)
