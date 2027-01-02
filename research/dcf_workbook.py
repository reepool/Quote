"""Institutional live-formula Excel (.xlsx) workbook builder powered by openpyxl."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


REQUIRED_SHEETS: Tuple[str, ...] = (
    "Cover",
    "Assumptions",
    "Financials",
    "Forecast",
    "WACC",
    "Valuation",
    "Scenarios",
    "Sensitivity",
    "Diagnostics",
    "Lineage",
)

# Consulting clean visual palette (preserved for institutional continuity & tests).
COLOR_NAVY = "FF1F4E78"
COLOR_BLUE_TINT = "FFD9EAF7"
COLOR_GREEN_TINT = "FFE2F0D9"
COLOR_YELLOW_TINT = "FFFFE699"


@dataclass(frozen=True)
class DcfWorkbookArtifact:
    artifact_id: str
    path: Path
    generated_at: str
    expires_at: str
    style: str
    warnings: Tuple[str, ...]
    sheets: Tuple[str, ...]


class DcfWorkbookBuilder:
    """Build an auditable institutional DCF workbook with live Excel formulas."""

    required_sheets = REQUIRED_SHEETS

    def __init__(
        self,
        *,
        artifact_dir: Path | str,
        style: str = "consulting_clean",
        ttl_hours: int = 24,
    ) -> None:
        self.artifact_dir = Path(artifact_dir)
        self.style = style or "consulting_clean"
        self.ttl_hours = int(ttl_hours or 24)

    def build(self, result: Dict[str, Any]) -> DcfWorkbookArtifact:
        import openpyxl
        from openpyxl.styles import Font, PatternFill
        from openpyxl.utils import get_column_letter

        self.artifact_dir.mkdir(parents=True, exist_ok=True)
        generated_at_dt = datetime.now(timezone.utc).replace(microsecond=0)
        expires_at_dt = generated_at_dt + timedelta(hours=self.ttl_hours)
        artifact_id = self._artifact_id(result)
        path = self.artifact_dir / f"{artifact_id}.xlsx"

        wb = openpyxl.Workbook()
        # Remove default sheet after creating ours
        default_ws = wb.active

        styles = {
            "header_fill": PatternFill(start_color=COLOR_NAVY, end_color=COLOR_NAVY, fill_type="solid"),
            "label_fill": PatternFill(start_color=COLOR_BLUE_TINT, end_color=COLOR_BLUE_TINT, fill_type="solid"),
            "calc_fill": PatternFill(start_color=COLOR_GREEN_TINT, end_color=COLOR_GREEN_TINT, fill_type="solid"),
            "highlight_fill": PatternFill(start_color=COLOR_YELLOW_TINT, end_color=COLOR_YELLOW_TINT, fill_type="solid"),
            "title_font": Font(name="Aptos", size=14, bold=True, color="FFFFFFFF"),
            "header_font": Font(name="Aptos", size=10, bold=True, color="FFFFFFFF"),
            "label_font": Font(name="Aptos", size=10, bold=True),
            "body_font": Font(name="Aptos", size=10),
        }

        status = str(result.get("status") or "").lower()
        is_live = status in {"success", "partial"}

        sheets_map = {name: wb.create_sheet(title=name) for name in REQUIRED_SHEETS}
        wb.remove(default_ws)

        self._write_cover(sheets_map["Cover"], result, is_live, styles)
        assumption_refs = self._write_assumptions(sheets_map["Assumptions"], result, is_live, styles)
        self._write_financials(sheets_map["Financials"], result, styles)
        wacc_refs = self._write_wacc(sheets_map["WACC"], result, is_live, styles)
        forecast_meta = self._write_forecast(
            sheets_map["Forecast"], result, is_live, assumption_refs, wacc_refs, styles
        )
        val_refs = self._write_valuation(
            sheets_map["Valuation"], result, is_live, assumption_refs, wacc_refs, forecast_meta, styles
        )
        self._write_scenarios(sheets_map["Scenarios"], result, styles)
        self._write_sensitivity(
            sheets_map["Sensitivity"], result, is_live, wacc_refs, val_refs, forecast_meta, styles
        )
        self._write_diagnostics(sheets_map["Diagnostics"], result, is_live, styles)
        self._write_lineage(sheets_map["Lineage"], result, styles)

        for ws in sheets_map.values():
            ws.freeze_panes = "B2"
            ws.column_dimensions["A"].width = 28
            for col_idx in range(2, max(ws.max_column + 1, 16)):
                ws.column_dimensions[get_column_letter(col_idx)].width = 18

        wb.save(path)

        return DcfWorkbookArtifact(
            artifact_id=artifact_id,
            path=path,
            generated_at=generated_at_dt.isoformat(),
            expires_at=expires_at_dt.isoformat(),
            style=self.style,
            warnings=(),
            sheets=REQUIRED_SHEETS,
        )

    def _write_cover(self, ws: Any, result: Dict[str, Any], is_live: bool, styles: Dict[str, Any]) -> None:
        formula_mode = (
            "Live Excel Formulas (openpyxl) across WACC, Forecast, Valuation, Sensitivity"
            if is_live
            else "Static diagnostics mode (unavailable result; no broken formulas)"
        )
        rows = [
            ["Professional DCF Model", ""],
            ["Instrument", result.get("instrument_id")],
            ["Symbol", result.get("symbol")],
            ["Exchange", result.get("exchange")],
            ["Valuation Date", result.get("valuation_date")],
            ["Model Profile", result.get("model_profile")],
            ["Calculation Version", result.get("calc_version")],
            ["Status", result.get("status")],
            ["Readiness", (result.get("readiness") or {}).get("level")],
            ["Discounting Convention", result.get("discounting_convention") or "end_of_year"],
            ["Formula Mode", formula_mode],
            ["Disclaimer", "For research review only; not investment advice."],
        ]
        self._write_rows(ws, rows, styles, header_title=True)

    def _write_assumptions(
        self, ws: Any, result: Dict[str, Any], is_live: bool, styles: Dict[str, Any]
    ) -> Dict[str, str]:
        assumptions = result.get("assumptions") or {}
        base = self._base_scenario(result) or {}
        forecast_rows = result.get("forecast_rows") or []
        first_row = forecast_rows[0] if forecast_rows else {}

        rows: List[List[Any]] = [
            ["Assumption", "Value", "Source", "Primary Source", "As Of", "Quality", "Fallback"]
        ]
        for key, value in assumptions.items():
            if key == "wacc" or not isinstance(value, dict):
                continue
            rows.append(
                [
                    key,
                    value.get("value"),
                    value.get("source"),
                    value.get("primary_source"),
                    value.get("as_of_date"),
                    value.get("quality_flag"),
                    value.get("fallback_used"),
                ]
            )

        refs: Dict[str, str] = {}
        if is_live:
            rows.append(["", "", "", "", "", "", ""])
            rows.append(["Live Model Drivers", "Value", "Notes", "", "", "", ""])

            def _add_driver(key: str, label: str, val: Any, note: str = "") -> None:
                row_idx = len(rows) + 1
                rows.append([label, val, note, "", "", "", ""])
                refs[key] = f"Assumptions!$B${row_idx}"

            first_rev = self._num(first_row.get("revenue"))
            first_g = self._num(first_row.get("revenue_growth"))
            start_rev = (
                first_rev / (1.0 + first_g)
                if (first_rev is not None and first_g is not None and (1.0 + first_g) != 0)
                else self._num(result.get("base_cash_flow")) or 0.0
            )
            term_g = self._num(base.get("terminal_growth"))
            if term_g is None:
                term_g = 0.025
            disc_offset = 0.5 if result.get("discounting_convention") == "mid_year" else 0.0
            net_debt = self._num((result.get("net_debt_adjustment") or {}).get("net_debt")) or 0.0
            shares = self._num(result.get("shares_outstanding")) or 1.0
            latest_close = self._num(result.get("latest_close")) or 0.0
            tax_rate = self._num((assumptions.get("wacc") or {}).get("tax_rate"))
            if tax_rate is None:
                tax_rate = self._num(first_row.get("tax_rate"))
            if tax_rate is None:
                tax_rate = 0.25

            _add_driver("starting_revenue", "Starting Revenue / Base CF", start_rev, "Base period anchor")
            _add_driver("terminal_growth", "Terminal Growth Rate", term_g, "Long-run steady state g")
            _add_driver("tax_rate", "Effective Tax Rate", tax_rate, "Corporate tax rate")
            _add_driver("discount_offset", "Discount Timing Offset", disc_offset, "0.5=mid_year, 0=end_of_year")
            _add_driver("net_debt", "Net Debt", net_debt, "Enterprise to Equity bridge")
            _add_driver("shares", "Shares Outstanding", shares, "Diluted share count")
            _add_driver("latest_close", "Latest Close", latest_close, "Reference market price")

            tv_detail = result.get("terminal_value_detail") or {}
            tv_method_sel = str(tv_detail.get("method_selected") or tv_detail.get("method_requested") or "gordon_growth")
            exit_mult = self._num(tv_detail.get("exit_multiple_used")) or 0.0
            gordon_w = self._num(tv_detail.get("gordon_weight"))
            if gordon_w is None:
                gordon_w = 0.5
            excess_cap = self._num((result.get("financial_model_diagnostics") or {}).get("excess_capital")) or 0.0
            _add_driver("tv_method", "Terminal Value Method", tv_method_sel, "gordon_growth / exit_multiple / blended_dual_tv")
            _add_driver("exit_multiple", "Exit Multiple", exit_mult, str(tv_detail.get("exit_basis") or "ev_ebitda"))
            _add_driver("gordon_weight", "Gordon TV Weight", gordon_w, "Blend weight for Gordon TV")
            _add_driver("excess_capital", "Broker Excess Capital", excess_cap, "Add-back for broker_excess_capital.v1")

        self._write_rows(ws, rows, styles)
        for ref in refs.values():
            cell_coord = ref.split("!")[-1]
            ws[cell_coord].fill = styles["highlight_fill"]
        return refs

    def _write_financials(self, ws: Any, result: Dict[str, Any], styles: Dict[str, Any]) -> None:
        lineage = result.get("lineage") or {}
        rows = [
            ["Field", "Value"],
            ["Base Cash Flow", result.get("base_cash_flow")],
            ["Base Cash Flow Source", result.get("base_cash_flow_source")],
            ["Shares Outstanding", result.get("shares_outstanding")],
            ["Latest Close", result.get("latest_close")],
            ["Data Available Cutoff", result.get("data_available_cutoff")],
            ["Financial Lineage", self._json(lineage.get("financial"))],
            ["Formula Source", "Financial statement facts and configured/manual overrides"],
        ]
        self._write_rows(ws, rows, styles)

    def _write_wacc(
        self, ws: Any, result: Dict[str, Any], is_live: bool, styles: Dict[str, Any]
    ) -> Dict[str, str]:
        wacc = ((result.get("assumptions") or {}).get("wacc")) or {}
        if not is_live or not wacc:
            rows = self._key_value_rows(wacc)
            self._write_rows(ws, rows, styles)
            return {}

        rf = self._num(wacc.get("risk_free_rate")) or 0.02
        beta = self._num(wacc.get("beta")) or 1.0
        erp = self._num(wacc.get("equity_risk_premium")) or 0.06
        kd = self._num(wacc.get("cost_of_debt")) or 0.045
        tax = self._num(wacc.get("tax_rate"))
        if tax is None:
            tax = 0.25
        eq_w = self._num(wacc.get("equity_weight"))
        if eq_w is None:
            eq_w = 0.8

        rows: List[List[Any]] = [
            ["Component", "Value", "Notes"],
            ["Risk-Free Rate (Rf)", rf, "Input"],
            ["Beta", beta, str(wacc.get("beta_source") or "local_or_default")],
            ["Equity Risk Premium (ERP)", erp, "Input"],
            ["Cost of Equity (Ke)", "=B2+B3*B4", "CAPM: Rf + Beta * ERP"],
            ["Pre-Tax Cost of Debt (Kd)", kd, str(wacc.get("cost_of_debt_source") or "")],
            ["Effective Tax Rate (T)", tax, str(wacc.get("tax_rate_source") or "")],
            ["After-Tax Cost of Debt", "=B6*(1-B7)", "Kd * (1 - T)"],
            ["Equity Weight (We)", eq_w, str(wacc.get("capital_structure_source") or "")],
            ["Debt Weight (Wd)", "=1-B9", "1 - We"],
            ["WACC", "=B9*B5+B10*B8", "Weighted Average Cost of Capital"],
        ]
        ke_cell = "WACC!$B$5"
        extra_pct_rows: List[int] = []
        if wacc.get("cost_of_equity_override") is not None:
            rows.append(["Cost of Equity Override", float(wacc["cost_of_equity_override"]), "Explicit Ke override"])
            ke_row = len(rows)
            ke_cell = f"WACC!$B${ke_row}"
            rows[10][1] = f"=B9*B{ke_row}+B10*B8"
            extra_pct_rows.append(ke_row)
        if wacc.get("discount_rate_override") is not None:
            rows.append(["Discount Rate Override", float(wacc["discount_rate_override"]), "Explicit override"])
            wacc_row = len(rows)
            wacc_cell = f"WACC!$B${wacc_row}"
            extra_pct_rows.append(wacc_row)
        else:
            wacc_cell = "WACC!$B$11"

        rows.append(["Market Cap", wacc.get("market_cap"), "Capital structure input"])
        rows.append(["Total Debt", wacc.get("total_debt"), "Capital structure input"])

        self._write_rows(ws, rows, styles)
        for coord in ("B5", "B8", "B10", "B11"):
            ws[coord].fill = styles["calc_fill"]
            ws[coord].number_format = "0.00%"
        for extra_r in extra_pct_rows:
            ws[f"B{extra_r}"].fill = styles["highlight_fill"]
            ws[f"B{extra_r}"].number_format = "0.00%"
        ws["B11"].fill = styles["highlight_fill"]
        ws["B11"].font = styles["label_font"]
        return {"ke": ke_cell, "wacc": wacc_cell, "tax_rate": "WACC!$B$7"}

    def _write_forecast(
        self,
        ws: Any,
        result: Dict[str, Any],
        is_live: bool,
        assumption_refs: Dict[str, str],
        wacc_refs: Dict[str, str],
        styles: Dict[str, Any],
    ) -> Dict[str, Any]:
        forecast_rows = list(result.get("forecast_rows") or [])
        if not is_live or not forecast_rows:
            self._write_rows(ws, self._table_rows(forecast_rows), styles)
            return {"mode": "none", "count": 0}

        sample = forecast_rows[0]
        wacc_cell = wacc_refs.get("wacc", "WACC!$B$11")
        ke_cell = wacc_refs.get("ke", "WACC!$B$5")
        offset_cell = assumption_refs.get("discount_offset", "Assumptions!$B$1")
        start_rev_cell = assumption_refs.get("starting_revenue", "Assumptions!$B$1")
        tax_cell = wacc_refs.get("tax_rate", "WACC!$B$7")

        # FCFF-family live formula schedule
        if "fcff" in sample and "revenue" in sample:
            headers = [
                "Year", "Stage", "Revenue Growth", "Revenue", "Operating Margin",
                "EBIT", "Tax Rate", "NOPAT", "D&A", "Capex",
                "Delta NWC", "FCFF", "Discount Period", "Discount Factor", "PV of FCFF", "EBITDA",
            ]
            rows: List[List[Any]] = [headers]
            for idx, item in enumerate(forecast_rows, start=2):
                prev_rev = start_rev_cell if idx == 2 else f"D{idx - 1}"
                rows.append(
                    [
                        item.get("year", idx - 1),
                        item.get("stage", "explicit"),
                        self._num(item.get("revenue_growth")) or 0.0,
                        f"={prev_rev}*(1+C{idx})",
                        self._num(item.get("operating_margin")) or 0.0,
                        f"=D{idx}*E{idx}",
                        f"={tax_cell}",
                        f"=F{idx}*(1-G{idx})",
                        self._num(item.get("depreciation_and_amortization")) or 0.0,
                        self._num(item.get("capital_expenditure")) or 0.0,
                        self._num(item.get("change_in_working_capital")) or 0.0,
                        f"=H{idx}+I{idx}-J{idx}-K{idx}",
                        f"=A{idx}-{offset_cell}",
                        f"=1/(1+{wacc_cell})^M{idx}",
                        f"=L{idx}*N{idx}",
                        f"=F{idx}+I{idx}",
                    ]
                )
            last_data = len(rows)
            rows.append(
                [
                    "Total", "", "", "", "", "", "", "", "", "", "", "", "", "",
                    f"=SUM(O2:O{last_data})", "",
                ]
            )
            self._write_rows(ws, rows, styles)
            for r in range(2, last_data + 1):
                for col in ("D", "F", "H", "L", "M", "N", "O", "P"):
                    ws[f"{col}{r}"].fill = styles["calc_fill"]
                for col in ("C", "E", "G"):
                    ws[f"{col}{r}"].number_format = "0.00%"
            ws[f"O{last_data + 1}"].fill = styles["highlight_fill"]
            ws[f"O{last_data + 1}"].font = styles["label_font"]
            total_yrs = float(len(forecast_rows))
            return {
                "mode": "fcff",
                "count": len(forecast_rows),
                "last_data_row": last_data,
                "pv_sum_cell": f"Forecast!O{last_data + 1}",
                "terminal_cf_cell": f"Forecast!L{last_data}",
                "terminal_ebit_cell": f"Forecast!F{last_data}",
                "terminal_ebitda_cell": f"Forecast!P{last_data}",
                "discount_rate_cell": wacc_cell,
                "discount_years": total_yrs - (0.5 if result.get("discounting_convention") == "mid_year" else 0.0),
                "exit_discount_years": total_yrs,
            }

        # Bank / Broker Residual Income live formula schedule
        if "residual_income" in sample and "beginning_book_equity" in sample:
            headers = [
                "Year", "Stage", "Beg Book Equity", "ROE", "Net Income",
                "Payout Ratio", "Dividend", "Cost of Equity", "Equity Charge",
                "Residual Income", "Discount Period", "Discount Factor", "PV of RI", "End Book Equity",
            ]
            rows = [headers]
            for idx, item in enumerate(forecast_rows, start=2):
                beg_book = (self._num(item.get("beginning_book_equity")) or 0.0) if idx == 2 else f"=N{idx - 1}"
                rows.append(
                    [
                        item.get("year", idx - 1),
                        item.get("stage", "explicit"),
                        beg_book,
                        self._num(item.get("roe")) or 0.0,
                        f"=C{idx}*D{idx}",
                        self._num(item.get("payout_ratio")) or 0.3,
                        f"=E{idx}*F{idx}",
                        f"={ke_cell}",
                        f"=C{idx}*H{idx}",
                        f"=E{idx}-I{idx}",
                        f"=A{idx}-{offset_cell}",
                        f"=1/(1+{ke_cell})^K{idx}",
                        f"=J{idx}*L{idx}",
                        f"=C{idx}+E{idx}-G{idx}",
                    ]
                )
            last_data = len(rows)
            rows.append(["Total", "", "", "", "", "", "", "", "", "", "", "", f"=SUM(M2:M{last_data})", ""])
            self._write_rows(ws, rows, styles)
            return {
                "mode": "residual_income",
                "count": len(forecast_rows),
                "last_data_row": last_data,
                "starting_equity_cell": "Forecast!C2",
                "pv_sum_cell": f"Forecast!M{last_data + 1}",
                "terminal_cf_cell": f"Forecast!J{last_data}",
                "discount_rate_cell": ke_cell,
                "discount_years": len(forecast_rows) - (0.5 if result.get("discounting_convention") == "mid_year" else 0.0),
            }

        # FCFE / Distribution live formula schedule
        cf_key = "fcfe" if "fcfe" in sample else ("distribution" if "distribution" in sample else None)
        if cf_key:
            g_key = f"{cf_key}_growth"
            headers = ["Year", "Stage", "Growth", cf_key.upper(), "Discount Period", "Discount Factor", f"PV of {cf_key.upper()}"]
            rows = [headers]
            for idx, item in enumerate(forecast_rows, start=2):
                cf_val = (self._num(item.get(cf_key)) or 0.0) if idx == 2 else f"=D{idx - 1}*(1+C{idx})"
                rows.append(
                    [
                        item.get("year", idx - 1),
                        item.get("stage", "explicit"),
                        self._num(item.get(g_key)) or 0.0,
                        cf_val,
                        f"=A{idx}-{offset_cell}",
                        f"=1/(1+{ke_cell})^E{idx}",
                        f"=D{idx}*F{idx}",
                    ]
                )
            last_data = len(rows)
            rows.append(["Total", "", "", "", "", "", f"=SUM(G2:G{last_data})"])
            self._write_rows(ws, rows, styles)
            return {
                "mode": cf_key,
                "count": len(forecast_rows),
                "last_data_row": last_data,
                "pv_sum_cell": f"Forecast!G{last_data + 1}",
                "terminal_cf_cell": f"Forecast!D{last_data}",
                "discount_rate_cell": ke_cell,
                "discount_years": len(forecast_rows) - (0.5 if result.get("discounting_convention") == "mid_year" else 0.0),
            }

        self._write_rows(ws, self._table_rows(forecast_rows), styles)
        return {"mode": "static", "count": len(forecast_rows)}

    def _write_valuation(
        self,
        ws: Any,
        result: Dict[str, Any],
        is_live: bool,
        assumption_refs: Dict[str, str],
        wacc_refs: Dict[str, str],
        forecast_meta: Dict[str, Any],
        styles: Dict[str, Any],
    ) -> Dict[str, str]:
        net_debt = result.get("net_debt_adjustment") or {}
        if not is_live:
            rows = [
                ["Metric", "Value"],
                ["Enterprise Value", result.get("enterprise_value")],
                ["Equity Value", result.get("equity_value")],
                ["Terminal Value PV", result.get("terminal_value")],
                ["Terminal Value %", result.get("terminal_value_pct")],
                ["Intrinsic Value / Share", self._base_intrinsic_value(result)],
                ["Net Debt", net_debt.get("net_debt")],
            ]
            self._write_rows(ws, rows, styles)
            return {}

        tg_cell = assumption_refs.get("terminal_growth", "Assumptions!$B$2")
        nd_cell = assumption_refs.get("net_debt", "Assumptions!$B$5")
        sh_cell = assumption_refs.get("shares", "Assumptions!$B$6")
        px_cell = assumption_refs.get("latest_close", "Assumptions!$B$7")

        mode = forecast_meta.get("mode")
        disc_years = float(forecast_meta.get("discount_years") or 5.0)
        exit_disc_years = float(forecast_meta.get("exit_discount_years") or disc_years)
        tv_detail = result.get("terminal_value_detail") or {}
        tv_method = str(tv_detail.get("method_selected") or tv_detail.get("method_requested") or "gordon_growth")
        exit_basis = str(tv_detail.get("exit_basis") or "ev_ebitda")
        exit_mult_cell = assumption_refs.get("exit_multiple", "Assumptions!$B$9")
        gw_cell = assumption_refs.get("gordon_weight", "Assumptions!$B$10")
        exc_cap_cell = assumption_refs.get("excess_capital", "Assumptions!$B$11")
        is_broker = str(result.get("model_profile") or "") == "broker_excess_capital.v1"

        if mode in {"fcff", "fcfe", "distribution", "residual_income"}:
            pv_sum_ref = forecast_meta["pv_sum_cell"]
            term_cf_ref = forecast_meta["terminal_cf_cell"]
            r_ref = forecast_meta["discount_rate_cell"]

            exit_metric_ref = (
                forecast_meta.get("terminal_ebit_cell")
                if exit_basis == "ev_ebit"
                else forecast_meta.get("terminal_ebitda_cell")
            )
            use_exit = mode == "fcff" and exit_metric_ref is not None and tv_method in {"exit_multiple", "blended_dual_tv", "both"}
            if tv_method == "exit_multiple" and use_exit:
                pv_tv_formula = f"=({exit_metric_ref}*{exit_mult_cell})/((1+B5)^{exit_disc_years})"
                pv_tv_note = f"Exit Multiple ({exit_basis}) discounted at full year {exit_disc_years}"
            elif tv_method in {"blended_dual_tv", "both"} and use_exit:
                pv_tv_formula = (
                    f"={gw_cell}*(B6/((1+B5)^{disc_years}))"
                    f"+(1-{gw_cell})*(({exit_metric_ref}*{exit_mult_cell})/((1+B5)^{exit_disc_years}))"
                )
                pv_tv_note = f"Blended Gordon ({disc_years}) + Exit Multiple ({exit_disc_years})"
            else:
                pv_tv_formula = f"=B6/((1+B5)^{disc_years})"
                pv_tv_note = f"Gordon TV discounted at {disc_years} yrs"

            if mode == "fcff":
                ev_formula = "=B2+B7"
                nd_formula = f"={nd_cell}"
                eq_formula = "=B8-B9"
            elif mode == "residual_income":
                start_eq = forecast_meta["starting_equity_cell"]
                ev_formula = 0.0
                if is_broker:
                    nd_formula = f"={exc_cap_cell}"
                    eq_formula = f"={start_eq}+B2+B7+{exc_cap_cell}"
                else:
                    nd_formula = f"={nd_cell}"
                    eq_formula = f"={start_eq}+B2+B7"
            else:
                ev_formula = 0.0
                nd_formula = f"={nd_cell}"
                eq_formula = "=B2+B7"

            rows = [
                ["Metric", "Value", "Formula Notes"],
                ["PV of Explicit Cash Flows", f"={pv_sum_ref}", "Sum of discounted forecast cash flows"],
                ["Terminal Year Cash Flow", f"={term_cf_ref}", "Final projected period CF"],
                ["Terminal Growth Rate (g)", f"={tg_cell}", "Steady-state perpetual growth"],
                ["Discount Rate (WACC/Ke)", f"={r_ref}", "From WACC tab"],
                ["Gordon Terminal Value", "=IF(B5>B4,B3*(1+B4)/(B5-B4),0)", "CF_n * (1 + g) / (r - g)"],
                ["PV of Terminal Value", pv_tv_formula, pv_tv_note],
                ["Enterprise Value", ev_formula, "PV Explicit + PV TV (EV models)"],
                ["Excess Capital" if is_broker else "Net Debt", nd_formula, "Broker excess capital add-back" if is_broker else "Debt + Leases + Pref + MI - Cash"],
                ["Equity Value", eq_formula, "EV - Net Debt (or Equity CF sum + excess capital)"],
                ["Shares Outstanding", f"={sh_cell}", "Diluted shares"],
                ["Intrinsic Value / Share", "=IF(B11>0,B10/B11,0)", "Equity Value / Shares"],
                ["Latest Close", f"={px_cell}", "Market reference price"],
                ["Upside / (Downside)", "=IF(B13>0,B12/B13-1,0)", "Intrinsic / Close - 1"],
                ["Terminal Value % of EV", "=IF(B8<>0,B7/B8,0)", "PV TV / EV"],
            ]
            if mode == "fcff" and exit_metric_ref is not None:
                rows.append(["Terminal TV Method", tv_method, "Selected TV method"])
                rows.append([f"Terminal {exit_basis.upper()} Metric", f"={exit_metric_ref}", "From Forecast tab"])
                rows.append(["Exit Multiple", f"={exit_mult_cell}", exit_basis])
                rows.append(["Exit Multiple TV (Undiscounted)", f"={exit_metric_ref}*{exit_mult_cell}", "Metric * Exit Multiple"])
                rows.append(["PV of Exit Multiple TV", f"=({exit_metric_ref}*{exit_mult_cell})/((1+B5)^{exit_disc_years})", f"Discounted at {exit_disc_years} yrs"])
                rows.append(["PV of Gordon TV", f"=B6/((1+B5)^{disc_years})", f"Discounted at {disc_years} yrs"])
                rows.append(["Gordon Weight", f"={gw_cell}", "Weight applied in blended mode"])
            if is_broker:
                rows.append(["Broker Excess Capital", f"={exc_cap_cell}", "Net capital excess add-back"])
        else:
            # Profile-specific direct bridge (insurance EV+NBV, real estate RNAV, holdco SOTP)
            eq_val = self._num(result.get("equity_value")) or 0.0
            ev_val = self._num(result.get("enterprise_value")) or 0.0
            rows = [
                ["Metric", "Value", "Formula Notes"],
                ["PV of Explicit Cash Flows", 0.0, "Static Profile Bridge (Python Engine)"],
                ["Terminal Year Cash Flow", self._num(result.get("base_cash_flow")) or 0.0, "Static Profile Bridge (Python Engine)"],
                ["Terminal Growth Rate (g)", f"={tg_cell}", "Reference growth"],
                ["Discount Rate (WACC/Ke)", f"={wacc_refs.get('wacc', 'WACC!$B$11')}", "Reference rate"],
                ["Gordon Terminal Value", self._num(result.get("terminal_value")) or 0.0, "Static Profile Bridge (Python Engine)"],
                ["PV of Terminal Value", self._num(result.get("terminal_value")) or 0.0, "Static Profile Bridge (Python Engine)"],
                ["Enterprise Value", ev_val, "Static Profile Bridge (Python Engine)"],
                ["Net Debt", f"={nd_cell}", "Dynamic Formula"],
                ["Equity Value", eq_val, "Static Profile Bridge (Python Engine)"],
                ["Shares Outstanding", f"={sh_cell}", "Dynamic Formula"],
                ["Intrinsic Value / Share", "=IF(B11>0,B10/B11,0)", "Dynamic Formula"],
                ["Latest Close", f"={px_cell}", "Dynamic Formula"],
                ["Upside / (Downside)", "=IF(B13>0,B12/B13-1,0)", "Dynamic Formula"],
                ["Terminal Value % of EV", "=IF(B8<>0,B7/B8,0)", "Dynamic Formula"],
            ]

        rows.append(["", "", ""])
        rows.append(["Net Debt Bridge Detail", "Value", ""])
        for label, key in (
            ("Cash And Equivalents", "cash_and_equivalents"),
            ("Total Debt", "total_debt"),
            ("Lease Liabilities", "lease_liabilities"),
            ("Preferred Equity", "preferred_equity"),
            ("Minority Interest", "minority_interest"),
            ("Non Operating Assets", "non_operating_assets"),
        ):
            rows.append([label, net_debt.get(key), ""])

        if result.get("reverse_dcf"):
            rev = result["reverse_dcf"]
            rows.append(["Reverse DCF Implied Driver", rev.get("implied_value"), str(rev.get("driver") or "")])
        if result.get("monte_carlo"):
            mc = result["monte_carlo"]
            rows.append(["Monte Carlo P50", mc.get("p50"), f"seed={mc.get('seed')}"])
            rows.append(["Monte Carlo Prob Undervalued", mc.get("prob_undervalued"), ""])

        self._write_rows(ws, rows, styles)
        for coord in ("B2", "B6", "B7", "B8", "B10", "B12", "B14", "B15"):
            ws[coord].fill = styles["calc_fill"]
        ws["B12"].fill = styles["highlight_fill"]
        ws["B12"].font = styles["label_font"]
        ws["B14"].number_format = "0.00%"
        ws["B15"].number_format = "0.00%"
        return {
            "pv_explicit": "Valuation!$B$2",
            "terminal_cf": "Valuation!$B$3",
            "net_debt": "Valuation!$B$9",
            "shares": "Valuation!$B$11",
            "gordon_weight": gw_cell,
            "disc_years": str(disc_years),
            "mode": str(mode or "static"),
        }

    def _write_scenarios(self, ws: Any, result: Dict[str, Any], styles: Dict[str, Any]) -> None:
        scenarios = []
        for sc in result.get("scenarios") or []:
            scenarios.append(
                {
                    k: v
                    for k, v in sc.items()
                    if k not in {"forecast_rows", "projected_cash_flows", "terminal_value_detail", "roic_consistency"}
                }
            )
        self._write_rows(ws, self._table_rows(scenarios), styles)

    def _write_sensitivity(
        self,
        ws: Any,
        result: Dict[str, Any],
        is_live: bool,
        wacc_refs: Dict[str, str],
        val_refs: Dict[str, str],
        forecast_meta: Dict[str, Any],
        styles: Dict[str, Any],
    ) -> None:
        if not is_live or not val_refs:
            self._write_rows(ws, self._table_rows(result.get("sensitivity") or []), styles)
            return

        wacc = ((result.get("assumptions") or {}).get("wacc")) or {}
        base = self._base_scenario(result) or {}
        base_r = self._num(base.get("discount_rate")) or self._num(wacc.get("wacc")) or 0.09
        base_g = self._num(base.get("terminal_growth")) or 0.025
        disc_years = val_refs["disc_years"]
        mode = val_refs["mode"]

        r_vals = [round(base_r + d, 6) for d in (-0.01, -0.005, 0.0, 0.005, 0.01) if base_r + d > 0.005]
        g_vals = [round(base_g + d, 6) for d in (-0.01, -0.005, 0.0, 0.005, 0.01)]
        last_data = int(forecast_meta.get("last_data_row") or (1 + int(forecast_meta.get("count") or 0)))

        def _explicit_pv_expr(r_cell: str) -> str:
            if last_data < 2:
                return "Valuation!$B$2"
            if mode == "fcff":
                return "+".join(
                    f"(Forecast!$L${r}/((1+{r_cell})^Forecast!$M${r}))"
                    for r in range(2, last_data + 1)
                )
            if mode == "residual_income":
                return "+".join(
                    f"(Forecast!$J${r}/((1+{r_cell})^Forecast!$K${r}))"
                    for r in range(2, last_data + 1)
                )
            if mode in {"fcfe", "distribution"}:
                return "+".join(
                    f"(Forecast!$D${r}/((1+{r_cell})^Forecast!$E${r}))"
                    for r in range(2, last_data + 1)
                )
            return "Valuation!$B$2"

        rows: List[List[Any]] = [
            ["Intrinsic Value / Share: Discount Rate (rows) vs Terminal Growth (cols)"],
            ["r \\ g"] + g_vals,
        ]
        for r_idx, r_val in enumerate(r_vals, start=3):
            row: List[Any] = [r_val]
            pv_expr = _explicit_pv_expr(f"$A{r_idx}")
            for c_idx in range(2, 2 + len(g_vals)):
                col_let = self._col_letter(c_idx)
                if mode == "fcff":
                    formula = (
                        f"=IF(AND($A{r_idx}>{col_let}$2,Valuation!$B$11>0),"
                        f"(({pv_expr})+(Valuation!$B$3*(1+{col_let}$2)/($A{r_idx}-{col_let}$2))/((1+$A{r_idx})^{disc_years})"
                        f"-Valuation!$B$9)/Valuation!$B$11,0)"
                    )
                elif mode == "residual_income":
                    start_eq = forecast_meta.get("starting_equity_cell", "Forecast!C2")
                    extra_cap = "+Valuation!$B$9" if str(result.get("model_profile") or "") == "broker_excess_capital.v1" else ""
                    formula = (
                        f"=IF(AND($A{r_idx}>{col_let}$2,Valuation!$B$11>0),"
                        f"({start_eq}+({pv_expr}){extra_cap}+(Valuation!$B$3*(1+{col_let}$2)/($A{r_idx}-{col_let}$2))/((1+$A{r_idx})^{disc_years}))"
                        f"/Valuation!$B$11,0)"
                    )
                else:
                    formula = (
                        f"=IF(AND($A{r_idx}>{col_let}$2,Valuation!$B$11>0),"
                        f"(({pv_expr})+(Valuation!$B$3*(1+{col_let}$2)/($A{r_idx}-{col_let}$2))/((1+$A{r_idx})^{disc_years}))"
                        f"/Valuation!$B$11,0)"
                    )
                row.append(formula)
            rows.append(row)

        tv_detail = result.get("terminal_value_detail") or {}
        tv_method = str(tv_detail.get("method_selected") or tv_detail.get("method_requested") or "gordon_growth")
        exit_basis = str(tv_detail.get("exit_basis") or "ev_ebitda")
        exit_mult = self._num(tv_detail.get("exit_multiple_used")) or 0.0
        exit_metric_ref = (
            forecast_meta.get("terminal_ebit_cell")
            if exit_basis == "ev_ebit"
            else forecast_meta.get("terminal_ebitda_cell")
        )
        exit_disc_years = float(forecast_meta.get("exit_discount_years") or disc_years)
        mult_vals: List[float] = []
        mult_title_row = 0
        mult_hdr_row = 0
        mult_data_start = 0
        if (
            mode == "fcff"
            and tv_method in {"exit_multiple", "blended_dual_tv", "both"}
            and exit_metric_ref is not None
            and exit_mult > 0
        ):
            mult_vals = [round(exit_mult + d, 4) for d in (-2.0, -1.0, 0.0, 1.0, 2.0) if exit_mult + d > 0]
            if mult_vals:
                rows.append([""])
                mult_title_row = len(rows) + 1
                rows.append([f"Intrinsic Value / Share: Discount Rate (rows) vs Exit Multiple (cols) ({exit_basis.upper()})"])
                mult_hdr_row = len(rows) + 1
                rows.append(["r \\ Mult"] + mult_vals)
                mult_data_start = len(rows) + 1
                for offset, r_val in enumerate(r_vals):
                    mr_idx = mult_data_start + offset
                    pv_expr_m = _explicit_pv_expr(f"$A{mr_idx}")
                    mrow: List[Any] = [r_val]
                    for c_idx in range(2, 2 + len(mult_vals)):
                        col_let = self._col_letter(c_idx)
                        exit_pv_expr = f"(({exit_metric_ref}*{col_let}${mult_hdr_row})/((1+$A{mr_idx})^{exit_disc_years}))"
                        if tv_method in {"blended_dual_tv", "both"}:
                            gw_expr = val_refs.get("gordon_weight", "Assumptions!$B$10")
                            gordon_pv_expr = f"((Valuation!$B$3*(1+Valuation!$B$4)/($A{mr_idx}-Valuation!$B$4))/((1+$A{mr_idx})^{disc_years}))"
                            tv_expr = f"({gw_expr}*{gordon_pv_expr}+(1-{gw_expr})*{exit_pv_expr})"
                            cond_expr = f"AND($A{mr_idx}>Valuation!$B$4,Valuation!$B$11>0)"
                        else:
                            tv_expr = exit_pv_expr
                            cond_expr = "Valuation!$B$11>0"
                        mrow.append(
                            f"=IF({cond_expr},(({pv_expr_m})+{tv_expr}-Valuation!$B$9)/Valuation!$B$11,0)"
                        )
                    rows.append(mrow)

        self._write_rows(ws, rows, styles, header_title=True)
        for r_idx in range(3, 3 + len(r_vals)):
            ws[f"A{r_idx}"].number_format = "0.00%"
            ws[f"A{r_idx}"].fill = styles["label_fill"]
            for c_idx in range(2, 2 + len(g_vals)):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.fill = styles["calc_fill"]
                cell.number_format = "0.00"
        for c_idx in range(2, 2 + len(g_vals)):
            ws.cell(row=2, column=c_idx).number_format = "0.00%"
            ws.cell(row=2, column=c_idx).fill = styles["label_fill"]
        if mult_title_row:
            for c_idx in range(1, 2 + len(mult_vals)):
                tcell = ws.cell(row=mult_title_row, column=c_idx)
                tcell.fill = styles["header_fill"]
                tcell.font = styles["title_font"]
            ws.cell(row=mult_hdr_row, column=1).fill = styles["label_fill"]
            ws.cell(row=mult_hdr_row, column=1).font = styles["label_font"]
            for c_idx in range(2, 2 + len(mult_vals)):
                hcell = ws.cell(row=mult_hdr_row, column=c_idx)
                hcell.number_format = '0.0"x"'
                hcell.fill = styles["label_fill"]
            for offset in range(len(r_vals)):
                mr_idx = mult_data_start + offset
                ws[f"A{mr_idx}"].number_format = "0.00%"
                ws[f"A{mr_idx}"].fill = styles["label_fill"]
                for c_idx in range(2, 2 + len(mult_vals)):
                    mcell = ws.cell(row=mr_idx, column=c_idx)
                    mcell.fill = styles["calc_fill"]
                    mcell.number_format = "0.00"

    def _write_diagnostics(self, ws: Any, result: Dict[str, Any], is_live: bool, styles: Dict[str, Any]) -> None:
        diagnostics = result.get("diagnostics") or {}
        rows = [
            ["Type", "Value"],
            ["Blockers", ", ".join(diagnostics.get("blockers") or [])],
            ["Warnings", ", ".join(result.get("warnings") or [])],
            ["Input Gaps", self._json(diagnostics.get("input_gaps") or [])],
            ["ROIC Consistency", self._json(result.get("roic_consistency") or {})],
            ["Terminal Value Detail", self._json(result.get("terminal_value_detail") or {})],
            ["Workbook Style", self.style],
            ["Formula Mode", "Live Excel formulas (openpyxl)" if is_live else "Static diagnostics"],
        ]
        self._write_rows(ws, rows, styles)

    def _write_lineage(self, ws: Any, result: Dict[str, Any], styles: Dict[str, Any]) -> None:
        lineage = result.get("lineage") or {}
        rows = [
            ["Field", "Value"],
            ["Input Hash", result.get("input_hash")],
            ["Parameter Hash", result.get("parameter_hash")],
            ["Model Profile", result.get("model_profile")],
            ["Calculation Method", result.get("calc_method")],
            ["Calculation Version", result.get("calc_version")],
            ["Assumption Lineage", self._json(lineage.get("assumptions"))],
            ["Beta Lineage", self._json(lineage.get("beta"))],
            ["Regulatory Facts Lineage", self._json(lineage.get("regulatory_facts"))],
            ["Company Characteristics", self._json(lineage.get("company_characteristics"))],
            ["Formula Notes", "FCFF = NOPAT + D&A - Capex - Change in Working Capital"],
            ["Terminal Value Formula", "FCFF_n * (1 + g) / (WACC - g) and/or Exit Multiple"],
            ["Equity Bridge Formula", "Enterprise Value - Net Debt"],
        ]
        self._write_rows(ws, rows, styles)

    def _write_rows(
        self,
        ws: Any,
        rows: List[List[Any]],
        styles: Dict[str, Any],
        *,
        header_title: bool = False,
    ) -> None:
        for r_idx, row in enumerate(rows, start=1):
            for c_idx, value in enumerate(row, start=1):
                cell = ws.cell(row=r_idx, column=c_idx, value=value)
                if r_idx == 1:
                    cell.fill = styles["header_fill"]
                    cell.font = styles["title_font"] if header_title else styles["header_font"]
                elif c_idx == 1:
                    cell.fill = styles["label_fill"]
                    cell.font = styles["label_font"]
                else:
                    text = str(value or "").lower()
                    if "warning" in text or "blocker" in text or "unavailable" in text:
                        cell.fill = styles["highlight_fill"]
                    cell.font = styles["body_font"]

    def _table_rows(self, items: Iterable[Dict[str, Any]]) -> List[List[Any]]:
        items = list(items)
        if not items:
            return [["No data"]]
        keys: List[str] = []
        for item in items:
            for key in item.keys():
                if key not in keys and not isinstance(item.get(key), (list, dict)):
                    keys.append(key)
        return [keys] + [[item.get(key) for key in keys] for item in items]

    def _key_value_rows(self, mapping: Dict[str, Any]) -> List[List[Any]]:
        rows = [["Field", "Value"]]
        for key, value in mapping.items():
            if isinstance(value, (dict, list)):
                value = self._json(value)
            rows.append([key, value])
        return rows

    def _base_scenario(self, result: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        for scenario in result.get("scenarios") or []:
            if scenario.get("scenario") == "base":
                return scenario
        return None

    def _base_intrinsic_value(self, result: Dict[str, Any]) -> Optional[float]:
        base = self._base_scenario(result)
        return base.get("intrinsic_value_per_share") if base else None

    def _artifact_id(self, result: Dict[str, Any]) -> str:
        raw = "_".join(
            str(value or "")
            for value in (
                result.get("instrument_id"),
                result.get("valuation_date"),
                result.get("model_profile"),
                result.get("input_hash"),
                result.get("parameter_hash"),
            )
        )
        slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", raw).strip("_")[:140]
        return f"dcf_{slug or 'run'}"

    @staticmethod
    def _num(value: Any) -> Optional[float]:
        if value is None or isinstance(value, bool):
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _json(value: Any) -> str:
        if value in (None, ""):
            return ""
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)

    @staticmethod
    def _col_letter(col_idx: int) -> str:
        letters = ""
        col = col_idx
        while col:
            col, remainder = divmod(col - 1, 26)
            letters = chr(65 + remainder) + letters
        return letters
