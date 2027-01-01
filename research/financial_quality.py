"""Point-in-time financial quality diagnostic engine (financial_quality.v1)."""

from __future__ import annotations

import math
from typing import Any, Dict, Iterable, List, Optional, Tuple

from research.dcf_input_governance import (
    derive_depreciation_and_amortization,
    resolve_financial_availability,
)

_FLOW_KEYS: Tuple[str, ...] = (
    "revenue",
    "cogs",
    "gross_profit",
    "ebit",
    "sga",
    "rd",
    "interest_expense",
    "pre_tax_profit",
    "tax_expense",
    "net_income",
    "net_income_parent",
    "deducted_ni",
    "operating_cf",
    "capex",
)


def _sf(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _safe_div(num: Optional[float], den: Optional[float], *, allow_neg_den: bool = False) -> Optional[float]:
    if num is None or den is None:
        return None
    if den == 0 or (den < 0 and not allow_neg_den):
        return None
    val = num / den
    return val if math.isfinite(val) else None


def _extract_field(bundle: Dict[str, Any], *paths: str) -> Optional[float]:
    """Read a numeric field from top-level, latest_facts, or nested sheet dicts."""
    latest = bundle.get("latest_facts") if isinstance(bundle.get("latest_facts"), dict) else {}
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    if not isinstance(facts, dict):
        facts = {}
    for path in paths:
        if "." in path:
            sheet_name, key = path.split(".", 1)
            sheet = facts.get(sheet_name)
            if isinstance(sheet, dict):
                val = _sf(sheet.get(key))
                if val is not None:
                    return val
        else:
            for container in (bundle, latest):
                val = _sf(container.get(path))
                if val is not None:
                    return val
            for sheet_name in ("profit_sheet", "balance_sheet", "cash_flow_sheet"):
                sheet = facts.get(sheet_name)
                if isinstance(sheet, dict):
                    val = _sf(sheet.get(path))
                    if val is not None:
                        return val
    return None


def _extract_snapshot(bundle: Dict[str, Any]) -> Dict[str, Optional[float]]:
    revenue = _extract_field(
        bundle,
        "revenue",
        "profit_sheet.operating_income_total",
        "profit_sheet.operating_income",
        "profit_sheet.total_operating_revenue",
        "profit_sheet.revenue",
    )
    cogs = _extract_field(
        bundle,
        "cost_of_revenue",
        "operating_cost",
        "profit_sheet.operating_costs",
        "profit_sheet.operating_costs_total",
        "profit_sheet.operating_cost",
        "profit_sheet.total_operating_cost",
    )
    gross_profit = _extract_field(bundle, "gross_profit", "profit_sheet.gross_profit")
    if gross_profit is None and revenue is not None and cogs is not None:
        gross_profit = revenue - abs(cogs)
    operating_profit = _extract_field(bundle, "operating_profit", "ebit", "profit_sheet.operating_profit")
    sga = _extract_field(bundle, "sga_expense")
    if sga is None:
        sales_exp = _extract_field(
            bundle,
            "sales_fee",
            "profit_sheet.sales_fee",
            "sales_expenses",
            "profit_sheet.sales_expenses",
        )
        admin_exp = _extract_field(
            bundle,
            "manage_fee",
            "profit_sheet.manage_fee",
            "admin_expenses",
            "profit_sheet.admin_expenses",
            "profit_sheet.manage_expenses",
        )
        if sales_exp is not None or admin_exp is not None:
            sga = abs(sales_exp or 0.0) + abs(admin_exp or 0.0)
    rd = _extract_field(bundle, "research_and_development", "profit_sheet.research_and_development_expenses")
    interest_exp = _extract_field(
        bundle,
        "interest_expense",
        "profit_sheet.financial_interest_expenses",
        "profit_sheet.interest_expenses",
    )
    pre_tax = _extract_field(bundle, "pre_tax_profit", "profit_total", "profit_sheet.profit_total")
    tax_exp = _extract_field(bundle, "income_tax_expense", "profit_sheet.income_tax_expense")
    net_income = _extract_field(bundle, "net_income", "profit_sheet.net_profit", "profit_sheet.net_income")
    net_income_parent = (
        _extract_field(
            bundle,
            "net_income_parent",
            "profit_sheet.net_income_parent",
            "profit_sheet.parent_holder_net_profit",
        )
        or net_income
    )
    deducted_ni = _extract_field(bundle, "deducted_net_income_parent", "profit_sheet.index_deduct_holder_net_profit")
    operating_cf = _extract_field(
        bundle,
        "operating_cf",
        "cash_flow_sheet.act_cash_flow_net",
        "cash_flow_sheet.operating_cf",
        "cash_flow_sheet.net_operate_cash_flow",
    )
    capex = _extract_field(bundle, "capital_expenditure", "cash_flow_sheet.pay_fixed_assets_etc_cash")
    da = _extract_field(bundle, "depreciation_and_amortization")
    if da is None:
        d1 = _extract_field(bundle, "cash_flow_sheet.depreciation_etc")
        d2 = _extract_field(bundle, "cash_flow_sheet.amortization_intangible_assets")
        d3 = _extract_field(bundle, "cash_flow_sheet.amortization_long_term_deferred_expenses")
        parts = [abs(x) for x in (d1, d2, d3) if x is not None]
        if parts:
            da = sum(parts)

    total_assets = _extract_field(bundle, "total_assets", "balance_sheet.assets_total", "balance_sheet.total_assets")
    current_assets = _extract_field(bundle, "current_assets", "balance_sheet.total_current_assets", "balance_sheet.current_assets")
    cash = _extract_field(
        bundle,
        "cash_and_equivalents",
        "balance_sheet.total_cash",
        "balance_sheet.cash",
        "balance_sheet.cash_and_equivalents",
        "balance_sheet.monetary_funds",
    )
    ar = _extract_field(bundle, "accounts_receivable", "receivables", "balance_sheet.accounts_receivable")
    inventory = _extract_field(bundle, "inventory", "balance_sheet.inventory")
    ppe = _extract_field(bundle, "ppe", "fixed_assets", "balance_sheet.fixed_assets_total", "balance_sheet.fixed_assets")
    goodwill = _extract_field(bundle, "goodwill", "balance_sheet.goodwill")
    total_liab = _extract_field(bundle, "total_liabilities", "balance_sheet.total_liabilities", "balance_sheet.total_debt")
    current_liab = _extract_field(bundle, "current_liabilities", "balance_sheet.current_total_debt", "balance_sheet.current_liabilities")
    ap = _extract_field(bundle, "accounts_payable", "balance_sheet.accounts_payable")
    total_debt = _sf(bundle.get("total_debt"))
    if total_debt is None and isinstance(bundle.get("latest_facts"), dict):
        total_debt = _sf(bundle["latest_facts"].get("total_debt"))
    if total_debt is None:
        debt_parts = [
            _extract_field(bundle, f"balance_sheet.{k}")
            for k in ("short_term_loans", "payable_short_term_bonds", "year_non_current_debt", "long_term_loan", "bonds_payable")
        ]
        valid_debt = [abs(x) for x in debt_parts if x is not None]
        if valid_debt:
            total_debt = sum(valid_debt)
    lease_liabilities = _extract_field(bundle, "lease_liabilities", "balance_sheet.lease_debt")
    minority_interest = _extract_field(bundle, "minority_interest", "minority_equity", "balance_sheet.minority_equity")
    equity = _extract_field(
        bundle,
        "equity",
        "equity_parent",
        "balance_sheet.parent_holder_equity_total",
        "balance_sheet.holder_equity_total",
        "balance_sheet.equity_parent",
        "balance_sheet.equity",
    )
    retained = _extract_field(
        bundle,
        "retained_earnings",
        "balance_sheet.undistributed_profits",
        "balance_sheet.retained_earnings",
        "balance_sheet.undistributed_profit",
    )
    market_cap = _extract_field(bundle, "market_cap")

    return {
        "revenue": revenue,
        "cogs": abs(cogs) if cogs is not None else None,
        "gross_profit": gross_profit,
        "ebit": operating_profit,
        "sga": abs(sga) if sga is not None else None,
        "rd": abs(rd) if rd is not None else None,
        "interest_expense": abs(interest_exp) if interest_exp is not None else None,
        "pre_tax_profit": pre_tax,
        "tax_expense": tax_exp,
        "net_income": net_income,
        "net_income_parent": net_income_parent,
        "deducted_ni": deducted_ni,
        "operating_cf": operating_cf,
        "capex": abs(capex) if capex is not None else None,
        "da": abs(da) if da is not None else None,
        "total_assets": total_assets,
        "current_assets": current_assets,
        "cash": cash,
        "ar": ar,
        "inventory": inventory,
        "ppe": ppe,
        "goodwill": goodwill,
        "total_liabilities": total_liab,
        "current_liabilities": current_liab,
        "ap": ap,
        "total_debt": total_debt,
        "lease_liabilities": abs(lease_liabilities) if lease_liabilities is not None else None,
        "minority_interest": minority_interest,
        "equity": equity,
        "retained_earnings": retained,
        "market_cap": market_cap,
    }


def _bridge_ttm_snapshot(
    pit_rows: List[Dict[str, Any]],
    curr_raw: Dict[str, Any],
    curr_snap: Dict[str, Optional[float]],
    curr_period: str,
) -> Tuple[Dict[str, Optional[float]], str]:
    """Bridge interim YTD flow items to TTM when prior annual & comparable interim exist."""
    if len(curr_period) != 10:
        return dict(curr_snap), "raw_interim_unbridged"
    try:
        yr = int(curr_period[:4])
        mm = int(curr_period[5:7])
    except ValueError:
        return dict(curr_snap), "raw_interim_unbridged"
    if mm == 12:
        return dict(curr_snap), "annual_reported"
    if mm not in {3, 6, 9}:
        return dict(curr_snap), "raw_interim_unbridged"

    prior_annual_key = f"{yr - 1:04d}-12-31"
    prior_same_key = f"{yr - 1:04d}{curr_period[4:]}"
    by_period = {str(r.get("report_period") or "")[:10]: r for r in pit_rows}
    prior_annual_raw = by_period.get(prior_annual_key)
    prior_same_raw = by_period.get(prior_same_key)
    if prior_annual_raw is None or prior_same_raw is None:
        return dict(curr_snap), "raw_interim_unbridged"

    pa = _extract_snapshot(prior_annual_raw)
    ps = _extract_snapshot(prior_same_raw)
    bridged = dict(curr_snap)
    for key in _FLOW_KEYS:
        cv, av, sv = curr_snap.get(key), pa.get(key), ps.get(key)
        if cv is not None and av is not None and sv is not None:
            bridged[key] = cv + av - sv
    if bridged.get("gross_profit") is None and bridged.get("revenue") is not None and bridged.get("cogs") is not None:
        bridged["gross_profit"] = float(bridged["revenue"]) - abs(float(bridged["cogs"]))
    da_ctx = derive_depreciation_and_amortization(pit_rows, selected_report_period=curr_period)
    if da_ctx.get("status") == "success" and da_ctx.get("value") is not None:
        bridged["da"] = abs(float(da_ctx["value"]))
    return bridged, "ttm_bridged"


def _avg(curr: Optional[float], prev: Optional[float]) -> Optional[float]:
    if curr is not None and prev is not None:
        return 0.5 * (curr + prev)
    return curr


def _compute_beneish_m_score(
    curr: Dict[str, Optional[float]],
    prev: Optional[Dict[str, Optional[float]]],
) -> Dict[str, Any]:
    if prev is None:
        return {
            "status": "unavailable",
            "m_score": None,
            "manipulation_risk": None,
            "threshold": -1.78,
            "components": {},
            "missing_components": ["prior_period_missing"],
        }

    dsri = _safe_div(
        _safe_div(curr["ar"], curr["revenue"]),
        _safe_div(prev["ar"], prev["revenue"]),
    )
    gmi = _safe_div(
        _safe_div(prev["gross_profit"], prev["revenue"]),
        _safe_div(curr["gross_profit"], curr["revenue"]),
    )
    curr_soft = (
        1.0 - (curr["current_assets"] + curr["ppe"]) / curr["total_assets"]
        if None not in (curr["current_assets"], curr["ppe"], curr["total_assets"]) and curr["total_assets"]
        else None
    )
    prev_soft = (
        1.0 - (prev["current_assets"] + prev["ppe"]) / prev["total_assets"]
        if None not in (prev["current_assets"], prev["ppe"], prev["total_assets"]) and prev["total_assets"]
        else None
    )
    aqi = _safe_div(curr_soft, prev_soft)
    sgi = _safe_div(curr["revenue"], prev["revenue"])
    curr_dep_rate = (
        curr["da"] / (curr["da"] + curr["ppe"])
        if None not in (curr["da"], curr["ppe"]) and (curr["da"] + curr["ppe"]) > 0
        else None
    )
    prev_dep_rate = (
        prev["da"] / (prev["da"] + prev["ppe"])
        if None not in (prev["da"], prev["ppe"]) and (prev["da"] + prev["ppe"]) > 0
        else None
    )
    depi = _safe_div(prev_dep_rate, curr_dep_rate)
    sgai = _safe_div(
        _safe_div(curr["sga"], curr["revenue"]),
        _safe_div(prev["sga"], prev["revenue"]),
    )
    lvgi = _safe_div(
        _safe_div(curr["total_liabilities"], curr["total_assets"]),
        _safe_div(prev["total_liabilities"], prev["total_assets"]),
    )
    tata = (
        (curr["net_income"] - curr["operating_cf"]) / curr["total_assets"]
        if None not in (curr["net_income"], curr["operating_cf"], curr["total_assets"]) and curr["total_assets"]
        else None
    )

    components = {
        "dsri": dsri,
        "gmi": gmi,
        "aqi": aqi,
        "sgi": sgi,
        "depi": depi,
        "sgai": sgai,
        "lvgi": lvgi,
        "tata": tata,
    }
    missing = [k for k, v in components.items() if v is None]
    if not missing:
        m_score = (
            -4.84
            + 0.920 * float(dsri)
            + 0.528 * float(gmi)
            + 0.404 * float(aqi)
            + 0.892 * float(sgi)
            + 0.115 * float(depi)
            - 0.172 * float(sgai)
            + 4.679 * float(tata)
            - 0.327 * float(lvgi)
        )
        return {
            "status": "available",
            "m_score": m_score,
            "manipulation_risk": bool(m_score > -1.78),
            "threshold": -1.78,
            "components": components,
            "missing_components": [],
        }
    return {
        "status": "partial" if len(missing) < 8 else "unavailable",
        "m_score": None,
        "manipulation_risk": None,
        "threshold": -1.78,
        "components": components,
        "missing_components": missing,
    }


def _compute_altman_z_score(
    curr: Dict[str, Optional[float]],
    *,
    is_financial: bool,
) -> Dict[str, Any]:
    if is_financial:
        return {"status": "not_applicable", "z_score": None, "zone": None, "reason": "financial_sector"}
    ta = curr["total_assets"]
    if ta is None or ta <= 0:
        return {"status": "unavailable", "z_score": None, "zone": None, "reason": "total_assets_missing"}

    wc = (
        curr["current_assets"] - curr["current_liabilities"]
        if curr["current_assets"] is not None and curr["current_liabilities"] is not None
        else None
    )
    x1 = _safe_div(wc, ta)
    x2 = _safe_div(curr["retained_earnings"], ta)
    x3 = _safe_div(curr["ebit"], ta)
    mve_basis = "market_cap" if curr["market_cap"] is not None else "book_equity_fallback"
    eq_num = curr["market_cap"] if curr["market_cap"] is not None else curr["equity"]
    x4 = _safe_div(eq_num, curr["total_liabilities"])
    x5 = _safe_div(curr["revenue"], ta)
    parts = {"x1": x1, "x2": x2, "x3": x3, "x4": x4, "x5": x5}
    missing = [k for k, v in parts.items() if v is None]
    if missing:
        return {
            "status": "partial" if len(missing) < 5 else "unavailable",
            "z_score": None,
            "zone": None,
            "components": parts,
            "missing_components": missing,
            "x4_basis": mve_basis,
        }
    z = 1.2 * float(x1) + 1.4 * float(x2) + 3.3 * float(x3) + 0.6 * float(x4) + 1.0 * float(x5)
    zone = "safe" if z > 2.99 else ("grey" if z >= 1.81 else "distress")
    return {
        "status": "available",
        "z_score": z,
        "zone": zone,
        "components": parts,
        "missing_components": [],
        "x4_basis": mve_basis,
    }


def _select_pit_periods(
    financial_history: Iterable[Dict[str, Any]],
    *,
    as_of_date: str,
    exchange: Optional[str],
) -> Tuple[List[Dict[str, Any]], int]:
    cutoff = str(as_of_date)[:10]
    eligible: List[Tuple[str, str, Dict[str, Any]]] = []
    excluded_future = 0
    for item in financial_history:
        if not isinstance(item, dict):
            continue
        report_period = str(item.get("report_period") or "").strip()[:10]
        avail = resolve_financial_availability(item, exchange=exchange).get("data_available_date")
        if avail:
            if avail > cutoff:
                excluded_future += 1
                continue
        eligible.append((report_period, avail or "", item))
    eligible.sort(key=lambda pair: (pair[0], pair[1]), reverse=True)
    return [pair[2] for pair in eligible], excluded_future


def analyze_financial_quality(
    instrument: Dict[str, Any],
    financial_history: Iterable[Dict[str, Any]],
    *,
    as_of_date: str,
    is_financial: Optional[bool] = None,
) -> Dict[str, Any]:
    """Compute strict PIT financial quality diagnostics for one instrument."""
    exchange = instrument.get("exchange")
    pit_rows, excluded_future = _select_pit_periods(
        financial_history, as_of_date=as_of_date, exchange=exchange
    )
    if not pit_rows:
        return {
            "instrument_id": instrument.get("instrument_id"),
            "as_of_date": str(as_of_date)[:10],
            "status": "unavailable",
            "missing_reason": "no_pit_financial_periods",
            "excluded_future_periods": excluded_future,
            "red_flags": [],
        }

    curr_raw = pit_rows[0]
    curr_period = str(curr_raw.get("report_period") or "")[:10]
    # Prefer prior-year comparable period (same month, year-1) when available, else next oldest row
    prev_raw: Optional[Dict[str, Any]] = None
    if len(curr_period) == 10:
        try:
            target_prev_year = f"{int(curr_period[:4]) - 1:04d}{curr_period[4:]}"
            prev_raw = next(
                (r for r in pit_rows[1:] if str(r.get("report_period") or "")[:10] == target_prev_year),
                None,
            )
        except ValueError:
            prev_raw = None
    if prev_raw is None and len(pit_rows) > 1:
        prev_raw = pit_rows[1]

    curr_raw_snap = _extract_snapshot(curr_raw)
    curr, flow_basis = _bridge_ttm_snapshot(pit_rows, curr_raw, curr_raw_snap, curr_period)
    prev = _extract_snapshot(prev_raw) if prev_raw is not None else None

    if is_financial is None:
        text = " ".join(str(instrument.get(k) or "") for k in ("sw_l1_name", "industry_name", "name")).lower()
        is_financial = any(tok in text for tok in ("银行", "证券", "保险", "非银金融", "bank", "broker", "insurance"))

    avg_assets = _avg(curr["total_assets"], prev["total_assets"] if prev else None)
    avg_equity = _avg(curr["equity"], prev["equity"] if prev else None)
    avg_ar = _avg(curr["ar"], prev["ar"] if prev else None)
    avg_inv = _avg(curr["inventory"], prev["inventory"] if prev else None)
    avg_ap = _avg(curr["ap"], prev["ap"] if prev else None)

    fcf = (
        curr["operating_cf"] - curr["capex"]
        if curr["operating_cf"] is not None and curr["capex"] is not None
        else None
    )
    earnings_quality = {
        "ocf_to_net_income": _safe_div(curr["operating_cf"], curr["net_income"]),
        "fcf_to_net_income": _safe_div(fcf, curr["net_income"]),
        "accrual_ratio": _safe_div(
            (curr["net_income"] - curr["operating_cf"])
            if curr["net_income"] is not None and curr["operating_cf"] is not None
            else None,
            avg_assets,
        ),
        "deducted_to_reported_profit": _safe_div(curr["deducted_ni"], curr["net_income_parent"]),
        "free_cash_flow": fcf,
    }

    net_margin = _safe_div(curr["net_income"], curr["revenue"])
    asset_turnover = _safe_div(curr["revenue"], avg_assets)
    equity_multiplier = _safe_div(avg_assets, avg_equity)
    dupont_roe = (
        net_margin * asset_turnover * equity_multiplier
        if None not in (net_margin, asset_turnover, equity_multiplier)
        else None
    )
    dupont_3 = {
        "net_margin": net_margin,
        "asset_turnover": asset_turnover,
        "equity_multiplier": equity_multiplier,
        "roe": dupont_roe,
    }

    tax_burden = _safe_div(curr["net_income"], curr["pre_tax_profit"])
    interest_burden = _safe_div(curr["pre_tax_profit"], curr["ebit"])
    ebit_margin = _safe_div(curr["ebit"], curr["revenue"])
    dupont_5_roe = (
        tax_burden * interest_burden * ebit_margin * asset_turnover * equity_multiplier
        if None not in (tax_burden, interest_burden, ebit_margin, asset_turnover, equity_multiplier)
        else None
    )
    dupont_5 = {
        "tax_burden": tax_burden,
        "interest_burden": interest_burden,
        "ebit_margin": ebit_margin,
        "asset_turnover": asset_turnover,
        "equity_multiplier": equity_multiplier,
        "roe": dupont_5_roe,
    }

    eff_tax = _safe_div(curr["tax_expense"], curr["pre_tax_profit"])
    if eff_tax is not None:
        eff_tax = min(max(eff_tax, 0.0), 0.35)
    else:
        eff_tax = 0.25
    nopat = curr["ebit"] * (1.0 - eff_tax) if curr["ebit"] is not None else None
    invested_capital = (
        (curr["total_debt"] or 0.0)
        + (curr["lease_liabilities"] or 0.0)
        + (curr["equity"] or 0.0)
        + (curr["minority_interest"] or 0.0)
        - (curr["cash"] or 0.0)
        if curr["equity"] is not None
        else None
    )
    capital_efficiency = {
        "nopat": nopat,
        "invested_capital": invested_capital,
        "roic": _safe_div(nopat, invested_capital),
        "capex_to_da": _safe_div(curr["capex"], curr["da"]),
        "rd_to_revenue": _safe_div(curr["rd"], curr["revenue"]),
    }

    dso = _safe_div(avg_ar, curr["revenue"])
    dso = dso * 365.0 if dso is not None else None
    dio = _safe_div(avg_inv, curr["cogs"])
    dio = dio * 365.0 if dio is not None else None
    dpo = _safe_div(avg_ap, curr["cogs"])
    dpo = dpo * 365.0 if dpo is not None else None
    ccc = (dso + dio - dpo) if None not in (dso, dio, dpo) else None
    working_capital = {"dso": dso, "dio": dio, "dpo": dpo, "ccc": ccc}

    ebitda = (
        curr["ebit"] + curr["da"]
        if curr["ebit"] is not None and curr["da"] is not None
        else None
    )
    net_debt = (
        (curr["total_debt"] or 0.0) - (curr["cash"] or 0.0)
        if curr["total_debt"] is not None
        else None
    )
    solvency = {
        "interest_coverage": _safe_div(curr["ebit"], curr["interest_expense"]),
        "net_debt_to_ebitda": _safe_div(net_debt, ebitda),
        "goodwill_to_equity": _safe_div(curr["goodwill"], curr["equity"]),
        "debt_to_equity": _safe_div(curr["total_debt"], curr["equity"]),
        "current_ratio": _safe_div(curr["current_assets"], curr["current_liabilities"]),
    }

    beneish_curr, beneish_prev = curr_raw_snap, prev
    beneish_period = curr_period
    beneish_prior_period = str(prev_raw.get("report_period") or "")[:10] if prev_raw else None
    beneish_basis = "latest_pair"
    if not curr_period.endswith("-12-31"):
        annual_rows = [r for r in pit_rows if str(r.get("report_period") or "")[:10].endswith("-12-31")]
        if len(annual_rows) >= 2:
            a_curr_p = str(annual_rows[0].get("report_period") or "")[:10]
            a_prev_p = str(annual_rows[1].get("report_period") or "")[:10]
            try:
                if int(a_curr_p[:4]) - int(a_prev_p[:4]) == 1:
                    beneish_curr = _extract_snapshot(annual_rows[0])
                    beneish_prev = _extract_snapshot(annual_rows[1])
                    beneish_period = a_curr_p
                    beneish_prior_period = a_prev_p
                    beneish_basis = "annual_audited_pair"
            except ValueError:
                pass
    beneish = _compute_beneish_m_score(beneish_curr, beneish_prev)
    beneish["period"] = beneish_period
    beneish["prior_period"] = beneish_prior_period
    beneish["basis"] = beneish_basis
    altman = _compute_altman_z_score(curr, is_financial=bool(is_financial))

    red_flags: List[Dict[str, Any]] = []
    if earnings_quality["ocf_to_net_income"] is not None and earnings_quality["ocf_to_net_income"] < 0.5:
        red_flags.append({
            "code": "weak_cash_conversion",
            "severity": "medium",
            "metric": "ocf_to_net_income",
            "value": earnings_quality["ocf_to_net_income"],
            "threshold": 0.5,
            "message": "Operating cash flow covers less than 50% of net income.",
        })
    if earnings_quality["accrual_ratio"] is not None and earnings_quality["accrual_ratio"] > 0.10:
        red_flags.append({
            "code": "high_accruals",
            "severity": "high",
            "metric": "accrual_ratio",
            "value": earnings_quality["accrual_ratio"],
            "threshold": 0.10,
            "message": "Accrual ratio exceeds 10% of average assets.",
        })
    if earnings_quality["deducted_to_reported_profit"] is not None and earnings_quality["deducted_to_reported_profit"] < 0.7:
        red_flags.append({
            "code": "non_recurring_profit_reliance",
            "severity": "medium",
            "metric": "deducted_to_reported_profit",
            "value": earnings_quality["deducted_to_reported_profit"],
            "threshold": 0.7,
            "message": "Recurring profit is less than 70% of reported profit.",
        })
    if solvency["interest_coverage"] is not None and solvency["interest_coverage"] < 2.0:
        red_flags.append({
            "code": "weak_interest_coverage",
            "severity": "high",
            "metric": "interest_coverage",
            "value": solvency["interest_coverage"],
            "threshold": 2.0,
            "message": "EBIT covers less than 2x interest expense.",
        })
    if solvency["net_debt_to_ebitda"] is not None and solvency["net_debt_to_ebitda"] > 4.0:
        red_flags.append({
            "code": "elevated_leverage",
            "severity": "high",
            "metric": "net_debt_to_ebitda",
            "value": solvency["net_debt_to_ebitda"],
            "threshold": 4.0,
            "message": "Net debt exceeds 4x EBITDA.",
        })
    if solvency["goodwill_to_equity"] is not None and solvency["goodwill_to_equity"] > 0.30:
        red_flags.append({
            "code": "high_goodwill_concentration",
            "severity": "medium",
            "metric": "goodwill_to_equity",
            "value": solvency["goodwill_to_equity"],
            "threshold": 0.30,
            "message": "Goodwill exceeds 30% of book equity.",
        })
    if beneish.get("manipulation_risk") is True:
        red_flags.append({
            "code": "beneish_m_score_elevated",
            "severity": "high",
            "metric": "beneish_m_score",
            "value": beneish["m_score"],
            "threshold": -1.78,
            "message": "Beneish M-Score exceeds -1.78 earnings manipulation threshold.",
        })
    if altman.get("zone") == "distress":
        red_flags.append({
            "code": "altman_z_distress_zone",
            "severity": "high",
            "metric": "altman_z_score",
            "value": altman["z_score"],
            "threshold": 1.81,
            "message": "Altman Z-Score falls in the distress zone (< 1.81).",
        })

    return {
        "instrument_id": instrument.get("instrument_id"),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "calc_version": "financial_quality.v1",
        "status": "success",
        "as_of_date": str(as_of_date)[:10],
        "report_period": curr_period,
        "prior_report_period": str(prev_raw.get("report_period") or "")[:10] if prev_raw else None,
        "flow_basis": flow_basis,
        "data_available_cutoff": resolve_financial_availability(curr_raw, exchange=exchange).get("data_available_date"),
        "excluded_future_periods": excluded_future,
        "is_financial": bool(is_financial),
        "earnings_quality": earnings_quality,
        "dupont_3_factor": dupont_3,
        "dupont_5_factor": dupont_5,
        "capital_efficiency": capital_efficiency,
        "working_capital": working_capital,
        "solvency": solvency,
        "beneish_m_score": beneish,
        "altman_z_score": altman,
        "red_flags": red_flags,
    }


__all__ = ["analyze_financial_quality"]
