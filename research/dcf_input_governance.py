"""Point-in-time local input governance and Tier 0 normalization for professional DCF."""

from __future__ import annotations

import hashlib
import json
import math
from copy import deepcopy
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


A_SHARE_EXCHANGES = frozenset({"SSE", "SZSE", "BSE"})
CAPEX_SOURCE_FIELD = "cash_flow_sheet.pay_fixed_assets_etc_cash"
INTEREST_BEARING_DEBT_FIELDS = (
    "short_term_loans",
    "payable_short_term_bonds",
    "year_non_current_debt",
    "long_term_loan",
    "bonds_payable",
)
DA_COMPONENT_FIELDS = (
    "depreciation_etc",
    "amortization_intangible_assets",
    "amortization_long_term_deferred_expenses",
)
OPERATING_CURRENT_ASSET_FIELDS = (
    "accounts_receivable",
    "notes_receivable",
    "receivable_financing",
    "prepayments",
    "inventory",
    "contract_assets",
)
OPERATING_CURRENT_LIABILITY_FIELDS = (
    "accounts_payable",
    "notes_payable",
    "contract_debt",
    "advance_from_customers",
    "accrued_wages",
    "taxes_dues",
)
DEFAULT_TTM_FLOW_FIELDS = (
    "revenue",
    "operating_profit",
    "net_income",
    "net_income_parent",
    "operating_cf",
    "depreciation_and_amortization",
)


def resolve_financial_availability(
    bundle: Dict[str, Any],
    *,
    exchange: Optional[str],
) -> Dict[str, Any]:
    """Resolve actual or conservative estimated filing availability."""
    actual = _normalize_iso_date(
        bundle.get("data_available_date") or bundle.get("publish_date")
    )
    if actual:
        if bool(bundle.get("data_available_date_estimated")):
            return {
                "data_available_date": actual,
                "source": bundle.get("data_available_date_source")
                or "estimated_statutory_deadline",
                "quality_flag": bundle.get("data_available_date_quality_flag")
                or "estimated_conservative",
                "estimated": True,
            }
        return {
            "data_available_date": actual,
            "source": (
                "actual_data_available_date"
                if bundle.get("data_available_date")
                else "actual_publish_date"
            ),
            "quality_flag": "actual_filing_date",
            "estimated": False,
        }

    report_period = _normalize_iso_date(bundle.get("report_period"))
    normalized_exchange = str(exchange or bundle.get("exchange") or "").upper()
    if report_period and normalized_exchange in A_SHARE_EXCHANGES:
        deadline = estimate_a_share_filing_deadline(report_period)
        if deadline:
            return {
                "data_available_date": deadline,
                "source": "estimated_statutory_deadline",
                "quality_flag": "estimated_conservative",
                "estimated": True,
            }

    return {
        "data_available_date": None,
        "source": "missing",
        "quality_flag": "missing",
        "estimated": False,
    }


def estimate_a_share_filing_deadline(report_period: str) -> Optional[str]:
    """Return the conservative statutory latest filing date for a periodic report."""
    normalized = _normalize_iso_date(report_period)
    if not normalized:
        return None
    period = date.fromisoformat(normalized)
    if period.month == 3:
        deadline = date(period.year, 4, 30)
    elif period.month == 6:
        deadline = date(period.year, 8, 31)
    elif period.month == 9:
        deadline = date(period.year, 10, 31)
    elif period.month == 12:
        deadline = date(period.year + 1, 4, 30)
    else:
        return None
    return deadline.isoformat()


def select_financial_bundle_as_of(
    bundles: Iterable[Dict[str, Any]],
    *,
    valuation_date: str,
    exchange: Optional[str],
) -> Optional[Dict[str, Any]]:
    """Select the latest report available on or before the valuation date."""
    cutoff = _normalize_iso_date(valuation_date)
    if not cutoff:
        raise ValueError("valuation_date must be an ISO date")

    candidates = []
    for raw_bundle in bundles:
        if not isinstance(raw_bundle, dict):
            continue
        availability = resolve_financial_availability(raw_bundle, exchange=exchange)
        available_date = availability["data_available_date"]
        report_period = _normalize_iso_date(raw_bundle.get("report_period"))
        if not available_date or not report_period or available_date > cutoff:
            continue
        candidates.append((report_period, available_date, raw_bundle, availability))

    if not candidates:
        return None
    _, _, selected_raw, availability = max(
        candidates,
        key=lambda item: (item[0], item[1]),
    )
    selected = deepcopy(selected_raw)
    selected["data_available_date"] = availability["data_available_date"]
    selected["data_available_date_source"] = availability["source"]
    selected["data_available_date_quality_flag"] = availability["quality_flag"]
    selected["data_available_date_estimated"] = availability["estimated"]
    lineage = selected.get("lineage")
    if not isinstance(lineage, dict):
        lineage = {}
        selected["lineage"] = lineage
    lineage["financial_availability"] = dict(availability)
    return selected


def derive_capital_expenditure(
    bundles: Iterable[Dict[str, Any]],
    *,
    selected_report_period: str,
) -> Dict[str, Any]:
    """Derive annual or TTM capex from cumulative cash-flow statement facts."""
    normalized_period = _normalize_iso_date(selected_report_period)
    if not normalized_period:
        return _capex_gap("invalid_selected_report_period")

    by_period = _index_bundles_by_period(bundles)
    selected = by_period.get(normalized_period)
    if selected is None:
        return _capex_gap("selected_report_period_missing")
    current_value = _extract_capex_value(selected)
    if current_value is None:
        return _capex_gap("current_capex_fact_missing")

    period = date.fromisoformat(normalized_period)
    if period.month == 12:
        return _capex_success(
            value=abs(current_value),
            method="annual_reported_cash_outflow",
            source_periods={"annual": normalized_period},
            quality_flag="reported_annual_proxy",
        )
    if period.month not in {3, 6, 9}:
        return _capex_gap("unsupported_interim_report_period")

    prior_annual_period = f"{period.year - 1:04d}-12-31"
    prior_same_period = f"{period.year - 1:04d}-{period.month:02d}-{period.day:02d}"
    prior_annual = _extract_capex_value(by_period.get(prior_annual_period) or {})
    prior_comparable = _extract_capex_value(by_period.get(prior_same_period) or {})
    if prior_annual is None or prior_comparable is None:
        return _capex_gap(
            "ttm_capex_bridge_incomplete",
            source_periods={
                "current_cumulative": normalized_period,
                "prior_annual": prior_annual_period,
                "prior_same_period_cumulative": prior_same_period,
            },
        )

    ttm_value = abs(current_value) + abs(prior_annual) - abs(prior_comparable)
    if not math.isfinite(ttm_value) or ttm_value < 0:
        return _capex_gap("ttm_capex_bridge_invalid")
    return _capex_success(
        value=ttm_value,
        method="ttm_cumulative_cash_flow_bridge",
        source_periods={
            "current_cumulative": normalized_period,
            "prior_annual": prior_annual_period,
            "prior_same_period_cumulative": prior_same_period,
        },
        quality_flag="derived_ttm_proxy",
    )


def derive_depreciation_and_amortization(
    bundles: Iterable[Dict[str, Any]],
    *,
    selected_report_period: str,
) -> Dict[str, Any]:
    """Extract real D&A from cash-flow facts with TTM bridge and annual Q1/Q3 fallback.

    Note: A-share Q1 and Q3 reports commonly omit the indirect cash-flow D&A
    breakdown; when the selected interim report lacks D&A components, this
    function falls back cleanly to the latest prior annual report's D&A with
    explicit lineage.
    """
    normalized_period = _normalize_iso_date(selected_report_period)
    if not normalized_period:
        return _flow_gap("depreciation_and_amortization", "invalid_selected_report_period")

    by_period = _index_bundles_by_period(bundles)
    selected = by_period.get(normalized_period)
    if selected is None:
        return _flow_gap("depreciation_and_amortization", "selected_report_period_missing")

    current_da, components = _extract_da_value(selected)
    period = date.fromisoformat(normalized_period)

    if current_da is not None and period.month == 12:
        return _flow_success(
            field_name="depreciation_and_amortization",
            value=current_da,
            method="annual_reported_da_components",
            source_periods={"annual": normalized_period},
            quality_flag="reported_annual_da",
            extra={"components": components, "source_fields": [f"cash_flow_sheet.{k}" for k in components]},
        )

    if current_da is not None and period.month in {3, 6, 9}:
        prior_annual_period = f"{period.year - 1:04d}-12-31"
        prior_same_period = f"{period.year - 1:04d}-{period.month:02d}-{period.day:02d}"
        prior_annual, _ = _extract_da_value(by_period.get(prior_annual_period) or {})
        prior_comparable, _ = _extract_da_value(by_period.get(prior_same_period) or {})
        if prior_annual is not None and prior_comparable is not None:
            ttm_value = current_da + prior_annual - prior_comparable
            if math.isfinite(ttm_value) and ttm_value >= 0:
                return _flow_success(
                    field_name="depreciation_and_amortization",
                    value=ttm_value,
                    method="ttm_cumulative_da_bridge",
                    source_periods={
                        "current_cumulative": normalized_period,
                        "prior_annual": prior_annual_period,
                        "prior_same_period_cumulative": prior_same_period,
                    },
                    quality_flag="derived_ttm_da",
                    extra={"components": components},
                )

    # A-share Q1/Q3 reports frequently omit indirect CF D&A; fall back to latest prior annual.
    prior_annuals = sorted(
        (p for p in by_period if p < normalized_period and p.endswith("-12-31")),
        reverse=True,
    )
    for annual_period in prior_annuals:
        annual_da, annual_components = _extract_da_value(by_period[annual_period])
        if annual_da is not None:
            return _flow_success(
                field_name="depreciation_and_amortization",
                value=annual_da,
                method="fallback_latest_prior_annual_da",
                source_periods={"annual": annual_period, "requested_period": normalized_period},
                quality_flag="prior_annual_da_fallback",
                warnings=["da_fallback_to_latest_prior_annual"],
                extra={"components": annual_components},
            )

    if current_da is not None:
        return _flow_gap(
            "depreciation_and_amortization",
            "ttm_bridge_incomplete",
            source_periods={"current_cumulative": normalized_period},
        )
    return _flow_gap("depreciation_and_amortization", "da_components_missing")


def derive_ttm_financial_flows(
    bundles: Iterable[Dict[str, Any]],
    *,
    selected_report_period: str,
    flow_fields: Sequence[str] = DEFAULT_TTM_FLOW_FIELDS,
) -> Dict[str, Any]:
    """Bridge cumulative YTD interim filings into TTM annual equivalents for flow metrics."""
    normalized_period = _normalize_iso_date(selected_report_period)
    if not normalized_period:
        return {
            "status": "unavailable",
            "selected_report_period": selected_report_period,
            "is_interim": None,
            "values": {},
            "fields": {},
            "incomplete_fields": list(flow_fields),
            "warnings": ["invalid_selected_report_period"],
        }

    by_period = _index_bundles_by_period(bundles)
    selected = by_period.get(normalized_period)
    if selected is None:
        return {
            "status": "unavailable",
            "selected_report_period": normalized_period,
            "is_interim": None,
            "values": {},
            "fields": {},
            "incomplete_fields": list(flow_fields),
            "warnings": ["selected_report_period_missing"],
        }

    period = date.fromisoformat(normalized_period)
    is_interim = period.month in {3, 6, 9}
    prior_annual_period = f"{period.year - 1:04d}-12-31"
    prior_same_period = f"{period.year - 1:04d}-{period.month:02d}-{period.day:02d}"

    field_results: Dict[str, Dict[str, Any]] = {}
    values: Dict[str, float] = {}
    incomplete_fields: List[str] = []
    warnings: List[str] = []

    for field_name in flow_fields:
        if field_name == "depreciation_and_amortization":
            da_res = derive_depreciation_and_amortization(
                by_period.values(),
                selected_report_period=normalized_period,
            )
            field_results[field_name] = da_res
            if da_res.get("status") == "success" and da_res.get("value") is not None:
                values[field_name] = float(da_res["value"])
                warnings.extend(da_res.get("warnings") or [])
            else:
                if da_res.get("missing_reason") == "ttm_bridge_incomplete":
                    incomplete_fields.append(field_name)
                    warnings.append(f"ttm_bridge_incomplete:{field_name}")
            continue

        current_value = _extract_flow_value(selected, field_name)
        if current_value is None:
            field_results[field_name] = _flow_gap(field_name, "current_flow_fact_missing")
            continue

        if period.month == 12:
            res = _flow_success(
                field_name=field_name,
                value=current_value,
                method="annual_reported_flow",
                source_periods={"annual": normalized_period},
                quality_flag="reported_annual",
            )
            field_results[field_name] = res
            values[field_name] = float(current_value)
            continue

        if not is_interim:
            field_results[field_name] = _flow_gap(field_name, "unsupported_interim_report_period")
            incomplete_fields.append(field_name)
            warnings.append(f"ttm_bridge_incomplete:{field_name}")
            continue

        prior_annual = _extract_flow_value(by_period.get(prior_annual_period) or {}, field_name)
        prior_comparable = _extract_flow_value(by_period.get(prior_same_period) or {}, field_name)
        if prior_annual is None or prior_comparable is None:
            field_results[field_name] = _flow_gap(
                field_name,
                "ttm_bridge_incomplete",
                source_periods={
                    "current_cumulative": normalized_period,
                    "prior_annual": prior_annual_period,
                    "prior_same_period_cumulative": prior_same_period,
                },
            )
            incomplete_fields.append(field_name)
            warnings.append(f"ttm_bridge_incomplete:{field_name}")
            continue

        ttm_value = current_value + prior_annual - prior_comparable
        if not math.isfinite(ttm_value):
            field_results[field_name] = _flow_gap(field_name, "ttm_bridge_invalid")
            incomplete_fields.append(field_name)
            warnings.append(f"ttm_bridge_incomplete:{field_name}")
            continue

        res = _flow_success(
            field_name=field_name,
            value=ttm_value,
            method="ttm_cumulative_flow_bridge",
            source_periods={
                "current_cumulative": normalized_period,
                "prior_annual": prior_annual_period,
                "prior_same_period_cumulative": prior_same_period,
            },
            quality_flag="derived_ttm",
            extra={
                "current_ytd": current_value,
                "prior_annual": prior_annual,
                "prior_same_period_ytd": prior_comparable,
            },
        )
        field_results[field_name] = res
        values[field_name] = float(ttm_value)

    overall_status = (
        "success"
        if not incomplete_fields and values
        else ("partial" if values else "unavailable")
    )
    payload = {
        "status": overall_status,
        "selected_report_period": normalized_period,
        "is_interim": is_interim,
        "values": values,
        "fields": field_results,
        "incomplete_fields": incomplete_fields,
        "warnings": list(dict.fromkeys(warnings)),
    }
    payload["lineage_hash"] = _stable_hash(
        {
            "status": overall_status,
            "selected_report_period": normalized_period,
            "values": values,
            "incomplete_fields": incomplete_fields,
        }
    )
    return payload


def derive_working_capital_change(
    bundles: Iterable[Dict[str, Any]],
    *,
    selected_report_period: str,
) -> Dict[str, Any]:
    """Derive ΔNWC from consecutive operating working-capital balance-sheet snapshots.

    Uses year-over-year comparable period (matching a 12-month TTM flow horizon)
    when available, otherwise falls back to the latest prior annual report.
    """
    normalized_period = _normalize_iso_date(selected_report_period)
    if not normalized_period:
        return _flow_gap("change_in_working_capital", "invalid_selected_report_period")

    by_period = _index_bundles_by_period(bundles)
    selected = by_period.get(normalized_period)
    if selected is None:
        return _flow_gap("change_in_working_capital", "selected_report_period_missing")

    current_nwc, current_assets, current_liabs = _extract_nwc(selected)
    if current_nwc is None:
        return _flow_gap("change_in_working_capital", "current_working_capital_fields_missing")

    period = date.fromisoformat(normalized_period)
    preferred_prior = f"{period.year - 1:04d}-{period.month:02d}-{period.day:02d}"
    fallback_annual = f"{period.year - 1:04d}-12-31"
    prior_candidates: List[str] = [preferred_prior]
    if fallback_annual != preferred_prior:
        prior_candidates.append(fallback_annual)

    prior_period_used: Optional[str] = None
    prior_nwc: Optional[float] = None
    prior_assets: Dict[str, float] = {}
    prior_liabs: Dict[str, float] = {}
    for candidate_period in prior_candidates:
        cand_bundle = by_period.get(candidate_period)
        if cand_bundle is None:
            continue
        cand_nwc, cand_a, cand_l = _extract_nwc(cand_bundle)
        if cand_nwc is not None:
            prior_period_used = candidate_period
            prior_nwc = cand_nwc
            prior_assets = cand_a
            prior_liabs = cand_l
            break

    if prior_nwc is None or prior_period_used is None:
        return _flow_gap(
            "change_in_working_capital",
            "prior_working_capital_period_missing",
            source_periods={"current": normalized_period, "expected_prior": preferred_prior},
        )

    delta_nwc = current_nwc - prior_nwc
    return _flow_success(
        field_name="change_in_working_capital",
        value=delta_nwc,
        method=(
            "yoy_balance_sheet_nwc_delta"
            if prior_period_used == preferred_prior
            else "prior_annual_balance_sheet_nwc_delta"
        ),
        source_periods={"current": normalized_period, "prior": prior_period_used},
        quality_flag="derived_from_balance_sheet_delta",
        extra={
            "current_nwc": current_nwc,
            "prior_nwc": prior_nwc,
            "current_operating_assets": current_assets,
            "current_operating_liabilities": current_liabs,
            "prior_operating_assets": prior_assets,
            "prior_operating_liabilities": prior_liabs,
        },
    )


def derive_cash_and_debt(bundle: Dict[str, Any]) -> Dict[str, Any]:
    """Derive DCF cash, debt, lease liabilities, minority interest, and investment property."""
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    balance_sheet = facts.get("balance_sheet") if isinstance(facts, dict) else {}
    if not isinstance(balance_sheet, dict):
        balance_sheet = {}

    cash_source = next(
        (
            field_name
            for field_name in ("total_cash", "cash")
            if _safe_float(balance_sheet.get(field_name)) is not None
        ),
        None,
    )
    cash_value = (
        abs(_safe_float(balance_sheet.get(cash_source)) or 0.0)
        if cash_source
        else None
    )
    debt_components = {
        field_name: abs(value)
        for field_name in INTEREST_BEARING_DEBT_FIELDS
        if (value := _safe_float(balance_sheet.get(field_name))) is not None
    }
    debt_value = sum(debt_components.values()) if debt_components else None
    lease_value = _safe_float(balance_sheet.get("lease_debt"))
    if lease_value is not None:
        lease_value = abs(lease_value)

    minority_value = _safe_float(balance_sheet.get("minority_equity"))
    minority_source = "balance_sheet.minority_equity" if minority_value is not None else None
    if minority_value is None:
        top_minority = _safe_float(bundle.get("minority_equity"))
        if top_minority is not None:
            minority_value = top_minority
            minority_source = "financial_facts.minority_equity"

    investment_property_value = _safe_float(balance_sheet.get("investment_property"))
    if investment_property_value is not None:
        investment_property_value = abs(investment_property_value)

    payload = {
        "status": "success" if cash_value is not None and debt_value is not None else "partial",
        "cash_and_equivalents": cash_value,
        "cash_source_field": (
            f"balance_sheet.{cash_source}" if cash_source else None
        ),
        "total_debt": debt_value,
        "debt_definition": "sum_of_available_interest_bearing_debt_components",
        "debt_components": debt_components,
        "lease_liabilities": lease_value,
        "lease_source_field": (
            "balance_sheet.lease_debt" if lease_value is not None else None
        ),
        "minority_interest": minority_value,
        "minority_interest_source_field": minority_source,
        "investment_property": investment_property_value,
        "investment_property_source_field": (
            "balance_sheet.investment_property"
            if investment_property_value is not None
            else None
        ),
        "excluded_fields": [
            "balance_sheet.total_debt",
            "balance_sheet.current_total_debt",
            "balance_sheet.non_current_debt_total",
        ],
        "quality_flag": (
            "derived_from_balance_sheet_components"
            if debt_components
            else "interest_bearing_debt_components_missing"
        ),
        "warnings": [],
    }
    if cash_value is None:
        payload["warnings"].append("cash_and_equivalents_missing")
    if debt_value is None:
        payload["warnings"].append("interest_bearing_debt_missing")
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def derive_tier0_financial_fields(bundle: Dict[str, Any]) -> Dict[str, Any]:
    """Extract Tier 0 locally stored profit/balance-sheet fields for DCF normalization."""
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    profit_sheet = facts.get("profit_sheet") if isinstance(facts, dict) else {}
    balance_sheet = facts.get("balance_sheet") if isinstance(facts, dict) else {}
    if not isinstance(profit_sheet, dict):
        profit_sheet = {}
    if not isinstance(balance_sheet, dict):
        balance_sheet = {}

    extracted: Dict[str, float] = {}
    sources: Dict[str, str] = {}

    rd_value = _safe_float(profit_sheet.get("research_and_development_expenses"))
    if rd_value is not None:
        extracted["research_and_development"] = abs(rd_value)
        sources["research_and_development"] = "profit_sheet.research_and_development_expenses"

    # Prefer non-financial interest expense when present to avoid bank deposit interest distortion.
    interest_fin = _safe_float(profit_sheet.get("financial_interest_expenses"))
    interest_gen = _safe_float(profit_sheet.get("interest_expenses"))
    if interest_fin is not None and interest_fin != 0:
        extracted["interest_expense"] = abs(interest_fin)
        sources["interest_expense"] = "profit_sheet.financial_interest_expenses"
    elif interest_gen is not None:
        extracted["interest_expense"] = abs(interest_gen)
        sources["interest_expense"] = "profit_sheet.interest_expenses"

    tax_value = _safe_float(profit_sheet.get("income_tax_expense"))
    if tax_value is not None:
        extracted["income_tax_expense"] = tax_value
        sources["income_tax_expense"] = "profit_sheet.income_tax_expense"

    pre_tax_value = _safe_float(profit_sheet.get("profit_total"))
    pre_tax_source = "profit_sheet.profit_total"
    if pre_tax_value is None:
        pre_tax_value = _safe_float(bundle.get("pre_tax_profit"))
        pre_tax_source = "financial_facts.pre_tax_profit"
    if pre_tax_value is not None:
        extracted["pre_tax_profit"] = pre_tax_value
        sources["pre_tax_profit"] = pre_tax_source

    deducted_ni = _safe_float(profit_sheet.get("index_deduct_holder_net_profit"))
    if deducted_ni is not None:
        extracted["deducted_net_income_parent"] = deducted_ni
        sources["deducted_net_income_parent"] = "profit_sheet.index_deduct_holder_net_profit"

    minority_value = _safe_float(balance_sheet.get("minority_equity"))
    minority_source = "balance_sheet.minority_equity"
    if minority_value is None:
        minority_value = _safe_float(bundle.get("minority_equity"))
        minority_source = "financial_facts.minority_equity"
    if minority_value is not None:
        extracted["minority_interest"] = minority_value
        sources["minority_interest"] = minority_source

    inv_prop = _safe_float(balance_sheet.get("investment_property"))
    if inv_prop is not None:
        extracted["investment_property"] = abs(inv_prop)
        sources["investment_property"] = "balance_sheet.investment_property"

    payload = {
        "status": "success" if extracted else "empty",
        "values": extracted,
        "sources": sources,
    }
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def load_canonical_dividend_rows(
    quotes_db_path: Optional[str],
    instrument_id: str,
    *,
    limit: int = 20,
) -> List[Dict[str, Any]]:
    """Read PIT-relevant cash dividend rows from canonical corporate actions (read-only)."""
    import sqlite3
    from pathlib import Path

    if not quotes_db_path:
        return []
    path = Path(quotes_db_path)
    if not path.is_file():
        return []
    resolved = path.resolve()
    try:
        with sqlite3.connect(f"file:{resolved}?mode=ro", uri=True) as conn:
            conn.row_factory = sqlite3.Row
            fetched = conn.execute(
                """
                SELECT r.canonical_event_id, r.action_type, r.announcement_date,
                       r.effective_date, r.cash_dividend_per_share, r.currency,
                       r.decision_available_at
                FROM canonical_corporate_action_current c
                JOIN canonical_corporate_action_revisions r
                  ON r.canonical_event_id = c.canonical_event_id
                 AND r.projection_revision_id = c.projection_revision_id
                WHERE r.instrument_id = ?
                  AND r.action_type IN ('dividend', 'mixed_distribution')
                  AND r.cash_dividend_per_share > 0
                ORDER BY COALESCE(r.announcement_date, r.effective_date) DESC
                LIMIT ?
                """,
                (instrument_id, int(limit)),
            ).fetchall()
        return [dict(item) for item in fetched]
    except sqlite3.Error:
        return []


def derive_dividend_payout_ratio(
    corporate_action_rows: Iterable[Dict[str, Any]],
    *,
    valuation_date: str,
    net_income: Optional[float],
    shares_outstanding: Optional[float],
    lookback_days: int = 365,
) -> Dict[str, Any]:
    """Derive PIT trailing cash dividend payout ratio from canonical corporate actions."""
    cutoff = _normalize_iso_date(valuation_date)
    if not cutoff:
        return _flow_gap("dividend_payout_ratio", "invalid_valuation_date")

    ni_value = _safe_float(net_income)
    shares_value = _safe_float(shares_outstanding)
    if ni_value is None or ni_value <= 0:
        return _flow_gap("dividend_payout_ratio", "positive_net_income_required")
    if shares_value is None or shares_value <= 0:
        return _flow_gap("dividend_payout_ratio", "positive_shares_outstanding_required")

    cutoff_dt = date.fromisoformat(cutoff)
    window_start = (cutoff_dt - timedelta(days=int(lookback_days))).isoformat()
    eligible_events: List[Dict[str, Any]] = []
    total_dps = 0.0

    for row in corporate_action_rows:
        if not isinstance(row, dict):
            continue
        action_type = str(row.get("action_type") or "").lower()
        if action_type not in {"dividend", "mixed_distribution"}:
            continue
        dps = _safe_float(row.get("cash_dividend_per_share"))
        if dps is None or dps <= 0:
            continue
        pit_date = _normalize_iso_date(row.get("announcement_date")) or _normalize_iso_date(
            row.get("effective_date")
        )
        date_basis = "announcement_date" if _normalize_iso_date(row.get("announcement_date")) else "effective_date"
        if not pit_date or pit_date > cutoff or pit_date < window_start:
            continue
        total_dps += dps
        eligible_events.append(
            {
                "canonical_event_id": row.get("canonical_event_id"),
                "cash_dividend_per_share": dps,
                "pit_date": pit_date,
                "pit_date_basis": date_basis,
                "effective_date": _normalize_iso_date(row.get("effective_date")),
            }
        )

    if not eligible_events:
        return _flow_gap(
            "dividend_payout_ratio",
            "no_pit_cash_dividends_in_window",
            source_periods={"window_start": window_start, "valuation_date": cutoff},
        )

    total_cash_dividend = total_dps * shares_value
    raw_payout = total_cash_dividend / ni_value
    warnings: List[str] = []
    if raw_payout > 1.5:
        warnings.append("dividend_payout_ratio_clamped_upper")
        payout_value = 1.5
    else:
        payout_value = raw_payout

    return _flow_success(
        field_name="dividend_payout_ratio",
        value=payout_value,
        method="pit_canonical_corporate_action_ttm_dividend_over_net_income",
        source_periods={"window_start": window_start, "valuation_date": cutoff},
        quality_flag="derived_pit_corporate_action",
        warnings=warnings,
        extra={
            "raw_payout_ratio": raw_payout,
            "trailing_cash_dps": total_dps,
            "total_cash_dividend_implied": total_cash_dividend,
            "event_count": len(eligible_events),
            "events": eligible_events,
            "source_table": "canonical_corporate_action_current",
        },
    )


def enrich_instrument_with_industry(
    instrument: Dict[str, Any],
    membership: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Copy authoritative industry identity into the DCF instrument view."""
    enriched = deepcopy(instrument)
    if not isinstance(membership, dict):
        enriched["dcf_industry_mapping_status"] = "missing"
        return enriched
    for field_name in (
        "taxonomy_system",
        "taxonomy_version",
        "industry_code",
        "industry_name",
        "industry_level",
        "mapping_status",
        "effective_date",
        "sw_l1_code",
        "sw_l1_name",
        "sw_l2_code",
        "sw_l2_name",
        "sw_l3_code",
        "sw_l3_name",
        "source",
        "source_mode",
        "data_as_of",
    ):
        if membership.get(field_name) is not None:
            target = field_name if field_name.startswith("sw_") else f"dcf_industry_{field_name}"
            enriched[target] = membership[field_name]
    enriched["dcf_industry_membership"] = deepcopy(membership)
    enriched["dcf_industry_mapping_status"] = str(
        membership.get("mapping_status") or "unknown"
    )
    return enriched


def _index_bundles_by_period(bundles: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    by_period: Dict[str, Dict[str, Any]] = {}
    for bundle in bundles:
        if not isinstance(bundle, dict):
            continue
        period_key = _normalize_iso_date(bundle.get("report_period"))
        if period_key:
            by_period[period_key] = bundle
    return by_period


def _extract_capex_value(bundle: Dict[str, Any]) -> Optional[float]:
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    if not isinstance(facts, dict):
        return None
    cash_flow = facts.get("cash_flow_sheet") or {}
    if not isinstance(cash_flow, dict):
        return None
    return _safe_float(cash_flow.get("pay_fixed_assets_etc_cash"))


def _extract_da_value(bundle: Dict[str, Any]) -> Tuple[Optional[float], Dict[str, float]]:
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    if not isinstance(facts, dict):
        return None, {}
    cash_flow = facts.get("cash_flow_sheet") or {}
    if not isinstance(cash_flow, dict):
        return None, {}
    components: Dict[str, float] = {}
    for field_name in DA_COMPONENT_FIELDS:
        parsed = _safe_float(cash_flow.get(field_name))
        if parsed is not None:
            components[field_name] = abs(parsed)
    if not components:
        return None, {}
    return sum(components.values()), components


def _extract_flow_value(bundle: Dict[str, Any], field_name: str) -> Optional[float]:
    direct = _safe_float(bundle.get(field_name))
    if direct is not None:
        return direct
    latest_facts = bundle.get("latest_facts")
    if isinstance(latest_facts, dict):
        nested_direct = _safe_float(latest_facts.get(field_name))
        if nested_direct is not None:
            return nested_direct
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    if not isinstance(facts, dict):
        return None
    if field_name == "operating_cf":
        cf = facts.get("cash_flow_sheet") or {}
        if isinstance(cf, dict):
            return _safe_float(cf.get("operating_cf") or cf.get("net_operate_cash_flow"))
    ps = facts.get("profit_sheet") or {}
    if isinstance(ps, dict):
        if field_name == "net_income_parent":
            return _safe_float(ps.get("net_income_parent") or ps.get("parent_holder_net_profit"))
        return _safe_float(ps.get(field_name))
    return None


def _extract_nwc(
    bundle: Dict[str, Any],
) -> Tuple[Optional[float], Dict[str, float], Dict[str, float]]:
    facts = bundle.get("facts") or bundle.get("facts_json") or {}
    if not isinstance(facts, dict):
        return None, {}, {}
    bs = facts.get("balance_sheet") or {}
    if not isinstance(bs, dict):
        return None, {}, {}
    assets = {
        field_name: value
        for field_name in OPERATING_CURRENT_ASSET_FIELDS
        if (value := _safe_float(bs.get(field_name))) is not None
    }
    liabs = {
        field_name: value
        for field_name in OPERATING_CURRENT_LIABILITY_FIELDS
        if (value := _safe_float(bs.get(field_name))) is not None
    }
    if not assets and not liabs:
        return None, {}, {}
    return sum(assets.values()) - sum(liabs.values()), assets, liabs


def _capex_success(
    *,
    value: float,
    method: str,
    source_periods: Dict[str, str],
    quality_flag: str,
) -> Dict[str, Any]:
    payload = {
        "status": "success",
        "value": value,
        "method": method,
        "source_field": CAPEX_SOURCE_FIELD,
        "source_periods": source_periods,
        "quality_flag": quality_flag,
        "proxy_scope": "fixed_intangible_and_other_long_term_asset_cash_purchases",
        "warnings": ["capital_expenditure_is_cash_purchase_proxy"],
    }
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def _capex_gap(
    reason: str,
    *,
    source_periods: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    payload = {
        "status": "unavailable",
        "value": None,
        "method": None,
        "source_field": CAPEX_SOURCE_FIELD,
        "source_periods": source_periods or {},
        "quality_flag": "missing_or_incomplete",
        "missing_reason": reason,
        "warnings": [reason],
    }
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def _flow_success(
    *,
    field_name: str,
    value: float,
    method: str,
    source_periods: Dict[str, str],
    quality_flag: str,
    warnings: Optional[List[str]] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "field": field_name,
        "status": "success",
        "value": value,
        "method": method,
        "source_periods": source_periods,
        "quality_flag": quality_flag,
        "warnings": list(warnings or []),
    }
    if extra:
        payload.update(extra)
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def _flow_gap(
    field_name: str,
    reason: str,
    *,
    source_periods: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "field": field_name,
        "status": "unavailable",
        "value": None,
        "method": None,
        "source_periods": source_periods or {},
        "quality_flag": "missing_or_incomplete",
        "missing_reason": reason,
        "warnings": [reason],
    }
    payload["lineage_hash"] = _stable_hash(payload)
    return payload


def _safe_float(value: Any) -> Optional[float]:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _normalize_iso_date(value: Any) -> Optional[str]:
    text = str(value or "").strip()[:10]
    if not text:
        return None
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _stable_hash(payload: Dict[str, Any]) -> str:
    encoded = json.dumps(
        payload,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


__all__ = [
    "A_SHARE_EXCHANGES",
    "CAPEX_SOURCE_FIELD",
    "DA_COMPONENT_FIELDS",
    "DEFAULT_TTM_FLOW_FIELDS",
    "INTEREST_BEARING_DEBT_FIELDS",
    "OPERATING_CURRENT_ASSET_FIELDS",
    "OPERATING_CURRENT_LIABILITY_FIELDS",
    "derive_capital_expenditure",
    "derive_cash_and_debt",
    "derive_depreciation_and_amortization",
    "derive_dividend_payout_ratio",
    "derive_tier0_financial_fields",
    "derive_ttm_financial_flows",
    "derive_working_capital_change",
    "enrich_instrument_with_industry",
    "estimate_a_share_filing_deadline",
    "load_canonical_dividend_rows",
    "resolve_financial_availability",
    "select_financial_bundle_as_of",
]
