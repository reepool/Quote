"""
Valuation history, relative valuation, and DCF helpers for research APIs.
"""

from __future__ import annotations

import hashlib
import json
import math
from abc import ABC, abstractmethod
from copy import deepcopy
from statistics import fmean, median
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from .professional_dcf import ProfessionalDcfEngine
from .providers.base import ValuationHistorySnapshot


DEFAULT_VALUATION_PARAMETERS: Dict[str, Any] = {
    "history": {
        "lookback_days": 252,
        "flow_input_mode": "cumulative_ytd",
        "require_availability_date": True,
        "forward_metrics_enabled": False,
    },
    "relative": {
        "taxonomy_system": "sw",
        "benchmark_level": 2,
        "benchmark_field": "sw_l2_code",
        "require_authoritative": True,
        "min_peer_count": 3,
        "max_peer_rows": 20,
        "metric_variants": ["pe_ttm", "pb_mrq", "ps_ttm"],
        "include_compatibility_metrics": True,
    },
    "dcf": {
        "projection_years": 5,
        "risk_free_rate": 0.02,
        "equity_risk_premium": 0.06,
        "default_beta": 1.0,
        "discount_rate": 0.10,
        "terminal_growth": 0.03,
        "base_growth_rate": 0.08,
        "bear_growth_rate": 0.04,
        "bull_growth_rate": 0.12,
        "sensitivity_growth_rates": [0.04, 0.06, 0.08],
        "sensitivity_discount_rates": [0.09, 0.10, 0.11],
    },
}

VALUATION_METRIC_FIELDS: Tuple[str, ...] = (
    "pe_static",
    "pe_ttm",
    "pe_forward",
    "pb_mrq",
    "ps_static",
    "ps_ttm",
    "ps_forward",
)

VALUATION_PERCENTILE_FIELDS: Tuple[str, ...] = (
    "pe_ratio",
    "pb_ratio",
    "ps_ratio",
    *VALUATION_METRIC_FIELDS,
)

VALUATION_PERCENTILE_DEFAULT_FIELDS: Tuple[str, ...] = (
    "pe_ttm",
    "pb_mrq",
    "ps_ttm",
)

VALUATION_PERCENTILE_NEGATIVE_POLICIES: Tuple[str, ...] = (
    "flag",
    "include",
    "exclude",
)

HISTORY_PARAMETER_HASH_EXCLUDED_KEYS = {
    "lookback_days",
    "window_mode",
    "quote_limit_days",
    "default_write_policy",
    "periodic_rebuild_window_mode",
    "progress_log_every",
    "max_runtime_seconds",
}

BENCHMARK_FIELD_DEFINITIONS: Dict[str, Dict[str, Any]] = {
    "sw_l1_code": {
        "level": 1,
        "name_field": "sw_l1_name",
        "missing_reason": "sw_l1_membership_not_available",
    },
    "sw_l2_code": {
        "level": 2,
        "name_field": "sw_l2_name",
        "missing_reason": "sw_l2_membership_not_available",
    },
    "sw_l3_code": {
        "level": 3,
        "name_field": "sw_l3_name",
        "missing_reason": "sw_l3_membership_not_available",
    },
}


class BaseDcfEngine(ABC):
    """Base abstraction for DCF implementations."""

    calc_method = "dcf_base"
    calc_version = "dcf_base.v1"

    @abstractmethod
    def run(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Run a DCF valuation using one normalized financial bundle."""


class ResearchValuationService:
    """Build valuation history, relative valuation, and DCF outputs."""

    def __init__(self, parameters: Optional[Dict[str, Any]] = None):
        self.parameters = self._merge_parameters(parameters or {})
        self.professional_dcf_engine = ProfessionalDcfEngine(
            self.parameters.get("dcf", {}).get("professional")
            or self.parameters.get("professional_dcf")
            or self.parameters.get("dcf")
        )

    def build_history_snapshots(
        self,
        quotes: pd.DataFrame,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
    ) -> List[ValuationHistorySnapshot]:
        if quotes is None or quotes.empty:
            return []

        financial_facts = self._prepare_financial_fact_history(financial_bundle)
        valuation_inputs = self._prepare_valuation_inputs(financial_bundle)

        ordered = quotes.copy()
        ordered["time"] = pd.to_datetime(ordered["time"])
        ordered = ordered.sort_values("time").reset_index(drop=True)

        parameter_hash = self.history_identity()["parameter_hash"]
        snapshots: List[ValuationHistorySnapshot] = []
        for _, row in ordered.iterrows():
            close_price = self._safe_positive_float(row.get("close"))
            if close_price is None:
                continue

            as_of_date = row["time"].date().isoformat()
            eligible_facts = self._eligible_financial_facts(
                financial_facts,
                as_of_date=as_of_date,
            )

            valuation_input = self._resolve_valuation_input(
                valuation_inputs,
                as_of_date=as_of_date,
                close_price=close_price,
            )
            shares_outstanding = valuation_input.get("shares_outstanding")
            market_cap = valuation_input.get("market_cap")
            float_market_cap = valuation_input.get("float_market_cap")
            input_source = valuation_input.get("source")
            if not eligible_facts:
                if market_cap is None:
                    continue
                metric_details = self._build_unavailable_metric_details(
                    market_cap=market_cap,
                    missing_reason="financial_facts_not_available",
                )
                snapshots.append(
                    ValuationHistorySnapshot(
                        instrument_id=instrument.get("instrument_id", ""),
                        symbol=instrument.get("symbol", ""),
                        exchange=instrument.get("exchange", ""),
                        as_of_date=as_of_date,
                        close_price=close_price,
                        market_cap=market_cap,
                        float_market_cap=float_market_cap,
                        parameter_hash=parameter_hash,
                        details_json={
                            "valuation_scope": "market_cap_only",
                            "missing_reason": "financial_facts_not_available",
                            "valuation_input": self._compact_valuation_input_lineage(
                                input_source
                            ),
                            "shares_outstanding": shares_outstanding,
                            "float_market_cap": float_market_cap,
                            "metrics": metric_details,
                        },
                    )
                )
                continue

            latest_fact = eligible_facts[0]
            if market_cap is None:
                shares_outstanding = self._latest_positive_fact_value(
                    eligible_facts,
                    "shares_outstanding",
                )
                if shares_outstanding is None:
                    continue
                market_cap = close_price * shares_outstanding
                input_source = {
                    "source": "financial_core_facts",
                    "source_mode": "local",
                    "input_kind": "shares_outstanding",
                    "as_of_date": latest_fact.get("data_available_date"),
                        "unit": "share",
                        "resolution": "price_times_explicit_shares_outstanding",
                    }
            elif shares_outstanding is None:
                shares_outstanding = self._latest_positive_fact_value(
                    eligible_facts,
                    "shares_outstanding",
                )
            if market_cap is None:
                continue
            metric_details = self._build_metric_details(
                market_cap=market_cap,
                eligible_facts=eligible_facts,
            )
            pe_ttm = self._metric_value(metric_details, "pe_ttm")
            pe_static = self._metric_value(metric_details, "pe_static")
            pb_mrq = self._metric_value(metric_details, "pb_mrq")
            ps_ttm = self._metric_value(metric_details, "ps_ttm")
            ps_static = self._metric_value(metric_details, "ps_static")
            pe_forward = self._metric_value(metric_details, "pe_forward")
            ps_forward = self._metric_value(metric_details, "ps_forward")

            snapshots.append(
                ValuationHistorySnapshot(
                    instrument_id=instrument.get("instrument_id", ""),
                    symbol=instrument.get("symbol", ""),
                    exchange=instrument.get("exchange", ""),
                    as_of_date=as_of_date,
                    close_price=close_price,
                    market_cap=market_cap,
                    float_market_cap=float_market_cap,
                    pe_ratio=pe_ttm if pe_ttm is not None else pe_static,
                    pb_ratio=pb_mrq,
                    ps_ratio=ps_ttm if ps_ttm is not None else ps_static,
                    pe_static=pe_static,
                    pe_ttm=pe_ttm,
                    pe_forward=pe_forward,
                    pb_mrq=pb_mrq,
                    ps_static=ps_static,
                    ps_ttm=ps_ttm,
                    ps_forward=ps_forward,
                    parameter_hash=parameter_hash,
                    details_json={
                        "report_period": latest_fact.get("report_period"),
                        "latest_financial_report_period": latest_fact.get("report_period"),
                        "latest_financial_available_date": latest_fact.get(
                            "data_available_date"
                        ),
                        "valuation_input": self._compact_valuation_input_lineage(
                            input_source
                        ),
                        "shares_outstanding": shares_outstanding,
                        "float_market_cap": float_market_cap,
                        "revenue": latest_fact.get("revenue"),
                        "net_income": latest_fact.get("net_income"),
                        "equity": latest_fact.get("equity"),
                        "metrics": metric_details,
                    },
                )
            )

        return snapshots

    def history_identity(self) -> Dict[str, Any]:
        """Return the storage identity for current valuation history parameters."""
        canonical_hash = self._build_parameter_hash(
            self._history_calculation_parameters()
        )
        legacy_hash = self._build_parameter_hash(self.parameters.get("history", {}))
        compatible_hashes = [canonical_hash]
        if legacy_hash != canonical_hash:
            compatible_hashes.append(legacy_hash)
        return {
            "calc_method": ValuationHistorySnapshot.calc_method,
            "calc_version": ValuationHistorySnapshot.calc_version,
            "parameter_hash": canonical_hash,
            "compatible_parameter_hashes": compatible_hashes,
        }

    def candidate_history_dates(
        self,
        quotes: pd.DataFrame,
        financial_bundle: Dict[str, Any],
    ) -> List[str]:
        """Return dates that could produce valuation rows without full metric work."""
        if quotes is None or quotes.empty:
            return []

        financial_facts = self._prepare_financial_fact_history(financial_bundle)
        valuation_inputs = self._prepare_valuation_inputs(financial_bundle)

        ordered = quotes.copy()
        ordered["time"] = pd.to_datetime(ordered["time"])
        ordered = ordered.sort_values("time").reset_index(drop=True)

        dates: List[str] = []
        for _, row in ordered.iterrows():
            close_price = self._safe_positive_float(row.get("close"))
            if close_price is None:
                continue

            as_of_date = row["time"].date().isoformat()
            eligible_facts = self._eligible_financial_facts(
                financial_facts,
                as_of_date=as_of_date,
            )

            valuation_input = self._resolve_valuation_input(
                valuation_inputs,
                as_of_date=as_of_date,
                close_price=close_price,
            )
            market_cap = valuation_input.get("market_cap")
            if not eligible_facts:
                if market_cap is not None:
                    dates.append(as_of_date)
                continue
            if market_cap is None:
                shares_outstanding = self._latest_positive_fact_value(
                    eligible_facts,
                    "shares_outstanding",
                )
                if shares_outstanding is None:
                    continue
            dates.append(as_of_date)

        return dates

    def _build_unavailable_metric_details(
        self,
        *,
        market_cap: float,
        missing_reason: str,
    ) -> Dict[str, Dict[str, Any]]:
        return {
            metric_name: self._unavailable_metric(
                metric_name,
                missing_reason,
                numerator=market_cap,
            )
            for metric_name in VALUATION_METRIC_FIELDS
        }

    @staticmethod
    def _compact_valuation_input_lineage(source: Any) -> Dict[str, Any]:
        if not isinstance(source, dict):
            return {}
        allowed = {
            "source",
            "source_mode",
            "input_kind",
            "as_of_date",
            "data_as_of",
            "unit",
            "market_cap",
            "shares_outstanding",
            "float_market_cap",
            "float_shares",
            "resolution",
            "missing_reason",
        }
        return {
            key: value
            for key, value in source.items()
            if key in allowed and value is not None
        }

    def _prepare_financial_fact_history(
        self,
        financial_bundle: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        raw_facts = (
            financial_bundle.get("financial_history")
            or financial_bundle.get("core_facts")
            or financial_bundle.get("facts_history")
            or [financial_bundle]
        )
        if not isinstance(raw_facts, list):
            raw_facts = [raw_facts]

        facts: List[Dict[str, Any]] = []
        require_availability_date = bool(
            self.parameters.get("history", {}).get("require_availability_date", True)
        )
        for raw_fact in raw_facts:
            if not isinstance(raw_fact, dict):
                continue
            report_period = str(raw_fact.get("report_period") or "").strip()
            period_key = self._report_period_key(
                report_period,
                raw_fact.get("fiscal_year"),
                raw_fact.get("fiscal_quarter"),
            )
            if period_key is None:
                continue
            available_date = self._normalize_date(
                raw_fact.get("data_available_date") or raw_fact.get("publish_date")
            )
            if require_availability_date and not available_date:
                continue
            if not available_date:
                available_date = "0001-01-01"

            item = dict(raw_fact)
            item["report_period"] = report_period
            item["fiscal_year"] = period_key[0]
            item["fiscal_quarter"] = period_key[1]
            item["period_key"] = period_key
            item["data_available_date"] = available_date
            for field_name in (
                "revenue",
                "net_income",
                "equity",
                "shares_outstanding",
            ):
                item[field_name] = self._safe_float(raw_fact.get(field_name))
            facts.append(item)

        facts.sort(key=lambda item: item["period_key"], reverse=True)
        return facts

    def _eligible_financial_facts(
        self,
        financial_facts: List[Dict[str, Any]],
        *,
        as_of_date: str,
    ) -> List[Dict[str, Any]]:
        return [
            fact
            for fact in financial_facts
            if fact.get("data_available_date")
            and str(fact["data_available_date"]) <= as_of_date
        ]

    def _prepare_valuation_inputs(
        self,
        financial_bundle: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        raw_inputs = financial_bundle.get("valuation_inputs") or []
        if not isinstance(raw_inputs, list):
            raw_inputs = [raw_inputs]

        prepared: List[Dict[str, Any]] = []
        for raw_input in raw_inputs:
            if not isinstance(raw_input, dict):
                continue
            as_of_date = self._normalize_date(
                raw_input.get("as_of_date") or raw_input.get("data_as_of")
            )
            if not as_of_date:
                continue
            market_cap = self._safe_positive_float(raw_input.get("market_cap"))
            shares_outstanding = self._safe_positive_float(
                raw_input.get("shares_outstanding")
            )
            if market_cap is None and shares_outstanding is None:
                continue
            unit = str(raw_input.get("unit") or "").strip().lower()
            diagnostics = raw_input.get("diagnostics") or raw_input.get("diagnostics_json")
            item = dict(raw_input)
            item["as_of_date"] = as_of_date
            item["market_cap"] = market_cap
            item["shares_outstanding"] = shares_outstanding
            item["unit"] = unit or None
            item["diagnostics"] = diagnostics if isinstance(diagnostics, dict) else {}
            prepared.append(item)

        prepared.sort(
            key=lambda item: (
                str(item.get("as_of_date") or ""),
                str(item.get("updated_at") or ""),
            ),
            reverse=True,
        )
        return prepared

    def _resolve_valuation_input(
        self,
        valuation_inputs: List[Dict[str, Any]],
        *,
        as_of_date: str,
        close_price: float,
    ) -> Dict[str, Any]:
        for valuation_input in valuation_inputs:
            input_date = str(valuation_input.get("as_of_date") or "")
            if input_date > as_of_date:
                continue
            data_as_of = str(valuation_input.get("data_as_of") or input_date)
            if data_as_of > as_of_date:
                continue
            market_cap = self._safe_positive_float(valuation_input.get("market_cap"))
            shares_outstanding = self._safe_positive_float(
                valuation_input.get("shares_outstanding")
            )
            float_market_cap = self._safe_positive_float(
                valuation_input.get("float_market_cap")
            )
            float_shares = self._safe_positive_float(
                valuation_input.get("float_shares")
            )
            if market_cap is None and shares_outstanding is None:
                continue
            resolved_market_cap = (
                market_cap
                if market_cap is not None
                else close_price * shares_outstanding
            )
            resolved_float_market_cap = (
                float_market_cap
                if float_market_cap is not None
                else (
                    close_price * float_shares if float_shares is not None else None
                )
            )
            source = {
                "source": valuation_input.get("source"),
                "source_mode": valuation_input.get("source_mode"),
                "input_kind": valuation_input.get("input_kind"),
                "as_of_date": input_date,
                "data_as_of": data_as_of,
                "unit": valuation_input.get("unit"),
                "market_cap": market_cap,
                "shares_outstanding": shares_outstanding,
                "float_market_cap": float_market_cap,
                "float_shares": float_shares,
                "resolution": (
                    "explicit_market_cap"
                    if market_cap is not None
                    else "price_times_explicit_shares_outstanding"
                ),
                "diagnostics": valuation_input.get("diagnostics") or {},
            }
            return {
                "market_cap": resolved_market_cap,
                "float_market_cap": resolved_float_market_cap,
                "shares_outstanding": shares_outstanding,
                "source": source,
            }
        return {
            "market_cap": None,
            "float_market_cap": None,
            "shares_outstanding": None,
            "source": {
                "missing_reason": "valuation_input_not_available",
            },
        }

    def _build_metric_details(
        self,
        *,
        market_cap: float,
        eligible_facts: List[Dict[str, Any]],
    ) -> Dict[str, Dict[str, Any]]:
        by_period = {fact["period_key"]: fact for fact in eligible_facts}
        latest_fact = eligible_facts[0]
        metrics = {
            "pe_static": self._build_static_metric(
                metric_name="pe_static",
                market_cap=market_cap,
                eligible_facts=eligible_facts,
                fact_field="net_income",
                allow_negative_denominator=True,
            ),
            "pe_ttm": self._build_ttm_metric(
                metric_name="pe_ttm",
                market_cap=market_cap,
                latest_fact=latest_fact,
                facts_by_period=by_period,
                fact_field="net_income",
                allow_negative_denominator=True,
            ),
            "pb_mrq": self._build_latest_metric(
                metric_name="pb_mrq",
                market_cap=market_cap,
                eligible_facts=eligible_facts,
                fact_field="equity",
            ),
            "ps_static": self._build_static_metric(
                metric_name="ps_static",
                market_cap=market_cap,
                eligible_facts=eligible_facts,
                fact_field="revenue",
            ),
            "ps_ttm": self._build_ttm_metric(
                metric_name="ps_ttm",
                market_cap=market_cap,
                latest_fact=latest_fact,
                facts_by_period=by_period,
                fact_field="revenue",
            ),
        }
        metrics["pe_forward"] = self._build_forward_metric("pe_forward")
        metrics["ps_forward"] = self._build_forward_metric("ps_forward")
        return metrics

    def _build_static_metric(
        self,
        *,
        metric_name: str,
        market_cap: float,
        eligible_facts: List[Dict[str, Any]],
        fact_field: str,
        allow_negative_denominator: bool = False,
    ) -> Dict[str, Any]:
        annual_fact = next(
            (
                fact
                for fact in eligible_facts
                if int(fact.get("fiscal_quarter") or 0) == 4
            ),
            None,
        )
        if annual_fact is None:
            return self._unavailable_metric(
                metric_name,
                "annual_report_period_not_available",
                numerator=market_cap,
            )
        return self._ratio_metric(
            metric_name=metric_name,
            numerator=market_cap,
            denominator=annual_fact.get(fact_field),
            denominator_fact=fact_field,
            report_periods=[annual_fact],
            calc_method="latest_annual",
            allow_negative_denominator=allow_negative_denominator,
        )

    def _build_ttm_metric(
        self,
        *,
        metric_name: str,
        market_cap: float,
        latest_fact: Dict[str, Any],
        facts_by_period: Dict[Tuple[int, int], Dict[str, Any]],
        fact_field: str,
        allow_negative_denominator: bool = False,
    ) -> Dict[str, Any]:
        year, quarter = latest_fact["period_key"]
        latest_value = latest_fact.get(fact_field)
        if latest_value is None:
            return self._unavailable_metric(
                metric_name,
                "latest_period_fact_missing",
                numerator=market_cap,
                report_periods=[latest_fact],
            )

        if quarter == 4:
            return self._ratio_metric(
                metric_name=metric_name,
                numerator=market_cap,
                denominator=latest_value,
                denominator_fact=fact_field,
                report_periods=[latest_fact],
                calc_method="annual_ttm",
                allow_negative_denominator=allow_negative_denominator,
            )

        prior_annual = facts_by_period.get((year - 1, 4))
        prior_same_quarter = facts_by_period.get((year - 1, quarter))
        if prior_annual is None or prior_same_quarter is None:
            return self._unavailable_metric(
                metric_name,
                "missing_ttm_comparison_period",
                numerator=market_cap,
                report_periods=[
                    item
                    for item in (latest_fact, prior_annual, prior_same_quarter)
                    if item is not None
                ],
            )

        prior_annual_value = prior_annual.get(fact_field)
        prior_same_value = prior_same_quarter.get(fact_field)
        if prior_annual_value is None or prior_same_value is None:
            return self._unavailable_metric(
                metric_name,
                "missing_ttm_denominator_fact",
                numerator=market_cap,
                report_periods=[latest_fact, prior_annual, prior_same_quarter],
            )

        denominator = latest_value + prior_annual_value - prior_same_value
        return self._ratio_metric(
            metric_name=metric_name,
            numerator=market_cap,
            denominator=denominator,
            denominator_fact=fact_field,
            report_periods=[latest_fact, prior_annual, prior_same_quarter],
            calc_method="cumulative_ytd_ttm",
            allow_negative_denominator=allow_negative_denominator,
        )

    def _build_latest_metric(
        self,
        *,
        metric_name: str,
        market_cap: float,
        eligible_facts: List[Dict[str, Any]],
        fact_field: str,
    ) -> Dict[str, Any]:
        latest_fact = next(
            (fact for fact in eligible_facts if fact.get(fact_field) is not None),
            None,
        )
        if latest_fact is None:
            return self._unavailable_metric(
                metric_name,
                "latest_period_fact_missing",
                numerator=market_cap,
            )
        return self._ratio_metric(
            metric_name=metric_name,
            numerator=market_cap,
            denominator=latest_fact.get(fact_field),
            denominator_fact=fact_field,
            report_periods=[latest_fact],
            calc_method="latest_mrq",
        )

    def _build_forward_metric(self, metric_name: str) -> Dict[str, Any]:
        history_config = self.parameters.get("history", {})
        forward_enabled = bool(
            history_config.get("forward_metrics_enabled", False)
            or self.parameters.get("forward", {}).get("enabled", False)
        )
        reason = (
            "analyst_forecast_missing"
            if forward_enabled
            else "analyst_forecast_disabled"
        )
        return self._unavailable_metric(metric_name, reason)

    def _ratio_metric(
        self,
        *,
        metric_name: str,
        numerator: float,
        denominator: Optional[float],
        denominator_fact: str,
        report_periods: List[Dict[str, Any]],
        calc_method: str,
        allow_negative_denominator: bool = False,
    ) -> Dict[str, Any]:
        if denominator is None:
            return self._unavailable_metric(
                metric_name,
                "denominator_fact_missing",
                numerator=numerator,
                denominator_fact=denominator_fact,
                report_periods=report_periods,
                calc_method=calc_method,
            )
        if denominator == 0 or (denominator < 0 and not allow_negative_denominator):
            return self._unavailable_metric(
                metric_name,
                "invalid_denominator",
                numerator=numerator,
                denominator=denominator,
                denominator_fact=denominator_fact,
                report_periods=report_periods,
                calc_method=calc_method,
            )
        return {
            "metric": metric_name,
            "status": "available",
            "value": numerator / denominator,
            "numerator": numerator,
            "denominator": denominator,
            "denominator_fact": denominator_fact,
            "report_periods": [
                str(item.get("report_period"))
                for item in report_periods
                if item.get("report_period")
            ],
            "availability_dates": [
                item.get("data_available_date")
                for item in report_periods
                if item.get("data_available_date")
            ],
            "calc_method": calc_method,
        }

    def _unavailable_metric(
        self,
        metric_name: str,
        missing_reason: str,
        *,
        numerator: Optional[float] = None,
        denominator: Optional[float] = None,
        denominator_fact: Optional[str] = None,
        report_periods: Optional[List[Dict[str, Any]]] = None,
        calc_method: Optional[str] = None,
    ) -> Dict[str, Any]:
        return {
            "metric": metric_name,
            "status": "unavailable",
            "value": None,
            "numerator": numerator,
            "denominator": denominator,
            "denominator_fact": denominator_fact,
            "report_periods": [
                str(item.get("report_period"))
                for item in report_periods or []
                if item.get("report_period")
            ],
            "availability_dates": [
                item.get("data_available_date")
                for item in report_periods or []
                if item.get("data_available_date")
            ],
            "calc_method": calc_method,
            "missing_reason": missing_reason,
        }

    @staticmethod
    def _metric_value(
        metrics: Dict[str, Dict[str, Any]],
        metric_name: str,
    ) -> Optional[float]:
        metric = metrics.get(metric_name) or {}
        value = metric.get("value")
        try:
            return None if value is None else float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _latest_positive_fact_value(
        eligible_facts: List[Dict[str, Any]],
        fact_field: str,
    ) -> Optional[float]:
        for fact in eligible_facts:
            value = ResearchValuationService._safe_positive_float(fact.get(fact_field))
            if value is not None:
                return value
        return None

    @staticmethod
    def _report_period_key(
        report_period: str,
        fiscal_year: Any = None,
        fiscal_quarter: Any = None,
    ) -> Optional[Tuple[int, int]]:
        try:
            if fiscal_year is not None and fiscal_quarter is not None:
                return int(fiscal_year), int(fiscal_quarter)
        except (TypeError, ValueError):
            pass

        normalized = str(report_period or "").strip()
        if len(normalized) == 6 and normalized[4].upper() == "Q":
            try:
                return int(normalized[:4]), int(normalized[5])
            except ValueError:
                return None

        timestamp = pd.to_datetime(normalized, errors="coerce")
        if pd.isna(timestamp):
            return None
        return int(timestamp.year), int((timestamp.month - 1) // 3 + 1)

    @staticmethod
    def _normalize_date(value: Any) -> Optional[str]:
        if value in (None, ""):
            return None
        timestamp = pd.to_datetime(value, errors="coerce")
        if pd.isna(timestamp):
            return None
        return timestamp.date().isoformat()

    def build_history_response(
        self,
        rows: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not rows:
            return None

        items = sorted(rows, key=lambda item: item["as_of_date"])
        latest = items[-1]
        return {
            "instrument_id": latest.get("instrument_id"),
            "symbol": latest.get("symbol"),
            "exchange": latest.get("exchange"),
            "calc_method": latest.get("calc_method"),
            "calc_version": latest.get("calc_version"),
            "parameter_hash": latest.get("parameter_hash"),
            "data_points": len(items),
            "window_start": items[0].get("as_of_date"),
            "window_end": latest.get("as_of_date"),
            "items": items,
        }

    def build_history_percentile_response(
        self,
        rows: List[Dict[str, Any]],
        *,
        instrument: Optional[Dict[str, Any]] = None,
        as_of_date: Optional[str] = None,
        quarters: int = 12,
        metrics: Optional[List[str]] = None,
        min_points: int = 60,
        negative_policy: str = "flag",
        include_series: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Build one instrument's longitudinal valuation percentile response."""
        if not rows:
            return None
        if quarters <= 0:
            raise ValueError("quarters must be positive")
        if min_points <= 0:
            raise ValueError("min_points must be positive")
        if negative_policy not in VALUATION_PERCENTILE_NEGATIVE_POLICIES:
            raise ValueError(
                "negative_policy must be one of: "
                + ", ".join(VALUATION_PERCENTILE_NEGATIVE_POLICIES)
            )

        metric_fields = self._history_percentile_fields(metrics)
        ordered = sorted(rows, key=lambda item: str(item.get("as_of_date") or ""))
        requested_as_of = as_of_date
        effective_row = self._resolve_history_percentile_as_of_row(
            ordered,
            requested_as_of,
        )
        if effective_row is None:
            return None

        effective_as_of = str(effective_row.get("as_of_date"))
        window_start = (
            pd.Timestamp(effective_as_of) - pd.DateOffset(months=quarters * 3)
        ).date().isoformat()
        window_rows = [
            row
            for row in ordered
            if window_start <= str(row.get("as_of_date") or "") <= effective_as_of
        ]
        identity = self.history_identity()
        warnings: List[str] = []
        metric_results: Dict[str, Dict[str, Any]] = {}
        for field_name in metric_fields:
            result = self._build_history_percentile_metric(
                field_name=field_name,
                current_row=effective_row,
                window_rows=window_rows,
                window_start=window_start,
                window_end=effective_as_of,
                min_points=min_points,
                negative_policy=negative_policy,
                include_series=include_series,
            )
            metric_results[field_name] = result
            warnings.extend(result.get("warnings") or [])

        source = instrument or effective_row
        successful_metrics = [
            item for item in metric_results.values() if item.get("status") == "success"
        ]
        status = "success" if successful_metrics else "insufficient_data"
        if any(
            item.get("status") in {"missing_current_value", "current_value_excluded"}
            for item in metric_results.values()
        ):
            status = "partial" if successful_metrics else "unavailable"
        parameter_hash = self._build_parameter_hash(
            {
                "calc_version": "valuation_history_percentile.v1",
                "quarters": quarters,
                "metrics": metric_fields,
                "min_points": min_points,
                "negative_policy": negative_policy,
                "underlying_history": identity,
            }
        )
        return {
            "instrument_id": source.get("instrument_id"),
            "symbol": source.get("symbol"),
            "exchange": source.get("exchange"),
            "status": status,
            "calc_method": "valuation_history_percentile",
            "calc_version": "valuation_history_percentile.v1",
            "parameter_hash": parameter_hash,
            "valuation_calc_method": identity["calc_method"],
            "valuation_calc_version": identity["calc_version"],
            "valuation_parameter_hash": identity["parameter_hash"],
            "as_of_date": effective_as_of,
            "requested_as_of_date": requested_as_of,
            "quarters": quarters,
            "window_start": window_start,
            "window_end": effective_as_of,
            "min_points": min_points,
            "negative_policy": negative_policy,
            "metric_variants": metric_fields,
            "metrics": metric_results,
            "warnings": sorted(set(warnings)),
        }

    def build_relative_valuation(
        self,
        *,
        instrument: Dict[str, Any],
        subject_row: Optional[Dict[str, Any]],
        industry_membership: Optional[Dict[str, Any]],
        peer_rows: List[Dict[str, Any]],
        extended_multiples: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        relative_config = self.parameters["relative"]
        require_authoritative = bool(relative_config.get("require_authoritative", True))
        min_peer_count = int(relative_config.get("min_peer_count", 3))
        max_peer_rows = int(relative_config.get("max_peer_rows", 20))
        metric_fields = self._relative_metric_fields(relative_config)

        if subject_row is None:
            return self._relative_unavailable(
                instrument,
                missing_reason="valuation_history_not_available",
            )

        if industry_membership is None:
            return self._relative_unavailable(
                instrument,
                missing_reason="industry_membership_not_available",
                subject_valuation=self._compact_valuation_row(subject_row),
            )

        benchmark_context = self.resolve_relative_benchmark_context(industry_membership)
        if not benchmark_context["supported"]:
            return self._relative_unavailable(
                instrument,
                missing_reason=benchmark_context["missing_reason"],
                subject_valuation=self._compact_valuation_row(subject_row),
                industry_membership=industry_membership,
            )

        if (
            require_authoritative
            and industry_membership.get("mapping_status") != "authoritative"
        ):
            return self._relative_unavailable(
                instrument,
                missing_reason="authoritative_sw_l2_membership_required",
                subject_valuation=self._compact_valuation_row(subject_row),
                industry_membership=industry_membership,
            )

        benchmark_code = benchmark_context["benchmark_code"]
        if not benchmark_code:
            return self._relative_unavailable(
                instrument,
                missing_reason=benchmark_context["missing_reason"],
                subject_valuation=self._compact_valuation_row(subject_row),
                industry_membership=industry_membership,
            )

        peer_rows = peer_rows[:max_peer_rows]
        peer_count = len(peer_rows)
        status = "success" if peer_count >= min_peer_count else "insufficient_peers"
        missing_reason = None if status == "success" else "minimum_peer_count_not_met"

        metrics = {}
        metric_exclusions: Dict[str, Any] = {}
        for field_name in metric_fields:
            benchmark, exclusions = self._build_metric_benchmark(
                subject_row=subject_row,
                peer_rows=peer_rows,
                field_name=field_name,
            )
            metrics[field_name] = benchmark
            metric_exclusions[field_name] = exclusions

        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "status": status,
            "missing_reason": missing_reason,
            "calc_method": "relative_valuation_builtin",
            "calc_version": "relative_valuation.v2",
            "parameter_hash": self._build_parameter_hash(relative_config),
            "benchmark_taxonomy_system": industry_membership.get("taxonomy_system"),
            "benchmark_taxonomy_version": industry_membership.get("taxonomy_version"),
            "benchmark_level": benchmark_context["benchmark_level"],
            "benchmark_field": benchmark_context["benchmark_field"],
            "benchmark_code": benchmark_code,
            "benchmark_name": benchmark_context["benchmark_name"],
            "benchmark_sw_l2_code": (
                benchmark_code
                if benchmark_context["benchmark_field"] == "sw_l2_code"
                else None
            ),
            "benchmark_sw_l2_name": (
                benchmark_context["benchmark_name"]
                if benchmark_context["benchmark_field"] == "sw_l2_code"
                else None
            ),
            "peer_count": peer_count,
            "subject_valuation": self._compact_valuation_row(subject_row),
            "benchmark_summary": metrics,
            "extended_multiples": extended_multiples or {},
            "metric_variants": metric_fields,
            "diagnostics": {
                "metric_exclusions": metric_exclusions,
            },
            "peers": [self._compact_valuation_row(item) for item in peer_rows],
            "data_as_of": subject_row.get("data_as_of"),
        }

    def prepare_pit_relative_facts(
        self,
        financial_history: List[Dict[str, Any]],
        *,
        as_of_date: Optional[str],
        exchange: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        """PIT-filter financial history and bridge TTM flows, Capex, and balance-sheet debt/cash."""
        from research.dcf_input_governance import (
            derive_capital_expenditure,
            derive_cash_and_debt,
            derive_ttm_financial_flows,
            resolve_financial_availability,
            select_financial_bundle_as_of,
        )

        if not financial_history:
            return {}, []
        cutoff = str(as_of_date or "")[:10] or None
        if cutoff:
            pit_hist = [
                item for item in financial_history
                if isinstance(item, dict)
                and (
                    (avail := resolve_financial_availability(item, exchange=exchange).get("data_available_date"))
                    and avail <= cutoff
                )
            ]
        else:
            pit_hist = [item for item in financial_history if isinstance(item, dict)]
        if not pit_hist:
            return {}, []
        selected = (
            select_financial_bundle_as_of(pit_hist, valuation_date=cutoff, exchange=exchange)
            if cutoff
            else deepcopy(pit_hist[0])
        )
        if selected is None:
            selected = deepcopy(pit_hist[0])
        merged = dict(selected)
        if isinstance(selected.get("latest_facts"), dict):
            merged.update(selected["latest_facts"])
        rp = str(selected.get("report_period") or merged.get("report_period") or "")[:10]
        if rp:
            ttm = derive_ttm_financial_flows(pit_hist, selected_report_period=rp)
            for k, v in (ttm.get("values") or {}).items():
                if v is not None:
                    merged[k] = v
            capex = derive_capital_expenditure(pit_hist, selected_report_period=rp)
            if capex.get("value") is not None:
                merged["capital_expenditure"] = capex["value"]
            da = (ttm.get("fields") or {}).get("depreciation_and_amortization")
            if isinstance(da, dict) and da.get("value") is not None:
                merged["depreciation_and_amortization"] = da["value"]
        bs = derive_cash_and_debt(selected)
        for k in ("cash_and_equivalents", "total_debt", "lease_liabilities", "minority_interest", "investment_property"):
            if bs.get(k) is not None:
                merged[k] = bs[k]
        return merged, pit_hist

    def compute_extended_relative_multiples(
        self,
        *,
        market_cap: Optional[float],
        latest_facts: Optional[Dict[str, Any]],
        pe_ttm: Optional[float] = None,
        financial_history: Optional[List[Dict[str, Any]]] = None,
        corporate_action_rows: Optional[List[Dict[str, Any]]] = None,
        as_of_date: Optional[str] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Compute PIT institutional multiples: EV/EBITDA, EV/EBIT, PCF, P/FCF, Div Yield, PEG."""
        facts = latest_facts if isinstance(latest_facts, dict) else {}
        mcap = self._safe_positive_float(market_cap)

        def _val(key: str) -> Optional[float]:
            v = self._safe_float(facts.get(key))
            return v if (v is not None and math.isfinite(v)) else None

        def _ratio(num: Optional[float], den: Optional[float], basis: str, neg_reason: str) -> Dict[str, Any]:
            if num is None:
                return {"value": None, "status": "unavailable", "basis": basis, "numerator": None, "denominator": den, "missing_reason": "numerator_missing"}
            if den is None:
                return {"value": None, "status": "unavailable", "basis": basis, "numerator": num, "denominator": None, "missing_reason": "denominator_missing"}
            if den <= 0:
                return {"value": None, "status": "unavailable", "basis": basis, "numerator": num, "denominator": den, "missing_reason": neg_reason}
            return {"value": num / den, "status": "available", "basis": basis, "numerator": num, "denominator": den, "missing_reason": None}

        total_debt = _val("total_debt") or 0.0
        lease = _val("lease_liabilities") or 0.0
        minority = _val("minority_interest") or 0.0
        preferred = _val("preferred_equity") or 0.0
        cash = _val("cash_and_equivalents") or 0.0
        ev = (mcap + total_debt + lease + minority + preferred - cash) if mcap is not None else None

        ebit = _val("operating_profit") if _val("operating_profit") is not None else _val("ebit")
        da = _val("depreciation_and_amortization")
        ebitda = (ebit + abs(da)) if (ebit is not None and da is not None) else None
        ocf = _val("operating_cf")
        capex = _val("capital_expenditure")
        fcf = (ocf - abs(capex)) if (ocf is not None and capex is not None) else None

        # Trailing 12-month cash dividends (PIT filtered when as_of_date given)
        total_div: Optional[float] = None
        if corporate_action_rows and as_of_date:
            from datetime import date as _d, timedelta as _td
            try:
                cutoff_dt = _d.fromisoformat(str(as_of_date)[:10])
                win_start = (cutoff_dt - _td(days=365)).isoformat()
                cutoff = cutoff_dt.isoformat()
                shares = self._safe_positive_float(facts.get("shares_outstanding"))
                dps_sum = 0.0
                for row in corporate_action_rows:
                    if not isinstance(row, dict):
                        continue
                    act = str(row.get("action_type") or "").lower()
                    if act not in {"dividend", "mixed_distribution"}:
                        continue
                    dps = self._safe_positive_float(row.get("cash_dividend_per_share"))
                    pit = str(row.get("announcement_date") or row.get("effective_date") or "")[:10]
                    if dps is not None and pit and win_start <= pit <= cutoff:
                        dps_sum += dps
                if dps_sum > 0 and shares is not None:
                    total_div = dps_sum * shares
            except ValueError:
                total_div = None
        elif _val("cash_dividends") is not None:
            total_div = _val("cash_dividends")

        div_yield = _ratio(total_div, mcap, "pit_ttm_cash_dividend_over_market_cap", "non_positive_market_cap")

        # Historical 3-year net income CAGR for PEG
        ni_cagr_3y: Optional[float] = None
        peg_reason: Optional[str] = "insufficient_3y_net_income_history"
        if financial_history:
            cutoff_str = str(as_of_date)[:10] if as_of_date else None
            annual_ni: Dict[int, float] = {}
            for item in financial_history:
                if not isinstance(item, dict):
                    continue
                rp = str(item.get("report_period") or "")[:10]
                if not rp.endswith("-12-31"):
                    continue
                avail = str(item.get("data_available_date") or item.get("publish_date") or "")[:10]
                if cutoff_str and avail and avail > cutoff_str:
                    continue
                ni_val = self._safe_float(item.get("net_income") or (item.get("latest_facts") or {}).get("net_income"))
                if ni_val is not None:
                    try:
                        yr = int(rp[:4])
                        annual_ni.setdefault(yr, ni_val)
                    except ValueError:
                        pass
            if len(annual_ni) >= 2:
                latest_yr = max(annual_ni.keys())
                base_yr = latest_yr - 3
                if base_yr in annual_ni:
                    ni_end = annual_ni[latest_yr]
                    ni_start = annual_ni[base_yr]
                    if ni_start > 0 and ni_end > 0:
                        ni_cagr_3y = (ni_end / ni_start) ** (1.0 / 3.0) - 1.0
                        peg_reason = None
                    else:
                        peg_reason = "non_positive_net_income_for_cagr"

        pe_val = self._safe_positive_float(pe_ttm)
        if pe_val is not None and ni_cagr_3y is not None and ni_cagr_3y > 0:
            peg_entry = {
                "value": pe_val / (ni_cagr_3y * 100.0),
                "status": "available",
                "basis": "pe_ttm_over_3y_ni_cagr_pct",
                "numerator": pe_val,
                "denominator": ni_cagr_3y * 100.0,
                "missing_reason": None,
            }
        else:
            reason = "non_positive_pe_ttm" if pe_val is None else (peg_reason or "non_positive_3y_growth")
            peg_entry = {
                "value": None,
                "status": "unavailable",
                "basis": "pe_ttm_over_3y_ni_cagr_pct",
                "numerator": pe_val,
                "denominator": (ni_cagr_3y * 100.0) if ni_cagr_3y is not None else None,
                "missing_reason": reason,
            }

        return {
            "ev_to_ebitda": _ratio(ev, ebitda, "ev_over_ebitda_ttm", "non_positive_ebitda"),
            "ev_to_ebit": _ratio(ev, ebit, "ev_over_ebit_ttm", "non_positive_ebit"),
            "pcf_ttm": _ratio(mcap, ocf, "market_cap_over_ocf_ttm", "non_positive_ocf"),
            "p_fcf_ttm": _ratio(mcap, fcf, "market_cap_over_fcf_ttm", "non_positive_fcf"),
            "dividend_yield": div_yield,
            "peg_historical_3y": peg_entry,
        }

    def run_dcf(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Run DCF exclusively through the authoritative ProfessionalDcfEngine."""
        return self.professional_dcf_engine.run(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            overrides=overrides,
        )

    def _relative_unavailable(
        self,
        instrument: Dict[str, Any],
        *,
        missing_reason: str,
        subject_valuation: Optional[Dict[str, Any]] = None,
        industry_membership: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        benchmark_context = (
            self.resolve_relative_benchmark_context(industry_membership)
            if industry_membership is not None
            else {}
        )
        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "status": "benchmark_unavailable",
            "missing_reason": missing_reason,
            "calc_method": "relative_valuation_builtin",
            "calc_version": "relative_valuation.v2",
            "parameter_hash": self._build_parameter_hash(self.parameters["relative"]),
            "benchmark_taxonomy_system": (
                None
                if industry_membership is None
                else industry_membership.get("taxonomy_system")
            ),
            "benchmark_taxonomy_version": (
                None
                if industry_membership is None
                else industry_membership.get("taxonomy_version")
            ),
            "benchmark_level": benchmark_context.get("benchmark_level"),
            "benchmark_field": benchmark_context.get("benchmark_field"),
            "benchmark_code": benchmark_context.get("benchmark_code"),
            "benchmark_name": benchmark_context.get("benchmark_name"),
            "benchmark_sw_l2_code": (
                benchmark_context.get("benchmark_code")
                if benchmark_context.get("benchmark_field") == "sw_l2_code"
                else None
            ),
            "benchmark_sw_l2_name": (
                benchmark_context.get("benchmark_name")
                if benchmark_context.get("benchmark_field") == "sw_l2_code"
                else None
            ),
            "peer_count": 0,
            "subject_valuation": subject_valuation,
            "benchmark_summary": {},
            "metric_variants": self._relative_metric_fields(self.parameters["relative"]),
            "diagnostics": {"metric_exclusions": {}},
            "peers": [],
            "data_as_of": (
                None
                if subject_valuation is None
                else subject_valuation.get("data_as_of")
            ),
        }

    def resolve_relative_benchmark_context(
        self,
        industry_membership: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Resolve the configured industry benchmark field for relative valuation."""
        relative_config = self.parameters["relative"]
        benchmark_field = self._configured_benchmark_field(relative_config)
        definition = BENCHMARK_FIELD_DEFINITIONS.get(benchmark_field)
        if definition is None:
            return {
                "supported": False,
                "missing_reason": "unsupported_benchmark_field",
                "benchmark_level": self._configured_benchmark_level(relative_config),
                "benchmark_field": benchmark_field,
                "benchmark_code": None,
                "benchmark_name": None,
            }

        benchmark_code = industry_membership.get(benchmark_field)
        benchmark_name = industry_membership.get(definition["name_field"])
        return {
            "supported": True,
            "missing_reason": None if benchmark_code else definition["missing_reason"],
            "benchmark_level": definition["level"],
            "benchmark_field": benchmark_field,
            "benchmark_code": benchmark_code,
            "benchmark_name": benchmark_name,
        }

    @staticmethod
    def _configured_benchmark_field(relative_config: Dict[str, Any]) -> str:
        benchmark_field = relative_config.get("benchmark_field")
        if benchmark_field:
            return str(benchmark_field)

        benchmark_level = ResearchValuationService._configured_benchmark_level(
            relative_config
        )
        for field_name, definition in BENCHMARK_FIELD_DEFINITIONS.items():
            if definition["level"] == benchmark_level:
                return field_name
        return "sw_l2_code"

    @staticmethod
    def _configured_benchmark_level(relative_config: Dict[str, Any]) -> int:
        try:
            return int(relative_config.get("benchmark_level", 2))
        except (TypeError, ValueError):
            return 2

    def _build_metric_benchmark(
        self,
        *,
        subject_row: Dict[str, Any],
        peer_rows: List[Dict[str, Any]],
        field_name: str,
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        """Use one valid positive population for every comparable-multiple statistic."""
        values: List[float] = []
        raw_values: List[float] = []
        exclusions: List[Dict[str, Any]] = []
        family = (
            "pe"
            if field_name.startswith("pe_")
            else "pb"
            if field_name.startswith("pb_")
            else "ps"
        )
        maximum = self.parameters["relative"].get(f"max_{family}")

        def comparable_value(row: Dict[str, Any]) -> Tuple[Optional[float], str]:
            if field_name not in VALUATION_PERCENTILE_FIELDS:
                return None, "unsupported_metric"
            value, reason = self._metric_value_from_row(row, field_name)
            # Legacy compact rows have no denominator evidence. Only inspect
            # the existing details when they are actually supplied by storage.
            details = (row.get("details") or {}).get("metrics") or {}
            metric_name = {
                "pe_ratio": "pe_ttm",
                "pb_ratio": "pb_mrq",
                "ps_ratio": "ps_ttm",
            }.get(field_name, field_name)
            evidence = details.get(metric_name) or {}
            if field_name in {"pe_ratio", "ps_ratio"} and row.get(metric_name) is None:
                evidence = (
                    details.get(metric_name.replace("_ttm", "_static")) or evidence
                )
            denominator = evidence.get("denominator")
            if denominator is not None:
                try:
                    denominator = float(denominator)
                except (TypeError, ValueError):
                    return None, "invalid_denominator"
                if not math.isfinite(denominator) or denominator <= 0:
                    return None, "invalid_denominator"
            if evidence.get("status") == "unavailable":
                return None, evidence.get("missing_reason") or "unsupported_metric"
            if value is not None and (not math.isfinite(value) or value <= 0):
                return None, "non_positive_or_non_finite"
            return value, reason

        for row in peer_rows:
            value, reason = comparable_value(row)
            raw = row.get(field_name)
            if raw is None:
                raw = row.get(
                    {
                        "pe_ttm": "pe_ratio",
                        "pb_mrq": "pb_ratio",
                        "ps_ttm": "ps_ratio",
                    }.get(field_name, field_name)
                )
            try:
                numeric = float(raw)
                if math.isfinite(numeric):
                    raw_values.append(numeric)
            except (TypeError, ValueError):
                pass
            if value is not None and maximum is not None and value > maximum:
                value, reason = None, "above_maximum"
            if value is None:
                exclusions.append(
                    {
                        "instrument_id": row.get("instrument_id"),
                        "symbol": row.get("symbol"),
                        "reason": reason,
                    }
                )
            else:
                values.append(value)
        subject, reason = comparable_value(subject_row)
        if subject is not None and maximum is not None and subject > maximum:
            subject, reason = None, "above_maximum"
        center = median(values) if values else None
        result = {
            "subject_value": subject,
            "peer_mean": fmean(values) if values else None,
            "peer_median": center,
            "peer_min": min(values) if values else None,
            "peer_max": max(values) if values else None,
            "peer_p25": self._quantile(values, 0.25),
            "peer_p75": self._quantile(values, 0.75),
            "valid_peer_count": len(values),
            "excluded_peer_count": len(exclusions),
            "peer_raw_mean": fmean(raw_values) if raw_values else None,
            "raw_peer_count": len(raw_values),
            "percentile_rank": self._percentile_rank(subject, values),
            "premium_to_median": subject / center - 1
            if subject is not None and center
            else None,
            "subject_missing_reason": reason if subject is None else None,
            "policy": {
                "positive_finite_only": True,
                "maximum": maximum,
                "primary_statistic": "peer_median",
                "denominator_check": "when_metadata_available",
            },
        }
        return result, exclusions

    @staticmethod
    def _relative_metric_fields(relative_config: Dict[str, Any]) -> List[str]:
        configured = relative_config.get("metric_variants") or [
            "pe_ttm",
            "pb_mrq",
            "ps_ttm",
        ]
        fields = [str(item) for item in configured if str(item).strip()]
        if bool(relative_config.get("include_compatibility_metrics", True)):
            fields.extend(["pe_ratio", "pb_ratio", "ps_ratio"])
        unique_fields: List[str] = []
        for field_name in fields:
            if field_name not in unique_fields:
                unique_fields.append(field_name)
        return unique_fields

    def _history_percentile_fields(
        self,
        metrics: Optional[List[str]],
    ) -> List[str]:
        raw_fields = metrics or list(VALUATION_PERCENTILE_DEFAULT_FIELDS)
        fields: List[str] = []
        unsupported: List[str] = []
        for raw_field in raw_fields:
            field_name = str(raw_field or "").strip()
            if not field_name:
                continue
            if field_name not in VALUATION_PERCENTILE_FIELDS:
                unsupported.append(field_name)
                continue
            if field_name not in fields:
                fields.append(field_name)
        if unsupported:
            raise ValueError(
                "unsupported valuation percentile metrics: " + ", ".join(unsupported)
            )
        if not fields:
            raise ValueError("at least one valuation percentile metric is required")
        return fields

    @staticmethod
    def _resolve_history_percentile_as_of_row(
        rows: List[Dict[str, Any]],
        requested_as_of: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        candidates = [
            row
            for row in rows
            if row.get("as_of_date")
            and (requested_as_of is None or str(row.get("as_of_date")) <= requested_as_of)
        ]
        if not candidates:
            return None
        return candidates[-1]

    def _build_history_percentile_metric(
        self,
        *,
        field_name: str,
        current_row: Dict[str, Any],
        window_rows: List[Dict[str, Any]],
        window_start: str,
        window_end: str,
        min_points: int,
        negative_policy: str,
        include_series: bool,
    ) -> Dict[str, Any]:
        current_value, current_reason = self._history_metric_numeric_value(
            current_row,
            field_name,
        )
        if current_value is None:
            return {
                "metric": field_name,
                "status": "missing_current_value",
                "current_value": None,
                "sample_count": 0,
                "required_min_points": min_points,
                "percentile_rank": None,
                "positive_only_percentile_rank": None,
                "metric_min": None,
                "metric_max": None,
                "metric_median": None,
                "metric_p25": None,
                "metric_p75": None,
                "window_start": window_start,
                "window_end": window_end,
                "negative_sample_count": 0,
                "zero_sample_count": 0,
                "excluded_count": 0,
                "warnings": [current_reason],
                "series": [] if include_series else None,
            }

        raw_series: List[Tuple[str, float]] = []
        invalid_count = 0
        for row in window_rows:
            value, _ = self._history_metric_numeric_value(row, field_name)
            if value is None:
                invalid_count += 1
                continue
            raw_series.append((str(row.get("as_of_date")), value))

        non_positive_count = sum(1 for _, value in raw_series if value <= 0)
        negative_count = sum(1 for _, value in raw_series if value < 0)
        zero_count = sum(1 for _, value in raw_series if value == 0)
        warnings: List[str] = []
        if negative_policy == "exclude":
            series = [(date_value, value) for date_value, value in raw_series if value > 0]
            excluded_count = invalid_count + non_positive_count
            if current_value <= 0:
                warnings.append("current_non_positive_excluded_from_percentile")
        else:
            series = raw_series
            excluded_count = invalid_count
            if negative_policy == "flag" and negative_count:
                warnings.append("negative_values_in_sample_limit_interpretation")
            if negative_policy == "flag" and current_value < 0:
                warnings.append("negative_current_value_limit_interpretation")
            if negative_policy == "flag" and zero_count:
                warnings.append("zero_values_in_sample_limit_interpretation")

        sample_values = [value for _, value in series]
        positive_values = [value for _, value in raw_series if value > 0]
        positive_only_percentile = (
            self._percentile_rank(current_value, positive_values)
            if current_value > 0
            and positive_values
            and len(positive_values) != len(sample_values)
            else None
        )
        if negative_policy == "exclude" and current_value <= 0:
            status = "current_value_excluded"
        else:
            status = "success" if len(sample_values) >= min_points else "insufficient_data"
        result_warnings = list(warnings)
        if status == "insufficient_data":
            result_warnings.append("insufficient_valid_observations")
        return {
            "metric": field_name,
            "status": status,
            "current_value": current_value,
            "sample_count": len(sample_values),
            "required_min_points": min_points,
            "percentile_rank": (
                self._percentile_rank(current_value, sample_values)
                if status == "success"
                else None
            ),
            "positive_only_percentile_rank": positive_only_percentile,
            "metric_min": min(sample_values) if sample_values else None,
            "metric_max": max(sample_values) if sample_values else None,
            "metric_median": median(sample_values) if sample_values else None,
            "metric_p25": self._quantile(sample_values, 0.25),
            "metric_p75": self._quantile(sample_values, 0.75),
            "window_start": window_start,
            "window_end": window_end,
            "negative_sample_count": negative_count,
            "zero_sample_count": zero_count,
            "excluded_count": excluded_count,
            "warnings": result_warnings,
            "series": (
                [{"as_of_date": date_value, "value": value} for date_value, value in series]
                if include_series
                else None
            ),
        }

    @staticmethod
    def _history_metric_numeric_value(
        row: Dict[str, Any],
        field_name: str,
    ) -> Tuple[Optional[float], str]:
        value = row.get(field_name)
        fallback_fields = {
            "pe_ttm": "pe_ratio",
            "pb_mrq": "pb_ratio",
            "ps_ttm": "ps_ratio",
        }
        if value is None and field_name in fallback_fields:
            value = row.get(fallback_fields[field_name])
        if value is None:
            return None, "missing_value"
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None, "non_numeric_value"
        if not math.isfinite(numeric):
            return None, "non_finite_value"
        return numeric, ""

    @staticmethod
    def _metric_value_from_row(
        row: Dict[str, Any],
        field_name: str,
    ) -> Tuple[Optional[float], str]:
        value = row.get(field_name)
        fallback_fields = {
            "pe_ttm": "pe_ratio",
            "pb_mrq": "pb_ratio",
            "ps_ttm": "ps_ratio",
        }
        if value is None and field_name in fallback_fields:
            value = row.get(fallback_fields[field_name])
        if value is None:
            return None, "missing_value"
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None, "non_numeric_value"
        if numeric <= 0:
            pe_fields = {"pe_ratio", "pe_static", "pe_ttm", "pe_forward"}
            if field_name in pe_fields and numeric != 0:
                return numeric, ""
            return None, "invalid_value"
        return numeric, ""

    @staticmethod
    def _quantile(values: List[float], q: float) -> Optional[float]:
        if not values:
            return None
        ordered = sorted(values)
        if len(ordered) == 1:
            return ordered[0]
        position = (len(ordered) - 1) * q
        lower_index = int(position)
        upper_index = min(lower_index + 1, len(ordered) - 1)
        fraction = position - lower_index
        return ordered[lower_index] * (1 - fraction) + ordered[upper_index] * fraction

    @staticmethod
    def _percentile_rank(
        subject_value: Optional[float],
        peer_values: List[float],
    ) -> Optional[float]:
        if subject_value is None or not peer_values:
            return None
        return sum(1 for value in peer_values if value <= subject_value) / len(peer_values)

    @staticmethod
    def _compact_valuation_row(row: Dict[str, Any]) -> Dict[str, Any]:
        result = {
            "instrument_id": row.get("instrument_id"),
            "symbol": row.get("symbol"),
            "exchange": row.get("exchange"),
            "as_of_date": row.get("as_of_date"),
            "close_price": row.get("close_price"),
            "market_cap": row.get("market_cap"),
            "pe_ratio": row.get("pe_ratio"),
            "pb_ratio": row.get("pb_ratio"),
            "ps_ratio": row.get("ps_ratio"),
            "pe_static": row.get("pe_static"),
            "pe_ttm": row.get("pe_ttm"),
            "pe_forward": row.get("pe_forward"),
            "pb_mrq": row.get("pb_mrq"),
            "ps_static": row.get("ps_static"),
            "ps_ttm": row.get("ps_ttm"),
            "ps_forward": row.get("ps_forward"),
            "data_as_of": row.get("data_as_of"),
        }
        # JSON cannot represent NaN/Infinity. Keep finite raw values (including
        # excluded negative multiples) inspectable, without mutating storage.
        for key in ("close_price", "market_cap", *VALUATION_PERCENTILE_FIELDS):
            value = result.get(key)
            if value is not None:
                try:
                    if not math.isfinite(float(value)):
                        result[key] = None
                except (TypeError, ValueError):
                    result[key] = None
        return result

    def _merge_parameters(self, overrides: Dict[str, Any]) -> Dict[str, Any]:
        merged = deepcopy(DEFAULT_VALUATION_PARAMETERS)
        self._deep_update(merged, overrides)
        return merged

    def _history_calculation_parameters(self) -> Dict[str, Any]:
        """Return only parameters that can affect one date's valuation result."""
        history = self.parameters.get("history", {})
        if not isinstance(history, dict):
            return {}
        return {
            key: deepcopy(value)
            for key, value in history.items()
            if key not in HISTORY_PARAMETER_HASH_EXCLUDED_KEYS
        }

    def _build_parameter_hash(self, payload: Dict[str, Any]) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]

    @staticmethod
    def _safe_ratio(
        numerator: Optional[float],
        denominator: Optional[float],
    ) -> Optional[float]:
        if numerator is None or denominator in (None, 0):
            return None
        if denominator <= 0:
            return None
        return numerator / denominator

    @staticmethod
    def _safe_positive_float(value: Any) -> Optional[float]:
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        if numeric <= 0:
            return None
        return numeric

    @staticmethod
    def _safe_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _deep_update(target: Dict[str, Any], overrides: Dict[str, Any]) -> None:
        for key, value in overrides.items():
            if (
                isinstance(value, dict)
                and isinstance(target.get(key), dict)
            ):
                ResearchValuationService._deep_update(target[key], value)
            else:
                target[key] = deepcopy(value)
