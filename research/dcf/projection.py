"""Professional DCF scenario projections and margin normalization."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple


class _DcfProjectionMixin:
    """Scenario projection and cyclical normalization helpers."""

    def _project_fcff_scenario(
        self,
        *,
        scenario: str,
        starting_revenue: float,
        growth_rate: float,
        operating_margin: float,
        tax_rate: float,
        depreciation_to_sales: float,
        capex_to_sales: float,
        working_capital_to_sales: float,
        discount_rate: float,
        terminal_growth: float,
        projection_years: int,
        latest_close: Optional[float],
        shares_outstanding: Optional[float],
        net_debt_bridge: Dict[str, Any],
    ) -> Dict[str, Any]:
        forecast_rows = []
        discounted_sum = 0.0
        revenue = starting_revenue
        fcff = 0.0
        for year in range(1, projection_years + 1):
            revenue *= 1 + growth_rate
            ebit = revenue * operating_margin
            nopat = ebit * (1 - tax_rate)
            depreciation = revenue * depreciation_to_sales
            capex = revenue * capex_to_sales
            nwc_change = revenue * working_capital_to_sales
            fcff = nopat + depreciation - capex - nwc_change
            discount_factor = 1 / ((1 + discount_rate) ** year)
            discounted_fcff = fcff * discount_factor
            discounted_sum += discounted_fcff
            forecast_rows.append(
                {
                    "year": year,
                    "revenue": revenue,
                    "revenue_growth": growth_rate,
                    "operating_margin": operating_margin,
                    "ebit": ebit,
                    "tax_rate": tax_rate,
                    "nopat": nopat,
                    "depreciation_and_amortization": depreciation,
                    "capital_expenditure": capex,
                    "change_in_working_capital": nwc_change,
                    "fcff": fcff,
                    "discount_factor": discount_factor,
                    "discounted_fcff": discounted_fcff,
                }
            )
        terminal_value = fcff * (1 + terminal_growth) / (discount_rate - terminal_growth)
        terminal_value_present = terminal_value / ((1 + discount_rate) ** projection_years)
        enterprise_value = discounted_sum + terminal_value_present
        equity_value = enterprise_value - float(net_debt_bridge.get("net_debt", 0.0))
        intrinsic_value_per_share = (
            equity_value / shares_outstanding
            if shares_outstanding and shares_outstanding > 0
            else None
        )
        upside_to_last_close = (
            intrinsic_value_per_share / latest_close - 1
            if intrinsic_value_per_share is not None and latest_close not in (None, 0)
            else None
        )
        denominator = enterprise_value if enterprise_value else None
        terminal_value_pct = (
            terminal_value_present / denominator
            if denominator
            else None
        )
        return {
            "scenario": scenario,
            "growth_rate": growth_rate,
            "discount_rate": discount_rate,
            "terminal_growth": terminal_growth,
            "enterprise_value": enterprise_value,
            "equity_value": equity_value,
            "terminal_value": terminal_value_present,
            "terminal_value_pct": terminal_value_pct,
            "fcff": fcff,
            "intrinsic_value_per_share": intrinsic_value_per_share,
            "upside_to_last_close": upside_to_last_close,
            "forecast_rows": forecast_rows,
            "projected_cash_flows": [
                {
                    "year": row["year"],
                    "cash_flow": row["fcff"],
                    "discounted_cash_flow": row["discounted_fcff"],
                }
                for row in forecast_rows
            ],
        }

    def _project_fcfe_scenario(
        self,
        *,
        scenario: str,
        starting_fcfe: float,
        growth_rate: float,
        discount_rate: float,
        terminal_growth: float,
        projection_years: int,
        latest_close: Optional[float],
        shares_outstanding: Optional[float],
    ) -> Dict[str, Any]:
        forecast_rows = []
        discounted_sum = 0.0
        fcfe = starting_fcfe
        for year in range(1, projection_years + 1):
            fcfe *= 1 + growth_rate
            discount_factor = 1 / ((1 + discount_rate) ** year)
            discounted_fcfe = fcfe * discount_factor
            discounted_sum += discounted_fcfe
            forecast_rows.append(
                {
                    "year": year,
                    "fcfe_growth": growth_rate,
                    "fcfe": fcfe,
                    "discount_factor": discount_factor,
                    "discounted_fcfe": discounted_fcfe,
                }
            )
        terminal_value = fcfe * (1 + terminal_growth) / (discount_rate - terminal_growth)
        terminal_value_present = terminal_value / ((1 + discount_rate) ** projection_years)
        equity_value = discounted_sum + terminal_value_present
        intrinsic_value_per_share = (
            equity_value / shares_outstanding
            if shares_outstanding and shares_outstanding > 0
            else None
        )
        upside_to_last_close = (
            intrinsic_value_per_share / latest_close - 1
            if intrinsic_value_per_share is not None and latest_close not in (None, 0)
            else None
        )
        return {
            "scenario": scenario,
            "growth_rate": growth_rate,
            "discount_rate": discount_rate,
            "terminal_growth": terminal_growth,
            "enterprise_value": None,
            "equity_value": equity_value,
            "terminal_value": terminal_value_present,
            "terminal_value_pct": terminal_value_present / equity_value if equity_value else None,
            "fcfe": fcfe,
            "intrinsic_value_per_share": intrinsic_value_per_share,
            "upside_to_last_close": upside_to_last_close,
            "forecast_rows": forecast_rows,
            "projected_cash_flows": [
                {
                    "year": row["year"],
                    "cash_flow": row["fcfe"],
                    "discounted_cash_flow": row["discounted_fcfe"],
                }
                for row in forecast_rows
            ],
        }

    def _project_distribution_scenario(
        self,
        *,
        scenario: str,
        starting_distribution: float,
        growth_rate: float,
        discount_rate: float,
        terminal_growth: float,
        projection_years: int,
        latest_close: Optional[float],
        shares_outstanding: Optional[float],
    ) -> Dict[str, Any]:
        forecast_rows = []
        discounted_sum = 0.0
        distribution = starting_distribution
        for year in range(1, projection_years + 1):
            distribution *= 1 + growth_rate
            discount_factor = 1 / ((1 + discount_rate) ** year)
            discounted_distribution = distribution * discount_factor
            discounted_sum += discounted_distribution
            forecast_rows.append(
                {
                    "year": year,
                    "distribution_growth": growth_rate,
                    "distribution": distribution,
                    "discount_factor": discount_factor,
                    "discounted_distribution": discounted_distribution,
                }
            )
        terminal_value = distribution * (1 + terminal_growth) / (discount_rate - terminal_growth)
        terminal_value_present = terminal_value / ((1 + discount_rate) ** projection_years)
        equity_value = discounted_sum + terminal_value_present
        intrinsic_value_per_share = (
            equity_value / shares_outstanding
            if shares_outstanding and shares_outstanding > 0
            else None
        )
        upside_to_last_close = (
            intrinsic_value_per_share / latest_close - 1
            if intrinsic_value_per_share is not None and latest_close not in (None, 0)
            else None
        )
        dividend_yield = (
            starting_distribution / (latest_close * shares_outstanding)
            if latest_close not in (None, 0) and shares_outstanding
            else None
        )
        return {
            "scenario": scenario,
            "growth_rate": growth_rate,
            "discount_rate": discount_rate,
            "terminal_growth": terminal_growth,
            "enterprise_value": None,
            "equity_value": equity_value,
            "terminal_value": terminal_value_present,
            "terminal_value_pct": terminal_value_present / equity_value if equity_value else None,
            "distribution": distribution,
            "dividend_yield": dividend_yield,
            "intrinsic_value_per_share": intrinsic_value_per_share,
            "upside_to_last_close": upside_to_last_close,
            "forecast_rows": forecast_rows,
            "projected_cash_flows": [
                {
                    "year": row["year"],
                    "cash_flow": row["distribution"],
                    "discounted_cash_flow": row["discounted_distribution"],
                }
                for row in forecast_rows
            ],
        }

    def _project_bank_residual_income_scenario(
        self,
        *,
        scenario: str,
        starting_equity: float,
        roe: float,
        payout_ratio: float,
        cost_of_equity: float,
        terminal_growth: float,
        projection_years: int,
        latest_close: Optional[float],
        shares_outstanding: Optional[float],
    ) -> Dict[str, Any]:
        forecast_rows = []
        discounted_sum = 0.0
        beginning_book = starting_equity
        residual_income = 0.0
        for year in range(1, projection_years + 1):
            net_income = beginning_book * roe
            dividend = net_income * payout_ratio
            equity_charge = beginning_book * cost_of_equity
            residual_income = net_income - equity_charge
            discount_factor = 1 / ((1 + cost_of_equity) ** year)
            discounted_residual_income = residual_income * discount_factor
            discounted_sum += discounted_residual_income
            ending_book = beginning_book + net_income - dividend
            forecast_rows.append(
                {
                    "year": year,
                    "beginning_book_equity": beginning_book,
                    "roe": roe,
                    "net_income": net_income,
                    "payout_ratio": payout_ratio,
                    "dividend": dividend,
                    "cost_of_equity": cost_of_equity,
                    "equity_charge": equity_charge,
                    "residual_income": residual_income,
                    "discount_factor": discount_factor,
                    "discounted_residual_income": discounted_residual_income,
                    "ending_book_equity": ending_book,
                }
            )
            beginning_book = ending_book
        terminal_residual_income = residual_income * (1 + terminal_growth)
        terminal_value = terminal_residual_income / (cost_of_equity - terminal_growth)
        terminal_value_present = terminal_value / ((1 + cost_of_equity) ** projection_years)
        equity_value = starting_equity + discounted_sum + terminal_value_present
        intrinsic_value_per_share = (
            equity_value / shares_outstanding
            if shares_outstanding and shares_outstanding > 0
            else None
        )
        upside_to_last_close = (
            intrinsic_value_per_share / latest_close - 1
            if intrinsic_value_per_share is not None and latest_close not in (None, 0)
            else None
        )
        return {
            "scenario": scenario,
            "roe": roe,
            "discount_rate": cost_of_equity,
            "cost_of_equity": cost_of_equity,
            "terminal_growth": terminal_growth,
            "enterprise_value": None,
            "equity_value": equity_value,
            "book_equity": starting_equity,
            "implied_pb": equity_value / starting_equity if starting_equity else None,
            "terminal_value": terminal_value_present,
            "terminal_value_pct": terminal_value_present / equity_value if equity_value else None,
            "residual_income": residual_income,
            "intrinsic_value_per_share": intrinsic_value_per_share,
            "upside_to_last_close": upside_to_last_close,
            "forecast_rows": forecast_rows,
            "projected_cash_flows": [
                {
                    "year": row["year"],
                    "cash_flow": row["residual_income"],
                    "discounted_cash_flow": row["discounted_residual_income"],
                }
                for row in forecast_rows
            ],
        }

    def _project_broker_excess_capital_scenario(
        self,
        *,
        scenario: str,
        starting_equity: float,
        normalized_roe: float,
        payout_ratio: float,
        cost_of_equity: float,
        terminal_growth: float,
        projection_years: int,
        latest_close: Optional[float],
        shares_outstanding: Optional[float],
        excess_capital: float,
    ) -> Dict[str, Any]:
        forecast_rows = []
        discounted_sum = 0.0
        beginning_book = starting_equity
        residual_income = 0.0
        for year in range(1, projection_years + 1):
            normalized_net_income = beginning_book * normalized_roe
            dividend = normalized_net_income * payout_ratio
            equity_charge = beginning_book * cost_of_equity
            residual_income = normalized_net_income - equity_charge
            discount_factor = 1 / ((1 + cost_of_equity) ** year)
            discounted_residual_income = residual_income * discount_factor
            discounted_sum += discounted_residual_income
            ending_book = beginning_book + normalized_net_income - dividend
            forecast_rows.append(
                {
                    "year": year,
                    "beginning_book_equity": beginning_book,
                    "normalized_roe": normalized_roe,
                    "normalized_net_income": normalized_net_income,
                    "payout_ratio": payout_ratio,
                    "dividend": dividend,
                    "cost_of_equity": cost_of_equity,
                    "equity_charge": equity_charge,
                    "residual_income": residual_income,
                    "discount_factor": discount_factor,
                    "discounted_residual_income": discounted_residual_income,
                    "ending_book_equity": ending_book,
                }
            )
            beginning_book = ending_book
        terminal_residual_income = residual_income * (1 + terminal_growth)
        terminal_value = terminal_residual_income / (cost_of_equity - terminal_growth)
        terminal_value_present = terminal_value / ((1 + cost_of_equity) ** projection_years)
        franchise_value = starting_equity + discounted_sum + terminal_value_present
        equity_value = franchise_value + excess_capital
        intrinsic_value_per_share = (
            equity_value / shares_outstanding
            if shares_outstanding and shares_outstanding > 0
            else None
        )
        upside_to_last_close = (
            intrinsic_value_per_share / latest_close - 1
            if intrinsic_value_per_share is not None and latest_close not in (None, 0)
            else None
        )
        return {
            "scenario": scenario,
            "normalized_roe": normalized_roe,
            "discount_rate": cost_of_equity,
            "cost_of_equity": cost_of_equity,
            "terminal_growth": terminal_growth,
            "enterprise_value": None,
            "equity_value": equity_value,
            "franchise_value": franchise_value,
            "book_equity": starting_equity,
            "excess_capital": excess_capital,
            "implied_pb": equity_value / starting_equity if starting_equity else None,
            "terminal_value": terminal_value_present,
            "terminal_value_pct": terminal_value_present / equity_value if equity_value else None,
            "residual_income": residual_income,
            "intrinsic_value_per_share": intrinsic_value_per_share,
            "upside_to_last_close": upside_to_last_close,
            "forecast_rows": forecast_rows,
            "projected_cash_flows": [
                {
                    "year": row["year"],
                    "cash_flow": row["residual_income"],
                    "discounted_cash_flow": row["discounted_residual_income"],
                }
                for row in forecast_rows
            ],
        }

    def _normalize_cyclical_operating_margin(
        self,
        *,
        reported_margin: Optional[float],
        facts: Dict[str, Any],
        overrides: Dict[str, Any],
    ) -> Dict[str, Any]:
        warnings: List[str] = []
        floor = float(
            overrides.get(
                "cyclical_midcycle_margin_floor",
                self.parameters.get("cyclical_midcycle_margin_floor", 0.04),
            )
        )
        cap = float(
            overrides.get(
                "cyclical_midcycle_margin_cap",
                self.parameters.get("cyclical_midcycle_margin_cap", 0.18),
            )
        )
        cycle_context = overrides.get("commodity_cycle_context")
        if not isinstance(cycle_context, dict):
            cycle_context = overrides.get("futures_cycle_context")
        if not isinstance(cycle_context, dict):
            cycle_context = {}
        diagnostic = cycle_context.get("diagnostic")
        if not isinstance(diagnostic, dict):
            diagnostic = {}
        explicit_cycle_level = overrides.get("cycle_index_level")
        fact_cycle_level = facts.get("cycle_index_level")
        cycle_level_input = explicit_cycle_level
        if cycle_level_input is None:
            cycle_level_input = fact_cycle_level
        if cycle_level_input is None:
            cycle_level_input = diagnostic.get("percentile")
        if cycle_level_input is None:
            cycle_level_input = cycle_context.get("price_percentile")
        cycle_percentile = self._normalize_cycle_percentile(cycle_level_input)
        cycle_state = str(
            diagnostic.get("cycle_state")
            or cycle_context.get("cycle_state")
            or ""
        ).strip()
        mean_deviation_pct = self._safe_float(
            diagnostic.get("mean_deviation_pct")
            or cycle_context.get("mean_deviation_pct")
        )
        explicit_margin = self._safe_float(
            overrides.get("midcycle_operating_margin") or facts.get("midcycle_operating_margin")
        )
        if explicit_margin is not None:
            normalized_margin = explicit_margin
            source = "explicit_midcycle_operating_margin"
        elif reported_margin is None:
            normalized_margin = float(
                overrides.get(
                    "cyclical_default_midcycle_margin",
                    self.parameters.get("cyclical_default_midcycle_margin", 0.10),
                )
            )
            source = "configured_default_midcycle_margin"
            warnings.append("cyclical_reported_margin_missing_default_used")
        else:
            normalized_margin = reported_margin
            source = "reported_margin_clamped_to_midcycle_band"
            economic_role = str(cycle_context.get("economic_role") or "").strip()
            if economic_role not in {"revenue", "feedstock_cost", "energy_cost"}:
                warnings.append("cyclical_commodity_role_missing_cycle_adjustment_skipped")
                cycle_adjusted = None
            else:
                cycle_adjusted = self._cycle_adjusted_margin(
                reported_margin=reported_margin,
                floor=floor,
                cap=cap,
                cycle_percentile=cycle_percentile,
                cycle_state=cycle_state,
                economic_role=economic_role,
                overrides=overrides,
                )
            if cycle_adjusted is not None and cycle_adjusted != normalized_margin:
                normalized_margin = cycle_adjusted
                source = "reported_margin_adjusted_by_futures_cycle_to_midcycle_band"
                if cycle_percentile is not None and cycle_percentile >= float(
                    overrides.get(
                        "cyclical_peak_percentile_threshold",
                        self.parameters.get("cyclical_peak_percentile_threshold", 0.75),
                    )
                ):
                    warnings.append("cyclical_high_cycle_margin_normalized_with_futures_data")
                elif cycle_percentile is not None and cycle_percentile <= float(
                    overrides.get(
                        "cyclical_trough_percentile_threshold",
                        self.parameters.get("cyclical_trough_percentile_threshold", 0.25),
                    )
                ):
                    warnings.append("cyclical_low_cycle_margin_normalized_with_futures_data")

        if normalized_margin > cap:
            normalized_margin = cap
            warnings.append("cyclical_peak_margin_capped_to_midcycle")
        if normalized_margin < floor:
            normalized_margin = floor
            warnings.append("cyclical_trough_margin_lifted_to_midcycle_floor")

        return {
            "reported_operating_margin": reported_margin,
            "normalized_operating_margin": normalized_margin,
            "normalization_source": source,
            "midcycle_margin_floor": floor,
            "midcycle_margin_cap": cap,
            "futures_cycle_percentile": cycle_percentile,
            "futures_cycle_state": cycle_state or None,
            "futures_cycle_mean_deviation_pct": mean_deviation_pct,
            "futures_cycle_selected_series_id": cycle_context.get("selected_series_id"),
            "futures_cycle_mapping_scope": cycle_context.get("mapping_scope"),
            "futures_cycle_mapping_scope_id": cycle_context.get("mapping_scope_id"),
            "commodity_cycle_percentile": cycle_percentile,
            "commodity_cycle_state": cycle_state or None,
            "commodity_cycle_mean_deviation_pct": mean_deviation_pct,
            "commodity_cycle_selected_series_id": cycle_context.get(
                "selected_series_id"
            ),
            "commodity_cycle_mapping_scope": cycle_context.get("mapping_scope"),
            "commodity_cycle_mapping_scope_id": cycle_context.get(
                "mapping_scope_id"
            ),
            "commodity_cycle_source_policy": cycle_context.get("source_policy"),
            "warnings": warnings,
        }

    def _cycle_adjusted_margin(
        self,
        *,
        reported_margin: float,
        floor: float,
        cap: float,
        cycle_percentile: Optional[float],
        cycle_state: str,
        economic_role: str,
        overrides: Dict[str, Any],
    ) -> Optional[float]:
        if cycle_percentile is None:
            return None
        high_threshold = float(
            overrides.get(
                "cyclical_peak_percentile_threshold",
                self.parameters.get("cyclical_peak_percentile_threshold", 0.75),
            )
        )
        low_threshold = float(
            overrides.get(
                "cyclical_trough_percentile_threshold",
                self.parameters.get("cyclical_trough_percentile_threshold", 0.25),
            )
        )
        strength = max(
            0.0,
            min(
                1.0,
                float(
                    overrides.get(
                        "cyclical_cycle_margin_adjustment_strength",
                        self.parameters.get("cyclical_cycle_margin_adjustment_strength", 0.35),
                    )
                ),
            ),
        )
        midpoint = (floor + cap) / 2.0
        state = cycle_state.lower()
        cost_leg = economic_role in {"feedstock_cost", "energy_cost"}
        effective_percentile = 1.0 - cycle_percentile if cost_leg else cycle_percentile
        high_cycle = effective_percentile >= high_threshold or (
            state in {"low", "extreme_low"} if cost_leg else state in {"high", "extreme_high"}
        )
        low_cycle = effective_percentile <= low_threshold or (
            state in {"high", "extreme_high"} if cost_leg else state in {"low", "extreme_low"}
        )
        if high_cycle and reported_margin > midpoint:
            distance = reported_margin - midpoint
            cycle_intensity = 1.0 if high_threshold >= 1.0 else (effective_percentile - high_threshold) / (1.0 - high_threshold)
            cycle_intensity = max(0.0, min(1.0, cycle_intensity))
            return reported_margin - distance * strength * max(cycle_intensity, 0.5)
        if low_cycle and reported_margin < midpoint:
            distance = midpoint - reported_margin
            cycle_intensity = 1.0 if low_threshold <= 0.0 else (low_threshold - effective_percentile) / low_threshold
            cycle_intensity = max(0.0, min(1.0, cycle_intensity))
            return reported_margin + distance * strength * max(cycle_intensity, 0.5)
        return None

    def _normalize_cycle_percentile(self, value: Any) -> Optional[float]:
        percentile = self._safe_float(value)
        if percentile is None:
            return None
        if 0.0 <= percentile <= 1.0:
            return percentile
        if 1.0 < percentile <= 100.0:
            return percentile / 100.0
        return None

    def _bank_roe_scenario_specs(
        self,
        scenario_set: str,
        roe: float,
        overrides: Dict[str, Any],
    ) -> List[Tuple[str, float]]:
        specs = [
            ("bear", float(overrides.get("bear_roe", max(roe - 0.02, 0.0)))),
            ("base", roe),
            ("bull", float(overrides.get("bull_roe", roe + 0.02))),
            ("stress", float(overrides.get("stress_roe", max(roe - 0.04, 0.0)))),
        ]
        if scenario_set == "downside_only":
            return [item for item in specs if item[0] in {"bear", "base", "stress"}]
        return specs

    def _broker_roe_scenario_specs(
        self,
        scenario_set: str,
        normalized_roe: float,
        overrides: Dict[str, Any],
    ) -> List[Tuple[str, float]]:
        specs = [
            ("bear", float(overrides.get("bear_normalized_roe", max(normalized_roe - 0.02, 0.0)))),
            ("base", normalized_roe),
            ("bull", float(overrides.get("bull_normalized_roe", normalized_roe + 0.02))),
            ("stress", float(overrides.get("stress_normalized_roe", max(normalized_roe - 0.04, 0.0)))),
        ]
        if scenario_set == "downside_only":
            return [item for item in specs if item[0] in {"bear", "base", "stress"}]
        return specs

    def _bank_ddm_cross_check(
        self,
        *,
        net_income: float,
        payout_ratio: Optional[float],
        cost_of_equity: float,
        terminal_growth: float,
        shares_outstanding: Optional[float],
    ) -> Optional[Dict[str, Any]]:
        if payout_ratio is None or shares_outstanding in (None, 0) or cost_of_equity <= terminal_growth:
            return None
        next_dividend = net_income * payout_ratio * (1 + terminal_growth)
        equity_value = next_dividend / (cost_of_equity - terminal_growth)
        return {
            "method": "bank_ddm_cross_check",
            "payout_ratio": payout_ratio,
            "next_dividend": next_dividend,
            "equity_value": equity_value,
            "intrinsic_value_per_share": equity_value / shares_outstanding,
        }

    def _distribution_cash_flow_base(
        self,
        *,
        facts: Dict[str, Any],
        overrides: Dict[str, Any],
        model_profile: str,
        research_mode: bool,
    ) -> Tuple[Optional[float], str, List[str]]:
        warnings: List[str] = []
        if model_profile == "reit_ffo_affo_ddm.v1":
            affo = self._safe_float(facts.get("affo") or overrides.get("affo"))
            if affo is not None:
                return affo, "affo_distribution", warnings
            ffo = self._safe_float(facts.get("ffo") or overrides.get("ffo"))
            if ffo is not None:
                warnings.append("reit_affo_missing_using_ffo")
                return ffo, "ffo_distribution", warnings
            rental_income = self._safe_float(facts.get("rental_income") or overrides.get("rental_income"))
            if rental_income is not None and research_mode:
                warnings.append("reit_ffo_affo_missing_using_rental_income_research_mode")
                return rental_income, "rental_income_research_proxy", warnings
            return None, "distribution_missing", warnings

        operating_cf = self._safe_float(facts.get("operating_cf") or overrides.get("operating_cf"))
        maintenance_capex = self._safe_float(
            facts.get("maintenance_capex")
            or overrides.get("maintenance_capex")
            or facts.get("capital_expenditure")
            or overrides.get("capital_expenditure")
        )
        net_debt_change = self._safe_float(facts.get("net_debt_change") or overrides.get("net_debt_change"))
        if operating_cf is not None and maintenance_capex is not None:
            return (
                operating_cf - abs(maintenance_capex) + (net_debt_change or 0.0),
                "fcfe_distribution",
                warnings,
            )
        net_income = self._safe_float(facts.get("net_income") or overrides.get("net_income"))
        if net_income is not None:
            warnings.append("utility_fcfe_missing_using_net_income_distribution")
            return net_income, "net_income_distribution", warnings
        return None, "distribution_missing", warnings

    def _scenario_specs(
        self,
        scenario_set: str,
        revenue_growth: float,
        overrides: Dict[str, Any],
    ) -> List[Tuple[str, float]]:
        specs = [
            ("bear", float(overrides.get("bear_growth_rate", max(revenue_growth - 0.04, -0.05)))),
            ("base", revenue_growth),
            ("bull", float(overrides.get("bull_growth_rate", revenue_growth + 0.04))),
            ("stress", float(overrides.get("stress_growth_rate", min(revenue_growth - 0.08, 0.0)))),
        ]
        if scenario_set == "downside_only":
            return [item for item in specs if item[0] in {"bear", "base", "stress"}]
        return specs
