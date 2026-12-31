"""Professional DCF configuration defaults and core data models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple


DEFAULT_PROFESSIONAL_DCF_CONFIG: Dict[str, Any] = {
    "enabled": True,
    "default_model_profile": "nonfinancial_fcff.v1",
    "default_model_strategy": "auto",
    "score_gap_threshold": 0.15,
    "terminal_value_warning_threshold": 0.8,
    "cyclical_peak_percentile_threshold": 0.75,
    "cyclical_trough_percentile_threshold": 0.25,
    "cyclical_cycle_margin_adjustment_strength": 0.35,
    "model_profiles": {
        "nonfinancial_fcff.v1": {
            "candidate_type": "industry",
            "implementation_status": "implemented",
            "required_fields": ["revenue", "operating_profit", "capital_expenditure"],
            "optional_fields": [
                "depreciation_and_amortization",
                "change_in_working_capital",
                "cash_and_equivalents",
                "total_debt",
                "lease_liabilities",
                "minority_interest",
                "preferred_equity",
                "non_operating_assets",
            ],
            "supported_company_types": ["nonfinancial"],
        },
        "nonfinancial_fcfe.v1": {
            "candidate_type": "cash_flow_adapter",
            "implementation_status": "implemented",
            "required_fields": ["operating_cf", "net_debt_change"],
            "optional_fields": ["dividend_payout_ratio", "capital_expenditure", "maintenance_capex"],
            "supported_company_types": ["stable_low_leverage", "utility", "infrastructure"],
        },
        "asset_light_fcff.v1": {
            "candidate_type": "industry",
            "implementation_status": "guardrail",
            "required_fields": ["revenue", "operating_profit"],
            "optional_fields": ["research_and_development", "sbc_expense"],
            "supported_company_types": ["software", "internet", "asset_light"],
        },
        "high_growth_staged_fcff.v1": {
            "candidate_type": "company_characteristic",
            "implementation_status": "guardrail",
            "required_fields": ["revenue", "research_and_development"],
            "optional_fields": ["operating_profit", "capital_expenditure"],
            "supported_company_types": ["high_growth", "high_r_and_d"],
        },
        "bank_residual_income.v1": {
            "candidate_type": "financial_sector",
            "implementation_status": "implemented",
            "required_fields": ["equity", "net_income", "shares_outstanding"],
            "optional_fields": [
                "roe",
                "capital_adequacy_ratio",
                "npl_ratio",
                "provision_coverage_ratio",
                "dividend_payout_ratio",
            ],
            "supported_company_types": ["bank"],
        },
        "broker_excess_capital.v1": {
            "candidate_type": "financial_sector",
            "implementation_status": "implemented",
            "required_fields": ["net_income", "equity", "net_capital", "shares_outstanding"],
            "optional_fields": [
                "roe",
                "brokerage_revenue",
                "investment_income",
                "market_turnover",
                "index_level",
                "leverage_ratio",
            ],
            "supported_company_types": ["broker"],
        },
        "insurance_embedded_value_or_ddm.v1": {
            "candidate_type": "financial_sector",
            "implementation_status": "guardrail",
            "required_fields": ["embedded_value", "new_business_value"],
            "optional_fields": ["premium_income", "solvency_ratio"],
            "supported_company_types": ["insurance"],
        },
        "real_estate_nav_dcf.v1": {
            "candidate_type": "industry",
            "implementation_status": "guardrail",
            "required_fields": ["inventory", "contract_liabilities", "total_debt"],
            "optional_fields": ["land_bank", "project_sales"],
            "supported_company_types": ["real_estate"],
        },
        "cyclical_fcff_midcycle.v1": {
            "candidate_type": "industry",
            "implementation_status": "implemented",
            "required_fields": ["revenue", "operating_profit", "capital_expenditure"],
            "optional_fields": [
                "commodity_price_assumption",
                "cycle_index_level",
                "midcycle_operating_margin",
                "depreciation_and_amortization",
                "change_in_working_capital",
                "production_volume",
                "unit_cost",
            ],
            "supported_company_types": ["cyclical"],
        },
        "utility_fcfe_or_ddm.v1": {
            "candidate_type": "industry",
            "implementation_status": "implemented",
            "required_fields": ["dividend_payout_ratio", "shares_outstanding"],
            "optional_fields": ["operating_cf", "net_income", "maintenance_capex", "regulated_return", "total_debt"],
            "supported_company_types": ["utility"],
        },
        "reit_ffo_affo_ddm.v1": {
            "candidate_type": "industry",
            "implementation_status": "implemented",
            "required_fields": ["dividend_payout_ratio", "shares_outstanding"],
            "optional_fields": ["affo", "ffo", "rental_income", "property_value", "occupancy_rate"],
            "supported_company_types": ["reit"],
        },
        "holdco_sotp.v1": {
            "candidate_type": "company_characteristic",
            "implementation_status": "guardrail",
            "required_fields": ["segment_assets", "investment_income"],
            "optional_fields": ["holding_company_discount"],
            "supported_company_types": ["holding_company"],
        },
    },
    "assumptions": {
        "risk_free_rate_rmb_10y": {
            "assumption_key": "risk_free_rate_rmb_10y",
            "market": "CN",
            "currency": "CNY",
            "tenor": "10Y",
            "value": 0.02,
            "unit": "rate",
            "primary_source": "china_bond_10y",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "risk_free_rate_usd_10y": {
            "assumption_key": "risk_free_rate_usd_10y",
            "market": "US",
            "currency": "USD",
            "tenor": "10Y",
            "value": 0.04,
            "unit": "rate",
            "primary_source": "us_treasury_10y",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "risk_free_rate_hkd_10y": {
            "assumption_key": "risk_free_rate_hkd_10y",
            "market": "HK",
            "currency": "HKD",
            "tenor": "10Y",
            "value": 0.035,
            "unit": "rate",
            "primary_source": "hk_gov_bond_or_efn_10y",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "equity_risk_premium": {
            "assumption_key": "equity_risk_premium",
            "market": "GLOBAL",
            "currency": None,
            "tenor": None,
            "value": 0.06,
            "unit": "rate",
            "primary_source": "versioned_research_config",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "cost_of_debt_default": {
            "assumption_key": "cost_of_debt_default",
            "market": "GLOBAL",
            "currency": None,
            "tenor": None,
            "value": 0.045,
            "unit": "rate",
            "primary_source": "company_bond_or_interest_expense",
            "fallback_sources": ["industry_credit_spread", "manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "fx_usd_cny": {
            "assumption_key": "fx_usd_cny",
            "market": "FX",
            "currency": "CNY",
            "tenor": None,
            "value": 7.1,
            "unit": "fx_rate",
            "primary_source": "safe_or_pbo_fx_reference",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "fx_hkd_cny": {
            "assumption_key": "fx_hkd_cny",
            "market": "FX",
            "currency": "CNY",
            "tenor": None,
            "value": 0.91,
            "unit": "fx_rate",
            "primary_source": "safe_or_pbo_fx_reference",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "industry_beta_default": {
            "assumption_key": "industry_beta_default",
            "market": "GLOBAL",
            "currency": None,
            "tenor": None,
            "value": 1.0,
            "unit": "beta",
            "primary_source": "local_beta_service",
            "fallback_sources": ["manual_config"],
            "source": "manual_config",
            "quality_flag": "configured_fallback",
            "fallback_used": True,
            "as_of_date": "2026-06-04",
            "last_updated_at": "2026-06-04T00:00:00",
        },
        "commodity_price_default": {
            "assumption_key": "commodity_price_default",
            "market": "GLOBAL",
            "currency": "USD",
            "tenor": None,
            "value": None,
            "unit": "price",
            "primary_source": "commodity_exchange_or_industry_dataset",
            "fallback_sources": ["manual_config"],
            "source": None,
            "quality_flag": "missing",
            "fallback_used": False,
            "as_of_date": None,
            "last_updated_at": None,
        },
    },
    "assumption_sources": {
        "china_bond_10y": {
            "source_profile": "china_bond_10y",
            "assumption_keys": ["risk_free_rate_rmb_10y"],
            "provider": "china_bond_or_exchange_public_yield",
            "refresh_supported": False,
            "timeout_seconds": 10,
            "rate_limit_per_minute": 30,
        },
        "us_treasury_10y": {
            "source_profile": "us_treasury_10y",
            "assumption_keys": ["risk_free_rate_usd_10y"],
            "provider": "us_treasury_public_yield",
            "refresh_supported": False,
            "timeout_seconds": 10,
            "rate_limit_per_minute": 30,
        },
        "hk_gov_bond_or_efn_10y": {
            "source_profile": "hk_gov_bond_or_efn_10y",
            "assumption_keys": ["risk_free_rate_hkd_10y"],
            "provider": "hkma_or_gov_bond_public_yield",
            "refresh_supported": False,
            "timeout_seconds": 10,
            "rate_limit_per_minute": 30,
        },
        "manual_config": {
            "source_profile": "manual_config",
            "assumption_keys": ["*"],
            "provider": "versioned_research_config",
            "refresh_supported": False,
            "timeout_seconds": 0,
            "rate_limit_per_minute": None,
        },
    },
    "workbook": {
        "enabled": True,
        "default_style": "consulting_clean",
        "artifact_ttl_hours": 24,
        "artifact_dir": "data/reports/dcf_workbooks",
        "builder_dependency": "stdlib_ooxml",
    },
    "bounded_cache": {
        "enabled": True,
        "ttl_hours": 24,
        "max_entries": 128,
        "identity_fields": [
            "instrument_id",
            "valuation_date",
            "model_profile",
            "input_hash",
            "parameter_hash",
        ],
    },
}


@dataclass(frozen=True)
class DcfInputBundle:
    """Normalized DCF inputs for one valuation run."""

    instrument: Dict[str, Any]
    financial_facts: Dict[str, Any]
    assumptions: Dict[str, Dict[str, Any]]
    valuation_date: str
    latest_close: Optional[float]
    beta_context: Dict[str, Any]
    data_available_cutoff: Optional[str]
    input_hash: str
    blockers: Tuple[str, ...]
    warnings: Tuple[str, ...]
    lineage: Dict[str, Any]
    company_characteristics: Tuple[Dict[str, Any], ...]
    business_profile_context: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DcfAssumptionValue:
    """Auditable local DCF assumption value."""

    assumption_key: str
    value: Optional[float]
    unit: Optional[str]
    source: Optional[str]
    primary_source: Optional[str]
    fallback_sources: Tuple[str, ...]
    quality_flag: str
    fallback_used: bool
    as_of_date: Optional[str]
    last_updated_at: Optional[str]
    lineage_hash: str


@dataclass(frozen=True)
class DcfAssumptionSource:
    """Registered DCF assumption source profile."""

    source_profile: str
    assumption_keys: Tuple[str, ...]
    provider: str
    refresh_supported: bool
    timeout_seconds: int
    rate_limit_per_minute: Optional[int]

__all__ = [
    "DEFAULT_PROFESSIONAL_DCF_CONFIG",
    "DcfInputBundle",
    "DcfAssumptionValue",
    "DcfAssumptionSource",
]
