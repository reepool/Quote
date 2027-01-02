"""Four-layer DCF readiness builder and shared market-input attachment helpers.

Extracted from ``research/dcf_orchestration_service.py`` so orchestration stays
well under the 1,350-line domain-service ceiling with zero forbidden upward imports.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Callable, Dict, List, Mapping, Optional

from research.dcf.assumptions import UNBYPASSABLE_PIT_BLOCKERS
from research.dcf.v2.sector_models import ALL_12_MODEL_PROFILES

_FINANCIAL_ONLY_PROFILES = frozenset(
    {
        "bank_residual_income.v1",
        "broker_excess_capital.v1",
        "insurance_embedded_value_or_ddm.v1",
    }
)
_SPECIALIZED_SINGLE_MATCH_PROFILES = frozenset(
    {
        "reit_ffo_affo_ddm.v1",
        "utility_fcfe_or_ddm.v1",
        "real_estate_nav_dcf.v1",
        "cyclical_fcff_midcycle.v1",
    }
)
_V2_IMPLEMENTED_SET = frozenset(ALL_12_MODEL_PROFILES)
_V2_REQUIRED_FIELDS_OVERRIDE: Dict[str, tuple[str, ...]] = {
    "real_estate_nav_dcf.v1": ("inventory", "total_debt"),
}


def build_dcf_readiness_payload(
    engine: Any,
    *,
    instrument: Dict[str, Any],
    normalized_id: str,
    financial_bundle: Dict[str, Any],
    valuation_date: str,
) -> Dict[str, Any]:
    """Build four-layer DCF readiness anchored to the recommended applicable model."""
    bundle = engine.build_input_bundle(
        instrument=instrument,
        financial_bundle=financial_bundle,
        latest_close=None,
        valuation_date=valuation_date,
        overrides={"valuation_date": valuation_date},
        research_mode=False,
    )
    selector = engine.select_model(
        instrument=instrument,
        input_bundle=bundle,
        overrides={"valuation_date": valuation_date},
        model_strategy="auto",
        include_comparison=True,
    )
    hard_constraint = engine._hard_model_constraint(instrument, bundle)
    recommended_model = str(selector.get("recommended_model") or "")
    candidate_profiles_allowed = {
        str(c.get("model_profile"))
        for c in (selector.get("candidates") or [])
        if isinstance(c, dict) and c.get("model_profile")
    }
    pit_blockers = [b for b in bundle.blockers if b in UNBYPASSABLE_PIT_BLOCKERS]

    profile_rows: List[Dict[str, Any]] = []
    for profile in engine.list_model_profiles():
        profile_name = str(profile["model_profile"])
        gaps = engine.build_input_gaps(
            instrument=instrument,
            financial_bundle=financial_bundle,
            model_profile=profile_name,
        )
        implementation_status = str(profile.get("implementation_status") or "unknown")
        data_complete_v1 = bool(gaps["ready"]) and not pit_blockers
        if profile_name in _V2_REQUIRED_FIELDS_OVERRIDE:
            req_v2 = _V2_REQUIRED_FIELDS_OVERRIDE[profile_name]
            facts = bundle.financial_facts or {}
            data_complete_v2 = (
                not pit_blockers
                and all(
                    (financial_bundle.get(f) is not None or facts.get(f) is not None)
                    for f in req_v2
                )
            )
        else:
            data_complete_v2 = data_complete_v1
        data_complete = data_complete_v2
        implemented_v1 = implementation_status == "implemented"
        implemented_v2 = profile_name in _V2_IMPLEMENTED_SET

        if hard_constraint is not None:
            applicable = profile_name == hard_constraint
        elif profile_name in _FINANCIAL_ONLY_PROFILES:
            applicable = False
        elif profile_name in _SPECIALIZED_SINGLE_MATCH_PROFILES:
            applicable = profile_name == recommended_model
        else:
            applicable = (
                profile_name == recommended_model
                or profile_name in candidate_profiles_allowed
            )

        downstream_usable_v1 = bool(data_complete_v1 and applicable and implemented_v1)
        downstream_usable_v2 = bool(data_complete_v2 and applicable and implemented_v2)

        blockers = [f"missing_{item['field']}" for item in gaps["missing_fields"]]
        blockers.extend(pit_blockers)
        if not applicable:
            blockers.append("model_profile_not_applicable")
        if not implemented_v1 and not implemented_v2:
            blockers.append("model_profile_not_implemented")
        elif not implemented_v1:
            blockers.append("model_profile_not_implemented_v1")
        blockers = list(dict.fromkeys(blockers))

        warnings: List[str] = []
        if not implemented_v1 and implemented_v2:
            warnings.append("v2_only_model_profile")
        elif not implemented_v1:
            warnings.append("guardrail_only")

        profile_rows.append(
            {
                "model_profile": profile_name,
                "implementation_status": implementation_status,
                "supported_company_types": profile.get("supported_company_types", []),
                "data_complete": data_complete,
                "applicable": applicable,
                "implemented_v1": implemented_v1,
                "implemented_v2": implemented_v2,
                "downstream_usable_v1": downstream_usable_v1,
                "downstream_usable_v2": downstream_usable_v2,
                "downstream_usable": downstream_usable_v2,
                "ready_v1": downstream_usable_v1,
                "ready_v2": downstream_usable_v2,
                "ready": downstream_usable_v2,
                "missing_fields": gaps["missing_fields"],
                "blockers": blockers,
                "warnings": warnings,
            }
        )

    rec_row = next(
        (item for item in profile_rows if item["model_profile"] == recommended_model),
        None,
    )
    ready_v1 = bool(rec_row["downstream_usable_v1"]) if rec_row else False
    ready_v2 = bool(rec_row["downstream_usable_v2"]) if rec_row else False

    return {
        "instrument_id": instrument.get("instrument_id", normalized_id),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "valuation_date": valuation_date,
        "recommended_model": recommended_model or None,
        "hard_model_constraint": hard_constraint,
        "ready": ready_v2,
        "ready_v1": ready_v1,
        "ready_v2": ready_v2,
        "profiles": profile_rows,
        "coverage_diagnostics": {
            "profile_count": len(profile_rows),
            "implemented_profile_count": sum(
                1 for item in profile_rows if item["implemented_v1"]
            ),
            "implemented_v2_profile_count": sum(
                1 for item in profile_rows if item["implemented_v2"]
            ),
            "applicable_profile_count": sum(
                1 for item in profile_rows if item["applicable"]
            ),
            "ready_profile_count": sum(1 for item in profile_rows if item["ready"]),
            "ready_v1_profile_count": sum(
                1 for item in profile_rows if item["ready_v1"]
            ),
            "ready_v2_profile_count": sum(
                1 for item in profile_rows if item["ready_v2"]
            ),
            "pit_blockers": pit_blockers,
        },
    }


async def attach_dcf_market_inputs(
    *,
    storage: Any,
    module_cfg: Mapping[str, Any],
    normalized_id: str,
    instrument: Dict[str, Any],
    financial_bundle: Dict[str, Any],
    target_valuation_date: str,
    overrides: Dict[str, Any],
    get_rf_ctx: Callable[..., Any],
    beta_hook: Optional[Callable[..., Any]],
) -> None:
    """Attach PIT local Treasury risk-free rate and quality-gated Beta shared by DCF v1 & v2."""
    if overrides.get("risk_free_rate") is None:
        risk_free_rate_context = await get_rf_ctx(
            storage,
            valuation_date=target_valuation_date,
            exchange=instrument.get("exchange"),
            currency=str(financial_bundle.get("currency") or "CNY"),
        )
        if risk_free_rate_context and risk_free_rate_context.get("value") is not None:
            overrides["risk_free_rate"] = risk_free_rate_context["value"]
            overrides["risk_free_rate_source"] = risk_free_rate_context.get("source")
            overrides["risk_free_rate_source_profile"] = risk_free_rate_context.get(
                "source_profile"
            )
            overrides["risk_free_rate_quality_flag"] = risk_free_rate_context.get(
                "quality_flag"
            )
            overrides["risk_free_rate_as_of_date"] = risk_free_rate_context.get("as_of_date")
            overrides["risk_free_rate_last_updated_at"] = risk_free_rate_context.get(
                "last_updated_at"
            )
            overrides["risk_free_rate_lineage_hash"] = risk_free_rate_context.get(
                "lineage_hash"
            )
            overrides["risk_free_rate_metadata"] = risk_free_rate_context

    dcf_beta_cfg = (module_cfg.get("dcf") or {}).get("beta") or {}
    if overrides.get("beta") is None and dcf_beta_cfg.get("enabled", True):
        beta_payload = None
        if callable(beta_hook):
            try:
                beta_payload = await beta_hook(
                    normalized_id,
                    benchmark_family=dcf_beta_cfg.get("benchmark_family", "market_default"),
                    benchmark_instrument_id=dcf_beta_cfg.get("benchmark_instrument_id"),
                    window_days=int(dcf_beta_cfg.get("window_days", 252)),
                    as_of_date=date.fromisoformat(target_valuation_date),
                    include_details=False,
                )
            except RuntimeError:
                beta_payload = None
        if beta_payload:
            beta_result = next(
                (
                    item
                    for item in beta_payload.get("items", [])
                    if item.get("status") == "success" and item.get("beta") is not None
                ),
                None,
            )
            if beta_result:
                overrides["beta"] = float(beta_result["beta"])
                overrides["beta_source"] = "beta_on_demand"
                overrides["beta_quality_flag"] = beta_result.get("quality_flag")
                overrides["beta_interpretation_flags"] = (
                    beta_result.get("interpretation_flags") or []
                )
                overrides["beta_r_squared"] = beta_result.get("r_squared")
                overrides["beta_p_value"] = beta_result.get("p_value_beta")
                overrides["beta_benchmark"] = {
                    "benchmark_family": beta_result.get("benchmark_family"),
                    "benchmark_instrument_id": beta_result.get("benchmark_instrument_id"),
                    "benchmark_name": beta_result.get("benchmark_name"),
                    "window_days": beta_result.get("window_days"),
                    "as_of_date": beta_result.get("as_of_date"),
                }


def build_dcf_input_gaps_payload(
    module_cfg: Mapping[str, Any],
    *,
    instrument: Dict[str, Any],
    financial_bundle: Dict[str, Any],
    model_profile: str,
) -> Dict[str, Any]:
    """Build input gaps payload for one DCF model profile."""
    from research.professional_dcf import ProfessionalDcfEngine

    engine = ProfessionalDcfEngine(
        (module_cfg.get("dcf") or {}).get("professional")
        or module_cfg.get("professional_dcf")
        or module_cfg.get("dcf")
    )
    return engine.build_input_gaps(
        instrument=instrument,
        financial_bundle=financial_bundle,
        model_profile=model_profile,
    )


def build_dcf_model_profiles_payload(module_cfg: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the professional DCF model profile registry."""
    from research.professional_dcf import ProfessionalDcfEngine

    engine = ProfessionalDcfEngine(
        (module_cfg.get("dcf") or {}).get("professional")
        or module_cfg.get("professional_dcf")
        or module_cfg.get("dcf")
    )
    return {"model_profiles": engine.list_model_profiles()}


__all__ = [
    "attach_dcf_market_inputs",
    "build_dcf_input_gaps_payload",
    "build_dcf_model_profiles_payload",
    "build_dcf_readiness_payload",
]
