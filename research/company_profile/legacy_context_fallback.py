"""Schema-compatible fallback payload for retired legacy business-profile endpoints.

Preserves backward compatibility for ``research/professional_dcf.py`` and
deprecated ``/api/v1/research/company/{instrument_id}/business-profile*``
routes without importing ``research.business_profile_governance`` (ARCH-17).
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, Optional, Sequence

BUSINESS_PROFILE_SCHEMA_VERSION = "company_business_profile.v2"
BUSINESS_PROFILE_SCORE_VERSION = "business_profile_model_score.v1"
BUSINESS_PROFILE_MEASUREMENT_CONTRACT_VERSION = "business_profile_measurements.v1"
LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE = (
    "Legacy business_profile_* endpoints are deprecated and no longer populated. "
    "Use /api/v1/research/company/{instrument_id}/annual-profile for Phase 1 "
    "LLM-led annual company profiles."
)


def _json_dumps(value: Any) -> str:
    return json.dumps(
        value if value is not None else {}, ensure_ascii=False, sort_keys=True
    )


def _date_key(value: Any) -> Optional[str]:
    text = str(value or "").strip()
    return text[:10] if len(text) >= 10 else None


def _stable_hash(payload: Any) -> str:
    return hashlib.sha256(_json_dumps(payload).encode("utf-8")).hexdigest()


def _build_business_profile_measurement_contract(
    operating_facts: Sequence[Dict[str, Any]],
) -> Dict[str, Any]:
    """Describe measurement authority and legacy activity linkage for API clients."""
    fact_count = len(operating_facts)
    activity_derived_facts = [
        fact
        for fact in operating_facts
        if isinstance(fact.get("metadata"), dict)
        and (
            bool(str(fact["metadata"].get("source_activity_id") or "").strip())
            or fact["metadata"].get("measurement_authority")
            == "llm_source_fields_program_normalized"
        )
    ]
    activity_derived_count = len(activity_derived_facts)
    linked_count = sum(
        bool(
            str(
                (fact.get("metadata") or {}).get("source_activity_id") or ""
                if isinstance(fact.get("metadata"), dict)
                else ""
            ).strip()
        )
        for fact in activity_derived_facts
    )
    if activity_derived_count == 0:
        linkage_status = "not_applicable"
    elif linked_count == activity_derived_count:
        linkage_status = "linked"
    elif linked_count:
        linkage_status = "partially_linked"
    else:
        linkage_status = "unlinked"
    return {
        "contract_version": BUSINESS_PROFILE_MEASUREMENT_CONTRACT_VERSION,
        "authoritative_measurements_path": (
            "company_specific_profile.operating_facts"
        ),
        "activity_measurement_role": "compatibility_projection",
        "operating_fact_activity_link_field": "metadata.source_activity_id",
        "operating_fact_count": fact_count,
        "activity_derived_operating_fact_count": activity_derived_count,
        "linked_activity_derived_operating_fact_count": linked_count,
        "standalone_operating_fact_count": fact_count - activity_derived_count,
        "linkage_status": linkage_status,
    }


def build_empty_business_profile_context(
    instrument_id: str,
    *,
    as_of_date: str,
    warning: str = "company_business_profile_missing",
) -> Dict[str, Any]:
    """Return a stable fail-closed context when legacy profile storage is retired."""
    payload: Dict[str, Any] = {
        "schema_version": BUSINESS_PROFILE_SCHEMA_VERSION,
        "status": "not_ready",
        "market_link_status": "not_applicable",
        "instrument_id": instrument_id,
        "data_available_cutoff": _date_key(as_of_date) or str(as_of_date),
        "industry_default_profile": {},
        "company_specific_profile": {
            "business_regime": None,
            "segments": [],
            "operating_facts": [],
            "activities": [],
            "value_chain_roles": [],
            "supply_chain_relationships": [],
            "commodity_exposure_facts": [],
            "commodity_exposures": [],
        },
        "measurement_contract": _build_business_profile_measurement_contract([]),
        "segment_profiles": [],
        "approved_exposures": [],
        "candidate_exposures": [],
        "candidate_facts": {},
        "exceptions": [],
        "profile_lifecycle": {
            "active_regime": None,
            "approved_regimes": [],
            "approved_events": [],
            "candidate_regimes": [],
            "candidate_events": [],
        },
        "executable_exposure_mappings": [],
        "model_scores": {
            "score_version": BUSINESS_PROFILE_SCORE_VERSION,
            "industry_model_score": 0.0,
            "company_model_score": 0.0,
            "components": {},
        },
        "model_recommendation": "industry_default",
        "conflicts": [],
        "warnings": [warning],
        "deprecation_notice": LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
        "replacement_endpoint": (
            f"/api/v1/research/company/{instrument_id}/annual-profile"
        ),
        "readiness": {
            "status": "not_ready",
            "approved_company_fact_count": 0,
            "approved_company_exposure_count": 0,
            "active_business_regime_id": None,
            "approved_profile_event_count": 0,
            "industry_mapping_count": 0,
            "executable_mapping_count": 0,
            "input_gaps": [warning],
        },
    }
    payload["profile_version"] = _stable_hash(payload)[:24]
    payload["lineage_hash"] = _stable_hash(
        {
            "instrument_id": instrument_id,
            "as_of_date": as_of_date,
            "warning": warning,
        }
    )
    return payload
