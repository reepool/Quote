"""Corporate actions domain package (`corporate_actions`).

Uses PEP 562 lazy attribute loading so importing ``corporate_actions`` stays
lightweight and never eagerly pulls in HTTP, database, pandas, FastAPI, or
provider SDK packages.
"""

from __future__ import annotations

from importlib import import_module
from typing import Any, Dict, Tuple

_EXPORTS: Dict[str, Tuple[str, str]] = {
    # models.py
    "CorporateActionStage": ("corporate_actions.models", "CorporateActionStage"),
    "StageTransitionRecord": ("corporate_actions.models", "StageTransitionRecord"),
    "CorporateActionCandidate": ("corporate_actions.models", "CorporateActionCandidate"),
    "ResolutionOutcome": ("corporate_actions.models", "ResolutionOutcome"),
    "ReviewDecision": ("corporate_actions.models", "ReviewDecision"),
    "CanonicalPromotionRequest": ("corporate_actions.models", "CanonicalPromotionRequest"),
    "FactorCachePolicy": ("corporate_actions.models", "FactorCachePolicy"),
    "AdjustmentFactorBundle": ("corporate_actions.models", "AdjustmentFactorBundle"),
    "FactorGovernanceSnapshot": ("corporate_actions.models", "FactorGovernanceSnapshot"),
    "CanonicalPredecessorReadiness": (
        "corporate_actions.models",
        "CanonicalPredecessorReadiness",
    ),
    # state_machine.py
    "ALLOWED_TRANSITIONS": ("corporate_actions.state_machine", "ALLOWED_TRANSITIONS"),
    "IllegalStageTransitionError": (
        "corporate_actions.state_machine",
        "IllegalStageTransitionError",
    ),
    "CorporateActionStateMachine": (
        "corporate_actions.state_machine",
        "CorporateActionStateMachine",
    ),
    # policies.py
    "A_SHARE_EXCHANGES": ("corporate_actions.policies", "A_SHARE_EXCHANGES"),
    "DEFAULT_CANONICAL_SERIES_VERSION": (
        "corporate_actions.policies",
        "DEFAULT_CANONICAL_SERIES_VERSION",
    ),
    "LEGACY_CANONICAL_SERIES_VERSION": (
        "corporate_actions.policies",
        "LEGACY_CANONICAL_SERIES_VERSION",
    ),
    "SINA_FACTOR_SNAPSHOT_SERIES": (
        "corporate_actions.policies",
        "SINA_FACTOR_SNAPSHOT_SERIES",
    ),
    "SINA_FACTOR_SOURCE_PROFILE": (
        "corporate_actions.policies",
        "SINA_FACTOR_SOURCE_PROFILE",
    ),
    "SINA_FACTOR_STATUS_SOURCE": (
        "corporate_actions.policies",
        "SINA_FACTOR_STATUS_SOURCE",
    ),
    "date_text": ("corporate_actions.policies", "date_text"),
    "date_from_any": ("corporate_actions.policies", "date_from_any"),
    "is_a_share_canonical_instrument": (
        "corporate_actions.policies",
        "is_a_share_canonical_instrument",
    ),
    "corporate_action_report_periods": (
        "corporate_actions.policies",
        "corporate_action_report_periods",
    ),
    "build_tdx_raw_event_row": (
        "corporate_actions.policies",
        "build_tdx_raw_event_row",
    ),
    "resolve_factor_read_dataset_policy": (
        "corporate_actions.policies",
        "resolve_factor_read_dataset_policy",
    ),
    "classify_xdxr_announcement_triage": (
        "corporate_actions.policies",
        "classify_xdxr_announcement_triage",
    ),
    "select_authoritative_source_order": (
        "corporate_actions.policies",
        "select_authoritative_source_order",
    ),
    "is_asymmetric_review_approval": (
        "corporate_actions.policies",
        "is_asymmetric_review_approval",
    ),
    "is_reference_price_factor_basis": (
        "corporate_actions.policies",
        "is_reference_price_factor_basis",
    ),
    # read_service.py
    "CorporateActionReadService": (
        "corporate_actions.read_service",
        "CorporateActionReadService",
    ),
    "FactorActivationUnavailableError": (
        "corporate_actions.read_service",
        "FactorActivationUnavailableError",
    ),
    # factor_sync.py
    "AdjustmentFactorSyncService": (
        "corporate_actions.factor_sync",
        "AdjustmentFactorSyncService",
    ),
    "build_factor_target_dates": (
        "corporate_actions.factor_sync",
        "build_factor_target_dates",
    ),
    "normalize_ex_dividend_discovery": (
        "corporate_actions.factor_sync",
        "normalize_ex_dividend_discovery",
    ),
    # factor_service.py
    "AdjustmentFactorService": (
        "corporate_actions.factor_service",
        "AdjustmentFactorService",
    ),
    # promotion_service.py
    "CanonicalPromotionService": (
        "corporate_actions.promotion_service",
        "CanonicalPromotionService",
    ),
    # review_service.py
    "CorporateActionReviewService": (
        "corporate_actions.review_service",
        "CorporateActionReviewService",
    ),
    # resolution_service.py
    "CorporateActionResolutionService": (
        "corporate_actions.resolution_service",
        "CorporateActionResolutionService",
    ),
    # observation_service.py
    "CorporateActionObservationService": (
        "corporate_actions.observation_service",
        "CorporateActionObservationService",
    ),
    # cninfo_primary_rebuild.py
    "CninfoPrimaryFactorRebuilder": (
        "corporate_actions.cninfo_primary_rebuild",
        "CninfoPrimaryFactorRebuilder",
    ),
    "rebuild_cninfo_primary_adjustment_factors": (
        "corporate_actions.cninfo_primary_rebuild",
        "rebuild_cninfo_primary_adjustment_factors",
    ),
}

__all__ = sorted(_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = import_module(module_name)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(list(globals().keys()) + __all__)
