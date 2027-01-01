"""Institutional DCF v2 package."""

from __future__ import annotations

from .analytics import (
    build_sensitivity_roe_ke,
    build_sensitivity_wacc_g,
    build_sensitivity_wacc_multiple,
    run_monte_carlo,
    solve_reverse_dcf,
)
from .contracts import (
    DcfV2Request,
    DcfV2Result,
    HoldcoSegmentInput,
    MonteCarloConfig,
    MultiStageAssumptions,
    ReverseDcfConfig,
    SectorOverrides,
    TerminalValueConfig,
)
from .engine import InstitutionalDcfV2Engine
from .projection_engine import (
    build_stage_schedule,
    check_roic_reinvestment_consistency,
    compute_dual_terminal_value,
    discount_period,
    project_multistage_fcff,
)
from .sector_models import ALL_12_MODEL_PROFILES

__all__ = [
    "ALL_12_MODEL_PROFILES",
    "DcfV2Request",
    "DcfV2Result",
    "HoldcoSegmentInput",
    "InstitutionalDcfV2Engine",
    "MonteCarloConfig",
    "MultiStageAssumptions",
    "ReverseDcfConfig",
    "SectorOverrides",
    "TerminalValueConfig",
    "build_sensitivity_roe_ke",
    "build_sensitivity_wacc_g",
    "build_sensitivity_wacc_multiple",
    "build_stage_schedule",
    "check_roic_reinvestment_consistency",
    "compute_dual_terminal_value",
    "discount_period",
    "project_multistage_fcff",
    "run_monte_carlo",
    "solve_reverse_dcf",
]
