"""Tests for Wave 1 scheduler consolidation and config invariants."""

from __future__ import annotations

import inspect
import json
from pathlib import Path

from scheduler.adapters.financials_disclosure import FinancialsDisclosureAdapterMixin
from scheduler.adapters.quotes import QuoteTasksAdapterMixin
from scheduler.adapters.research import ResearchTasksAdapterMixin

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_wave1_scheduler_config_enables_consolidated_flags_without_new_jobs() -> None:
    cfg = json.loads((REPO_ROOT / "config" / "05_scheduler.json").read_text(encoding="utf-8"))
    jobs = cfg.get("scheduler_config", {}).get("jobs", {})

    expected = {
        "financial_disclosure_reconciliation_sync": "sync_regulatory_pdfs",
        "industry_standard_sync": "sync_commodity_exposures",
        "daily_data_update": "sync_derived_price_limits",
        "weekly_data_maintenance": "sync_security_state_intervals",
    }
    for job_id, param_name in expected.items():
        job = jobs[job_id]
        params = job["parameters"]
        assert params.get(param_name) is True, f"{job_id} missing {param_name}=true"
        assert params.get("run_on_main_loop") is False, f"{job_id} must stay on worker loop"


def test_wave1_adapter_parameters_default_to_false() -> None:
    checks = [
        (
            FinancialsDisclosureAdapterMixin.financial_disclosure_reconciliation_sync,
            "sync_regulatory_pdfs",
        ),
        (
            ResearchTasksAdapterMixin.industry_standard_sync,
            "sync_commodity_exposures",
        ),
        (
            QuoteTasksAdapterMixin.daily_data_update,
            "sync_derived_price_limits",
        ),
        (
            QuoteTasksAdapterMixin.weekly_data_maintenance,
            "sync_security_state_intervals",
        ),
    ]
    for method, param_name in checks:
        sig = inspect.signature(method)
        assert param_name in sig.parameters, f"{method.__qualname__} missing {param_name}"
        assert sig.parameters[param_name].default is False, (
            f"{method.__qualname__}.{param_name} must default to False"
        )


def test_backtest_data_rollout_legacy_guards_untouched() -> None:
    rollout = json.loads(
        (REPO_ROOT / "config" / "backtest_data_rollout.json").read_text(encoding="utf-8")
    )
    stages = rollout.get("stages", {})
    for name in (
        "index_composition_forward",
        "security_state_forward",
        "daily_price_limits",
        "financial_filing_vintages",
        "canonical_corporate_actions",
    ):
        assert stages[name]["enabled"] is False, f"legacy stage {name} must stay disabled"
