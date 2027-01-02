"""Unit tests for declarative Research Pipeline DAG orchestrator."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from research.engine import (
    PipelineStepSpec,
    PipelineValidationError,
    ResearchEngineService,
    ResearchPipelineSpec,
    build_default_registry,
    validate_and_sort_pipeline,
)


def test_pipeline_validation_rejects_cycles_duplicates_and_unknown_refs():
    registry = build_default_registry()

    with pytest.raises(PipelineValidationError, match="duplicate step_id"):
        validate_and_sort_pipeline(
            ResearchPipelineSpec(
                steps=[
                    PipelineStepSpec(step_id="s1", module_id="prob.bayesian_update.v1"),
                    PipelineStepSpec(step_id="s1", module_id="prob.bayesian_update.v1"),
                ]
            ),
            registry,
        )

    with pytest.raises(PipelineValidationError, match="unknown module_id"):
        validate_and_sort_pipeline(
            ResearchPipelineSpec(
                steps=[PipelineStepSpec(step_id="s1", module_id="no.such.module.v9")]
            ),
            registry,
        )

    with pytest.raises(PipelineValidationError, match="unknown depends_on"):
        validate_and_sort_pipeline(
            ResearchPipelineSpec(
                steps=[
                    PipelineStepSpec(
                        step_id="s1",
                        module_id="prob.bayesian_update.v1",
                        depends_on=["missing"],
                    )
                ]
            ),
            registry,
        )

    with pytest.raises(PipelineValidationError, match="cycle"):
        validate_and_sort_pipeline(
            ResearchPipelineSpec(
                steps=[
                    PipelineStepSpec(
                        step_id="a",
                        module_id="prob.bayesian_update.v1",
                        depends_on=["b"],
                    ),
                    PipelineStepSpec(
                        step_id="b",
                        module_id="prob.bayesian_update.v1",
                        depends_on=["a"],
                    ),
                ]
            ),
            registry,
        )


@pytest.mark.asyncio
async def test_end_to_end_four_step_pipeline_dcf_cond_bayesian_to_sizing():
    service = ResearchEngineService()
    fake_dcf = SimpleNamespace(
        get_research_dcf_v2_valuation=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "status": "success",
                "readiness": {"level": "production_ready", "blockers": []},
                "data_available_cutoff": "2026-03-30",
                "scenarios": [
                    {"scenario": "bear", "upside_to_last_close": -0.10},
                    {"scenario": "base", "upside_to_last_close": 0.25},
                ],
            }
        )
    )
    observations = [
        {
            "event_date": f"2025-{m:02d}-01",
            "outcome_date": f"2025-{m:02d}-25",
            "condition_met": True,
            "target_occurred": m <= 7,
        }
        for m in range(1, 11)
    ] + [
        {
            "event_date": f"2024-{m:02d}-01",
            "outcome_date": f"2024-{m:02d}-25",
            "condition_met": False,
            "target_occurred": m <= 3,
        }
        for m in range(1, 11)
    ]
    spec = ResearchPipelineSpec(
        pipeline_id="dcf_cond_bayes_sizing",
        as_of_date="2026-05-01",
        instrument_id="600519.SH",
        steps=[
            PipelineStepSpec(
                step_id="dcf",
                module_id="valuation.dcf.v2",
                inputs={"instrument_id": "600519.SH"},
            ),
            PipelineStepSpec(
                step_id="cond",
                module_id="prob.conditional_event.v1",
                inputs={"observations": observations},
                config={"horizon_days": 20, "min_samples": 5},
            ),
            PipelineStepSpec(
                step_id="bayes",
                module_id="prob.bayesian_update.v1",
                depends_on=["cond"],
                inputs={
                    "evidence": [
                        {"name": "fundamental_momentum", "likelihood_ratio": 2.0, "weight": 1.0}
                    ]
                },
                input_bindings={"prior": "steps.cond.data.conditional_probability"},
            ),
            PipelineStepSpec(
                step_id="size",
                module_id="portfolio.position_sizing.v1",
                depends_on=["dcf", "bayes"],
                inputs={
                    "assets": [
                        {
                            "asset_id": "600519.SH",
                            "sector": "consumer",
                            "win_loss_ratio": 2.0,
                        }
                    ]
                },
                input_bindings={
                    "assets.0.win_probability": "steps.bayes.data.posterior",
                    "assets.0.expected_return": "steps.dcf.data.scenarios.1.upside_to_last_close",
                },
                config={
                    "method": "fractional_kelly",
                    "kelly_fraction": 0.25,
                    "constraints": {"max_single_weight": 0.20, "max_gross_exposure": 1.0},
                },
            ),
        ],
    )
    res = await service.run_pipeline(
        spec, services={"dcf_orchestration_service": fake_dcf}
    )
    assert res.status == "success"
    assert res.execution_order == ["dcf", "cond", "bayes", "size"]
    assert res.data_available_cutoff == "2025-10-25"
    assert res.pipeline_hash
    # Verify DCF upside is not conflated with Bayesian prior win probability
    assert "implied_win_prob" not in res.steps["dcf"].result.data
    prior = res.steps["cond"].result.data["conditional_probability"]
    assert prior == pytest.approx(0.70)
    posterior = res.steps["bayes"].result.data["posterior"]
    assert posterior > prior
    target_w = res.steps["size"].result.data["target_weights"]["600519.SH"]
    assert 0.0 < target_w <= 0.20


@pytest.mark.asyncio
async def test_pipeline_fail_fast_vs_best_effort():
    service = ResearchEngineService()
    common_steps = [
        PipelineStepSpec(
            step_id="failing_dcf",
            module_id="valuation.dcf.v2",
            inputs={"instrument_id": "600519.SH"},
        ),  # unavailable because service not passed
        PipelineStepSpec(
            step_id="dependent",
            module_id="prob.bayesian_update.v1",
            depends_on=["failing_dcf"],
            inputs={"prior": 0.5, "evidence": []},
        ),
        PipelineStepSpec(
            step_id="independent",
            module_id="prob.bayesian_update.v1",
            inputs={"prior": 0.4, "evidence": [{"name": "e", "likelihood_ratio": 2.0}]},
        ),
    ]

    ff_res = await service.run_pipeline(
        ResearchPipelineSpec(pipeline_id="ff", fail_fast=True, steps=common_steps)
    )
    assert ff_res.status == "failed"
    assert ff_res.steps["failing_dcf"].status == "unavailable"
    assert ff_res.steps["dependent"].status == "skipped"
    assert ff_res.steps["independent"].status == "skipped"

    be_res = await service.run_pipeline(
        ResearchPipelineSpec(pipeline_id="be", fail_fast=False, steps=common_steps)
    )
    assert be_res.status == "partial"
    assert be_res.steps["failing_dcf"].status == "unavailable"
    assert be_res.steps["dependent"].status == "skipped"
    assert be_res.steps["independent"].status == "success"
