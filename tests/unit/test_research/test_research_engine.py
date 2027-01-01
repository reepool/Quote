"""Unit tests for pluggable research engine registry, built-in modules, and API routes."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from api.routers import DOMAIN_ROUTERS, research_engine as engine_router
from api.schemas.research_engine import (
    ResearchEngineModuleRunRequest,
    ResearchPipelineRunRequest,
    ResearchPipelineStepRequest,
)
from research.engine import (
    ModuleCategory,
    ResearchEngineService,
    UnknownResearchModuleError,
    build_default_registry,
)


def test_default_registry_contains_ten_builtin_modules():
    registry = build_default_registry()
    ids = [spec.module_id for spec in registry.list_specs()]
    assert ids == [
        "beta.multi_benchmark.v2",
        "financial_quality.v1",
        "kb.company_profile_annual.v1",
        "market_regime.macro_st_limit.v1",
        "portfolio.position_sizing.v1",
        "prob.bayesian_update.v1",
        "prob.conditional_event.v1",
        "valuation.dcf.v1",
        "valuation.dcf.v2",
        "valuation.relative.v1",
    ]
    decision_ids = [
        spec.module_id for spec in registry.list_specs(category=ModuleCategory.DECISION_LOGIC)
    ]
    assert decision_ids == [
        "portfolio.position_sizing.v1",
        "prob.bayesian_update.v1",
        "prob.conditional_event.v1",
    ]
    valuation_ids = [
        spec.module_id for spec in registry.list_specs(category=ModuleCategory.VALUATION_MODEL)
    ]
    assert valuation_ids == ["valuation.dcf.v1", "valuation.dcf.v2", "valuation.relative.v1"]

    schema = registry.get_schema("valuation.dcf.v1")
    assert "input_schema" in schema
    assert "config_schema" in schema
    assert "output_schema" in schema

    with pytest.raises(UnknownResearchModuleError):
        registry.get_schema("does.not.exist.v1")


def test_research_engine_router_mounted_via_domain_routers():
    assert engine_router.router in DOMAIN_ROUTERS


@pytest.mark.asyncio
async def test_engine_service_executes_builtin_modules():
    service = ResearchEngineService()

    fake_beta_svc = SimpleNamespace(
        get_research_beta=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "items": [{"status": "success", "beta": 0.85}],
            }
        )
    )
    beta_result = await service.run_module(
        "beta.multi_benchmark.v2",
        inputs={"instrument_id": "600519.SH"},
        config={"benchmark_family": "market_default", "adjustment_method": "blume"},
        as_of_date="2026-05-01",
        services={"company_and_analytics_read_service": fake_beta_svc},
    )
    assert beta_result.status == "success"
    assert beta_result.data["items"][0]["beta"] == pytest.approx(0.85)
    assert beta_result.input_hash
    assert beta_result.parameter_hash
    assert beta_result.data_available_cutoff == "2026-05-01"

    fake_adapter = SimpleNamespace(
        get_profile_context=lambda instrument_id, as_of_date, include_evidence=True: {
            "status": "ready",
            "instrument_id": instrument_id,
            "data_available_cutoff": as_of_date,
            "warnings": [],
            "source_lineage": {"work_id": "w1"},
        }
    )
    kb_result = await service.run_module(
        "kb.company_profile_annual.v1",
        inputs={"instrument_id": "600519.SH"},
        as_of_date="2026-05-01",
        services={"company_profile_adapter": fake_adapter},
    )
    assert kb_result.status == "success"
    assert kb_result.readiness.ready is True

    fake_dcf_svc = SimpleNamespace(
        get_research_dcf_v2_valuation=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "status": "success",
                "calc_version": "professional_dcf.v2",
                "input_hash": "ih2",
                "parameter_hash": "ph2",
                "readiness": {"level": "production_ready", "blockers": []},
                "warnings": [],
            }
        ),
        get_research_financial_quality=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "status": "success",
                "data_available_cutoff": "2026-03-30",
                "red_flags": [],
            }
        ),
    )
    dcf_v2_res = await service.run_module(
        "valuation.dcf.v2",
        inputs={"instrument_id": "600519.SH"},
        as_of_date="2026-05-01",
        services={"dcf_orchestration_service": fake_dcf_svc},
    )
    assert dcf_v2_res.status == "success"
    assert dcf_v2_res.data["calc_version"] == "professional_dcf.v2"

    fq_res = await service.run_module(
        "financial_quality.v1",
        inputs={"instrument_id": "600519.SH"},
        as_of_date="2026-05-01",
        services={"dcf_orchestration_service": fake_dcf_svc},
    )
    assert fq_res.status == "success"


@pytest.mark.asyncio
async def test_engine_api_routes_list_schema_and_404(monkeypatch):
    listing = await engine_router.list_research_engine_modules()
    assert listing.count == 10

    schema = await engine_router.get_research_engine_module_schema("beta.multi_benchmark.v2")
    assert schema.module_id == "beta.multi_benchmark.v2"

    with pytest.raises(HTTPException) as exc_info:
        await engine_router.get_research_engine_module_schema("unknown.module.v9")
    assert exc_info.value.status_code == 404

    called_dm = False

    def _fail_dm():
        nonlocal called_dm
        called_dm = True
        raise AssertionError("get_data_manager should not be called for unknown module_id")

    monkeypatch.setattr(engine_router, "get_data_manager", _fail_dm)
    with pytest.raises(HTTPException) as run_exc:
        await engine_router.run_research_engine_module(
            "unknown.module.v9",
            ResearchEngineModuleRunRequest(inputs={"instrument_id": "600519.SH"}),
        )
    assert run_exc.value.status_code == 404
    assert called_dm is False

    with pytest.raises(HTTPException) as pipe_404:
        await engine_router.run_research_engine_pipeline(
            ResearchPipelineRunRequest(
                steps=[
                    ResearchPipelineStepRequest(
                        step_id="bad", module_id="unknown.module.v9"
                    )
                ]
            )
        )
    assert pipe_404.value.status_code == 404
    assert called_dm is False

    monkeypatch.setattr(engine_router, "get_data_manager", lambda: SimpleNamespace())
    pipe_ok = await engine_router.run_research_engine_pipeline(
        ResearchPipelineRunRequest(
            pipeline_id="api_smoke",
            as_of_date="2026-05-01",
            steps=[
                ResearchPipelineStepRequest(
                    step_id="bayes",
                    module_id="prob.bayesian_update.v1",
                    inputs={
                        "prior": 0.4,
                        "evidence": [{"name": "signal", "likelihood_ratio": 2.5}],
                    },
                )
            ],
        )
    )
    assert pipe_ok.status == "success"
    assert pipe_ok.execution_order == ["bayes"]
    assert pipe_ok.steps["bayes"]["result"]["data"]["posterior"] == pytest.approx(
        (0.4 * 2.5) / (0.4 * 2.5 + 0.6), abs=1e-6
    )
