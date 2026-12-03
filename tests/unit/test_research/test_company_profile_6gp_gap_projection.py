"""Source questions close by bound model judgment, never by same-element presence."""
import asyncio
import json
from copy import deepcopy

import httpx
import pytest
from fastapi import FastAPI

from api.company_profile_routes import annual_profile_reader, router
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileResearchWriter
from research.company_profile.workpaper import (
    SOURCE_REQUEST_CONTEXT_FLAG, WorkpaperUseReview,
)
from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan, workpaper_gap_hash
from research.company_profile.workpaper_review import workpaper_hash
from tests.unit.test_research.test_company_profile_6gp_source_requests import (
    facts, identity, invoke, request, seed,
)
from tests.unit.test_research.test_company_profile_enrichment import bootstrap


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("gap projection tests must never use the network")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def record_with(template, work_id, paper, current):
    execution = template.execution.model_copy(update={"input_identity":
        template.execution.input_identity.model_copy(update={"processing_identity": current})})
    return template.model_copy(update={"work_id": work_id, "workpaper": paper, "execution": execution})


def prepare(tmp_path, *, status="resolved", extra=False):
    _, template = bootstrap(tmp_path / "seed")
    paper, packet = seed()
    current = identity(paper)
    parent, _, _ = invoke(paper, packet, [{"reviewed_fact_ids": list(facts(paper)), "findings": [],
        "source_requests": [{**request("公司主要经营什么业务？"), "element": "business_structure"}]}], current)
    writer = CompanyProfileResearchWriter(tmp_path / "output")
    writer.persist(record_with(template, "parent", parent, current))
    source = parent.quality_review.source_requests[0]
    plan = WorkpaperEnrichmentPlan(request_id="supplement-once", base_work_id="parent",
        base_workpaper_sha256=workpaper_hash(parent), report=paper.report,
        targets=[{"element": source.element, "question": source.question}])
    child_identity = {**current, "workpaper_enrichment": plan.model_dump(mode="json"),
        SOURCE_REQUEST_CONTEXT_FLAG: {"parent_work_id": "parent", "parent_workpaper_sha256": workpaper_hash(parent),
            "report": paper.report.model_dump(mode="json"), "requests": [source.model_dump(mode="json")]}}
    outcome = {"request_id": source.request_id, "status": status,
        "supporting_fact_ids": [] if status == "unresolved" else ["main"], "reason": "当前原文支持主营说明。"}
    if status == "partial":
        outcome["remaining_question"] = "还需核实另一个经营角色。"
    reply = {"reviewed_fact_ids": list(facts(paper)), "findings": [], "source_request_outcomes": [outcome]}
    if extra:
        reply["source_requests"] = [{**request("是否另有特色经营机制？"), "element": "company_features", "priority": "supplementary"}]
    child, _, _ = invoke(paper, packet, [reply], child_identity)
    record = record_with(template, "child", child, child_identity)
    return writer, parent, record, source


def source_gap(profile, request_id):
    return next(g for g in profile["information_gaps"] if g.get("source_request_id") == request_id)


@pytest.mark.parametrize("status", ["resolved", "partial", "unresolved"])
def test_source_outcome_closes_only_original_question_and_survives_all_reads(tmp_path, status):
    writer, parent, child, source = prepare(tmp_path, status=status)
    writer.persist(child)
    reader = CompanyProfileReadService(tmp_path / "output")
    profile = reader.research_profile("600000.SH")
    gap = source_gap(profile, source.request_id)
    assert gap["active"] is (status != "resolved")
    assert gap["gap_resolution"]["status"] == status
    assert gap["gap_resolution"]["remaining_questions"] == (["还需核实另一个经营角色。"] if status == "partial" else [])
    assert any(g["element"] != "business_structure" for g in profile["information_gaps"])
    suggestion = next(s for s in profile["suggested_acquisitions"] if s.get("source_request_id") == source.request_id)
    assert suggestion["active"] is (status != "resolved")
    assert profile == CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    reader.export(["600000.SH"], export_directory=tmp_path / "export")
    assert json.loads((tmp_path / "export/annual_profiles.json").read_text())["profiles"] == [profile]
    assert "模型源审判定" in (tmp_path / "export/annual_profiles.md").read_text()


@pytest.mark.parametrize("fault", ["changed_content", "wrong_origin_hash", "wrong_report", "different_question", "unknown_call", "no_outcome"])
def test_same_element_or_new_fact_cannot_fake_source_request_resolution(tmp_path, fault):
    writer, parent, child, source = prepare(tmp_path)
    paper = child.workpaper
    current = deepcopy(child.execution.input_identity.processing_identity)
    if fault == "changed_content":
        raw = paper.model_dump(mode="json")
        raw["elements"]["business_structure"]["facts"][0]["text"] += "本报告披露。"
        paper = type(paper).model_validate(raw)
    elif fault == "wrong_origin_hash":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["parent_workpaper_sha256"] = "0" * 64
    elif fault == "wrong_report":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["report"]["document_version"] = "different"
    elif fault == "different_question":
        current["workpaper_enrichment"]["targets"][0]["question"] = "不是原请求的问题。"
    elif fault == "unknown_call":
        q = paper.quality_review
        paper = paper.model_copy(update={"quality_review": q.model_copy(update={"source_request_outcomes": (
            q.source_request_outcomes[0].model_copy(update={"judgment_request_id": "unknown"}),)})})
    else:
        paper = paper.model_copy(update={"quality_review": paper.quality_review.model_copy(update={"source_request_outcomes": ()})})
    writer.persist(record_with(child, "child", paper, current))
    profile = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    assert source_gap(profile, source.request_id).get("active", True) is True
    assert any(f["reading_work_id"] == "child" and f["fact"] is not None for f in profile["facts"])


def test_model_outcome_does_not_override_an_independent_unresolved_decision(tmp_path):
    writer, parent, child, source = prepare(tmp_path)
    before = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    gap = source_gap(before, source.request_id)
    review = WorkpaperUseReview.model_validate({"report": parent.report.model_dump(mode="json"),
        "reviewer": "controlled independent reviewer", "reference": "controlled-source-review", "reference_sha256": "a" * 64,
        "decisions": [], "gap_decisions": [{"parent_report": parent.report.model_dump(mode="json"),
            "parent_work_id": "parent", "parent_workpaper_sha256": workpaper_hash(parent),
            "parent_gap_sha256": workpaper_gap_hash(gap), "status": "unresolved", "reason": "独立核查仍未确认。"}]})
    writer.persist(child.model_copy(update={"workpaper": child.workpaper.model_copy(update={"use_review": review})}))
    profile = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    assert source_gap(profile, source.request_id)["active"] is True
    assert source_gap(profile, source.request_id)["gap_resolution"]["reviewer"] == review.reviewer


def test_new_optional_suggestion_remains_visible_outside_enrichment_target(tmp_path):
    writer, parent, child, source = prepare(tmp_path, extra=True)
    writer.persist(child)
    profile = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    assert any(g["element"] == "company_features" and g.get("source_request_id") for g in profile["information_gaps"])
    assert source_gap(profile, source.request_id)["active"] is False
    assert profile["readings"][-1]["source_acquisition"]["requests"]


@pytest.mark.asyncio
async def test_source_gap_API_is_read_only_and_retains_current_status(tmp_path):
    writer, parent, child, source = prepare(tmp_path)
    writer.persist(child)
    reader = CompanyProfileReadService(tmp_path / "output")
    before = {p: p.read_bytes() for p in reader.namespace_root.glob("*.json")}
    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    app.dependency_overrides[annual_profile_reader] = lambda: reader
    loop = asyncio.get_running_loop()
    def pulse(): loop.call_later(0.02, pulse)
    loop.call_later(0.02, pulse)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline") as client:
        response = await client.get("/api/v1/research/company/600000.SH/annual-profile")
        assert response.status_code == 200
        assert source_gap(response.json(), source.request_id)["active"] is False
    assert before == {p: p.read_bytes() for p in reader.namespace_root.glob("*.json")}
