"""HH: actual owner/transport wiring, retained HG sources, zero supplier calls."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import gzip
import hashlib
import json
import os
from pathlib import Path
import tarfile
import subprocess
import sys
from types import ModuleType

import pytest

from research.company_profile import task_entry, workpaper_llm as llm
from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
from research.company_profile.workpaper import SUBJECT_SCOPE_DESCRIPTION, workpaper_elements
from research.company_profile.workpaper_review import review_workpaper
from research.company_profile.workpaper_sections import SectionPacket
from research.company_profile.workpaper_semantic_policy import (
    SEMANTIC_BOUNDARY_FLAG as FLAG, SEMANTIC_BOUNDARY_POLICY as POLICY,
    SEMANTIC_BOUNDARY_INSTRUCTIONS as GUIDE, COMPLEMENTARY_READING_INSTRUCTIONS as COMPLEMENT,
    PRIOR_READING_SCOPES_FLAG as SCOPES, resolve_semantic_boundary_policy,
)
from tests.unit.test_research import test_company_profile_6gk_dual_pool_plan as gk
from tests.unit.test_research import test_company_profile_6hg_saved_selection as hg
from tests.unit.test_research import test_company_profile_v19_focused_review as v19
from tests.unit.test_research import test_company_profile_6gl_earning_consideration as gl
from tests.unit.test_research.test_company_profile_configured_task import plan_for

HG = Path(__file__).resolve().parents[3] / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-original-eleven-research-delivery-20261208"


@pytest.fixture(scope="module")
def original():
    return hg.original.__wrapped__()


def proof(name, value):
    if target := os.environ.get("QUOTE_HH_B1_PROOF"):
        path = Path(target)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = json.loads(path.read_text()) if path.exists() else {}
        data[name] = value
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


@pytest.fixture
def bound(tmp_path, original, monkeypatch):
    value = hg.bound.__wrapped__(tmp_path, original)
    for profile in value["config"].profiles.values():
        monkeypatch.setenv(profile.api_key_env, "offline-test-only")
    return value


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def deny(*args, **kwargs):
        raise AssertionError("HH B1 forbids supplier/network calls")
    monkeypatch.setattr("socket.getaddrinfo", deny)
    monkeypatch.setattr("socket.socket.connect", deny)
    monkeypatch.setattr("socket.create_connection", deny)
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-test-only")


def check_wire(payload, *, supplemental=False):
    messages = "\n".join(m["content"] for m in payload["messages"])
    data = {}
    decoder = json.JSONDecoder()
    schemas = []
    for message in payload["messages"]:
        content = message["content"]
        for at, char in enumerate(content):
            if char != "{":
                continue
            try:
                value, _ = decoder.raw_decode(content[at:])
            except ValueError:
                continue
            if isinstance(value, dict) and ("$defs" in value or "properties" in value):
                schemas.append(value)
            if message["role"] == "user" and isinstance(value, dict) and (
                "report" in value or FLAG in value):
                data.update(value)
    assert data[FLAG] == POLICY and messages.count(GUIDE) == 1
    # The actual wire schema, including compact prompt schemas, must agree too.
    for schema in schemas:
        encoded = json.dumps(schema, ensure_ascii=False)
        assert "or industry row. unclear" not in encoded
        if '"subject_scope":' in encoded:
            assert "never external industry-wide totals" in encoded
    if supplemental:
        assert messages.count(COMPLEMENT) == 1
        assert data["targeted_reading"]["prior_reading_scopes"]
    if os.environ.get("QUOTE_HH_B1_PROOF"):
        descriptions = set()
        def subjects(node):
            if isinstance(node, dict):
                subject = node.get("properties", {}).get("subject_scope")
                if isinstance(subject, dict) and subject.get("description"):
                    descriptions.add(subject["description"])
                for value in node.values():
                    subjects(value)
            elif isinstance(node, list):
                for value in node:
                    subjects(value)
        subjects(schemas)
        if payload.get("response_format"):
            subjects(payload["response_format"])
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        proof("wire:" + os.environ.get("PYTEST_CURRENT_TEST", "unknown") + ":" + digest, {
            "actual_payload_sha256": digest, "model": payload["model"], FLAG: data[FLAG],
            "source_text_sha256": hashlib.sha256(data["source_text"].encode()).hexdigest() if data.get("source_text") else None,
            "schema_subject_descriptions": sorted(descriptions),
            "boundary_instruction_occurrences": messages.count(GUIDE),
            "complementary_instruction_occurrences": messages.count(COMPLEMENT),
            "targeted_reading": data.get("targeted_reading"),
            "supplier_http": 0, "model_responses": 0,
            "note": "Lowest transport replaced; any responses elsewhere in this test are controlled fixtures."})
    return data


@pytest.mark.parametrize("guide", [None, llm.EARNING_FIRST_SECTION_GUIDE_VERSION])
def test_omission_matches_starting_head_five_actual_payloads(monkeypatch, guide):
    _, _, current = gl.exercise(guide)
    def baseline(name):
        filename = "research/company_profile/" + name + ".py"
        code = subprocess.check_output(["git", "show", "HEAD:" + filename], text=True)
        module = ModuleType("research.company_profile._hh_baseline_" + name)
        module.__package__ = "research.company_profile"
        monkeypatch.setitem(sys.modules, module.__name__, module)
        exec(compile(code, filename, "exec"), module.__dict__)
        return module
    old_llm, old_review = baseline("workpaper_llm"), baseline("workpaper_review")
    monkeypatch.setattr(gl, "llm", old_llm)
    monkeypatch.setattr(gl, "review_workpaper", old_review.review_workpaper)
    _, _, previous = gl.exercise(guide)
    assert [r["payload"] for r in current] == [r["payload"] for r in previous]
    proof("starting_head_compatibility:" + str(guide), {"all_five_actual_payloads_equal": True,
        "omitted_policy": True, "hashes": [hashlib.sha256(json.dumps(r["payload"],
        sort_keys=True, ensure_ascii=False).encode()).hexdigest() for r in current],
        "old_subject_schema_description": SUBJECT_SCOPE_DESCRIPTION})


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_omitted_and_null_keep_serialization_hash_and_identity(version, tmp_path):
    raw = plan_for(tmp_path) if version == "v1" else gk.route_plan(tmp_path, gk.dual_config())
    before = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw)).model_dump(mode="json")
    raw[FLAG] = None
    after = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw)).model_dump(mode="json")
    assert FLAG not in before and before == after
    assert hashlib.sha256(json.dumps(before, sort_keys=True).encode()).digest() == hashlib.sha256(json.dumps(after, sort_keys=True).encode()).digest()
    assert llm.workpaper_processing_identity() == llm.workpaper_processing_identity(semantic_boundary_policy=None)
    raw[FLAG] = POLICY
    if version == "v1":
        with pytest.raises(ValueError, match="explicit v2"):
            task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
    else:
        assert task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw)).model_dump(mode="json")[FLAG] == POLICY


def test_configured_two_stage_saved_review_inherits_policy_through_own_final(tmp_path, monkeypatch):
    route_plan, save, client = gk.route_plan, gk.save, gk._client
    captured = []
    def plan(*args):
        return {**route_plan(*args), FLAG: POLICY}
    def persisted(root, value):
        value = deepcopy(value)
        if value["action"] == "review_batch":
            value.pop(FLAG)  # Inherit the saved first-read policy after disk reload.
        return save(root, value)
    def observe(wire, *args, **kwargs):
        if not getattr(wire, "hh_observed", False):
            send = wire.send
            async def captured_send(url, headers, payload, timeout_seconds):
                captured.append(check_wire(payload))
                return await send(url, headers, payload, timeout_seconds)
            wire.send = captured_send
            wire.hh_observed = True
        return client(wire, *args, **kwargs)
    monkeypatch.setattr(gk, "route_plan", plan)
    monkeypatch.setattr(gk, "save", persisted)
    monkeypatch.setattr(gk, "_client", observe)
    gk.test_original_service_two_stages_routes_repair_final_and_fresh_delivery(tmp_path, monkeypatch)
    assert len(captured) == 5  # selection/extraction/review/repair/own-final
    assert captured[1]["source_text"] == captured[2]["source_text"] == captured[3]["source_text"] == captured[4]["source_text"]
    current = CompanyProfileReadService(tmp_path / "output")._latest_by_instrument()["600000.SH"]
    assert _record_processing_identity(current)[FLAG] == POLICY
    reader = CompanyProfileReadService(tmp_path / "output")
    supplemental = route_plan(tmp_path, gk.dual_config())
    supplemental.update(run_id="hh-enrich-plan", action="enrich", enrichment_plan=reader.plan_enrichment(
        "600000.SH", request_id="hh-next-question", targets=[{
            "element": "revenue_model", "question": "具体服务对价还有哪些来源限定？"}])["enrichment_plan"])
    supplemental["document_versions"] = {"600000.SH": current.report.document_version}
    parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(supplemental))
    assert task_entry.task_semantic_boundary_policy(parsed, tmp_path / "output") == POLICY


def test_focused_shards_macro_repair_and_final_receive_same_policy(monkeypatch):
    identity, build = v19._v19_identity, v19._build_provider
    captured = []
    monkeypatch.setattr(v19, "_v19_identity", lambda **kw: {**identity(**kw), FLAG: POLICY})
    def provider(config, wire, **kwargs):
        send = wire.send
        async def observed(url, headers, payload, timeout_seconds):
            captured.append(check_wire(payload))
            return await send(url, headers, payload, timeout_seconds)
        wire.send = observed
        return build(config, wire, **kwargs)
    monkeypatch.setattr(v19, "_build_provider", provider)
    v19.test_v19_sharded_review_prefix_reuse_rebind_and_downstream_projection()
    assert len(captured) == 5  # 2 shards + macro + repair + final


def test_source_gap_uses_parent_scopes_and_new_selection_under_same_run(bound, monkeypatch):
    bound["plan"][FLAG] = POLICY
    wire_client = hg.wire_client
    captured = []
    def observe(patch, wire):
        send = wire.send
        async def observed(url, headers, payload, timeout_seconds):
            data = hg.body(payload)
            captured.append(check_wire(payload, supplemental=bool(data.get("targeted_reading"))))
            return await send(url, headers, payload, timeout_seconds)
        wire.send = observed
        wire_client(patch, wire)
    monkeypatch.setattr(hg, "wire_client", observe)
    hg.test_approved_run_source_gap_enrich_has_fresh_navigation_and_no_consumed_resume(bound, monkeypatch)
    navigation = next(row for row in captured if "sections" in row)
    initial = captured[0]["reading_scope"]
    assert any(r["reading_scope"] == initial for r in navigation["targeted_reading"]["prior_reading_scopes"])
    assert len(captured) == 7


def test_retained_stages_cannot_silently_upgrade_old_contract():
    assert resolve_semantic_boundary_policy(None, POLICY, retained=True) == POLICY
    assert resolve_semantic_boundary_policy(POLICY, None) == POLICY  # fresh review may opt in
    with pytest.raises(ValueError, match="original contract"):
        resolve_semantic_boundary_policy(POLICY, None, retained=True)
    with pytest.raises(ValueError, match="unsupported"):
        resolve_semantic_boundary_policy("unknown")


def test_http_template_persists_explicit_v2_selection_without_sending(tmp_path):
    from research.company_profile.http_tasks import CompanyProfileHttpTasks, CompanyProfileHttpTaskRequest
    from tests.unit.test_research.test_company_profile_http_tasks import policy_for

    raw = policy_for(tmp_path).model_dump(mode="json")
    raw["template"] = {**gk.route_plan(tmp_path, gk.dual_config()), FLAG: POLICY}
    service = object.__new__(CompanyProfileHttpTasks)
    service.policy = type(policy_for(tmp_path)).model_validate_json(json.dumps(raw))
    service.reader = CompanyProfileReadService(tmp_path / "output")
    request = CompanyProfileHttpTaskRequest.model_validate_json(json.dumps({
        "request_id": "hh-http-plan", "action": "first_read", "instrument_ids": ["600000.SH"]}))
    plan = service._plan(request, "hh-http-task")
    reloaded = task_entry.CompanyProfileTaskPlan.model_validate_json(plan.model_dump_json())
    assert reloaded.workpaper_semantic_boundary_policy == POLICY
    proof("http-plan", {"policy": reloaded.workpaper_semantic_boundary_policy,
        "saved_reload_equal": reloaded == plan, "supplier_http": 0, "submitted_tasks": 0})


@pytest.mark.parametrize("fault", ["number", "evidence"])
def test_new_guidance_keeps_source_guards_and_own_final(monkeypatch, fault):
    original_identity = gl.identity
    monkeypatch.setattr(gl, "identity", lambda guide=None: {**original_identity(guide), FLAG: POLICY})
    gl.test_v7_does_not_promote_bad_source_or_typed_repair(fault)


class Captured(BaseException):
    """Stop at the lowest transport without generating any model response."""


@pytest.mark.parametrize("stock", ["002797.SZ", "603197.SH"])
def test_real_hg_drafts_reach_new_source_review_wire_without_answers(stock):
    from utils.llm.transport import TransportResponse
    from utils.llm.testing import ScriptedTransport

    finding_path = HG / "a-audits" / ("002797-scope-use-limit.json" if stock == "002797.SZ" else "603197-industry-use-limit.json")
    finding = json.loads(finding_path.read_text())
    record = CompanyProfileReadService(HG / "delivery")._latest_by_instrument(
        work_id=finding["reading_work_id"], include_enrichments=True)[stock]
    target_ids = {f["fact_id"] for f in finding["facts"]}
    # Real saved HG packets exceed the small priced fixture's synthetic 120k
    # context. Reuse the existing routed workpaper fixture; no production limits change.
    transport = ScriptedTransport([])
    provider, client, _ = v19._build_provider(gk.dual_config(), transport)
    provider.offline_only = True
    captured, seen = [], set()
    async def stop(url, headers, payload, timeout_seconds):
        data = check_wire(payload)
        captured.append(data)
        facts = [f for element in data["draft"]["elements"].values() for f in element["facts"]]
        seen.update(f["fact_id"] for f in facts)
        if target_ids <= seen:
            raise Captured
        response = {"reviewed_fact_ids": [f["fact_id"] for f in facts], "findings": []}
        return TransportResponse(status_code=200, data={"model": payload["model"], "choices": [{
            "message": {"content": json.dumps(response)}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})
    transport.send = stop
    identity = {**_record_processing_identity(record), "execution_mode": "offline_fake",
        "quality_review_profile": "workpaper_review", "repair_profile": "semantic_extraction", FLAG: POLICY}
    paper = record.workpaper.model_copy(update={"quality_review": None, "use_review": None})
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    try:
        try:
            result, _ = review_workpaper(paper, packet=packet, provider=provider, work_id="hh-source-capture", identity=identity)
        except Captured:
            result = None
        if result is not None:
            raise AssertionError(json.dumps({"target_ids": sorted(target_ids), "seen_ids": sorted(seen),
                "controlled_sends": len(captured), "error": result.quality_review.error,
                "failure": result.quality_review.execution_failure.model_dump(mode="json")
                    if result.quality_review.execution_failure else None}, ensure_ascii=False))
        assert target_ids <= seen
        for data in captured:
            text = data["source_text"]
            evidence = tuple(e for e in paper.evidence if "[[" + e.evidence_id + "]]" in text)
            assert evidence and text == SectionPacket(report=paper.report,
                reading_scope=paper.reading_scope, evidence=evidence,
                transcription_version=paper.reading_scope.transcription_version).model_text()
        proof("HG-issue-source:" + stock, {"reading_work_id": record.work_id,
            "exposed_original_fact_ids": sorted(target_ids), "controlled_transport_sends": len(captured),
            "controlled_replies": len(captured) - 1, "supplier_http": 0, "supplier_responses": 0,
            "original_facts_unchanged": all(f.model_dump(mode="json") == next(x.model_dump(mode="json")
                for e in workpaper_elements(record.workpaper).values() for x in e.facts if x.fact_id == f.fact_id)
                for e in workpaper_elements(paper).values() for f in e.facts)})
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("stock", ["000090.SZ", "600919.SH"])
def test_real_hg_prior_scopes_and_native_headings_reach_targeted_selection(stock):
    from tests.unit.test_research.test_company_profile_review_failures import gateway

    index = json.loads((HG / "execution/original-evidence-index.json").read_text())
    archive = Path(index["archive"])
    if not archive.is_file():
        archive = HG / "execution" / archive.name
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == index["sha256"]
    with tarfile.open(archive) as saved:
        seal = json.load(saved.extractfile("runtime/seal.json"))
    native = seal["native"][stock]
    path = Path(native["artifact_path"])
    assert hashlib.sha256(path.read_bytes()).hexdigest() == native["artifact_sha256"]
    with gzip.open(path, "rt") as source:
        pages = json.load(source)["pages"]
    reader = CompanyProfileReadService(HG / "delivery")
    profile = reader.research_profile(stock)
    record = reader._latest_by_instrument(include_enrichments=True)[stock]
    plan = reader.plan_enrichment(stock, request_id="hh-complementary-capture", targets=[{
        "element": "revenue_model", "question": "主要业务收入具体由何种交付、服务或收益形成？"}])["enrichment_plan"]
    identity = {**_record_processing_identity(record), "execution_mode": "offline_fake", FLAG: POLICY,
        "workpaper_enrichment": plan, SCOPES: [
            {key: r[key] for key in ("work_id", "workpaper_sha256", "reading_scope")}
            for r in profile["readings"] if not r.get("superseded_by_review_work_id")]}
    # A fresh targeted read, not a replay of any consumed extraction/navigation stage.
    identity.pop("workpaper_extraction_resume_hash", None)
    provider, _, transport, client, _ = gateway([])
    captured = []
    async def stop(url, headers, payload, timeout_seconds):
        captured.append(check_wire(payload, supplemental=True))
        raise Captured
    transport.send = stop
    try:
        with pytest.raises(Captured):
            llm.run_workpaper(report=record.report, pages=pages, processing_identity=identity,
                provider=provider, work_id="hh-navigation-capture")
        data = captured[0]
        assert data["sections"] and data["targeted_reading"]["prior_reading_scopes"] == identity[SCOPES]
        assert "source_text" not in data and "draft" not in data  # no old answers in navigation
        proof("HG-complementary-source:" + stock, {"native_sha256": native["artifact_sha256"],
            "source_document_sha256": record.report.document_version,
            "prior_reading_scopes": identity[SCOPES], "heading_rows": len(data["sections"]),
            "supplier_http": 0, "model_responses": 0, "selection_result": "not_generated"})
    finally:
        asyncio.run(client.close())
