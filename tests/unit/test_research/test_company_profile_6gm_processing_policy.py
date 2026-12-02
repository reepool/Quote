"""6.GM ordinary plans through the real owners; only the wire is controlled."""
import asyncio
import hashlib
import json
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from shutil import copyfile
from unittest.mock import Mock

import httpx
import pytest

from research.business_profile_async_production import (
    ensure_business_profile_storage_ready,
)
from research.business_profile_production_operations import (
    BusinessProfileAnnouncementFrontierRepository,
)
from research.company_profile import http_tasks, task_entry
from research.company_profile.http_tasks import (
    CompanyProfileHttpTaskPolicy,
    CompanyProfileHttpTasks,
)
from research.company_profile.reads import (
    CompanyProfileReadService,
    _record_processing_identity,
)
from research.company_profile.workpaper import ELEMENT_LABELS
from research.company_profile.workpaper_llm import (
    EARNING_CONSIDERATION_SECTION_GUIDE_VERSION as V7,
)
from research.company_profile.workpaper_llm import (
    EARNING_FIRST_SECTION_GUIDE_VERSION as V6,
)
from research.company_profile.workpaper_llm import (
    EVIDENCE_REVIEW_SECTION_GUIDE_VERSION as V8,
)
from research.company_profile.workpaper_llm import (
    SECTION_GUIDE_VERSION as V4,
)
from research.storage import ResearchStorageManager
from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_business_profile_production_operations import (
    _announcement,
)
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import (
    dual_config,
    route_plan,
)
from tests.unit.test_research.test_company_profile_configured_task import plan_for, save
from tests.unit.test_research.test_company_profile_http_tasks import (
    AUTH,
    URL,
    terminal,
    test_app,
)
from tests.unit.test_research.test_company_profile_operations import (
    _OfficialAssetAccess,
)
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _client
from utils.config_manager import ResearchConfig, ResearchStorageConfig
from utils.llm.testing import ScriptedTransport


@pytest.fixture(autouse=True)
async def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GM B1 forbids real network/model calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    # Restricted sandboxes can suppress thread-to-loop socket wakeups. A local
    # timer keeps ordinary ASGI sync dependencies responsive without replacing them.
    async def pulse():
        while True:
            await asyncio.sleep(0.01)
    timer = asyncio.create_task(pulse())
    try:
        yield
    finally:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)


@pytest.fixture(scope="module")
def storage_template(tmp_path_factory):
    # Initialize the real schema once; each case copies this unused frontier.
    root = tmp_path_factory.mktemp("6gm-storage")
    db = str(root / "research.db")
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(root / "quotes.db"), attach_quotes_db=False)))
    ensure_business_profile_storage_ready(storage)
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        record=_announcement("recovery-report", "公司2025年年度报告", published_at="2026-04-01T16:00:00+00:00"))
    return storage


def material(root, monkeypatch, guide, storage_template, *, accept_final=True, legacy=False):
    root.mkdir(parents=True, exist_ok=True)
    config = dual_config()
    plan = route_plan(root, config)
    plan["budget"].update(seconds=3000, tokens=1000000, physical_requests=6,
        recoveries=3, max_per_logical_request=3, priced_cost_cny="5")
    if guide is not None:
        plan["section_guide_version"] = guide
    if legacy:
        plan["schema_version"] = "company_profile_task_plan.v1"
        for role, logical in (("extract", "semantic_extraction"), ("review", "workpaper_review")):
            profile = config.profiles[logical + "__0"]
            plan[role] = {"name": profile.name, "model": profile.model,
                "host": "source-0.example", "attempt_seconds": 420}
        plan["budget"].pop("max_per_logical_request")
    pdf = root / "annual.pdf"
    content = _pdf_bytes(["1. Business", ("Company provides loans and settlement services. "
        "Customers pay interest on loans and fees for settlement services. Revenue 100.00 CNY. "
        f"Controlled case {root.name}.")])
    pdf.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    plan["document_versions"]["600000.SH"] = digest
    access = _OfficialAssetAccess(pdf_path=pdf, digest=digest, announcement_id="recovery-report")
    fixed = {"fact_id": "revenue", "text": "Revenue 100.00 CNY.",
        "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["source-0002"],
        "metrics": [{"name": "Revenue", "raw_value": "100.00", "value": "100.00", "unit": "CNY",
            "currency": "CNY", "subject_scope": "consolidated_group", "period": "2025"}]}

    class Wire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            body = json.loads(payload["messages"][-1]["content"])
            count = len(self.calls)
            if count == 0:
                assert body["section_guide_version"] == (V4 if legacy else guide or V6)
                selected = max(body["sections"], key=lambda row: row[3])[0]
                reply = {"selected_section_ids": [selected], "rationale": "Read business source.",
                    "deferred": [], "stop_reason": "Bounded reading."}
            elif count == 1:
                assert "Customers pay interest" in body["source_text"]
                elements = {name: {"status": "unclear", "facts": [], "narrative_facts": [],
                    "limitations": ["Not located in selected source."]} for name in ELEMENT_LABELS}
                for element, fid, text in (
                    ("business_structure", "main", "Company provides loans and settlement services."),
                    ("products_services", "products", "Loans and settlement services."),
                    ("revenue_model", "earning", "Customers pay interest on loans and fees for settlement services."),
                ):
                    elements[element] = {"status": "observed", "facts": [], "limitations": [],
                        "narrative_facts": [{**fixed, "fact_id": fid, "text": text, "metrics": []}]}
                bad = deepcopy(fixed)
                bad["text"] = "Net profit 100.00 CNY."
                bad["metrics"][0]["name"] = "Net profit"
                elements["scale_and_mix"] = {"status": "observed", "facts": [bad],
                    "narrative_facts": [], "limitations": []}
                if legacy:
                    for element in elements.values():
                        element["facts"] += element.pop("narrative_facts")
                reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
            elif count == 2:
                reply = {"reviewed_fact_ids": ["main", "products", "earning", "revenue"],
                    "findings": [{"finding_id": "income-label", "element": "scale_and_mix",
                        "severity": "material", "issue_type": "wrong_column", "action": "correct",
                        "affected_fact_id": "revenue", "evidence_ids": ["source-0002"],
                        "explanation": "The source calls this Revenue."}]}
            elif count == 3:
                reply = {"repaired_facts": [fixed]}
            else:
                assert count == 4
                reply = {"checked_fact_ids": ["revenue"], "checks": [{"fact_id": "revenue",
                    "accepted": accept_final, "evidence_ids": ["source-0002"],
                    "explanation": "Independent final decision against the source."}]}
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    wire, identities = Wire([]), []
    def factory(configuration, *, physical_budget):
        return _client(wire, physical_budget, configuration)
    monkeypatch.setattr(task_entry, "LlmClient", factory)
    original = task_entry.execute_published_task
    async def observed(**kwargs):
        identities.append(deepcopy(kwargs["processing_identity"]))
        return await original(**kwargs)
    monkeypatch.setattr(task_entry, "execute_published_task", observed)
    db = str(root / "research.db")
    copyfile(storage_template.db_path, db)
    storage = type(storage_template)(replace(storage_template.research_config, storage=replace(
        storage_template.research_config.storage, db_path=db, financials_db_path=db,
        valuation_db_path=db, interests_db_path=db, quotes_db_path=str(root / "quotes.db"))))
    # The copied schema has completed the actual readiness owner above. Its
    # existing readiness receipt avoids re-migrating unrelated tables per case.
    storage._business_profile_storage_readiness = replace(storage_template._business_profile_storage_readiness,
        identity=hashlib.sha256(db.encode()).hexdigest())
    dependencies = {"storage": storage, "llm_config": config, "shared_asset_access": access}
    return plan, dependencies, wire, identities


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,guide", [("http", V7), ("http", V8), ("cli", V8), ("cli", None)])
async def test_ordinary_plan_nonempty_saved_review_query_export_fresh(tmp_path, monkeypatch, guide, mode, storage_template):
    plan, dependencies, wire, identities = material(tmp_path, monkeypatch, guide, storage_template)
    reader = CompanyProfileReadService(tmp_path / "output")
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({
        "schema_version": "company_profile_http_task_policy.v1", "policy_id": "6gm-offline-only",
        "allowed_actions": ["first_read", "review_batch", "enrich"], "max_submissions": 6,
        "template": plan}))
    service = CompanyProfileHttpTasks(policy, dependencies=lambda: dependencies)
    app = test_app(service, monkeypatch)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            async def invoke(current, request_id):
                if mode == "cli":
                    return await task_entry.execute_configured_task(action=current["action"],
                        execution_plan_file=save(tmp_path, current), **dependencies)
                response = await client.post(URL, headers=AUTH, json={"request_id": request_id,
                    "action": current["action"], "instrument_ids": current["instrument_ids"]})
                assert response.status_code == 202, response.text
                status = await terminal(client, response.json())
                assert status["state"] == "completed", status
                assert status["processing_policy"]["section_guide_version"] == (guide or V6)
                assert status["produced_readings"][0]["generation"]["extraction"]["model"]
                assert status["allowance"]["aggregate_ceiling"]["physical_requests"] == 36
                result = await client.get(response.json()["result_url"], headers=AUTH)
                assert result.status_code == 200
                assert result.json()["result"]["profiles"][0] == reader.research_profile("600000.SH")
                return status

            first = await invoke(plan, "6gm-first")
            assert first["state"] == "completed"
            pending = reader.research_profile("600000.SH")
            assert len(pending["facts"]) == 4
            assert pending["readings"][0]["review_status"] == "not_reviewed"
            assert pending["information_gaps"]
            original = {path: path.read_bytes() for path in (tmp_path / "output").rglob("bp-work-*.json")}
            # A later process reads JSON and its exact saved review binding.
            review = deepcopy(plan)
            review.update(action="review_batch", run_id="review", review_plans=[
                reader.plan_review_recovery("600000.SH", request_id="6gm-saved-review")])
            second = await invoke(json.loads(json.dumps(review)), "6gm-review")
            assert second["state"] == "completed"
            assert len(wire.calls) == 5
            assert [i["section_guide_version"] for i in identities] == [guide or V6] * 2
            current = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
            assert current == reader.research_profile("600000.SH")
            reading = current["readings"][-1]
            assert reading["generation"]["section_guide_version"] == (guide or V6)
            assert reading["review_status"] == "completed"
            assert len(reading["review_calls"]) == 3
            assert [call["logical_profile"] for call in reading["review_calls"]] == [
                "workpaper_review", "semantic_extraction", "workpaper_review"]
            assert all(call["model"] == wire_call["payload"]["model"]
                for call, wire_call in zip(reading["review_calls"], wire.calls[2:]))
            assert any(f["fact"] and f["fact"]["text"] == "Revenue 100.00 CNY." for f in current["facts"])
            assert {f["element"] for f in current["facts"]} >= {
                "business_structure", "products_services", "revenue_model"}
            assert (await client.get("/api/v1/research/company/600000.SH/annual-profile")).json() == current
            batch = await client.post("/api/v1/research/company/annual-profiles/query",
                json={"instrument_ids": ["600000.SH"]})
            assert batch.json()["profiles"] == [current]
            exported = reader.export(("600000.SH",), export_directory=tmp_path / "export")
            annual = next(Path(p) for p in exported["files"] if Path(p).name == "annual_profiles.json")
            assert json.loads(annual.read_text())["profiles"] == [current]
            assert reader.query(instrument_ids=("600000.SH",))["profiles"]
            assert all(p.read_bytes() == content for p, content in original.items())
            if mode == "http":
                latest = (await client.get(response_url := URL + "/profile-http-" +
                    hashlib.sha256(b"6gm-review").hexdigest()[:32], headers=AUTH)).json()
                assert latest["produced_readings"][0]["review_calls"] == reading["review_calls"]
                assert response_url.endswith(latest["task_id"])
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_accepted_review_source_changes_fail_but_status_and_result_stay_readable(tmp_path, monkeypatch, storage_template):
    plan, dependencies, wire, _ = material(tmp_path, monkeypatch, V8, storage_template)
    await task_entry.execute_configured_task(action="first_read",
        execution_plan_file=save(tmp_path, plan), **dependencies)
    assert len(wire.calls) == 2
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({
        "schema_version": "company_profile_http_task_policy.v1", "policy_id": "6gm-stale-review",
        "allowed_actions": ["first_read", "review_batch", "enrich"], "max_submissions": 6,
        "template": plan}))
    service = CompanyProfileHttpTasks(policy, dependencies=lambda: dependencies)
    app = test_app(service, monkeypatch)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # Use the existing owner lock to keep acceptance and execution apart.
            with http_tasks._file_lock(policy.output_root / ".http-profile-execution.lock", blocking=True):
                accepted = await client.post(URL, headers=AUTH, json={"request_id": "6gm-source-changed",
                    "action": "review_batch", "instrument_ids": ["600000.SH"]})
                assert accepted.status_code == 202, accepted.text
                task = accepted.json()
                path = next((tmp_path / "output").rglob("bp-work-*.json"))
                record = json.loads(path.read_text())
                record["workpaper"]["limitations"].append("Source draft changed after acceptance.")
                path.write_text(json.dumps(record))
                queued = await client.get(task["status_url"], headers=AUTH)
                assert queued.status_code == 200, queued.text
                assert queued.json()["state"] == "queued"
                assert queued.json()["processing_policy"]["section_guide_version"] == V8
            failed = await terminal(client, task)
            assert failed["state"] == "failed"
            assert failed["failure_code"] == "company_profile_task_plan_stale"
            assert failed["processing_policy"]["section_guide_version"] == V8
            result = await client.get(task["result_url"], headers=AUTH)
            assert result.status_code == 200, result.text
            assert result.json()["state"] == "failed"
            assert result.json()["result"]["profiles"][0]["facts"]
            assert len(wire.calls) == 2  # The stale review never sends.
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_saved_v7_is_inherited_when_later_plan_omits_selection_and_final_rejects(tmp_path, monkeypatch, storage_template):
    plan, dependencies, wire, identities = material(tmp_path, monkeypatch, V7, storage_template, accept_final=False)
    await task_entry.execute_configured_task(action="first_read", execution_plan_file=save(tmp_path, plan), **dependencies)
    reader = CompanyProfileReadService(tmp_path / "output")
    saved = reader.plan_review_recovery("600000.SH", request_id="6gm-reject-own-final")
    review = {**plan, "action": "review_batch", "run_id": "review", "review_plans": [saved]}
    review.pop("section_guide_version")
    # An explicit conflict cannot consume a client, budget or physical request.
    conflict = {**review, "run_id": "conflict", "section_guide_version": V6}
    with pytest.raises(ValueError, match="differs from saved review policy"):
        await task_entry.execute_configured_task(action="review_batch",
            execution_plan_file=save(tmp_path, conflict), **dependencies)
    assert len(wire.calls) == 2
    assert not (tmp_path / "checkpoints/executions/conflict").exists()
    result = await task_entry.execute_configured_task(action="review_batch",
        execution_plan_file=save(tmp_path, review), **dependencies)
    assert result["execution_plan"]["processing_policy"]["section_guide_version"] == V7
    assert [identity["section_guide_version"] for identity in identities] == [V7, V7]
    assert len(wire.calls) == 5
    current = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
    assert any(f["element"] == "revenue_model" and f["fact"] for f in current["facts"])
    assert not any(f["fact"] and f["fact"]["text"] == "Revenue 100.00 CNY." for f in current["facts"])
    record = reader._latest_by_instrument(include_enrichments=True)["600000.SH"]
    assert _record_processing_identity(record)["section_guide_version"] == V7


@pytest.mark.asyncio
async def test_omitted_v2_review_keeps_real_v1_v4_author_compatible(tmp_path, monkeypatch, storage_template):
    plan, dependencies, wire, identities = material(tmp_path, monkeypatch, None, storage_template, legacy=True)
    first = await task_entry.execute_configured_task(action="first_read",
        execution_plan_file=save(tmp_path, plan), **dependencies)
    assert first["state"] == "completed"
    reader = CompanyProfileReadService(tmp_path / "output")
    assert reader.research_profile("600000.SH")["readings"][0]["generation"]["section_guide_version"] == V4
    review = route_plan(tmp_path, dependencies["llm_config"])
    review.update(action="review_batch", run_id="legacy-review", document_versions=plan["document_versions"],
        review_plans=[reader.plan_review_recovery("600000.SH", request_id="6gm-legacy-author")])
    result = await task_entry.execute_configured_task(action="review_batch",
        execution_plan_file=save(tmp_path, review), **dependencies)
    assert result["state"] == "completed"
    assert len(wire.calls) == 5
    assert [i["section_guide_version"] for i in identities] == [V4, V6]
    current = reader.research_profile("600000.SH")
    assert current["readings"][-1]["review_status"] == "completed"
    assert any(f["fact"] and f["fact"]["text"] == "Revenue 100.00 CNY." for f in current["facts"])


@pytest.mark.asyncio
@pytest.mark.parametrize("schema,guide", [
    ("company_profile_task_plan.v1", V7),
    ("company_profile_task_plan.v2", "company_profile_section_guide.unknown.v99"),
    ("company_profile_task_plan.v2", ""),
])
async def test_unknown_or_inapplicable_selection_refuses_before_gateway(tmp_path, monkeypatch, schema, guide):
    config = dual_config()
    plan = plan_for(tmp_path) if schema.endswith(".v1") else route_plan(tmp_path, config)
    plan["section_guide_version"] = guide
    factory = Mock(side_effect=AssertionError("invalid policy must not create a gateway"))
    monkeypatch.setattr(task_entry, "LlmClient", factory)
    with pytest.raises(ValueError, match="section_guide_version"):
        await task_entry.execute_configured_task(action="first_read", storage=None,
            execution_plan_file=save(tmp_path, plan), llm_config=config)
    factory.assert_not_called()
    with pytest.raises(ValueError, match="section_guide_version"):
        CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({
            "schema_version": "company_profile_http_task_policy.v1", "policy_id": "invalid-policy",
            "allowed_actions": ["first_read", "review_batch"], "max_submissions": 6, "template": plan}))
    assert not (tmp_path / "checkpoints/executions").exists()


@pytest.mark.parametrize("schema,expected", [
    ("v1", "031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480"),
    ("v2", "3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512"),
])
def test_omitted_field_keeps_serialization_and_hash_exact(schema, expected):
    # Frozen from B1's unedited task_entry backup, before adding the field.
    root = Path("/isolated/6gm")
    plan = plan_for(root) if schema == "v1" else route_plan(root, dual_config())
    parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(plan))
    payload = parsed.model_dump(mode="json")
    assert "section_guide_version" not in payload
    assert hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest() == expected
    # Explicit null and omitted selection have identical canonical plan hashes.
    with_null = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**plan, "section_guide_version": None}))
    assert parsed.model_dump_json() == with_null.model_dump_json()
    assert hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest() == hashlib.sha256(
        json.dumps(with_null.model_dump(mode="json"), sort_keys=True).encode()).hexdigest()
