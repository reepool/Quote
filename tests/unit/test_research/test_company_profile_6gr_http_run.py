"""6.GR: ordinary HTTP -> configured owner -> local PDFs and supplier wire only."""
import asyncio
import hashlib
import json
import threading
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from pydantic import ValidationError

from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
from research.company_profile import operations, task_entry
from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy, CompanyProfileHttpTaskRequest, CompanyProfileHttpTasks, HttpTaskError
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import ELEMENT_LABELS, SOURCE_FOLLOW_UP_FLAG, SOURCE_REQUEST_CONTEXT_FLAG
from research.company_profile.workpaper_review import workpaper_hash
from research.storage import ResearchStorageManager
from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_company_profile_6go_member_timeout import member_config, new_plan
from tests.unit.test_research.test_company_profile_http_tasks import AUTH, URL, policy_for, terminal, test_app
from tests.unit.test_research.test_company_profile_operations import _OfficialAssetAccess
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _client
from utils.config_manager import ResearchConfig, ResearchStorageConfig
from utils.llm.testing import ScriptedTransport


STOCKS = ("600000.SH", "000001.SZ")
SOURCES = {
    STOCKS[0]: ("Company provides loans and settlement services.",
        "Customers pay interest on loans and fees for settlement services."),
    STOCKS[1]: ("Company operates warehouses and provides storage services.",
        "Customers pay storage fees for warehouse space and handling services."),
}


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GR forbids network and real model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    monkeypatch.setattr(operations, "load_official_task_candidate_registry", denied)


class LocalAssets:
    """Supplier asset I/O for two distinct, in-test PDF originals."""

    def __init__(self, root):
        self.assets = {}
        for code, sentences in SOURCES.items():
            content = _pdf_bytes(["1. Business", " ".join(sentences)])
            path = root / (code + ".pdf")
            path.write_bytes(content)
            self.assets[code] = _OfficialAssetAccess(pdf_path=path,
                digest=hashlib.sha256(content).hexdigest(), announcement_id="6gr-" + code)

    def get_effective_asset(self, instrument_id, **kwargs):
        asset = self.assets[instrument_id].get_effective_asset(instrument_id, **kwargs)
        return {**asset, "asset_id": "6gr-" + instrument_id}

    def exact_observation_handle(self, request, *, authorized):
        assert request.allow_network is False
        return self.assets[request.instrument_id].exact_observation_handle(request, authorized=authorized)


class RunWire(ScriptedTransport):
    """Respond at the gateway transport; all business stages and writes are real."""

    def __init__(self, root, code, budget, *, fail=False, hold=False):
        super().__init__([])
        self.root, self.code, self.budget, self.fail = root, code, budget, fail
        self.entered, self.release = threading.Event(), threading.Event()
        if not hold:
            self.release.set()
        self.counts, self.parents = [], []

    def fact(self, fact_id, text):
        return {"fact_id": fact_id, "text": text, "subject_scope": "consolidated_group",
            "period": "2025", "evidence_ids": ["source-0002"], "metrics": []}

    async def send(self, url, headers, payload, timeout_seconds):
        body = json.loads(payload["messages"][-1]["content"])
        stage = len(self.calls)
        self.counts.append(self.budget.snapshot()["physical_requests"])
        assert self.counts[-1] == stage + 1
        main, answer = SOURCES[self.code]
        fixed = self.fact("answer", answer)
        if stage in {0, 3}:
            if stage == 3 and self.fail:
                reply = None
            else:
                reply = {"selected_section_ids": [max(body["sections"], key=lambda row: row[3])[0]],
                    "rationale": "Read the supplied business source.", "deferred": [], "stop_reason": "Bounded source."}
        elif stage in {1, 4}:
            assert main in body["source_text"] and answer in body["source_text"]
            assert SOURCES[next(code for code in STOCKS if code != self.code)][0] not in body["source_text"]
            elements = {name: {"status": "unclear", "facts": [], "narrative_facts": [],
                "limitations": ["Not acquired in this reading."]} for name in ELEMENT_LABELS}
            for element, fact_id in (("business_structure", "main"), ("products_services", "product")) if stage == 1 else (("revenue_model", "answer"),):
                elements[element] = {"status": "observed", "facts": [],
                    "narrative_facts": [self.fact(fact_id, main)], "limitations": []}
            reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
            if stage == 1:
                reply["supply_chain"] = {"position": {"status": "observed",
                    "facts": [self.fact("position", main)], "limitations": []}}
        elif stage == 2:
            reader = CompanyProfileReadService(self.root / "output")
            parent = reader._latest_by_instrument()[self.code]
            assert parent.workpaper.quality_review is None
            assert {row["fact_id"] for row in reader.research_profile(self.code)["facts"] if row["fact"]} == {
                "main", "product", "position"}
            self.parents.append((reader.namespace_root / (parent.work_id + ".json"), parent.model_dump_json()))
            self.entered.set()
            assert await asyncio.to_thread(self.release.wait, 60), "test did not release source review"
            reply = {"reviewed_fact_ids": ["main", "product", "position"], "findings": [], "source_requests": [
                {"element": "revenue_model", "question": "How do customers pay for the services?",
                 "reason": "Consideration is missing from the draft.", "priority": "core"},
                {"element": "company_features", "question": "What distinctive arrangement is disclosed?",
                 "reason": "Optional source question.", "priority": "supplementary"}]}
        elif stage in {5, 7}:
            reader = CompanyProfileReadService(self.root / "output")
            context = body["source_request_context"]
            parent = reader._latest_by_instrument(work_id=context["parent_work_id"], include_enrichments=True)[self.code]
            assert context["parent_workpaper_sha256"] == workpaper_hash(parent.workpaper)
            assert context["report"] == parent.report.model_dump(mode="json")
            if stage == 5:
                reply = {"reviewed_fact_ids": ["answer"], "findings": [{"finding_id": "consideration",
                    "element": "revenue_model", "severity": "material", "issue_type": "material_omission",
                    "action": "correct", "affected_fact_id": "answer", "evidence_ids": ["source-0002"],
                    "explanation": "Keep the actual consideration explanation."}]}
            else:
                reply = {"checked_fact_ids": ["answer"], "checks": [{"fact_id": "answer", "accepted": True,
                    "evidence_ids": ["source-0002"], "explanation": "Matches the supplied source."}],
                    "source_request_outcomes": [{"request_id": request["request_id"],
                        "status": "resolved" if request["priority"] == "core" else "unresolved",
                        "supporting_fact_ids": ["answer"] if request["priority"] == "core" else [],
                        "reason": "Checked this reading against original source."} for request in context["requests"]]}
        else:
            assert stage == 6
            reply = {"repaired_facts": [fixed]}
        self.responses.append(_response(reply) if reply is not None else _response(None,
            choices=[{"message": {"content": ""}, "finish_reason": None}]))
        return await super().send(url, headers, payload, timeout_seconds)


def setup_run(root, monkeypatch, *, fail_second=False):
    config = member_config()
    template = new_plan(root, config)
    template["budget"].update(seconds=12600, physical_requests=16, recoveries=6, max_per_logical_request=0)
    assets = LocalAssets(root)
    template.update(instrument_ids=list(STOCKS), document_versions={code: assets.assets[code].digest for code in STOCKS})
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({
        "schema_version": "company_profile_http_task_policy.v1", "policy_id": "6gr-offline",
        "allowed_actions": ["first_read", "review_batch", "enrich", "run"], "max_submissions": 2, "template": template}))
    assert policy.template.source_gap_follow_up is False
    db = str(root / "research.db")
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(root / "quotes.db"), attach_quotes_db=False)))
    storage.initialize()
    for code in STOCKS:
        register_business_profile_shared_annual_report_asset(storage=storage, asset=assets.get_effective_asset(code))
    clients, wires, owners = {}, {}, []

    def client_factory(configuration, *, physical_budget):
        task_id = physical_budget.ledger_path.parent.name
        plan = json.loads((root / "checkpoints/http_tasks" / task_id / "plan.json").read_text())
        code, = plan["instrument_ids"]
        assert plan["action"] == "run" and plan["source_gap_follow_up"] is True
        assert plan["budget"] == policy.template.budget.model_dump(mode="json")
        wire = RunWire(root, code, physical_budget, fail=fail_second and code == STOCKS[1], hold=code == STOCKS[0])
        wires[code] = wire
        clients[code] = _client(wire, physical_budget, configuration)
        return clients[code]

    original_service = operations.CompanyProfileTaskService

    def observed_service(**kwargs):
        owner = original_service(**kwargs)
        if kwargs.get("provider") is not None:
            owners.append(owner)
        return owner

    monkeypatch.setattr(task_entry, "LlmClient", client_factory)
    monkeypatch.setattr(operations, "CompanyProfileTaskService", observed_service)
    dependencies = lambda: {"storage": storage, "shared_asset_access": assets, "llm_config": config}
    service = CompanyProfileHttpTasks(policy, dependencies=dependencies)
    return SimpleNamespace(policy=policy, service=service, dependencies=dependencies,
        clients=clients, wires=wires, owners=owners)


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_second", [False, True])
async def test_two_http_runs_original_owner_budget_results_failure_and_reopen(tmp_path, monkeypatch, fail_second):
    run = setup_run(tmp_path, monkeypatch, fail_second=fail_second)
    app = test_app(run.service, monkeypatch)
    tasks = []
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.get(URL, headers=AUTH)).json()["allowance"]["accepted_submissions"] == 0
            for index, code in enumerate(STOCKS):
                request = {"request_id": "6gr-" + code, "action": "run", "instrument_ids": [code]}
                response = await client.post(URL, json=request, headers=AUTH)
                assert response.status_code == 202, response.text
                tasks.append(response.json())
                repeat = await client.post(URL, json=request, headers=AUTH)
                assert repeat.status_code == 202 and repeat.json()["task_id"] == tasks[-1]["task_id"]
                if index == 0:
                    for _ in range(2400):
                        if code in run.wires and run.wires[code].entered.is_set():
                            break
                        await asyncio.sleep(0.05)
                    assert run.wires[code].entered.is_set()
                    pending = (await client.get(tasks[0]["result_url"], headers=AUTH)).json()
                    assert pending["state"] == "running" and len(pending["produced_readings"]) == 1
                    assert any(row["fact"] for row in pending["result"]["profiles"][0]["facts"])
                    assert pending["result"]["profiles"][0]["readings"][0]["review_status"] == "not_reviewed"
            assert len(run.clients) == 1  # Existing global execution lock serializes the queue.
            assert (await client.get(tasks[1]["status_url"], headers=AUTH)).json()["state"] == "queued"
            run.wires[STOCKS[0]].release.set()
            statuses = [await terminal(client, task) for task in tasks]
            assert [status["state"] for status in statuses] == ["completed", "failed" if fail_second else "completed"]
            assert tasks[0]["task_id"] != tasks[1]["task_id"]
            assert len(run.clients) == len(run.owners) == 2
            assert len({id(owner.provider) for owner in run.owners}) == 2
            assert len({id(owner.execution_budget) for owner in run.owners}) == 2
            profiles = []
            for code, task, status in zip(STOCKS, tasks, statuses):
                wire, client_instance = run.wires[code], run.clients[code]
                owner = next(owner for owner in run.owners if owner.execution_budget is wire.budget)
                assert owner.provider._client is client_instance
                assert owner.execution_budget is client_instance.physical_budget is wire.budget
                ledger = json.loads(wire.budget.ledger_path.read_text())
                assert ledger == wire.budget.snapshot()
                assert ledger["physical_requests"] == len(wire.calls) == (4 if fail_second and code == STOCKS[1] else 8)
                assert wire.counts == list(range(1, len(wire.calls) + 1))
                assert ledger["charged_tokens"] == sum(attempt["charged_tokens"] for attempt in ledger["attempts"])
                result = (await client.get(task["result_url"], headers=AUTH)).json()
                profile, = result["result"]["profiles"]
                profiles.append(profile)
                expected_ids = {reading["work_id"] for reading in profile["readings"]}
                assert len(expected_ids) == (2 if fail_second and code == STOCKS[1] else 3)
                assert {reading["work_id"] for reading in status["produced_readings"]} == expected_ids
                assert {reading["instrument_id"] for reading in status["produced_readings"]} == {code}
                assert status["completed_items"] == 1
                assert all(json.loads(path.read_text()) == json.loads(original) for path, original in wire.parents)
                reader = CompanyProfileReadService(tmp_path / "output")
                assert reader.research_profile(code) == profile
                assert (await client.get(f"/api/v1/research/company/{code}/annual-profile")).json() == profile
                if status["state"] == "completed":
                    assert any(row["fact"] and row["fact"]["text"] == SOURCES[code][1] for row in profile["facts"])
                    gaps = [gap for gap in profile["information_gaps"] if gap.get("source_request_id")]
                    assert len(gaps) == 2 and sorted(gap["active"] for gap in gaps) == [False, True]
                    child = reader._latest_by_instrument(work_id=profile["readings"][-1]["work_id"], include_enrichments=True)[code]
                    assert child.execution.input_identity.processing_identity[SOURCE_FOLLOW_UP_FLAG] is False
                    assert child.execution.input_identity.processing_identity[SOURCE_REQUEST_CONTEXT_FLAG]
                    assert child.workpaper.quality_review.status == "completed"
                    assert any(call.purpose == "verify_profile_workpaper_repair" and call.contract_status == "accepted"
                        for call in child.workpaper.quality_review.calls)
                else:
                    assert status["failure_code"] == "task_execution_incomplete"
                    assert any(row["fact"] and row["fact_id"] == "main" for row in profile["facts"])
                path = run.service._task_root(task["task_id"]) / "plan.json"
                query = await task_entry.execute_configured_task(action="query", execution_plan_file=path, **run.dependencies())
                exported = await task_entry.execute_configured_task(action="export", execution_plan_file=path,
                    output_directory=tmp_path / ("export-" + code), **run.dependencies())
                annual = next(Path(path) for path in exported["files"] if Path(path).name == "annual_profiles.json")
                assert exported["profiles"] == query["profiles"]
                assert json.loads(annual.read_text())["profiles"] == [profile]
            batch = await client.post("/api/v1/research/company/annual-profiles/query", json={"instrument_ids": list(STOCKS)})
            assert batch.json()["profiles"] == profiles
            before = {code: len(wire.calls) for code, wire in run.wires.items()}
            ledger_bytes = run.service.database.read_bytes()
            for task in tasks:
                assert (await client.get(task["status_url"], headers=AUTH)).status_code == 200
                assert (await client.get(task["result_url"], headers=AUTH)).status_code == 200
            for code, task in zip(STOCKS, tasks):
                repeat = await client.post(URL, json={"request_id": "6gr-" + code,
                    "action": "run", "instrument_ids": [code]}, headers=AUTH)
                assert repeat.status_code == 202 and repeat.json()["task_id"] == task["task_id"]
            assert (await client.get(URL, headers=AUTH)).status_code == 200
            assert run.service.database.read_bytes() == ledger_bytes
            assert before == {code: len(wire.calls) for code, wire in run.wires.items()}
        await run.service.close()
        reopened = CompanyProfileHttpTasks(run.policy, dependencies=run.dependencies)
        try:
            assert [reopened.status(task["task_id"])["produced_readings"] for task in tasks] == [
                status["produced_readings"] for status in statuses]
            assert before == {code: len(wire.calls) for code, wire in run.wires.items()}
            with pytest.raises(HttpTaskError, match="shutting_down"):
                await run.service.submit(CompanyProfileHttpTaskRequest.model_validate({
                    "request_id": "closed", "action": "run", "instrument_ids": [STOCKS[0]]}))
        finally:
            await reopened.close()
    finally:
        for wire in run.wires.values():
            wire.release.set()
        await run.service.close()


@pytest.mark.asyncio
async def test_run_scope_rejections_do_not_consume_calls_or_allowance(tmp_path, monkeypatch):
    run = setup_run(tmp_path, monkeypatch)
    app = test_app(run.service, monkeypatch)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            base = {"request_id": "reject", "action": "run", "instrument_ids": [STOCKS[0]]}
            for changes, status in [({"instrument_ids": list(STOCKS)}, 422),
                ({"instrument_ids": ["600001.SH"]}, 403), ({"source_gap_follow_up": True}, 422),
                ({"action": "unknown"}, 422)]:
                response = await client.post(URL, json={**base, **changes}, headers=AUTH)
                assert response.status_code == status, response.text
            assert (await client.post(URL, json=base)).status_code == 401
            assert (await client.get(URL, headers=AUTH)).json()["allowance"]["accepted_submissions"] == 0
            assert not run.clients
    finally:
        await run.service.close()
    old = CompanyProfileHttpTasks(policy_for(tmp_path / "old"))
    try:
        app = test_app(old, monkeypatch)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.post(URL, json=base, headers=AUTH)).status_code == 403
        raw = old.policy.model_dump(mode="json")
        raw["allowed_actions"].append("run")
        with pytest.raises(ValidationError, match="v2 template"):
            CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(raw))
    finally:
        await old.close()


def test_old_policy_shape_hash_and_known_result_nodes_only(tmp_path):
    policy = policy_for(tmp_path)
    raw = policy.model_dump(mode="json")
    assert set(raw) == {"schema_version", "policy_id", "allowed_actions", "max_submissions", "template"}
    assert raw["allowed_actions"] == ["first_read", "review_batch", "enrich"]
    assert "source_gap_follow_up" not in raw["template"]
    assert policy.sha256 == hashlib.sha256(json.dumps(raw, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    assert CompanyProfileHttpTaskPolicy.model_validate_json(policy.model_dump_json()).sha256 == policy.sha256
    legacy = {"state": "completed", "enqueue": {"work_ids": ["first"]},
        "items": [{"work_id": "review", "enqueue": {"work_ids": ["first"]}}]}
    assert CompanyProfileHttpTasks._summary(legacy) == {"execution_state": "completed", "work_ids": ["first", "review"]}
    assert CompanyProfileHttpTasks._summary({"state": "completed", "items": [
        {"work_id": "review-1", "enqueue": {"work_ids": ["enqueued-1"]}},
        {"work_id": "review-2", "enqueue": {"work_ids": ["enqueued-2"]}}]}) == {
        "execution_state": "completed", "work_ids": ["review-1", "review-2", "enqueued-1", "enqueued-2"]}
    nested = {"state": "completed", "first_read": legacy, "review_batch": {"items": [
        {"work_id": "review", "source_gap_follow_up": {"work_id": "child", "enqueue": {"work_ids": ["child"]}}}]},
        "control": {"latest_result": {"work_id": "other-company", "enqueue": {"work_ids": ["foreign"]}}},
        "latest_result": {"work_id": "historical"}}
    assert CompanyProfileHttpTasks._summary(nested) == {
        "execution_state": "completed", "work_ids": ["first", "review", "child"]}
