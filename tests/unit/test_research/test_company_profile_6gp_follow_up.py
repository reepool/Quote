"""6.GP original configured tasks, registered local PDF and offline gateway I/O."""
import hashlib
import json
from pathlib import Path

import pytest

from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
from research.company_profile import operations, task_entry
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import (
    ELEMENT_LABELS, SOURCE_ACQUISITION_FLAG, SOURCE_ACQUISITION_POLICY,
    SOURCE_FOLLOW_UP_FLAG, SOURCE_REQUEST_CONTEXT_FLAG,
)
from research.company_profile.workpaper_review import workpaper_hash
from research.storage import ResearchStorageManager
from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import dual_config, route_plan
from tests.unit.test_research.test_company_profile_6go_member_timeout import member_config, new_plan
from tests.unit.test_research.test_company_profile_configured_task import plan_for, save
from tests.unit.test_research.test_company_profile_operations import _OfficialAssetAccess
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _client
from utils.config_manager import ResearchConfig, ResearchStorageConfig
from utils.llm.testing import ScriptedTransport


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GP forbids network and real model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    monkeypatch.setattr(operations, "load_official_task_candidate_registry", denied)


class FollowWire(ScriptedTransport):
    """Replace only supplier transport; selection/extraction/review stay original."""

    def __init__(self, root, *, outcome="resolved", stop=False, fail=False, requests=True, repair=False,
                 fail_review_once=False):
        super().__init__([])
        self.root, self.outcome, self.stop, self.fail = root, outcome, stop, fail
        self.requests, self.repair = requests, repair
        self.fail_review_once = fail_review_once
        self.expect_context = True
        self.budget = None
        self.offset = 0
        self.continuation_start = None
        self.parents = []
        self.reserved_counts = []

    async def send(self, url, headers, payload, timeout_seconds):
        body = json.loads(payload["messages"][-1]["content"])
        stage = len(self.calls)
        self.reserved_counts.append(self.budget.snapshot()["physical_requests"])
        assert self.reserved_counts[-1] == stage + 1 - self.offset
        if self.continuation_start is not None:
            stage = stage - self.continuation_start + 3
        fixed = {"fact_id": "answer", "text": "Customers pay interest on loans and fees for settlement services.",
            "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["source-0002"], "metrics": []}
        if stage in {0, 3}:
            if stage == 3 and self.fail:
                raise AssertionError("controlled supplemental failure")
            reply = {"selected_section_ids": [max(body["sections"], key=lambda row: row[3])[0]],
                "rationale": "Read the supplied business source.", "deferred": [], "stop_reason": "Bounded reading."}
        elif stage in {1, 4}:
            assert "Customers pay interest" in body["source_text"]
            elements = {name: {"status": "unclear", "facts": [], "narrative_facts": [],
                "limitations": ["Not located in selected source."]} for name in ELEMENT_LABELS}
            target = "business_structure" if stage == 1 else "revenue_model"
            fact = {**fixed, "fact_id": "main", "text": "Company provides loans and settlement services."} if stage == 1 else fixed
            if stage == 4 and self.repair:
                fact = {**fixed, "text": "Company provides loans and settlement services."}
            elements[target] = {"status": "observed", "facts": [], "narrative_facts": [fact], "limitations": []}
            reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
        elif stage == 2:
            reader = CompanyProfileReadService(self.root / "output")
            parent = reader._latest_by_instrument()["600000.SH"]
            assert parent.workpaper.quality_review is None
            assert parent.execution.input_identity.processing_identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
            visible = [row for row in reader.research_profile("600000.SH")["facts"] if row["fact"]]
            assert len(visible) == 1 and visible[0]["fact_id"] == "main"
            self.parents.append((reader.namespace_root / (parent.work_id + ".json"), parent.model_dump_json()))
            reply = {"reviewed_fact_ids": ["main"], "findings": []}
            if self.requests:
                reply["source_requests"] = [
                    {"element": "company_features", "question": "What distinctive operating arrangement is described?",
                     "reason": "Useful optional explanation.", "priority": "supplementary"},
                    {"element": "unknown", "question": "Bad sibling", "reason": "Invalid element", "priority": "core"},
                    {"element": "revenue_model", "question": "How do customers pay for the services?",
                     "reason": "The selected explanation omits consideration.", "priority": "core"}]
            if self.stop:
                operations.CompanyProfileTaskControl(self.root / "checkpoints").request_stop(reason="offline-test-stop")
        elif stage == 5 and self.fail_review_once:
            self.responses.append(_response(None, choices=[{"message": {"content": ""}, "finish_reason": None}]))
            return await super().send(url, headers, payload, timeout_seconds)
        elif stage in {5, 7} or stage == 6 and self.fail_review_once:
            if not self.expect_context:
                assert "source_request_context" not in body
                assert body[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
                self.responses.append(_response({"reviewed_fact_ids": ["answer"], "findings": []}))
                return await super().send(url, headers, payload, timeout_seconds)
            reader = CompanyProfileReadService(self.root / "output")
            context = body["source_request_context"]
            parent = reader._latest_by_instrument(work_id=context["parent_work_id"], include_enrichments=True)["600000.SH"]
            requests = parent.workpaper.quality_review.source_requests
            assert context["parent_work_id"] == parent.work_id
            assert context["parent_workpaper_sha256"] == workpaper_hash(parent.workpaper)
            assert context["report"] == parent.report.model_dump(mode="json")
            assert context["requests"][0]["priority"] == "core"
            assert context["requests"][1]["element"] == "company_features"
            core = next(request for request in requests if request.priority == "core")
            optional = next(request for request in requests if request.priority == "supplementary")
            outcomes = [{"request_id": core.request_id, "status": self.outcome,
                "supporting_fact_ids": ["answer"] if self.outcome != "unresolved" else [],
                "reason": "Checked the actual supplied explanation.",
                **({"remaining_question": "Which fee arrangements remain?"} if self.outcome == "partial" else {})},
                {"request_id": optional.request_id, "status": "unresolved", "supporting_fact_ids": [],
                 "reason": "No supporting source acquired."}]
            reply = {"reviewed_fact_ids": ["answer"], "findings": []} if stage != 7 else {
                "checked_fact_ids": ["answer"], "checks": [{"fact_id": "answer", "accepted": True,
                    "evidence_ids": ["source-0002"], "explanation": "Matches the supplied source."}]}
            if self.outcome != "missing":
                reply["source_request_outcomes"] = outcomes
            if stage == 5 and self.repair:
                reply["findings"] = [{"finding_id": "explain", "element": "revenue_model", "severity": "material",
                    "issue_type": "material_omission", "action": "correct", "affected_fact_id": "answer",
                    "evidence_ids": ["source-0002"], "explanation": "Retain the actual consideration explanation."}]
                reply.pop("source_request_outcomes", None)  # Only its own final can accept repaired content.
        else:
            assert stage == 6 and self.repair
            reply = {"repaired_facts": [fixed]}
        self.responses.append(_response(reply))
        return await super().send(url, headers, payload, timeout_seconds)


@pytest.fixture
def configured(tmp_path, monkeypatch):
    config = member_config()
    plan = new_plan(tmp_path, config)
    plan.update(action="run", run_id="source-gap", source_gap_follow_up=True)
    plan["budget"].update(seconds=18000, physical_requests=16, recoveries=6)
    content = _pdf_bytes(["1. Business", "Company provides loans and settlement services. "
        "Customers pay interest on loans and fees for settlement services."])
    pdf = tmp_path / "annual.pdf"
    pdf.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    plan["document_versions"]["600000.SH"] = digest
    access = _OfficialAssetAccess(pdf_path=pdf, digest=digest, announcement_id="gp-local-report")
    assert not hasattr(access, "repository")
    db = str(tmp_path / "research.db")
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(tmp_path / "quotes.db"), attach_quotes_db=False)))
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage, asset=access.get_effective_asset("600000.SH"))
    clients, wires, providers = [], [], []
    original_provider = task_entry._PlanProvider

    def provider_factory(**kwargs):
        provider = original_provider(**kwargs)
        providers.append(provider)
        return provider

    def client_factory(configuration, *, physical_budget):
        wire = wires[-1]
        wire.budget = physical_budget
        wire.offset = len(wire.calls)
        client = _client(wire, physical_budget, configuration)
        clients.append(client)
        return client

    monkeypatch.setattr(task_entry, "LlmClient", client_factory)
    monkeypatch.setattr(task_entry, "_PlanProvider", provider_factory)

    async def invoke(action, **kwargs):
        return await task_entry.execute_configured_task(action=action, storage=storage,
            execution_plan_file=save(tmp_path, plan), llm_config=config, shared_asset_access=access, **kwargs)

    return plan, invoke, wires, clients, providers, storage, access


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome,repair", [("resolved", True), ("partial", False), ("unresolved", False), ("missing", False)])
async def test_saved_first_draft_review_enrich_outcome_query_export_and_fresh(configured, tmp_path, outcome, repair):
    plan, invoke, wires, clients, providers, storage, access = configured
    wire = FollowWire(tmp_path, outcome=outcome, repair=repair)
    wires.append(wire)
    preview = await invoke("preview")
    assert preview["eligible"] == 1 and preview["instrument_ids"] == ["600000.SH"]
    assert not clients
    result = await invoke("run")
    assert result["state"] == "completed", result
    assert result["first_read"]["state"] == "completed"
    follow = result["review_batch"]["items"][0]["source_gap_follow_up"]
    assert follow["state"] == "completed", follow
    reader = CompanyProfileReadService(tmp_path / "output")
    parent_id = follow["enrichment_plan"]["base_work_id"]
    parent = reader._latest_by_instrument(work_id=parent_id, include_enrichments=True)["600000.SH"]
    assert len(parent.workpaper.quality_review.source_requests) == 2
    assert parent.workpaper.quality_review.source_request_notes  # A bad sibling did not discard valid review.
    child = reader._latest_by_instrument(work_id=follow["work_id"], include_enrichments=True)["600000.SH"]
    identity = child.execution.input_identity.processing_identity
    assert identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
    assert identity[SOURCE_FOLLOW_UP_FLAG] is False
    assert identity[SOURCE_REQUEST_CONTEXT_FLAG]["parent_work_id"] == parent_id
    assert child.report == parent.report
    outcomes = child.workpaper.quality_review.source_request_outcomes
    assert len(outcomes) == (0 if outcome == "missing" else 2)
    if outcomes:
        core = next(value for value in outcomes if value.status == outcome)
        if outcome != "unresolved":
            assert set(core.supporting_fact_hashes) == {"answer"}
            assert core.judgment_request_id in {call.request_id for call in child.workpaper.quality_review.calls
                if call.contract_status == "accepted" and call.purpose in {
                    "review_profile_workpaper", "verify_profile_workpaper_repair"}}
    profile = reader.research_profile("600000.SH")
    assert any(row["fact_id"] == "answer" and row["fact"] is not None for row in profile["facts"])
    core_request = next(request for request in parent.workpaper.quality_review.source_requests if request.priority == "core")
    source_gaps = [gap for gap in profile["information_gaps"] if gap.get("source_request_id")]
    core_gap = next(gap for gap in source_gaps if gap["source_request_id"] == core_request.request_id)
    assert core_gap["active"] is (outcome != "resolved")
    assert all(gap["active"] for gap in source_gaps if gap["source_request_id"] != core_request.request_id)
    assert profile["full_report_completeness"] == "not_assessed"
    assert CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH") == profile
    assert len(clients) == len(providers) == 1
    assert len(wire.calls) == (8 if repair else 6)
    assert wire.reserved_counts == list(range(1, len(wire.calls) + 1))
    ledger = json.loads((tmp_path / "checkpoints/executions/source-gap/budget.json").read_text())
    assert ledger == clients[0].physical_budget.snapshot()
    assert ledger["physical_requests"] == len(wire.calls)
    assert ledger["charged_tokens"] == sum(attempt["charged_tokens"] for attempt in ledger["attempts"])
    for path, original in wire.parents:
        assert json.loads(path.read_text()) == json.loads(original)
    assert await invoke("run") == result
    assert len(clients) == 1
    service = operations.CompanyProfileTaskService(storage=storage, output_root=tmp_path / "output",
        checkpoint_root=tmp_path / "checkpoints", shared_asset_access=access,
        provider=providers[0], processing_identity={**identity, SOURCE_FOLLOW_UP_FLAG: True},
        execution_budget=clients[0].physical_budget)
    # Re-read the original saved review plan: both review and enrichment reuse saved records.
    replay = await service.execute_review_batch((result["review_plan"],),
        knowledge_cutoff=plan["knowledge_cutoff"], max_elapsed_seconds=1000)
    assert replay["items"][0]["state"] == "already_processed"
    assert replay["items"][0]["source_gap_follow_up"]["state"] == "already_processed"
    assert len(wire.calls) == (8 if repair else 6)
    query = await invoke("query")
    exported = await invoke("export", output_directory=tmp_path / "export")
    assert exported["profiles"] == query["profiles"]
    annual = next(Path(path) for path in exported["files"] if Path(path).name == "annual_profiles.json")
    assert json.loads(annual.read_text())["profiles"] == [profile]
    if outcome == "resolved":
        original_child = child.model_dump_json()
        manual = reader.plan_enrichment("600000.SH", request_id="same-origin-limited-packet",
            base_work_id=child.work_id, targets=follow["enrichment_plan"]["targets"])["enrichment_plan"]
        plan.update(action="enrich", run_id="same-origin-manual", source_gap_follow_up=False,
            enrichment_plan=manual)
        plan["budget"]["seconds"] = 6000
        wire.continuation_start, wire.outcome, wire.repair = len(wire.calls), "unresolved", False
        continued = await invoke("enrich")
        assert continued["state"] == "completed", continued
        newest = reader._latest_by_instrument(work_id=continued["enqueue"]["work_ids"][0], include_enrichments=True)["600000.SH"]
        continued_identity = newest.execution.input_identity.processing_identity
        assert continued_identity["workpaper_enrichment"]["base_work_id"] == child.work_id
        assert continued_identity[SOURCE_REQUEST_CONTEXT_FLAG]["parent_work_id"] == parent.work_id
        assert continued_identity[SOURCE_REQUEST_CONTEXT_FLAG]["parent_workpaper_sha256"] == workpaper_hash(parent.workpaper)
        assert newest.workpaper.quality_review.source_request_outcomes
        fresh = CompanyProfileReadService(tmp_path / "output").research_profile("600000.SH")
        gap = next(gap for gap in fresh["information_gaps"] if gap.get("source_request_id") == core_request.request_id)
        assert gap["active"] is False and gap["gap_resolution"]["status"] == "resolved"
        assert reader._latest_by_instrument(work_id=child.work_id, include_enrichments=True)["600000.SH"].model_dump_json() == original_child
        assert len(wire.calls) == 11 and len(clients) == 2


@pytest.mark.asyncio
async def test_saved_child_review_restores_original_context_without_recursive_follow_up(configured, tmp_path):
    plan, invoke, wires, clients, _, _, _ = configured
    plan["budget"]["max_per_logical_request"] = 0
    wire = FollowWire(tmp_path, fail_review_once=True)
    wires.append(wire)
    result = await invoke("run")
    assert result["state"] == "incomplete", result
    child_id = result["review_batch"]["items"][0]["source_gap_follow_up"]["work_id"]
    reader = CompanyProfileReadService(tmp_path / "output")
    child = reader._latest_by_instrument(work_id=child_id, include_enrichments=True)["600000.SH"]
    context = child.execution.input_identity.processing_identity[SOURCE_REQUEST_CONTEXT_FLAG]
    recovery = reader.plan_review_recovery("600000.SH", request_id="saved-child-review", reading_work_id=child_id)
    assert recovery["state"] == "planned"
    plan.update(action="review_batch", run_id="saved-child-review", source_gap_follow_up=False, review_plans=[recovery])
    plan["budget"]["seconds"] = 6000
    recovered = await invoke("review_batch")
    assert recovered["state"] == "completed", recovered
    successor_id = recovered["items"][0]["work_id"]
    successor = reader._latest_by_instrument(work_id=successor_id, include_enrichments=True)["600000.SH"]
    identity = successor.execution.input_identity.processing_identity
    assert identity[SOURCE_REQUEST_CONTEXT_FLAG] == context
    assert identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
    assert SOURCE_FOLLOW_UP_FLAG not in identity
    assert any(outcome.status == "resolved" for outcome in successor.workpaper.quality_review.source_request_outcomes)
    assert len(wire.calls) == 7 and len(clients) == 2
    assert child.workpaper.quality_review.status in {"failed", "incomplete"}


@pytest.mark.asyncio
@pytest.mark.parametrize("follow", [True, False])
async def test_explicit_review_batch_opt_in_and_manual_exact_question_binding(configured, tmp_path, follow):
    plan, invoke, wires, clients, _, _, _ = configured
    plan.update(action="first_read", run_id="first-only")
    wire = FollowWire(tmp_path)
    wires.append(wire)
    first = await invoke("first_read")
    assert first["state"] == "completed" and len(wire.calls) == 2
    reader = CompanyProfileReadService(tmp_path / "output")
    recovery = reader.plan_review_recovery("600000.SH", request_id="explicit-initial-review",
        reading_work_id=first["enqueue"]["work_ids"][0])
    plan.update(action="review_batch", run_id="explicit-review", review_plans=[recovery], source_gap_follow_up=follow)
    plan["budget"]["seconds"] = 6000
    reviewed = await invoke("review_batch")
    assert reviewed["state"] == "completed", reviewed
    if follow:
        assert len(wire.calls) == 6 and len(clients) == 2
        assert reviewed["items"][0]["source_gap_follow_up"]["state"] == "completed"
        assert clients[1].physical_budget.snapshot()["physical_requests"] == 4
    else:
        assert len(wire.calls) == 3 and len(clients) == 2
        parent = reader._latest_by_instrument(work_id=reviewed["items"][0]["work_id"], include_enrichments=True)["600000.SH"]
        core = next(request for request in parent.workpaper.quality_review.source_requests if request.priority == "core")
        manual = reader.plan_enrichment("600000.SH", request_id="manual-different-question",
            base_work_id=parent.work_id, targets=[{"element": core.element, "question": core.question + " Read more definitions."}])
        plan.update(action="enrich", run_id="manual-enrich", review_plans=[], enrichment_plan=manual["enrichment_plan"])
        wire.expect_context = False
        result = await invoke("enrich")
        assert result["state"] == "completed", result
        child = reader._latest_by_instrument(work_id=result["enqueue"]["work_ids"][0], include_enrichments=True)["600000.SH"]
        identity = child.execution.input_identity.processing_identity
        assert identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
        assert SOURCE_REQUEST_CONTEXT_FLAG not in identity and identity[SOURCE_FOLLOW_UP_FLAG] is False
        assert len(wire.calls) == 6 and len(clients) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["first_read", "no_requests", "budget", "stop", "failure"])
async def test_no_implicit_follow_up_and_stop_limits_retain_first_draft(configured, tmp_path, mode):
    plan, invoke, wires, clients, providers, _, _ = configured
    if mode == "first_read":
        plan["action"] = "first_read"
    if mode == "budget":
        plan["budget"].update(physical_requests=5, recoveries=3)
    wire = FollowWire(tmp_path, stop=mode == "stop", fail=mode == "failure", requests=mode != "no_requests")
    wires.append(wire)
    result = await invoke(plan["action"])
    reader = CompanyProfileReadService(tmp_path / "output")
    assert any(row["fact_id"] == "main" and row["fact"] is not None for row in reader.research_profile("600000.SH")["facts"])
    if mode in {"first_read", "no_requests"}:
        assert result["state"] == "completed"
        assert len(wire.calls) == (2 if mode == "first_read" else 3)
    else:
        assert result["state"] in {"paused", "incomplete", "failed"}
        if mode != "failure":
            assert len(wire.calls) == 3
    before = clients[0].physical_budget.snapshot()
    await invoke("query")
    await invoke("preview")
    assert clients[0].physical_budget.snapshot() == before and len(clients) == len(providers) == 1


@pytest.mark.parametrize("version,expected", [
    ("v1", "031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480"),
    ("v2", "3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512"),
])
def test_omitted_false_keep_old_plan_hash(version, expected):
    root = Path("/isolated/6gm")
    raw = plan_for(root) if version == "v1" else route_plan(root, dual_config())
    for value in ({}, {"source_gap_follow_up": False}):
        parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, **value}))
        payload = parsed.model_dump(mode="json")
        assert "source_gap_follow_up" not in payload
        assert hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest() == expected


@pytest.mark.parametrize("change", [{"schema_version": "company_profile_task_plan.v1"},
    {"instrument_ids": ["600000.SH", "600001.SH"], "document_versions": {"600000.SH": "a", "600001.SH": "b"}},
    {"action": "enrich"}, {"source_gap_follow_up": "true"}])
def test_follow_up_requires_explicit_v2_single_stock_allowed_action(change, tmp_path):
    raw = route_plan(tmp_path, dual_config())
    raw.update(source_gap_follow_up=True)
    with pytest.raises(ValueError):
        task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, **change}))
