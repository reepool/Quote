"""6.GO explicit CLI inline run through the original service, with offline I/O."""

import asyncio
import hashlib
import json
import time
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest

from research.company_profile import operations, task_entry
from research.company_profile.first_expansion import (
    FirstExpansionModeState,
    _persist_mode,
)
from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import ELEMENT_LABELS
from research.company_profile.workpaper_llm import (
    CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION as V9,
)
from research.company_profile.workpaper_llm import (
    EARNING_FIRST_SECTION_GUIDE_VERSION as V6,
)
from research.company_profile.workpaper_llm import workpaper_processing_identity
from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import (
    dual_config,
    route_plan,
)
from tests.unit.test_research.test_company_profile_6go_member_timeout import (
    member_config,
    new_plan,
)
from tests.unit.test_research.test_company_profile_configured_task import plan_for, save
from tests.unit.test_research.test_company_profile_operations import (
    _OfficialAssetAccess,
)
from tests.unit.test_research.test_company_profile_review_execution import storage_for
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _budget, _client
from utils.llm.testing import ScriptedTransport


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GO inline tests forbid network/model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)


class InlineWire(ScriptedTransport):
    """Five real gateway sends: select, extract, source-review, repair, own final."""

    def __init__(self, ledger_path):
        super().__init__([])
        self.ledger_path = ledger_path
        self.reserved_counts = []

    async def send(self, url, headers, payload, timeout_seconds):
        ledger = json.loads(self.ledger_path.read_text())
        self.reserved_counts.append(ledger["physical_requests"])
        assert ledger["physical_requests"] == len(self.calls) + 1
        body = json.loads(payload["messages"][-1]["content"])
        fixed = {"fact_id": "revenue", "text": "Revenue 100.00 CNY.",
            "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["source-0002"],
            "metrics": [{"name": "Revenue", "raw_value": "100.00", "value": "100.00", "unit": "CNY",
                "currency": "CNY", "subject_scope": "consolidated_group", "period": "2025"}]}
        stage = len(self.calls)
        if stage == 0:
            assert body["section_guide_version"] == V9
            reply = {"selected_section_ids": [max(body["sections"], key=lambda row: row[3])[0]],
                "rationale": "Read the business and earning source.", "deferred": [], "stop_reason": "Bounded source."}
        elif stage == 1:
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
            bad["text"], bad["metrics"][0]["name"] = "Net profit 100.00 CNY.", "Net profit"
            elements["scale_and_mix"] = {"status": "observed", "facts": [bad], "narrative_facts": [], "limitations": []}
            reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
        elif stage == 2:
            reply = {"reviewed_fact_ids": ["main", "products", "earning", "revenue"], "findings": [{
                "finding_id": "income-label", "element": "scale_and_mix", "severity": "material",
                "issue_type": "wrong_column", "action": "correct", "affected_fact_id": "revenue",
                "evidence_ids": ["source-0002"], "explanation": "The source calls this Revenue."}]}
        elif stage == 3:
            reply = {"repaired_facts": [fixed]}
        else:
            assert stage == 4, "inline run must not create an extra business loop"
            reply = {"checked_fact_ids": ["revenue"], "checks": [{"fact_id": "revenue", "accepted": True,
                "evidence_ids": ["source-0002"], "explanation": "Revenue matches the original source."}]}
        self.responses.append(_response(reply))
        return await super().send(url, headers, payload, timeout_seconds)


def test_v2_run_original_service_reviews_nonempty_draft_with_one_cumulative_budget(tmp_path, monkeypatch):
    config = member_config()
    plan = new_plan(tmp_path, config)
    plan.update(action="run", run_id="inline", section_guide_version=V9)
    pdf = tmp_path / "annual.pdf"
    content = _pdf_bytes(["1. Business", ("Company provides loans and settlement services. "
        "Customers pay interest on loans and fees for settlement services. Revenue 100.00 CNY.")])
    pdf.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    plan["document_versions"]["600000.SH"] = digest
    access = _OfficialAssetAccess(pdf_path=pdf, digest=digest, announcement_id="recovery-report")
    assert not hasattr(access, "repository")
    registry = Mock(side_effect=AssertionError("explicit report run must not load a full-market registry"))
    monkeypatch.setattr(operations, "load_official_task_candidate_registry", registry)
    ledger_path = tmp_path / "checkpoints/executions/inline/budget.json"
    wire, clients = InlineWire(ledger_path), []

    def client_factory(configuration, *, physical_budget):
        assert configuration is config
        client = _client(wire, physical_budget, configuration)
        clients.append(client)
        return client

    monkeypatch.setattr(task_entry, "LlmClient", client_factory)
    storage = storage_for(tmp_path)
    plan_file = save(tmp_path, plan)

    async def invoke(action, **kwargs):
        return await task_entry.execute_configured_task(action=action, storage=storage,
            execution_plan_file=plan_file, llm_config=config, shared_asset_access=access, **kwargs)

    try:
        result = asyncio.run(invoke("run"))
        assert result["state"] == "completed", result
        registry.assert_not_called()
        assert len(clients) == 1 and len(wire.calls) == 5
        assert wire.reserved_counts == [1, 2, 3, 4, 5]
        budget = clients[0].physical_budget
        ledger = json.loads(ledger_path.read_text())
        assert ledger == budget.snapshot()
        assert ledger["physical_requests"] == 5 < budget.max_requests == plan["budget"]["physical_requests"] == 6
        assert ledger["charged_tokens"] == sum(attempt["charged_tokens"] for attempt in ledger["attempts"])
        assert ledger["charged_tokens"] <= plan["budget"]["tokens"]
        assert len({attempt["logical_request_id"] for attempt in ledger["attempts"]}) == 5
        reader = CompanyProfileReadService(tmp_path / "output")
        profile = reader.research_profile("600000.SH")
        visible = [row for row in profile["facts"] if row["fact"] is not None]
        assert len(visible) == 4
        assert {row["element"] for row in visible} >= {"business_structure", "products_services", "revenue_model"}
        assert all(row["review_basis"] == "model_source_check" for row in visible)
        assert any(row["fact"]["text"] == "Revenue 100.00 CNY." for row in visible)
        assert not any("Net profit" in row["fact"]["text"] for row in visible)
        reading, = profile["readings"]
        assert reading["review_status"] == "completed"
        assert reading["generation"]["section_guide_version"] == V9
        record = reader._latest_by_instrument()["600000.SH"]
        identity = record.execution.input_identity.processing_identity
        assert identity["workpaper_explicit_run"] is True
        assert identity["reading_strategy"] == "chapter_workpaper_v1"
        assert identity["task_route_snapshots"] == [plan["extract"], plan["review"]]
        review = record.workpaper.quality_review
        assert review.status == "completed"
        calls = [record.workpaper.generation.selection, record.workpaper.generation.extraction, *review.calls]
        assert [call.purpose for call in calls] == ["select_profile_sections", "extract_profile_workpaper",
            "review_profile_workpaper", "repair_profile_workpaper", "verify_profile_workpaper_repair"]
        assert [call.logical_profile for call in calls] == ["semantic_extraction", "semantic_extraction",
            "workpaper_review", "semantic_extraction", "workpaper_review"]
        assert [call.model for call in calls] == [call["payload"]["model"] for call in wire.calls]
        # CLI query carries the common-core projection; annual_profile is the
        # separate research projection. Compare each against its own export.
        queried = asyncio.run(invoke("query"))
        assert queried["profiles"] == reader.query(("600000.SH",))["profiles"]
        assert queried["profiles"][0]["workpaper"] == record.workpaper.model_dump(mode="json")
        exported = asyncio.run(invoke("export", output_directory=tmp_path / "export"))
        assert exported["profiles"] == queried["profiles"]
        core_exports = [json.loads(Path(path).read_text()) for path in exported["files"]
            if Path(path).suffix == ".json"]
        assert queried["profiles"][0] in core_exports
        annual = next(Path(path) for path in exported["files"] if Path(path).name == "annual_profiles.json")
        assert json.loads(annual.read_text())["profiles"] == [profile]
        fresh = CompanyProfileReadService(tmp_path / "output")
        assert fresh.query(("600000.SH",))["profiles"] == queried["profiles"]
        assert fresh.research_profile("600000.SH") == profile
        # A completed saved run is returned without reopening its budget or client.
        assert asyncio.run(invoke("run")) == result
        assert len(clients) == 1 and len(wire.calls) == 5
        assert json.loads(ledger_path.read_text()) == ledger
    finally:
        for client in clients:
            asyncio.run(client.close())
        asyncio.run(wire.close())


@pytest.mark.parametrize("explicit,active", [(False, False), (True, True)])
def test_ordinary_run_keeps_registry_and_explicit_run_cannot_bypass_expansion(tmp_path, monkeypatch, explicit, active):
    config = member_config()
    budget = _budget(deadline=time.monotonic() + 6000)
    wire = ScriptedTransport([])
    client = _client(wire, budget, config)
    provider = task_entry._PlanProvider(client=client, profile="semantic_extraction",
        max_output_tokens=12000, timeout_seconds=2700)
    identity = workpaper_processing_identity(real=True, review=True, review_profile="workpaper_review")
    identity["task_route_snapshots"] = [task_entry.logical_route_snapshot(config, name,
        member_timeout_envelope=True) for name in ("semantic_extraction", "workpaper_review")]
    if explicit:
        identity["workpaper_explicit_run"] = True
    checkpoints = tmp_path / "checkpoints"
    if active:
        _persist_mode(FirstExpansionModeState(mode="active", plan_id="offline-existing-plan"), checkpoints)
    registry = Mock(side_effect=RuntimeError("ordinary-run-registry-port"))
    monkeypatch.setattr(operations, "load_official_task_candidate_registry", registry)
    error = ValueError if active else RuntimeError
    message = "cannot bypass an active first-expansion plan" if active else "ordinary-run-registry-port"
    try:
        with pytest.raises(error, match=message):
            asyncio.run(operations.execute_published_task(action="run", storage=None,
                output_root=tmp_path / "output", checkpoint_root=checkpoints,
                shared_asset_access=object(), instrument_ids=("600000.SH",), knowledge_cutoff="2026-11-21",
                provider=provider, execution_budget=budget, processing_identity=identity))
        if active:
            registry.assert_not_called()
        else:
            registry.assert_called_once()
        assert not wire.calls and budget.snapshot()["physical_requests"] == 0
        assert not (tmp_path / "output").exists()
    finally:
        asyncio.run(client.close())
        asyncio.run(wire.close())


def test_v1_run_is_rejected_before_client_marker_or_send(tmp_path, monkeypatch):
    plan = plan_for(tmp_path)
    plan["action"] = "run"
    client = Mock(side_effect=AssertionError("v1 run must fail before gateway construction"))
    monkeypatch.setattr(task_entry, "LlmClient", client)
    with pytest.raises(ValueError, match="inline run requires an explicit v2"):
        asyncio.run(task_entry.execute_configured_task(action="run", storage=None,
            execution_plan_file=save(tmp_path, plan)))
    client.assert_not_called()
    assert not (tmp_path / "checkpoints").exists()


@pytest.mark.parametrize("version,expected", [
    ("v1", "031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480"),
    ("v2", "3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512"),
])
def test_legacy_first_read_hash_and_http_action_boundary_remain(version, expected):
    root = Path("/isolated/6gm")
    raw = plan_for(root) if version == "v1" else route_plan(root, dual_config())
    parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
    assert parsed.action == "first_read"
    assert hashlib.sha256(json.dumps(parsed.model_dump(mode="json"), sort_keys=True).encode()).hexdigest() == expected
    assert task_entry.task_section_guide_version(parsed, root) == (None if version == "v1" else V6)
    policy = {"schema_version": "company_profile_http_task_policy.v1", "policy_id": "inline-boundary",
        "allowed_actions": ["first_read", "review_batch", "enrich"], "max_submissions": 1, "template": raw}
    assert CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(policy)).allowed_actions == (
        "first_read", "review_batch", "enrich")
    with pytest.raises(ValueError):
        CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({**policy, "allowed_actions": ["run"]}))
    if version == "v2":
        with pytest.raises(ValueError, match="first_read template"):
            CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({**policy, "template": {**raw, "action": "run"}}))
