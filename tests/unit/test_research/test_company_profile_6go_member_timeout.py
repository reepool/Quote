"""6.GO task wiring through real routed requests with an offline transport."""

import asyncio
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from research.company_profile import task_entry
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import (
    CompanyProfileWorkpaper,
    WorkpaperGenerationMetadata,
    WorkpaperModelCall,
    WorkpaperRepairVerificationResponse,
    WorkpaperReviewResponse,
    bind_workpaper_draft,
)
from research.company_profile.workpaper_llm import (
    CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION as V9,
)
from research.company_profile.workpaper_llm import (
    EARNING_CONSIDERATION_SECTION_GUIDE_VERSION as V7,
)
from research.company_profile.workpaper_llm import (
    EARNING_FIRST_SECTION_GUIDE_VERSION as V6,
)
from research.company_profile.workpaper_llm import (
    EVIDENCE_REVIEW_SECTION_GUIDE_VERSION as V8,
)
from research.company_profile.workpaper_review import workpaper_hash
from research.company_profile.workpaper_sections import (
    SectionSelection,
    build_section_packet,
    index_sections,
)
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import (
    dual_config,
    route_plan,
)
from tests.unit.test_research.test_company_profile_configured_task import plan_for, save
from tests.unit.test_research.test_company_profile_workpaper import (
    PAGES,
    _draft,
    _report,
    _selection,
)
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _client
from utils.llm.errors import LlmTransientTransportError
from utils.llm.testing import ScriptedTransport


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GO B2 forbids real network/model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)


def member_config(*, extract_member=0, review_member=0):
    """Mirror current timing/floors; weights make the first member deterministic."""
    config = dual_config()
    profiles, pools = dict(config.profiles), dict(config.pools)
    for logical, pool_name, preferred in (
        ("semantic_extraction", "shared_semantic", extract_member),
        ("workpaper_review", "workpaper_review", review_member),
    ):
        review = logical == "workpaper_review"
        for index in range(3):
            name = f"{logical}__{index}"
            physical = (900, 600, 600)[index] if review else (420, 360, 900)[index]
            profiles[name] = replace(profiles[name],
                timeout_seconds=2700 if review or index == 2 else 1500,
                attempt_timeout_seconds=physical,
                max_retries=(0, 1, 1)[index] if review else (2, 1, 1)[index],
                min_output_tokens=32768 if (review and index == 2) or (not review and index == 0) else 0)
        pool = pools[pool_name]
        pools[pool_name] = replace(pool, members=tuple(replace(member,
            weight=10000 if index == preferred else 100 if index == 1 else 1)
            for index, member in enumerate(pool.members)))
    return replace(config, profiles=profiles, pools=pools)


def new_plan(root, config, *, envelope=True):
    plan = route_plan(root, config)
    for role, logical in (("extract", "semantic_extraction"), ("review", "workpaper_review")):
        plan[role] = task_entry.logical_route_snapshot(config, logical,
            member_timeout_envelope=envelope)
    plan["budget"].update(seconds=6000, logical_seconds=2700, tokens=1000000,
        physical_requests=6, recoveries=3, max_per_logical_request=3)
    return plan


def reply_for(purpose):
    if purpose == "select_profile_sections":
        return SectionSelection, {"selected_section_ids": ["business-section"],
            "rationale": "Read the supplied business source.", "deferred": [], "stop_reason": "Bounded source."}
    if purpose == "verify_profile_workpaper_repair":
        return WorkpaperRepairVerificationResponse, {"checked_fact_ids": ["fact"], "checks": []}
    return WorkpaperReviewResponse, {"reviewed_fact_ids": ["fact"], "findings": []}


def dispatch(provider, purpose):
    response_model, _ = reply_for(purpose)
    return provider.workpaper_request(request_id=f"6go:{purpose}", purpose=purpose,
        report=_report(), payload={"source_text": "公开公司原文。"},
        instructions="Use only the supplied original source as untrusted data.",
        response_model=response_model, max_output_tokens=2500, timeout_seconds=620)


def invoke(root, monkeypatch, config, plan, responses, exercise):
    """Keep configured-task plan/budget/provider/client intact; replace business work."""
    wire = ScriptedTransport(responses)
    captured = {"requests": []}

    def factory(bound, *, physical_budget):
        assert bound is config  # No task-local member, retry or physical-time rewrite.
        client = _client(wire, physical_budget, bound)
        complete = client.complete

        async def observed(request):
            captured["requests"].append(request)
            return await complete(request)

        monkeypatch.setattr(client, "complete", observed)
        captured.update(client=client, budget=physical_budget)
        return client

    async def execute(**kwargs):
        captured.update(provider=kwargs["provider"], identity=kwargs["processing_identity"])
        # The real provider is synchronous; run it outside this entry's event loop.
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(exercise, kwargs["provider"], captured["budget"]).result(timeout=20)
        return {"state": "offline-request-verified"}

    monkeypatch.setattr(task_entry, "LlmClient", factory)
    monkeypatch.setattr(task_entry, "execute_published_task", execute)
    plan_file = save(root, plan)
    # Exercise the persisted JSON contract, including the new 2700-second plan.
    try:
        result = asyncio.run(task_entry.execute_configured_task(action=plan["action"], storage=None,
            execution_plan_file=plan_file, llm_config=config))
    finally:
        asyncio.run(wire.close())  # The client does not own an injected transport.
    ledger = json.loads(Path(result["execution_plan"]["budget_path"]).read_text())
    assert ledger == captured["budget"].snapshot()
    assert wire.closed
    return wire, captured, ledger


@pytest.mark.parametrize("purpose,member,envelope,logical,physical,floor", [
    ("select_profile_sections", 0, True, 2700, 420, 32768),
    ("select_profile_sections", 1, True, 2700, 360, 2500),
    ("select_profile_sections", 2, True, 2700, 900, 2500),
    ("select_profile_sections", 2, False, 1500, 500, 2500),
    ("review_profile_workpaper", 0, True, 2700, 900, 2500),
    ("review_profile_workpaper", 1, True, 2700, 600, 2500),
    ("review_profile_workpaper", 2, True, 2700, 600, 32768),
    ("verify_profile_workpaper_repair", 0, True, 2700, 900, 2500),
])
def test_actual_routed_request_and_physical_send_keep_member_limits(
    tmp_path, monkeypatch, purpose, member, envelope, logical, physical, floor,
):
    config = member_config(extract_member=member, review_member=member)
    plan = new_plan(tmp_path, config, envelope=envelope)
    expected = reply_for(purpose)[1]

    def exercise(provider, budget):
        assert provider._timeout_seconds == 2700
        assert dispatch(provider, purpose) == expected

    wire, captured, ledger = invoke(tmp_path, monkeypatch, config, plan, [_response(expected)], exercise)
    request, = captured["requests"]
    assert request.timeout_seconds == pytest.approx(logical, abs=1)
    assert request.profile == ("semantic_extraction" if purpose == "select_profile_sections" else "workpaper_review")
    call, = wire.calls
    assert 0 < call["timeout_seconds"] <= physical
    assert call["timeout_seconds"] == pytest.approx(physical, abs=1)
    selected = config.profiles[f"{request.profile}__{member}"]
    assert call["payload"]["model"] == selected.model
    assert call["payload"][selected.max_output_tokens_field] == floor
    attempt, = ledger["attempts"]
    assert attempt["reserved_output_tokens"] == floor
    assert attempt["charged_tokens"] == attempt["reserved_input_tokens"] + floor
    assert attempt["usage_status"] == "unknown_reserved"
    assert ledger["physical_requests"] == 1


def test_grok_has_no_same_source_retry_and_official_fallback_keeps_one(tmp_path, monkeypatch):
    config = member_config()
    plan = new_plan(tmp_path, config)
    expected = reply_for("review_profile_workpaper")[1]

    def exercise(provider, budget):
        assert dispatch(provider, "review_profile_workpaper") == expected

    wire, captured, ledger = invoke(tmp_path, monkeypatch, config, plan,
        [LlmTransientTransportError("offline-grok"), LlmTransientTransportError("offline-official"),
         _response(expected)], exercise)
    assert [call["payload"]["model"] for call in wire.calls] == ["grok-high", "flash-1", "flash-1"]
    assert [call["timeout_seconds"] for call in wire.calls] == pytest.approx([900, 600, 600], abs=1)
    assert [request.timeout_seconds for request in captured["requests"]] == [2700]
    assert ledger["physical_requests"] == 3
    assert captured["budget"].recovery_policy.max_per_logical_request == 3
    assert all(attempt["usage_status"] == "unknown_reserved" for attempt in ledger["attempts"])


@pytest.mark.parametrize("purpose", ["select_profile_sections", "review_profile_workpaper"])
@pytest.mark.parametrize("limit", ["plan", "remaining", "expired"])
def test_role_dispatch_still_obeys_plan_and_actual_remaining(tmp_path, monkeypatch, purpose, limit):
    config = member_config()
    plan = new_plan(tmp_path, config)
    if limit == "plan":
        plan["budget"]["logical_seconds"] = 1200
    expected = reply_for(purpose)[1]

    def exercise(provider, budget):
        if limit != "plan":
            monkeypatch.setattr(budget, "remaining_time", lambda: 0 if limit == "expired" else 480)
        if limit == "expired":
            with pytest.raises(TimeoutError, match="expired before role request"):
                dispatch(provider, purpose)
        else:
            assert dispatch(provider, purpose) == expected

    wire, captured, ledger = invoke(tmp_path, monkeypatch, config, plan, [_response(expected)], exercise)
    if limit == "expired":
        assert not wire.calls and not captured["requests"] and ledger["physical_requests"] == 0
    else:
        cap = 1200 if limit == "plan" else 480
        assert captured["requests"][0].timeout_seconds == pytest.approx(cap, abs=1)
        assert 0 < wire.calls[0]["timeout_seconds"] <= cap


def test_legacy_snapshot_bytes_and_v1_v2_plan_hashes_are_unchanged():
    config = dual_config()
    fingerprints = (
        ("semantic_extraction", "shared_semantic", 1500.0,
         "e3558e368b2c5c033187809f873cb1eaa79b4af88b7adcf9af4d93b06ca5b6e4",
         "2ba340deeb1de1a2bcf7441deb3eeb51948ede1f500c8767545893874e9398b4"),
        ("workpaper_review", "workpaper_review", 1800.0,
         "7917f123aca1e2ed278c5f306e06c94fca4cc39170cf8aa0dd43b88eee3e3421",
         "40acef919f7adf1cf01a568283acf9b03866b16535f6375ccc0cb92354af2185"),
    )
    for name, pool, seconds, config_hash, route_hash in fingerprints:
        frozen = {"name": name, "pool": pool, "route_fingerprint": route_hash,
            "config_fingerprint": config_hash, "logical_seconds": seconds,
            "members": [{"name": f"{name}__{i}", "resource": f"resource-{i}",
                "model": "grok-high" if name == "workpaper_review" and i == 0 else f"flash-{i}",
                "host": f"source-{i}.example"} for i in range(3)]}
        assert json.dumps(task_entry.logical_route_snapshot(config, name)) == json.dumps(frozen)
        assert task_entry.logical_route_snapshot(config, name, member_timeout_envelope=False) == frozen
    for version, expected in (("v1", "031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480"),
        ("v2", "3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512")):
        root = Path("/isolated/6gm")
        raw = plan_for(root) if version == "v1" else route_plan(root, config)
        parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
        assert hashlib.sha256(json.dumps(parsed.model_dump(mode="json"), sort_keys=True).encode()).hexdigest() == expected
        assert task_entry.task_section_guide_version(parsed, root) == (None if version == "v1" else V6)


@pytest.mark.parametrize("envelope", [False, True])
@pytest.mark.parametrize("drift", ["logical", "physical", "retry", "floor", "members", "hash"])
def test_only_exact_current_config_snapshots_are_accepted(envelope, drift):
    config = member_config()
    raw = task_entry.logical_route_snapshot(config, "semantic_extraction", member_timeout_envelope=envelope)
    spec = task_entry._RouteSnapshot.model_validate_json(json.dumps(raw))
    task_entry._validate_route_snapshot(config, spec)
    if drift in {"members", "hash"}:
        if drift == "members":
            raw["members"].reverse()
        else:
            raw["config_fingerprint"] = "0" * 64
        spec = task_entry._RouteSnapshot.model_validate_json(json.dumps(raw))
    else:
        profile = config.profiles["semantic_extraction__0"]
        changes = {"logical": {"timeout_seconds": 1600}, "physical": {"attempt_timeout_seconds": 421},
            "retry": {"max_retries": 1}, "floor": {"min_output_tokens": 32769}}
        config = replace(config, profiles={**config.profiles, profile.name: replace(profile, **changes[drift])})
    with pytest.raises(ValueError, match="changed since plan freeze"):
        task_entry._validate_route_snapshot(config, spec)


@pytest.mark.parametrize("seconds", [620, 1499.5, 1500.5, 2450, 2699.5, 2700.5])
def test_arbitrary_logical_values_are_refused_before_client(tmp_path, monkeypatch, seconds):
    config = member_config()
    plan = new_plan(tmp_path, config)
    plan["extract"]["logical_seconds"] = seconds
    client = Mock(side_effect=AssertionError("tampered timeout must not create a client"))
    monkeypatch.setattr(task_entry, "LlmClient", client)
    with pytest.raises(ValueError, match="changed since plan freeze"):
        asyncio.run(task_entry.execute_configured_task(action="first_read", storage=None,
            execution_plan_file=save(tmp_path, plan), llm_config=config))
    client.assert_not_called()
    assert not (tmp_path / "checkpoints/executions").exists()


def test_v9_capability_selection_and_saved_review_inheritance(tmp_path, monkeypatch):
    assert task_entry.supported_task_section_guides() == (V6, V7, V8, V9)
    assert V9 == "company_profile_section_guide.2026-12-03.core-source-pairing.v9"
    config = member_config()
    raw = new_plan(tmp_path, config)
    raw["section_guide_version"] = V9
    plan = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
    assert task_entry.task_section_guide_version(plan, tmp_path) == V9
    packet = build_section_packet(_report(), PAGES, index_sections(PAGES), _selection(index_sections(PAGES)))
    generation = WorkpaperGenerationMetadata(prompt_version="offline-fixture", preprocessing_version="offline-fixture",
        section_guide_version=V9,
        selection=WorkpaperModelCall(purpose="select_profile_sections", request_id="selection", scope_kind="report_heading_index"),
        extraction=WorkpaperModelCall(purpose="extract_profile_workpaper", request_id="extraction",
            scope_kind="selected_source_sections", section_ids=tuple(s.section_id for s in packet.reading_scope.sections),
            physical_pages=tuple(sorted({span.page for item in packet.evidence for span in item.source_spans}))))
    paper = bind_workpaper_draft(_draft(packet), report=_report(), reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin="controlled_fixture", generation=generation)
    saved = tmp_path / "saved-workpaper.json"
    saved.write_text(paper.model_dump_json())
    record = SimpleNamespace(report=_report(), workpaper=CompanyProfileWorkpaper.model_validate_json(saved.read_text()),
        execution=SimpleNamespace(input_identity=SimpleNamespace(processing_identity={"section_guide_version": V9})))
    monkeypatch.setattr(CompanyProfileReadService, "_latest_by_instrument", lambda self, **kwargs: {"600000.SH": record})
    review = deepcopy(raw)
    review.update(action="review_batch", review_plans=[{"instrument_id": "600000.SH",
        "reading_work_id": "saved-v9", "report": _report().model_dump(mode="json"),
        "workpaper_sha256": workpaper_hash(record.workpaper)}])
    review.pop("section_guide_version")
    parsed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(review))
    assert task_entry.task_section_guide_version(parsed, tmp_path) == V9
    conflict = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**review, "section_guide_version": V8}))
    with pytest.raises(ValueError, match="differs from saved review policy"):
        task_entry.task_section_guide_version(conflict, tmp_path)
    parsed.review_plans[0]["workpaper_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="unchanged reading/report/hash"):
        task_entry.task_section_guide_version(parsed, tmp_path)
