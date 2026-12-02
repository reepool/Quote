"""6.GN current-window visibility: isolated ledger reads, no business execution."""
import asyncio
import hashlib
import json
from unittest.mock import Mock

import httpx
import pytest
from fastapi import FastAPI

from api import company_profile_routes as routes
from research.company_profile import http_tasks, task_entry
from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy, CompanyProfileHttpTasks
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper_llm import (
    CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION as V9,
    EARNING_CONSIDERATION_SECTION_GUIDE_VERSION as V7,
    EARNING_FIRST_SECTION_GUIDE_VERSION as V6,
    EVIDENCE_REVIEW_SECTION_GUIDE_VERSION as V8,
)

URL = "/api/v1/research/company/annual-profile-tasks"
AUTH = {"Authorization": "Bearer 6gn-offline-token"}


@pytest.fixture(autouse=True)
async def offline(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("6.GN forbids network and model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr(task_entry, "LlmClient", denied)
    monkeypatch.setattr(http_tasks, "execute_configured_task", denied)
    monkeypatch.setattr(http_tasks, "_default_dependencies", denied)
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_TASK_TOKEN", "6gn-offline-token")
    monkeypatch.delenv("QUOTE_COMPANY_PROFILE_TASK_POLICY", raising=False)
    monkeypatch.delenv("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT", raising=False)
    # Keep ASGI thread wakeups responsive in restricted offline environments.
    async def pulse():
        while True:
            await asyncio.sleep(0.01)

    timer = asyncio.create_task(pulse())
    try:
        yield
    finally:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)


def policy_for(root, *, limit=4, version="v1", guide=None):
    profile = {"name": "private-profile", "model": "private-model", "host": "private.example",
               "attempt_seconds": 10}
    template = {"schema_version": "company_profile_task_plan." + version, "run_id": "private-plan",
        "authorization_status": "authorized", "approval_reference": "6.GN offline fixture only",
        "action": "first_read", "instrument_ids": ["600000.SH"],
        "document_versions": {"600000.SH": "private-report-version"}, "knowledge_cutoff": "2026-12-02",
        "output_root": str(root / "output"), "checkpoint_root": str(root / "checkpoint"),
        "extract": profile, "review": profile,
        "budget": {"seconds": 180, "tokens": 1000000, "physical_requests": 10, "recoveries": 3,
            "logical_seconds": 30, "priced_cost_cny": "10", "billing_mode": "development_unpriced"}}
    if version == "v2":
        for role, name, pool in (("extract", "semantic_extraction", "shared_semantic"),
                                 ("review", "workpaper_review", "workpaper_review")):
            template[role] = {"name": name, "pool": pool, "route_fingerprint": "a" * 64,
                "config_fingerprint": "b" * 64, "logical_seconds": 30,
                "members": [{"name": "private-member", "resource": "private-resource",
                    "model": "private-model", "host": "private.example"}]}
    if guide is not None:
        template["section_guide_version"] = guide
    return CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps({
        "schema_version": "company_profile_http_task_policy.v1", "policy_id": "6gn-offline",
        "allowed_actions": ["first_read", "review_batch", "enrich"],
        "max_submissions": limit, "template": template}))


def app_for(service=None):
    app = FastAPI()
    app.include_router(routes.router, prefix="/api/v1")
    if service is not None:
        app.state.company_profile_http_tasks = service
    return app


def seed(service, states):
    ids = []
    with service._db() as db:
        for index, state in enumerate(states):
            task_id = "profile-http-" + f"{index:032x}"
            request = {"request_id": f"fixture-{index}", "action": "first_read",
                       "instrument_ids": ["600000.SH"]}
            db.execute("INSERT INTO tasks(task_id,request_id,fingerprint,request_json,plan_json,state,"
                       "created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
                       (task_id, request["request_id"], "fixture", json.dumps(request),
                        service.policy.template.model_dump_json(), state, "created", "updated"))
            ids.append(task_id)
    return ids


def snapshot(root):
    return {str(path.relative_to(root)): (
        hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns)
        for path in root.rglob("*") if path.is_file()}


def forbid_get_side_effects(monkeypatch):
    calls = []
    for owner, name in (
        (CompanyProfileHttpTasks, "__init__"), (CompanyProfileHttpTasks, "_db"),
        (CompanyProfileHttpTasks, "_recover_interrupted"), (CompanyProfileHttpTasks, "submit"),
        (CompanyProfileHttpTasks, "_execute"),
        (http_tasks, "_file_lock"), (http_tasks, "_atomic_json"),
        (http_tasks, "_windows"),
        (routes, "initialize_annual_profile_tasks"), (CompanyProfileReadService, "__init__"),
        (CompanyProfileReadService, "research_profiles"), (CompanyProfileReadService, "research_profile_catalog"),
    ):
        denied = Mock(side_effect=AssertionError(f"GET must not call {name}"))
        monkeypatch.setattr(owner, name, denied)
        calls.append(denied)
    return calls


@pytest.mark.parametrize("state,states,closing,inactive", [
    ("ready", ["queued", "running", "failed"], False, False),
    ("exhausted", ["completed", "failed", "interrupted", "failed"], False, False),
    ("closing", [], True, False),
    ("closing", ["queued", "running", "failed", "completed"], True, False),
    ("inactive", ["completed", "failed", "interrupted", "failed"], True, True),
    ("inactive", [], False, True),
])
@pytest.mark.asyncio
async def test_window_states_counts_allowance_and_repeated_zero_write_get(
    tmp_path, monkeypatch, state, states, closing, inactive,
):
    policy = policy_for(tmp_path)
    service = CompanyProfileHttpTasks(policy)
    seed(service, states)
    if closing:
        service._closing.set()
    if inactive:
        http_tasks._transition_path(policy).parent.mkdir(parents=True, exist_ok=True)
        http_tasks._transition_path(policy).write_text("{}")
    before = snapshot(tmp_path)
    calls = forbid_get_side_effects(monkeypatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(service)),
                                 base_url="http://offline") as client:
        responses = [await client.get(URL, headers=AUTH) for _ in range(3)]
    assert all(response.status_code == 200 for response in responses)
    result = responses[0].json()
    assert all(response.json() == result for response in responses)
    assert result["window_state"] == state
    assert result["accepting_submissions"] is (state == "ready")
    assert result["queued_tasks"] == states.count("queued")
    assert result["running_tasks"] == states.count("running")
    assert result["allowance"] == {
        "max_submissions": 4, "accepted_submissions": len(states), "remaining_submissions": 4 - len(states),
        "per_task": {"seconds": 180.0, "tokens": 1000000, "physical_requests": 10},
        "aggregate_ceiling": {"seconds": 720.0, "tokens": 4000000, "physical_requests": 40}}
    assert snapshot(tmp_path) == before
    assert not service._workers and not service._running
    for call in calls:
        call.assert_not_called()


@pytest.mark.parametrize("version,guide,effective,selection", [
    ("v1", None, None, "legacy_v1"), ("v2", None, V6, "default_v6"),
    ("v2", V6, V6, "explicit"), ("v2", V7, V7, "explicit"), ("v2", V8, V8, "explicit"),
])
@pytest.mark.asyncio
async def test_installed_policy_and_code_guides_are_distinct_and_safe(
    tmp_path, monkeypatch, version, guide, effective, selection,
):
    policy = policy_for(tmp_path, version=version, guide=guide)
    service = CompanyProfileHttpTasks(policy)
    before = snapshot(tmp_path)
    calls = forbid_get_side_effects(monkeypatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(service)),
                                 base_url="http://offline") as client:
        response = await client.get(URL, headers=AUTH)
    assert response.status_code == 200, response.text
    result = response.json()
    assert set(result) == {"schema_version", "window_state", "accepting_submissions", "policy_id",
        "policy_sha256", "allowed_actions", "instrument_ids", "plan_schema_version", "section_guide",
        "supported_section_guides", "allowance", "queued_tasks", "running_tasks", "research_only",
        "production_authorization"}
    assert result["schema_version"] == "company_profile_http_window_status.v1"
    assert result["policy_id"] == policy.policy_id and result["policy_sha256"] == policy.sha256
    assert result["allowed_actions"] == ["first_read", "review_batch", "enrich"]
    assert result["instrument_ids"] == ["600000.SH"]
    assert result["plan_schema_version"] == "company_profile_task_plan." + version
    assert result["section_guide"] == {"configured_version": guide, "effective_version": effective,
                                       "selection": selection}
    assert result["supported_section_guides"] == list(task_entry.supported_task_section_guides()) == [V6, V7, V8, V9]
    assert result["research_only"] is True and result["production_authorization"] == "not_authorized"
    for secret in (str(tmp_path), "private-", "6gn-offline-token", "approval_reference", "document_versions"):
        assert secret not in response.text
    assert snapshot(tmp_path) == before
    for call in calls:
        call.assert_not_called()


@pytest.mark.parametrize("inactive", [False, True])
@pytest.mark.asyncio
async def test_cold_get_reads_installed_or_deactivated_window_without_constructing_service(
    tmp_path, monkeypatch, inactive,
):
    policy = policy_for(tmp_path)
    service = CompanyProfileHttpTasks(policy)
    seed(service, ["queued", "running"])
    if inactive:
        (policy.output_root / ".http-profile-policy.json").write_text('{"successor":true}')
    policy_file = tmp_path / "policy.json"
    policy_file.write_text(policy.model_dump_json())
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_TASK_POLICY", str(policy_file))
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT", str(policy.output_root))
    before = snapshot(tmp_path)
    calls = forbid_get_side_effects(monkeypatch)
    app = app_for()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline") as client:
        for _ in range(2):
            response = await client.get(URL, headers=AUTH)
            assert response.status_code == 200, response.text
            assert response.json()["window_state"] == ("inactive" if inactive else "ready")
            assert response.json()["queued_tasks"] == response.json()["running_tasks"] == 1
    assert not hasattr(app.state, "company_profile_http_tasks")
    assert snapshot(tmp_path) == before
    for call in calls:
        call.assert_not_called()


@pytest.mark.asyncio
async def test_authentication_and_missing_configuration_never_install(tmp_path, monkeypatch):
    calls = forbid_get_side_effects(monkeypatch)
    app = app_for()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline") as client:
        monkeypatch.delenv("QUOTE_COMPANY_PROFILE_TASK_TOKEN")
        response = await client.get(URL, headers=AUTH)
        assert response.status_code == 503
        assert response.json()["detail"] == "company_profile_task_credential_not_configured"
        monkeypatch.setenv("QUOTE_COMPANY_PROFILE_TASK_TOKEN", "6gn-offline-token")
        for headers in ({}, {"Authorization": "Bearer wrong"}):
            response = await client.get(URL, headers=headers)
            assert response.status_code == 401
            assert response.headers["www-authenticate"] == "Bearer"
        response = await client.get(URL, headers=AUTH)
        assert response.status_code == 503
        assert response.json()["detail"] == "company_profile_tasks_unavailable"
        policy_file = tmp_path / "invalid.json"
        policy_file.write_text("{}")
        monkeypatch.setenv("QUOTE_COMPANY_PROFILE_TASK_POLICY", str(policy_file))
        assert (await client.get(URL, headers=AUTH)).status_code == 503
    assert not hasattr(app.state, "company_profile_http_tasks")
    for call in calls:
        call.assert_not_called()


@pytest.mark.asyncio
async def test_uninstalled_policy_get_does_not_create_pins_or_database(tmp_path, monkeypatch):
    policy = policy_for(tmp_path)
    policy.output_root.mkdir()
    policy_file = tmp_path / "policy.json"
    policy_file.write_text(policy.model_dump_json())
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_TASK_POLICY", str(policy_file))
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT", str(policy.output_root))
    before = snapshot(tmp_path)
    calls = forbid_get_side_effects(monkeypatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for()), base_url="http://offline") as client:
        assert (await client.get(URL, headers=AUTH)).status_code == 503
    assert not policy.checkpoint_root.exists()
    assert snapshot(tmp_path) == before
    for call in calls:
        call.assert_not_called()


def test_old_task_status_shape_and_historical_allowance_remain_bound(tmp_path, monkeypatch):
    previous = policy_for(tmp_path, limit=1)
    old = CompanyProfileHttpTasks(previous)
    task_id = seed(old, ["completed"])[0]
    data = previous.model_dump(mode="json")
    data.update(policy_id="successor", max_submissions=3)
    data["template"]["checkpoint_root"] = str(tmp_path / "next-checkpoint")
    successor = CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(data))
    paths = tmp_path / "previous.json", tmp_path / "successor.json"
    for path, policy in zip(paths, (previous, successor)):
        path.write_text(policy.model_dump_json())
    http_tasks.activate_successor_window(previous_policy_file=paths[0], successor_policy_file=paths[1],
                                         expected_previous_sha256=previous.sha256)
    new = CompanyProfileHttpTasks(successor)
    monkeypatch.setattr(new.reader, "research_profiles", lambda _: {"profiles": []})
    status = new.status(task_id)
    assert status["schema_version"] == "company_profile_http_task.v1"
    assert status["policy_id"] == previous.policy_id and status["policy_sha256"] == previous.sha256
    assert status["allowance"] == {
        "max_submissions": 1, "accepted_submissions": 1, "remaining_submissions": 0,
        "per_task": {"seconds": 180.0, "tokens": 1000000, "physical_requests": 10},
        "aggregate_ceiling": {"seconds": 180.0, "tokens": 1000000, "physical_requests": 10}}
    assert set(status) == {"schema_version", "task_id", "request_id", "action", "state", "status_url",
        "result_url", "research_only", "production_authorization", "instrument_ids", "created_at", "updated_at",
        "policy_id", "policy_sha256", "requested_items", "allowance", "completed_items", "available_profiles",
        "saved_readings", "produced_readings", "execution_state", "failure_code"}
    assert new.result(task_id) == {**status,
        "result_semantics": "current_saved_research_profiles_not_a_quality_certificate",
        "result": {"profiles": []}}
    window = CompanyProfileHttpTasks.window_status(new.policy, installed_pin=new._pin)
    assert window["policy_id"] == "successor" and window["allowance"]["accepted_submissions"] == 0
    assert CompanyProfileHttpTasks.window_status(old.policy, installed_pin=old._pin)["window_state"] == "inactive"
