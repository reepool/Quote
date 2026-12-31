"""Offline AST & behavioral gates for Stage 3B control-flow purification (ARCH-19)."""

from __future__ import annotations

import ast
import asyncio
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi.responses import JSONResponse

from api.app import app
from api.middleware import RateLimitMiddleware
from api.route_profiles import (
    RouteErrorProfile,
    resolve_route_policy,
)
from runtime.bootstrap import AppRuntime, RuntimeCapabilities, RuntimeMode

REPO_ROOT = Path(__file__).resolve().parents[3]


def _parse_ast(rel_path: str) -> ast.Module:
    source = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
    return ast.parse(source, filename=rel_path)


def _trusted_config(scopes: list[str] | None = None):
    return SimpleNamespace(
        modules={
            "official_announcement_assets": {
                "permissions": {
                    "trusted_identity_enabled": True,
                    "principals": [
                        {
                            "principal": "alice",
                            "token_env": "TEST_CFP_TOKEN",
                            "scopes": scopes
                            or [
                                "annual_report_assets:acquire",
                                "annual_report_assets:read_content",
                                "annual_report_assets:operator",
                                "business_profile:diagnostic",
                            ],
                        }
                    ],
                }
            }
        }
    )


@pytest.mark.unit
def test_main_has_zero_company_profile_only_special_case():
    tree = _parse_ast("main.py")
    bad_hits: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.arg) and node.arg == "company_profile_only":
            bad_hits.append(f"arg:{node.lineno}")
        elif isinstance(node, ast.Name) and node.id == "company_profile_only":
            bad_hits.append(f"name:{node.lineno}")
        elif isinstance(node, ast.keyword) and node.arg == "company_profile_only":
            bad_hits.append(f"kw:{node.lineno}")
        elif isinstance(node, ast.Constant) and node.value == "company_profile_only":
            bad_hits.append(f"const:{node.lineno}")
    assert bad_hits == [], f"company_profile_only remains in main.py: {bad_hits}"


@pytest.mark.unit
@pytest.mark.parametrize("rel_path", ["api/app.py", "api/middleware.py"])
def test_api_skeletons_have_zero_business_path_literal_matching(rel_path: str):
    tree = _parse_ast(rel_path)
    forbidden_fragments = (
        "/annual-report",
        "/business-profile",
        "/commodity-exposures",
    )
    bad_literals: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            val = node.value
            if val in {"annual-report", "business-profile"}:
                bad_literals.append((node.lineno, val))
            elif any(frag in val for frag in forbidden_fragments):
                bad_literals.append((node.lineno, val))
    assert bad_literals == [], (
        f"Business path literal matching remains in {rel_path}: {bad_literals}"
    )


@pytest.mark.unit
def test_scheduler_has_zero_company_profile_or_operator_closure_imports():
    tree = _parse_ast("scheduler/scheduler.py")
    forbidden_imports: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if "company_profile" in mod or "operator_closure" in mod:
                forbidden_imports.append((node.lineno, mod))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if "company_profile" in alias.name or "operator_closure" in alias.name:
                    forbidden_imports.append((node.lineno, alias.name))
    assert forbidden_imports == [], (
        f"Forbidden imports remain in scheduler/scheduler.py: {forbidden_imports}"
    )


@pytest.mark.unit
def test_runtime_capabilities_for_domains_initializes_only_declared_storage():
    caps = RuntimeCapabilities.for_domains(("company_profile",))
    assert caps.domains == frozenset({"company_profile"})
    assert caps.include_data_sources is False
    assert caps.seed_master_data is False
    assert caps.load_progress is False
    assert caps.read_only_storage is False

    dm = SimpleNamespace(
        research_storage=object(),
        _initialize_research_storage=Mock(),
        initialize=AsyncMock(side_effect=AssertionError("must not call full init")),
    )

    async def _run():
        runtime = AppRuntime()
        await runtime.initialize(mode=RuntimeMode.CLI, capabilities=caps, data_manager=dm)
        assert runtime.initialized is True
        assert runtime.capabilities == caps
        await runtime.initialize(mode=RuntimeMode.CLI, capabilities=caps, data_manager=dm)

    asyncio.run(_run())
    dm._initialize_research_storage.assert_called_once_with()
    dm.initialize.assert_not_awaited()


@pytest.mark.unit
def test_main_config_check_subcommand_json_and_help():
    help_proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "--help"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert help_proc.returncode == 0
    assert "config-check" in help_proc.stdout

    check_proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "config-check", "--json"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert check_proc.returncode in {0, 1}
    payload = json.loads(check_proc.stdout)
    assert "ok" in payload
    assert payload.get("config_dir", "config") == "config"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_declarative_route_policy_preserves_error_envelope_and_auth(monkeypatch):
    from fastapi import HTTPException
    from api.app import annual_report_http_exception_handler

    monkeypatch.setenv("TEST_CFP_TOKEN", "secret-cfp-token")
    monkeypatch.setattr(
        "api.middleware.config_manager.get_research_config",
        lambda: _trusted_config(["annual_report_assets:read_content"]),
    )

    # Direct HTTPException handler preserves annual_report_error.v1 envelope on AR routes
    fake_ar_req = SimpleNamespace(
        url=SimpleNamespace(path="/api/v1/research/annual-report-missing-endpoint"),
        scope={"path": "/api/v1/research/annual-report-missing-endpoint", "method": "GET"},
        method="GET",
    )
    handled_ar = await annual_report_http_exception_handler(
        fake_ar_req, HTTPException(status_code=404, detail="missing")
    )
    assert handled_ar.status_code == 404
    assert json.loads(handled_ar.body)["schema_version"] == "annual_report_error.v1"

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Authenticated validation error on ensure POST uses annual_report_error.v1
        invalid_ensure = await client.post(
            "/api/v1/research/company/600000.SH/annual-reports/ensure",
            headers={"Authorization": "Bearer secret-cfp-token"},
            json={"fiscal_year": "not-an-int"},
        )
        assert invalid_ensure.status_code == 422
        assert invalid_ensure.json()["schema_version"] == "annual_report_error.v1"
        assert invalid_ensure.json()["error_code"] == "invalid_request"

        # 2. Protected ensure POST requires bearer auth
        ensure_unauth = await client.post(
            "/api/v1/research/company/600000.SH/annual-reports/ensure",
            json={"fiscal_year": 2024},
        )
        assert ensure_unauth.status_code == 401
        assert ensure_unauth.json()["schema_version"] == "annual_report_error.v1"
        assert ensure_unauth.json()["error_code"] == "authentication_required"

        # 3. OPTIONS bypasses trusted-identity auth
        options_resp = await client.options(
            "/api/v1/research/company/600000.SH/annual-reports/ensure"
        )
        assert options_resp.status_code != 401

        # 4. Readiness ?operator=invalid triggers trusted-identity auth
        readiness_unauth = await client.get(
            "/api/v1/research/annual-report-assets/readiness?operator=invalid"
        )
        assert readiness_unauth.status_code == 401
        assert readiness_unauth.json()["schema_version"] == "annual_report_error.v1"

        # 5. Diagnostic scope checks remain enforced on business-profile & commodity-exposures
        bp_denied = await client.get(
            "/api/v1/research/company/601088.SH/business-profile?include_candidates=true",
            headers={"Authorization": "Bearer secret-cfp-token"},
        )
        assert bp_denied.status_code == 403
        assert bp_denied.json()["error_code"] == "permission_denied"
        assert bp_denied.json()["message"] == "business-profile diagnostic permission is missing"

        ce_denied = await client.get(
            "/api/v1/research/company/601088.SH/commodity-exposures?include_candidates=true",
            headers={"Authorization": "Bearer secret-cfp-token"},
        )
        assert ce_denied.status_code == 403
        assert ce_denied.json()["error_code"] == "permission_denied"

        hist_unauth = await client.get(
            "/api/v1/research/company/601088.SH/business-profile/history"
        )
        assert hist_unauth.status_code == 401

        # 6. Non-annual-report 404 retains FastAPI default error format
        default_missing = await client.get("/api/v1/no-such-endpoint-anywhere")
        assert default_missing.status_code == 404
        assert "schema_version" not in default_missing.json()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_rate_limit_and_busy_responses_follow_route_error_profile():
    mw = RateLimitMiddleware(
        app=lambda scope, receive, send: None,
        requests_per_minute=1,
        protected_paths={
            "/api/v1/research/company": {
                "active_limit": 1,
                "queue_limit": 0,
                "queue_timeout_seconds": 0.0,
                "busy_status_code": 503,
                "retry_after_seconds": 7,
            }
        },
    )

    async def ok_next(request):
        return JSONResponse({"ok": True})

    ar_req = SimpleNamespace(
        client=SimpleNamespace(host="127.0.0.1"),
        url=SimpleNamespace(path="/api/v1/research/company/600000.SH/annual-reports/ensure"),
    )
    assert (await mw.dispatch(ar_req, ok_next)).status_code == 200
    ar_429 = await mw.dispatch(ar_req, ok_next)
    assert ar_429.status_code == 429
    assert ar_429.headers["retry-after"] == "60"
    ar_429_body = json.loads(ar_429.body)
    assert ar_429_body["schema_version"] == "annual_report_error.v1"
    assert ar_429_body["error_code"] == "rate_limit_exceeded"
    assert ar_429_body["retryable"] is True

    # Business-profile keeps default rate-limit envelope (not annual_report_error.v1)
    bp_req = SimpleNamespace(
        client=SimpleNamespace(host="127.0.0.2"),
        url=SimpleNamespace(path="/api/v1/research/company/600000.SH/business-profile"),
    )
    assert (
        resolve_route_policy(bp_req).error_profile == RouteErrorProfile.ANNUAL_REPORT_V1
    )
    assert (
        resolve_route_policy(bp_req).rate_limit_error_profile == RouteErrorProfile.DEFAULT
    )
    assert (await mw.dispatch(bp_req, ok_next)).status_code == 200
    bp_429 = await mw.dispatch(bp_req, ok_next)
    assert bp_429.status_code == 429
    bp_429_body = json.loads(bp_429.body)
    assert bp_429_body["schema_version"] == "quote_api_error.v1"
    assert bp_429_body["error_code"] == "RATE_LIMIT_EXCEEDED"

    # 503 busy response on annual-report route uses annual_report_error.v1
    mw_busy = RateLimitMiddleware(
        app=lambda scope, receive, send: None,
        requests_per_minute=100,
        protected_paths={
            "/api/v1/research/company": {
                "active_limit": 1,
                "queue_limit": 0,
                "queue_timeout_seconds": 0.0,
                "busy_status_code": 503,
                "retry_after_seconds": 7,
            }
        },
    )
    await mw_busy.semaphores["/api/v1/research/company"].acquire()
    mw_busy.active_counts["/api/v1/research/company"] = 1
    try:
        busy_resp = await mw_busy.dispatch(ar_req, ok_next)
    finally:
        mw_busy.active_counts["/api/v1/research/company"] = 0
        mw_busy.semaphores["/api/v1/research/company"].release()
    assert busy_resp.status_code == 503
    assert busy_resp.headers["retry-after"] == "7"
    busy_body = json.loads(busy_resp.body)
    assert busy_body["schema_version"] == "annual_report_error.v1"
    assert busy_body["error_code"] == "ADMISSION_QUEUE_FULL"
    assert busy_body["retryable"] is True


@pytest.mark.unit
def test_scheduler_retired_jobs_declared_in_config_and_enforced():
    from research.company_profile.operator_closure import RETIRED_OPERATOR_ENTRIES
    from scheduler.scheduler import (
        TaskScheduler,
        _refuse_if_retired,
        _resolve_job_lifecycle_state,
    )

    cfg = json.loads((REPO_ROOT / "config/05_scheduler.json").read_text(encoding="utf-8"))
    scheduler_cfg = cfg["scheduler_config"]
    retired_jobs = scheduler_cfg["retired_jobs"]
    jobs = scheduler_cfg["jobs"]

    assert set(retired_jobs.keys()) == set(RETIRED_OPERATOR_ENTRIES)
    for name in RETIRED_OPERATOR_ENTRIES:
        assert name not in jobs
        entry = retired_jobs[name]
        assert entry["lifecycle_state"] == "retired"
        assert entry["replacement"] == "company_profile_common_core"
        assert "disconnected" in entry["reason"]

    # Direct refusal works via declarative config (without importing operator_closure)
    scheduler_cls = TaskScheduler.__closure__[0].cell_contents
    fake_sched = SimpleNamespace(
        job_config_manager=SimpleNamespace(get_job_config=lambda job_id: None)
    )
    for job_id in RETIRED_OPERATOR_ENTRIES:
        with pytest.raises(ValueError, match="disconnected"):
            asyncio.run(scheduler_cls.execute_job_direct(fake_sched, job_id))

    # JobConfig-level lifecycle_state="retired" is also enforced even if absent from retired_jobs
    custom_retired = SimpleNamespace(lifecycle_state="retired", manual_only=False)
    assert _resolve_job_lifecycle_state("custom_old_job", custom_retired, {}) == "retired"
    fake_custom = SimpleNamespace(
        job_config_manager=SimpleNamespace(
            get_job_config=lambda job_id: custom_retired if job_id == "custom_old_job" else None
        )
    )
    with pytest.raises(ValueError, match="retired"):
        asyncio.run(scheduler_cls.execute_job_direct(fake_custom, "custom_old_job"))
    _refuse_if_retired("daily_data_update")
