"""Unit tests for Stage 4B API security, health probes, error envelopes, validation, and sync runs."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from api.app import _evaluate_readiness, app
from api.errors import APP_VERSION, ApiErrorCode, STANDARD_ERROR_SCHEMA_VERSION
from api.routers import research_commodity
from api.security import (
    COMPANY_PROFILE_TASK_TOKEN_ENV,
    DEFAULT_AUTH_TOKENS_ENV,
    ENFORCEMENT_MODE_ENV,
)
from config.schemas import (
    CANONICAL_DIRECT_ENV_VARS,
    SECRET_ENV_VARS,
    validate_config_directory,
)
from runtime.bootstrap import RuntimeMode

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / "config"

PROTECTED_POST_ENDPOINTS = [
    ("POST", "/api/v1/instruments/hkex/master/manual-review", "review", {"instrument_id": "00700.HKEX", "action": "confirm_active", "effective_date": "2026-01-01", "reason": "ok"}),
    ("POST", "/api/v1/research/valuation/dcf/assumptions/refresh", "write", None),
    ("POST", "/api/v1/research/commodities/policy-candidates/review?candidate_ref=abc12345&decision=approved", "review", None),
    ("POST", "/api/v1/research/commodities/policy-candidates/abc12345/review?decision=approved", "review", None),
    ("POST", "/api/v1/research/commodities/series-catalog-sync?dry_run=true", "sync", None),
    ("POST", "/api/v1/research/commodities/policy-discovery?dry_run=true", "sync", None),
    ("POST", "/api/v1/research/commodities/price-sync?dry_run=true", "sync", None),
    ("POST", "/api/v1/research/commodities/calendar-governance?start_date=2026-01-01&end_date=2026-01-02&dry_run=true", "sync", None),
    ("POST", "/api/v1/research/futures/calendar/official-backfill?dry_run=true", "sync", None),
    ("POST", "/api/v1/corporate-actions/resolution-reviews", "review", {"source_event_key": "k1", "decision": "approved"}),
    ("POST", "/api/v1/corporate-actions/resolution-reviews/asymmetric-override", "review", {"source_event_key": "k1"}),
    ("POST", "/api/v1/corporate-actions/resolution-reviews/batch", "review", {"items": []}),
    ("POST", "/api/v1/data/update", "write", {"exchanges": ["SSE"]}),
    ("POST", "/api/v1/data/download/historical", "write", {"exchanges": ["SSE"], "start_date": "2026-01-01", "end_date": "2026-01-02"}),
    ("POST", "/api/v1/gaps/fill", "write", {"exchange": "SSE"}),
    ("POST", "/api/v1/data/validate", "write", {"instrument_ids": ["000001.SZSE"], "start_date": "2026-01-01", "end_date": "2026-01-02"}),
    ("POST", "/api/v1/research/tasks/runs/nonexistent/cancel", "sync", None),
]


@pytest.fixture(scope="module")
def client():
    return TestClient(app)


def _post(client: TestClient, path: str, body=None, headers=None):
    kwargs = {"headers": headers or {}}
    if body is not None:
        kwargs["json"] = body
    return client.post(path, **kwargs)


@pytest.mark.unit
def test_api_typed_config_cors_and_env_compat():
    raw = json.loads((CONFIG_DIR / "07_api.json").read_text(encoding="utf-8"))
    api_cfg = raw["api_config"]
    assert api_cfg["auth"]["enforcement_mode"] == "audit_log"
    assert api_cfg["auth"]["allow_trusted_identity_headers"] is True
    assert "*" not in api_cfg["cors_origins"]
    assert "http://localhost:3000" in api_cfg["cors_origins"]
    assert "http://127.0.0.1:8000" in api_cfg["cors_origins"]

    settings = validate_config_directory(CONFIG_DIR, env={})
    assert settings.api.auth.enforcement_mode == "audit_log"
    assert settings.api.auth.allow_trusted_identity_headers is True
    assert "QUOTE_API_AUTH_TOKENS" in settings.api.auth.token_env_vars
    assert "QUOTE_COMPANY_PROFILE_TASK_TOKEN" in settings.api.auth.token_env_vars
    assert settings.api.rate_limit.max_tracked_keys >= 100

    assert "QUOTE_API_AUTH_ENFORCEMENT_MODE" in CANONICAL_DIRECT_ENV_VARS
    assert "QUOTE_API_AUTH_TOKENS" in CANONICAL_DIRECT_ENV_VARS
    assert "QUOTE_API_CORS_ORIGINS" in CANONICAL_DIRECT_ENV_VARS
    assert "QUOTE_API_AUTH_TOKENS" in SECRET_ENV_VARS

    enforced = validate_config_directory(
        CONFIG_DIR,
        env={"QUOTE_API_AUTH_ENFORCEMENT_MODE": "enforce"},
    )
    assert enforced.api.auth.enforcement_mode == "enforce"


@pytest.mark.unit
def test_single_app_version_across_all_metadata_and_probes(client):
    assert app.version == APP_VERSION
    assert client.get("/").json()["version"] == APP_VERSION
    assert client.get("/health").json()["version"] == APP_VERSION
    assert client.get("/health/live").json()["version"] == APP_VERSION
    with patch("api.app._evaluate_readiness", return_value=(True, {"database_quotes": {"status": "ok", "required": True}})):
        ready_resp = client.get("/health/ready")
    assert ready_resp.status_code == 200
    assert ready_resp.json()["version"] == APP_VERSION


@pytest.mark.unit
def test_standard_error_envelope_and_annual_report_v1_preservation(client):
    # Ordinary 404 uses quote_api_error.v1 and keeps detail
    mock_dm = MagicMock()
    mock_dm.db_ops.get_instrument_by_symbol = AsyncMock(return_value=None)
    with patch("api.routes.data_manager", mock_dm):
        resp_404 = client.get("/api/v1/instruments/symbol/NOPE")
    assert resp_404.status_code == 404
    body_404 = resp_404.json()
    assert body_404["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
    assert body_404["error_code"] == ApiErrorCode.NOT_FOUND.value
    assert body_404["detail"] == "Instrument not found"
    assert "timestamp" in body_404
    assert "details" in body_404

    # Ordinary 422 uses quote_api_error.v1 and keeps detail
    resp_422 = client.get("/api/v1/instruments?limit=0")
    assert resp_422.status_code == 422
    body_422 = resp_422.json()
    assert body_422["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
    assert body_422["error_code"] == ApiErrorCode.VALIDATION_ERROR.value
    assert isinstance(body_422["detail"], list)
    assert body_422["details"]["errors"]

    # Annual report v1 route keeps annual_report_error.v1 untouched
    resp_ar = client.get("/api/v1/research/company/600000.SH/annual-report-assets/readiness?operator=1")
    assert resp_ar.status_code in {401, 503}
    body_ar = resp_ar.json()
    assert body_ar["schema_version"] == "annual_report_error.v1"
    assert "retryable" in body_ar
    assert "detail" not in body_ar


@pytest.mark.unit
@pytest.mark.parametrize("method,path,required_scope,body", PROTECTED_POST_ENDPOINTS)
def test_all_protected_post_routes_enforce_401_and_403_and_allow_valid_scope(
    client, monkeypatch, method, path, required_scope, body
):
    monkeypatch.setenv(ENFORCEMENT_MODE_ENV, "enforce")
    monkeypatch.setenv(
        DEFAULT_AUTH_TOKENS_ENV,
        f"ops_ok:tok_ok:{required_scope},ops_wrong:tok_wrong:unrelated_scope",
    )
    monkeypatch.delenv(COMPANY_PROFILE_TASK_TOKEN_ENV, raising=False)

    # 401 when unauthenticated
    unauth = _post(client, path, body=body)
    assert unauth.status_code == 401, (path, unauth.status_code, unauth.text)
    assert unauth.json()["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
    assert unauth.json()["error_code"] == ApiErrorCode.UNAUTHORIZED.value
    assert "detail" in unauth.json()

    # 403 when authenticated with wrong scope
    forbidden = _post(
        client,
        path,
        body=body,
        headers={"Authorization": "Bearer tok_wrong"},
    )
    assert forbidden.status_code == 403, (path, forbidden.status_code, forbidden.text)
    assert forbidden.json()["error_code"] == ApiErrorCode.FORBIDDEN.value

    # Passes auth gate with matching scope (route may return 200/400/404/422/500 depending on mock state)
    mock_dm = MagicMock()
    mock_dm.db_ops.get_daily_quotes = AsyncMock(return_value=[])
    for method_name in (
        "append_hkex_manual_review_evidence",
        "refresh_research_dcf_assumptions",
        "review_special_commodity_policy_candidate",
        "run_special_commodity_series_catalog_sync",
        "run_special_commodity_policy_discovery",
        "run_special_commodity_price_sync",
        "run_special_commodity_calendar_governance",
        "run_futures_official_calendar_backfill",
        "review_cninfo_corporate_action_resolution",
        "review_cninfo_asymmetric_manual_override",
        "review_cninfo_corporate_action_resolutions_batch",
    ):
        setattr(mock_dm, method_name, AsyncMock(return_value={"status": "ok"}))

    with (
        patch("api.routes.data_manager", mock_dm),
        patch("fastapi.BackgroundTasks.add_task", return_value=None),
        patch.object(research_commodity, "_get_scheduler_instance", return_value=None),
    ):
        authed = _post(
            client,
            path,
            body=body,
            headers={"Authorization": "Bearer tok_ok"},
        )
    assert authed.status_code not in {401, 403}, (path, authed.status_code, authed.text)


@pytest.mark.unit
def test_audit_log_mode_warns_without_blocking_and_get_routes_stay_open(client, monkeypatch, caplog):
    monkeypatch.setenv(ENFORCEMENT_MODE_ENV, "audit_log")
    monkeypatch.delenv(DEFAULT_AUTH_TOKENS_ENV, raising=False)
    monkeypatch.delenv(COMPANY_PROFILE_TASK_TOKEN_ENV, raising=False)

    mock_dm = MagicMock()
    mock_dm.run_special_commodity_series_catalog_sync = AsyncMock(return_value={"status": "ok", "dry_run": True})
    mock_dm.db_ops.get_instruments_with_filters = AsyncMock(return_value=[])

    with caplog.at_level(logging.WARNING):
        with patch("api.routes.data_manager", mock_dm):
            resp = client.post("/api/v1/research/commodities/series-catalog-sync?dry_run=true")
    assert resp.status_code == 200
    assert any("[API.AuthAudit]" in rec.message for rec in caplog.records)

    # Read-only GET endpoints remain untouched even in enforce mode
    monkeypatch.setenv(ENFORCEMENT_MODE_ENV, "enforce")
    with patch("api.routes.data_manager", mock_dm):
        assert client.get("/health").status_code == 200
        assert client.get("/health/live").status_code == 200
        assert client.get("/api/v1/instruments").status_code == 200


@pytest.mark.unit
def test_credential_mechanisms_api_key_legacy_header_task_token_and_trusted_header(client, monkeypatch):
    monkeypatch.setenv(ENFORCEMENT_MODE_ENV, "enforce")
    monkeypatch.setenv(DEFAULT_AUTH_TOKENS_ENV, "bare_tok,admin_p:admin_tok,sync_p:sync_tok:sync")
    monkeypatch.setenv(COMPANY_PROFILE_TASK_TOKEN_ENV, "cp_task_secret")

    mock_dm = MagicMock()
    mock_dm.run_special_commodity_series_catalog_sync = AsyncMock(return_value={"status": "ok", "dry_run": True})

    with patch("api.routes.data_manager", mock_dm):
        assert client.post("/api/v1/research/commodities/series-catalog-sync", headers={"X-API-Key": "bare_tok"}).status_code == 200
        assert client.post("/api/v1/research/commodities/series-catalog-sync", headers={"X-API-Key": "admin_tok"}).status_code == 200
        assert client.post("/api/v1/research/commodities/series-catalog-sync", headers={"X-Quote-Task-Token": "sync_tok"}).status_code == 200
        assert client.post("/api/v1/research/commodities/series-catalog-sync", headers={"Authorization": "Bearer cp_task_secret"}).status_code == 200

        # Trusted identity header matched against configured official_announcement_assets principals
        fake_research_cfg = SimpleNamespace(
            modules={
                "official_announcement_assets": {
                    "permissions": {
                        "principals": [
                            {"principal": "scheduler_ops", "token_env": "TEST_UNUSED_ENV", "scopes": ["sync"]},
                        ]
                    }
                }
            }
        )
        with patch("api.security.config_manager.get_research_config", return_value=fake_research_cfg):
            assert client.post(
                "/api/v1/research/commodities/series-catalog-sync",
                headers={"X-Quote-Principal": "scheduler_ops"},
            ).status_code == 200
            assert client.post(
                "/api/v1/research/commodities/series-catalog-sync",
                headers={"X-Quote-Principal": "unknown_principal"},
            ).status_code == 401


@pytest.mark.unit
def test_health_probes_ready_and_degraded_scenarios(client, tmp_path, monkeypatch):
    quotes_db = tmp_path / "quotes.db"
    research_db = tmp_path / "research.db"
    for db_file in (quotes_db, research_db):
        with contextlib.closing(sqlite3.connect(str(db_file))) as conn:
            conn.execute("CREATE TABLE t (id INTEGER)")
            conn.commit()
    quotebak_dir = tmp_path / "QuoteBak"
    quotebak_dir.mkdir()

    def _db_path(domain: str) -> str:
        return str(quotes_db if domain == "quotes" else research_db)

    monkeypatch.setenv("TMPDIR", str(quotebak_dir))
    readonly_rt = SimpleNamespace(mode=RuntimeMode.API_READONLY, _scheduler_monitor=None)
    with (
        patch("api.app.config_manager.get_database_path", side_effect=_db_path),
        patch("runtime.bootstrap.get_app_runtime", return_value=readonly_rt),
    ):
        ready, checks = _evaluate_readiness()
        assert ready is True
        assert checks["database_quotes"]["status"] == "ok"
        assert checks["database_research"]["status"] == "ok"
        assert checks["quotebak_storage"]["status"] == "ok"
        assert checks["scheduler"]["status"] == "skipped_readonly_api"
        resp = client.get("/health/ready")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ready"

        # Degraded DB -> 503 naming database_research
        research_db.unlink()
        resp_db_bad = client.get("/health/ready")
        assert resp_db_bad.status_code == 503
        assert resp_db_bad.json()["status"] == "degraded"
        assert resp_db_bad.json()["checks"]["database_research"]["status"] == "degraded"

    # Restore DB, break QuoteBak dir -> 503 naming quotebak_storage
    with contextlib.closing(sqlite3.connect(str(research_db))) as conn:
        conn.execute("CREATE TABLE t (id INTEGER)")
        conn.commit()
    monkeypatch.setenv("TMPDIR", str(tmp_path / "missing_quotebak"))
    with (
        patch("api.app.config_manager.get_database_path", side_effect=_db_path),
        patch("runtime.bootstrap.get_app_runtime", return_value=readonly_rt),
    ):
        resp_bak_bad = client.get("/health/ready")
        assert resp_bak_bad.status_code == 503
        assert resp_bak_bad.json()["checks"]["quotebak_storage"]["status"] == "degraded"

    # Full mode with stopped scheduler -> 503 naming scheduler
    monkeypatch.setenv("TMPDIR", str(quotebak_dir))
    full_rt_bad = SimpleNamespace(
        mode=RuntimeMode.FULL,
        _scheduler_monitor=SimpleNamespace(is_running=False),
    )
    with (
        patch("api.app.config_manager.get_database_path", side_effect=_db_path),
        patch("runtime.bootstrap.get_app_runtime", return_value=full_rt_bad),
    ):
        resp_sched_bad = client.get("/health/ready")
        assert resp_sched_bad.status_code == 503
        assert resp_sched_bad.json()["checks"]["scheduler"]["status"] == "degraded"


@pytest.mark.unit
def test_post_data_validate_runs_real_checks(client):
    dataset = {
        "000001.SZSE": [
            {"time": "2026-01-02", "instrument_id": "000001.SZSE", "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.5, "volume": 1000},
            {"time": "2026-01-03", "instrument_id": "000001.SZSE", "open": 10.5, "high": 11.2, "low": 10.2, "close": 10.9, "volume": 1200},
        ],
        "000002.SZSE": [
            # Invalid OHLC relationship: high < close
            {"time": "2026-01-02", "instrument_id": "000002.SZSE", "open": 10.0, "high": 10.1, "low": 9.5, "close": 11.0, "volume": 500},
        ],
        "000003.SZSE": [],
        "000004.SZSE": [
            {"time": "2026-01-02", "instrument_id": "000004.SZSE", "open": 10.0, "high": 10.5, "low": 9.8, "close": 10.0, "volume": 100},
            # Outlier jump > 50%
            {"time": "2026-01-03", "instrument_id": "000004.SZSE", "open": 18.0, "high": 19.0, "low": 17.5, "close": 18.5, "volume": 200},
        ],
    }

    async def _fake_quotes(**kwargs):
        return dataset.get(kwargs["instrument_id"], [])

    mock_dm = MagicMock()
    mock_dm.db_ops.get_daily_quotes = AsyncMock(side_effect=_fake_quotes)

    with patch("api.routes.data_manager", mock_dm):
        resp = client.post(
            "/api/v1/data/validate",
            json={
                "instrument_ids": list(dataset.keys()),
                "start_date": "2026-01-01",
                "end_date": "2026-01-10",
                "validation_type": "all",
                "strict_mode": False,
            },
        )
        strict_resp = client.post(
            "/api/v1/data/validate",
            json={
                "instrument_ids": ["000004.SZSE"],
                "start_date": "2026-01-01",
                "end_date": "2026-01-10",
                "validation_type": "all",
                "strict_mode": True,
            },
        )

    assert resp.status_code == 200
    data = resp.json()
    assert data["total_instruments_checked"] == 4
    assert data["passed_validations"] == 2  # 000001 and 000004 (warning only in non-strict)
    assert data["failed_validations"] == 2  # 000002 (OHLC) and 000003 (missing)
    assert data["quality_scores"]["000001.SZSE"] == 1.0
    assert data["quality_scores"]["000002.SZSE"] == 0.0
    assert data["quality_scores"]["000003.SZSE"] == 0.0
    assert data["quality_scores"]["000004.SZSE"] < 1.0
    assert data["processing_time"] >= 0.0

    assert strict_resp.status_code == 200
    assert strict_resp.json()["failed_validations"] == 1


@pytest.mark.unit
def test_managed_async_sync_runs_dedup_track_and_cancel():
    async def _scenario():
        gate = asyncio.Event()
        calls = 0

        async def _slow_sync(dry_run: bool = False):
            nonlocal calls
            calls += 1
            await gate.wait()
            return {"ok": True, "dry_run": dry_run, "calls": calls}

        registry = research_commodity._ManagedSyncRunRegistry()
        first = await registry.submit("commodity_price_sync", _slow_sync, {"dry_run": True})
        assert first["status"] == "accepted"
        assert first["deduplicated"] is False
        run_id = first["run_id"]

        # Concurrent duplicate submission deduplicates
        dup = await registry.submit("commodity_price_sync", _slow_sync, {"dry_run": True})
        assert dup["status"] == "duplicate"
        assert dup["deduplicated"] is True
        assert dup["run_id"] == run_id

        # Cancel terminates active run
        cancelled = registry.cancel(run_id)
        assert cancelled is not None
        assert cancelled["state"] == "cancelled"
        assert cancelled["cancel_requested"] is True
        await asyncio.sleep(0)

        # After cancellation, new run with same args is accepted and completes cleanly
        second = await registry.submit("commodity_price_sync", _slow_sync, {"dry_run": True})
        assert second["status"] == "accepted"
        assert second["run_id"] != run_id
        gate.set()
        await asyncio.sleep(0.05)
        done = registry.get_run(second["run_id"])
        assert done is not None
        assert done["state"] == "succeeded"
        assert done["result"]["ok"] is True

    asyncio.run(_scenario())


@pytest.mark.unit
def test_sync_route_delegates_to_scheduler_managed_hook_when_present(client):
    fake_scheduler = SimpleNamespace(
        submit_managed_job=AsyncMock(return_value={"status": "accepted", "run_id": "sched_42", "job_name": "commodity_series_catalog_sync"}),
        get_managed_run=MagicMock(return_value={"run_id": "sched_42", "state": "running"}),
        cancel_managed_job=MagicMock(return_value={"run_id": "sched_42", "state": "cancelled"}),
    )
    mock_dm = MagicMock()
    mock_dm.run_special_commodity_series_catalog_sync = AsyncMock(return_value={"status": "ok"})

    with (
        patch("api.routes.data_manager", mock_dm),
        patch.object(research_commodity, "_get_scheduler_instance", return_value=fake_scheduler),
    ):
        sub = client.post("/api/v1/research/commodities/series-catalog-sync?async_run=true&dry_run=true")
        assert sub.status_code == 200
        assert sub.json()["run_id"] == "sched_42"
        fake_scheduler.submit_managed_job.assert_awaited_once()

        status = client.get("/api/v1/research/tasks/runs/sched_42")
        assert status.status_code == 200
        assert status.json()["state"] == "running"

        cancel = client.post("/api/v1/research/tasks/runs/sched_42/cancel")
        assert cancel.status_code == 200
        assert cancel.json()["state"] == "cancelled"


@pytest.mark.unit
@pytest.mark.parametrize(
    "exc,expected_status,expected_code,expected_legacy_error",
    [
        (ValueError("bad value"), 422, "VALIDATION_ERROR", "Validation Error"),
        (PermissionError("denied"), 403, "PERMISSION_ERROR", "Permission Denied"),
        (FileNotFoundError("missing"), 404, "NOT_FOUND", "Not Found"),
        (RuntimeError("boom"), 500, "INTERNAL_ERROR", "Internal Server Error"),
    ],
)
def test_error_handling_middleware_emits_standard_envelope(
    exc, expected_status, expected_code, expected_legacy_error
):
    from api.middleware import ErrorHandlingMiddleware

    mw = ErrorHandlingMiddleware(app=lambda scope, receive, send: None)
    req = SimpleNamespace(url=SimpleNamespace(path="/api/v1/instruments"))

    async def _call_next(_request):
        raise exc

    resp = asyncio.run(mw.dispatch(req, _call_next))
    assert resp.status_code == expected_status
    body = json.loads(resp.body)
    assert body["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
    assert body["error_code"] == expected_code
    assert body["error"] == expected_legacy_error
    assert body["message"] == body["detail"]
    assert body["details"]["message"] == body["message"]
    assert "timestamp" in body
    if expected_status == 500:
        assert body["message"] == "An unexpected error occurred"
    else:
        assert body["message"] == str(exc)


@pytest.mark.unit
def test_rate_limit_middleware_standard_and_annual_report_envelopes():
    from fastapi.responses import JSONResponse

    from api.middleware import RateLimitMiddleware

    async def _ok(_request):
        return JSONResponse({"ok": True})

    def _req(path: str, host: str = "127.0.0.1"):
        return SimpleNamespace(
            client=SimpleNamespace(host=host),
            url=SimpleNamespace(path=path),
        )

    async def _run():
        mw = RateLimitMiddleware(
            app=lambda scope, receive, send: None,
            requests_per_minute=1,
            protected_paths={
                "/api/v1/quotes/daily": {
                    "active_limit": 1,
                    "queue_limit": 1,
                    "queue_timeout_seconds": 0.01,
                    "busy_status_code": 503,
                    "retry_after_seconds": 5,
                },
                "/api/v1/research/company": {
                    "active_limit": 1,
                    "queue_limit": 0,
                    "queue_timeout_seconds": 0.0,
                    "busy_status_code": 503,
                    "retry_after_seconds": 7,
                },
            },
        )

        # Non-annual-report 429 uses quote_api_error.v1 + legacy "error"
        std_req = _req("/api/v1/instruments", host="10.0.0.1")
        assert (await mw.dispatch(std_req, _ok)).status_code == 200
        std_429 = await mw.dispatch(std_req, _ok)
        assert std_429.status_code == 429
        std_429_body = json.loads(std_429.body)
        assert std_429_body["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
        assert std_429_body["error_code"] == "RATE_LIMIT_EXCEEDED"
        assert std_429_body["error"] == "Rate Limit Exceeded"
        assert std_429_body["message"] == std_429_body["detail"]
        assert std_429_body["details"]["limit"] == 1
        assert "timestamp" in std_429_body

        # Non-annual-report 503 (queue full & timeout) uses quote_api_error.v1 + legacy "error"
        q_key = "/api/v1/quotes/daily"
        await mw.semaphores[q_key].acquire()
        mw.active_counts[q_key] = 1
        mw.queue_counts[q_key] = 1
        try:
            std_503_full = await mw.dispatch(_req(q_key, host="10.0.0.2"), _ok)
            mw.queue_counts[q_key] = 0
            std_503_timeout = await mw.dispatch(_req(q_key, host="10.0.0.3"), _ok)
        finally:
            mw.active_counts[q_key] = 0
            mw.queue_counts[q_key] = 0
            mw.semaphores[q_key].release()

        for resp, expected_code in (
            (std_503_full, "ADMISSION_QUEUE_FULL"),
            (std_503_timeout, "ADMISSION_QUEUE_TIMEOUT"),
        ):
            assert resp.status_code == 503
            body = json.loads(resp.body)
            assert body["schema_version"] == STANDARD_ERROR_SCHEMA_VERSION
            assert body["error_code"] == expected_code
            assert body["error"] == "Service Busy"
            assert body["message"] == body["detail"]
            assert body["details"]["path"] == q_key
            assert "timestamp" in body

        # Annual-report 429 & 503 keep annual_report_error.v1 untouched
        ar_path = "/api/v1/research/company/600000.SH/annual-reports/ensure"
        ar_req_429 = _req(ar_path, host="10.0.0.4")
        assert (await mw.dispatch(ar_req_429, _ok)).status_code == 200
        ar_429 = await mw.dispatch(ar_req_429, _ok)
        assert ar_429.status_code == 429
        ar_429_body = json.loads(ar_429.body)
        assert ar_429_body["schema_version"] == "annual_report_error.v1"
        assert ar_429_body["error_code"] == "rate_limit_exceeded"
        assert ar_429_body["retryable"] is True
        assert "detail" not in ar_429_body

        ar_key = "/api/v1/research/company"
        await mw.semaphores[ar_key].acquire()
        mw.active_counts[ar_key] = 1
        try:
            ar_503 = await mw.dispatch(_req(ar_path, host="10.0.0.5"), _ok)
        finally:
            mw.active_counts[ar_key] = 0
            mw.semaphores[ar_key].release()
        assert ar_503.status_code == 503
        ar_503_body = json.loads(ar_503.body)
        assert ar_503_body["schema_version"] == "annual_report_error.v1"
        assert ar_503_body["error_code"] == "ADMISSION_QUEUE_FULL"
        assert ar_503_body["retryable"] is True
        assert "detail" not in ar_503_body

    asyncio.run(_run())
