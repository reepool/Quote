"""Stage 4A parity and architecture tests for api/routers, api/schemas, and BacktestQueryService."""

from __future__ import annotations

import ast
import asyncio
import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

from api import models, routes
from api.route_profiles import (
    BUSINESS_PROFILE_CANDIDATE_POLICY,
    BUSINESS_PROFILE_HISTORY_POLICY,
    COMMODITY_EXPOSURES_CANDIDATE_POLICY,
    get_endpoint_route_policy,
)
from research.backtest_query_service import BacktestQueryService
from runtime import bootstrap

REPO_ROOT = Path(__file__).resolve().parents[3]
BASELINE_OPENAPI_PATH = (
    REPO_ROOT / "data" / "QuoteBak" / "stage4a_baseline" / "openapi_baseline.json"
)


def _line_count(path: Path) -> int:
    return len(path.read_text(encoding="utf-8").splitlines())


def test_stage4a_file_line_budgets():
    routes_file = REPO_ROOT / "api" / "routes.py"
    models_file = REPO_ROOT / "api" / "models.py"
    bqs_file = REPO_ROOT / "research" / "backtest_query_service.py"

    assert _line_count(routes_file) < 400
    assert _line_count(models_file) < 300
    assert _line_count(bqs_file) <= 400

    router_files = sorted((REPO_ROOT / "api" / "routers").glob("*.py"))
    schema_files = sorted((REPO_ROOT / "api" / "schemas").glob("*.py"))
    assert len(router_files) >= 10
    assert len(schema_files) >= 10

    for path in [*router_files, *schema_files]:
        assert _line_count(path) <= 1500, f"{path} exceeds 1,500 lines"


def test_backtest_router_does_not_import_or_instantiate_stores_directly():
    source = (REPO_ROOT / "api" / "routers" / "backtest_data.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    forbidden = {"BacktestQuoteStore", "FinancialVintageStore"}

    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                assert alias.name not in forbidden, f"Forbidden import {alias.name}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[-1] not in forbidden
        elif isinstance(node, ast.Name):
            assert node.id not in forbidden, f"Forbidden reference {node.id}"


def test_backtest_query_service_delegates_all_read_operations():
    calls: list[tuple[str, tuple, dict]] = []

    class StubQuoteStore:
        def readiness(self):
            calls.append(("quotes.readiness", (), {}))
            return {"ready": True}

        def list_index_constituents(self, instrument_id, **kwargs):
            calls.append(("quotes.list_index_constituents", (instrument_id,), kwargs))
            return {"items": [{"source_symbol": "000001.SZ"}]}

        def resolve_security_state(self, instrument_id, **kwargs):
            calls.append(("quotes.resolve_security_state", (instrument_id,), kwargs))
            return {"state": "normal"}

        def resolve_price_limit(self, instrument_id, **kwargs):
            calls.append(("quotes.resolve_price_limit", (instrument_id,), kwargs))
            return {"evidence": {"limit_up": 11.0}}

        def list_canonical_actions(self, **kwargs):
            calls.append(("quotes.list_canonical_actions", (), kwargs))
            return {"items": [{"projection_revision_id": "r1"}]}

        def read_changes(self, **kwargs):
            calls.append(("quotes.read_changes", (), kwargs))
            return [{"cursor": "c1"}]

    class StubFinancialStore:
        def readiness(self):
            calls.append(("financials.readiness", (), {}))
            return {"ready": True}

        def resolve_facts(self, instrument_id, **kwargs):
            calls.append(("financials.resolve_facts", (instrument_id,), kwargs))
            return {"items": [{"fact_value": 42.0}]}

    stub_catalog = SimpleNamespace(
        catalog_version="v1",
        resources=[SimpleNamespace(as_dict=lambda: {"dataset": "canonical_corporate_actions"})],
    )
    service = BacktestQueryService(
        quote_store=StubQuoteStore(),
        financial_store=StubFinancialStore(),
        catalog_loader=lambda: stub_catalog,
    )

    caps = service.get_capabilities(market="SSE", start_date=date(2026, 1, 1), strict_pit=True)
    assert caps["catalog_version"] == "v1"
    assert caps["readiness"] == {"quotes": {"ready": True}, "financials": {"ready": True}}

    assert service.list_index_constituents(
        "000300.SH", as_of_date=date(2026, 1, 5), known_at="2026-01-06T09:00:00+08:00"
    )["items"][0]["source_symbol"] == "000001.SZ"
    assert service.resolve_security_state(
        "000001.SZ", effective_date=date(2026, 1, 5), known_at="2026-01-06T09:00:00+08:00"
    )["state"] == "normal"
    assert service.resolve_price_limit(
        "000001.SZ", trade_date=date(2026, 1, 5), known_at="2026-01-06T09:00:00+08:00"
    )["evidence"]["limit_up"] == 11.0
    assert service.resolve_financial_facts(
        "000001.SZ", known_at="2026-03-02T09:00:00+08:00", report_period=date(2025, 12, 31)
    )["items"][0]["fact_value"] == 42.0
    actions = service.list_canonical_corporate_actions(instrument_id="000001.SZ", cursor="c0")
    assert actions["items"][0]["projection_revision_id"] == "r1"
    assert actions["changes"] == [{"cursor": "c1"}]

    seen = {name for name, _, _ in calls}
    assert seen == {
        "quotes.readiness",
        "financials.readiness",
        "quotes.list_index_constituents",
        "quotes.resolve_security_state",
        "quotes.resolve_price_limit",
        "financials.resolve_facts",
        "quotes.list_canonical_actions",
        "quotes.read_changes",
    }


def test_app_runtime_caches_backtest_query_service_lazily():
    bootstrap.reset_app_runtime()
    try:
        runtime = bootstrap.get_app_runtime()
        s1 = runtime.get_backtest_query_service("quotes_a.db", "fin_a.db")
        s2 = runtime.get_backtest_query_service("quotes_a.db", "fin_a.db")
        assert isinstance(s1, BacktestQueryService)
        assert s1 is s2
        assert runtime._backtest_quote_store is None
        assert runtime._backtest_financial_store is None
    finally:
        bootstrap.reset_app_runtime()


def test_backtest_routes_delegate_through_backtest_query_service(monkeypatch):
    import api.routers.backtest_data as bt_router

    seen: list[str] = []

    class FakeService:
        def get_capabilities(self, **kwargs):
            seen.append("get_capabilities")
            return {"ok": True}

    monkeypatch.setattr(bt_router, "get_backtest_query_service", lambda: FakeService())
    result = asyncio.run(
        bt_router.get_backtest_data_capabilities(
            market=None, start_date=None, end_date=None, strict_pit=True
        )
    )
    assert result == {"ok": True}
    assert seen == ["get_capabilities"]


def test_route_precedence_and_policy_metadata():
    ordered_paths = [route.path for route in routes.router.routes]

    assert ordered_paths.index("/research/commodities/policy-candidates/review") < (
        ordered_paths.index("/research/commodities/policy-candidates/{candidate_id}/review")
    )
    assert ordered_paths.index("/instruments/symbol/{symbol}") < (
        ordered_paths.index("/instruments/{instrument_id}")
    )
    assert ordered_paths.index("/instruments/hkex/master/review-required") < (
        ordered_paths.index("/instruments/{instrument_id}")
    )

    assert (
        get_endpoint_route_policy(routes.get_research_company_business_profile)
        == BUSINESS_PROFILE_CANDIDATE_POLICY
    )
    assert (
        get_endpoint_route_policy(routes.get_research_company_business_profile_history)
        == BUSINESS_PROFILE_HISTORY_POLICY
    )
    assert (
        get_endpoint_route_policy(routes.get_research_company_commodity_exposures)
        == COMMODITY_EXPOSURES_CANDIDATE_POLICY
    )


def test_models_barrel_reexports_all_schemas():
    from api import schemas

    assert len(schemas.__all__) == 130
    for name in schemas.__all__:
        assert hasattr(models, name), f"api.models missing re-export {name}"
        assert getattr(models, name) is getattr(schemas, name)


def test_openapi_baseline_parity():
    from api.app import app

    schema = app.openapi()
    # Stage 4A established 157 baseline paths / 141 schemas; Stage 4B added
    # /health/live, /health/ready, and /api/v1/research/tasks/runs/{run_id}[/cancel].
    assert len(schema["paths"]) >= 157
    assert len(schema["components"]["schemas"]) >= 141

    if BASELINE_OPENAPI_PATH.is_file():
        baseline = json.loads(BASELINE_OPENAPI_PATH.read_text(encoding="utf-8"))
        assert set(schema["paths"]) == set(baseline["paths"])
        assert set(schema["components"]["schemas"]) == set(baseline["components"]["schemas"])
        assert schema["paths"] == baseline["paths"]
        assert schema["components"]["schemas"] == baseline["components"]["schemas"]
