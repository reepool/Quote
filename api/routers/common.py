"""Shared live-binding resolvers and small helpers for domain API routers."""

from __future__ import annotations

import inspect
import sys
from typing import Any, Callable, Optional

from fastapi import HTTPException
from fastapi.params import Param

from data_manager import DataManager, data_manager as _default_data_manager
from database.connection import db_workload_context
from research.financial_pit_panel import FinancialPitPanelStore
from utils import config_manager as _default_config_manager


def _routes_attr(name: str, fallback: Any) -> Any:
    """Resolve live attribute from ``api.routes`` when loaded so test patches apply."""
    routes_mod = sys.modules.get("api.routes")
    if routes_mod is not None and hasattr(routes_mod, name):
        return getattr(routes_mod, name)
    return fallback


def get_data_manager() -> Any:
    """Return the active DataManager (respecting ``api.routes.data_manager`` patches)."""
    return _routes_attr("data_manager", _default_data_manager)


def get_config_manager() -> Any:
    """Return the active config_manager (respecting ``api.routes.config_manager`` patches)."""
    return _routes_attr("config_manager", _default_config_manager)


async def _run_data_task_workload(func: Callable, *args: Any, **kwargs: Any) -> Any:
    """Run API-triggered data-production work on the task DB workload."""
    async with db_workload_context("task"):
        result = func(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result


def _query_default(value: Any, default: Any = None) -> Any:
    """Normalize FastAPI Param defaults when route functions are unit-called."""
    return default if isinstance(value, Param) else value


def _normalize_optional_query(value: Any, default: Any = None) -> Any:
    if isinstance(value, Param):
        return default
    return value


def _backtest_quotes_store() -> Any:
    from runtime.bootstrap import get_app_runtime

    dm = get_data_manager()
    cfg = get_config_manager()
    db = getattr(getattr(dm, "db_ops", None), "db", None)
    db_path = getattr(db, "db_path", None) or cfg.get_database_path("quotes")
    return get_app_runtime().get_backtest_quote_store(db_path)


def _backtest_financial_store() -> Any:
    from runtime.bootstrap import get_app_runtime

    cfg = get_config_manager()
    research_config = cfg.get_research_config()
    return get_app_runtime().get_backtest_financial_store(
        research_config.storage.financials_db_path
    )


def get_backtest_query_service() -> Any:
    """Resolve runtime-scoped BacktestQueryService (honoring ``api.routes`` store patches)."""
    from research.backtest_query_service import BacktestQueryService
    from runtime.bootstrap import get_app_runtime

    routes_mod = sys.modules.get("api.routes")
    q_override = getattr(routes_mod, "_backtest_quotes_store", None) if routes_mod else None
    f_override = getattr(routes_mod, "_backtest_financial_store", None) if routes_mod else None
    if (q_override is not None and q_override is not _backtest_quotes_store) or (
        f_override is not None and f_override is not _backtest_financial_store
    ):
        return BacktestQueryService(
            quote_store_factory=lambda: (q_override or _backtest_quotes_store)(),
            financial_store_factory=lambda: (f_override or _backtest_financial_store)(),
        )
    dm = get_data_manager()
    cfg = get_config_manager()
    db = getattr(getattr(dm, "db_ops", None), "db", None)
    quote_db_path = getattr(db, "db_path", None) or cfg.get_database_path("quotes")
    financial_db_path = cfg.get_research_config().storage.financials_db_path
    return get_app_runtime().get_backtest_query_service(
        quote_db_path=quote_db_path,
        financial_db_path=financial_db_path,
    )


def _pit_panel_store() -> FinancialPitPanelStore:
    """Build the PIT panel store (API entry forwards only; module owns writes)."""
    cfg = get_config_manager()
    research_config = cfg.get_research_config()
    quotes_db_path = cfg.get_database_path("quotes")
    store = FinancialPitPanelStore(
        research_config.storage.financials_db_path,
        quotes_db_path=quotes_db_path,
        valuation_db_path=getattr(
            research_config.storage, "valuation_db_path", None
        ),
    )
    store.initialize()
    return store


def resolve_pit_panel_store() -> Any:
    """Resolve PIT panel store respecting ``api.routes._pit_panel_store`` patches."""
    factory = _routes_attr("_pit_panel_store", _pit_panel_store)
    return factory()


def _ca_read_service() -> Any:
    from corporate_actions import CorporateActionReadService

    dm = get_data_manager()
    if isinstance(dm, DataManager) and hasattr(type(dm), "corporate_action_read_service"):
        return dm.corporate_action_read_service
    return CorporateActionReadService(getattr(dm, "db_ops", None))


def _ca_review_target(method_name: str) -> Any:
    dm = get_data_manager()
    inst = getattr(dm, "__dict__", {})
    if (
        isinstance(dm, DataManager)
        and hasattr(type(dm), "corporate_action_review_service")
        and method_name not in inst
    ):
        return getattr(dm.corporate_action_review_service, method_name)
    return getattr(dm, method_name)


def _research_service_target(service_prop: str, method_name: str) -> Any:
    dm = get_data_manager()
    inst = getattr(dm, "__dict__", {})
    if (
        isinstance(dm, DataManager)
        and hasattr(type(dm), service_prop)
        and method_name not in inst
    ):
        return getattr(getattr(dm, service_prop), method_name)
    return getattr(dm, method_name)


def _resolve_adjustment_factor_series_version(requested: Optional[str]) -> str:
    """Resolve the active canonical version and fail on invalid activation."""
    explicit = _normalize_optional_query(requested)
    if explicit:
        return str(explicit)
    dm = get_data_manager()
    if (
        isinstance(dm, DataManager)
        and hasattr(type(dm), "corporate_action_read_service")
        and "_effective_adjustment_factor_governance" not in getattr(dm, "__dict__", {})
    ):
        governance, activation = _ca_read_service().effective_adjustment_factor_governance()
    else:
        governance, activation = dm._effective_adjustment_factor_governance()
    if activation.get("error"):
        raise HTTPException(
            status_code=503,
            detail="canonical factor activation is invalid: " + str(activation["error"]),
        )
    return str(governance.get("canonical_series_version") or "a_share_cninfo_primary_v1")
