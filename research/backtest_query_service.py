"""Runtime-scoped read-only query service for backtest-critical point-in-time data."""

from __future__ import annotations

from datetime import date
from typing import Any, Callable, Dict, Optional

from research.backtest_data.catalog import load_default_catalog


def _iso_or_none(value: date | str | None) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _iso_required(value: date | str) -> str:
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


class BacktestQueryService:
    """Read-only facade over BacktestQuoteStore and FinancialVintageStore.

    Stores are resolved lazily through injected factories (typically backed by
    ``AppRuntime`` caches) so API routers never instantiate storage classes
    directly and never trigger hot-path DDL writes.
    """

    def __init__(
        self,
        quote_store: Any = None,
        financial_store: Any = None,
        *,
        quote_store_factory: Optional[Callable[[], Any]] = None,
        financial_store_factory: Optional[Callable[[], Any]] = None,
        catalog_loader: Callable[[], Any] = load_default_catalog,
    ) -> None:
        self._quote_store = quote_store
        self._financial_store = financial_store
        self._quote_store_factory = quote_store_factory
        self._financial_store_factory = financial_store_factory
        self._catalog_loader = catalog_loader

    def get_quote_store(self) -> Any:
        """Resolve the runtime-scoped BacktestQuoteStore lazily."""
        if self._quote_store_factory is not None:
            return self._quote_store_factory()
        if self._quote_store is not None:
            return self._quote_store
        from runtime.bootstrap import get_app_runtime

        return get_app_runtime().get_backtest_quote_store()

    def get_financial_store(self) -> Any:
        """Resolve the runtime-scoped FinancialVintageStore lazily."""
        if self._financial_store_factory is not None:
            return self._financial_store_factory()
        if self._financial_store is not None:
            return self._financial_store
        from runtime.bootstrap import get_app_runtime

        return get_app_runtime().get_backtest_financial_store()

    def get_capabilities(
        self,
        *,
        market: Optional[str] = None,
        start_date: date | str | None = None,
        end_date: date | str | None = None,
        strict_pit: bool = True,
    ) -> Dict[str, Any]:
        """Return catalog route decisions and scoped local readiness."""
        catalog = self._catalog_loader()
        quote_store = self.get_quote_store()
        financial_store = self.get_financial_store()
        return {
            "catalog_version": catalog.catalog_version,
            "scope": {
                "market": market,
                "start_date": _iso_or_none(start_date),
                "end_date": _iso_or_none(end_date),
                "strict_pit": strict_pit,
            },
            "resources": [item.as_dict() for item in catalog.resources],
            "readiness": {
                "quotes": quote_store.readiness(),
                "financials": financial_store.readiness(),
            },
            "discovery": {
                "industry_membership_as_of": "/api/v1/research/company/{instrument_id}/industry/as-of",
                "industry_returns": "/api/v1/research/industry/index-analysis",
                "industry_temporal_contract": "effective_date_only",
            },
        }

    def list_index_constituents(
        self,
        instrument_id: str,
        *,
        as_of_date: date | str,
        known_at: Optional[str] = None,
        strict: bool = True,
        limit: int = 1000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return point-in-time index constituents from the quote store."""
        return self.get_quote_store().list_index_constituents(
            instrument_id,
            as_of_date=_iso_required(as_of_date),
            known_at=known_at,
            strict=strict,
            limit=limit,
            offset=offset,
        )

    def resolve_security_state(
        self,
        instrument_id: str,
        *,
        effective_date: date | str,
        known_at: str,
        strict: bool = True,
    ) -> Dict[str, Any]:
        """Resolve point-in-time security market state (ST, suspension, etc.)."""
        return self.get_quote_store().resolve_security_state(
            instrument_id,
            effective_date=_iso_required(effective_date),
            known_at=known_at,
            strict=strict,
        )

    def resolve_price_limit(
        self,
        instrument_id: str,
        *,
        trade_date: date | str,
        known_at: str,
        strict: bool = True,
    ) -> Dict[str, Any]:
        """Resolve point-in-time price limits for an instrument and trade date."""
        return self.get_quote_store().resolve_price_limit(
            instrument_id,
            trade_date=_iso_required(trade_date),
            known_at=known_at,
            strict=strict,
        )

    def resolve_financial_facts(
        self,
        instrument_id: str,
        *,
        known_at: str,
        report_period: date | str | None = None,
        fact_name: Optional[str] = None,
        period_semantic: Optional[str] = None,
        strict: bool = True,
        availability_policy: str = "strict",
        limit: int = 1000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Resolve vintage-safe financial facts known at ``known_at``."""
        return self.get_financial_store().resolve_facts(
            instrument_id,
            known_at=known_at,
            report_period=_iso_or_none(report_period),
            fact_name=fact_name,
            period_semantic=period_semantic,
            strict=strict,
            availability_policy=availability_policy,
            limit=limit,
            offset=offset,
        )

    def list_canonical_corporate_actions(
        self,
        *,
        instrument_id: Optional[str] = None,
        start_date: date | str | None = None,
        end_date: date | str | None = None,
        action_type: Optional[str] = None,
        ready_only: bool = False,
        known_at: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        cursor: Optional[str] = None,
    ) -> Dict[str, Any]:
        """List canonical corporate actions and optional incremental change stream."""
        store = self.get_quote_store()
        result = store.list_canonical_actions(
            instrument_id=instrument_id,
            start_date=_iso_or_none(start_date),
            end_date=_iso_or_none(end_date),
            action_type=action_type,
            ready_only=ready_only,
            known_at=known_at,
            change_cursor=cursor,
            limit=limit,
            offset=offset,
        )
        if cursor:
            result["changes"] = store.read_changes(cursor=cursor, limit=limit)
        return result
