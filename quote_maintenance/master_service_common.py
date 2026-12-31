"""Shared low-level helpers for master-governance domain services.

Used by ``InstrumentMasterService``, ``IndexMasterService``,
``HkexMasterService``, and ``DelistedQuoteBackfillService`` without importing
``data_manager``, ``api``, ``scheduler``, ``main``, ``utils.task_manager``,
``scripts``, ``tests``, or ``openspec``.
"""

from __future__ import annotations

import inspect
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Set

import pandas as pd


class MasterServiceBase:
    """Common config, hook, and lazy ``source_factory`` wiring for master services."""

    def __init__(
        self,
        db_ops: Any,
        *,
        source_factory: Any = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
        config: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.source_factory = source_factory
        self._source_factory_provider = source_factory_provider
        self.config = config
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.research_config = research_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    def _hook(self, name: str, default: Callable[..., Any]) -> Callable[..., Any]:
        override = self.hooks.get(name)
        return override if callable(override) else default

    def _get_config_nested(self, path: str, default: Any = None) -> Any:
        if self.config is not None and hasattr(self.config, "get_nested"):
            return self.config.get_nested(path, default)
        return default

    async def _ensure_source_factory(self) -> Any:
        if self._source_factory_provider is not None:
            factory = self._source_factory_provider()
            if inspect.isawaitable(factory):
                factory = await factory
            if factory is not None:
                self.source_factory = factory
                return factory
        if self.source_factory is None:
            from data_sources.source_factory import get_data_source_factory

            self.source_factory = await get_data_source_factory(self.db_ops)
            setter = self.hooks.get("set_source_factory")
            if callable(setter):
                setter(self.source_factory)
        return self.source_factory


def date_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    return text[:10] if text else None


def date_from_any(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.fromisoformat(str(value)[:10]).date()
    except Exception:
        return None


def coerce_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return pd.to_datetime(value).date()
    except Exception:
        return None


def parse_master_updated_at(value: Optional[Any]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            parsed = parsed.replace(tzinfo=None)
        return parsed
    except Exception:
        return None


async def read_instrument_master_snapshot(
    db_ops: Any,
    exchange: str,
    *,
    instrument_type: str = "stock",
    include_trading_status: bool = False,
) -> Dict[str, Any]:
    """Read a compact stock or index master snapshot for one exchange."""
    extra_col = "trading_status, " if include_trading_status else ""
    rows = await db_ops.execute_read_query(
        f"""
        SELECT instrument_id, symbol, name, exchange, type, status, is_active,
               {extra_col}listed_date, delisted_date, source, updated_at
        FROM instruments
        WHERE exchange = :exchange AND type = :instrument_type
        """,
        {"exchange": exchange, "instrument_type": instrument_type},
    )

    all_ids: Set[str] = set()
    active_ids: Set[str] = set()
    rows_by_id: Dict[str, Dict[str, Any]] = {}
    updated_values: List[str] = []
    status_counts: Dict[str, int] = {}
    source_counts: Dict[str, int] = {}

    for row in rows:
        instrument_id = row.get("instrument_id")
        if not instrument_id:
            continue
        all_ids.add(instrument_id)
        rows_by_id[instrument_id] = row
        if row.get("is_active") in (True, 1, "1", "true", "True"):
            active_ids.add(instrument_id)
        status = str(row.get("status") or "unknown")
        source = str(row.get("source") or "unknown")
        status_counts[status] = status_counts.get(status, 0) + 1
        source_counts[source] = source_counts.get(source, 0) + 1
        updated_at = row.get("updated_at")
        if updated_at:
            updated_values.append(str(updated_at))

    updated_values.sort()
    return {
        "exchange": exchange,
        "total_count": len(all_ids),
        "active_count": len(active_ids),
        "inactive_count": max(0, len(all_ids) - len(active_ids)),
        "all_ids": all_ids,
        "active_ids": active_ids,
        "rows_by_id": rows_by_id,
        "status_counts": status_counts,
        "source_counts": source_counts,
        "freshness": {
            "oldest_updated_at": updated_values[0] if updated_values else None,
            "latest_updated_at": updated_values[-1] if updated_values else None,
        },
    }


def build_official_announcement_acquisition_service(
    research_config: Any,
    *,
    request_timeout_seconds: Optional[float] = None,
    request_interval_seconds: Optional[float] = None,
) -> Any:
    """Build the source-neutral announcement service for bounded workflows."""
    from research.announcements import (
        AnnouncementAcquisitionService,
        load_announcement_acquisition_config,
    )
    from research.providers.registry import OfficialAnnouncementProviderRegistry

    acquisition_config = load_announcement_acquisition_config(research_config)
    if request_timeout_seconds is None and request_interval_seconds is None:
        registry = OfficialAnnouncementProviderRegistry(research_config=research_config)
    else:
        provider_overrides: Dict[str, Dict[str, Any]] = {}
        for source, configured in acquisition_config.provider_configs.items():
            source_config = dict(configured or {})
            if request_timeout_seconds is not None:
                source_config["request_timeout_seconds"] = max(1.0, float(request_timeout_seconds))
            if request_interval_seconds is not None:
                source_config["request_interval_seconds"] = max(0.0, float(request_interval_seconds))
            provider_overrides[source] = source_config
        registry = OfficialAnnouncementProviderRegistry(
            research_config=research_config,
            provider_config_overrides=provider_overrides,
        )
    return AnnouncementAcquisitionService(registry=registry, config=acquisition_config)


__all__ = [
    "MasterServiceBase",
    "build_official_announcement_acquisition_service",
    "coerce_date",
    "date_from_any",
    "date_text",
    "parse_master_updated_at",
    "read_instrument_master_snapshot",
]
