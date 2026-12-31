"""Shared base class, constants, and pure payload/hash helpers for Quote repositories."""

from __future__ import annotations

import hashlib
import json
import math
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Tuple

import pandas as pd
from sqlalchemy.ext.asyncio import AsyncSession

from utils import config_manager as default_config_manager
from utils import db_logger as default_db_logger
from database.connection import db_manager as default_db_manager
from database.models import InstrumentDB


GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES = (
    "cninfo_reviewed_official_document",
    "cninfo_announcement_review",
    "cninfo_announcement",
    "cninfo_tdx_xdxr_review",
    "cninfo_tdx_xdxr_operator_review",
    "cninfo_operator_attestation",
)
DAILY_FACTOR_RETRY_SOURCE = "governance"
DAILY_FACTOR_RETRY_PROFILE = "daily_factor_retry"
DAILY_FACTOR_RETRY_STATUS = "pending_factor_rebuild"
DAILY_FACTOR_RETRY_START = datetime(1990, 12, 19)
DAILY_FACTOR_RETRY_END = datetime(9999, 12, 31)


def coerce_datetime(value: Any) -> Optional[datetime]:
    """Coerce a date/datetime/string-like value into a naive ``datetime``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return None
    if hasattr(parsed, "to_pydatetime"):
        parsed = parsed.to_pydatetime()
    return parsed.replace(tzinfo=None) if isinstance(parsed, datetime) else None


def canonical_hash_value(value: Any) -> Any:
    """Normalize a Python value into a deterministic JSON-serializable form."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        try:
            return format(Decimal(str(value)).normalize(), "f")
        except InvalidOperation:
            return str(value)
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, dict):
        return {
            str(k): canonical_hash_value(v)
            for k, v in sorted(value.items())
        }
    if isinstance(value, (list, tuple)):
        return [canonical_hash_value(v) for v in value]
    return str(value)


def semantic_hash(values: Dict[str, Any]) -> str:
    """Compute a stable SHA-256 semantic hash over a mapping of field values."""
    payload = {
        key: canonical_hash_value(values.get(key))
        for key in sorted(values.keys())
    }
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def optional_float(value: Any) -> Optional[float]:
    """Convert a non-null, non-NaN value to ``float``; otherwise return ``None``."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return float(value)


def daily_quote_payload(quote: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize one raw daily quote dict into ORM column values."""
    return {
        "time": coerce_datetime(quote.get("time") or quote.get("date")),
        "instrument_id": quote.get("instrument_id"),
        "open": float(quote.get("open", 0.0)),
        "high": float(quote.get("high", 0.0)),
        "low": float(quote.get("low", 0.0)),
        "close": float(quote.get("close", 0.0)),
        "volume": int(quote.get("volume", 0) or 0),
        "amount": float(quote.get("amount", 0.0) or 0.0),
        "turnover": optional_float(quote.get("turnover")),
        "pre_close": optional_float(quote.get("pre_close")),
        "change": optional_float(quote.get("change")),
        "pct_change": optional_float(quote.get("pct_change")),
        "tradestatus": int(
            quote.get("tradestatus") if quote.get("tradestatus") is not None else 1
        ),
        "factor": float(quote.get("factor", 1.0) or 1.0),
        "adjustment_type": quote.get("adjustment_type", "none"),
        "is_complete": bool(quote.get("is_complete", True)),
        "quality_score": optional_float(quote.get("quality_score", 1.0)),
        "source": quote.get("source"),
        "batch_id": quote.get("batch_id"),
    }


def daily_quote_hash(payload: Dict[str, Any]) -> str:
    """Compute the semantic CDC hash for a normalized daily quote payload."""
    hash_fields = {
        key: payload.get(key)
        for key in (
            "instrument_id", "time", "open", "high", "low", "close",
            "volume", "amount", "turnover", "pre_close", "change",
            "pct_change", "tradestatus", "factor", "adjustment_type",
            "is_complete", "quality_score", "source",
        )
    }
    return semantic_hash(hash_fields)


def adjustment_factor_payload(factor: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize one raw adjustment factor dict into ORM column values."""
    return {
        "instrument_id": factor.get("instrument_id"),
        "ex_date": coerce_datetime(factor.get("ex_date")),
        "factor": float(factor.get("factor", 1.0) or 1.0),
        "cumulative_factor": float(factor.get("cumulative_factor", 1.0) or 1.0),
        "dividend": float(factor.get("dividend", 0.0) or 0.0),
        "bonus_shares": float(factor.get("bonus_shares", 0.0) or 0.0),
        "rights_shares": float(factor.get("rights_shares", 0.0) or 0.0),
        "rights_price": float(factor.get("rights_price", 0.0) or 0.0),
        "event_type": factor.get("event_type"),
        "source": factor.get("source"),
    }


def adjustment_factor_hash(payload: Dict[str, Any]) -> str:
    """Compute the semantic CDC hash for a normalized adjustment factor payload."""
    return semantic_hash(payload)


def empty_write_stats() -> Dict[str, int]:
    """Return a zeroed incremental write/CDC counter dict."""
    return {
        "inserted": 0,
        "changed": 0,
        "unchanged": 0,
        "skipped": 0,
        "failed": 0,
        "changelog_written": 0,
    }


def normalize_sequence_filter(values: Optional[List[Any]]) -> List[str]:
    """Strip and filter out blank entries from an optional sequence filter."""
    return [str(item).strip() for item in (values or []) if str(item).strip()]


def coerce_date_value(value: Any) -> Optional[date]:
    """Coerce a date, datetime, or ISO date string into a ``date``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.fromisoformat(str(value)[:10]).date()
    except (TypeError, ValueError):
        return None


def chunked_values(values: List[str], size: int = 800) -> List[List[str]]:
    """Split a list of string keys into bounded chunks for SQLite IN clauses."""
    return [values[idx: idx + size] for idx in range(0, len(values), size)]


def serialize_instrument_row(instrument: InstrumentDB) -> Dict[str, Any]:
    """Convert one instrument ORM row into the shared dict payload."""
    return {
        "instrument_id": instrument.instrument_id,
        "symbol": instrument.symbol,
        "name": instrument.name,
        "exchange": instrument.exchange,
        "type": instrument.type,
        "currency": instrument.currency,
        "listed_date": instrument.listed_date,
        "delisted_date": instrument.delisted_date,
        "industry": instrument.industry,
        "sector": instrument.sector,
        "market": instrument.market,
        "status": instrument.status,
        "is_active": instrument.is_active,
        "is_st": instrument.is_st,
        "trading_status": instrument.trading_status,
        "source": instrument.source,
        "source_symbol": instrument.source_symbol,
        "created_at": instrument.created_at,
        "updated_at": instrument.updated_at,
        "data_version": instrument.data_version,
    }


class QuoteRepositoryBase:
    """Shared session-routing and Unit-of-Work base for ``quotes.db`` repositories.

    Preserves ``database.connection`` dual workload routing (``api_async_engine``
    vs ``task_async_engine`` / ``NullPool`` worker-loop isolation) and supports
    passing an existing ``session`` to execute multi-repository operations inside
    a single atomic transaction.
    """

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )

    def _ensure_async_initialized(self) -> None:
        if not getattr(self.db, "TaskAsyncSessionLocal", None) or not getattr(
            self.db, "ApiAsyncSessionLocal", None
        ):
            self.db.initialize()

    def _ensure_sync_initialized(self) -> None:
        if not getattr(self.db, "SessionLocal", None):
            self.db.initialize()

    def get_async_session(self, workload: Optional[str] = None):
        """Return an async session routed by the current DB workload context."""
        if self._session_provider is not None and workload is None:
            return self._session_provider()
        self._ensure_async_initialized()
        if workload is not None:
            return self.db.get_async_session(workload=workload)
        return self.db.get_async_session()

    def get_session(self):
        """Return a synchronous database session."""
        if self._sync_session_provider is not None:
            return self._sync_session_provider()
        self._ensure_sync_initialized()
        return self.db.get_session()

    @asynccontextmanager
    async def _session_context(
        self,
        session: Optional[AsyncSession] = None,
    ) -> AsyncIterator[Tuple[AsyncSession, bool]]:
        """Yield ``(session, owns_session)`` supporting Unit-of-Work pass-through.

        When ``session`` is supplied, the caller owns its transaction lifecycle
        (commit/rollback/close). Otherwise a workload-routed async session is
        opened and closed when leaving this context manager.
        """
        if session is not None:
            yield session, False
            return
        async with self.get_async_session() as owned_session:
            yield owned_session, True
