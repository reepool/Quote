"""Instrument master-data repository for ``quotes.db``."""

from __future__ import annotations

import traceback
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Sequence, Union

from sqlalchemy import asc, desc, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import DailyQuoteDB, InstrumentDB
from utils.date_utils import get_shanghai_time

from .common import (
    QuoteRepositoryBase,
    chunked_values,
    coerce_date_value,
    normalize_sequence_filter,
    serialize_instrument_row,
)
from .instrument_lifecycle_repository import InstrumentLifecycleRepository


class InstrumentRepository(QuoteRepositoryBase):
    """Repository for ``instruments`` queries, batch upserts, and lifecycle delegates."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
        lifecycle_repo: Optional[InstrumentLifecycleRepository] = None,
    ) -> None:
        super().__init__(
            db=db,
            session_provider=session_provider,
            sync_session_provider=sync_session_provider,
            db_logger=db_logger,
            config_manager=config_manager,
        )
        self._lifecycle_repo = (
            lifecycle_repo
            if lifecycle_repo is not None
            else InstrumentLifecycleRepository(
                db=self.db,
                session_provider=self._session_provider,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        )

    @staticmethod
    def _serialize_full_instrument_row(
        instrument: InstrumentDB,
        *,
        include_issue_date: bool = True,
    ) -> Dict[str, Any]:
        payload = {
            "instrument_id": instrument.instrument_id,
            "symbol": instrument.symbol,
            "name": instrument.name,
            "exchange": instrument.exchange,
            "type": instrument.type,
            "currency": instrument.currency,
            "listed_date": instrument.listed_date,
            "delisted_date": instrument.delisted_date,
        }
        if include_issue_date:
            payload["issue_date"] = instrument.issue_date
        payload.update(
            {
                "industry": instrument.industry,
                "sector": instrument.sector,
                "market": instrument.market,
                "lot_size": instrument.lot_size,
                "tick_size": instrument.tick_size,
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
        )
        return payload

    async def get_instruments_by_exchange(
        self,
        exchange: str,
        is_active: bool = True,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """根据交易所获取交易品种列表"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB).filter(InstrumentDB.exchange == exchange)

                if is_active is not None:
                    stmt = stmt.filter(InstrumentDB.is_active == is_active)

                stmt = stmt.order_by(InstrumentDB.symbol)
                result = await active_session.execute(stmt)
                instruments_db = result.scalars().all()

                return [
                    serialize_instrument_row(instrument)
                    for instrument in instruments_db
                ]

        except Exception as e:
            self.db_logger.error(
                f"Failed to get instruments by exchange {exchange}: {e}"
            )
            return []

    @staticmethod
    def _is_research_target_instrument_type(
        instrument_type: Optional[str],
    ) -> bool:
        """Return whether one instrument type belongs to the research stock universe."""
        if instrument_type is None:
            return True
        return str(instrument_type).upper() == "STOCK"

    def get_research_target_instrument_ids_by_exchange_sync(
        self,
        exchange: str,
        *,
        is_active: bool = True,
    ) -> List[str]:
        """Return research target instrument ids for one exchange via a sync read."""
        try:
            with self.get_session() as session:
                stmt = select(
                    InstrumentDB.instrument_id,
                    InstrumentDB.type,
                ).filter(InstrumentDB.exchange == exchange)

                if is_active is not None:
                    stmt = stmt.filter(InstrumentDB.is_active == is_active)

                rows = session.execute(stmt).all()

            return sorted(
                {
                    str(instrument_id).strip()
                    for instrument_id, instrument_type in rows
                    if instrument_id
                    and self._is_research_target_instrument_type(instrument_type)
                }
            )
        except Exception as e:
            self.db_logger.error(
                f"Failed to get research target instrument ids for {exchange}: {e}"
            )
            return []

    async def get_research_target_instrument_ids_by_exchange(
        self,
        exchange: str,
        *,
        is_active: bool = True,
    ) -> List[str]:
        """Return research target instrument ids for one exchange."""
        return self.get_research_target_instrument_ids_by_exchange_sync(
            exchange,
            is_active=is_active,
        )

    def get_research_target_instruments_by_exchange_sync(
        self,
        exchange: str,
        *,
        is_active: bool = True,
    ) -> List[Dict[str, Any]]:
        """Return research target stock instruments via a lightweight sync read."""
        try:
            with self.get_session() as session:
                stmt = select(InstrumentDB).filter(InstrumentDB.exchange == exchange)

                if is_active is not None:
                    stmt = stmt.filter(InstrumentDB.is_active == is_active)

                stmt = stmt.order_by(InstrumentDB.symbol)
                rows = session.execute(stmt).scalars().all()

            return [
                serialize_instrument_row(instrument)
                for instrument in rows
                if self._is_research_target_instrument_type(instrument.type)
            ]
        except Exception as e:
            self.db_logger.error(
                f"Failed to get research target instruments for {exchange}: {e}"
            )
            return []

    async def get_research_target_instruments_by_exchange(
        self,
        exchange: str,
        *,
        is_active: bool = True,
    ) -> List[Dict[str, Any]]:
        """Return research target stock instruments for one exchange."""
        return self.get_research_target_instruments_by_exchange_sync(
            exchange,
            is_active=is_active,
        )

    async def get_active_instruments(
        self,
        exchange: str = None,
        instrument_types: Optional[List[str]] = None,
        tradable_only: bool = False,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """获取活跃交易品种列表"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB).filter(
                    InstrumentDB.is_active == True  # noqa: E712
                )

                if exchange:
                    stmt = stmt.filter(InstrumentDB.exchange == exchange)

                if instrument_types:
                    stmt = stmt.filter(InstrumentDB.type.in_(instrument_types))

                if tradable_only:
                    stmt = stmt.filter(InstrumentDB.trading_status == 1)

                stmt = stmt.order_by(InstrumentDB.exchange, InstrumentDB.symbol)
                result = await active_session.execute(stmt)
                instruments_db = result.scalars().all()

                return [
                    self._serialize_full_instrument_row(
                        instrument, include_issue_date=False
                    )
                    for instrument in instruments_db
                ]

        except Exception as e:
            self.db_logger.error(f"Failed to get active instruments: {e}")
            return []

    async def get_repair_universe_instruments(
        self,
        exchange: str = None,
        instrument_types: Optional[List[str]] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """Return local instruments for historical repair/backfill governance."""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB)

                if exchange:
                    stmt = stmt.filter(InstrumentDB.exchange == exchange)

                if instrument_types:
                    stmt = stmt.filter(InstrumentDB.type.in_(instrument_types))

                stmt = stmt.order_by(InstrumentDB.exchange, InstrumentDB.symbol)
                result = await active_session.execute(stmt)
                return [
                    serialize_instrument_row(instrument)
                    for instrument in result.scalars().all()
                ]

        except Exception as e:
            self.db_logger.error(f"Failed to get repair universe instruments: {e}")
            return []

    async def get_delisted_a_share_quote_backfill_candidates(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None,
        delisted_start_date: Optional[Union[str, date, datetime]] = None,
        delisted_end_date: Optional[Union[str, date, datetime]] = None,
        instrument_ids: Optional[List[str]] = None,
        include_already_covered: bool = False,
        limit: Optional[int] = None,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """List delisted A-share stocks that need historical quote backfill."""

        def _to_datetime(
            value: Optional[Union[str, date, datetime]], end: bool = False
        ) -> Optional[datetime]:
            if value is None:
                return None
            if isinstance(value, datetime):
                return value
            if isinstance(value, date):
                return datetime.combine(
                    value, datetime.max.time() if end else datetime.min.time()
                )
            parsed = datetime.fromisoformat(str(value)[:10])
            return datetime.combine(
                parsed.date(), datetime.max.time() if end else datetime.min.time()
            )

        try:
            normalized_exchanges = normalize_sequence_filter(exchanges) or [
                "SSE",
                "SZSE",
                "BSE",
            ]
            normalized_ids = normalize_sequence_filter(instrument_ids)
            start_dt = _to_datetime(delisted_start_date)
            end_dt = _to_datetime(delisted_end_date, end=True)

            async with self._session_context(session) as (active_session, _):
                stmt = select(
                    InstrumentDB.instrument_id,
                    InstrumentDB.symbol,
                    InstrumentDB.name,
                    InstrumentDB.exchange,
                    InstrumentDB.listed_date,
                    InstrumentDB.delisted_date,
                    InstrumentDB.status,
                    InstrumentDB.is_active,
                    InstrumentDB.trading_status,
                    InstrumentDB.source_symbol,
                ).filter(
                    InstrumentDB.type == "stock",
                    InstrumentDB.exchange.in_(normalized_exchanges),
                    InstrumentDB.listed_date.isnot(None),
                    InstrumentDB.delisted_date.isnot(None),
                )

                if delisted_year_start is not None:
                    stmt = stmt.filter(
                        func.strftime("%Y", InstrumentDB.delisted_date)
                        >= str(int(delisted_year_start))
                    )
                if delisted_year_end is not None:
                    stmt = stmt.filter(
                        func.strftime("%Y", InstrumentDB.delisted_date)
                        <= str(int(delisted_year_end))
                    )
                if start_dt is not None:
                    stmt = stmt.filter(InstrumentDB.delisted_date >= start_dt)
                if end_dt is not None:
                    stmt = stmt.filter(InstrumentDB.delisted_date <= end_dt)
                if normalized_ids:
                    stmt = stmt.filter(InstrumentDB.instrument_id.in_(normalized_ids))

                stmt = stmt.order_by(
                    InstrumentDB.delisted_date,
                    InstrumentDB.exchange,
                    InstrumentDB.symbol,
                )
                result = await active_session.execute(stmt)
                instrument_rows = [dict(row) for row in result.mappings().all()]
                ids_to_check = [
                    row["instrument_id"]
                    for row in instrument_rows
                    if row.get("instrument_id")
                ]
                coverage_by_id: Dict[str, Dict[str, Any]] = {}
                for chunk in chunked_values(ids_to_check):
                    coverage_stmt = (
                        select(
                            DailyQuoteDB.instrument_id.label("instrument_id"),
                            func.count(DailyQuoteDB.instrument_id).label("quote_rows"),
                            func.min(DailyQuoteDB.time).label("first_quote_date"),
                            func.max(DailyQuoteDB.time).label("last_quote_date"),
                        )
                        .filter(DailyQuoteDB.instrument_id.in_(chunk))
                        .group_by(DailyQuoteDB.instrument_id)
                    )
                    coverage_result = await active_session.execute(coverage_stmt)
                    for row in coverage_result.mappings().all():
                        coverage_by_id[row["instrument_id"]] = dict(row)

                rows: List[Dict[str, Any]] = []
                for item in instrument_rows:
                    coverage = coverage_by_id.get(item.get("instrument_id"), {})
                    quote_rows = int(coverage.get("quote_rows") or 0)
                    first_quote_date = coverage.get("first_quote_date")
                    last_quote_date = coverage.get("last_quote_date")
                    listed = coerce_date_value(item.get("listed_date"))
                    delisted = coerce_date_value(item.get("delisted_date"))
                    first_quote = coerce_date_value(first_quote_date)
                    last_quote = coerce_date_value(last_quote_date)
                    if quote_rows <= 0:
                        coverage_status = "missing"
                    elif (
                        listed
                        and delisted
                        and first_quote
                        and last_quote
                        and first_quote <= listed
                        and last_quote >= delisted
                    ):
                        coverage_status = "covered"
                    else:
                        coverage_status = "partial"

                    if not include_already_covered and coverage_status == "covered":
                        continue

                    item.update(
                        {
                            "quote_rows": quote_rows,
                            "first_quote_date": first_quote_date,
                            "last_quote_date": last_quote_date,
                            "coverage_status": coverage_status,
                        }
                    )
                    rows.append(item)
                    if (
                        limit is not None
                        and int(limit) > 0
                        and len(rows) >= int(limit)
                    ):
                        break
                return rows
        except Exception as e:
            self.db_logger.error(
                "Failed to list delisted A-share quote backfill candidates: %s", e
            )
            return []

    async def get_delisted_a_share_quote_coverage_by_year(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """Summarize local quote coverage for delisted A-share stocks by delisted year."""
        try:
            normalized_exchanges = normalize_sequence_filter(exchanges) or [
                "SSE",
                "SZSE",
                "BSE",
            ]
            async with self._session_context(session) as (active_session, _):
                year = func.strftime("%Y", InstrumentDB.delisted_date)
                stmt = (
                    select(
                        InstrumentDB.instrument_id,
                        InstrumentDB.listed_date,
                        InstrumentDB.delisted_date,
                        year.label("delisted_year"),
                    )
                    .filter(
                        InstrumentDB.type == "stock",
                        InstrumentDB.exchange.in_(normalized_exchanges),
                        InstrumentDB.listed_date.isnot(None),
                        InstrumentDB.delisted_date.isnot(None),
                    )
                    .order_by(year)
                )
                if delisted_year_start is not None:
                    stmt = stmt.filter(year >= str(int(delisted_year_start)))
                if delisted_year_end is not None:
                    stmt = stmt.filter(year <= str(int(delisted_year_end)))
                stmt = stmt.order_by(year, InstrumentDB.instrument_id)
                result = await active_session.execute(stmt)
                instrument_rows = [dict(row) for row in result.mappings().all()]
                ids_to_check = [
                    row["instrument_id"]
                    for row in instrument_rows
                    if row.get("instrument_id")
                ]
                coverage_by_id: Dict[str, Dict[str, Any]] = {}
                for chunk in chunked_values(ids_to_check):
                    coverage_stmt = (
                        select(
                            DailyQuoteDB.instrument_id.label("instrument_id"),
                            func.count(DailyQuoteDB.instrument_id).label("quote_rows"),
                            func.min(DailyQuoteDB.time).label("first_quote_date"),
                            func.max(DailyQuoteDB.time).label("last_quote_date"),
                        )
                        .filter(DailyQuoteDB.instrument_id.in_(chunk))
                        .group_by(DailyQuoteDB.instrument_id)
                    )
                    coverage_result = await active_session.execute(coverage_stmt)
                    for row in coverage_result.mappings().all():
                        coverage_by_id[row["instrument_id"]] = dict(row)

                grouped: Dict[str, Dict[str, Any]] = {}
                for item in instrument_rows:
                    delisted_year = str(item.get("delisted_year") or "")
                    if not delisted_year:
                        continue
                    bucket = grouped.setdefault(
                        delisted_year,
                        {
                            "delisted_year": delisted_year,
                            "instrument_count": 0,
                            "with_quotes_count": 0,
                            "no_quotes_count": 0,
                            "covered_count": 0,
                            "first_quote_date": None,
                            "last_quote_date": None,
                        },
                    )
                    bucket["instrument_count"] += 1
                    coverage = coverage_by_id.get(item.get("instrument_id"), {})
                    quote_rows = int(coverage.get("quote_rows") or 0)
                    first_quote = coerce_date_value(coverage.get("first_quote_date"))
                    last_quote = coerce_date_value(coverage.get("last_quote_date"))
                    listed = coerce_date_value(item.get("listed_date"))
                    delisted = coerce_date_value(item.get("delisted_date"))

                    if quote_rows > 0:
                        bucket["with_quotes_count"] += 1
                        raw_first = coverage.get("first_quote_date")
                        raw_last = coverage.get("last_quote_date")
                        if raw_first is not None and (
                            bucket["first_quote_date"] is None
                            or raw_first < bucket["first_quote_date"]
                        ):
                            bucket["first_quote_date"] = raw_first
                        if raw_last is not None and (
                            bucket["last_quote_date"] is None
                            or raw_last > bucket["last_quote_date"]
                        ):
                            bucket["last_quote_date"] = raw_last
                    else:
                        bucket["no_quotes_count"] += 1

                    if (
                        quote_rows > 0
                        and listed
                        and delisted
                        and first_quote
                        and last_quote
                        and first_quote <= listed
                        and last_quote >= delisted
                    ):
                        bucket["covered_count"] += 1

                rows = []
                for delisted_year in sorted(grouped):
                    item = grouped[delisted_year]
                    item["uncovered_count"] = (
                        item["instrument_count"] - item["covered_count"]
                    )
                    rows.append(item)
                return rows
        except Exception as e:
            self.db_logger.error(
                "Failed to summarize delisted A-share quote coverage: %s", e
            )
            return []

    async def get_instruments_with_filters(
        self,
        exchange: str = None,
        instrument_type: str = None,
        industry: str = None,
        sector: str = None,
        market: str = None,
        status: str = None,
        is_active: bool = None,
        is_st: bool = None,
        trading_status: int = None,
        listed_after: date = None,
        listed_before: date = None,
        delisted_after: date = None,
        delisted_before: date = None,
        limit: int = 100,
        offset: int = 0,
        sort_by: str = "symbol",
        sort_order: str = "asc",
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """根据过滤条件获取交易品种列表"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB)

                if exchange:
                    stmt = stmt.filter(InstrumentDB.exchange == exchange)
                if instrument_type:
                    stmt = stmt.filter(InstrumentDB.type == instrument_type.lower())
                if industry:
                    stmt = stmt.filter(InstrumentDB.industry == industry)
                if sector:
                    stmt = stmt.filter(InstrumentDB.sector == sector)
                if market:
                    stmt = stmt.filter(InstrumentDB.market == market)
                if status:
                    stmt = stmt.filter(InstrumentDB.status == status)
                if is_active is not None:
                    stmt = stmt.filter(InstrumentDB.is_active == is_active)
                if is_st is not None:
                    stmt = stmt.filter(InstrumentDB.is_st == is_st)
                if trading_status is not None:
                    stmt = stmt.filter(InstrumentDB.trading_status == trading_status)
                if listed_after:
                    stmt = stmt.filter(InstrumentDB.listed_date >= listed_after)
                if listed_before:
                    stmt = stmt.filter(InstrumentDB.listed_date <= listed_before)
                if delisted_after:
                    stmt = stmt.filter(InstrumentDB.delisted_date >= delisted_after)
                if delisted_before:
                    stmt = stmt.filter(InstrumentDB.delisted_date <= delisted_before)

                if hasattr(InstrumentDB, sort_by):
                    sort_column = getattr(InstrumentDB, sort_by)
                    if sort_order.lower() == "desc":
                        stmt = stmt.order_by(desc(sort_column))
                    else:
                        stmt = stmt.order_by(asc(sort_column))

                stmt = stmt.limit(limit).offset(offset)
                result = await active_session.execute(stmt)
                instruments_db = result.scalars().all()

                return [
                    self._serialize_full_instrument_row(
                        instrument, include_issue_date=True
                    )
                    for instrument in instruments_db
                ]

        except Exception as e:
            self.db_logger.error(f"Failed to get instruments with filters: {e}")
            return []

    async def save_instrument_list(
        self,
        instruments: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """保存交易品种列表（别名方法）"""
        return await self.save_instruments_batch(instruments, session=session)

    @staticmethod
    def _apply_delisted_status(record) -> None:
        """基于 delisted_date 自动校正生命周期字段（防线 B）"""
        final_delisted = getattr(record, "delisted_date", None)
        if final_delisted is None:
            return
        if isinstance(final_delisted, datetime):
            delisted_val = final_delisted.date()
        elif isinstance(final_delisted, date):
            delisted_val = final_delisted
        else:
            return
        if delisted_val <= get_shanghai_time().date():
            record.is_active = False
            record.status = "delisted"
            record.trading_status = 0

    @staticmethod
    def _should_preserve_protected_inactive_status(
        existing_status: str,
        incoming_source: str,
        incoming_delisted_date,
    ) -> bool:
        """Return True when a non-authoritative current-list source must not reactivate a row."""
        status = existing_status or ""
        protected_status = (
            status == "delisted"
            or status.startswith("auto_deactivated")
            or status in {"calculation_terminated", "inactive", "stale_no_quote"}
        )
        source = (incoming_source or "").lower()
        official_source = (
            source == "exchange_official"
            or source.endswith("_official")
            or source in {"sse_official", "szse_official", "bse_official"}
        )
        return status == "delisted" or (
            protected_status and incoming_delisted_date is None and not official_source
        )

    async def save_instruments_batch(
        self,
        instruments: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """批量保存交易品种信息"""
        try:
            unique_instruments: Dict[str, Dict[str, Any]] = {}
            duplicate_count = 0
            for instrument in instruments or []:
                instrument_id = instrument.get("instrument_id")
                if not instrument_id:
                    duplicate_count += 1
                    continue
                if instrument_id in unique_instruments:
                    duplicate_count += 1
                unique_instruments[instrument_id] = instrument

            if duplicate_count:
                self.db_logger.warning(
                    "Deduplicated %s duplicate/invalid instrument rows before batch save",
                    duplicate_count,
                )
            instruments = list(unique_instruments.values())
            if not instruments:
                return False

            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                upserted_count = 0
                for instrument_data in instruments:
                    try:
                        processed_data: Dict[str, Any] = {}
                        for key, value in instrument_data.items():
                            if key in [
                                "listed_date",
                                "delisted_date",
                                "issue_date",
                                "created_at",
                                "updated_at",
                            ]:
                                if value is None:
                                    processed_data[key] = None
                                elif isinstance(value, str):
                                    try:
                                        if value in ["", "None", "null"]:
                                            processed_data[key] = None
                                        elif len(value) == 10:
                                            processed_data[key] = datetime.strptime(
                                                value, "%Y-%m-%d"
                                            )
                                        elif len(value) > 10:
                                            processed_data[key] = (
                                                datetime.fromisoformat(
                                                    value.replace("Z", "+00:00")
                                                )
                                            )
                                        else:
                                            processed_data[key] = None
                                    except (ValueError, TypeError):
                                        self.db_logger.warning(
                                            f"Invalid date format for {key}: {value}"
                                        )
                                        processed_data[key] = None
                                else:
                                    processed_data[key] = value
                            else:
                                processed_data[key] = value

                        stmt = select(InstrumentDB).filter(
                            InstrumentDB.instrument_id
                            == processed_data["instrument_id"]
                        )
                        result = await active_session.execute(stmt)
                        existing = result.scalar_one_or_none()

                        source_text = str(processed_data.get("source") or "").lower()
                        fallback_terminal = (
                            processed_data.get("type") == "stock"
                            and processed_data.get("exchange") in {"SSE", "SZSE", "BSE"}
                            and any(
                                name in source_text
                                for name in ("baostock", "akshare", "pytdx")
                            )
                            and (
                                processed_data.get("delisted_date") is not None
                                or processed_data.get("status") == "delisted"
                            )
                        )
                        if fallback_terminal:
                            if existing is None:
                                continue
                            for key in (
                                "delisted_date",
                                "status",
                                "is_active",
                                "trading_status",
                            ):
                                processed_data.pop(key, None)

                        if existing:
                            existing_type = getattr(existing, "type", None)
                            incoming_type = processed_data.get("type")
                            if (
                                existing_type
                                and incoming_type
                                and existing_type != incoming_type
                            ):
                                incoming_source = processed_data.get("source")
                                if existing_type == "stock" and incoming_type == "index":
                                    self.db_logger.warning(
                                        "Skipped instrument type collision for %s: "
                                        "existing=%s incoming=%s source=%s",
                                        processed_data.get("instrument_id"),
                                        existing_type,
                                        incoming_type,
                                        incoming_source,
                                    )
                                    continue
                            for key, value in processed_data.items():
                                if (
                                    key == "delisted_date"
                                    and value is None
                                    and getattr(existing, key, None) is not None
                                ):
                                    continue
                                existing_status = getattr(existing, "status", "") or ""
                                incoming_source = processed_data.get("source")
                                incoming_delisted_date = processed_data.get(
                                    "delisted_date"
                                )
                                if (
                                    key
                                    in (
                                        "is_active",
                                        "status",
                                        "trading_status",
                                        "delisted_date",
                                    )
                                    and self._should_preserve_protected_inactive_status(
                                        existing_status,
                                        incoming_source,
                                        incoming_delisted_date,
                                    )
                                ):
                                    continue

                                if (
                                    hasattr(existing, key)
                                    and getattr(existing, key) != value
                                ):
                                    setattr(existing, key, value)
                            existing.updated_at = get_shanghai_time()
                            if existing.status == "delisted":
                                existing.is_active = False
                                existing.trading_status = 0
                            self._apply_delisted_status(existing)
                        else:
                            try:
                                required_fields = [
                                    "instrument_id",
                                    "symbol",
                                    "name",
                                    "exchange",
                                    "type",
                                    "currency",
                                ]
                                for field in required_fields:
                                    if field not in processed_data:
                                        self.db_logger.warning(
                                            f"Missing required field '{field}' for "
                                            "instrument "
                                            f"{instrument_data.get('instrument_id', 'unknown')}"
                                        )

                                valid_data = {
                                    k: v
                                    for k, v in processed_data.items()
                                    if hasattr(InstrumentDB, k)
                                }

                                self.db_logger.debug(
                                    "Creating instrument "
                                    f"{processed_data.get('instrument_id', 'unknown')} "
                                    f"with {len(valid_data)} fields"
                                )

                                db_instrument = InstrumentDB(**valid_data)
                                active_session.add(db_instrument)
                                self._apply_delisted_status(db_instrument)
                            except Exception as create_error:
                                self.db_logger.error(
                                    f"Error creating instrument: {create_error}"
                                )
                                self.db_logger.error(
                                    f"Original data keys: {list(processed_data.keys())}"
                                )
                                raise
                        upserted_count += 1
                    except Exception as e:
                        self.db_logger.error(
                            "Error saving instrument "
                            f"{instrument_data.get('instrument_id', 'unknown')}: {e}"
                        )

                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                self.db_logger.info(
                    f"Successfully upserted {upserted_count}/{len(instruments)} "
                    "instruments"
                )
                return upserted_count > 0

        except Exception as e:
            self.db_logger.error(f"Failed to save instruments batch: {e}")
            self.db_logger.error(f"Traceback: {traceback.format_exc()}")
            return False

    async def get_instruments_list(
        self,
        exchange: str = None,
        type: str = None,
        is_active: bool = True,
        status: str = None,
        industry: str = None,
        limit: int = None,
        offset: int = 0,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """获取交易品种列表"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB)

                if exchange:
                    stmt = stmt.filter(InstrumentDB.exchange == exchange)
                if type:
                    stmt = stmt.filter(InstrumentDB.type == type)
                if is_active is not None:
                    stmt = stmt.filter(InstrumentDB.is_active == is_active)
                if status:
                    stmt = stmt.filter(InstrumentDB.status == status)
                if industry:
                    stmt = stmt.filter(InstrumentDB.industry == industry)

                stmt = stmt.order_by(InstrumentDB.exchange, InstrumentDB.symbol)
                if limit:
                    stmt = stmt.limit(limit).offset(offset)
                result = await active_session.execute(stmt)
                query = result.scalars().all()

                return [
                    self._serialize_full_instrument_row(
                        instrument, include_issue_date=True
                    )
                    for instrument in query
                ]

        except Exception as e:
            self.db_logger.error(f"Failed to get instruments list: {e}")
            return []

    async def get_instrument_info(
        self,
        symbol: str = None,
        instrument_id: str = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """获取单个交易品种详细信息"""
        if not symbol and not instrument_id:
            self.db_logger.warning(
                "get_instrument_info called without symbol or instrument_id"
            )
            return None

        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB)

                if instrument_id:
                    stmt = stmt.filter(InstrumentDB.instrument_id == instrument_id)
                elif symbol:
                    stmt = stmt.filter(InstrumentDB.symbol == symbol)
                    stmt = stmt.order_by(InstrumentDB.type.desc())
                else:
                    return None

                result = await active_session.execute(stmt)
                instrument = result.scalars().first()
                if not instrument:
                    return None

                return self._serialize_full_instrument_row(
                    instrument, include_issue_date=True
                )

        except Exception as e:
            self.db_logger.error(f"Failed to get instrument info: {e}")
            return None

    async def get_instrument_by_id(
        self,
        instrument_id: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """根据ID获取交易品种信息 (get_instrument_info的别名)"""
        return await self.get_instrument_info(
            instrument_id=instrument_id, session=session
        )

    async def get_instrument_by_symbol(
        self,
        symbol: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """根据交易代码获取交易品种信息 (get_instrument_info的别名)"""
        return await self.get_instrument_info(symbol=symbol, session=session)

    # === Delegated Lifecycle Operations ===

    async def mark_instrument_delisted(
        self,
        instrument_id: str,
        *,
        delisted_date: Optional[Union[str, date, datetime]] = None,
        source: str = "cninfo_bse_delisting",
        evidence: Optional[Dict[str, Any]] = None,
        plan_keys: Sequence[str] = (),
        date_correction: Optional[Dict[str, Any]] = None,
    ) -> bool:
        return await self._lifecycle_repo.mark_instrument_delisted(
            instrument_id,
            delisted_date=delisted_date,
            source=source,
            evidence=evidence,
            plan_keys=plan_keys,
            date_correction=date_correction,
        )

    async def load_a_share_delisting_state(
        self, exchanges: Sequence[str]
    ) -> Dict[str, Any]:
        return await self._lifecycle_repo.load_a_share_delisting_state(exchanges)

    async def mark_instrument_active(
        self,
        instrument_id: str,
        *,
        source: str,
        listed_date: Optional[Union[str, date, datetime]] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._lifecycle_repo.mark_instrument_active(
            instrument_id,
            source=source,
            listed_date=listed_date,
            session=session,
        )

    async def mark_instrument_suspended(
        self,
        instrument_id: str,
        *,
        source: str,
        market: Optional[str] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._lifecycle_repo.mark_instrument_suspended(
            instrument_id, source=source, market=market, session=session
        )

    async def mark_instrument_untradable(
        self,
        instrument_id: str,
        *,
        source: str,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._lifecycle_repo.mark_instrument_untradable(
            instrument_id, source=source, session=session
        )

    async def mark_index_lifecycle_state(
        self,
        instrument_id: str,
        *,
        lifecycle_state: str,
        source: str,
        effective_date: Optional[Union[str, date, datetime]] = None,
        last_quote_date: Optional[Union[str, date, datetime]] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._lifecycle_repo.mark_index_lifecycle_state(
            instrument_id,
            lifecycle_state=lifecycle_state,
            source=source,
            effective_date=effective_date,
            last_quote_date=last_quote_date,
            session=session,
        )

    async def mark_instruments_excluded(
        self,
        instrument_ids: List[str],
        *,
        source: str = "hkex_product_scope_exclusion",
        session: Optional[AsyncSession] = None,
    ) -> int:
        return await self._lifecycle_repo.mark_instruments_excluded(
            instrument_ids, source=source, session=session
        )

    async def save_instrument_master_metadata_batch(
        self,
        rows: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        return await self._lifecycle_repo.save_instrument_master_metadata_batch(
            rows, session=session
        )

    async def get_instrument_master_listing_date_reviews(
        self, instrument_ids: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        return await self._lifecycle_repo.get_instrument_master_listing_date_reviews(
            instrument_ids
        )

    async def get_instrument_master_lineage_metadata(
        self,
        instrument_ids: Sequence[str],
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Dict[str, Any]]:
        return await self._lifecycle_repo.get_instrument_master_lineage_metadata(
            instrument_ids, session=session
        )

    @staticmethod
    def _preserve_reviewed_lineage_metadata(
        existing_metadata_json: Optional[str],
        incoming_row: Dict[str, Any],
    ) -> Dict[str, Any]:
        return InstrumentLifecycleRepository._preserve_reviewed_lineage_metadata(
            existing_metadata_json, incoming_row
        )

    async def save_instrument_master_discrepancies(
        self,
        rows: List[Dict[str, Any]],
        *,
        exchange: str,
        run_id: str,
        session: Optional[AsyncSession] = None,
    ) -> int:
        return await self._lifecycle_repo.save_instrument_master_discrepancies(
            rows, exchange=exchange, run_id=run_id, session=session
        )

    async def save_index_lifecycle_evidence(
        self,
        rows: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        return await self._lifecycle_repo.save_index_lifecycle_evidence(
            rows, session=session
        )

    async def get_index_lifecycle_evidence(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        states: Optional[List[str]] = None,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        return await self._lifecycle_repo.get_index_lifecycle_evidence(
            exchanges=exchanges, states=states, session=session
        )

    async def cleanup_ghost_instruments(
        self,
        grace_days: int,
        zombie_grace_days: int = 180,
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        return await self._lifecycle_repo.cleanup_ghost_instruments(
            grace_days, zombie_grace_days=zombie_grace_days, session=session
        )
