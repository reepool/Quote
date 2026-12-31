"""Daily quote repository for ``quotes.db``."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import math
from typing import Any, Callable, Dict, List, Optional, Union

import pandas as pd
from sqlalchemy import and_, case, func, or_, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import DailyQuoteDB, InstrumentDB
from utils.date_utils import get_shanghai_time

from .calendar_repository import CalendarRepository
from .common import (
    QuoteRepositoryBase,
    coerce_datetime,
    daily_quote_hash,
    daily_quote_payload,
    empty_write_stats,
)
from .quote_maintenance_ops_repository import QuoteMaintenanceOpsRepository
from .watermark_repository import WatermarkRepository


class DailyQuoteRepository(QuoteRepositoryBase):
    """Repository for ``daily_quotes`` reads, CDC-aware writes, and coverage queries."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
        calendar_repo: Optional[CalendarRepository] = None,
        watermark_repo: Optional[WatermarkRepository] = None,
        maintenance_ops: Optional[QuoteMaintenanceOpsRepository] = None,
    ) -> None:
        super().__init__(
            db=db,
            session_provider=session_provider,
            sync_session_provider=sync_session_provider,
            db_logger=db_logger,
            config_manager=config_manager,
        )
        self._calendar_repo = (
            calendar_repo
            if calendar_repo is not None
            else CalendarRepository(
                db=self.db,
                session_provider=self._session_provider,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        )
        self._watermark_repo = (
            watermark_repo
            if watermark_repo is not None
            else WatermarkRepository(
                db=self.db,
                session_provider=self._session_provider,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        )
        self._maintenance_ops = (
            maintenance_ops
            if maintenance_ops is not None
            else QuoteMaintenanceOpsRepository(
                db=self.db,
                session_provider=self._session_provider,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        )

    async def get_existing_data_dates(
        self,
        instrument_id: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[date]:
        """获取指定品种的已有数据日期"""
        try:
            query_start = (
                datetime.combine(start_date, datetime.min.time())
                if isinstance(start_date, date) and not isinstance(start_date, datetime)
                else start_date
            )
            query_end = (
                datetime.combine(end_date, datetime.max.time())
                if isinstance(end_date, date) and not isinstance(end_date, datetime)
                else end_date
            )
            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(DailyQuoteDB.time)
                    .filter(
                        DailyQuoteDB.instrument_id == instrument_id,
                        DailyQuoteDB.time >= query_start,
                        DailyQuoteDB.time <= query_end,
                    )
                    .order_by(DailyQuoteDB.time)
                )

                result = await active_session.execute(stmt)
                dates = []
                for row in result.scalars().all():
                    if isinstance(row, datetime):
                        dates.append(row.date())
                    else:
                        dates.append(row)

                return dates

        except Exception as e:
            self.db_logger.error(
                f"Failed to get existing data dates for {instrument_id}: {e}"
            )
            return []

    async def count_quotes_by_instrument(
        self,
        instrument_id: str,
        start_date: date = None,
        end_date: date = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """统计指定股票的数据记录数"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(func.count())
                    .select_from(DailyQuoteDB)
                    .filter(DailyQuoteDB.instrument_id == instrument_id)
                )

                if start_date:
                    stmt = stmt.filter(DailyQuoteDB.time >= start_date)
                if end_date:
                    stmt = stmt.filter(DailyQuoteDB.time <= end_date)

                return await active_session.scalar(stmt)

        except Exception as e:
            self.db_logger.error(f"Failed to count quotes for {instrument_id}: {e}")
            return 0

    async def get_daily_coverage(
        self,
        as_of: date,
        exchange: Optional[str] = None,
        instrument_type: str = "stock",
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """给定日期, 返回当日上市证券数与库内有行情证券数 (REQ-01.3)"""
        try:
            day_str = as_of.isoformat()
            async with self._session_context(session) as (active_session, _):
                listed_stmt = (
                    select(func.count())
                    .select_from(InstrumentDB)
                    .filter(
                        InstrumentDB.listed_date <= as_of,
                        or_(
                            InstrumentDB.delisted_date.is_(None),
                            InstrumentDB.delisted_date >= as_of,
                        ),
                    )
                )
                if instrument_type:
                    listed_stmt = listed_stmt.filter(
                        InstrumentDB.type == instrument_type
                    )
                if exchange:
                    listed_stmt = listed_stmt.filter(InstrumentDB.exchange == exchange)
                listed_count = await active_session.scalar(listed_stmt) or 0

                def _quoted_count_stmt(*, require_known_listed_date: bool):
                    stmt = (
                        select(func.count(func.distinct(DailyQuoteDB.instrument_id)))
                        .select_from(DailyQuoteDB)
                        .filter(func.date(DailyQuoteDB.time) == day_str)
                    )
                    stmt = stmt.join(
                        InstrumentDB,
                        InstrumentDB.instrument_id == DailyQuoteDB.instrument_id,
                    )
                    if instrument_type:
                        stmt = stmt.filter(InstrumentDB.type == instrument_type)
                    if exchange:
                        stmt = stmt.filter(InstrumentDB.exchange == exchange)
                    if require_known_listed_date:
                        stmt = stmt.filter(InstrumentDB.listed_date.isnot(None))
                    else:
                        stmt = stmt.filter(InstrumentDB.listed_date.is_(None))
                    return stmt

                quoted_count = (
                    await active_session.scalar(
                        _quoted_count_stmt(require_known_listed_date=True)
                    )
                    or 0
                )
                unknown_listed_date_quoted_count = (
                    await active_session.scalar(
                        _quoted_count_stmt(require_known_listed_date=False)
                    )
                    or 0
                )

                ratio = (quoted_count / listed_count) if listed_count else None
                return {
                    "date": day_str,
                    "exchange": exchange,
                    "instrument_type": instrument_type,
                    "listed_count": int(listed_count),
                    "quoted_count": int(quoted_count),
                    "unknown_listed_date_quoted_count": int(
                        unknown_listed_date_quoted_count
                    ),
                    "coverage_ratio": ratio,
                }
        except Exception as e:
            self.db_logger.error(f"Failed to compute daily coverage for {as_of}: {e}")
            return {
                "date": as_of.isoformat(),
                "exchange": exchange,
                "instrument_type": instrument_type,
                "listed_count": 0,
                "quoted_count": 0,
                "unknown_listed_date_quoted_count": 0,
                "coverage_ratio": None,
            }

    async def get_instrument_date_range(
        self,
        instrument_id: str,
        start_date: date = None,
        end_date: date = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """获取指定股票的数据日期范围"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(
                    func.min(DailyQuoteDB.time).label("min_date"),
                    func.max(DailyQuoteDB.time).label("max_date"),
                ).filter(DailyQuoteDB.instrument_id == instrument_id)

                if start_date:
                    stmt = stmt.filter(DailyQuoteDB.time >= start_date)
                if end_date:
                    stmt = stmt.filter(DailyQuoteDB.time <= end_date)

                result = (await active_session.execute(stmt)).first()

                if result and result.min_date:
                    return {
                        "start_date": (
                            result.min_date.date()
                            if isinstance(result.min_date, datetime)
                            else result.min_date
                        ),
                        "end_date": (
                            result.max_date.date()
                            if isinstance(result.max_date, datetime)
                            else result.max_date
                        ),
                    }
                return {}

        except Exception as e:
            self.db_logger.error(f"Failed to get date range for {instrument_id}: {e}")
            return {}

    async def get_daily_quotes(
        self,
        instrument_id: str = None,
        symbol: str = None,
        start_date: datetime = None,
        end_date: datetime = None,
        tradestatus: int = None,
        is_complete: bool = None,
        min_volume: int = None,
        include_quality: bool = True,
        limit: int = None,
        return_format: str = "pandas",
        *,
        session: Optional[AsyncSession] = None,
    ) -> Any:
        """获取日线数据（别名方法）"""
        return await self.get_daily_data(
            instrument_id=instrument_id,
            symbol=symbol,
            start_date=start_date,
            end_date=end_date,
            tradestatus=tradestatus,
            is_complete=is_complete,
            min_volume=min_volume,
            limit=limit,
            return_format=return_format,
            session=session,
        )

    async def save_daily_data(
        self,
        quotes: List[Dict[str, Any]],
        *,
        return_stats: bool = False,
        insert_only: bool = False,
        enforce_trading_calendar: Optional[bool] = None,
        calendar_statuses: Optional[Dict[str, Dict[date, Any]]] = None,
        calendar_start_date: Optional[date] = None,
        calendar_end_date: Optional[date] = None,
        default_exchange: Optional[str] = None,
        instrument_type: Optional[str] = None,
        session: Optional[AsyncSession] = None,
    ) -> Union[bool, Dict[str, int]]:
        """批量保存日线数据（支持可选 ``session`` 跨仓储原子事务透传）."""
        if not quotes:
            return empty_write_stats() if return_stats else True
        stats = empty_write_stats()
        try:
            guard_enabled = (
                bool(enforce_trading_calendar)
                if enforce_trading_calendar is not None
                else bool(
                    getattr(
                        self.config_manager.get_settings().data,
                        "enforce_equity_trading_calendar_guard",
                        False,
                    )
                    if callable(getattr(self.config_manager, "get_settings", None))
                    else self.config_manager.get_nested(
                        "data_config.enforce_equity_trading_calendar_guard", False
                    )
                )
            )
            if guard_enabled:
                from utils.equity_trading_calendar import (
                    filter_daily_quotes_by_calendar,
                    infer_equity_exchange,
                    is_equity_calendar_exchange,
                    is_equity_instrument_type,
                    normalize_exchange_local_date,
                )

                resolved_by_exchange: Dict[str, Dict[date, Any]] = {
                    str(k).upper(): dict(v)
                    for k, v in (calendar_statuses or {}).items()
                }
                needed_dates_by_exchange: Dict[str, set] = {}
                for quote in quotes:
                    if not isinstance(quote, dict):
                        continue
                    row_type = (
                        quote.get("instrument_type")
                        or quote.get("type")
                        or instrument_type
                    )
                    if not is_equity_instrument_type(row_type):
                        continue
                    ex = infer_equity_exchange(
                        exchange=quote.get("exchange") or default_exchange,
                        instrument_id=quote.get("instrument_id"),
                    )
                    if not is_equity_calendar_exchange(ex):
                        continue
                    assert ex is not None
                    raw_ts = quote.get("time")
                    if raw_ts is None:
                        raw_ts = quote.get("date")
                    if raw_ts is None:
                        raw_ts = quote.get("trade_date")
                    qdate = normalize_exchange_local_date(raw_ts, ex)
                    if qdate is None:
                        continue
                    if qdate not in resolved_by_exchange.get(ex, {}):
                        needed_dates_by_exchange.setdefault(ex, set()).add(qdate)

                for ex, missing_dates in needed_dates_by_exchange.items():
                    fetched = await self._calendar_repo.resolve_trading_calendar_statuses(
                        ex, missing_dates, session=session
                    )
                    resolved_by_exchange.setdefault(ex, {}).update(fetched)

                filter_result = filter_daily_quotes_by_calendar(
                    quotes,
                    statuses_by_exchange=resolved_by_exchange,
                    default_exchange=default_exchange,
                    start_date=calendar_start_date,
                    end_date=calendar_end_date,
                    instrument_type=instrument_type,
                )
                if filter_result.rejected_count:
                    stats["skipped"] += filter_result.rejected_count
                    stats["calendar_rejected"] = filter_result.rejected_count
                    self.db_logger.info(
                        "Calendar write guard rejected %d equity daily bar(s): %s",
                        filter_result.rejected_count,
                        filter_result.summary(),
                    )
                quotes = filter_result.admitted
                if not quotes:
                    return stats if return_stats else True

            emit_changelog = self._watermark_repo._is_changelog_enabled(
                "quotes", "daily_quotes"
            )
            payloads_by_key: Dict[tuple, Dict[str, Any]] = {}
            for quote in quotes:
                try:
                    payload = daily_quote_payload(quote)
                    if not payload.get("instrument_id") or payload.get("time") is None:
                        stats["skipped"] += 1
                        continue
                    payload["row_hash"] = daily_quote_hash(payload)
                except (TypeError, ValueError, OverflowError) as row_error:
                    stats["failed"] += 1
                    self.db_logger.warning(
                        "Failed to normalize daily quote for %s: %s",
                        quote.get("instrument_id") if isinstance(quote, dict) else None,
                        row_error,
                    )
                    continue
                key = (payload["time"], payload["instrument_id"])
                if key in payloads_by_key:
                    stats["skipped"] += 1
                payloads_by_key[key] = payload

            normalized_payloads = list(payloads_by_key.values())
            if not normalized_payloads:
                return stats if return_stats else stats["failed"] == 0

            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                chunk_size = 1000
                for i in range(0, len(normalized_payloads), chunk_size):
                    payloads = normalized_payloads[i:i + chunk_size]

                    keys = [
                        (payload["time"], payload["instrument_id"])
                        for payload in payloads
                    ]
                    result = await active_session.execute(
                        select(DailyQuoteDB).where(
                            tuple_(
                                DailyQuoteDB.time, DailyQuoteDB.instrument_id
                            ).in_(keys)
                        )
                    )
                    existing_by_key = {
                        (row.time, row.instrument_id): row
                        for row in result.scalars().all()
                    }

                    for payload in payloads:
                        key = (payload["time"], payload["instrument_id"])
                        existing = existing_by_key.get(key)
                        if existing is None:
                            row = DailyQuoteDB(**payload, row_version=1)
                            active_session.add(row)
                            if emit_changelog:
                                active_session.add(
                                    self._watermark_repo._change_log_record(
                                        domain="quotes",
                                        dataset="daily_quotes",
                                        change_type="insert",
                                        business_key={
                                            "instrument_id": payload["instrument_id"],
                                            "trade_date": payload["time"]
                                            .date()
                                            .isoformat(),
                                        },
                                        instrument_id=payload["instrument_id"],
                                        observation_date=payload["time"],
                                        old_hash=None,
                                        new_hash=payload["row_hash"],
                                        row_version=1,
                                        source=payload.get("source"),
                                        batch_id=payload.get("batch_id"),
                                    )
                                )
                                stats["changelog_written"] += 1
                            stats["inserted"] += 1
                            continue

                        if insert_only:
                            stats["skipped"] += 1
                            continue

                        old_hash = existing.row_hash or daily_quote_hash(
                            {
                                "time": existing.time,
                                "instrument_id": existing.instrument_id,
                                "open": existing.open,
                                "high": existing.high,
                                "low": existing.low,
                                "close": existing.close,
                                "volume": existing.volume,
                                "amount": existing.amount,
                                "turnover": existing.turnover,
                                "pre_close": existing.pre_close,
                                "change": existing.change,
                                "pct_change": existing.pct_change,
                                "tradestatus": existing.tradestatus,
                                "factor": existing.factor,
                                "adjustment_type": existing.adjustment_type,
                                "is_complete": existing.is_complete,
                                "quality_score": existing.quality_score,
                                "source": existing.source,
                            }
                        )

                        # Protect existing valid pre_close/change from zero/missing placeholders
                        # produced by short fetch windows when close price has not changed.
                        incoming_pre_close = payload.get("pre_close")
                        existing_pre_close = existing.pre_close
                        incoming_close = payload.get("close")
                        existing_close = existing.close
                        if (
                            (incoming_pre_close is None or float(incoming_pre_close) <= 0)
                            and existing_pre_close is not None
                            and float(existing_pre_close) > 0
                            and incoming_close is not None
                            and existing_close is not None
                            and math.isclose(
                                float(incoming_close),
                                float(existing_close),
                                rel_tol=0.0,
                                abs_tol=1e-9,
                            )
                        ):
                            payload["pre_close"] = existing_pre_close
                            incoming_change = payload.get("change")
                            if incoming_change is None or float(incoming_change) == 0.0:
                                expected_change = round(
                                    float(incoming_close) - float(existing_pre_close), 6
                                )
                                if (
                                    existing.change is not None
                                    and math.isclose(
                                        float(existing.change),
                                        expected_change,
                                        rel_tol=0.0,
                                        abs_tol=1e-6,
                                    )
                                ):
                                    payload["change"] = existing.change
                                else:
                                    payload["change"] = expected_change
                            payload["row_hash"] = daily_quote_hash(payload)

                        if old_hash == payload["row_hash"]:
                            if existing.row_hash is None:
                                existing.row_hash = old_hash
                            if not existing.row_version:
                                existing.row_version = 1
                            stats["unchanged"] += 1
                            continue

                        previous_version = existing.row_version or 1
                        next_version = previous_version + 1
                        for field in (
                            "open",
                            "high",
                            "low",
                            "close",
                            "volume",
                            "amount",
                            "turnover",
                            "pre_close",
                            "change",
                            "pct_change",
                            "tradestatus",
                            "factor",
                            "adjustment_type",
                            "is_complete",
                            "quality_score",
                            "source",
                            "batch_id",
                        ):
                            setattr(existing, field, payload.get(field))
                        existing.row_hash = payload["row_hash"]
                        existing.row_version = next_version
                        existing.updated_at = get_shanghai_time()
                        if emit_changelog:
                            active_session.add(
                                self._watermark_repo._change_log_record(
                                    domain="quotes",
                                    dataset="daily_quotes",
                                    change_type="update",
                                    business_key={
                                        "instrument_id": payload["instrument_id"],
                                        "trade_date": payload["time"]
                                        .date()
                                        .isoformat(),
                                    },
                                    instrument_id=payload["instrument_id"],
                                    observation_date=payload["time"],
                                    old_hash=old_hash,
                                    new_hash=payload["row_hash"],
                                    row_version=next_version,
                                    source=payload.get("source"),
                                    batch_id=payload.get("batch_id"),
                                )
                            )
                            stats["changelog_written"] += 1
                        stats["changed"] += 1

                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()

                self.db_logger.info("Saved daily quotes with CDC counters: %s", stats)
                return stats if return_stats else True

        except Exception as e:
            self.db_logger.error(f"Failed to save daily data: {e}")
            if return_stats:
                skipped = int(stats.get("skipped", 0) or 0)
                stats = empty_write_stats()
                stats["skipped"] = skipped
                stats["failed"] = max(0, len(quotes) - skipped)
                return stats
            return False

    async def save_daily_quotes(
        self,
        quotes: List[Dict[str, Any]],
        *,
        return_stats: bool = False,
        insert_only: bool = False,
        enforce_trading_calendar: Optional[bool] = None,
        calendar_statuses: Optional[Dict[str, Dict[date, Any]]] = None,
        calendar_start_date: Optional[date] = None,
        calendar_end_date: Optional[date] = None,
        default_exchange: Optional[str] = None,
        instrument_type: Optional[str] = None,
        session: Optional[AsyncSession] = None,
    ) -> Union[bool, Dict[str, int]]:
        """批量保存日线数据 (save_daily_data的别名)"""
        return await self.save_daily_data(
            quotes,
            return_stats=return_stats,
            insert_only=insert_only,
            enforce_trading_calendar=enforce_trading_calendar,
            calendar_statuses=calendar_statuses,
            calendar_start_date=calendar_start_date,
            calendar_end_date=calendar_end_date,
            default_exchange=default_exchange,
            instrument_type=instrument_type,
            session=session,
        )

    async def get_daily_data(
        self,
        instrument_id: str = None,
        symbol: str = None,
        start_date: datetime = None,
        end_date: datetime = None,
        tradestatus: int = None,
        is_complete: bool = None,
        min_volume: int = None,
        limit: int = None,
        return_format: str = "pandas",
        *,
        session: Optional[AsyncSession] = None,
    ) -> Union[pd.DataFrame, List[Dict]]:
        """获取日线数据"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(DailyQuoteDB)

                if instrument_id:
                    stmt = stmt.filter(DailyQuoteDB.instrument_id == instrument_id)
                elif symbol:
                    stmt = stmt.join(InstrumentDB).filter(InstrumentDB.symbol == symbol)

                if start_date:
                    stmt = stmt.filter(DailyQuoteDB.time >= start_date)
                if end_date:
                    stmt = stmt.filter(DailyQuoteDB.time <= end_date)

                if tradestatus is not None:
                    stmt = stmt.filter(DailyQuoteDB.tradestatus == tradestatus)
                if is_complete is not None:
                    stmt = stmt.filter(DailyQuoteDB.is_complete == is_complete)
                if min_volume:
                    stmt = stmt.filter(DailyQuoteDB.volume >= min_volume)

                stmt = stmt.order_by(DailyQuoteDB.time.desc())
                if limit:
                    stmt = stmt.limit(limit)
                result = await active_session.execute(stmt)
                query = result.scalars().all()

                results = []
                for quote in query:
                    results.append(
                        {
                            "time": quote.time,
                            "instrument_id": quote.instrument_id,
                            "open": quote.open,
                            "high": quote.high,
                            "low": quote.low,
                            "close": quote.close,
                            "volume": quote.volume,
                            "amount": quote.amount,
                            "turnover": quote.turnover,
                            "pre_close": quote.pre_close,
                            "change": quote.change,
                            "pct_change": quote.pct_change,
                            "tradestatus": quote.tradestatus,
                            "factor": quote.factor,
                            "adjustment_type": quote.adjustment_type,
                            "is_complete": quote.is_complete,
                            "quality_score": quote.quality_score,
                            "source": quote.source,
                            "batch_id": quote.batch_id,
                            "created_at": quote.created_at,
                            "updated_at": quote.updated_at,
                        }
                    )

                if return_format == "pandas":
                    return pd.DataFrame(results)
                return results

        except Exception as e:
            self.db_logger.error(f"Failed to get daily data: {e}")
            return pd.DataFrame() if return_format == "pandas" else []

    async def get_latest_quote_date(
        self,
        instrument_id: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[datetime]:
        """获取最新日期"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(DailyQuoteDB)
                    .filter(DailyQuoteDB.instrument_id == instrument_id)
                    .order_by(DailyQuoteDB.time.desc())
                    .limit(1)
                )
                result = await active_session.execute(stmt)
                latest = result.scalar_one_or_none()
                if latest:
                    return latest.time
                return None

        except Exception as e:
            self.db_logger.error(
                f"Failed to get latest quote date for {instrument_id}: {e}"
            )
            return None

    async def get_daily_quote(
        self,
        instrument_id: str,
        quote_date: Union[date, datetime],
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return one quote row for an instrument and trade date."""
        try:
            start = coerce_datetime(quote_date)
            if start is None:
                return None
            end = start + timedelta(days=1)
            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(DailyQuoteDB)
                    .where(
                        DailyQuoteDB.instrument_id == instrument_id,
                        DailyQuoteDB.time >= start,
                        DailyQuoteDB.time < end,
                    )
                    .order_by(DailyQuoteDB.time.desc())
                    .limit(1)
                )
                row = (await active_session.execute(stmt)).scalar_one_or_none()
                if row is None:
                    return None
                return {
                    "time": row.time,
                    "instrument_id": row.instrument_id,
                    "open": row.open,
                    "high": row.high,
                    "low": row.low,
                    "close": row.close,
                    "volume": row.volume,
                    "amount": row.amount,
                    "tradestatus": row.tradestatus,
                    "is_complete": row.is_complete,
                    "quality_score": row.quality_score,
                    "source": row.source,
                }
        except Exception as e:
            self.db_logger.error(
                "Failed to get daily quote for %s on %s: %s",
                instrument_id,
                quote_date,
                e,
            )
            return None

    async def get_latest_stock_quote_dates_by_exchange(
        self,
        exchanges: List[str],
        *,
        listed_on_or_before: Optional[date] = None,
        completed_on_or_before: Optional[date] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, date]:
        """Return the latest date completely covered by tradable stocks."""
        normalized_exchanges = sorted(
            {
                str(exchange or "").strip().upper()
                for exchange in exchanges
                if str(exchange or "").strip()
            }
        )
        if not normalized_exchanges:
            return {}
        try:
            async with self._session_context(session) as (active_session, _):
                bounded_quotes = select(
                    DailyQuoteDB.instrument_id.label("instrument_id"),
                    DailyQuoteDB.time.label("quote_time"),
                    DailyQuoteDB.is_complete.label("is_complete"),
                    DailyQuoteDB.tradestatus.label("tradestatus"),
                )
                if completed_on_or_before is not None:
                    bounded_quotes = bounded_quotes.where(
                        DailyQuoteDB.time
                        <= datetime.combine(
                            completed_on_or_before, datetime.max.time()
                        )
                    )
                bounded_quotes = bounded_quotes.subquery()
                latest_observation_dates = (
                    select(
                        bounded_quotes.c.instrument_id,
                        func.max(bounded_quotes.c.quote_time).label(
                            "latest_observation_date"
                        ),
                    )
                    .group_by(bounded_quotes.c.instrument_id)
                    .subquery()
                )
                latest_observation_states = (
                    select(
                        bounded_quotes.c.instrument_id,
                        bounded_quotes.c.tradestatus,
                    )
                    .join(
                        latest_observation_dates,
                        and_(
                            latest_observation_dates.c.instrument_id
                            == bounded_quotes.c.instrument_id,
                            latest_observation_dates.c.latest_observation_date
                            == bounded_quotes.c.quote_time,
                        ),
                    )
                    .subquery()
                )
                eligible_instrument_filters = [
                    InstrumentDB.exchange.in_(normalized_exchanges),
                    InstrumentDB.type == "stock",
                    InstrumentDB.is_active.is_(True),
                    InstrumentDB.trading_status == 1,
                    ~InstrumentDB.name.endswith("退"),
                ]
                if listed_on_or_before is not None:
                    listing_cutoff = datetime.combine(
                        listed_on_or_before, datetime.max.time()
                    )
                    eligible_instrument_filters.append(
                        or_(
                            InstrumentDB.listed_date.is_(None),
                            InstrumentDB.listed_date <= listing_cutoff,
                        )
                    )
                latest_by_instrument = (
                    select(
                        InstrumentDB.exchange.label("exchange"),
                        InstrumentDB.instrument_id.label("instrument_id"),
                        func.max(
                            case(
                                (
                                    or_(
                                        bounded_quotes.c.is_complete.is_(True),
                                        bounded_quotes.c.is_complete.is_(None),
                                    ),
                                    bounded_quotes.c.quote_time,
                                ),
                                else_=None,
                            )
                        ).label("latest_quote_date"),
                        latest_observation_states.c.tradestatus.label(
                            "latest_tradestatus"
                        ),
                    )
                    .select_from(InstrumentDB)
                    .outerjoin(
                        bounded_quotes,
                        bounded_quotes.c.instrument_id == InstrumentDB.instrument_id,
                    )
                    .outerjoin(
                        latest_observation_states,
                        latest_observation_states.c.instrument_id
                        == InstrumentDB.instrument_id,
                    )
                    .filter(*eligible_instrument_filters)
                    .group_by(
                        InstrumentDB.exchange,
                        InstrumentDB.instrument_id,
                        latest_observation_states.c.tradestatus,
                    )
                    .subquery()
                )
                currently_tradable_quotes = (
                    select(latest_by_instrument)
                    .where(
                        or_(
                            latest_by_instrument.c.latest_tradestatus.is_(None),
                            latest_by_instrument.c.latest_tradestatus == 1,
                        )
                    )
                    .subquery()
                )
                stmt = select(
                    currently_tradable_quotes.c.exchange,
                    func.min(currently_tradable_quotes.c.latest_quote_date).label(
                        "latest_quote_date"
                    ),
                    func.count().label("expected_instruments"),
                    func.count(currently_tradable_quotes.c.latest_quote_date).label(
                        "covered_instruments"
                    ),
                ).group_by(currently_tradable_quotes.c.exchange)
                rows = (await active_session.execute(stmt)).all()
                return {
                    str(exchange): (
                        latest.date() if isinstance(latest, datetime) else latest
                    )
                    for exchange, latest, expected, covered in rows
                    if (
                        exchange
                        and latest is not None
                        and int(expected or 0) > 0
                        and int(covered or 0) == int(expected or 0)
                    )
                }
        except Exception as exc:
            self.db_logger.error(
                "Failed to get latest stock quote dates by exchange: %s", exc
            )
            return {}

    async def get_existing_data_dates_by_exchange(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> set:
        """获取指定交易所的已有数据日期集合"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(InstrumentDB.instrument_id).filter(
                    InstrumentDB.exchange == exchange,
                    InstrumentDB.is_active == True,  # noqa: E712
                )
                instrument_ids_res = await active_session.execute(stmt)
                instrument_ids = instrument_ids_res.scalars().all()

                if not instrument_ids:
                    return set()

                stmt = (
                    select(DailyQuoteDB.time)
                    .filter(
                        DailyQuoteDB.instrument_id.in_(instrument_ids),
                        DailyQuoteDB.time
                        >= datetime.combine(start_date, datetime.min.time()),
                        DailyQuoteDB.time
                        <= datetime.combine(end_date, datetime.max.time()),
                    )
                    .distinct()
                )

                result = await active_session.execute(stmt)
                data_dates = set()
                for row in result.scalars().all():
                    if isinstance(row, datetime):
                        data_dates.add(row.date())
                    else:
                        data_dates.add(row)

                return data_dates

        except Exception as e:
            self.db_logger.error(
                f"Failed to get existing data dates by exchange {exchange}: {e}"
            )
            return set()

    # === Delegated Maintenance, Statistics, and Query Operations ===

    async def create_data_update(
        self,
        update_info: Dict[str, Any],
        *,
        session: Optional[AsyncSession] = None,
    ) -> str:
        return await self._maintenance_ops.create_data_update(
            update_info, session=session
        )

    async def update_data_update_progress(
        self,
        batch_id: str,
        progress: float,
        status: str = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._maintenance_ops.update_data_update_progress(
            batch_id, progress, status=status, session=session
        )

    async def get_data_updates(
        self,
        batch_id: str = None,
        status: str = None,
        limit: int = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        return await self._maintenance_ops.get_data_updates(
            batch_id=batch_id, status=status, limit=limit, session=session
        )

    async def get_database_statistics(
        self,
        fast_mode: bool = False,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        return await self._maintenance_ops.get_database_statistics(
            fast_mode=fast_mode, session=session
        )

    async def get_stats_supplement(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        return await self._maintenance_ops.get_stats_supplement(session=session)

    async def optimize_database(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._maintenance_ops.optimize_database(session=session)

    async def assess_data_quality(
        self,
        instrument_id: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> float:
        return await self._maintenance_ops.assess_data_quality(
            instrument_id, start_date, end_date, session=session
        )

    async def execute_read_query(
        self,
        query: str,
        params: Dict[str, Any] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        return await self._maintenance_ops.execute_read_query(
            query, params=params, session=session
        )

    async def execute_query(
        self,
        query: str,
        params: Dict[str, Any] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        return await self._maintenance_ops.execute_query(
            query, params=params, session=session
        )

    async def validate_data_integrity(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        return await self._maintenance_ops.validate_data_integrity(session=session)

    async def backup_database(self, backup_path: str = None) -> bool:
        return await self._maintenance_ops.backup_database(backup_path=backup_path)
