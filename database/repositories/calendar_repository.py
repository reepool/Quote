"""Three-state equity trading calendar repository for ``quotes.db``."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Union

from sqlalchemy import func
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import TradingCalendarDB
from utils.date_utils import get_shanghai_time

from .common import QuoteRepositoryBase


class CalendarRepository(QuoteRepositoryBase):
    """Repository for ``trading_calendar`` with strict ``conflict_blocked:`` semantics."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
    ) -> None:
        super().__init__(
            db=db,
            session_provider=session_provider,
            sync_session_provider=sync_session_provider,
            db_logger=db_logger,
            config_manager=config_manager,
        )

    async def save_trading_calendar(
        self,
        calendar_data: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """保存交易日历数据（批量 upsert；对四个股票交易所自动保护既有已核实证据不被弱源降级）"""
        if not calendar_data:
            return 0
        try:
            from utils.equity_trading_calendar import (
                is_equity_calendar_exchange,
                normalize_exchange_local_date,
            )

            equity_by_exchange: Dict[str, List[Dict[str, Any]]] = {}
            passthrough_rows: List[Dict[str, Any]] = []
            for entry in calendar_data:
                ex = str(entry.get("exchange") or "").strip().upper()
                if is_equity_calendar_exchange(ex):
                    equity_by_exchange.setdefault(ex, []).append(entry)
                else:
                    passthrough_rows.append(entry)

            total_saved = 0
            for ex, entries in equity_by_exchange.items():
                # Guard equity exchanges via evidence merge whenever incoming rows carry
                # source provenance OR any existing verified row overlaps the batch dates.
                has_explicit_source = any(
                    entry.get("source") is not None for entry in entries
                )
                dates = [
                    d
                    for entry in entries
                    for d in [normalize_exchange_local_date(entry.get("date"), ex)]
                    if d is not None
                ]
                use_evidence_merge = has_explicit_source
                if not use_evidence_merge and dates:
                    existing_rows = await self.get_trading_calendar_records_strict(
                        ex, min(dates), max(dates), session=session
                    )
                    if existing_rows:
                        use_evidence_merge = True
                if use_evidence_merge:
                    merge_stats = await self.save_trading_calendar_evidence(
                        ex, entries, session=session
                    )
                    total_saved += int(merge_stats.get("upserted", 0))
                else:
                    passthrough_rows.extend(entries)

            if passthrough_rows:
                async with self._session_context(session) as (
                    active_session,
                    owns_session,
                ):
                    chunk_size = 500
                    for i in range(0, len(passthrough_rows), chunk_size):
                        chunk = passthrough_rows[i:i + chunk_size]
                        stmt = sqlite_insert(TradingCalendarDB).values(chunk)
                        stmt = stmt.on_conflict_do_update(
                            index_elements=["exchange", "date"],
                            set_={
                                "is_trading_day": stmt.excluded.is_trading_day,
                                "reason": stmt.excluded.reason,
                                "session_type": stmt.excluded.session_type,
                                "source": stmt.excluded.source,
                                "updated_at": get_shanghai_time(),
                            },
                        )
                        await active_session.execute(stmt)
                        total_saved += len(chunk)
                    if owns_session:
                        await active_session.commit()
                    else:
                        await active_session.flush()

            self.db_logger.info(
                f"Successfully upserted {total_saved} calendar records"
            )
            return total_saved

        except Exception as e:
            self.db_logger.error(f"Failed to save trading calendar: {e}")
            return False

    async def save_trading_calendar_evidence(
        self,
        exchange: str,
        calendar_data: List[Dict[str, Any]],
        *,
        complete_contract: Optional[Any] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, int]:
        """Evidence-aware upsert for equity trading calendar rows.

        Preserves existing verified rows against weak/truncated refreshes,
        applies authoritative exchange corrections, and persists unresolved
        same-tier conflicts in ``trading_calendar.reason`` without schema changes.
        """
        from utils.equity_trading_calendar import (
            expand_complete_open_day_interval,
            infer_equity_exchange,
            merge_calendar_evidence_records,
            normalize_exchange_local_date,
        )

        ex = (
            infer_equity_exchange(exchange=exchange) or str(exchange).upper()
        ).upper()
        incoming = list(calendar_data or [])
        synthesized_closed = 0
        if complete_contract is not None:
            expanded = expand_complete_open_day_interval(incoming, complete_contract)
            if expanded:
                synthesized_closed = sum(
                    1 for row in expanded if not row.get("is_trading_day")
                )
                incoming = expanded
            else:
                return {
                    "upserted": 0,
                    "preserved_existing": 0,
                    "conflicts_marked": 0,
                    "ignored_weak": len(incoming),
                    "invalid_skipped": 0,
                    "synthesized_closed": 0,
                }

        candidate_dates = sorted(
            {
                d
                for rec in incoming
                for d in [normalize_exchange_local_date(rec.get("date"), ex)]
                if d is not None
            }
        )
        if not candidate_dates:
            return {
                "upserted": 0,
                "preserved_existing": 0,
                "conflicts_marked": 0,
                "ignored_weak": 0,
                "invalid_skipped": len(incoming),
                "synthesized_closed": 0,
            }

        existing_rows = await self.get_trading_calendar_records_strict(
            ex, candidate_dates[0], candidate_dates[-1], session=session
        )
        existing_by_date: Dict[date, Dict[str, Any]] = {}
        for row in existing_rows:
            row_date = normalize_exchange_local_date(row.get("date"), ex)
            if row_date is not None:
                existing_by_date[row_date] = row

        rows_to_upsert, stats = merge_calendar_evidence_records(
            ex, existing_by_date, incoming
        )
        stats["synthesized_closed"] = synthesized_closed

        if rows_to_upsert:
            now = get_shanghai_time()
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                chunk_size = 500
                for i in range(0, len(rows_to_upsert), chunk_size):
                    chunk = [
                        {
                            "exchange": row["exchange"],
                            "date": row["date"],
                            "is_trading_day": bool(row["is_trading_day"]),
                            "reason": row.get("reason"),
                            "session_type": row.get("session_type"),
                            "source": row.get("source"),
                            "created_at": now,
                            "updated_at": now,
                        }
                        for row in rows_to_upsert[i:i + chunk_size]
                    ]
                    stmt = sqlite_insert(TradingCalendarDB).values(chunk)
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["exchange", "date"],
                        set_={
                            "is_trading_day": stmt.excluded.is_trading_day,
                            "reason": stmt.excluded.reason,
                            "session_type": stmt.excluded.session_type,
                            "source": stmt.excluded.source,
                            "updated_at": now,
                        },
                    )
                    await active_session.execute(stmt)
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()

        return stats

    async def resolve_trading_calendar_statuses(
        self,
        exchange: str,
        dates: Iterable[date],
        *,
        legacy_provenance_verifier: Optional[Any] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[date, Any]:
        """Batch-resolve three-state equity calendar statuses from storage.

        Distinguishes missing records from DB read failures without per-bar queries.
        """
        from utils.equity_trading_calendar import (
            infer_equity_exchange,
            normalize_exchange_local_date,
            resolve_calendar_statuses_from_rows,
        )

        ex = (
            infer_equity_exchange(exchange=exchange) or str(exchange).upper()
        ).upper()
        unique_dates = sorted(
            {
                d
                for raw in dates
                for d in [normalize_exchange_local_date(raw, ex)]
                if d is not None
            }
        )
        if not unique_dates:
            return {}

        try:
            rows = await self.get_trading_calendar_records_strict(
                ex, unique_dates[0], unique_dates[-1], session=session
            )
            return resolve_calendar_statuses_from_rows(
                ex,
                unique_dates,
                rows,
                legacy_provenance_verifier=legacy_provenance_verifier,
            )
        except Exception as exc:
            self.db_logger.error(
                "Strict trading calendar read failed for %s (%s..%s): %s",
                ex,
                unique_dates[0],
                unique_dates[-1],
                exc,
            )
            return resolve_calendar_statuses_from_rows(
                ex,
                unique_dates,
                [],
                read_error=exc,
                legacy_provenance_verifier=legacy_provenance_verifier,
            )

    async def get_trading_days(
        self,
        exchange: str = None,
        start_date: Union[str, date] = None,
        end_date: Union[str, date] = None,
        is_trading_day: bool = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[date]:
        """获取交易日列表"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(TradingCalendarDB.date).distinct()

                if exchange:
                    stmt = stmt.filter(TradingCalendarDB.exchange == exchange)
                if start_date:
                    if isinstance(start_date, str):
                        start_date = datetime.strptime(start_date, "%Y-%m-%d").date()
                    start_datetime = datetime.combine(start_date, datetime.min.time())
                    stmt = stmt.filter(TradingCalendarDB.date >= start_datetime)
                if end_date:
                    if isinstance(end_date, str):
                        end_date = datetime.strptime(end_date, "%Y-%m-%d").date()
                    end_datetime = datetime.combine(end_date, datetime.max.time())
                    stmt = stmt.filter(TradingCalendarDB.date <= end_datetime)
                if is_trading_day is not None:
                    stmt = stmt.filter(
                        TradingCalendarDB.is_trading_day == is_trading_day
                    )

                stmt = stmt.order_by(TradingCalendarDB.date)
                result = await active_session.execute(stmt)

                trading_days = []
                for row in result.scalars().all():
                    if isinstance(row, datetime):
                        trading_days.append(row.date())
                    else:
                        trading_days.append(row)

                return trading_days

        except Exception as e:
            self.db_logger.error(f"Failed to get trading days: {e}")
            return []

    async def get_next_trading_day(
        self,
        exchange: str,
        check_date: Union[str, date],
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[date]:
        """获取下一个交易日"""
        try:
            if isinstance(check_date, str):
                check_date = datetime.strptime(check_date, "%Y-%m-%d").date()

            check_datetime = datetime.combine(check_date, datetime.max.time())

            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(TradingCalendarDB)
                    .filter(
                        TradingCalendarDB.exchange == exchange,
                        TradingCalendarDB.date > check_datetime,
                        TradingCalendarDB.is_trading_day == True,  # noqa: E712
                    )
                    .order_by(TradingCalendarDB.date)
                    .limit(1)
                )
                result_proxy = await active_session.execute(stmt)
                result = result_proxy.scalar_one_or_none()
                return result.date if result else None

        except Exception as e:
            self.db_logger.error(
                f"Failed to get next trading day for {exchange} {check_date}: {e}"
            )
            return None

    async def get_previous_trading_day(
        self,
        exchange: str,
        check_date: Union[str, date],
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[date]:
        """获取上一个交易日"""
        try:
            if isinstance(check_date, str):
                check_date = datetime.strptime(check_date, "%Y-%m-%d").date()

            check_datetime = datetime.combine(check_date, datetime.min.time())

            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(TradingCalendarDB)
                    .filter(
                        TradingCalendarDB.exchange == exchange,
                        TradingCalendarDB.date < check_datetime,
                        TradingCalendarDB.is_trading_day == True,  # noqa: E712
                    )
                    .order_by(TradingCalendarDB.date.desc())
                    .limit(1)
                )
                result_proxy = await active_session.execute(stmt)
                result = result_proxy.scalar_one_or_none()
                return result.date if result else None

        except Exception as e:
            self.db_logger.error(
                f"Failed to get previous trading day for {exchange} {check_date}: {e}"
            )
            return None

    async def is_trading_day(
        self,
        exchange: str,
        check_date: Union[str, date],
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """检查指定日期是否为交易日"""
        try:
            if isinstance(check_date, str):
                check_date = datetime.strptime(check_date, "%Y-%m-%d").date()

            start_datetime = datetime.combine(check_date, datetime.min.time())
            end_datetime = datetime.combine(check_date, datetime.max.time())

            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(TradingCalendarDB)
                    .filter(
                        TradingCalendarDB.exchange == exchange,
                        TradingCalendarDB.date >= start_datetime,
                        TradingCalendarDB.date <= end_datetime,
                    )
                    .limit(1)
                )
                result = (await active_session.execute(stmt)).scalar_one_or_none()

                return result.is_trading_day if result else False

        except Exception as e:
            self.db_logger.error(
                f"Failed to check trading day for {exchange} {check_date}: {e}"
            )
            return False

    async def get_trading_calendar_records_strict(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """严格读取交易日历记录；数据库读取失败时直接抛异常，供三态解析器区分缺项与读故障。"""
        async with self._session_context(session) as (active_session, _):
            stmt = (
                select(TradingCalendarDB)
                .filter(
                    TradingCalendarDB.exchange == exchange,
                    TradingCalendarDB.date
                    >= datetime.combine(start_date, datetime.min.time()),
                    TradingCalendarDB.date
                    <= datetime.combine(end_date, datetime.max.time()),
                )
                .order_by(TradingCalendarDB.date)
            )

            records = []
            query = (await active_session.execute(stmt)).scalars().all()
            for record in query:
                records.append(
                    {
                        "exchange": record.exchange,
                        "date": record.date,
                        "is_trading_day": record.is_trading_day,
                        "reason": record.reason,
                        "session_type": record.session_type,
                        "source": record.source,
                        "created_at": record.created_at,
                        "updated_at": record.updated_at,
                    }
                )
            return records

    async def get_trading_calendar_records(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """获取交易日历记录（兼容旧调用方：异常时返回空列表）"""
        try:
            return await self.get_trading_calendar_records_strict(
                exchange, start_date, end_date, session=session
            )
        except Exception as e:
            self.db_logger.error(
                f"Failed to get trading calendar records for {exchange}: {e}"
            )
            return []

    async def get_latest_calendar_record(
        self,
        exchange: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """获取最新的交易日历记录"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = (
                    select(TradingCalendarDB)
                    .filter(TradingCalendarDB.exchange == exchange)
                    .order_by(TradingCalendarDB.date.desc())
                    .limit(1)
                )
                result = await active_session.execute(stmt)
                record = result.scalar_one_or_none()
                if not record:
                    return None

                return {
                    "exchange": record.exchange,
                    "date": record.date,
                    "is_trading_day": record.is_trading_day,
                    "reason": record.reason,
                    "session_type": record.session_type,
                    "source": record.source,
                    "created_at": record.created_at,
                    "updated_at": record.updated_at,
                }

        except Exception as e:
            self.db_logger.error(
                f"Failed to get latest calendar record for {exchange}: {e}"
            )
            return None

    async def get_calendar_statistics(
        self,
        exchange: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """获取交易日历统计信息"""
        try:
            async with self._session_context(session) as (active_session, _):
                total_days = await active_session.scalar(
                    select(func.count())
                    .select_from(TradingCalendarDB)
                    .filter(TradingCalendarDB.exchange == exchange)
                )

                trading_days = await active_session.scalar(
                    select(func.count())
                    .select_from(TradingCalendarDB)
                    .filter(
                        TradingCalendarDB.exchange == exchange,
                        TradingCalendarDB.is_trading_day == True,  # noqa: E712
                    )
                )

                non_trading_days = total_days - trading_days

                earliest = await active_session.scalar(
                    select(func.min(TradingCalendarDB.date)).filter(
                        TradingCalendarDB.exchange == exchange
                    )
                )

                latest = await active_session.scalar(
                    select(func.max(TradingCalendarDB.date)).filter(
                        TradingCalendarDB.exchange == exchange
                    )
                )

                last_updated = await active_session.scalar(
                    select(func.max(TradingCalendarDB.updated_at)).filter(
                        TradingCalendarDB.exchange == exchange
                    )
                )

                return {
                    "total_days": total_days,
                    "trading_days": trading_days,
                    "non_trading_days": non_trading_days,
                    "date_range": {
                        "earliest": earliest,
                        "latest": latest,
                    },
                    "last_updated": last_updated,
                }

        except Exception as e:
            self.db_logger.error(
                f"Failed to get calendar statistics for {exchange}: {e}"
            )
            return {}
