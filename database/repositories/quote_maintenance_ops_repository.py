"""Maintenance, statistics, data-update, and SQL query operations for ``quotes.db``."""

from __future__ import annotations

from datetime import date
from typing import Any, Callable, Dict, List, Optional

from sqlalchemy import func, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import (
    DailyQuoteDB,
    DataUpdateDB,
    InstrumentDB,
    TradingCalendarDB,
)
from utils.date_utils import get_shanghai_time

from .common import QuoteRepositoryBase


class QuoteMaintenanceOpsRepository(QuoteRepositoryBase):
    """Repository for data-update tracking, DB stats, quality checks, and maintenance."""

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

    async def create_data_update(
        self,
        update_info: Dict[str, Any],
        *,
        session: Optional[AsyncSession] = None,
    ) -> str:
        """创建数据更新记录"""
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                db_update = DataUpdateDB(**update_info)
                active_session.add(db_update)
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                await active_session.refresh(db_update)
                return db_update.batch_id

        except Exception as e:
            self.db_logger.error(f"Failed to create data update record: {e}")
            return None

    async def update_data_update_progress(
        self,
        batch_id: str,
        progress: float,
        status: str = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """更新数据进度"""
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                stmt = select(DataUpdateDB).filter(DataUpdateDB.batch_id == batch_id)
                result = await active_session.execute(stmt)
                update_row = result.scalar_one_or_none()
                if update_row:
                    update_row.progress = progress
                    if status:
                        update_row.status = status
                    if status == "completed":
                        now = get_shanghai_time()
                        update_row.completed_at = now
                        if update_row.started_at is not None:
                            now_naive = now.replace(tzinfo=None)
                            started_naive = update_row.started_at.replace(tzinfo=None)
                            update_row.duration_seconds = int(
                                (now_naive - started_naive).total_seconds()
                            )

                    if owns_session:
                        await active_session.commit()
                    else:
                        await active_session.flush()
                    return True
                return False

        except Exception as e:
            self.db_logger.error(f"Failed to update data update progress: {e}")
            return False

    async def get_data_updates(
        self,
        batch_id: str = None,
        status: str = None,
        limit: int = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """获取数据更新记录"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(DataUpdateDB).order_by(DataUpdateDB.created_at.desc())

                if batch_id:
                    stmt = stmt.filter(DataUpdateDB.batch_id == batch_id)
                if status:
                    stmt = stmt.filter(DataUpdateDB.status == status)
                if limit:
                    stmt = stmt.limit(limit)

                result = await active_session.execute(stmt)
                updates = []
                for update_row in result.scalars().all():
                    updates.append(
                        {
                            "update_id": update_row.update_id,
                            "batch_id": update_row.batch_id,
                            "update_type": update_row.update_type,
                            "target": update_row.target,
                            "exchange": update_row.exchange,
                            "start_date": update_row.start_date,
                            "end_date": update_row.end_date,
                            "total_instruments": update_row.total_instruments,
                            "processed_instruments": update_row.processed_instruments,
                            "new_records": update_row.new_records,
                            "updated_records": update_row.updated_records,
                            "error_records": update_row.error_records,
                            "status": update_row.status,
                            "progress": update_row.progress,
                            "error_message": update_row.error_message,
                            "started_at": update_row.started_at,
                            "completed_at": update_row.completed_at,
                            "duration_seconds": update_row.duration_seconds,
                            "created_at": update_row.created_at,
                            "updated_at": update_row.updated_at,
                        }
                    )

                return updates

        except Exception as e:
            self.db_logger.error(f"Failed to get data updates: {e}")
            return []

    async def get_database_statistics(
        self,
        fast_mode: bool = False,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """获取数据库统计信息"""
        try:
            stats: Dict[str, Any] = {}

            async with self._session_context(session) as (active_session, _):
                stats["instruments"] = {
                    "total": await active_session.scalar(
                        select(func.count()).select_from(InstrumentDB)
                    ),
                    "active": await active_session.scalar(
                        select(func.count())
                        .select_from(InstrumentDB)
                        .filter(InstrumentDB.is_active == True)  # noqa: E712
                    ),
                    "by_exchange": {},
                    "by_type": {},
                    "by_status": {},
                }

                exchange_counts_res = await active_session.execute(
                    select(
                        InstrumentDB.exchange,
                        func.count(InstrumentDB.exchange),
                    ).group_by(InstrumentDB.exchange)
                )
                for exchange, count in exchange_counts_res.all():
                    stats["instruments"]["by_exchange"][exchange] = count

                type_counts_res = await active_session.execute(
                    select(
                        InstrumentDB.type,
                        func.count(InstrumentDB.type),
                    ).group_by(InstrumentDB.type)
                )
                for type_name, count in type_counts_res.all():
                    stats["instruments"]["by_type"][type_name] = count

                status_counts_res = await active_session.execute(
                    select(
                        InstrumentDB.status,
                        func.count(InstrumentDB.status),
                    ).group_by(InstrumentDB.status)
                )
                for status, count in status_counts_res.all():
                    stats["instruments"]["by_status"][status] = count

                stats["daily_quotes"] = {
                    "total": await active_session.scalar(
                        select(func.count()).select_from(DailyQuoteDB)
                    ),
                    "by_trading_status": {},
                    "by_source": {},
                    "latest_date": None,
                    "earliest_date": None,
                }

                if not fast_mode:
                    trade_status_res = await active_session.execute(
                        select(
                            DailyQuoteDB.tradestatus,
                            func.count(DailyQuoteDB.tradestatus),
                        ).group_by(DailyQuoteDB.tradestatus)
                    )
                    for status, count in trade_status_res.all():
                        stats["daily_quotes"]["by_trading_status"][status] = count

                    source_counts_res = await active_session.execute(
                        select(
                            DailyQuoteDB.source,
                            func.count(DailyQuoteDB.source),
                        ).group_by(DailyQuoteDB.source)
                    )
                    for source, count in source_counts_res.all():
                        stats["daily_quotes"]["by_source"][source or "unknown"] = count

                    latest = await active_session.scalar(
                        select(func.max(DailyQuoteDB.time))
                    )
                    earliest = await active_session.scalar(
                        select(func.min(DailyQuoteDB.time))
                    )
                    stats["daily_quotes"]["latest_date"] = latest
                    stats["daily_quotes"]["earliest_date"] = earliest

                stats["trading_calendar"] = {
                    "total_records": await active_session.scalar(
                        select(func.count()).select_from(TradingCalendarDB)
                    ),
                    "trading_days": await active_session.scalar(
                        select(func.count())
                        .select_from(TradingCalendarDB)
                        .filter(TradingCalendarDB.is_trading_day == True)  # noqa: E712
                    ),
                    "by_exchange": {},
                }

                for exchange in ["SSE", "SZSE", "BSE", "HKEX"]:
                    trading_days = await active_session.scalar(
                        select(func.count())
                        .select_from(TradingCalendarDB)
                        .filter(
                            TradingCalendarDB.exchange == exchange,
                            TradingCalendarDB.is_trading_day == True,  # noqa: E712
                        )
                    )
                    if trading_days > 0:
                        stats["trading_calendar"]["by_exchange"][exchange] = (
                            trading_days
                        )

                stats["data_updates"] = {
                    "total": await active_session.scalar(
                        select(func.count()).select_from(DataUpdateDB)
                    ),
                    "by_status": {},
                    "latest": None,
                }

                update_status_res = await active_session.execute(
                    select(
                        DataUpdateDB.status,
                        func.count(DataUpdateDB.status),
                    ).group_by(DataUpdateDB.status)
                )
                for status, count in update_status_res.all():
                    stats["data_updates"]["by_status"][status] = count

                latest_res = await active_session.execute(
                    select(DataUpdateDB)
                    .order_by(DataUpdateDB.created_at.desc())
                    .limit(1)
                )
                latest_update = latest_res.scalar_one_or_none()
                if latest_update:
                    stats["data_updates"]["latest"] = {
                        "batch_id": latest_update.batch_id,
                        "update_type": latest_update.update_type,
                        "status": latest_update.status,
                        "progress": latest_update.progress,
                        "created_at": latest_update.created_at,
                    }

            return stats

        except Exception as e:
            self.db_logger.error(f"Failed to get database statistics: {e}")
            return {}

    async def get_stats_supplement(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """/stats 专用补充统计 (行业分布 + 交易日历/行情日期范围)."""
        try:
            async with self._session_context(session) as (active_session, _):
                by_industry: Dict[str, int] = {}
                industry_res = await active_session.execute(
                    select(
                        InstrumentDB.industry,
                        func.count(InstrumentDB.industry),
                    )
                    .filter(InstrumentDB.industry.isnot(None))
                    .group_by(InstrumentDB.industry)
                )
                for industry, count in industry_res.all():
                    by_industry[industry] = count

                earliest = await active_session.scalar(
                    select(func.min(TradingCalendarDB.date))
                )
                latest = await active_session.scalar(
                    select(func.max(TradingCalendarDB.date))
                )

                quotes_earliest = await active_session.scalar(
                    select(func.min(DailyQuoteDB.time))
                )
                quotes_latest = await active_session.scalar(
                    select(func.max(DailyQuoteDB.time))
                )

                return {
                    "by_industry": by_industry,
                    "trading_calendar_earliest": earliest,
                    "trading_calendar_latest": latest,
                    "quotes_earliest": quotes_earliest,
                    "quotes_latest": quotes_latest,
                }
        except Exception as e:
            self.db_logger.error(f"Failed to get stats supplement: {e}")
            return {
                "by_industry": {},
                "trading_calendar_earliest": None,
                "trading_calendar_latest": None,
            }

    async def optimize_database(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """优化数据库"""
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                await active_session.execute(text("VACUUM"))
                await active_session.execute(text("ANALYZE"))
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                self.db_logger.info("Database optimization completed")
                return True

        except Exception as e:
            self.db_logger.error(f"Failed to optimize database: {e}")
            return False

    async def assess_data_quality(
        self,
        instrument_id: str,
        start_date: date,
        end_date: date,
        *,
        session: Optional[AsyncSession] = None,
    ) -> float:
        """评估指定品种在指定日期范围内的数据质量"""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(DailyQuoteDB).filter(
                    DailyQuoteDB.instrument_id == instrument_id,
                    DailyQuoteDB.time >= start_date,
                    DailyQuoteDB.time <= end_date,
                )
                count_stmt = (
                    select(func.count())
                    .select_from(DailyQuoteDB)
                    .where(stmt.whereclause)
                )
                total_records = await active_session.scalar(count_stmt)
                if total_records == 0:
                    return 0.0
                query = (await active_session.execute(stmt)).scalars().all()

                quality_scores = []
                for quote in query:
                    score = 1.0

                    if quote.high < quote.low:
                        score -= 0.4
                    if quote.high < max(quote.open, quote.close):
                        score -= 0.2
                    if quote.low > min(quote.open, quote.close):
                        score -= 0.2

                    if quote.volume <= 0:
                        score -= 0.2

                    if quote.tradestatus != 1:
                        score -= 0.3

                    if quote.quality_score is not None:
                        score = quote.quality_score

                    quality_scores.append(max(0.0, score))

                return sum(quality_scores) / len(quality_scores)

        except Exception as e:
            self.db_logger.error(
                f"Failed to assess data quality for {instrument_id}: {e}"
            )
            return 0.0

    async def execute_read_query(
        self,
        query: str,
        params: Dict[str, Any] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """执行只读SQL查询并返回结果"""
        try:
            query_upper = query.strip().upper()
            if not query_upper.startswith("SELECT"):
                self.db_logger.warning(
                    f"Blocked non-SELECT query in read operation: {query[:100]}..."
                )
                return []

            async with self._session_context(session) as (active_session, _):
                if params:
                    result = await active_session.execute(text(query), params)
                else:
                    result = await active_session.execute(text(query))

                rows = result.mappings().all()
                self.db_logger.debug(
                    f"Successfully executed read query: {query[:100]}..."
                )
                return [dict(row) for row in rows]

        except Exception as e:
            self.db_logger.error(
                f"Failed to execute read query '{query[:100]}...': {e}"
            )
            return []

    async def execute_query(
        self,
        query: str,
        params: Dict[str, Any] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """执行受白名单限制的维护SQL查询"""
        try:
            allowed_operations = [
                "VACUUM",
                "ANALYZE",
                "REINDEX",
                "CHECK",
                "PRAGMA",
                "CREATE INDEX",
                "DROP INDEX",
                "ALTER TABLE",
            ]

            query_upper = query.strip().upper()

            if not any(query_upper.startswith(op) for op in allowed_operations):
                self.db_logger.warning(
                    f"Blocked potentially dangerous query: {query[:100]}..."
                )
                return False

            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                if params:
                    await active_session.execute(text(query), params)
                else:
                    await active_session.execute(text(query))
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()

                self.db_logger.debug(f"Successfully executed query: {query[:100]}...")
                return True

        except Exception as e:
            self.db_logger.error(f"Failed to execute query '{query[:100]}...': {e}")
            return False

    async def validate_data_integrity(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """验证数据完整性"""
        try:
            self.db_logger.info("Starting data integrity validation...")

            validation_results: Dict[str, Any] = {
                "total_issues": 0,
                "issues": [],
                "warnings": [],
                "statistics": {},
                "validation_timestamp": get_shanghai_time(),
            }

            async with self._session_context(session) as (active_session, _):
                duplicate_stmt = (
                    select(
                        DailyQuoteDB.instrument_id,
                        DailyQuoteDB.time,
                        func.count(DailyQuoteDB.time).label("count"),
                    )
                    .group_by(DailyQuoteDB.instrument_id, DailyQuoteDB.time)
                    .having(func.count(DailyQuoteDB.time) > 1)
                )
                duplicate_quotes = len(
                    (await active_session.execute(duplicate_stmt)).all()
                )

                if duplicate_quotes > 0:
                    validation_results["issues"].append(
                        {
                            "type": "duplicate_quotes",
                            "count": duplicate_quotes,
                            "severity": "high",
                            "description": (
                                f"Found {duplicate_quotes} duplicate quote records"
                            ),
                        }
                    )
                    validation_results["total_issues"] += duplicate_quotes

                invalid_prices_stmt = (
                    select(func.count())
                    .select_from(DailyQuoteDB)
                    .filter(
                        (DailyQuoteDB.high < DailyQuoteDB.low)
                        | (DailyQuoteDB.high < 0)
                        | (DailyQuoteDB.low < 0)
                        | (DailyQuoteDB.open < 0)
                        | (DailyQuoteDB.close < 0)
                        | (DailyQuoteDB.volume < 0)
                        | (DailyQuoteDB.amount < 0)
                    )
                )
                invalid_prices = await active_session.scalar(invalid_prices_stmt)

                if invalid_prices > 0:
                    validation_results["issues"].append(
                        {
                            "type": "invalid_prices",
                            "count": invalid_prices,
                            "severity": "high",
                            "description": (
                                f"Found {invalid_prices} records with invalid "
                                "price/volume data"
                            ),
                        }
                    )
                    validation_results["total_issues"] += invalid_prices

                orphaned_stmt = (
                    select(func.count())
                    .select_from(DailyQuoteDB)
                    .outerjoin(
                        InstrumentDB,
                        DailyQuoteDB.instrument_id == InstrumentDB.instrument_id,
                    )
                    .filter(InstrumentDB.instrument_id.is_(None))
                )
                orphaned_quotes = await active_session.scalar(orphaned_stmt)

                if orphaned_quotes > 0:
                    validation_results["issues"].append(
                        {
                            "type": "orphaned_quotes",
                            "count": orphaned_quotes,
                            "severity": "medium",
                            "description": (
                                f"Found {orphaned_quotes} quote records without "
                                "corresponding instrument"
                            ),
                        }
                    )
                    validation_results["total_issues"] += orphaned_quotes

                low_quality_stmt = (
                    select(func.count())
                    .select_from(DailyQuoteDB)
                    .filter(
                        (DailyQuoteDB.quality_score < 0.5)
                        | (DailyQuoteDB.quality_score.is_(None))
                    )
                )
                low_quality_quotes = await active_session.scalar(low_quality_stmt)

                if low_quality_quotes > 0:
                    validation_results["warnings"].append(
                        {
                            "type": "low_quality",
                            "count": low_quality_quotes,
                            "severity": "low",
                            "description": (
                                f"Found {low_quality_quotes} records with low "
                                "quality scores"
                            ),
                        }
                    )

                validation_results["statistics"] = {
                    "total_quotes": await active_session.scalar(
                        select(func.count()).select_from(DailyQuoteDB)
                    ),
                    "total_instruments": await active_session.scalar(
                        select(func.count()).select_from(InstrumentDB)
                    ),
                    "instruments_without_quotes": await active_session.scalar(
                        select(func.count())
                        .select_from(InstrumentDB)
                        .outerjoin(
                            DailyQuoteDB,
                            InstrumentDB.instrument_id == DailyQuoteDB.instrument_id,
                        )
                        .filter(DailyQuoteDB.instrument_id.is_(None))
                    ),
                    "trading_calendar_records": await active_session.scalar(
                        select(func.count()).select_from(TradingCalendarDB)
                    ),
                    "data_update_records": await active_session.scalar(
                        select(func.count()).select_from(DataUpdateDB)
                    ),
                }

            if validation_results["total_issues"] > 0:
                self.db_logger.warning(
                    "Data integrity validation found "
                    f"{validation_results['total_issues']} issues"
                )
            else:
                self.db_logger.info(
                    "Data integrity validation passed with no critical issues"
                )

            return validation_results

        except Exception as e:
            self.db_logger.error(f"Failed to validate data integrity: {e}")
            return {
                "total_issues": 1,
                "issues": [{"type": "validation_error", "description": str(e)}],
                "warnings": [],
                "statistics": {},
                "validation_timestamp": get_shanghai_time(),
            }

    async def backup_database(self, backup_path: str = None) -> bool:
        """备份数据库"""
        try:
            return self.db.backup_database(backup_path)
        except Exception as e:
            self.db_logger.error(f"Failed to backup database: {e}")
            return False
