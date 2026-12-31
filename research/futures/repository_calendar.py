"""Futures SQLite trading calendar, notices, overrides, and session repository mixin."""

from __future__ import annotations

import sqlite3

from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.models import (
    FuturesCalendarNotice,
    FuturesInstrumentCalendarOverride,
    FuturesInstrumentSession,
    FuturesManualCalendarReview,
    FuturesTargetDateExpansion,
    FuturesTradingCalendarDay,
)
from research.futures.policies import (
    _date_key,
    _json_dumps,
    _json_loads,
    _row_to_dict,
)
from utils.date_utils import get_shanghai_time


class FuturesStorageCalendarMixin:
    """CRUD operations for calendars, sessions, holiday notices, manual reviews, overrides, and target-date expansions."""

    def upsert_trading_calendar(self, days: Sequence[FuturesTradingCalendarDay]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in days:
                conn.execute(
                    """
                    INSERT INTO futures_trading_calendar (
                        exchange, trade_date, is_trading_day, timezone, session_type,
                        source_profile, quality_flag, parser_version, evidence_url,
                        notice_id, manual_override_id, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(exchange, trade_date) DO UPDATE SET
                        is_trading_day=excluded.is_trading_day,
                        timezone=excluded.timezone,
                        session_type=excluded.session_type,
                        source_profile=excluded.source_profile,
                        quality_flag=excluded.quality_flag,
                        parser_version=excluded.parser_version,
                        evidence_url=excluded.evidence_url,
                        notice_id=excluded.notice_id,
                        manual_override_id=excluded.manual_override_id,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.exchange,
                        item.trade_date,
                        1 if item.is_trading_day else 0,
                        item.timezone,
                        item.session_type,
                        item.source_profile,
                        item.quality_flag,
                        item.parser_version,
                        item.evidence_url,
                        item.notice_id,
                        item.manual_override_id,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(days)

    def delete_trading_calendar_day(self, exchange: str, trade_date: str) -> int:
        with self.get_connection() as conn:
            cursor = conn.execute(
                "DELETE FROM futures_trading_calendar WHERE exchange = ? AND trade_date = ?",
                (str(exchange).upper(), _date_key(trade_date)),
            )
        return int(cursor.rowcount or 0)

    def upsert_instrument_sessions(self, sessions: Sequence[FuturesInstrumentSession]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in sessions:
                conn.execute(
                    """
                    INSERT INTO futures_instrument_sessions (
                        instrument_id, exchange, timezone, has_night_session,
                        session_rules_json, source_profile, quality_flag, active,
                        metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(instrument_id) DO UPDATE SET
                        exchange=excluded.exchange,
                        timezone=excluded.timezone,
                        has_night_session=excluded.has_night_session,
                        session_rules_json=excluded.session_rules_json,
                        source_profile=excluded.source_profile,
                        quality_flag=excluded.quality_flag,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.instrument_id,
                        item.exchange,
                        item.timezone,
                        1 if item.has_night_session else 0,
                        _json_dumps(item.session_rules),
                        item.source_profile,
                        item.quality_flag,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(sessions)

    def upsert_calendar_notices(self, notices: Sequence[FuturesCalendarNotice]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in notices:
                conn.execute(
                    """
                    INSERT INTO futures_calendar_notices (
                        notice_id, exchange, source_profile, notice_type, title, url,
                        published_at, fetched_at, raw_content_hash, raw_payload_json,
                        parser_version, parse_status, confidence, derived_changes_json,
                        metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(notice_id) DO UPDATE SET
                        exchange=excluded.exchange,
                        source_profile=excluded.source_profile,
                        notice_type=excluded.notice_type,
                        title=excluded.title,
                        url=excluded.url,
                        published_at=excluded.published_at,
                        fetched_at=excluded.fetched_at,
                        raw_content_hash=excluded.raw_content_hash,
                        raw_payload_json=excluded.raw_payload_json,
                        parser_version=excluded.parser_version,
                        parse_status=excluded.parse_status,
                        confidence=excluded.confidence,
                        derived_changes_json=excluded.derived_changes_json,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.notice_id,
                        item.exchange.upper(),
                        item.source_profile,
                        item.notice_type,
                        item.title,
                        item.url,
                        item.published_at,
                        item.fetched_at,
                        item.raw_content_hash,
                        _json_dumps(item.raw_payload),
                        item.parser_version,
                        item.parse_status,
                        item.confidence,
                        _json_dumps(item.derived_changes),
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(notices)

    def list_calendar_notices(
        self,
        *,
        exchange: Optional[str] = None,
        parse_status: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if parse_status:
            clauses.append("parse_status = ?")
            params.append(parse_status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT * FROM futures_calendar_notices
            {where}
            ORDER BY COALESCE(published_at, fetched_at, created_at) DESC, notice_id
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._calendar_notice_payload(row) for row in rows]

    def upsert_manual_calendar_reviews(self, reviews: Sequence[FuturesManualCalendarReview]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in reviews:
                conn.execute(
                    """
                    INSERT INTO futures_calendar_manual_reviews (
                        review_id, status, decision, reviewer, reason, evidence_ref,
                        scope_type, scope_id, exchange, instrument_id, start_date,
                        end_date, trade_dates_json, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(review_id) DO UPDATE SET
                        status=excluded.status,
                        decision=excluded.decision,
                        reviewer=excluded.reviewer,
                        reason=excluded.reason,
                        evidence_ref=excluded.evidence_ref,
                        scope_type=excluded.scope_type,
                        scope_id=excluded.scope_id,
                        exchange=excluded.exchange,
                        instrument_id=excluded.instrument_id,
                        start_date=excluded.start_date,
                        end_date=excluded.end_date,
                        trade_dates_json=excluded.trade_dates_json,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.review_id,
                        item.status,
                        item.decision,
                        item.reviewer,
                        item.reason,
                        item.evidence_ref,
                        item.scope_type,
                        item.scope_id,
                        item.exchange.upper(),
                        item.instrument_id,
                        item.start_date,
                        item.end_date,
                        _json_dumps(item.trade_dates),
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(reviews)

    def list_manual_calendar_reviews(
        self,
        *,
        status: Optional[str] = None,
        exchange: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT * FROM futures_calendar_manual_reviews
            {where}
            ORDER BY updated_at DESC, review_id
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._manual_review_payload(row) for row in rows]

    def upsert_instrument_calendar_overrides(
        self,
        overrides: Sequence[FuturesInstrumentCalendarOverride],
    ) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in overrides:
                conn.execute(
                    """
                    INSERT INTO futures_instrument_calendar_overrides (
                        override_id, instrument_id, exchange, start_date, end_date,
                        is_trading_day, session_type, source_profile, quality_flag,
                        evidence_ref, manual_review_id, reason, active,
                        metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(override_id) DO UPDATE SET
                        instrument_id=excluded.instrument_id,
                        exchange=excluded.exchange,
                        start_date=excluded.start_date,
                        end_date=excluded.end_date,
                        is_trading_day=excluded.is_trading_day,
                        session_type=excluded.session_type,
                        source_profile=excluded.source_profile,
                        quality_flag=excluded.quality_flag,
                        evidence_ref=excluded.evidence_ref,
                        manual_review_id=excluded.manual_review_id,
                        reason=excluded.reason,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.override_id,
                        item.instrument_id,
                        item.exchange.upper(),
                        _date_key(item.start_date),
                        _date_key(item.end_date),
                        None if item.is_trading_day is None else (1 if item.is_trading_day else 0),
                        item.session_type,
                        item.source_profile,
                        item.quality_flag,
                        item.evidence_ref,
                        item.manual_review_id,
                        item.reason,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(overrides)

    def list_instrument_calendar_overrides(
        self,
        *,
        instrument_id: Optional[str] = None,
        exchange: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        active_only: bool = True,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if instrument_id:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if start_date:
            clauses.append("end_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("start_date <= ?")
            params.append(_date_key(end_date))
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_instrument_calendar_overrides
                {where}
                ORDER BY instrument_id, start_date, end_date, override_id
                """,
                params,
            ).fetchall()
        return [self._calendar_override_payload(row) for row in rows]

    def save_target_date_expansion(self, expansion: FuturesTargetDateExpansion) -> str:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO futures_target_date_expansions (
                    expansion_id, purpose, exchange, start_date, end_date,
                    target_dates_json, skipped_dates_json, quality_summary_json,
                    blockers_json, warnings_json, manual_override_refs_json,
                    metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(expansion_id) DO UPDATE SET
                    purpose=excluded.purpose,
                    exchange=excluded.exchange,
                    start_date=excluded.start_date,
                    end_date=excluded.end_date,
                    target_dates_json=excluded.target_dates_json,
                    skipped_dates_json=excluded.skipped_dates_json,
                    quality_summary_json=excluded.quality_summary_json,
                    blockers_json=excluded.blockers_json,
                    warnings_json=excluded.warnings_json,
                    manual_override_refs_json=excluded.manual_override_refs_json,
                    metadata_json=excluded.metadata_json
                """,
                (
                    expansion.expansion_id,
                    expansion.purpose,
                    expansion.exchange.upper(),
                    _date_key(expansion.start_date),
                    _date_key(expansion.end_date),
                    _json_dumps(expansion.target_dates),
                    _json_dumps(expansion.skipped_dates),
                    _json_dumps(expansion.quality_summary),
                    _json_dumps(expansion.blockers),
                    _json_dumps(expansion.warnings),
                    _json_dumps(expansion.manual_override_refs),
                    _json_dumps(expansion.metadata),
                    now,
                ),
            )
        return expansion.expansion_id

    def list_target_date_expansions(
        self,
        *,
        exchange: Optional[str] = None,
        purpose: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if purpose:
            clauses.append("purpose = ?")
            params.append(purpose)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT * FROM futures_target_date_expansions
            {where}
            ORDER BY created_at DESC, expansion_id
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._target_expansion_payload(row) for row in rows]

    def get_instrument_session(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM futures_instrument_sessions WHERE instrument_id = ?",
                (instrument_id,),
            ).fetchone()
        return self._session_payload(row) if row else None

    def list_instrument_sessions(
        self,
        *,
        exchange: Optional[str] = None,
        active_only: bool = True,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_instrument_sessions
                {where}
                ORDER BY exchange, instrument_id
                """,
                params,
            ).fetchall()
        return [self._session_payload(row) for row in rows]

    def list_calendar_days(
        self,
        *,
        exchange: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        trading_only: bool = False,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if start_date:
            clauses.append("trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("trade_date <= ?")
            params.append(_date_key(end_date))
        if trading_only:
            clauses.append("is_trading_day = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_trading_calendar
                {where}
                ORDER BY exchange, trade_date
                """,
                params,
            ).fetchall()
        return [self._calendar_payload(row) for row in rows]

    def get_latest_expected_trade_date(
        self,
        exchange: str,
        *,
        as_of_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        cutoff = _date_key(as_of_date or get_shanghai_time().date())
        with self.get_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM futures_trading_calendar
                WHERE exchange = ? AND trade_date <= ? AND is_trading_day = 1
                ORDER BY trade_date DESC
                LIMIT 1
                """,
                (str(exchange).upper(), cutoff),
            ).fetchone()
        return self._calendar_payload(row) if row else None

    @staticmethod
    def _calendar_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["is_trading_day"] = bool(payload.get("is_trading_day"))
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _session_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["has_night_session"] = bool(payload.get("has_night_session"))
        payload["active"] = bool(payload.get("active"))
        payload["session_rules"] = _json_loads(payload.pop("session_rules_json", None), {})
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _calendar_notice_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["raw_payload"] = _json_loads(payload.pop("raw_payload_json", None), {})
        payload["derived_changes"] = _json_loads(payload.pop("derived_changes_json", None), [])
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _manual_review_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["trade_dates"] = _json_loads(payload.pop("trade_dates_json", None), [])
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _calendar_override_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        raw_flag = payload.get("is_trading_day")
        payload["is_trading_day"] = None if raw_flag is None else bool(raw_flag)
        payload["active"] = bool(payload.get("active"))
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _target_expansion_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["target_dates"] = _json_loads(payload.pop("target_dates_json", None), [])
        payload["skipped_dates"] = _json_loads(payload.pop("skipped_dates_json", None), [])
        payload["quality_summary"] = _json_loads(payload.pop("quality_summary_json", None), {})
        payload["blockers"] = _json_loads(payload.pop("blockers_json", None), [])
        payload["warnings"] = _json_loads(payload.pop("warnings_json", None), [])
        payload["manual_override_refs"] = _json_loads(payload.pop("manual_override_refs_json", None), [])
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload
