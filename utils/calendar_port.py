"""Unified cross-market `CalendarPort` protocol and domain-preserving adapters.

Low-layer module (depends only on stdlib and `utils.equity_trading_calendar`).
Domain storage managers (`FuturesStorageManager`, `FxStorageManager`,
`SpecialCommodityStorageManager`) are adapted via duck typing so this module
never imports `research/`, `scheduler/`, `api/`, `data_sources/`, or `main`.

Design invariants:
- Preserves each market's distinct calendar semantics behind one narrow query
  shape (`get_day_status`, `is_confirmed_open`, `iter_trading_days`).
- Missing records and read failures always resolve to `state="unknown"` with
  explicit structured reasons (Fail-Closed). No adapter ever invokes
  `DateUtils.is_trading_day` or public-holiday heuristics.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    runtime_checkable,
)
from zoneinfo import ZoneInfo

from utils.equity_trading_calendar import (
    LegacyProvenanceVerifier,
    infer_equity_exchange,
    is_conflict_blocked_reason,
    normalize_exchange_local_date,
    resolve_calendar_row_status,
    resolve_calendar_statuses_from_rows,
)

CalendarPortState = Literal["open", "closed", "unknown"]

_US_TZ = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class CalendarDayStatus:
    """Read-only three-state calendar result for one domain scope and local date."""

    domain: str
    scope_key: str
    target_date: date
    state: CalendarPortState
    reason: str
    source: Optional[str] = None
    session_type: Optional[str] = None
    conflict_blocked: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def is_open(self) -> bool:
        return self.state == "open"

    @property
    def is_closed(self) -> bool:
        return self.state == "closed"

    @property
    def is_unknown(self) -> bool:
        return self.state == "unknown"

    def to_blocker_dict(self) -> Dict[str, Any]:
        return {
            "domain": self.domain,
            "exchange": self.scope_key,
            "scope_key": self.scope_key,
            "date": self.target_date.isoformat(),
            "status": self.state,
            "reason": self.reason,
            "source": self.source,
            "conflict_blocked": self.conflict_blocked,
        }


@runtime_checkable
class CalendarPort(Protocol):
    """Narrow cross-market calendar query protocol."""

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        """Return three-state status (`open`/`closed`/`unknown`) for one date."""

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        """Return True strictly when `target_date` is confirmed open."""

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        """Return sorted confirmed-open dates within `[start_date, end_date]`."""


def _iter_dates(start_date: date, end_date: date) -> List[date]:
    if end_date < start_date:
        return []
    days: List[date] = []
    cur = start_date
    while cur <= end_date:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def _parse_iso_date(value: Any, *, tz: Optional[ZoneInfo] = None) -> Optional[date]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        if tz is not None and value.tzinfo is not None:
            return value.astimezone(tz).date()
        return value.date()
    if isinstance(value, date):
        return value
    if hasattr(value, "to_pydatetime"):
        try:
            py_dt = value.to_pydatetime()
            if isinstance(py_dt, datetime):
                if tz is not None and py_dt.tzinfo is not None:
                    return py_dt.astimezone(tz).date()
                return py_dt.date()
        except Exception:  # noqa: BLE001
            return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            try:
                return date.fromisoformat(text)
            except ValueError:
                return None
        if len(text) == 8 and text.isdigit():
            try:
                return datetime.strptime(text, "%Y%m%d").date()
            except ValueError:
                return None
        iso_candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        try:
            parsed = datetime.fromisoformat(iso_candidate)
            if tz is not None and parsed.tzinfo is not None:
                return parsed.astimezone(tz).date()
            return parsed.date()
        except ValueError:
            return None
    return None


def _safe_json_dict(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    if not raw or not isinstance(raw, str):
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return dict(parsed) if isinstance(parsed, Mapping) else {}


def _row_to_mapping(row: Any) -> Mapping[str, Any]:
    if isinstance(row, Mapping):
        return row
    if hasattr(row, "keys"):
        return {key: row[key] for key in row.keys()}
    raise TypeError(f"Unsupported calendar row type: {type(row).__name__}")


def _unknown_status(
    domain: str,
    scope_key: str,
    target_date: date,
    reason: str,
    *,
    metadata: Optional[Mapping[str, Any]] = None,
) -> CalendarDayStatus:
    return CalendarDayStatus(
        domain=domain,
        scope_key=scope_key,
        target_date=target_date,
        state="unknown",
        reason=reason,
        metadata=dict(metadata) if metadata else {},
    )


class EquityCalendarPortAdapter:
    """`CalendarPort` adapter preserving strict equity three-state Fail-Closed rules."""

    domain = "equity"

    def __init__(
        self,
        *,
        rows: Optional[Sequence[Mapping[str, Any]]] = None,
        records_provider: Optional[
            Callable[[str, date, date], Sequence[Mapping[str, Any]]]
        ] = None,
        read_error: Optional[BaseException] = None,
        legacy_provenance_verifier: Optional[LegacyProvenanceVerifier] = None,
    ) -> None:
        self._rows = list(rows) if rows is not None else None
        self._records_provider = records_provider
        self._read_error = read_error
        self._legacy_provenance_verifier = legacy_provenance_verifier

    def _load_rows(
        self, exchange: str, start_date: date, end_date: date
    ) -> tuple[List[Mapping[str, Any]], Optional[BaseException]]:
        if self._read_error is not None:
            return [], self._read_error
        if self._records_provider is not None:
            try:
                loaded = self._records_provider(exchange, start_date, end_date)
                return [r for r in (loaded or [])], None
            except Exception as exc:  # noqa: BLE001
                return [], exc
        return list(self._rows or []), None

    def _convert(self, status: Any) -> CalendarDayStatus:
        return CalendarDayStatus(
            domain=self.domain,
            scope_key=status.exchange,
            target_date=status.trading_date,
            state=status.status,
            reason=status.reason,
            source=status.source,
            session_type=status.session_type,
            conflict_blocked=status.conflict_blocked,
            metadata=dict(status.provenance or {}),
        )

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        ex = (infer_equity_exchange(exchange=scope_key) or str(scope_key).upper()).upper()
        rows, err = self._load_rows(ex, target_date, target_date)
        if err is not None:
            resolved = resolve_calendar_statuses_from_rows(
                ex,
                [target_date],
                [],
                read_error=err,
                legacy_provenance_verifier=self._legacy_provenance_verifier,
            )[target_date]
            return self._convert(resolved)
        matched = None
        for row in rows:
            row_date = normalize_exchange_local_date(row.get("date"), ex)
            if row_date == target_date:
                matched = row
                break
        resolved = resolve_calendar_row_status(
            ex,
            target_date,
            matched,
            legacy_provenance_verifier=self._legacy_provenance_verifier,
        )
        return self._convert(resolved)

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        return self.get_day_status(scope_key, target_date).is_open

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        all_dates = _iter_dates(start_date, end_date)
        if not all_dates:
            return []
        ex = (infer_equity_exchange(exchange=scope_key) or str(scope_key).upper()).upper()
        rows, err = self._load_rows(ex, start_date, end_date)
        statuses = resolve_calendar_statuses_from_rows(
            ex,
            all_dates,
            rows,
            read_error=err,
            legacy_provenance_verifier=self._legacy_provenance_verifier,
        )
        return [d for d in all_dates if statuses[d].is_open]


class ExchangeCalendarRowPortAdapter:
    """Fail-Closed `CalendarPort` for generic `trading_calendar` rows (e.g. NASDAQ/NYSE).

    Never invokes `DateUtils.is_trading_day` or any public-holiday heuristic.
    """

    domain = "exchange_calendar"

    def __init__(
        self,
        *,
        rows: Optional[Sequence[Mapping[str, Any]]] = None,
        records_provider: Optional[
            Callable[[str, date, date], Sequence[Mapping[str, Any]]]
        ] = None,
        read_error: Optional[BaseException] = None,
    ) -> None:
        self._rows = list(rows) if rows is not None else None
        self._records_provider = records_provider
        self._read_error = read_error

    def _load_rows(
        self, exchange: str, start_date: date, end_date: date
    ) -> tuple[List[Mapping[str, Any]], Optional[BaseException]]:
        if self._read_error is not None:
            return [], self._read_error
        if self._records_provider is not None:
            try:
                loaded = self._records_provider(exchange, start_date, end_date)
                return [r for r in (loaded or [])], None
            except Exception as exc:  # noqa: BLE001
                return [], exc
        return list(self._rows or []), None

    def _resolve_row(
        self, exchange: str, target_date: date, row: Optional[Mapping[str, Any]]
    ) -> CalendarDayStatus:
        if row is None:
            return _unknown_status(
                self.domain, exchange, target_date, "missing_calendar_record"
            )
        raw_is_open = row.get("is_trading_day")
        raw_source = str(row.get("source")).strip() if row.get("source") else None
        raw_session = str(row.get("session_type")).strip() if row.get("session_type") else None
        raw_reason = row.get("reason")
        if raw_is_open is None:
            return CalendarDayStatus(
                domain=self.domain,
                scope_key=exchange,
                target_date=target_date,
                state="unknown",
                reason="missing_boolean_value",
                source=raw_source,
                session_type=raw_session,
            )
        if is_conflict_blocked_reason(raw_reason):
            return CalendarDayStatus(
                domain=self.domain,
                scope_key=exchange,
                target_date=target_date,
                state="unknown",
                reason="unresolved_calendar_conflict",
                source=raw_source,
                session_type=raw_session,
                conflict_blocked=True,
                metadata={"stored_reason": raw_reason},
            )
        is_open = bool(raw_is_open)
        return CalendarDayStatus(
            domain=self.domain,
            scope_key=exchange,
            target_date=target_date,
            state="open" if is_open else "closed",
            reason="calendar_open" if is_open else "calendar_closed",
            source=raw_source,
            session_type=raw_session if is_open else None,
            metadata={"stored_reason": raw_reason} if raw_reason is not None else {},
        )

    def _index_rows(
        self, exchange: str, rows: Sequence[Mapping[str, Any]]
    ) -> Dict[date, Mapping[str, Any]]:
        tz = _US_TZ if exchange in ("NASDAQ", "NYSE", "US") else None
        indexed: Dict[date, Mapping[str, Any]] = {}
        for row in rows:
            row_date = _parse_iso_date(row.get("date"), tz=tz)
            if row_date is not None:
                indexed[row_date] = row
        return indexed

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        ex = str(scope_key or "").strip().upper()
        rows, err = self._load_rows(ex, target_date, target_date)
        if err is not None:
            return _unknown_status(
                self.domain,
                ex,
                target_date,
                "calendar_read_failed",
                metadata={"error": str(err)[:120]},
            )
        indexed = self._index_rows(ex, rows)
        return self._resolve_row(ex, target_date, indexed.get(target_date))

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        return self.get_day_status(scope_key, target_date).is_open

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        all_dates = _iter_dates(start_date, end_date)
        if not all_dates:
            return []
        ex = str(scope_key or "").strip().upper()
        rows, err = self._load_rows(ex, start_date, end_date)
        if err is not None:
            return []
        indexed = self._index_rows(ex, rows)
        return [d for d in all_dates if self._resolve_row(ex, d, indexed.get(d)).is_open]


class FuturesCalendarPortAdapter:
    """Duck-typed `CalendarPort` adapter over `FuturesStorageManager.list_calendar_days`."""

    domain = "futures"

    def __init__(self, storage: Any) -> None:
        self._storage = storage

    def _resolve_row(
        self, exchange: str, target_date: date, row: Optional[Mapping[str, Any]]
    ) -> CalendarDayStatus:
        if row is None:
            return _unknown_status(
                self.domain, exchange, target_date, "missing_futures_calendar_record"
            )
        raw_is_open = row.get("is_trading_day")
        source = str(row.get("source_profile") or row.get("source") or "").strip() or None
        session_type = str(row.get("session_type") or "").strip() or None
        if raw_is_open is None:
            return CalendarDayStatus(
                domain=self.domain,
                scope_key=exchange,
                target_date=target_date,
                state="unknown",
                reason="missing_boolean_value",
                source=source,
                session_type=session_type,
            )
        is_open = bool(raw_is_open)
        metadata: Dict[str, Any] = {
            "quality_flag": row.get("quality_flag"),
            "timezone": row.get("timezone"),
            "evidence_url": row.get("evidence_url"),
            "notice_id": row.get("notice_id"),
            "manual_override_id": row.get("manual_override_id"),
        }
        if isinstance(row.get("metadata"), Mapping):
            metadata["calendar_metadata"] = dict(row["metadata"])
        return CalendarDayStatus(
            domain=self.domain,
            scope_key=exchange,
            target_date=target_date,
            state="open" if is_open else "closed",
            reason="futures_trading_day" if is_open else "futures_non_trading_day",
            source=source,
            session_type=session_type,
            metadata={k: v for k, v in metadata.items() if v is not None},
        )

    def _load_indexed(
        self, exchange: str, start_date: date, end_date: date
    ) -> tuple[Dict[date, Mapping[str, Any]], Optional[BaseException]]:
        try:
            rows = self._storage.list_calendar_days(
                exchange=exchange,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
            )
        except Exception as exc:  # noqa: BLE001
            return {}, exc
        indexed: Dict[date, Mapping[str, Any]] = {}
        for row in rows or []:
            row_date = _parse_iso_date(row.get("trade_date") or row.get("date"))
            if row_date is not None:
                indexed[row_date] = row
        return indexed, None

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        ex = str(scope_key or "").strip().upper()
        indexed, err = self._load_indexed(ex, target_date, target_date)
        if err is not None:
            return _unknown_status(
                self.domain,
                ex,
                target_date,
                "calendar_read_failed",
                metadata={"error": str(err)[:120]},
            )
        return self._resolve_row(ex, target_date, indexed.get(target_date))

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        return self.get_day_status(scope_key, target_date).is_open

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        all_dates = _iter_dates(start_date, end_date)
        if not all_dates:
            return []
        ex = str(scope_key or "").strip().upper()
        indexed, err = self._load_indexed(ex, start_date, end_date)
        if err is not None:
            return []
        return [d for d in all_dates if self._resolve_row(ex, d, indexed.get(d)).is_open]


class FxCalendarPortAdapter:
    """Duck-typed `CalendarPort` adapter over `FxStorageManager.get_connection()` (`fx_calendars`)."""

    domain = "fx"

    def __init__(self, storage: Any) -> None:
        self._storage = storage

    def _resolve_row(
        self, source_profile: str, target_date: date, row: Optional[Mapping[str, Any]]
    ) -> CalendarDayStatus:
        if row is None:
            return _unknown_status(
                self.domain, source_profile, target_date, "missing_fx_calendar_record"
            )
        raw_pub = row.get("is_publication_day")
        pub_status = str(row.get("publication_status") or "").strip()
        if raw_pub is None:
            return CalendarDayStatus(
                domain=self.domain,
                scope_key=source_profile,
                target_date=target_date,
                state="unknown",
                reason="missing_boolean_value",
                source=source_profile,
                metadata={"publication_status": pub_status or None},
            )
        is_pub = bool(raw_pub)
        metadata: Dict[str, Any] = {
            "publication_status": pub_status or None,
            "quality_flag": row.get("quality_flag"),
            "timezone": row.get("timezone"),
        }
        parsed_meta = _safe_json_dict(row.get("metadata_json"))
        if parsed_meta:
            metadata["calendar_metadata"] = parsed_meta
        return CalendarDayStatus(
            domain=self.domain,
            scope_key=source_profile,
            target_date=target_date,
            state="open" if is_pub else "closed",
            reason=pub_status or (
                "fx_publication_day" if is_pub else "fx_non_publication_day"
            ),
            source=source_profile,
            metadata={k: v for k, v in metadata.items() if v is not None},
        )

    def _load_indexed(
        self, source_profile: str, start_date: date, end_date: date
    ) -> tuple[Dict[date, Mapping[str, Any]], Optional[BaseException]]:
        try:
            with self._storage.get_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT source_profile, calendar_date, is_publication_day,
                           timezone, publication_status, quality_flag, metadata_json
                    FROM fx_calendars
                    WHERE source_profile = ?
                      AND calendar_date >= ?
                      AND calendar_date <= ?
                    ORDER BY calendar_date
                    """,
                    (source_profile, start_date.isoformat(), end_date.isoformat()),
                ).fetchall()
        except Exception as exc:  # noqa: BLE001
            return {}, exc
        indexed: Dict[date, Mapping[str, Any]] = {}
        for raw_row in rows or []:
            row = _row_to_mapping(raw_row)
            row_date = _parse_iso_date(row.get("calendar_date"))
            if row_date is not None:
                indexed[row_date] = row
        return indexed, None

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        profile = str(scope_key or "").strip()
        indexed, err = self._load_indexed(profile, target_date, target_date)
        if err is not None:
            return _unknown_status(
                self.domain,
                profile,
                target_date,
                "calendar_read_failed",
                metadata={"error": str(err)[:120]},
            )
        return self._resolve_row(profile, target_date, indexed.get(target_date))

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        return self.get_day_status(scope_key, target_date).is_open

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        all_dates = _iter_dates(start_date, end_date)
        if not all_dates:
            return []
        profile = str(scope_key or "").strip()
        indexed, err = self._load_indexed(profile, start_date, end_date)
        if err is not None:
            return []
        return [d for d in all_dates if self._resolve_row(profile, d, indexed.get(d)).is_open]


class SpecialCommodityCalendarPortAdapter:
    """Duck-typed `CalendarPort` adapter over `SpecialCommodityStorageManager.read_publication_calendar`."""

    domain = "special_commodity"

    def __init__(self, storage: Any) -> None:
        self._storage = storage

    def _resolve_row(
        self, series_id: str, target_date: date, row: Optional[Mapping[str, Any]]
    ) -> CalendarDayStatus:
        if row is None:
            return _unknown_status(
                self.domain, series_id, target_date, "missing_commodity_calendar_record"
            )
        raw_expected = row.get("expected_observation")
        source = str(row.get("source_profile") or "").strip() or None
        frequency = str(row.get("frequency") or "").strip() or None
        status_text = str(row.get("status") or "").strip()
        if raw_expected is None:
            return CalendarDayStatus(
                domain=self.domain,
                scope_key=series_id,
                target_date=target_date,
                state="unknown",
                reason="missing_expected_observation",
                source=source,
                session_type=frequency,
            )
        is_expected = bool(raw_expected)
        metadata = {
            "observed": bool(row.get("observed")) if row.get("observed") is not None else None,
            "quality_flag": row.get("quality_flag"),
            "release_status": row.get("release_status"),
            "available_at": row.get("available_at"),
            "actual_published_at": row.get("actual_published_at"),
        }
        return CalendarDayStatus(
            domain=self.domain,
            scope_key=series_id,
            target_date=target_date,
            state="open" if is_expected else "closed",
            reason=status_text or (
                "commodity_publication_day"
                if is_expected
                else "commodity_non_publication_day"
            ),
            source=source,
            session_type=frequency,
            metadata={k: v for k, v in metadata.items() if v is not None},
        )

    def _load_indexed(
        self, series_id: str, start_date: date, end_date: date
    ) -> tuple[Dict[date, Mapping[str, Any]], Optional[BaseException]]:
        try:
            rows = self._storage.read_publication_calendar(
                series_id=series_id,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
            )
        except Exception as exc:  # noqa: BLE001
            return {}, exc
        indexed: Dict[date, Mapping[str, Any]] = {}
        for row in rows or []:
            row_date = _parse_iso_date(row.get("observation_date") or row.get("date"))
            if row_date is not None:
                indexed[row_date] = row
        return indexed, None

    def get_day_status(self, scope_key: str, target_date: date) -> CalendarDayStatus:
        series_id = str(scope_key or "").strip()
        indexed, err = self._load_indexed(series_id, target_date, target_date)
        if err is not None:
            return _unknown_status(
                self.domain,
                series_id,
                target_date,
                "calendar_read_failed",
                metadata={"error": str(err)[:120]},
            )
        return self._resolve_row(series_id, target_date, indexed.get(target_date))

    def is_confirmed_open(self, scope_key: str, target_date: date) -> bool:
        return self.get_day_status(scope_key, target_date).is_open

    def iter_trading_days(
        self, scope_key: str, start_date: date, end_date: date
    ) -> List[date]:
        all_dates = _iter_dates(start_date, end_date)
        if not all_dates:
            return []
        series_id = str(scope_key or "").strip()
        indexed, err = self._load_indexed(series_id, start_date, end_date)
        if err is not None:
            return []
        return [d for d in all_dates if self._resolve_row(series_id, d, indexed.get(d)).is_open]
