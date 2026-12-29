"""Official HKEX securities trading calendar adapter.

Parses the authoritative HKEX Calendar portal (``www.hkex.com.hk/News/HKEX-Calendar``)
embedded schedule payload and published horizon so Quote records verified Tier-3
``hkex_official`` open, half-day, and closed dates without extrapolating outside
HKEX's published calendar window.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from utils import ds_logger
from utils.equity_trading_calendar import MAX_REASON_LENGTH
from utils.http_transport import HttpTlsConfig, urlopen_bytes

from .base_source import BaseDataSource, RateLimitConfig


HKEX_CALENDAR_SOURCE_NAME = "hkex_official"
DEFAULT_HKEX_CALENDAR_URL = "https://www.hkex.com.hk/News/HKEX-Calendar?sc_lang=en"

_DATA_SOURCE_RE = re.compile(
    r"var\s+calendarDataSource\s*=\s*'((?:\\.|[^'\\])*)'\s*;",
    re.S,
)
_RANGE_RE = re.compile(
    r"var\s+calendarDataSourceRan(?:a)?ge\s*=\s*\[\s*"
    r"new\s+Date\(\s*(\d{4})\s*,\s*(\d{1,2})\s*,\s*(\d{1,2})\b[^)]*\)\s*,\s*"
    r"new\s+Date\(\s*(\d{4})\s*,\s*(\d{1,2})\s*,\s*(\d{1,2})\b[^)]*\)\s*\]",
    re.S,
)


@dataclass(frozen=True)
class HKEXCalendarSnapshot:
    """Parsed official HKEX securities calendar within its published horizon."""

    horizon_start: date
    horizon_end: date
    holidays: Dict[date, str]
    half_days: Dict[date, str]
    event_count: int


def _clean_reason(text: Optional[str], default: str) -> str:
    cleaned = " ".join(str(text or "").split()).strip()
    if not cleaned:
        cleaned = default
    return cleaned[:MAX_REASON_LENGTH]


def _parse_iso_date(value: Any) -> Optional[date]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _expand_event_dates(
    start_value: Any,
    end_value: Any,
    *,
    horizon_start: date,
    horizon_end: date,
) -> List[date]:
    start_d = _parse_iso_date(start_value)
    end_d = _parse_iso_date(end_value) or start_d
    if start_d is None or end_d is None or end_d < start_d:
        return []
    lo = max(start_d, horizon_start)
    hi = min(end_d, horizon_end)
    if hi < lo:
        return []
    days: List[date] = []
    cur = lo
    while cur <= hi:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def parse_hkex_calendar_html(html: str) -> HKEXCalendarSnapshot:
    """Parse HKEX Calendar HTML into an explicitly bounded official schedule.

    Raises:
        ValueError: When the official payload or published horizon is missing,
            malformed, or empty, preventing silent closure fabrication.
    """
    if not html or not isinstance(html, str):
        raise ValueError("HKEX calendar HTML is empty")

    data_match = _DATA_SOURCE_RE.search(html)
    if not data_match:
        raise ValueError("HKEX calendarDataSource payload not found in HTML")

    range_match = _RANGE_RE.search(html)
    if not range_match:
        raise ValueError("HKEX calendarDataSourceRange horizon not found in HTML")

    y1, m1_zero, d1, y2, m2_zero, d2 = (int(part) for part in range_match.groups())
    # JavaScript Date(year, monthIndex, day) uses 0-indexed months.
    horizon_start = date(y1, m1_zero + 1, d1)
    horizon_end = date(y2, m2_zero + 1, d2)
    if horizon_end < horizon_start:
        raise ValueError(
            f"HKEX calendar horizon is inverted: {horizon_start} > {horizon_end}"
        )

    raw_json = data_match.group(1).replace(r"\'", "'")
    try:
        payload = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"HKEX calendarDataSource JSON is invalid: {exc}") from exc

    events = payload.get("monthly") if isinstance(payload, dict) else None
    if not isinstance(events, list) or not events:
        raise ValueError("HKEX calendarDataSource contains no monthly events")

    holidays: Dict[date, str] = {}
    half_days: Dict[date, str] = {}

    for event in events:
        if not isinstance(event, dict):
            continue
        holiday_icon = str(event.get("holidayIcon") or "").strip()
        activity_icon = str(event.get("activityIcon") or "").strip()
        name = str(event.get("name") or "").strip()
        lowered_name = name.lower()

        if holiday_icon == "HongKongPublicHolidays":
            reason = _clean_reason(name, "Hong Kong Public Holiday")
            for day in _expand_event_dates(
                event.get("startdate"),
                event.get("enddate"),
                horizon_start=horizon_start,
                horizon_end=horizon_end,
            ):
                holidays.setdefault(day, reason)
            continue

        if activity_icon == "SecuritiesandDerivatives" and (
            "half-day trading" in lowered_name or "half day trading" in lowered_name
        ):
            reason = _clean_reason(name, "Half-Day Trading Day")
            for day in _expand_event_dates(
                event.get("startdate"),
                event.get("enddate"),
                horizon_start=horizon_start,
                horizon_end=horizon_end,
            ):
                half_days.setdefault(day, reason)

    if not holidays:
        raise ValueError("HKEX calendarDataSource parsed zero HongKongPublicHolidays")

    return HKEXCalendarSnapshot(
        horizon_start=horizon_start,
        horizon_end=horizon_end,
        holidays=holidays,
        half_days=half_days,
        event_count=len(events),
    )


def build_hkex_calendar_records(
    snapshot: HKEXCalendarSnapshot,
    start_date: date,
    end_date: date,
) -> List[Dict[str, Any]]:
    """Build explicit HKEX three-state calendar rows strictly within the published horizon."""
    if end_date < start_date:
        return []
    lo = max(start_date, snapshot.horizon_start)
    hi = min(end_date, snapshot.horizon_end)
    if hi < lo:
        return []

    records: List[Dict[str, Any]] = []
    cur = lo
    while cur <= hi:
        dt = datetime.combine(cur, datetime.min.time())
        if cur in snapshot.holidays:
            records.append(
                {
                    "exchange": "HKEX",
                    "date": dt,
                    "is_trading_day": False,
                    "session_type": None,
                    "source": HKEX_CALENDAR_SOURCE_NAME,
                    "reason": snapshot.holidays[cur],
                }
            )
        elif cur.weekday() >= 5:
            records.append(
                {
                    "exchange": "HKEX",
                    "date": dt,
                    "is_trading_day": False,
                    "session_type": None,
                    "source": HKEX_CALENDAR_SOURCE_NAME,
                    "reason": "Weekend",
                }
            )
        elif cur in snapshot.half_days:
            records.append(
                {
                    "exchange": "HKEX",
                    "date": dt,
                    "is_trading_day": True,
                    "session_type": "half_day",
                    "source": HKEX_CALENDAR_SOURCE_NAME,
                    "reason": snapshot.half_days[cur],
                }
            )
        else:
            records.append(
                {
                    "exchange": "HKEX",
                    "date": dt,
                    "is_trading_day": True,
                    "session_type": "full_day",
                    "source": HKEX_CALENDAR_SOURCE_NAME,
                    "reason": None,
                }
            )
        cur += timedelta(days=1)

    return records


class HKEXOfficialCalendarSource(BaseDataSource):
    """Official HKEX trading calendar source backed by HKEX-Calendar portal."""

    def __init__(
        self,
        name: str,
        rate_limit_config: RateLimitConfig = None,
        *,
        config: Optional[Dict[str, Any]] = None,
    ):
        super().__init__(name, rate_limit_config)
        self.source_config = config or {}
        self.supported_exchanges = ["HKEX"]
        self.timeout_sec = float(self.source_config.get("timeout_sec", 30))
        self.cache_ttl_sec = float(self.source_config.get("cache_ttl_sec", 3600))
        self.user_agent = self.source_config.get(
            "user_agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        )
        self.calendar_url = (
            self.source_config.get("calendar_url") or DEFAULT_HKEX_CALENDAR_URL
        )
        self._cached_snapshot: Optional[HKEXCalendarSnapshot] = None
        self._cached_at_monotonic: float = 0.0

    async def _initialize_impl(self):
        self.is_initialized = True

    async def close(self):
        self._cached_snapshot = None
        self._cached_at_monotonic = 0.0
        await super().close()

    def _fetch_html(self, url: str) -> str:
        raw = urlopen_bytes(
            url,
            timeout_sec=self.timeout_sec,
            user_agent=self.user_agent,
            tls_config=HttpTlsConfig(source_name=HKEX_CALENDAR_SOURCE_NAME),
        )
        return raw.decode("utf-8", errors="replace")

    async def fetch_calendar_snapshot(
        self, *, force_refresh: bool = False
    ) -> HKEXCalendarSnapshot:
        """Fetch and parse the HKEX official calendar with short in-process caching."""
        now = time.monotonic()
        if (
            not force_refresh
            and self._cached_snapshot is not None
            and (now - self._cached_at_monotonic) < self.cache_ttl_sec
        ):
            return self._cached_snapshot

        await self.rate_limiter.acquire()
        html = await asyncio.to_thread(self._fetch_html, self.calendar_url)
        snapshot = parse_hkex_calendar_html(html)
        self._cached_snapshot = snapshot
        self._cached_at_monotonic = time.monotonic()
        ds_logger.info(
            "[%s] Loaded HKEX official calendar horizon=%s..%s holidays=%d half_days=%d",
            self.name,
            snapshot.horizon_start,
            snapshot.horizon_end,
            len(snapshot.holidays),
            len(snapshot.half_days),
        )
        return snapshot

    async def get_trading_calendar(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
    ) -> List[Dict[str, Any]]:
        """Return verified HKEX trading calendar rows within HKEX's published horizon."""
        if str(exchange or "").strip().upper() != "HKEX":
            return []
        snapshot = await self.fetch_calendar_snapshot()
        return build_hkex_calendar_records(snapshot, start_date, end_date)

    async def get_instrument_list(self, exchange: str = None) -> List[Dict[str, Any]]:
        return []

    async def get_daily_data(
        self,
        instrument_id: str,
        symbol: str,
        start_date: datetime,
        end_date: datetime,
        instrument_type: str = "stock",
        source_symbol: str = "",
    ) -> List[Dict[str, Any]]:
        return []

    async def get_latest_daily_data(
        self, instrument_id: str, symbol: str
    ) -> Dict[str, Any]:
        return {}
