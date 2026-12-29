"""Three-state equity trading calendar status, evidence rules, and quote admission.

Authoritative domain owner for SSE, SZSE, BSE, and HKEX equity (stock & index)
trading-calendar semantics (openspec: define-equity-trading-calendar-status).

Design invariants:
- Physical DB column ``trading_calendar.is_trading_day`` remains non-null BOOL;
  logical resolution is three-state: ``open``, ``closed``, or ``unknown``.
- Half-day sessions resolve to ``open`` while preserving ``session_type="half_day"``
  and never altering existing scheduler end-of-day collection timing.
- Unverified legacy rows (``source is None`` without external provenance),
  public-holiday heuristics (``holidays`` library / ``DateUtils``), and unverified
  open-only lists never qualify a date as confirmed ``open`` or ``closed``.
- Unresolved conflicts between applicable same-tier sources are durably persisted
  via ``conflict_blocked:`` metadata in ``trading_calendar.reason`` (≤128 chars),
  keeping the last verified boolean untouched while blocking strict admission
  across runs and restarts until an authoritative exchange correction resolves it.
- Naive bar timestamps are interpreted as exchange-local business dates without
  UTC shifting; tz-aware timestamps are converted to the exchange timezone first.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Literal, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

CalendarState = Literal["open", "closed", "unknown"]

EQUITY_CALENDAR_EXCHANGES = frozenset({"SSE", "SZSE", "BSE", "HKEX"})
A_SHARE_EXCHANGES = frozenset({"SSE", "SZSE", "BSE"})
EQUITY_INSTRUMENT_TYPES = frozenset({"stock", "index"})

EXCHANGE_TIMEZONES: Dict[str, ZoneInfo] = {
    "SSE": ZoneInfo("Asia/Shanghai"),
    "SZSE": ZoneInfo("Asia/Shanghai"),
    "BSE": ZoneInfo("Asia/Shanghai"),
    "HKEX": ZoneInfo("Asia/Hong_Kong"),
}

CALENDAR_CONFLICT_PREFIX = "conflict_blocked:"
MAX_REASON_LENGTH = 128

# Tier 3: authoritative exchange official notices / corrections (highest precedence)
AUTHORITATIVE_EXCHANGE_SOURCES: Dict[str, frozenset[str]] = {
    "exchange_official": EQUITY_CALENDAR_EXCHANGES,
    "exchange_correction": EQUITY_CALENDAR_EXCHANGES,
    "operator_verified": EQUITY_CALENDAR_EXCHANGES,
    "sse_official": frozenset({"SSE"}),
    "szse_official": frozenset({"SZSE"}),
    "bse_official": frozenset({"BSE"}),
    "hkex_official": frozenset({"HKEX"}),
    "hkex_circular": frozenset({"HKEX"}),
    "hkex_calendar": frozenset({"HKEX"}),
}

# Tier 2: verified structured securities calendar providers
VERIFIED_SECURITIES_SOURCES: Dict[str, frozenset[str]] = {
    "baostock": A_SHARE_EXCHANGES,
    "akshare_sina_verified": A_SHARE_EXCHANGES,
    "verified_complete_open_list": EQUITY_CALENDAR_EXCHANGES,
}

# Tier 0: explicitly non-qualifying / heuristic / unverified open-only sources
NON_QUALIFYING_SOURCES = frozenset({
    "",
    "akshare",
    "akshare_sina",
    "sina",
    "akshare_local_holidays",
    "holidays",
    "local_holidays",
    "public_holidays",
    "date_utils",
    "weekday_heuristic",
    "heuristic",
    "unknown",
})

HALF_DAY_SESSION_ALIASES = frozenset({
    "half_day",
    "half",
    "morning_only",
    "am_only",
    "half_day_am",
    "half_session",
})
FULL_DAY_SESSION_ALIASES = frozenset({
    "full_day",
    "full",
    "normal",
    "regular",
})

LegacyProvenanceVerifier = Callable[[str, date, Mapping[str, Any]], Optional[str]]


@dataclass(frozen=True)
class CalendarDateStatus:
    """Three-state resolved calendar status for one exchange and local date."""

    exchange: str
    trading_date: date
    status: CalendarState
    reason: str
    source: Optional[str] = None
    session_type: Optional[str] = None
    evidence_tier: int = 0
    conflict_blocked: bool = False
    provenance: Dict[str, Any] = field(default_factory=dict)

    @property
    def is_open(self) -> bool:
        return self.status == "open"

    @property
    def is_closed(self) -> bool:
        return self.status == "closed"

    @property
    def is_unknown(self) -> bool:
        return self.status == "unknown"

    @property
    def is_half_day(self) -> bool:
        return self.status == "open" and self.session_type == "half_day"

    def to_blocker_dict(self) -> Dict[str, Any]:
        return {
            "exchange": self.exchange,
            "date": self.trading_date.isoformat(),
            "status": self.status,
            "reason": self.reason,
            "source": self.source,
            "conflict_blocked": self.conflict_blocked,
        }


@dataclass(frozen=True)
class CompleteOpenDayContract:
    """Explicit source contract permitting complement-based closure synthesis.

    Absence from an open-day list represents closure ONLY when:
    - ``is_complete_verified`` is True,
    - ``omitted_dates_are_closed`` is True,
    - ``truncated`` is False,
    - ``source`` qualifies at tier >= 2 for ``exchange``, and
    - synthesis stays strictly inside ``[start_date, end_date]``.
    """

    exchange: str
    start_date: date
    end_date: date
    source: str
    omitted_dates_are_closed: bool = True
    is_complete_verified: bool = True
    truncated: bool = False


@dataclass
class CalendarQuoteFilterResult:
    """Result of gating candidate daily quotes by three-state calendar."""

    admitted: List[Dict[str, Any]] = field(default_factory=list)
    rejected_closed: List[Dict[str, Any]] = field(default_factory=list)
    rejected_unknown: List[Dict[str, Any]] = field(default_factory=list)
    rejected_invalid: List[Dict[str, Any]] = field(default_factory=list)
    rejected_out_of_range: List[Dict[str, Any]] = field(default_factory=list)
    closed_dates: List[date] = field(default_factory=list)
    unknown_dates: List[date] = field(default_factory=list)
    out_of_range_dates: List[date] = field(default_factory=list)
    unknown_reasons: Dict[str, str] = field(default_factory=dict)

    @property
    def rejected_count(self) -> int:
        return (
            len(self.rejected_closed)
            + len(self.rejected_unknown)
            + len(self.rejected_invalid)
            + len(self.rejected_out_of_range)
        )

    def summary(self) -> Dict[str, Any]:
        return {
            "admitted": len(self.admitted),
            "rejected_closed": len(self.rejected_closed),
            "rejected_unknown": len(self.rejected_unknown),
            "rejected_invalid": len(self.rejected_invalid),
            "rejected_out_of_range": len(self.rejected_out_of_range),
            "closed_dates": [d.isoformat() for d in self.closed_dates],
            "unknown_dates": [d.isoformat() for d in self.unknown_dates],
            "out_of_range_dates": [d.isoformat() for d in self.out_of_range_dates],
            "unknown_reasons": dict(self.unknown_reasons),
        }


@dataclass(frozen=True)
class RequiredDatesAssessment:
    """Pre-filter evaluation of business-required dates for one equity exchange."""

    exchange: str
    required_dates: Tuple[date, ...]
    open_dates: Tuple[date, ...]
    half_day_dates: Tuple[date, ...]
    closed_dates: Tuple[date, ...]
    unknown_dates: Tuple[date, ...]
    blockers: Tuple[Dict[str, Any], ...]

    @property
    def has_calendar_blocker(self) -> bool:
        return bool(self.unknown_dates)

    @property
    def can_advance_watermark(self) -> bool:
        return not self.has_calendar_blocker

    @property
    def all_closed(self) -> bool:
        return bool(self.required_dates) and not self.open_dates and not self.unknown_dates


def is_equity_calendar_exchange(exchange: Optional[str]) -> bool:
    return str(exchange or "").strip().upper() in EQUITY_CALENDAR_EXCHANGES


def is_equity_instrument_type(instrument_type: Optional[str]) -> bool:
    if instrument_type is None or str(instrument_type).strip() == "":
        return True
    return str(instrument_type).strip().lower() in EQUITY_INSTRUMENT_TYPES


def infer_equity_exchange(
    *,
    exchange: Optional[str] = None,
    instrument_id: Optional[str] = None,
) -> Optional[str]:
    """Resolve canonical equity exchange code from explicit exchange or instrument suffix."""
    if exchange:
        ex = str(exchange).strip().upper()
        alias_map = {
            "SH": "SSE",
            "SS": "SSE",
            "SZ": "SZSE",
            "BJ": "BSE",
            "HK": "HKEX",
        }
        ex = alias_map.get(ex, ex)
        if ex in EQUITY_CALENDAR_EXCHANGES:
            return ex
        return ex or None

    if instrument_id:
        text = str(instrument_id).strip().upper()
        if "." in text:
            suffix = text.rsplit(".", 1)[1]
            suffix_map = {
                "SH": "SSE",
                "SSE": "SSE",
                "SS": "SSE",
                "SZ": "SZSE",
                "SZSE": "SZSE",
                "BJ": "BSE",
                "BSE": "BSE",
                "HK": "HKEX",
                "HKEX": "HKEX",
            }
            return suffix_map.get(suffix)
    return None


def normalize_session_type(session_type: Optional[str], *, is_trading_day: bool) -> Optional[str]:
    """Normalize session_type values while preserving explicit half-day metadata."""
    if not is_trading_day:
        return None
    if session_type is None:
        return None
    raw = str(session_type).strip().lower()
    if not raw:
        return None
    if raw in HALF_DAY_SESSION_ALIASES or "half" in raw or "半日" in raw:
        return "half_day"
    if raw in FULL_DAY_SESSION_ALIASES or "全天" in raw:
        return "full_day"
    return raw[:32]


def normalize_exchange_local_date(value: Any, exchange: Optional[str] = None) -> Optional[date]:
    """Normalize a date/datetime/ISO string into the exchange-local trading date.

    - Naive datetime / date-only string: interpreted directly as business date
      (never treated as UTC and shifted).
    - Timezone-aware datetime / offset ISO string: converted to the exchange's
      local timezone first (Asia/Shanghai or Asia/Hong_Kong).
    - Invalid or unparseable values return None.
    """
    if value is None or isinstance(value, bool):
        return None

    ex = infer_equity_exchange(exchange=exchange) or "SSE"
    tz = EXCHANGE_TIMEZONES.get(ex, EXCHANGE_TIMEZONES["SSE"])

    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(tz).date()
        return value.date()
    if isinstance(value, date):
        return value

    # Handle pandas.Timestamp / numpy.datetime64 without importing pandas eagerly
    if hasattr(value, "to_pydatetime"):
        try:
            py_dt = value.to_pydatetime()
            if isinstance(py_dt, datetime):
                return py_dt.astimezone(tz).date() if py_dt.tzinfo is not None else py_dt.date()
        except Exception:  # noqa: BLE001
            return None

    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        # Pure YYYY-MM-DD
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            try:
                return date.fromisoformat(text)
            except ValueError:
                return None
        # Pure YYYYMMDD
        if len(text) == 8 and text.isdigit():
            try:
                return datetime.strptime(text, "%Y%m%d").date()
            except ValueError:
                return None
        # ISO datetime (aware or naive)
        iso_candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        try:
            parsed = datetime.fromisoformat(iso_candidate)
            if parsed.tzinfo is not None:
                return parsed.astimezone(tz).date()
            return parsed.date()
        except ValueError:
            return None
    return None


def get_source_evidence_tier(source: Optional[str], exchange: Optional[str] = None) -> int:
    """Return evidence tier for a calendar source on an equity exchange.

    - 3: authoritative exchange official notice / correction
    - 2: verified structured securities calendar provider
    - 0: missing / legacy / heuristic / unverified open-only source
    """
    normalized = str(source or "").strip().lower()
    if not normalized or normalized in NON_QUALIFYING_SOURCES:
        return 0

    ex = infer_equity_exchange(exchange=exchange)
    if normalized in AUTHORITATIVE_EXCHANGE_SOURCES:
        allowed = AUTHORITATIVE_EXCHANGE_SOURCES[normalized]
        return 3 if (ex is None or ex in allowed) else 0
    if normalized in VERIFIED_SECURITIES_SOURCES:
        allowed = VERIFIED_SECURITIES_SOURCES[normalized]
        return 2 if (ex is None or ex in allowed) else 0
    return 0


def is_conflict_blocked_reason(reason: Optional[str]) -> bool:
    return isinstance(reason, str) and reason.strip().startswith(CALENDAR_CONFLICT_PREFIX)


def build_conflict_reason(
    existing_source: Optional[str],
    existing_state: str,
    incoming_source: Optional[str],
    incoming_state: str,
) -> str:
    src_a = (existing_source or "unknown").strip()[:24]
    src_b = (incoming_source or "unknown").strip()[:24]
    text = f"{CALENDAR_CONFLICT_PREFIX}{src_a}={existing_state}|{src_b}={incoming_state}"
    return text[:MAX_REASON_LENGTH]


def resolve_calendar_row_status(
    exchange: str,
    trading_date: date,
    row: Optional[Mapping[str, Any]],
    *,
    legacy_provenance_verifier: Optional[LegacyProvenanceVerifier] = None,
) -> CalendarDateStatus:
    """Resolve one stored TradingCalendarDB row into a three-state CalendarDateStatus."""
    ex = (infer_equity_exchange(exchange=exchange) or str(exchange).upper()).upper()
    if row is None:
        return CalendarDateStatus(
            exchange=ex,
            trading_date=trading_date,
            status="unknown",
            reason="missing_calendar_record",
            source=None,
            session_type=None,
            evidence_tier=0,
            conflict_blocked=False,
        )

    raw_reason = row.get("reason")
    raw_source = row.get("source")
    raw_is_trading = row.get("is_trading_day")
    if raw_is_trading is None:
        return CalendarDateStatus(
            exchange=ex,
            trading_date=trading_date,
            status="unknown",
            reason="missing_boolean_value",
            source=raw_source,
            session_type=None,
            evidence_tier=0,
            conflict_blocked=False,
        )

    is_open_bool = bool(raw_is_trading)
    session_type = normalize_session_type(row.get("session_type"), is_trading_day=is_open_bool)

    # Durable unresolved conflict ALWAYS blocks admission until explicitly resolved.
    if is_conflict_blocked_reason(raw_reason):
        return CalendarDateStatus(
            exchange=ex,
            trading_date=trading_date,
            status="unknown",
            reason="unresolved_calendar_conflict",
            source=raw_source,
            session_type=session_type,
            evidence_tier=get_source_evidence_tier(raw_source, ex),
            conflict_blocked=True,
            provenance={
                "stored_is_trading_day": is_open_bool,
                "stored_reason": raw_reason,
                "stored_source": raw_source,
            },
        )

    effective_source = str(raw_source).strip() if raw_source else None
    tier = get_source_evidence_tier(effective_source, ex)

    # Legacy row with NULL/empty source: only accepted if independent provenance
    # traces its qualifying source and coverage.
    if effective_source is None:
        if legacy_provenance_verifier is not None:
            traced_source = legacy_provenance_verifier(ex, trading_date, row)
            if traced_source:
                traced_tier = get_source_evidence_tier(traced_source, ex)
                if traced_tier >= 2:
                    effective_source = traced_source
                    tier = traced_tier
        if tier < 2:
            return CalendarDateStatus(
                exchange=ex,
                trading_date=trading_date,
                status="unknown",
                reason="legacy_unverified_row",
                source=None,
                session_type=session_type,
                evidence_tier=0,
                conflict_blocked=False,
                provenance={"stored_is_trading_day": is_open_bool},
            )

    if tier < 2:
        return CalendarDateStatus(
            exchange=ex,
            trading_date=trading_date,
            status="unknown",
            reason="unqualified_calendar_source",
            source=effective_source,
            session_type=session_type,
            evidence_tier=0,
            conflict_blocked=False,
            provenance={"stored_is_trading_day": is_open_bool, "stored_reason": raw_reason},
        )

    if is_open_bool:
        reason = "verified_half_day" if session_type == "half_day" else "verified_open"
        return CalendarDateStatus(
            exchange=ex,
            trading_date=trading_date,
            status="open",
            reason=reason,
            source=effective_source,
            session_type=session_type or "full_day",
            evidence_tier=tier,
            conflict_blocked=False,
            provenance={"stored_reason": raw_reason},
        )

    return CalendarDateStatus(
        exchange=ex,
        trading_date=trading_date,
        status="closed",
        reason="verified_closed",
        source=effective_source,
        session_type=None,
        evidence_tier=tier,
        conflict_blocked=False,
        provenance={"stored_reason": raw_reason},
    )


def resolve_calendar_statuses_from_rows(
    exchange: str,
    dates: Iterable[date],
    rows: Sequence[Mapping[str, Any]],
    *,
    read_error: Optional[BaseException] = None,
    legacy_provenance_verifier: Optional[LegacyProvenanceVerifier] = None,
) -> Dict[date, CalendarDateStatus]:
    """Batch-resolve a set of local dates against DB rows (or DB read failure)."""
    ex = (infer_equity_exchange(exchange=exchange) or str(exchange).upper()).upper()
    unique_dates = sorted({
        d for raw in dates
        for d in [normalize_exchange_local_date(raw, ex)]
        if d is not None
    })
    if not unique_dates:
        return {}

    if read_error is not None:
        err_msg = str(read_error)[:120]
        return {
            d: CalendarDateStatus(
                exchange=ex,
                trading_date=d,
                status="unknown",
                reason="calendar_read_failed",
                source=None,
                evidence_tier=0,
                provenance={"error": err_msg},
            )
            for d in unique_dates
        }

    row_by_date: Dict[date, Mapping[str, Any]] = {}
    for row in rows or []:
        row_date = normalize_exchange_local_date(row.get("date"), ex)
        if row_date is not None:
            row_by_date[row_date] = row

    return {
        d: resolve_calendar_row_status(
            ex,
            d,
            row_by_date.get(d),
            legacy_provenance_verifier=legacy_provenance_verifier,
        )
        for d in unique_dates
    }


def expand_complete_open_day_interval(
    open_records: Sequence[Mapping[str, Any]],
    contract: CompleteOpenDayContract,
) -> List[Dict[str, Any]]:
    """Expand a verified complete open-day list into explicit open/closed rows.

    Returns an empty list (never fabricating closed days) if the contract is not
    verified complete, is truncated, has an unqualified source, or has no valid
    in-range open dates.
    """
    ex = infer_equity_exchange(exchange=contract.exchange)
    if ex is None or contract.end_date < contract.start_date:
        return []
    if not contract.is_complete_verified or not contract.omitted_dates_are_closed or contract.truncated:
        return []
    if get_source_evidence_tier(contract.source, ex) < 2:
        return []

    open_by_date: Dict[date, Mapping[str, Any]] = {}
    for rec in open_records or []:
        if rec.get("is_trading_day") is False:
            continue
        d = normalize_exchange_local_date(rec.get("date"), ex)
        if d is None or not (contract.start_date <= d <= contract.end_date):
            continue
        open_by_date[d] = rec

    # Empty open list cannot prove interval completeness.
    if not open_by_date:
        return []

    expanded: List[Dict[str, Any]] = []
    cur = contract.start_date
    while cur <= contract.end_date:
        rec = open_by_date.get(cur)
        if rec is not None:
            session_type = normalize_session_type(rec.get("session_type"), is_trading_day=True) or "full_day"
            expanded.append({
                "exchange": ex,
                "date": datetime.combine(cur, datetime.min.time()),
                "is_trading_day": True,
                "reason": rec.get("reason"),
                "session_type": session_type,
                "source": contract.source,
                "is_correction": bool(rec.get("is_correction", False)),
            })
        else:
            expanded.append({
                "exchange": ex,
                "date": datetime.combine(cur, datetime.min.time()),
                "is_trading_day": False,
                "reason": "verified_interval_complement_closed",
                "session_type": None,
                "source": contract.source,
                "is_correction": False,
            })
        cur += timedelta(days=1)
    return expanded


def _state_label(is_trading_day: bool, session_type: Optional[str]) -> str:
    if not is_trading_day:
        return "closed"
    return "half_day" if session_type == "half_day" else "open"


def merge_calendar_evidence_records(
    exchange: str,
    existing_by_date: Mapping[date, Mapping[str, Any]],
    incoming_records: Sequence[Mapping[str, Any]],
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """Merge incoming calendar evidence against stored rows without weak overwrites.

    Returns ``(rows_to_upsert, stats)``.
    Rules:
    - Unqualified / tier-0 incoming records NEVER overwrite existing tier >= 2 rows
      and are ignored when an existing verified row exists; unqualified rows are
      never allowed to clear ``conflict_blocked:``.
    - Higher-tier authoritative exchange evidence (or explicit ``is_correction=True``
      at equal authoritative tier / same source) updates the row and clears conflicts.
    - Lower-tier fallback evidence NEVER reverts a higher-tier verified row.
    - Equal-tier conflicting evidence from distinct applicable sources preserves the
      stored boolean ``is_trading_day`` and marks ``reason = "conflict_blocked:..."``
      so strict readers keep the date ``unknown`` across runs and restarts.
    """
    ex = (infer_equity_exchange(exchange=exchange) or str(exchange).upper()).upper()
    stats = {
        "upserted": 0,
        "preserved_existing": 0,
        "conflicts_marked": 0,
        "ignored_weak": 0,
        "invalid_skipped": 0,
    }

    # Fold incoming records sequentially against live working state so same-batch
    # conflicts between two providers are also caught deterministically.
    working: Dict[date, Dict[str, Any]] = {}
    for d, row in existing_by_date.items():
        working[d] = {
            "exchange": ex,
            "date": datetime.combine(d, datetime.min.time()),
            "is_trading_day": bool(row.get("is_trading_day")),
            "reason": row.get("reason"),
            "session_type": normalize_session_type(
                row.get("session_type"), is_trading_day=bool(row.get("is_trading_day"))
            ),
            "source": row.get("source"),
        }

    dirty_dates: Set[date] = set()

    for raw in incoming_records or []:
        d = normalize_exchange_local_date(raw.get("date"), ex)
        if d is None or raw.get("is_trading_day") is None:
            stats["invalid_skipped"] += 1
            continue

        inc_open = bool(raw.get("is_trading_day"))
        inc_source = str(raw.get("source")).strip() if raw.get("source") else None
        inc_tier = get_source_evidence_tier(inc_source, ex)
        inc_session = normalize_session_type(raw.get("session_type"), is_trading_day=inc_open)
        inc_reason = raw.get("reason")
        if isinstance(inc_reason, str):
            inc_reason = inc_reason[:MAX_REASON_LENGTH]
        inc_correction = bool(raw.get("is_correction", False))

        # Reject non-qualifying / heuristic rows for equity exchanges rather than
        # polluting or downgrading verified calendar evidence.
        if is_equity_calendar_exchange(ex) and inc_tier < 2:
            stats["ignored_weak"] += 1
            continue

        existing = working.get(d)
        if existing is None:
            working[d] = {
                "exchange": ex,
                "date": datetime.combine(d, datetime.min.time()),
                "is_trading_day": inc_open,
                "reason": inc_reason,
                "session_type": inc_session or ("full_day" if inc_open else None),
                "source": inc_source,
            }
            dirty_dates.add(d)
            continue

        ex_open = bool(existing["is_trading_day"])
        ex_source = existing.get("source")
        ex_tier = get_source_evidence_tier(ex_source, ex)
        ex_session = normalize_session_type(existing.get("session_type"), is_trading_day=ex_open)
        ex_reason = existing.get("reason")
        ex_conflicted = is_conflict_blocked_reason(ex_reason)

        # If previously conflict-blocked, only higher-tier evidence or an explicit
        # tier-3 exchange correction resolves it.
        if ex_conflicted:
            if inc_tier > ex_tier or (inc_tier == 3 and inc_correction):
                working[d] = {
                    "exchange": ex,
                    "date": datetime.combine(d, datetime.min.time()),
                    "is_trading_day": inc_open,
                    "reason": inc_reason or ("exchange_correction_resolved" if inc_correction else None),
                    "session_type": inc_session or ("full_day" if inc_open else None),
                    "source": inc_source,
                }
                dirty_dates.add(d)
            else:
                stats["preserved_existing"] += 1
            continue

        # Strictly higher-tier evidence (e.g. exchange official over baostock, or verified over legacy NULL)
        if inc_tier > ex_tier:
            working[d] = {
                "exchange": ex,
                "date": datetime.combine(d, datetime.min.time()),
                "is_trading_day": inc_open,
                "reason": inc_reason,
                "session_type": inc_session or ("full_day" if inc_open else None),
                "source": inc_source,
            }
            dirty_dates.add(d)
            continue

        # Lower-tier evidence cannot downgrade or revert higher-tier verified evidence.
        if inc_tier < ex_tier:
            stats["ignored_weak"] += 1
            stats["preserved_existing"] += 1
            continue

        # Equal-tier evidence (>= 2)
        same_source = (str(ex_source or "").strip().lower() == str(inc_source or "").strip().lower())
        ex_state = _state_label(ex_open, ex_session)
        inc_state = _state_label(inc_open, inc_session)

        # Compatible state (including enriching missing session_type on open day)
        if ex_open == inc_open and (
            ex_session == inc_session
            or ex_session is None
            or inc_session is None
        ):
            merged_session = inc_session or ex_session or ("full_day" if inc_open else None)
            merged_reason = inc_reason if inc_reason is not None else ex_reason
            if (
                merged_session != ex_session
                or merged_reason != ex_reason
                or (same_source and inc_source != ex_source)
            ):
                working[d] = {
                    "exchange": ex,
                    "date": datetime.combine(d, datetime.min.time()),
                    "is_trading_day": inc_open,
                    "reason": merged_reason,
                    "session_type": merged_session,
                    "source": ex_source or inc_source,
                }
                dirty_dates.add(d)
            else:
                stats["preserved_existing"] += 1
            continue

        # Contradictory state at equal tier:
        # Authoritative explicit correction (or same authoritative source correction) wins.
        if inc_correction and (inc_tier == 3 or same_source):
            working[d] = {
                "exchange": ex,
                "date": datetime.combine(d, datetime.min.time()),
                "is_trading_day": inc_open,
                "reason": inc_reason or "exchange_correction",
                "session_type": inc_session or ("full_day" if inc_open else None),
                "source": inc_source,
            }
            dirty_dates.add(d)
            continue

        # Otherwise: unresolved conflict -> preserve stored boolean, durably mark blocked!
        working[d] = {
            "exchange": ex,
            "date": datetime.combine(d, datetime.min.time()),
            "is_trading_day": ex_open,
            "reason": build_conflict_reason(ex_source, ex_state, inc_source, inc_state),
            "session_type": ex_session,
            "source": ex_source,
        }
        dirty_dates.add(d)
        stats["conflicts_marked"] += 1

    rows_to_upsert = [working[d] for d in sorted(dirty_dates)]
    stats["upserted"] = len(rows_to_upsert)
    return rows_to_upsert, stats


def filter_daily_quotes_by_calendar(
    quotes: Sequence[Dict[str, Any]],
    *,
    statuses_by_exchange: Mapping[str, Mapping[date, CalendarDateStatus]],
    default_exchange: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instrument_type: Optional[str] = None,
) -> CalendarQuoteFilterResult:
    """Gate candidate daily quotes using three-state equity calendar statuses.

    Only well-formed dates within ``[start_date, end_date]`` (when provided) whose
    resolved status is ``open`` (including ``half_day``) are admitted.
    Non-equity exchanges / non-equity instrument types pass through unchanged.
    """
    result = CalendarQuoteFilterResult()
    if not quotes:
        return result

    if not is_equity_instrument_type(instrument_type):
        result.admitted.extend(quotes)
        return result

    closed_set: Set[date] = set()
    unknown_set: Set[date] = set()
    oor_set: Set[date] = set()

    for row in quotes:
        row_type = row.get("instrument_type") or row.get("type") or instrument_type
        if not is_equity_instrument_type(row_type):
            result.admitted.append(row)
            continue

        ex = infer_equity_exchange(
            exchange=row.get("exchange") or default_exchange,
            instrument_id=row.get("instrument_id"),
        )
        if not is_equity_calendar_exchange(ex):
            result.admitted.append(row)
            continue
        assert ex is not None

        raw_ts = row.get("time")
        if raw_ts is None:
            raw_ts = row.get("date")
        if raw_ts is None:
            raw_ts = row.get("trade_date")
        quote_date = normalize_exchange_local_date(raw_ts, ex)
        if quote_date is None:
            result.rejected_invalid.append(row)
            continue

        if (start_date is not None and quote_date < start_date) or (
            end_date is not None and quote_date > end_date
        ):
            result.rejected_out_of_range.append(row)
            oor_set.add(quote_date)
            continue

        status_map = statuses_by_exchange.get(ex) or {}
        status = status_map.get(quote_date)
        if status is None:
            status = CalendarDateStatus(
                exchange=ex,
                trading_date=quote_date,
                status="unknown",
                reason="missing_calendar_record",
            )

        if status.is_open:
            result.admitted.append(row)
        elif status.is_closed:
            result.rejected_closed.append(row)
            closed_set.add(quote_date)
        else:
            result.rejected_unknown.append(row)
            unknown_set.add(quote_date)
            result.unknown_reasons[quote_date.isoformat()] = status.reason

    result.closed_dates = sorted(closed_set)
    result.unknown_dates = sorted(unknown_set)
    result.out_of_range_dates = sorted(oor_set)
    return result


def assess_required_calendar_dates(
    exchange: str,
    required_dates: Iterable[date],
    statuses: Mapping[date, CalendarDateStatus],
) -> RequiredDatesAssessment:
    """Assess business-required dates BEFORE filtering worklists to open dates.

    Incidental dates outside ``required_dates`` (e.g., overlap/lookback transport
    windows) MUST NOT be passed here so they cannot falsely block task success.
    """
    ex = (infer_equity_exchange(exchange=exchange) or str(exchange).upper()).upper()
    norm_dates = tuple(sorted({
        d for raw in required_dates
        for d in [normalize_exchange_local_date(raw, ex)]
        if d is not None
    }))
    open_list: List[date] = []
    half_day_list: List[date] = []
    closed_list: List[date] = []
    unknown_list: List[date] = []
    blockers: List[Dict[str, Any]] = []

    for d in norm_dates:
        st = statuses.get(d)
        if st is None:
            st = CalendarDateStatus(
                exchange=ex,
                trading_date=d,
                status="unknown",
                reason="missing_calendar_record",
            )
        if st.is_open:
            open_list.append(d)
            if st.is_half_day:
                half_day_list.append(d)
        elif st.is_closed:
            closed_list.append(d)
        else:
            unknown_list.append(d)
            blockers.append(st.to_blocker_dict())

    return RequiredDatesAssessment(
        exchange=ex,
        required_dates=norm_dates,
        open_dates=tuple(open_list),
        half_day_dates=tuple(half_day_list),
        closed_dates=tuple(closed_list),
        unknown_dates=tuple(unknown_list),
        blockers=tuple(blockers),
    )


def enumerate_calendar_dates(start_date: date, end_date: date) -> List[date]:
    """Return inclusive calendar dates between start_date and end_date."""
    if end_date < start_date:
        return []
    days = (end_date - start_date).days + 1
    return [start_date + timedelta(days=i) for i in range(days)]
