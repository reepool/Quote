"""Materialized point-in-time financial cross-section panel.

Owns the ``financial_pit_panel`` table in the financials database: build,
availability derivation, incremental refresh, and read queries. This module is
the single write owner for the panel; API routes forward here.

Requirement source:
- ``docs/development/financial_pit_panel_requirements.md`` (v1.2)
- ``openspec/changes/add-financial-pit-panel-cross-section/``

Availability semantics (weak PIT): a row is visible from ``available_at``
(announcement semantics, possibly pushed later by delayed-filer events or
substantive value changes). ``announcement_available_at`` keeps the pre-push
chain result for diagnostics and for a future lenient guard if measured
thresholds are ever exceeded (2026-10-31 measurement: 2.47% < 5%, 0.39 < 1.0
periods -> the lenient parameter is intentionally NOT implemented, per the
spec scenario "when thresholds are not exceeded the parameter SHALL NOT be
implemented").

Per-share derivations prefer reported disclosure facts: ``eps`` uses the
cumulative reported basic EPS from the numeric-fact long table, ``bps`` /
``ocfps`` fall back to the period-end share capital fact
(``share_capital_amount``) when ``financial_facts.shares_outstanding`` is
absent (it is currently unpopulated in the wide table).
"""

from __future__ import annotations

import asyncio
import bisect
import json
import logging
import sqlite3
from contextlib import ExitStack, closing, nullcontext
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from research.financial_pit_dirty import DisclosurePitDirty, Pair
from utils.date_utils import get_shanghai_time
from research.financial_read_projection import pit_ratio_projection


def _today_iso() -> str:
    return get_shanghai_time().date().isoformat()

logger = logging.getLogger(__name__)

FINANCIAL_PIT_PANEL_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS financial_pit_panel (
    instrument_id TEXT NOT NULL,
    symbol TEXT,
    exchange TEXT,
    report_period TEXT NOT NULL,
    report_type TEXT,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    currency TEXT,
    available_at TEXT NOT NULL,
    announcement_available_at TEXT NOT NULL,
    effective_at TEXT,
    available_at_quality TEXT NOT NULL,
    attribution_quality TEXT NOT NULL,
    is_delisted INTEGER NOT NULL DEFAULT 0,
    revenue REAL,
    gross_profit REAL,
    operating_profit REAL,
    pre_tax_profit REAL,
    net_income REAL,
    operating_cf REAL,
    total_cf REAL,
    total_assets REAL,
    total_liabilities REAL,
    equity REAL,
    current_assets REAL,
    current_liabilities REAL,
    inventory REAL,
    receivables REAL,
    fixed_assets REAL,
    intangible_assets REAL,
    shares_outstanding REAL,
    gross_margin REAL,
    operating_margin REAL,
    net_margin REAL,
    roe REAL,
    roa REAL,
    current_ratio REAL,
    quick_ratio REAL,
    asset_liability_ratio REAL,
    revenue_per_share REAL,
    book_value_per_share REAL,
    eps REAL,
    bps REAL,
    ocfps REAL,
    rev_yoy REAL,
    np_yoy REAL,
    ttm_revenue REAL,
    ttm_net_income REAL,
    source_table_updated_at TEXT,
    last_value_change_at TEXT,
    revised_after_publish INTEGER NOT NULL DEFAULT 0,
    share_validation TEXT,
    share_basis TEXT,
    share_candidates_json TEXT,
    panel_version TEXT NOT NULL,
    built_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, report_period)
);

CREATE INDEX IF NOT EXISTS idx_financial_pit_panel_available_at
ON financial_pit_panel(available_at);

CREATE INDEX IF NOT EXISTS idx_financial_pit_panel_instrument_available
ON financial_pit_panel(instrument_id, available_at);

CREATE INDEX IF NOT EXISTS idx_financial_pit_panel_report_period
ON financial_pit_panel(report_period);
"""

_BASE_FACT_COLUMNS: Tuple[str, ...] = (
    "revenue",
    "gross_profit",
    "operating_profit",
    "pre_tax_profit",
    "net_income",
    "operating_cf",
    "total_cf",
    "total_assets",
    "total_liabilities",
    "equity",
    "current_assets",
    "current_liabilities",
    "inventory",
    "receivables",
    "fixed_assets",
    "intangible_assets",
    "shares_outstanding",
)

_RATIO_COLUMNS: Tuple[str, ...] = (
    "gross_margin",
    "operating_margin",
    "net_margin",
    "roe",
    "roa",
    "current_ratio",
    "quick_ratio",
    "asset_liability_ratio",
    "revenue_per_share",
    "book_value_per_share",
)

# Ratio columns whose contract unit is percent (doc section 6; AKShare
# yjbb alignment). financial_indicator_snapshots stores fractions, so the
# panel build multiplies these by 100. current_ratio/quick_ratio stay as
# multiples; *_per_share stay in yuan.
_PERCENT_RATIO_COLUMNS: Tuple[str, ...] = (
    "gross_margin",
    "operating_margin",
    "net_margin",
    "roe",
    "roa",
    "asset_liability_ratio",
)

_DELAY_GRACE_DAYS_DEFAULT = 90

_BULK_FIRST_PERIOD = "2023-12-31"

_CHANGE_LOG_DATASETS = ("financial_facts", "financial_numeric_facts")

_HIDDEN_ROW_SENTINEL = "9999-12-31"

_LONG_TABLE_EPS_FACT = "profit_sheet.basic_eps"

# Bounded registry of names seen under share_capital_amount that no anchor
# slot recognizes; tracked so unrecognized-source drift logs once instead of
# silently dropping anchors (see _classify_share_anchor_row). Capped to keep
# the module-level state finite (project rule: avoid unbounded globals).
_UNCLASSIFIED_SHARE_FACT_NAMES: set = set()
_UNCLASSIFIED_SHARE_FACT_NAMES_CAP = 128
_LONG_TABLE_SHARE_FACT = "share_capital_amount"

_SELECT_FACT_COLUMNS = """
    instrument_id, symbol, exchange, report_period, report_type,
    currency, publish_date, updated_at, lineage_json,
    revenue, gross_profit, operating_profit, pre_tax_profit,
    net_income, operating_cf, total_cf, total_assets,
    total_liabilities, equity, current_assets, current_liabilities,
    inventory, receivables, fixed_assets, intangible_assets,
    shares_outstanding
"""


# ---------------------------------------------------------------- helpers


def statutory_deadline(report_period: str) -> Optional[str]:
    """Statutory disclosure deadline (ISO date) for an ISO report period.

    Q1 -> 04-30, semi-annual -> 08-31, Q3 -> 10-31, annual -> 04-30 next year.
    Any announcement must happen no later than this date, so falling back to it
    never uses data earlier than reality (conservative direction).
    """
    text = str(report_period or "")[:10]
    try:
        parsed = date.fromisoformat(text)
    except ValueError:
        return None
    month_day = (parsed.month, parsed.day)
    if month_day == (3, 31):
        return f"{parsed.year:04d}-04-30"
    if month_day == (6, 30):
        return f"{parsed.year:04d}-08-31"
    if month_day == (9, 30):
        return f"{parsed.year:04d}-10-31"
    if month_day == (12, 31):
        return f"{parsed.year + 1:04d}-04-30"
    return None


def prior_year_same_period(report_period: str) -> Optional[str]:
    """Same month-day one year earlier, as an ISO report period."""
    text = str(report_period or "")[:10]
    try:
        parsed = date.fromisoformat(text)
    except ValueError:
        return None
    return f"{parsed.year - 1:04d}-{parsed.month:02d}-{parsed.day:02d}"


def _to_iso_date(value: Any) -> Optional[str]:
    """Normalize a date/datetime-ish value to an ISO date string."""
    if value is None:
        return None
    text = str(value).strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10]).isoformat()
    except ValueError:
        return None


def _to_yyyymmdd(value: Optional[str]) -> Optional[str]:
    """ISO date (or datetime) text -> YYYYMMDD for the API layer."""
    if value is None:
        return None
    text = str(value)[:10].replace("-", "")
    return text if len(text) == 8 and text.isdigit() else None


def _from_yyyymmdd(value: Optional[str], *, field: str = "date") -> str:
    """YYYYMMDD (or ISO) query parameter -> ISO date text; raises on bad input."""
    if value is None:
        raise ValueError(f"{field} is required")
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    try:
        return date.fromisoformat(text[:10]).isoformat()
    except ValueError as exc:
        raise ValueError(f"{field} must be YYYYMMDD or YYYY-MM-DD: {value!r}") from exc


def _shift_iso_date(iso_text: str, days: int) -> str:
    return (
        date.fromisoformat(iso_text[:10]) + timedelta(days=days)
    ).isoformat()


def _period_lag(later_period: str, earlier_period: str) -> Optional[int]:
    """Quarter distance between two ISO report periods; None when malformed."""
    try:
        later = date.fromisoformat(str(later_period)[:10])
        earlier = date.fromisoformat(str(earlier_period)[:10])
    except ValueError:
        return None
    return (later.year - earlier.year) * 4 + (later.month - earlier.month) // 3


# ------------------------------------------------------------------ store


def _file_identity(path: Path) -> tuple[int, int] | None:
    try:
        st = path.stat()
    except FileNotFoundError:
        return None
    return st.st_dev, st.st_ino


def _data_version(connection: sqlite3.Connection) -> int:
    return connection.execute("PRAGMA data_version").fetchone()[0]


@dataclass
class _SourceRead:
    connection: sqlite3.Connection | None
    identity: tuple[int, int] | None
    version: int | None


@dataclass
class _PairInputs:
    handles: ExitStack
    timeout: float = 30
    strict_external: bool = False
    sources: dict[Path, _SourceRead] = field(default_factory=dict)
    trading_days: dict[str, list[str]] | None = None
    valuation_series: dict[str, list[tuple[str, float]] | None] = field(default_factory=dict)
    siblings: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)

    def open_source(self, path: str) -> sqlite3.Connection | None:
        # Compare data_version only on the connection that read the input.
        file = Path(path).absolute()
        if file not in self.sources:
            identity = _file_identity(file)
            connection = None
            version = None
            if identity is not None:
                connection = self.handles.enter_context(closing(sqlite3.connect(
                    f"{file.as_uri()}?mode=ro", uri=True, timeout=self.timeout,
                )))
                version = _data_version(connection)
            self.sources[file] = _SourceRead(connection, identity, version)
        return self.sources[file].connection

    def sources_current(self) -> bool:
        return all(
            _file_identity(path) == source.identity
            and (source.connection is None or _data_version(source.connection) == source.version)
            for path, source in self.sources.items()
        )

    def reserve_external_writers(self, reservations: ExitStack, financial_path: Path) -> None:
        """Fence SQLite commits, not out-of-band filesystem replacement."""
        paths = set()
        for path in self.sources:
            canonical = path.resolve(strict=True)
            if canonical.stat().st_nlink != 1:
                # SQLite WAL/journal names depend on the filename, not the
                # inode. A hard-link alias is not a proven writer fence.
                raise RuntimeError(f"cannot fence hard-linked PIT source: {path}")
            if canonical != financial_path:
                paths.add(canonical)
        for path in sorted(paths):
            reservation = reservations.enter_context(closing(sqlite3.connect(
                f"{path.as_uri()}?mode=rw", uri=True, timeout=0,
            )))
            # No rows are written or committed on these handles. Closing the
            # transaction releases the lock, including on partial acquisition.
            reservation.execute("BEGIN IMMEDIATE")
        if not self.sources_current():
            raise RuntimeError("external inputs changed during PIT preparation")

    def discard_external_cache(self) -> None:
        self.handles.close()
        self.sources.clear()
        self.trading_days = None
        self.valuation_series.clear()


class FinancialPitPanelStore:
    """Single write owner of the ``financial_pit_panel`` table."""

    def __init__(
        self,
        financials_db_path: str,
        quotes_db_path: Optional[str] = None,
        valuation_db_path: Optional[str] = None,
        *,
        delay_grace_days: int = _DELAY_GRACE_DAYS_DEFAULT,
    ) -> None:
        self.db_path = str(financials_db_path)
        self.quotes_db_path = str(quotes_db_path) if quotes_db_path else None
        self.valuation_db_path = str(valuation_db_path) if valuation_db_path else None
        self.delay_grace_days = int(delay_grace_days)

    # ------------------------------------------------------------------ base

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.db_path, timeout=60)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=60000")
        return connection

    _ANNOTATION_COLUMNS: Tuple[Tuple[str, str], ...] = (
        ("share_validation", "TEXT"),
        ("share_basis", "TEXT"),
        ("share_candidates_json", "TEXT"),
    )

    def initialize(self, *, busy_timeout_ms: Optional[int] = None) -> None:
        with closing(self.connect()) as connection:
            if busy_timeout_ms is not None:
                connection.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
            connection.executescript(FINANCIAL_PIT_PANEL_SCHEMA_SQL)
            existing = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(financial_pit_panel)"
                ).fetchall()
            }
            for column, ctype in self._ANNOTATION_COLUMNS:
                if column not in existing:
                    connection.execute(
                        f"ALTER TABLE financial_pit_panel ADD COLUMN {column} {ctype}"
                    )

    # ------------------------------------------------------- source reading

    def _load_indicator_rows(
        self, connection: sqlite3.Connection
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        ratio_columns = ", ".join(_RATIO_COLUMNS)
        rows = connection.execute(
            f"""
            SELECT instrument_id, report_period, {ratio_columns}
            FROM financial_indicator_snapshots
            """
        ).fetchall()
        return {
            (row["instrument_id"], str(row["report_period"])[:10]): dict(row)
            for row in rows
        }

    def _load_disclosure_events(
        self, connection: sqlite3.Connection
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        rows = connection.execute(
            """
            SELECT instrument_id, report_period, announcement_time,
                   classification, selection_reasons_json
            FROM financial_disclosure_event_state
            WHERE announcement_time IS NOT NULL AND announcement_time != ''
            """
        ).fetchall()
        events: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for row in rows:
            key = (row["instrument_id"], str(row["report_period"])[:10])
            reasons_text = str(row["selection_reasons_json"] or "")
            classification = str(row["classification"] or "")
            delayed = "delayed" in (classification + reasons_text).lower()
            candidate = {
                "announcement_date": _to_iso_date(row["announcement_time"]),
                "delayed": delayed,
            }
            existing = events.get(key)
            if (
                existing is None
                or (candidate["announcement_date"] or "") > (existing["announcement_date"] or "")
                or (candidate["delayed"] and not existing["delayed"])
            ):
                events[key] = candidate
        return events

    def _load_substantive_changes(
        self, connection: sqlite3.Connection
    ) -> Dict[Tuple[str, str], str]:
        placeholders = ",".join("?" for _ in _CHANGE_LOG_DATASETS)
        rows = connection.execute(
            f"""
            SELECT instrument_id, period, MAX(changed_at) AS last_changed_at
            FROM data_change_log
            WHERE domain = 'financial'
              AND dataset IN ({placeholders})
              AND old_hash IS NOT NULL
              AND old_hash != new_hash
              AND instrument_id IS NOT NULL AND instrument_id != ''
              AND period IS NOT NULL AND period != ''
            GROUP BY instrument_id, period
            """,
            _CHANGE_LOG_DATASETS,
        ).fetchall()
        result: Dict[Tuple[str, str], str] = {}
        for row in rows:
            changed_at = _to_iso_date(row["last_changed_at"])
            if changed_at:
                result[(row["instrument_id"], str(row["period"])[:10])] = changed_at
        return result

    @staticmethod
    def _classify_share_anchor_row(
        canonical: str, fact_name: str, value: float
    ) -> Optional[Tuple[str, float]]:
        """Map one numeric fact onto a share-anchor slot, or None.

        Single classification authority for both the full-build and the
        single-pair loaders so the two paths cannot drift:
          sos  - shares_outstanding canonical (share count)
          ths  - THS share-capital fact (share count; quarantined rows sit
                 under share_capital_suspect and never reach here)
          pic  - sina/cninfo paid-in-capital fact (CNY amount, validator only)
        """
        if value is None:
            return None
        if canonical == "shares_outstanding":
            return ("sos", value) if value > 0 else None
        if canonical != "share_capital_amount":
            return None
        if fact_name == "equity":
            return ("ths", value) if value > 0 else None
        if fact_name.startswith("实收资本"):
            return ("pic", value) if value > 0 else None
        if (
            canonical == "share_capital_amount"
            and fact_name not in _UNCLASSIFIED_SHARE_FACT_NAMES
            and len(_UNCLASSIFIED_SHARE_FACT_NAMES)
            < _UNCLASSIFIED_SHARE_FACT_NAMES_CAP
        ):
            # The failure mode of the fact-name-based classification is
            # silent anchor absence when a new source uses an unseen field
            # name; make that drift observable instead of silent.
            _UNCLASSIFIED_SHARE_FACT_NAMES.add(fact_name)
            logger.warning(
                "financial_pit_panel: share_capital_amount fact with "
                "unrecognized fact_name %r excluded from anchor assembly; "
                "extend _classify_share_anchor_row or stamp canonical_unit "
                "via mapping v6+ (logged once per name)",
                fact_name,
            )
        return None

    def _load_share_anchor_facts(
        self, connection: sqlite3.Connection
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Share-related anchors from the long table, keyed by (instrument, period).

        ths  : THS share-count fact (canonical share_capital_amount, fact_name
               'equity'); rows quarantined to share_capital_suspect are
               naturally excluded.
        pic  : paid-in-capital fact (same canonical, fact_name starting
               实收资本) - a CNY amount usable only as a validator.
        reported_eps: cumulative reported basic EPS for the EPS-implied anchor.
        Rows are read newest-first so the first value per (period, family) is
        the deterministic latest.
        """
        anchors: Dict[Tuple[str, str], Dict[str, Any]] = {}
        instrument_ids = [
            row[0]
            for row in connection.execute(
                "SELECT DISTINCT instrument_id FROM financial_facts"
            ).fetchall()
        ]
        for instrument_id in instrument_ids:
            rows = connection.execute(
                """
                SELECT report_period, fact_name, canonical_fact_name, fact_value
                FROM financial_numeric_facts_hot
                WHERE instrument_id = ?
                  AND (
                        COALESCE(canonical_fact_name, fact_name) = 'share_capital_amount'
                     OR COALESCE(canonical_fact_name, fact_name) = 'shares_outstanding'
                     OR COALESCE(canonical_fact_name, fact_name) = ?
                  )
                  AND fact_value IS NOT NULL
                ORDER BY updated_at DESC, rowid DESC
                """,
                (instrument_id, _LONG_TABLE_EPS_FACT),
            ).fetchall()
            for row in rows:
                key = (instrument_id, str(row["report_period"])[:10])
                entry = anchors.setdefault(key, {})
                canonical = row["canonical_fact_name"] or row["fact_name"]
                value = float(row["fact_value"])
                if canonical == _LONG_TABLE_EPS_FACT:
                    entry.setdefault("reported_eps", value)
                    continue
                classified = FinancialPitPanelStore._classify_share_anchor_row(
                    canonical, row["fact_name"], value
                )
                if classified:
                    entry.setdefault(classified[0], classified[1])
        return anchors

    def _load_valuation_shares(
        self, instrument_ids: Sequence[str], *, inputs: _PairInputs | None = None,
    ) -> Dict[str, List[Tuple[str, float]]]:
        """Implied total shares (market_cap / close_price) per instrument.

        This is the same denominator eastmoney uses for its per-share net
        asset values, so preferring it aligns bps/ocfps with the AKShare
        dual-source contract. ``share_capital_amount`` facts carry mixed
        semantics across sources (some map an equity item into the canonical
        name, e.g. 600398.SH) and must pass a consistency check against this
        series before use.
        """
        shares: Dict[str, List[Tuple[str, float]]] = {}
        if not self.valuation_db_path or not instrument_ids:
            return shares
        ids = list(instrument_ids)
        try:
            with self._external_read(self.valuation_db_path, inputs) as connection:
                if connection is None:
                    return shares
                for start in range(0, len(ids), 500):
                    chunk = ids[start : start + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    rows = connection.execute(
                        f"""
                        SELECT instrument_id, as_of_date, market_cap, close_price
                        FROM valuation_history
                        WHERE instrument_id IN ({placeholders})
                          AND market_cap IS NOT NULL AND market_cap > 0
                          AND close_price IS NOT NULL AND close_price > 0
                        ORDER BY instrument_id, as_of_date
                        """,
                        chunk,
                    ).fetchall()
                    for instrument_id, as_of_date, market_cap, close_price in rows:
                        shares.setdefault(instrument_id, []).append(
                            (str(as_of_date)[:10], float(market_cap) / float(close_price))
                        )
        except sqlite3.Error as exc:
            if inputs is not None and inputs.strict_external and not str(exc).startswith("no such table:"):
                raise
            logger.warning(
                "financial_pit_panel: valuation shares unavailable (%s); "
                "falling back to share_capital_amount facts",
                exc,
            )
        return shares

    def _load_trading_days(self, *, inputs: _PairInputs | None = None) -> Dict[str, List[str]]:
        """Trading-day lists per exchange for effective-date derivation."""
        trading: Dict[str, List[str]] = {}
        if not self.quotes_db_path:
            return trading
        try:
            with self._external_read(self.quotes_db_path, inputs) as connection:
                if connection is None:
                    return trading
                rows = connection.execute(
                    """
                    SELECT exchange, date
                    FROM trading_calendar
                    WHERE is_trading_day = 1
                    ORDER BY exchange, date
                    """
                ).fetchall()
        except sqlite3.Error as exc:
            if inputs is not None and inputs.strict_external and not str(exc).startswith("no such table:"):
                raise
            logger.warning(
                "financial_pit_panel: trading calendar unavailable (%s); "
                "effective_at will be null",
                exc,
            )
            return trading
        for exchange, calendar_date in rows:
            iso_day = _to_iso_date(calendar_date)
            if iso_day:
                trading.setdefault(str(exchange), []).append(iso_day)
        return trading

    @staticmethod
    def _external_read(path: str, inputs: _PairInputs | None):
        if inputs is not None:
            return nullcontext(inputs.open_source(path))
        return closing(sqlite3.connect(f"{Path(path).absolute().as_uri()}?mode=ro", uri=True, timeout=30))

    @staticmethod
    def _next_trading_day(
        trading_days: Sequence[str], after_iso: str
    ) -> Optional[str]:
        """First trading day strictly after ``after_iso``; None beyond horizon."""
        index = bisect.bisect_right(trading_days, after_iso)
        if index >= len(trading_days):
            return None
        return trading_days[index]

    # ---------------------------------------------------------- derivation

    @staticmethod
    def _attribution_quality(lineage_json: Any, row: Dict[str, Any]) -> str:
        """parent / mixed / unverified from recorded lineage semantics.

        Rows without values inherit the parent contract default (nothing to
        flag); valued rows with missing semantics stay ``unverified`` rather
        than being nulled (dropping them would punch holes in the cross-section).
        """
        try:
            lineage = json.loads(lineage_json) if lineage_json else {}
        except (TypeError, json.JSONDecodeError):
            lineage = {}
        matches = lineage.get("core_fact_alias_matches") or {}
        net_income_semantic = (matches.get("net_income") or {}).get("alias_semantic")
        equity_semantic = (matches.get("equity") or {}).get("alias_semantic")
        has_values = row.get("net_income") is not None or row.get("equity") is not None
        if not has_values:
            return "parent"
        unmarked = False
        mixed = False
        if row.get("net_income") is not None:
            if net_income_semantic is None:
                unmarked = True
            elif net_income_semantic != "parent_attributable_net_profit":
                mixed = True
        if row.get("equity") is not None:
            if equity_semantic is None:
                unmarked = True
            elif equity_semantic != "parent_attributable_equity":
                mixed = True
        if mixed:
            return "mixed"
        if unmarked:
            return "unverified"
        return "parent"

    def derive_availability(
        self,
        *,
        publish_date: Any,
        report_period: str,
        disclosure_event: Optional[Dict[str, Any]],
    ) -> Tuple[str, str]:
        """Availability chain; returns (iso_date, quality).

        A delay-classified event's ``announcement_time`` is the date the delay
        was *announced*, not the date the financials were published, so such
        events never yield ``exact_event``; they yield
        ``delayed_estimate = max(statutory deadline, delay notice + grace)``.
        """
        exact = _to_iso_date(publish_date)
        if exact:
            return exact, "exact"
        deadline = statutory_deadline(report_period)
        if disclosure_event and disclosure_event.get("delayed"):
            event_date = disclosure_event.get("announcement_date")
            estimate = max(
                deadline or "", _shift_iso_date(event_date, self.delay_grace_days)
            ) if event_date else deadline
            if estimate:
                return estimate, "delayed_estimate"
        if disclosure_event and disclosure_event.get("announcement_date"):
            return disclosure_event["announcement_date"], "exact_event"
        if deadline:
            return deadline, "statutory_deadline"
        # Unknown period shape: hide the row rather than guess (conservative).
        return _HIDDEN_ROW_SENTINEL, "statutory_deadline"

    def build_row(
        self,
        row: Dict[str, Any],
        *,
        disclosure_event: Optional[Dict[str, Any]],
        last_change_at: Optional[str],
        panel_version: str,
        built_at: str,
    ) -> Dict[str, Any]:
        report_period = str(row["report_period"])[:10]
        announcement_available_at, quality = self.derive_availability(
            publish_date=row.get("publish_date"),
            report_period=report_period,
            disclosure_event=disclosure_event,
        )
        available_at = announcement_available_at
        revised = 0
        if (
            last_change_at
            and announcement_available_at != _HIDDEN_ROW_SENTINEL
            and last_change_at > announcement_available_at
        ):
            available_at = last_change_at
            revised = 1
        panel_row: Dict[str, Any] = {
            "instrument_id": row["instrument_id"],
            "symbol": row.get("symbol"),
            "exchange": row.get("exchange"),
            "report_period": report_period,
            "report_type": row.get("report_type"),
            "fiscal_year": int(report_period[:4]) if report_period[:4].isdigit() else None,
            "fiscal_quarter": {"03": 1, "06": 2, "09": 3, "12": 4}.get(report_period[5:7]),
            "currency": row.get("currency") or "CNY",
            "available_at": available_at,
            "announcement_available_at": announcement_available_at,
            "effective_at": None,
            "available_at_quality": quality,
            "attribution_quality": self._attribution_quality(
                row.get("lineage_json"), row
            ),
            "is_delisted": 0,
            "last_value_change_at": last_change_at if revised else None,
            "revised_after_publish": revised,
            "source_table_updated_at": _to_iso_date(row.get("updated_at")),
            "panel_version": panel_version,
            "built_at": built_at,
        }
        # Base facts carry straight through; percent-semantic ratios are
        # rescaled to percent (source stores fractions); derived columns are
        # layered on by _apply_derivations afterwards.
        for column in _BASE_FACT_COLUMNS:
            panel_row[column] = row.get(column)
        for column in _RATIO_COLUMNS:
            value = row.get(column)
            if value is not None and column in _PERCENT_RATIO_COLUMNS:
                value = float(value) * 100.0
            panel_row[column] = value
        return panel_row

    # Cross-validation bands (design D1): period-end share-count anchors agree
    # within +/-5%; the EPS-implied weighted anchor gets +/-15% (measured
    # cluster 0.98-1.02 supports the wider band).
    _SC_BAND = 0.05
    _EPS_BAND = 0.15
    # A paid-in-capital (CNY) fact beyond this band from an adopted value is a
    # unit mismatch (par != 1); beyond it while being the de facto validator
    # (<2 share-count anchors) escalates to discrepancy.
    _PIC_BAND = 0.05
    _EPS_SKIP_ABS_NI = 1.0
    _EPS_SKIP_ABS_EPS = 0.005

    @staticmethod
    def _assemble_share_denominator(
        *,
        instrument_id: str,
        period: str,
        anchor_entry: Optional[Dict[str, Any]],
        net_income: Optional[float],
        revenue: Optional[float],
        valuation_series: Optional[Sequence[Tuple[str, float]]],
    ) -> Tuple[Optional[float], str, str, Optional[Dict[str, Any]]]:
        """Four-anchor cross-validated denominator (design D1, layered).

        Returns (shares, validation, basis, candidates) where validation is
        consensus / discrepancy / single_source / null.
        """
        entry = anchor_entry or {}
        candidates: Dict[str, Any] = {}

        def _add(name: str, value: Any, note: Optional[str] = None) -> None:
            item: Dict[str, Any] = {"value": value}
            if note:
                item["note"] = note
            candidates[name] = item

        # 1) assemble available share-count anchors (positive values only)
        sc: List[Tuple[int, str, float]] = []
        sos = entry.get("sos")
        if sos:
            sc.append((0, "shares_outstanding", sos))
            _add("shares_outstanding", sos)
        else:
            _add("shares_outstanding", None, note="absent")
        ths = entry.get("ths")
        if ths:
            sc.append((1, "ths_share_capital", ths))
            _add("ths_share_capital", ths)
        else:
            _add("ths_share_capital", None, note="absent")
        val = None
        if valuation_series:
            window_end = _shift_iso_date(period, 45)
            in_window = [
                v for d, v in valuation_series if period < d <= window_end
            ]
            val = in_window[0] if in_window else None
        if val:
            sc.append((2, "valuation_implied", val))
            _add("valuation_implied", round(val, 4))
        else:
            _add("valuation_implied", None, note="absent")
        eps_implied = None
        reported_eps = entry.get("reported_eps")
        # Weighted-anchor stability guard (design risk table): skip when
        # either operand is near zero, or when profit is a negligible
        # fraction of revenue (micro margins amplify the net/eps division).
        revenue_floor_ok = True
        if revenue:
            revenue_floor_ok = abs(net_income or 0.0) >= 0.005 * abs(revenue)
        if (
            reported_eps
            and net_income is not None
            and abs(net_income) >= FinancialPitPanelStore._EPS_SKIP_ABS_NI
            and abs(reported_eps) >= FinancialPitPanelStore._EPS_SKIP_ABS_EPS
            and revenue_floor_ok
        ):
            eps_implied = net_income / reported_eps
        if eps_implied:
            sc.append((3, "eps_implied", eps_implied))
            _add("eps_implied", round(eps_implied, 4))
        else:
            skip_note = "skipped_near_zero_net_income_or_eps"
            _add("eps_implied", None, note=skip_note)
        pic = entry.get("pic")
        if pic:
            _add("paid_in_capital_cny", pic)

        if not sc:
            if pic:
                return (
                    pic,
                    "single_source",
                    "paid_in_capital_cny_par_assumption",
                    {"anchors": candidates},
                )
            return None, "null", None, {"anchors": candidates}

        # 2) adopt by preference; validate remaining anchors vs V.
        # Period-end anchors (sos/ths/valuation) are status voters. The EPS
        # anchor is weighted-average and drifts from period-end counts by
        # construction (measured median 21%), so its lone dissent is an
        # advisory note, mirroring the paid-in-capital layered rule; it
        # escalates only when corroborating a dissenting period-end anchor
        # or serving as de facto validator (<2 period-end anchors).
        sc.sort(key=lambda item: item[0])
        _, basis, shares = sc[0]
        dissenting: List[str] = []
        eps_note: Optional[str] = None
        period_end_count = sum(
            1 for _, name, _ in sc if name != "eps_implied"
        )
        for _, name, value in sc[1:]:
            band = (
                FinancialPitPanelStore._EPS_BAND
                if name == "eps_implied"
                else FinancialPitPanelStore._SC_BAND
            )
            if abs(value / shares - 1.0) <= band:
                continue
            if name == "eps_implied":
                if dissenting or period_end_count < 2:
                    dissenting.append(name)
                    eps_note = "eps_dissent_escalated"
                else:
                    eps_note = "eps_weighted_drift_advisory"
            else:
                dissenting.append(name)
        if eps_note:
            candidates["eps_anchor_note"] = eps_note

        # 3) paid-in-capital validator (layered; never adopted when any
        #    share-count anchor exists)
        pic_note = None
        if pic:
            if abs(pic / shares - 1.0) <= FinancialPitPanelStore._PIC_BAND:
                pic_note = "corroborated_by_paid_in_capital"
            else:
                if len(sc) >= 2 and not dissenting:
                    pic_note = "unit_mismatch_likely_non_unit_par"
                elif len(dissenting) == 1 and abs(
                    pic / candidates[dissenting[0]]["value"] - 1.0
                ) <= FinancialPitPanelStore._PIC_BAND:
                    pic_note = "corroborates_dissenting_anchor"
                    dissenting.append("paid_in_capital_cny_unit_consistent_with_dissent")
                elif len(sc) < 2:
                    dissenting.append("paid_in_capital_cny")
                    pic_note = "de_facto_validator_disagreement"
                else:
                    pic_note = "unit_mismatch_likely_non_unit_par"

        if dissenting:
            validation = "discrepancy"
        elif len(sc) >= 2:
            # any two anchors agreeing (including the weighted EPS anchor
            # corroborating a period-end one) is a consensus
            validation = "consensus"
        else:
            validation = "single_source"
        if pic_note:
            candidates["paid_in_capital_note"] = pic_note
        candidates["adopted"] = {"basis": basis, "value": shares}
        return shares, validation, basis, {"anchors": candidates}

    @staticmethod
    def _apply_derivations(
        panel_row: Dict[str, Any],
        source_row: Dict[str, Any],
        sibling_periods: Dict[str, Dict[str, Any]],
        share_entry: Optional[Dict[str, Any]],
        valuation_series: Optional[Sequence[Tuple[str, float]]] = None,
    ) -> None:
        """Compute eps/bps/ocfps and YoY/TTM in place (null outside boundaries)."""
        period = panel_row["report_period"]
        shares, share_validation, share_basis, share_candidates = (
            FinancialPitPanelStore._assemble_share_denominator(
                instrument_id=panel_row["instrument_id"],
                period=period,
                anchor_entry=share_entry,
                net_income=source_row.get("net_income"),
                revenue=source_row.get("revenue"),
                valuation_series=valuation_series,
            )
        )
        panel_row["share_validation"] = share_validation
        panel_row["share_basis"] = share_basis
        panel_row["share_candidates_json"] = (
            json.dumps(share_candidates, ensure_ascii=False)
            if share_candidates
            else None
        )
        net_income = source_row.get("net_income")
        equity = source_row.get("equity")
        operating_cf = source_row.get("operating_cf")
        revenue = source_row.get("revenue")

        reported_eps = share_entry.get("reported_eps") if share_entry else None
        if reported_eps is not None:
            panel_row["eps"] = reported_eps
        elif shares and net_income is not None:
            panel_row["eps"] = net_income / shares
        else:
            panel_row["eps"] = None
        panel_row["bps"] = equity / shares if (shares and equity is not None) else None
        panel_row["ocfps"] = (
            operating_cf / shares if (shares and operating_cf is not None) else None
        )
        # Keep the resolved denominator visible for diagnostics; null stays null.
        panel_row["shares_outstanding"] = shares

        prior_key = prior_year_same_period(period)
        prior_row = sibling_periods.get(prior_key) if prior_key else None
        annual_key = f"{int(period[:4]) - 1:04d}-12-31"
        annual_row = sibling_periods.get(annual_key)

        if prior_row is not None and prior_row.get("revenue") not in (None, 0) and revenue is not None:
            panel_row["rev_yoy"] = (revenue / prior_row["revenue"] - 1.0) * 100.0
        else:
            panel_row["rev_yoy"] = None
        if prior_row is not None and prior_row.get("net_income") not in (None, 0) and net_income is not None:
            panel_row["np_yoy"] = (net_income / prior_row["net_income"] - 1.0) * 100.0
        else:
            panel_row["np_yoy"] = None

        panel_row["ttm_revenue"] = None
        panel_row["ttm_net_income"] = None
        if prior_row is not None and annual_row is not None:
            prior_cum_revenue = prior_row.get("revenue")
            prior_annual_revenue = annual_row.get("revenue")
            if None not in (revenue, prior_cum_revenue, prior_annual_revenue):
                panel_row["ttm_revenue"] = revenue + prior_annual_revenue - prior_cum_revenue
            prior_cum_ni = prior_row.get("net_income")
            prior_annual_ni = annual_row.get("net_income")
            if None not in (net_income, prior_cum_ni, prior_annual_ni):
                panel_row["ttm_net_income"] = net_income + prior_annual_ni - prior_cum_ni

    def _derive_all_rows(
        self,
        fact_rows: Sequence[sqlite3.Row],
        indicator_rows: Dict[Tuple[str, str], Dict[str, Any]],
        disclosure_events: Dict[Tuple[str, str], Dict[str, Any]],
        substantive_changes: Dict[Tuple[str, str], str],
        share_anchor_facts: Dict[Tuple[str, str], Dict[str, Any]],
        trading_days: Dict[str, List[str]],
        panel_version: str,
        built_at: str,
        valuation_shares: Optional[Dict[str, List[Tuple[str, float]]]] = None,
    ) -> List[Dict[str, Any]]:
        by_instrument: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for row in fact_rows:
            item = dict(row)
            period = str(item["report_period"])[:10]
            item.update(indicator_rows.get((item["instrument_id"], period), {}))
            by_instrument.setdefault(item["instrument_id"], {})[period] = item

        panel_rows: List[Dict[str, Any]] = []
        for instrument_id, periods in by_instrument.items():
            for period, row in periods.items():
                event = disclosure_events.get((instrument_id, period))
                last_change = substantive_changes.get((instrument_id, period))
                base = self.build_row(
                    row,
                    disclosure_event=event,
                    last_change_at=last_change,
                    panel_version=panel_version,
                    built_at=built_at,
                )
                exchange = str(base.get("exchange") or "SSE")
                base["effective_at"] = self._next_trading_day(
                    trading_days.get(exchange, trading_days.get("SSE", [])),
                    base["available_at"],
                )
                self._apply_derivations(
                    base,
                    row,
                    periods,
                    share_anchor_facts.get((instrument_id, period)),
                    (valuation_shares or {}).get(instrument_id),
                )
                panel_rows.append(base)
        return panel_rows

    # -------------------------------------------------------------- build

    def build_full(self, panel_version: str = "v1") -> Dict[str, Any]:
        """Rebuild the whole panel from source tables (idempotent per version)."""
        built_at = get_shanghai_time().isoformat()
        logger.info("financial_pit_panel: full build started (version=%s)", panel_version)
        with closing(self.connect()) as connection, ExitStack() as handles:
            inputs = _PairInputs(handles)
            source_version = _data_version(connection)
            indicator_rows = self._load_indicator_rows(connection)
            disclosure_events = self._load_disclosure_events(connection)
            logger.info(
                "financial_pit_panel: scanning data_change_log for substantive changes"
            )
            substantive_changes = self._load_substantive_changes(connection)
            logger.info(
                "financial_pit_panel: change index loaded (%d keys)",
                len(substantive_changes),
            )
            share_anchor_facts = self._load_share_anchor_facts(connection)
            fact_rows = connection.execute(
                f"SELECT {_SELECT_FACT_COLUMNS} FROM financial_facts"
            ).fetchall()
            trading_days = self._load_trading_days(inputs=inputs)
            instrument_ids = sorted({row["instrument_id"] for row in fact_rows})
            logger.info(
                "financial_pit_panel: loading valuation-implied share counts "
                "for %d instruments", len(instrument_ids),
            )
            valuation_shares = self._load_valuation_shares(instrument_ids, inputs=inputs)
            panel_rows = self._derive_all_rows(
                fact_rows,
                indicator_rows,
                disclosure_events,
                substantive_changes,
                share_anchor_facts,
                trading_days,
                panel_version,
                built_at,
                valuation_shares,
            )
            connection.execute("BEGIN IMMEDIATE")
            if _data_version(connection) != source_version or not inputs.sources_current():
                raise RuntimeError("financial inputs changed during full PIT build; retry the rebuild")
            connection.execute("DELETE FROM financial_pit_panel")
            self._insert_rows(connection, panel_rows)
            if not inputs.sources_current():
                raise RuntimeError("external inputs changed during full PIT build; retry the rebuild")
            connection.execute("COMMIT")
        stats = {
            "rows": len(panel_rows),
            "instruments": len({row["instrument_id"] for row in panel_rows}),
            "panel_version": panel_version,
            "built_at": built_at,
        }
        logger.info("financial_pit_panel: full build complete: %s", stats)
        return stats

    def refresh_pairs(
        self,
        pairs: Iterable[Tuple[str, str]],
        panel_version: str = "v1",
    ) -> Dict[str, Any]:
        """Recompute specific (instrument_id, report_period) rows in place."""
        built_at = get_shanghai_time().isoformat()
        normalized: List[Tuple[str, str]] = []
        seen = set()
        for instrument_id, report_period in pairs:
            period = str(report_period)[:10]
            key = (str(instrument_id), period)
            if len(period) == 10 and key not in seen:
                seen.add(key)
                normalized.append(key)
        if not normalized:
            return {"refreshed": 0}
        refreshed = 0
        with closing(self.connect()) as connection, ExitStack() as handles:
            inputs = _PairInputs(handles)
            for index, pair in enumerate(normalized):
                if index == 0:
                    source_version = _data_version(connection)
                row = self._prepare_pair(connection, pair, inputs, panel_version, built_at)
                if index == 0:
                    # Preserve this caller's one transaction per refresh. The
                    # first derivation ran before SQLite took the write lock;
                    # repeat it only if a competing commit invalidated it.
                    connection.execute("BEGIN IMMEDIATE")
                    if _data_version(connection) != source_version or not inputs.sources_current():
                        inputs.siblings.clear()
                        inputs.discard_external_cache()
                        built_at = get_shanghai_time().isoformat()
                        row = self._prepare_pair(connection, pair, inputs, panel_version, built_at)
                self._write_pair(connection, pair, row)
                refreshed += row is not None
            if not inputs.sources_current():
                raise RuntimeError("external inputs changed during PIT refresh; retry the refresh")
            connection.commit()
        return {"refreshed": refreshed, "built_at": built_at}

    async def refresh_disclosure_batch(
        self, dirty: DisclosurePitDirty, generations: dict[Pair, int]
    ) -> None:
        """Share inputs but publish each pair independently under its intent fence."""
        if dirty.db_path != Path(self.db_path).resolve():
            raise ValueError("PIT recovery queue does not match the panel database")
        with closing(self.connect()) as connection, ExitStack() as handles:
            inputs = _PairInputs(handles, timeout=0, strict_external=True)
            # Don't hold the sidecar lock through SQLite's usual 60s busy wait.
            # FULL flushes the business WAL before the separate durable ack.
            connection.execute("PRAGMA busy_timeout=0")
            connection.execute("PRAGMA synchronous=FULL")
            previous_version = None
            for pair, generation in generations.items():
                await asyncio.sleep(0)
                try:
                    version = _data_version(connection)
                    if version != previous_version:
                        inputs.siblings.clear()
                    previous_version = version
                    if not inputs.sources_current():
                        inputs.discard_external_cache()
                    row = self._prepare_pair(
                        connection, pair, inputs, "v1", get_shanghai_time().isoformat(),
                    )
                    # Keep source reservations through both the panel commit
                    # and the sidecar ack. Financial/same-file inputs are
                    # protected through the panel commit by its own writer.
                    with ExitStack() as reservations, dirty.publish(pair, generation, wait=0) as current:
                        if not current:
                            continue
                        # Lock before verifying the read version. Another PIT
                        # caller or source writer may have committed meanwhile.
                        with connection:
                            connection.execute("BEGIN IMMEDIATE")
                            if _data_version(connection) != version:
                                raise RuntimeError("financial inputs changed during PIT preparation")
                            if row is not None:
                                inputs.reserve_external_writers(reservations, dirty.db_path)
                            self._write_pair(connection, pair, row)
                except Exception as exc:
                    logger.warning("financial_pit_panel: disclosure pair %s remains pending: %s", pair, exc)
                    try:
                        dirty.defer(pair, generation)
                    except Exception:
                        logger.exception("financial_pit_panel: could not rotate pending pair %s", pair)

    def _prepare_pair(
        self, connection: sqlite3.Connection, pair: Pair, inputs: _PairInputs,
        panel_version: str, built_at: str,
    ) -> dict[str, Any] | None:
        instrument_id, period = pair
        row = connection.execute(
            f"""
            SELECT {_SELECT_FACT_COLUMNS}
            FROM financial_facts
            WHERE instrument_id = ? AND report_period = ?
            """,
            (instrument_id, period),
        ).fetchone()
        if row is None:
            return None
        if inputs.trading_days is None:
            inputs.trading_days = self._load_trading_days(inputs=inputs)
        if instrument_id not in inputs.valuation_series:
            inputs.valuation_series[instrument_id] = self._load_valuation_shares(
                [instrument_id], inputs=inputs,
            ).get(instrument_id)
        item = dict(row)
        indicator = connection.execute(
            f"""
            SELECT {', '.join(_RATIO_COLUMNS)}
            FROM financial_indicator_snapshots
            WHERE instrument_id = ? AND report_period = ?
            """,
            (instrument_id, period),
        ).fetchone()
        if indicator is not None:
            item.update(dict(indicator))
        event = self._load_single_event(connection, instrument_id, period)
        last_change = self._load_single_change(connection, instrument_id, period)
        base = self.build_row(
            item,
            disclosure_event=event,
            last_change_at=last_change,
            panel_version=panel_version,
            built_at=built_at,
        )
        exchange = str(base.get("exchange") or "SSE")
        base["effective_at"] = self._next_trading_day(
            inputs.trading_days.get(exchange, inputs.trading_days.get("SSE", [])),
            base["available_at"],
        )
        if instrument_id not in inputs.siblings:
            inputs.siblings[instrument_id] = self._load_sibling_periods(
                connection, instrument_id
            )
        share_entry = self._load_single_share_facts(
            connection, instrument_id, period
        )
        self._apply_derivations(
            base,
            item,
            inputs.siblings[instrument_id],
            share_entry,
            inputs.valuation_series[instrument_id],
        )
        return base

    @staticmethod
    def _write_pair(
        connection: sqlite3.Connection, pair: Pair, base: dict[str, Any] | None,
    ) -> None:
        if base is None:
            connection.execute(
                "DELETE FROM financial_pit_panel WHERE instrument_id = ? AND report_period = ?",
                pair,
            )
            return
        columns = list(base.keys())
        placeholders = ",".join("?" for _ in columns)
        column_list = ",".join(columns)
        updates = ",".join(
            f"{name}=excluded.{name}"
            for name in columns
            if name not in ("instrument_id", "report_period")
        )
        connection.execute(
            f"""
            INSERT INTO financial_pit_panel ({column_list})
            VALUES ({placeholders})
            ON CONFLICT(instrument_id, report_period) DO UPDATE SET {updates}
            """,
            tuple(base.values()),
        )

    def _load_sibling_periods(
        self, connection: sqlite3.Connection, instrument_id: str
    ) -> dict[str, dict[str, Any]]:
        """Load sibling facts with their optional exact-period indicators."""
        fact_columns = ", ".join(
            f"fact.{column.strip()}" for column in _SELECT_FACT_COLUMNS.split(",")
        )
        ratio_columns = ", ".join(f"indicator.{column}" for column in _RATIO_COLUMNS)
        rows = connection.execute(
            f"""
            SELECT {fact_columns}, {ratio_columns},
                   indicator.report_period AS indicator_period
            FROM financial_facts AS fact
            LEFT JOIN financial_indicator_snapshots AS indicator
              ON indicator.instrument_id = fact.instrument_id
             AND indicator.report_period = substr(fact.report_period, 1, 10)
            WHERE fact.instrument_id = ?
            ORDER BY fact.report_period
            """,
            (instrument_id,),
        )
        siblings: dict[str, dict[str, Any]] = {}
        for row in rows:
            item = dict(row)
            if item.pop("indicator_period") is None:
                for column in _RATIO_COLUMNS:
                    item.pop(column)
            siblings[str(item["report_period"])[:10]] = item
        return siblings

    @staticmethod
    def _load_single_event(
        connection: sqlite3.Connection, instrument_id: str, period: str
    ) -> Optional[Dict[str, Any]]:
        row = connection.execute(
            """
            SELECT announcement_time, classification, selection_reasons_json
            FROM financial_disclosure_event_state
            WHERE instrument_id = ? AND report_period = ?
              AND announcement_time IS NOT NULL AND announcement_time != ''
            ORDER BY announcement_time DESC LIMIT 1
            """,
            (instrument_id, period),
        ).fetchone()
        if row is None:
            return None
        reasons_text = str(row["selection_reasons_json"] or "")
        classification = str(row["classification"] or "")
        return {
            "announcement_date": _to_iso_date(row["announcement_time"]),
            "delayed": "delayed" in (classification + reasons_text).lower(),
        }

    @staticmethod
    def _load_single_change(
        connection: sqlite3.Connection, instrument_id: str, period: str
    ) -> Optional[str]:
        row = connection.execute(
            """
            SELECT MAX(changed_at) AS last_changed_at
            FROM data_change_log
            WHERE domain = 'financial'
              AND dataset IN ('financial_facts', 'financial_numeric_facts')
              AND instrument_id = ? AND period = ?
              AND old_hash IS NOT NULL AND old_hash != new_hash
            """,
            (instrument_id, period),
        ).fetchone()
        if row is None:
            return None
        return _to_iso_date(row["last_changed_at"])

    @staticmethod
    def _load_single_share_facts(
        connection: sqlite3.Connection, instrument_id: str, period: str
    ) -> Optional[Dict[str, Any]]:
        """Anchor entry for one (instrument, period); newest fact wins."""
        rows = connection.execute(
            """
            SELECT fact_name, canonical_fact_name, fact_value
            FROM financial_numeric_facts_hot
            WHERE instrument_id = ? AND report_period = ?
              AND (
                    COALESCE(canonical_fact_name, fact_name) = 'share_capital_amount'
                 OR COALESCE(canonical_fact_name, fact_name) = 'shares_outstanding'
                 OR COALESCE(canonical_fact_name, fact_name) = ?
              )
              AND fact_value IS NOT NULL
            ORDER BY updated_at DESC, rowid DESC
            """,
            (instrument_id, period, _LONG_TABLE_EPS_FACT),
        ).fetchall()
        if not rows:
            return None
        entry: Dict[str, Any] = {}
        for row in rows:
            canonical = row["canonical_fact_name"] or row["fact_name"]
            value = float(row["fact_value"])
            if canonical == _LONG_TABLE_EPS_FACT:
                entry.setdefault("reported_eps", value)
                continue
            classified = FinancialPitPanelStore._classify_share_anchor_row(
                canonical, row["fact_name"], value
            )
            if classified:
                entry.setdefault(classified[0], classified[1])
        return entry or None

    @staticmethod
    def _insert_rows(
        connection: sqlite3.Connection, rows: Sequence[Dict[str, Any]]
    ) -> None:
        if not rows:
            return
        columns = list(rows[0].keys())
        placeholders = ",".join("?" for _ in columns)
        column_list = ",".join(columns)
        payload = [tuple(row.get(column) for column in columns) for row in rows]
        connection.executemany(
            f"INSERT INTO financial_pit_panel ({column_list}) VALUES ({placeholders})",
            payload,
        )

    # ------------------------------------------------------------ queries

    @staticmethod
    def _row_to_item(
        row: sqlite3.Row, fields: Optional[Sequence[str]] = None
    ) -> Dict[str, Any]:
        item = dict(row)
        for column in (
            "report_period",
            "available_at",
            "announcement_available_at",
            "effective_at",
            "last_value_change_at",
            "source_table_updated_at",
        ):
            item[column] = _to_yyyymmdd(item.get(column))
        item["is_delisted"] = bool(item.get("is_delisted"))
        item["revised_after_publish"] = bool(item.get("revised_after_publish"))
        if item.get("share_candidates_json"):
            try:
                item["share_candidates"] = json.loads(item["share_candidates_json"])
            except (TypeError, json.JSONDecodeError):
                item["share_candidates"] = None
        else:
            item["share_candidates"] = None
        if fields:
            allowed = set(fields) | {"instrument_id", "report_period"}
            item = {key: value for key, value in item.items() if key in allowed}
        return item

    def latest_complete_period(self) -> Optional[str]:
        """Newest bulk report period whose statutory deadline has passed."""
        today = _today_iso()
        with closing(self.connect()) as connection:
            periods = [
                row["report_period"]
                for row in connection.execute(
                    """
                    SELECT DISTINCT report_period FROM financial_pit_panel
                    WHERE report_period >= ?
                    ORDER BY report_period DESC
                    """,
                    (_BULK_FIRST_PERIOD,),
                ).fetchall()
            ]
        for period in periods:
            deadline = statutory_deadline(period)
            if deadline and deadline < today:
                return period
        return None

    def _universe_note(self, latest_complete: Optional[str]) -> str:
        """Standard universe/limitation note shared by all panel endpoints.

        Includes the newest period's incomplete status while its disclosure
        window is still open (spec: universe limitation and completeness are
        disclosed).
        """
        note = (
            "universe=listed-only; delisted not covered; "
            f"latest_complete_period={_to_yyyymmdd(latest_complete) or 'none'}"
        )
        with closing(self.connect()) as connection:
            newest = connection.execute(
                "SELECT MAX(report_period) AS newest FROM financial_pit_panel"
            ).fetchone()["newest"]
        if newest:
            newest_deadline = statutory_deadline(newest)
            if newest_deadline and newest_deadline > _today_iso():
                note += (
                    f"; newest_period={_to_yyyymmdd(newest)} incomplete "
                    "(disclosure window open)"
                )
        return note

    def query_cross_section(
        self,
        as_of: str,
        *,
        report_period: Optional[str] = None,
        exchanges: Optional[Sequence[str]] = None,
        fields: Optional[Sequence[str]] = None,
        limit: int = 1000,
        offset: int = 0,
        available_at_quality: Optional[Sequence[str]] = None,
        exclude_unverified: bool = False,
        exclude_discrepancy: bool = False,
    ) -> Dict[str, Any]:
        """Latest visible report period per instrument at ``as_of`` (server-assembled).

        Strict revision guard only: rows whose substantive value changed after
        the original announcement stay invisible until the change date (see
        module docstring for why the lenient variant is not implemented).
        """
        if isinstance(available_at_quality, str):
            available_at_quality = [value.strip() for value in available_at_quality.split(",") if value.strip()]
        accepted_quality = {"exact", "exact_event", "statutory_deadline", "delayed_estimate"}
        if available_at_quality is not None and (not available_at_quality or set(available_at_quality) - accepted_quality):
            raise ValueError("Invalid available_at_quality")
        as_of_iso = _from_yyyymmdd(as_of, field="as_of")
        visibility_column = "available_at"
        limit = max(1, min(int(limit), 2000))
        offset = max(0, int(offset))
        filter_params: List[Any] = [as_of_iso]
        clauses_prefixed = [f"p.{visibility_column} <= ?"]
        if report_period:
            clauses_prefixed.append("p.report_period = ?")
            filter_params.append(_from_yyyymmdd(report_period, field="report_period"))
        if exchanges:
            if isinstance(exchanges, str):
                exchanges = exchanges.split(",")
            exchange_list = [
                str(item).strip().upper() for item in exchanges if str(item).strip()
            ]
            if exchange_list:
                placeholders = ",".join("?" for _ in exchange_list)
                clauses_prefixed.append(f"p.exchange IN ({placeholders})")
                filter_params.extend(exchange_list)
        where_prefixed = " AND ".join(clauses_prefixed)
        selected = f"""WITH selected AS (
            SELECT * FROM (
                SELECT p.*, ROW_NUMBER() OVER (
                    PARTITION BY p.instrument_id ORDER BY p.report_period DESC, p.available_at DESC
                ) AS rn FROM financial_pit_panel p WHERE {where_prefixed}
            ) WHERE rn = 1
        )"""
        quality_clauses = []
        quality_params: List[Any] = []
        if available_at_quality:
            quality_clauses.append("available_at_quality IN (" + ",".join("?" for _ in available_at_quality) + ")")
            quality_params.extend(available_at_quality)
        if exclude_unverified:
            quality_clauses.append("COALESCE(attribution_quality, 'unverified') != 'unverified'")
        if exclude_discrepancy:
            quality_clauses.append("COALESCE(share_validation, '') != 'discrepancy'")
        quality_where = " AND ".join(quality_clauses) or "1=1"
        def distributions(grouped):
            counts = {"available_at_quality": {}, "attribution_quality": {}, "share_validation": {}}
            for row in grouped:
                for field in counts:
                    key = row[field] or "unknown"
                    counts[field][key] = counts[field].get(key, 0) + row["n"]
            return {"count": sum(row["n"] for row in grouped), **counts}
        group_sql = "SELECT available_at_quality, attribution_quality, share_validation, COUNT(*) AS n FROM selected"
        group_by = " GROUP BY available_at_quality, attribution_quality, share_validation"
        with closing(self.connect()) as connection:
            before = distributions(connection.execute(selected + group_sql + group_by, filter_params).fetchall())
            after = distributions(connection.execute(selected + group_sql + " WHERE " + quality_where + group_by, [*filter_params, *quality_params]).fetchall())
            total = after["count"]
            rows = connection.execute(
                selected + "SELECT * FROM selected WHERE " + quality_where + " ORDER BY instrument_id LIMIT ? OFFSET ?",
                [*filter_params, *quality_params, limit, offset],
            ).fetchall()
            # Expected period per instrument: latest period publicly announced
            # by as_of (announcement semantics, independent of revision push).
            expected_rows = connection.execute(
                """
                SELECT instrument_id, MAX(report_period) AS expected_period
                FROM financial_pit_panel
                WHERE announcement_available_at <= ?
                GROUP BY instrument_id
                """,
                (as_of_iso,),
            ).fetchall()
        expected_by_instrument = {
            row["instrument_id"]: row["expected_period"] for row in expected_rows
        }
        complete_items = [self._row_to_item(row) for row in rows]
        items = []
        for row in rows:
            complete = self._row_to_item(row)
            projected = pit_ratio_projection(complete, fields)
            if fields:
                always = {"instrument_id", "report_period"}
                requested = set(fields)
                # Preserve the established sparse shape and add only requested aliases.
                projected = {key: value for key, value in projected.items()
                             if key in always or key in requested or key == "units" or
                             (key == "ratios" and any(value == "ratios" or value.startswith("ratios.") for value in requested))}
            projected["units"] = {path: unit for path, unit in projected.get("units", {}).items()
                                  if path.split(".", 1)[0] in projected}
            items.append(projected)
        lag_distribution: Dict[str, int] = {}
        quality_counts: Dict[str, int] = {}
        attribution_counts: Dict[str, int] = {}
        for item in complete_items:
            expected = expected_by_instrument.get(item["instrument_id"])
            actual = _to_iso_date(
                _from_yyyymmdd_safe(item.get("report_period")) or ""
            )
            if expected and actual:
                lag = str(_period_lag(expected, actual))
                lag_distribution[lag] = lag_distribution.get(lag, 0) + 1
            quality_key = item.get("available_at_quality") or "unknown"
            attribution_key = item.get("attribution_quality") or "unknown"
            quality_counts[quality_key] = quality_counts.get(quality_key, 0) + 1
            attribution_counts[attribution_key] = (
                attribution_counts.get(attribution_key, 0) + 1
            )
        latest_complete = self.latest_complete_period()
        return {
            "as_of": _to_yyyymmdd(as_of_iso),
            "report_period": _to_yyyymmdd(report_period) if report_period else None,
            "guard": "strict",
            "total": total,
            "limit": limit,
            "offset": offset,
            "universe_note": self._universe_note(latest_complete),
            "filter_stats": {
                "scope": "selected_cross_section_before_paging",
                "before_count": before["count"], "after_count": after["count"],
                "excluded_count": before["count"] - after["count"],
                "before": {key: value for key, value in before.items() if key != "count"},
                "after": {key: value for key, value in after.items() if key != "count"},
            },
            "units": items[0].get("units", {}) if items else {},
            "stats": {
                "period_lag_distribution": dict(
                    sorted(lag_distribution.items(), key=lambda kv: kv[0])
                ),
                "available_at_quality": quality_counts,
                "attribution_quality": attribution_counts,
            },
            "items": items,
        }

    def query_panel(
        self,
        *,
        report_period: Optional[str] = None,
        instrument_id: Optional[str] = None,
        available_at_lte: Optional[str] = None,
        limit: int = 2000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Raw panel rows for offline caching and client-side assembly."""
        limit = max(1, min(int(limit), 2000))
        offset = max(0, int(offset))
        clauses: List[str] = ["1 = 1"]
        params: List[Any] = []
        if report_period:
            clauses.append("report_period = ?")
            params.append(_from_yyyymmdd(report_period, field="report_period"))
        if instrument_id:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if available_at_lte:
            clauses.append("available_at <= ?")
            params.append(_from_yyyymmdd(available_at_lte, field="available_at_lte"))
        where = " AND ".join(clauses)
        with closing(self.connect()) as connection:
            total = connection.execute(
                f"SELECT COUNT(*) FROM financial_pit_panel WHERE {where}", params
            ).fetchone()[0]
            rows = connection.execute(
                f"""
                SELECT * FROM financial_pit_panel WHERE {where}
                ORDER BY report_period DESC, instrument_id
                LIMIT ? OFFSET ?
                """,
                [*params, limit, offset],
            ).fetchall()
        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "universe_note": self._universe_note(self.latest_complete_period()),
            "items": [self._row_to_item(row) for row in rows],
        }

    def coverage(self, report_period: Optional[str] = None) -> Dict[str, Any]:
        """Per-period actual/expected/gap with quality and completeness markers."""
        with closing(self.connect()) as connection:
            if report_period is None:
                periods = [
                    row["report_period"]
                    for row in connection.execute(
                        "SELECT DISTINCT report_period FROM financial_pit_panel "
                        "ORDER BY report_period"
                    ).fetchall()
                ]
            else:
                periods = [_from_yyyymmdd(report_period, field="report_period")]
            summary = [
                self._coverage_for_period(connection, period) for period in periods
            ]
            panel_instruments = {
                period: {
                    row["instrument_id"]
                    for row in connection.execute(
                        "SELECT instrument_id FROM financial_pit_panel "
                        "WHERE report_period = ?",
                        (period,),
                    ).fetchall()
                }
                for period in periods
            }
        lifecycle_sets = self._load_lifecycle_sets(periods)
        for item in summary:
            period = item["report_period"]
            lifecycle_set = lifecycle_sets.get(period)
            if item["is_bulk_period"] and lifecycle_set is not None:
                expected = len(lifecycle_set)
                item["expected_count"] = expected
                # Set-based gap: instruments expected but absent from the panel.
                # A count difference would be cancelled out by reverse rows
                # (pre-IPO prospectus financials) and hide true missing names
                # (real-DB example: 2024Q1 true gap 80 hidden by 161 extra rows).
                item["gap_count"] = len(
                    lifecycle_set - panel_instruments.get(period, set())
                )
                # Reverse discrepancy: panel rows outside the lifecycle universe
                # (e.g., pre-IPO prospectus financials; task 1.3 attribution).
                item["reverse_discrepancy_count"] = len(
                    panel_instruments.get(period, set()) - lifecycle_set
                )
            else:
                item["sparse"] = True
                item["expected_count"] = None
                item["gap_count"] = None
                item["reverse_discrepancy_count"] = None
        # Latest complete period must reflect the whole panel, not just the
        # (possibly single-period) filtered summary.
        latest_complete = self.latest_complete_period()
        return {
            "latest_complete_period": _to_yyyymmdd(latest_complete),
            "universe_note": self._universe_note(latest_complete),
            "expected_count_derivation": (
                "stock instruments on SSE/SZSE/BSE with listed_date <= period end "
                "and (delisted_date null or > period end), from instruments master; "
                "bulk periods only (2023-12-31 onward), sparse periods report "
                "actual counts with a sparse marker; reverse_discrepancy_count "
                "covers panel rows outside the lifecycle universe (pre-IPO rows)"
            ),
            "periods": [
                {**item, "report_period": _to_yyyymmdd(item["report_period"])}
                for item in summary
            ],
        }

    def _load_lifecycle_sets(
        self, periods: Sequence[str]
    ) -> Dict[str, set]:
        """Expected listed-stock instrument set per report period end.

        Derived from the instruments master lifecycle (listed on or before the
        period end, not delisted as of the period end). Sets (not counts) so
        coverage can also expose the reverse discrepancy.
        """
        sets: Dict[str, set] = {}
        if not self.quotes_db_path or not periods:
            return sets
        try:
            with closing(
                sqlite3.connect(
                    f"file:{self.quotes_db_path}?mode=ro", uri=True, timeout=30
                )
            ) as connection:
                for period in periods:
                    if not statutory_deadline(period):
                        continue
                    sets[period] = {
                        row[0]
                        for row in connection.execute(
                            """
                            SELECT instrument_id FROM instruments
                            WHERE type = 'stock'
                              AND exchange IN ('SSE', 'SZSE', 'BSE')
                              AND listed_date IS NOT NULL AND listed_date != ''
                              AND substr(listed_date, 1, 10) <= ?
                              AND (delisted_date IS NULL OR delisted_date = ''
                                   OR substr(delisted_date, 1, 10) > ?)
                            """,
                            (period, period),
                        ).fetchall()
                    }
        except sqlite3.Error as exc:
            logger.warning(
                "financial_pit_panel: lifecycle universe unavailable (%s)", exc
            )
        return sets

    def _coverage_for_period(
        self, connection: sqlite3.Connection, period: str
    ) -> Dict[str, Any]:
        total = connection.execute(
            "SELECT COUNT(*) FROM financial_pit_panel WHERE report_period = ?",
            (period,),
        ).fetchone()[0]
        quality_rows = connection.execute(
            """
            SELECT available_at_quality, COUNT(*) AS n
            FROM financial_pit_panel WHERE report_period = ?
            GROUP BY available_at_quality
            """,
            (period,),
        ).fetchall()
        attribution_rows = connection.execute(
            """
            SELECT attribution_quality, COUNT(*) AS n
            FROM financial_pit_panel WHERE report_period = ?
            GROUP BY attribution_quality
            """,
            (period,),
        ).fetchall()
        revised = connection.execute(
            """
            SELECT COUNT(*) FROM financial_pit_panel
            WHERE report_period = ? AND revised_after_publish = 1
            """,
            (period,),
        ).fetchone()[0]
        share_validation_rows = connection.execute(
            """
            SELECT share_validation, COUNT(*) AS n
            FROM financial_pit_panel WHERE report_period = ?
            GROUP BY share_validation
            """,
            (period,),
        ).fetchall()
        derived_non_null = {
            column: connection.execute(
                f"""
                SELECT SUM(CASE WHEN {column} IS NOT NULL THEN 1 ELSE 0 END)
                FROM financial_pit_panel WHERE report_period = ?
                """,
                (period,),
            ).fetchone()[0]
            for column in ("eps", "bps", "ocfps", "rev_yoy", "np_yoy", "ttm_revenue")
        }
        is_bulk = period >= _BULK_FIRST_PERIOD
        today = _today_iso()
        deadline = statutory_deadline(period)
        recent_cutoff = _shift_iso_date(today, -7)
        recent_source_change = connection.execute(
            """
            SELECT COUNT(*) FROM financial_pit_panel
            WHERE report_period = ?
              AND source_table_updated_at IS NOT NULL
              AND source_table_updated_at >= ?
            """,
            (period, recent_cutoff),
        ).fetchone()[0]
        return {
            "report_period": period,
            "actual_count": total,
            "available_at_quality": {
                row["available_at_quality"]: row["n"] for row in quality_rows
            },
            "attribution_quality": {
                row["attribution_quality"]: row["n"] for row in attribution_rows
            },
            "revised_after_publish_count": revised,
            "share_validation": {
                (row["share_validation"] or "pending_rebuild"): row["n"]
                for row in share_validation_rows
            },
            "recent_source_change_count": recent_source_change,
            "derived_non_null": derived_non_null,
            "is_bulk_period": is_bulk,
            "statutory_deadline": _to_yyyymmdd(deadline),
            "is_complete": (
                bool(deadline and deadline < today) if is_bulk else None
            ),
        }

    def changes(
        self, *, cursor: Optional[int] = None, limit: int = 2000
    ) -> Dict[str, Any]:
        """Append-only changes feed keyed by the monotonic sequence_id cursor."""
        limit = max(1, min(int(limit), 5000))
        after = int(cursor) if cursor is not None else -1
        with closing(self.connect()) as connection:
            rows = connection.execute(
                f"""
                SELECT sequence_id, dataset, change_type, instrument_id, period,
                       changed_at
                FROM data_change_log
                WHERE domain = 'financial'
                  AND dataset IN ({','.join('?' for _ in _CHANGE_LOG_DATASETS)})
                  AND sequence_id > ?
                  AND instrument_id IS NOT NULL AND instrument_id != ''
                  AND period IS NOT NULL AND period != ''
                ORDER BY sequence_id
                LIMIT ?
                """,
                [*_CHANGE_LOG_DATASETS, after, limit],
            ).fetchall()
            next_cursor = rows[-1]["sequence_id"] if rows else after
        entries = [
            {
                "sequence_id": row["sequence_id"],
                "instrument_id": row["instrument_id"],
                "report_period": _to_yyyymmdd(str(row["period"])[:10]),
                "change_type": row["change_type"],
                "dataset": row["dataset"],
                "changed_at": row["changed_at"],
            }
            for row in rows
        ]
        return {
            "cursor": after,
            "next_cursor": next_cursor,
            "limit": limit,
            "has_more": len(entries) == limit,
            "universe_note": self._universe_note(self.latest_complete_period()),
            "entries": entries,
        }

    def measure_revision_impact(self) -> Dict[str, Any]:
        """M2 measurement: substantive-change impact and average fallback depth.

        Fallback depth per revised row = how many statutory disclosure deadlines
        fall inside the pushed visibility window (announcement_available_at,
        available_at]; crossing k deadlines means an as-of inside that window
        falls back across k period boundaries. Drives the revision_guard
        threshold decision (acceptance #17 / task 2.5).
        """
        with closing(self.connect()) as connection:
            total = connection.execute(
                "SELECT COUNT(*) FROM financial_pit_panel"
            ).fetchone()[0]
            revised = connection.execute(
                "SELECT COUNT(*) FROM financial_pit_panel WHERE revised_after_publish = 1"
            ).fetchone()[0]
            rows = connection.execute(
                """
                SELECT report_period, announcement_available_at, available_at
                FROM financial_pit_panel WHERE revised_after_publish = 1
                """
            ).fetchall()
        fallback_lags: List[int] = []
        delay_days: List[int] = []
        for row in rows:
            start = row["announcement_available_at"][:10]
            end = row["available_at"][:10]
            if start >= end:
                continue
            delay_days.append(
                (
                    date.fromisoformat(end) - date.fromisoformat(start)
                ).days
            )
            year = int(start[:4])
            deadlines = [
                f"{year}-04-30",
                f"{year}-08-31",
                f"{year}-10-31",
                f"{year + 1}-04-30",
                f"{year + 1}-08-31",
                f"{year + 1}-10-31",
            ]
            crossed = sum(1 for d in deadlines if start < d <= end)
            fallback_lags.append(crossed)
        average_fallback = (
            sum(fallback_lags) / len(fallback_lags) if fallback_lags else 0.0
        )
        average_delay = sum(delay_days) / len(delay_days) if delay_days else 0.0
        revised_ratio = (revised / total) if total else 0.0
        return {
            "total_rows": total,
            "revised_rows": revised,
            "revised_ratio": revised_ratio,
            "average_fallback_periods": average_fallback,
            "average_delay_days": average_delay,
            "max_delay_days": max(delay_days) if delay_days else 0,
            "thresholds": {"revised_ratio": 0.05, "average_fallback_periods": 1.0},
            "guard_required": bool(revised_ratio > 0.05 or average_fallback > 1.0),
        }


def _from_yyyymmdd_safe(value: Any) -> Optional[str]:
    if not value:
        return None
    try:
        return _from_yyyymmdd(value)
    except ValueError:
        return None
