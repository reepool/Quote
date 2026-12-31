"""Domain models, command contracts, and pure date/code helpers for quote maintenance.

This module has zero database I/O, zero network access, and zero heavy-library
imports so importing ``quote_maintenance`` remains cold-start friendly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from utils.code_utils import InstrumentKey, convert_to_database_format
from utils.date_utils import get_shanghai_time


@dataclass
class DownloadProgress:
    """标准下载进度跟踪（与历史 ``DataManager.DownloadProgress`` 完全等价）。"""

    total_instruments: int = 0
    processed_instruments: int = 0
    successful_downloads: int = 0
    failed_downloads: int = 0
    total_quotes: int = 0
    start_time: datetime = field(default_factory=get_shanghai_time)
    current_exchange: str = ""
    current_batch: int = 0
    total_batches: int = 0
    errors: List[str] = field(default_factory=list)
    trading_days_processed: int = 0
    total_trading_days: int = 0
    data_gaps_detected: int = 0
    quality_issues: int = 0
    batch_id: str = field(default_factory=lambda: datetime.now().strftime("%Y%m%d_%H%M%S"))

    def get_progress_percentage(self) -> float:
        """获取进度百分比"""
        if self.total_instruments == 0:
            return 0.0
        return (self.processed_instruments / self.total_instruments) * 100

    def get_elapsed_time(self) -> timedelta:
        """获取已用时间"""
        return get_shanghai_time() - self.start_time

    def get_success_rate(self) -> float:
        """获取成功率"""
        if self.processed_instruments == 0:
            return 0.0
        return (self.successful_downloads / self.processed_instruments) * 100

    def get_data_quality_score(self) -> float:
        """获取数据质量评分"""
        if self.total_quotes == 0:
            return 0.0
        quality_score = max(0, 100 - (self.quality_issues / self.total_quotes * 100))
        return min(100, quality_score)

    def add_error(self, error: str) -> None:
        """添加错误信息"""
        self.errors.append(f"[{get_shanghai_time().strftime('%H:%M:%S')}] {error}")
        if len(self.errors) > 100:
            self.errors.pop(0)


@dataclass
class DataGapInfo:
    """数据缺口信息（与历史 ``DataManager.DataGapInfo`` 完全等价）。"""

    instrument_id: str
    symbol: str
    exchange: str
    gap_start: date
    gap_end: date
    gap_days: int
    gap_type: str  # 'missing_data', 'trading_suspension', 'quality_issue'
    severity: str  # 'low', 'medium', 'high', 'critical'
    recommendation: str
    missing_dates: List[date] = field(default_factory=list)
    instrument_type: Optional[str] = None


class QuoteMaintenanceMode(str, Enum):
    """Canonical execution mode for quote maintenance workflows."""

    DAILY = "daily"
    TARGET_DATE = "target_date"
    RANGE = "range"
    HISTORICAL = "historical"
    GAP_REPAIR = "gap_repair"


class GapRepairStrategy(str, Enum):
    """Canonical gap-repair strategy converging all legacy entrypoints."""

    STANDARD = "standard"
    CHUNKED_RANGE = "chunked_range"
    EXACT_DAILY = "exact_daily"


@dataclass
class QuoteUpdateCommand:
    """Command contract for daily, target-date, and range quote updates."""

    mode: QuoteMaintenanceMode = QuoteMaintenanceMode.DAILY
    exchanges: Optional[List[str]] = None
    target_date: Optional[date] = None
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    instrument_types: Optional[List[str]] = None
    instrument_ids: Optional[List[str]] = None
    instrument_date_ranges: Optional[Dict[str, Dict[str, Any]]] = None
    per_instrument_timeout_sec: Optional[int] = None
    progress_log_every: int = 200
    progress_log_interval_sec: int = 300
    run_factor_audit: bool = True
    sync_adjustment_factors: bool = True
    factor_sync_reason: str = "daily"
    master_governance_job_name: str = "daily_data_update"
    repair_universe_mode: str = "historical_backfill"
    override_lifecycle_filter: bool = False
    repair_universe_limit: Optional[int] = None
    force_current_master_refresh: bool = False
    current_master_refresh_scopes: Optional[List[str]] = None


@dataclass
class HistoricalDownloadCommand:
    """Command contract for historical quote downloads."""

    exchanges: Optional[List[str]] = None
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    resume: bool = True
    quality_threshold: float = 0.7
    force_update_calendar: bool = True
    instrument_types: Optional[List[str]] = None


@dataclass
class GapRepairCommand:
    """Unified command contract for standard, chunked-range, and exact-daily gap repair."""

    strategy: GapRepairStrategy = GapRepairStrategy.STANDARD
    exchanges: Optional[List[str]] = None
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    instrument_ids: Optional[List[str]] = None
    instrument_types: Optional[List[str]] = None
    severity_filter: Optional[List[str]] = None
    gap_type_filter: Optional[List[str]] = None
    min_gap_days: Optional[int] = None
    max_gap_days: Optional[int] = None
    batch_size: int = 50
    limit: Optional[int] = None
    dry_run: bool = False
    skip_failed_segments: bool = True
    skip_ttl_days: int = 30
    hkex_max_gap_segments_per_instrument: Optional[int] = 20
    hkex_max_missing_days_per_instrument: Optional[int] = 60
    repair_universe_mode: Optional[str] = None
    override_lifecycle_filter: bool = False
    repair_universe_limit: Optional[int] = None
    force_current_master_refresh: bool = False
    current_master_refresh_scopes: Optional[List[str]] = None
    max_no_data_failures_per_instrument: Optional[int] = None
    max_index_no_data_failures_per_instrument: Optional[int] = None


@dataclass
class TdxFactorAuditCommand:
    """Command contract for TDX self-computed adjustment-factor audits."""

    exchange: str
    mode: str = "resume"
    limit: int = 0


def date_text(value: Any) -> Optional[str]:
    """Format a date/datetime/string value as ``YYYY-MM-DD`` or ``None``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    return text[:10] if text else None


def coerce_date(value: Any) -> Optional[date]:
    """Parse common DB/config date representations into ``date`` without heavy deps."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    candidate = text[:10]
    try:
        return date.fromisoformat(candidate)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def rows_cover_date(
    rows: Any,
    expected_date: Optional[date],
    *,
    exchange: Optional[str] = None,
    instrument_type: str = "stock",
) -> bool:
    """Return True when at least one row maps to ``expected_date``."""
    target_day = coerce_date(expected_date)
    if target_day is None or not rows:
        return False
    from utils.equity_trading_calendar import (
        is_equity_calendar_exchange,
        is_equity_instrument_type,
        normalize_exchange_local_date,
    )

    use_exchange_local_date = (
        bool(exchange)
        and is_equity_calendar_exchange(str(exchange).upper())
        and is_equity_instrument_type(instrument_type)
    )
    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_ts = row.get("time")
        if raw_ts is None:
            raw_ts = row.get("date") or row.get("trade_date")
        row_date = (
            normalize_exchange_local_date(raw_ts, str(exchange).upper())
            if use_exchange_local_date
            else coerce_date(raw_ts)
        )
        if row_date == target_day:
            return True
    return False


def normalize_instrument_id(
    raw_id: str,
    *,
    exchange: Optional[str] = None,
) -> Tuple[str, Optional[InstrumentKey]]:
    """Normalize an instrument identifier using canonical ``InstrumentKey`` rules.

    Falls back to ``convert_to_database_format`` when an exchange-specific code
    is outside ``InstrumentKey`` strict parsing (e.g., legacy index formats).
    """
    text = str(raw_id or "").strip()
    if not text:
        return "", None
    try:
        key = InstrumentKey.parse(text, default_exchange=exchange)
        return key.to_database_key(), key
    except Exception:
        pass
    try:
        return convert_to_database_format(text), None
    except Exception:
        return text, None


__all__ = [
    "DataGapInfo",
    "DownloadProgress",
    "GapRepairCommand",
    "GapRepairStrategy",
    "HistoricalDownloadCommand",
    "QuoteMaintenanceMode",
    "QuoteUpdateCommand",
    "TdxFactorAuditCommand",
    "coerce_date",
    "date_text",
    "normalize_instrument_id",
    "rows_cover_date",
]
