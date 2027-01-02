"""Declarative benchmark index registration and daily quote backfill.

Reads benchmark metadata from ``config/market_benchmarks.json`` via
``config_manager.get_settings().policies.market_benchmarks`` (zero hardcoded
stock or index codes) to ensure missing benchmark rows exist in
``quotes.db::instruments`` and idempotently backfill OHLCV daily bars into
``quotes.db::daily_quotes``.
"""

from __future__ import annotations

import asyncio
import logging
import math
import sqlite3
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)

_DEFAULT_START_DATE = "2020-01-01"
_UPSERT_BATCH_SIZE = 500
_REGISTRY_SOURCE = "market_benchmarks_registry"


def load_benchmark_entries(
    *,
    exchanges: Optional[Sequence[str]] = None,
    instrument_ids: Optional[Sequence[str]] = None,
) -> List[Any]:
    """Load declarative benchmark entries filtered by exchange and/or ID."""
    from utils.config_manager import config_manager

    policy = getattr(config_manager.get_settings().policies, "market_benchmarks", None)
    if policy is None:
        return []
    ex_filter = {str(x).strip().upper() for x in exchanges} if exchanges else None
    id_filter = {str(x).strip().upper() for x in instrument_ids} if instrument_ids else None
    selected: List[Any] = []
    for entry in policy.benchmarks.values():
        if ex_filter is not None and str(entry.exchange).strip().upper() not in ex_filter:
            continue
        if id_filter is not None and str(entry.instrument_id).strip().upper() not in id_filter:
            continue
        selected.append(entry)
    return selected


def _open_write_conn(quotes_db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(quotes_db_path), timeout=60.0)
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


_ALLOWED_PRAGMA_TABLE_INFO: Dict[str, str] = {
    "instruments": "PRAGMA table_info(instruments)",
    "daily_quotes": "PRAGMA table_info(daily_quotes)",
}


def _table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    sql = _ALLOWED_PRAGMA_TABLE_INFO.get(table_name)
    if sql is None:
        raise ValueError(f"unsupported table_name for PRAGMA table_info: {table_name!r}")
    rows = conn.execute(sql).fetchall()
    return {str(row[1]) for row in rows}


def ensure_benchmark_index_instruments(
    quotes_db_path: str | Path,
    *,
    exchanges: Optional[Sequence[str]] = ("BSE",),
    instrument_ids: Optional[Sequence[str]] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Idempotently insert missing benchmark index master rows into ``instruments``."""
    entries = load_benchmark_entries(exchanges=exchanges, instrument_ids=instrument_ids)
    inserted: List[str] = []
    existing: List[str] = []
    db_path = Path(quotes_db_path)
    if not db_path.exists():
        raise FileNotFoundError(f"quotes database not found: {db_path}")

    now_str = get_shanghai_time().strftime("%Y-%m-%d %H:%M:%S.%f")
    with _open_write_conn(db_path) as conn:
        cols = _table_columns(conn, "instruments")
        if not cols:
            raise RuntimeError("quotes.db missing instruments table")
        for entry in entries:
            inst_id = str(entry.instrument_id).strip()
            row = conn.execute(
                "SELECT 1 FROM instruments WHERE instrument_id = ? LIMIT 1",
                (inst_id,),
            ).fetchone()
            if row is not None:
                existing.append(inst_id)
                continue
            inserted.append(inst_id)
            if dry_run:
                continue
            listed_raw = str(entry.history_start or _DEFAULT_START_DATE)[:10]
            currency = "HKD" if str(entry.exchange).upper() == "HKEX" else "CNY"
            symbol = inst_id.split(".", 1)[0]
            payload: Dict[str, Any] = {
                "instrument_id": inst_id,
                "symbol": symbol,
                "name": str(entry.name),
                "exchange": str(entry.exchange).upper(),
                "type": "index",
                "currency": currency,
                "market": str(entry.market),
                "status": "active",
                "is_active": 1,
                "is_st": 0,
                "trading_status": 1,
                "listed_date": f"{listed_raw} 00:00:00.000000",
                "source": _REGISTRY_SOURCE,
                "source_symbol": symbol,
                "created_at": now_str,
                "updated_at": now_str,
                "data_version": 1,
            }
            filtered_cols = [c for c in payload if c in cols]
            placeholders = ",".join("?" for _ in filtered_cols)
            col_list = ",".join(filtered_cols)
            conn.execute(
                f"INSERT OR IGNORE INTO instruments ({col_list}) VALUES ({placeholders})",
                [payload[c] for c in filtered_cols],
            )
        if not dry_run:
            conn.commit()
    return {
        "status": "dry_run" if dry_run else "success",
        "target_count": len(entries),
        "inserted": inserted,
        "existing": existing,
    }


def _safe_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(parsed) or math.isinf(parsed)) else parsed


def _safe_int(value: Any, default: int = 0) -> int:
    parsed = _safe_float(value)
    return int(round(parsed)) if parsed is not None else default


def _normalize_date_str(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.strftime("%Y-%m-%d")
    if isinstance(raw, date):
        return raw.isoformat()
    text = str(raw).strip()
    if not text:
        return None
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def _coerce_raw_rows(raw_data: Any) -> List[Dict[str, Any]]:
    """Convert ``list[Mapping]`` or ``pandas.DataFrame`` into normalized raw dicts."""
    if raw_data is None:
        return []
    if hasattr(raw_data, "to_dict") and hasattr(raw_data, "empty"):
        if bool(getattr(raw_data, "empty", True)):
            return []
        frame = raw_data
        date_keys = ("time", "date", "日期")
        cols = tuple(getattr(frame, "columns", ()))
        index_col_alias: Optional[str] = None
        if not any(k in cols for k in date_keys) and hasattr(frame, "reset_index"):
            idx_obj = getattr(frame, "index", None)
            idx_name = getattr(idx_obj, "name", None)
            candidate_name = str(idx_name) if idx_name is not None else "index"
            frame = frame.reset_index()
            reset_cols = tuple(getattr(frame, "columns", ()))
            if candidate_name in reset_cols and candidate_name not in date_keys:
                index_col_alias = candidate_name
            elif "index" in reset_cols:
                index_col_alias = "index"
            elif reset_cols and reset_cols[0] not in date_keys and reset_cols[0] not in cols:
                index_col_alias = str(reset_cols[0])
        records = frame.to_dict(orient="records")
        normalized: List[Dict[str, Any]] = []
        for item in records:
            if not isinstance(item, Mapping):
                continue
            row = dict(item)
            if index_col_alias and index_col_alias in row and not any(k in row for k in date_keys):
                row["time"] = row[index_col_alias]
            normalized.append(row)
        return normalized
    if isinstance(raw_data, Iterable) and not isinstance(raw_data, (str, bytes, Mapping)):
        return [dict(item) for item in raw_data if isinstance(item, Mapping)]
    return []


def _normalize_quote_bars(
    instrument_id: str,
    raw_data: Any,
    *,
    default_source: str,
    start_bound: str,
    end_bound: str,
) -> List[Dict[str, Any]]:
    """Normalize raw OHLCV records and compute chained pre_close/change/pct_change."""
    by_day: Dict[str, Dict[str, Any]] = {}
    for row in _coerce_raw_rows(raw_data):
        day = _normalize_date_str(row.get("time") or row.get("date") or row.get("日期"))
        if not day:
            continue
        open_px = _safe_float(row.get("open", row.get("开盘")))
        high_px = _safe_float(row.get("high", row.get("最高")))
        low_px = _safe_float(row.get("low", row.get("最低")))
        close_px = _safe_float(row.get("close", row.get("收盘")))
        if close_px is None or open_px is None or high_px is None or low_px is None:
            continue
        volume = _safe_int(row.get("volume", row.get("成交量")), default=0)
        amount = _safe_float(row.get("amount", row.get("成交额")))
        by_day[day] = {
            "trade_date": day,
            "open": open_px,
            "high": high_px,
            "low": low_px,
            "close": close_px,
            "volume": volume,
            "amount": amount if amount is not None else 0.0,
            "turnover": _safe_float(row.get("turnover")),
            "source": str(row.get("source") or default_source),
            "pre_close_raw": _safe_float(row.get("pre_close")),
        }

    bars: List[Dict[str, Any]] = []
    prev_close: Optional[float] = None
    for day in sorted(by_day):
        item = by_day[day]
        close_px = item["close"]
        pre_close = prev_close if prev_close is not None else item["pre_close_raw"]
        change: Optional[float] = None
        pct_change: Optional[float] = None
        if pre_close is not None and pre_close > 0:
            change = round(close_px - pre_close, 4)
            pct_change = round((change / pre_close) * 100.0, 4)
        if start_bound <= day <= end_bound:
            bars.append(
                {
                    "time": f"{day} 00:00:00.000000",
                    "trade_date": day,
                    "instrument_id": instrument_id,
                    "open": item["open"],
                    "high": item["high"],
                    "low": item["low"],
                    "close": close_px,
                    "volume": item["volume"],
                    "amount": item["amount"],
                    "turnover": item["turnover"],
                    "pre_close": pre_close,
                    "change": change,
                    "pct_change": pct_change,
                    "tradestatus": 1 if item["volume"] > 0 else 0,
                    "factor": 1.0,
                    "adjustment_type": "none",
                    "is_complete": 1,
                    "quality_score": 1.0,
                    "source": item["source"],
                }
            )
        prev_close = close_px
    return bars


def _run_async_fetch(coro: Any) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    import concurrent.futures

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _default_fetch_index_daily(
    instrument_id: str,
    symbol: str,
    start_dt: datetime,
    end_dt: datetime,
) -> Tuple[Any, str]:
    """Fetch index daily bars via lazy TencentSource, falling back to AkShareSource."""
    try:
        from data_sources.tencent_source import TencentSource

        async def _fetch_tencent() -> Any:
            src = TencentSource("tencent", {})
            await src.initialize()
            return await src.get_daily_data(
                instrument_id, symbol, start_dt, end_dt, instrument_type="index"
            )

        rows = _run_async_fetch(_fetch_tencent())
        if _coerce_raw_rows(rows):
            return rows, "tencent"
    except Exception as exc:
        logger.warning(
            "[BenchmarkBackfill] TencentSource fetch failed for %s: %s",
            instrument_id,
            exc,
        )

    try:
        from data_sources.akshare_source import AkShareSource

        async def _fetch_akshare() -> Any:
            src = AkShareSource("akshare", {})
            await src.initialize()
            return await src.get_daily_data(
                instrument_id, symbol, start_dt, end_dt, instrument_type="index"
            )

        rows = _run_async_fetch(_fetch_akshare())
        if _coerce_raw_rows(rows):
            return rows, "akshare"
    except Exception as exc:
        logger.warning(
            "[BenchmarkBackfill] AkShareSource fallback failed for %s: %s",
            instrument_id,
            exc,
        )
    return [], "none"


def _upsert_daily_quote_bars(
    conn: sqlite3.Connection,
    bars: Sequence[Dict[str, Any]],
) -> int:
    cols = _table_columns(conn, "daily_quotes")
    if not cols:
        raise RuntimeError("quotes.db missing daily_quotes table")
    now_str = get_shanghai_time().strftime("%Y-%m-%d %H:%M:%S.%f")
    # Support both canonical pct_change and legacy pct_chg if encountered.
    has_pct_chg = "pct_chg" in cols and "pct_change" not in cols
    candidate_keys = [
        "time",
        "instrument_id",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "amount",
        "turnover",
        "pre_close",
        "change",
        "pct_chg" if has_pct_chg else "pct_change",
        "tradestatus",
        "factor",
        "adjustment_type",
        "is_complete",
        "quality_score",
        "source",
        "created_at",
        "updated_at",
    ]
    write_cols = [c for c in candidate_keys if c in cols]
    update_cols = [c for c in write_cols if c not in {"time", "instrument_id", "created_at"}]
    placeholders = ",".join("?" for _ in write_cols)
    update_sql = ", ".join(f"{c}=excluded.{c}" for c in update_cols)
    sql = (
        f"INSERT INTO daily_quotes ({','.join(write_cols)}) VALUES ({placeholders}) "
        f"ON CONFLICT(time, instrument_id) DO UPDATE SET {update_sql}"
    )
    written = 0
    for start in range(0, len(bars), _UPSERT_BATCH_SIZE):
        batch = bars[start : start + _UPSERT_BATCH_SIZE]
        values = []
        for bar in batch:
            row_map = {**bar, "created_at": now_str, "updated_at": now_str}
            if has_pct_chg:
                row_map["pct_chg"] = bar.get("pct_change")
            values.append([row_map.get(c) for c in write_cols])
        conn.executemany(sql, values)
        written += len(batch)
    return written


def sync_benchmark_index_daily_quotes(
    quotes_db_path: str | Path,
    *,
    exchanges: Optional[Sequence[str]] = ("BSE",),
    instrument_ids: Optional[Sequence[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    fetcher: Optional[Callable[[str, str, datetime, datetime], Any]] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Ensure benchmark master rows and idempotently upsert daily index OHLCV bars."""
    inst_result = ensure_benchmark_index_instruments(
        quotes_db_path,
        exchanges=exchanges,
        instrument_ids=instrument_ids,
        dry_run=dry_run,
    )
    entries = load_benchmark_entries(exchanges=exchanges, instrument_ids=instrument_ids)
    resolved_end = str(end_date or date.today().isoformat())[:10]
    end_dt = datetime.strptime(resolved_end, "%Y-%m-%d")

    per_index: Dict[str, Dict[str, Any]] = {}
    total_written = 0
    with _open_write_conn(quotes_db_path) as conn:
        for entry in entries:
            inst_id = str(entry.instrument_id).strip()
            symbol = inst_id.split(".", 1)[0]
            resolved_start = str(start_date or entry.history_start or _DEFAULT_START_DATE)[:10]
            start_dt = datetime.strptime(resolved_start, "%Y-%m-%d")
            if fetcher is not None:
                raw_data = fetcher(inst_id, symbol, start_dt, end_dt)
                source_used = "injected_fetcher"
            else:
                raw_data, source_used = _default_fetch_index_daily(
                    inst_id, symbol, start_dt, end_dt
                )
            bars = _normalize_quote_bars(
                inst_id,
                raw_data,
                default_source=source_used,
                start_bound=resolved_start,
                end_bound=resolved_end,
            )
            written = 0
            if bars and not dry_run:
                written = _upsert_daily_quote_bars(conn, bars)
            total_written += written
            per_index[inst_id] = {
                "status": "ok" if bars else "empty",
                "source": source_used,
                "fetched": len(bars),
                "written": written,
                "earliest_date": bars[0]["trade_date"] if bars else None,
                "latest_date": bars[-1]["trade_date"] if bars else None,
            }
        if not dry_run:
            conn.commit()

    return {
        "status": "dry_run" if dry_run else "success",
        "instruments": inst_result,
        "indexes_processed": len(entries),
        "total_written": total_written,
        "per_index": per_index,
    }


__all__ = [
    "ensure_benchmark_index_instruments",
    "load_benchmark_entries",
    "sync_benchmark_index_daily_quotes",
]
