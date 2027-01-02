"""无风险利率与多期限中国国债/AAA信用债收益率曲线采集 (REQ-13 / Wave 2).

默认序列: china_treasury_10y —— 中国 10 年期国债到期收益率 (percent_annual)。
数据源:
- akshare.bond_zh_us_yield_em (2Y/5Y/10Y/30Y 中国国债收益率)
- akshare.bond_china_yield (1Y/3Y 中国国债收益率 + 3Y/5Y 中短票 AAA 信用债收益率; 单次<=1年)

设计:
- fetch 与 sync 分离, 便于单测注入 fetcher。
- 采集失败 (网络/源漂移) 时降级返回空, 不抛出, 不阻塞消费端只读查询。
- 保留 CHINA_TREASURY_10Y, fetch_china_treasury_10y 与 sync() 100% 向后兼容。
- 消费端只读; 本模块是唯一写入 risk_free_rate_* 表的入口。
"""
from __future__ import annotations

import logging
import math
import time
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)

_PROGRESS_LOG_EVERY = 200
_WRITE_CHUNK_SIZE = 500
_CHINA_BOND_MAX_WINDOW_DAYS = 360

CHINA_TREASURY_10Y: Dict[str, Any] = {
    "series_id": "china_treasury_10y",
    "name": "中国10年期国债到期收益率",
    "rate_type": "china_treasury_yield",
    "tenor": "10Y",
    "currency": "CNY",
    "unit": "percent_annual",
    "frequency": "daily",
    "timezone": "Asia/Shanghai",
    "source_profile": "akshare.bond_zh_us_yield_em",
    "source": "akshare",
    "source_mode": "shadow",
}

CHINA_YIELD_CURVE_SERIES: Dict[str, Dict[str, Any]] = {
    "china_treasury_1y": {
        "series_id": "china_treasury_1y",
        "name": "中国1年期国债到期收益率",
        "rate_type": "china_treasury_yield",
        "tenor": "1Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_china_yield",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_treasury_2y": {
        "series_id": "china_treasury_2y",
        "name": "中国2年期国债到期收益率",
        "rate_type": "china_treasury_yield",
        "tenor": "2Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_zh_us_yield_em",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_treasury_3y": {
        "series_id": "china_treasury_3y",
        "name": "中国3年期国债到期收益率",
        "rate_type": "china_treasury_yield",
        "tenor": "3Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_china_yield",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_treasury_5y": {
        "series_id": "china_treasury_5y",
        "name": "中国5年期国债到期收益率",
        "rate_type": "china_treasury_yield",
        "tenor": "5Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_zh_us_yield_em",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_treasury_10y": dict(CHINA_TREASURY_10Y),
    "china_treasury_30y": {
        "series_id": "china_treasury_30y",
        "name": "中国30年期国债到期收益率",
        "rate_type": "china_treasury_yield",
        "tenor": "30Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_zh_us_yield_em",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_aaa_mtn_3y": {
        "series_id": "china_aaa_mtn_3y",
        "name": "中债3年期AAA中短期票据到期收益率",
        "rate_type": "china_aaa_credit_yield",
        "tenor": "3Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_china_yield",
        "source": "akshare",
        "source_mode": "shadow",
    },
    "china_aaa_mtn_5y": {
        "series_id": "china_aaa_mtn_5y",
        "name": "中债5年期AAA中短期票据到期收益率",
        "rate_type": "china_aaa_credit_yield",
        "tenor": "5Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "timezone": "Asia/Shanghai",
        "source_profile": "akshare.bond_china_yield",
        "source": "akshare",
        "source_mode": "shadow",
    },
}

_DATE_COLUMNS = ("日期", "date")
_ZH_US_COLUMN_MAP: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("china_treasury_2y", ("中国国债收益率2年", "中国国债收益率2年%")),
    ("china_treasury_5y", ("中国国债收益率5年", "中国国债收益率5年%")),
    ("china_treasury_10y", ("中国国债收益率10年", "中国国债收益率10年%")),
    ("china_treasury_30y", ("中国国债收益率30年", "中国国债收益率30年%")),
)
_CHINA_BOND_CURVE_NAME_COL = "曲线名称"
_TREASURY_CURVE_NAME = "中债国债收益率曲线"
_AAA_MTN_CURVE_NAME = "中债中短期票据收益率曲线(AAA)"
_CHINA_BOND_CURVE_MAP: Dict[str, Tuple[Tuple[str, str], ...]] = {
    _TREASURY_CURVE_NAME: (
        ("china_treasury_1y", "1年"),
        ("china_treasury_3y", "3年"),
        ("china_treasury_5y", "5年"),
        ("china_treasury_10y", "10年"),
        ("china_treasury_30y", "30年"),
    ),
    _AAA_MTN_CURVE_NAME: (
        ("china_aaa_mtn_3y", "3年"),
        ("china_aaa_mtn_5y", "5年"),
    ),
}


def _to_valid_float(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(value) or math.isinf(value)) else value


def _parse_date_token(raw: str) -> date:
    token = str(raw).strip()
    if len(token) == 8 and token.isdigit():
        return date(int(token[:4]), int(token[4:6]), int(token[6:8]))
    return date.fromisoformat(token[:10])


def _iter_date_chunks(
    start_dt: date,
    end_dt: date,
    *,
    max_span_days: int = _CHINA_BOND_MAX_WINDOW_DAYS,
) -> List[Tuple[date, date]]:
    if start_dt > end_dt:
        return []
    chunks: List[Tuple[date, date]] = []
    cursor = start_dt
    while cursor <= end_dt:
        chunk_end = min(cursor + timedelta(days=max_span_days), end_dt)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return chunks


def _parse_bond_zh_us_frame(df: Any) -> Dict[str, List[Dict[str, Any]]]:
    if df is None or getattr(df, "empty", True):
        return {}
    date_col = next((c for c in _DATE_COLUMNS if c in df.columns), None)
    if date_col is None:
        logger.warning("bond_zh_us_yield_em columns unexpected: %s", list(df.columns))
        return {}
    active_cols: List[Tuple[str, str]] = []
    for series_id, candidates in _ZH_US_COLUMN_MAP:
        col = next((c for c in candidates if c in df.columns), None)
        if col is not None:
            active_cols.append((series_id, col))
    if not active_cols:
        logger.warning("bond_zh_us_yield_em missing CN yield columns: %s", list(df.columns))
        return {}

    result: Dict[str, List[Dict[str, Any]]] = {sid: [] for sid, _ in active_cols}
    total_rows = len(df)
    for index, (_, row) in enumerate(df.iterrows(), start=1):
        raw_date = row.get(date_col)
        if raw_date is None:
            continue
        obs_date = str(raw_date)[:10]
        for series_id, col_name in active_cols:
            value = _to_valid_float(row.get(col_name))
            if value is not None:
                result[series_id].append({"observation_date": obs_date, "value": value})
        if index % _PROGRESS_LOG_EVERY == 0 or index == total_rows:
            logger.info(
                "[RiskFreeRate] parsed bond_zh_us_yield_em %s/%s rows",
                index,
                total_rows,
            )
    return {sid: rows for sid, rows in result.items() if rows}


def _parse_bond_china_yield_frame(df: Any) -> Dict[str, List[Dict[str, Any]]]:
    if df is None or getattr(df, "empty", True):
        return {}
    date_col = next((c for c in _DATE_COLUMNS if c in df.columns), None)
    if date_col is None or _CHINA_BOND_CURVE_NAME_COL not in df.columns:
        logger.warning("bond_china_yield columns unexpected: %s", list(df.columns))
        return {}
    result: Dict[str, List[Dict[str, Any]]] = {}
    for _, row in df.iterrows():
        curve_name = str(row.get(_CHINA_BOND_CURVE_NAME_COL) or "").strip()
        mappings = _CHINA_BOND_CURVE_MAP.get(curve_name)
        if not mappings:
            continue
        raw_date = row.get(date_col)
        if raw_date is None:
            continue
        obs_date = str(raw_date)[:10]
        for series_id, col_name in mappings:
            if col_name not in df.columns:
                continue
            value = _to_valid_float(row.get(col_name))
            if value is not None:
                result.setdefault(series_id, []).append(
                    {"observation_date": obs_date, "value": value}
                )
    return result


def fetch_bond_zh_us_yield_multi_tenor(
    start_date: Optional[str] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """拉取中国国债 2Y/5Y/10Y/30Y 收益率序列; 失败返回空字典。"""
    started = time.monotonic()
    logger.info("[RiskFreeRate] fetch_bond_zh_us_yield_multi_tenor start_date=%s", start_date)
    try:
        import akshare as ak  # type: ignore

        if start_date:
            compact = _parse_date_token(start_date).strftime("%Y%m%d")
            df = ak.bond_zh_us_yield_em(start_date=compact)
        else:
            df = ak.bond_zh_us_yield_em()
    except Exception as exc:  # pragma: no cover - 网络/源不可用
        logger.warning("fetch_bond_zh_us_yield_multi_tenor failed: %s", exc)
        return {}

    parsed = _parse_bond_zh_us_frame(df)
    logger.info(
        "[RiskFreeRate] fetch_bond_zh_us_yield_multi_tenor done: %s series in %.1fs",
        len(parsed),
        time.monotonic() - started,
    )
    return parsed


def fetch_bond_china_yield_multi_tenor(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    lookback_days: int = 30,
) -> Dict[str, List[Dict[str, Any]]]:
    """分片拉取中债国债曲线 (1Y/3Y 等) 与 AAA 中短票曲线 (3Y/5Y); 失败返回空字典。"""
    resolved_end = _parse_date_token(end_date) if end_date else get_shanghai_time().date()
    if start_date:
        resolved_start = _parse_date_token(start_date)
    else:
        resolved_start = resolved_end - timedelta(days=max(1, int(lookback_days)))

    chunks = _iter_date_chunks(resolved_start, resolved_end)
    if not chunks:
        return {}

    started = time.monotonic()
    merged: Dict[str, Dict[str, Dict[str, Any]]] = {}
    try:
        import akshare as ak  # type: ignore
    except Exception as exc:  # pragma: no cover
        logger.warning("fetch_bond_china_yield_multi_tenor import failed: %s", exc)
        return {}

    for chunk_start, chunk_end in chunks:
        try:
            df = ak.bond_china_yield(
                start_date=chunk_start.strftime("%Y%m%d"),
                end_date=chunk_end.strftime("%Y%m%d"),
            )
            chunk_parsed = _parse_bond_china_yield_frame(df)
            for series_id, rows in chunk_parsed.items():
                bucket = merged.setdefault(series_id, {})
                for row in rows:
                    bucket[row["observation_date"]] = row
        except Exception as exc:  # pragma: no cover - 单片失败继续
            logger.warning(
                "fetch_bond_china_yield_multi_tenor chunk %s..%s failed: %s",
                chunk_start.isoformat(),
                chunk_end.isoformat(),
                exc,
            )

    result = {
        series_id: [bucket[d] for d in sorted(bucket)]
        for series_id, bucket in merged.items()
        if bucket
    }
    logger.info(
        "[RiskFreeRate] fetch_bond_china_yield_multi_tenor done: %s chunks, %s series in %.1fs",
        len(chunks),
        len(result),
        time.monotonic() - started,
    )
    return result


def fetch_china_treasury_10y() -> List[Dict[str, Any]]:
    """拉取中国 10Y 国债收益率序列; 失败返回空列表。"""
    multi = fetch_bond_zh_us_yield_multi_tenor()
    return list(multi.get("china_treasury_10y", []))


def _resolve_fetched_at_iso(data_as_of: Optional[str]) -> str:
    fetched_at = datetime.fromisoformat(data_as_of) if data_as_of else get_shanghai_time()
    if fetched_at.tzinfo is None:
        fetched_at = fetched_at.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return fetched_at.isoformat()


class RiskFreeRateSyncService:
    """把无风险利率及多期限国债/AAA 信用收益率序列写入 research 存储。"""

    def __init__(
        self,
        storage: Any,
        *,
        fetcher: Callable[[], List[Dict[str, Any]]] = fetch_china_treasury_10y,
        series_meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._storage = storage
        self._fetcher = fetcher
        self._series_meta = dict(series_meta or CHINA_TREASURY_10Y)

    def _sync_single_series(
        self,
        series_meta: Dict[str, Any],
        observations: List[Dict[str, Any]],
        fetched_at_iso: str,
    ) -> Dict[str, Any]:
        series_id = series_meta["series_id"]
        started = time.monotonic()
        meta = dict(series_meta)
        existing = next(
            (
                row
                for row in self._storage.list_risk_free_rate_series()
                if row["series_id"] == series_id
            ),
            None,
        )
        # Preserve prior data_as_of until observation writes finish completely.
        meta["data_as_of"] = existing.get("data_as_of") if existing else None
        self._storage.upsert_risk_free_rate_series(meta)

        prepared = []
        for obs in observations:
            item = dict(obs)
            item.setdefault("source", meta.get("source"))
            item.setdefault("source_mode", meta.get("source_mode"))
            item["data_as_of"] = fetched_at_iso
            prepared.append(item)

        written = 0
        total = len(prepared)
        for start in range(0, total, _WRITE_CHUNK_SIZE):
            chunk = prepared[start : start + _WRITE_CHUNK_SIZE]
            written += self._storage.upsert_risk_free_rate_observations(series_id, chunk)
            logger.info(
                "[RiskFreeRate] sync series_id=%s write progress %s/%s",
                series_id,
                written,
                total,
            )

        if prepared:
            if written != len(prepared):
                raise RuntimeError("Risk-free-rate observation writes did not complete")
            self._storage.upsert_risk_free_rate_series(
                {**meta, "data_as_of": fetched_at_iso}
            )
        elapsed = time.monotonic() - started
        sorted_dates = sorted(obs["observation_date"] for obs in prepared) if prepared else []
        latest_obs = max(prepared, key=lambda o: o["observation_date"]) if prepared else None
        return {
            "series_id": series_id,
            "fetched": total,
            "written": written,
            "status": "ok" if prepared else "empty",
            "elapsed_seconds": round(elapsed, 1),
            "earliest_date": sorted_dates[0] if sorted_dates else None,
            "latest_date": sorted_dates[-1] if sorted_dates else None,
            "latest_value": latest_obs.get("value") if latest_obs else None,
        }

    def sync(self, *, data_as_of: Optional[str] = None) -> Dict[str, Any]:
        series_id = self._series_meta["series_id"]
        logger.info("[RiskFreeRate] sync start series_id=%s", series_id)
        observations = self._fetcher()
        fetched_at_iso = _resolve_fetched_at_iso(data_as_of)
        result = self._sync_single_series(self._series_meta, observations, fetched_at_iso)
        logger.info(
            "[RiskFreeRate] sync done series_id=%s fetched=%s written=%s elapsed=%.1fs",
            series_id,
            result["fetched"],
            result["written"],
            result["elapsed_seconds"],
        )
        return result

    def sync_yield_curve(
        self,
        *,
        data_as_of: Optional[str] = None,
        include_multi_tenor: bool = True,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        lookback_days: int = 30,
        multi_tenor_fetcher: Optional[Callable[[], Dict[str, List[Dict[str, Any]]]]] = None,
        china_bond_fetcher: Optional[
            Callable[[Optional[str], Optional[str], int], Dict[str, List[Dict[str, Any]]]]
        ] = None,
    ) -> Dict[str, Any]:
        """同步 10Y 主序列以及多期限国债 (1Y/2Y/3Y/5Y/30Y) 与 AAA 中短票 (3Y/5Y)。"""
        if not include_multi_tenor:
            return self.sync(data_as_of=data_as_of)

        started = time.monotonic()
        fetched_at_iso = _resolve_fetched_at_iso(data_as_of)
        by_series: Dict[str, List[Dict[str, Any]]] = {}

        if multi_tenor_fetcher is not None:
            by_series.update(multi_tenor_fetcher() or {})
        elif self._fetcher is not fetch_china_treasury_10y:
            primary_id = self._series_meta["series_id"]
            by_series[primary_id] = list(self._fetcher() or [])
        else:
            by_series.update(fetch_bond_zh_us_yield_multi_tenor(start_date=start_date))

        cb_data: Dict[str, List[Dict[str, Any]]] = {}
        try:
            if china_bond_fetcher is not None:
                cb_data = china_bond_fetcher(start_date, end_date, lookback_days) or {}
            else:
                cb_data = fetch_bond_china_yield_multi_tenor(
                    start_date=start_date,
                    end_date=end_date,
                    lookback_days=lookback_days,
                )
        except Exception as exc:
            logger.warning(
                "[RiskFreeRate] secondary bond_china_yield source failed (graceful degradation): %s",
                exc,
            )

        for series_id, rows in cb_data.items():
            if not rows:
                continue
            if series_id not in by_series or not by_series[series_id]:
                by_series[series_id] = list(rows)
            else:
                # Merge without overriding primary bond_zh_us_yield_em dates.
                merged = {r["observation_date"]: r for r in rows}
                for r in by_series[series_id]:
                    merged[r["observation_date"]] = r
                by_series[series_id] = [merged[d] for d in sorted(merged)]

        series_results: Dict[str, Dict[str, Any]] = {}
        total_written = 0
        for series_id, meta in CHINA_YIELD_CURVE_SERIES.items():
            obs = by_series.get(series_id)
            if series_id == self._series_meta["series_id"] or obs is not None:
                res = self._sync_single_series(meta, list(obs or []), fetched_at_iso)
                series_results[series_id] = res
                total_written += int(res["written"])

        primary_res = dict(
            series_results.get(
                self._series_meta["series_id"],
                {
                    "series_id": self._series_meta["series_id"],
                    "fetched": 0,
                    "written": 0,
                    "status": "empty",
                    "earliest_date": None,
                    "latest_date": None,
                    "latest_value": None,
                },
            )
        )
        primary_res["elapsed_seconds"] = round(time.monotonic() - started, 1)
        primary_res["multi_tenor_series"] = series_results
        primary_res["total_written"] = total_written
        return primary_res


__all__ = [
    "CHINA_TREASURY_10Y",
    "CHINA_YIELD_CURVE_SERIES",
    "RiskFreeRateSyncService",
    "fetch_bond_china_yield_multi_tenor",
    "fetch_bond_zh_us_yield_multi_tenor",
    "fetch_china_treasury_10y",
]
