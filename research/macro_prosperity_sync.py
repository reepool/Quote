"""PIT China macro prosperity series sync into ``interests.db``.

Ingests 8 official NBS/PBoC macro indicators via lazy AkShare fetchers with
conservative statutory ``published_at`` release dates (zero lookahead bias):
- NBS PMI (manufacturing, non-manufacturing): month-end of reference month
- NBS CPI / PPI YoY: 15th of following month
- PBoC M1 / M2 / TSF flow: 16th of following month
- NBS Industrial Value-Added YoY: 20th of following month
"""

from __future__ import annotations

import calendar
import hashlib
import json
import logging
import math
import re
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

from research.repositories.schemas.interests_schema import ensure_macro_prosperity_tables
from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)

_PUBLISHED_AT_BASIS = "conservative_statutory_release_schedule"
_MONTH_RE = re.compile(r"(\d{4})\D*?(\d{1,2})")

MACRO_PROSPERITY_SERIES: Dict[str, Dict[str, Any]] = {
    "cn_pmi_manufacturing": {
        "series_id": "cn_pmi_manufacturing",
        "name": "中国制造业采购经理指数(PMI)",
        "indicator_type": "growth",
        "frequency": "monthly",
        "unit": "index_50",
        "release_lag_policy": "month_end",
        "source": "akshare",
        "source_profile": "akshare.macro_china_pmi",
    },
    "cn_pmi_non_manufacturing": {
        "series_id": "cn_pmi_non_manufacturing",
        "name": "中国非制造业商务活动指数(PMI)",
        "indicator_type": "growth",
        "frequency": "monthly",
        "unit": "index_50",
        "release_lag_policy": "month_end",
        "source": "akshare",
        "source_profile": "akshare.macro_china_pmi",
    },
    "cn_cpi_yoy": {
        "series_id": "cn_cpi_yoy",
        "name": "中国居民消费价格指数(CPI)同比",
        "indicator_type": "inflation",
        "frequency": "monthly",
        "unit": "percent_yoy",
        "release_lag_policy": "next_month_day_15",
        "source": "akshare",
        "source_profile": "akshare.macro_china_cpi",
    },
    "cn_ppi_yoy": {
        "series_id": "cn_ppi_yoy",
        "name": "中国工业生产者出厂价格指数(PPI)同比",
        "indicator_type": "inflation",
        "frequency": "monthly",
        "unit": "percent_yoy",
        "release_lag_policy": "next_month_day_15",
        "source": "akshare",
        "source_profile": "akshare.macro_china_ppi",
    },
    "cn_industrial_value_added_yoy": {
        "series_id": "cn_industrial_value_added_yoy",
        "name": "中国规模以上工业增加值同比",
        "indicator_type": "growth",
        "frequency": "monthly",
        "unit": "percent_yoy",
        "release_lag_policy": "next_month_day_20",
        "source": "akshare",
        "source_profile": "akshare.macro_china_industrial_value_added",
    },
    "cn_m1_yoy": {
        "series_id": "cn_m1_yoy",
        "name": "中国货币供应量M1同比",
        "indicator_type": "credit",
        "frequency": "monthly",
        "unit": "percent_yoy",
        "release_lag_policy": "next_month_day_16",
        "source": "akshare",
        "source_profile": "akshare.macro_china_money_supply_em",
    },
    "cn_m2_yoy": {
        "series_id": "cn_m2_yoy",
        "name": "中国货币供应量M2同比",
        "indicator_type": "credit",
        "frequency": "monthly",
        "unit": "percent_yoy",
        "release_lag_policy": "next_month_day_16",
        "source": "akshare",
        "source_profile": "akshare.macro_china_money_supply_em",
    },
    "cn_social_financing_flow": {
        "series_id": "cn_social_financing_flow",
        "name": "中国社会融资规模增量",
        "indicator_type": "credit",
        "frequency": "monthly",
        "unit": "cny_100m",
        "release_lag_policy": "next_month_day_16",
        "source": "akshare",
        "source_profile": "akshare.macro_china_social_financing",
    },
}


def _semantic_hash(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _to_valid_float(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    try:
        value = float(str(raw).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(value) or math.isinf(value)) else value


def _normalize_month_period(raw: Any) -> Optional[str]:
    """Normalize '2026年11月份', '202611', '2026-11', '2026-11-01' -> '2026-11'."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if len(text) == 6 and text.isdigit():
        year, month = int(text[:4]), int(text[4:6])
    else:
        match = _MONTH_RE.search(text)
        if not match:
            return None
        year, month = int(match.group(1)), int(match.group(2))
    if not (1900 <= year <= 2200 and 1 <= month <= 12):
        return None
    return f"{year:04d}-{month:02d}"


def compute_conservative_published_at(period: str, policy: str) -> str:
    """Compute conservative statutory release date for a monthly period YYYY-MM."""
    normalized = _normalize_month_period(period)
    if normalized is None:
        raise ValueError(f"invalid monthly period: {period!r}")
    year = int(normalized[:4])
    month = int(normalized[5:7])
    if policy == "month_end":
        last_day = calendar.monthrange(year, month)[1]
        return f"{year:04d}-{month:02d}-{last_day:02d}"
    next_year = year + (1 if month == 12 else 0)
    next_month = 1 if month == 12 else month + 1
    if policy == "next_month_day_15":
        return f"{next_year:04d}-{next_month:02d}-15"
    if policy == "next_month_day_16":
        return f"{next_year:04d}-{next_month:02d}-16"
    if policy == "next_month_day_20":
        return f"{next_year:04d}-{next_month:02d}-20"
    raise ValueError(f"unsupported release_lag_policy: {policy!r}")


def _extract_series_from_frame(
    df: Any,
    period_col: str,
    value_col: str,
    *,
    release_lag_policy: str,
) -> List[Dict[str, Any]]:
    if df is None or getattr(df, "empty", True):
        return []
    if period_col not in df.columns or value_col not in df.columns:
        logger.warning(
            "[MacroProsperity] unexpected columns: need (%s, %s), got %s",
            period_col,
            value_col,
            list(df.columns),
        )
        return []
    by_period: Dict[str, Dict[str, Any]] = {}
    for _, row in df.iterrows():
        period = _normalize_month_period(row.get(period_col))
        value = _to_valid_float(row.get(value_col))
        if period is None or value is None:
            continue
        by_period[period] = {
            "period": period,
            "value": value,
            "published_at": compute_conservative_published_at(period, release_lag_policy),
            "published_at_basis": _PUBLISHED_AT_BASIS,
        }
    return [by_period[p] for p in sorted(by_period)]


def _fetch_pmi_group() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_pmi()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_pmi failed: %s", exc)
        return {}
    return {
        "cn_pmi_manufacturing": _extract_series_from_frame(
            df, "月份", "制造业-指数", release_lag_policy="month_end"
        ),
        "cn_pmi_non_manufacturing": _extract_series_from_frame(
            df, "月份", "非制造业-指数", release_lag_policy="month_end"
        ),
    }


def _fetch_cpi() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_cpi()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_cpi failed: %s", exc)
        return {}
    return {
        "cn_cpi_yoy": _extract_series_from_frame(
            df, "月份", "全国-同比增长", release_lag_policy="next_month_day_15"
        )
    }


def _fetch_ppi() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_ppi()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_ppi failed: %s", exc)
        return {}
    return {
        "cn_ppi_yoy": _extract_series_from_frame(
            df, "月份", "当月同比增长", release_lag_policy="next_month_day_15"
        )
    }


def _fetch_industrial_value_added() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_industrial_value_added()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_industrial_value_added failed: %s", exc)
        return {}
    return {
        "cn_industrial_value_added_yoy": _extract_series_from_frame(
            df, "月份", "同比增长", release_lag_policy="next_month_day_20"
        )
    }


def _fetch_money_supply_group() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_money_supply_em()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_money_supply_em failed: %s", exc)
        return {}
    return {
        "cn_m1_yoy": _extract_series_from_frame(
            df, "月份", "货币(M1)-同比增长", release_lag_policy="next_month_day_16"
        ),
        "cn_m2_yoy": _extract_series_from_frame(
            df, "月份", "货币和准货币(M2)-同比增长", release_lag_policy="next_month_day_16"
        ),
    }


def _fetch_social_financing() -> Dict[str, List[Dict[str, Any]]]:
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_social_financing()
    except Exception as exc:  # pragma: no cover
        logger.warning("[MacroProsperity] macro_china_social_financing failed: %s", exc)
        return {}
    return {
        "cn_social_financing_flow": _extract_series_from_frame(
            df, "月份", "社会融资规模增量", release_lag_policy="next_month_day_16"
        )
    }


_DEFAULT_GROUP_FETCHERS: Dict[str, Callable[[], Dict[str, List[Dict[str, Any]]]]] = {
    "pmi": _fetch_pmi_group,
    "cpi": _fetch_cpi,
    "ppi": _fetch_ppi,
    "industrial_value_added": _fetch_industrial_value_added,
    "money_supply": _fetch_money_supply_group,
    "social_financing": _fetch_social_financing,
}

_SERIES_TO_GROUP: Dict[str, str] = {
    "cn_pmi_manufacturing": "pmi",
    "cn_pmi_non_manufacturing": "pmi",
    "cn_cpi_yoy": "cpi",
    "cn_ppi_yoy": "ppi",
    "cn_industrial_value_added_yoy": "industrial_value_added",
    "cn_m1_yoy": "money_supply",
    "cn_m2_yoy": "money_supply",
    "cn_social_financing_flow": "social_financing",
}


def _resolve_interests_db_path(target: Any) -> Path:
    if isinstance(target, (str, Path)):
        return Path(target)
    db_path = getattr(target, "interests_db_path", None)
    if db_path:
        return Path(db_path)
    raise ValueError("Cannot resolve interests_db_path from provided target")


def _resolve_data_as_of(data_as_of: Optional[str]) -> str:
    dt = datetime.fromisoformat(data_as_of) if data_as_of else get_shanghai_time()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return dt.isoformat()


class MacroProsperitySyncService:
    """Idempotently sync PIT China macro prosperity series into ``interests.db``."""

    def __init__(
        self,
        interests_db_path_or_storage: Any,
        *,
        fetchers: Optional[Mapping[str, Callable[[], Any]]] = None,
    ) -> None:
        self._db_path = _resolve_interests_db_path(interests_db_path_or_storage)
        self._custom_fetchers = dict(fetchers) if fetchers is not None else None

    def _collect_observations(
        self, target_ids: Sequence[str]
    ) -> tuple[Dict[str, List[Dict[str, Any]]], List[str]]:
        collected: Dict[str, List[Dict[str, Any]]] = {}
        failed: List[str] = []
        if self._custom_fetchers is not None:
            for sid in target_ids:
                fn = self._custom_fetchers.get(sid)
                if fn is None:
                    continue
                try:
                    raw = fn() or []
                    if isinstance(raw, Mapping):
                        rows = list(raw.get(sid, []))
                    else:
                        rows = list(raw)
                    collected[sid] = rows
                except Exception as exc:
                    logger.warning("[MacroProsperity] fetcher failed for %s: %s", sid, exc)
                    failed.append(sid)
            return collected, failed

        needed_groups = sorted({_SERIES_TO_GROUP[sid] for sid in target_ids if sid in _SERIES_TO_GROUP})
        for group_name in needed_groups:
            fn = _DEFAULT_GROUP_FETCHERS[group_name]
            try:
                group_data = fn() or {}
                for sid, rows in group_data.items():
                    if sid in target_ids:
                        collected[sid] = list(rows or [])
            except Exception as exc:
                logger.warning("[MacroProsperity] group %s failed: %s", group_name, exc)
                for sid in target_ids:
                    if _SERIES_TO_GROUP.get(sid) == group_name:
                        failed.append(sid)
        return collected, failed

    def sync(
        self,
        *,
        data_as_of: Optional[str] = None,
        series_ids: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        fetched_at_iso = _resolve_data_as_of(data_as_of)
        now_iso = get_shanghai_time().isoformat()
        target_ids = (
            [sid for sid in series_ids if sid in MACRO_PROSPERITY_SERIES]
            if series_ids
            else list(MACRO_PROSPERITY_SERIES.keys())
        )
        observed, failed_series = self._collect_observations(target_ids)

        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self._db_path), timeout=60.0)
        conn.row_factory = sqlite3.Row
        total_fetched = 0
        total_inserted = 0
        total_updated = 0
        total_unchanged = 0
        series_results: Dict[str, Dict[str, Any]] = {}

        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
            ensure_macro_prosperity_tables(conn)

            for sid in target_ids:
                meta = MACRO_PROSPERITY_SERIES[sid]
                raw_rows = observed.get(sid, [])
                inserted = 0
                updated = 0
                unchanged = 0
                earliest: Optional[str] = None
                latest: Optional[str] = None
                latest_value: Optional[float] = None

                # Preserve existing data_as_of if this run fetched zero rows.
                existing_series = conn.execute(
                    "SELECT row_hash, row_version, data_as_of FROM macro_prosperity_series WHERE series_id = ?",
                    (sid,),
                ).fetchone()
                series_as_of = (
                    fetched_at_iso
                    if raw_rows
                    else (existing_series["data_as_of"] if existing_series else None)
                )
                series_payload = {
                    "series_id": sid,
                    "name": meta["name"],
                    "indicator_type": meta["indicator_type"],
                    "frequency": meta["frequency"],
                    "unit": meta["unit"],
                    "release_lag_policy": meta["release_lag_policy"],
                    "source": meta["source"],
                    "source_profile": meta["source_profile"],
                    "data_as_of": series_as_of,
                }
                s_hash = _semantic_hash(series_payload)
                s_changed = existing_series is None or existing_series["row_hash"] != s_hash
                s_version = (
                    1
                    if existing_series is None
                    else int(existing_series["row_version"] or 1) + int(s_changed)
                )
                conn.execute(
                    """
                    INSERT INTO macro_prosperity_series (
                        series_id, name, indicator_type, frequency, unit,
                        release_lag_policy, source, source_profile, data_as_of,
                        row_hash, row_version, created_at, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(series_id) DO UPDATE SET
                        name=excluded.name,
                        indicator_type=excluded.indicator_type,
                        frequency=excluded.frequency,
                        unit=excluded.unit,
                        release_lag_policy=excluded.release_lag_policy,
                        source=excluded.source,
                        source_profile=excluded.source_profile,
                        data_as_of=excluded.data_as_of,
                        row_hash=excluded.row_hash,
                        row_version=excluded.row_version,
                        updated_at=excluded.updated_at
                    """,
                    (
                        sid,
                        meta["name"],
                        meta["indicator_type"],
                        meta["frequency"],
                        meta["unit"],
                        meta["release_lag_policy"],
                        meta["source"],
                        meta["source_profile"],
                        series_as_of,
                        s_hash,
                        s_version,
                        now_iso,
                        now_iso,
                    ),
                )

                for row in raw_rows:
                    period = _normalize_month_period(row.get("period"))
                    value = _to_valid_float(row.get("value"))
                    if period is None or value is None:
                        continue
                    pub_at = row.get("published_at") or compute_conservative_published_at(
                        period, meta["release_lag_policy"]
                    )
                    pub_str = str(pub_at)[:10]
                    pub_basis = str(row.get("published_at_basis") or _PUBLISHED_AT_BASIS)
                    src = str(row.get("source") or meta["source"])
                    src_profile = str(row.get("source_profile") or meta["source_profile"])
                    rev_id = str(row.get("revision_id") or "latest")
                    obs_payload = {
                        "series_id": sid,
                        "period": period,
                        "source_profile": src_profile,
                        "revision_id": rev_id,
                        "value": value,
                        "published_at": pub_str,
                        "published_at_basis": pub_basis,
                        "source": src,
                    }
                    r_hash = _semantic_hash(obs_payload)
                    existing_obs = conn.execute(
                        """
                        SELECT row_hash, row_version
                        FROM macro_prosperity_observations
                        WHERE series_id = ? AND period = ? AND source_profile = ? AND revision_id = ?
                        """,
                        (sid, period, src_profile, rev_id),
                    ).fetchone()
                    if existing_obs is None:
                        conn.execute(
                            """
                            INSERT INTO macro_prosperity_observations (
                                series_id, period, source_profile, revision_id,
                                value, published_at, published_at_basis, source,
                                data_as_of, row_hash, row_version, created_at, updated_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                            """,
                            (
                                sid,
                                period,
                                src_profile,
                                rev_id,
                                value,
                                pub_str,
                                pub_basis,
                                src,
                                fetched_at_iso,
                                r_hash,
                                1,
                                now_iso,
                                now_iso,
                            ),
                        )
                        inserted += 1
                    elif existing_obs["row_hash"] != r_hash:
                        conn.execute(
                            """
                            UPDATE macro_prosperity_observations
                            SET value=?, published_at=?, published_at_basis=?, source=?,
                                data_as_of=?, row_hash=?, row_version=?, updated_at=?
                            WHERE series_id=? AND period=? AND source_profile=? AND revision_id=?
                            """,
                            (
                                value,
                                pub_str,
                                pub_basis,
                                src,
                                fetched_at_iso,
                                r_hash,
                                int(existing_obs["row_version"] or 1) + 1,
                                now_iso,
                                sid,
                                period,
                                src_profile,
                                rev_id,
                            ),
                        )
                        updated += 1
                    else:
                        unchanged += 1

                    if earliest is None or period < earliest:
                        earliest = period
                    if latest is None or period >= latest:
                        latest = period
                        latest_value = value

                fetched_count = inserted + updated + unchanged
                total_fetched += fetched_count
                total_inserted += inserted
                total_updated += updated
                total_unchanged += unchanged
                series_results[sid] = {
                    "status": (
                        "failed"
                        if sid in failed_series
                        else ("ok" if fetched_count > 0 else "empty")
                    ),
                    "fetched": fetched_count,
                    "inserted": inserted,
                    "updated": updated,
                    "unchanged": unchanged,
                    "earliest_period": earliest,
                    "latest_period": latest,
                    "latest_value": latest_value,
                }
            conn.commit()
        finally:
            conn.close()

        elapsed = round(time.monotonic() - started, 2)
        if failed_series and total_fetched == 0:
            status = "failed"
        elif failed_series:
            status = "partial"
        elif total_fetched > 0:
            status = "ok"
        else:
            status = "empty"

        return {
            "status": status,
            "series_synced": len([r for r in series_results.values() if r["status"] == "ok"]),
            "series_results": series_results,
            "total_fetched": total_fetched,
            "total_inserted": total_inserted,
            "total_updated": total_updated,
            "total_unchanged": total_unchanged,
            "failed_series": failed_series,
            "elapsed_seconds": elapsed,
        }


__all__ = [
    "MACRO_PROSPERITY_SERIES",
    "MacroProsperitySyncService",
    "compute_conservative_published_at",
]
