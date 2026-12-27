"""pytdxdata 数据源适配器 (BaseDataSource 实现)。

定位:
  - 作为独立新数据源与 pytdx 中短期并存，遵循 pytdx 业务标准:
    1. A 股 (SSE/SZSE/BSE) 非复权日线 (Adjust.NONE, vol 已是精确股数 ×1, turnover=None)
    2. count= 有界拉取 + 长假容忍 pre_close 回看，规避日期区间 year=0 已知问题
    3. 短期批量走多连接 TCP 流水线 (按请求侧显式字典分组)，长窗口自动回落逐只并保持故障隔离
    4. XDXR 除权事件单位归一化 (每 10 股) + 异步预取后复用 TdxFactorEngine (零同步网络 I/O)
    5. 底层委托 PytdxDataRuntime，支持注入共享运行时以供未来港股/研究/高频扩展复用连接池
"""

from __future__ import annotations

import logging
import math
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

from utils.date_utils import get_shanghai_time

from .base_source import BaseDataSource, RateLimitConfig
from .pytdxdata_client import (
    DEFAULT_CACHE_DIR,
    PytdxDataRuntime,
    _as_date,
    convert_bars_to_quotes,
    estimate_daily_bar_count,
    is_valid_daily_bar,
    normalize_xdxr_record,
    parse_a_share_market_code,
    parse_bar_datetime,
    to_pytdxdata_symbol,
)

pytdxdata_logger = logging.getLogger("pytdxdata_source")

STOCK_PREFIXES: dict[str, tuple[str, ...]] = {
    "SZSE": ("000", "001", "002", "003", "300", "301"),
    "SSE": ("600", "601", "603", "605", "688", "689"),
}

_BATCH_PIPELINE_MAX_COUNT = 60
_MAX_DAILY_COUNT = 12000


def _is_transport_exception(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return True
    name = type(exc).__name__.lower()
    if any(token in name for token in ("timeout", "connection", "pool", "socket")):
        return True
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            "timeout",
            "timed out",
            "connection refused",
            "connection reset",
            "broken pipe",
            "connect call failed",
            "无法连接",
            "尚未初始化",
        )
    )


class PytdxDataSource(BaseDataSource):
    """基于 pytdxdata 的纯异步通达信行情数据源。"""

    def __init__(
        self,
        name: str,
        rate_limit_config: Optional[RateLimitConfig] = None,
        config: Optional[Dict[str, Any]] = None,
        runtime: Optional[PytdxDataRuntime] = None,
    ) -> None:
        super().__init__(name, rate_limit_config)
        self.source_config = dict(config or {})
        self.supported_exchanges = ["SSE", "SZSE", "BSE"]
        self.last_fetch_diagnostic: Dict[str, Any] = {}
        self._batch_pipeline_max_count = int(
            self.source_config.get("batch_pipeline_max_count", _BATCH_PIPELINE_MAX_COUNT)
        )

        self._owns_runtime = runtime is None
        cache_dir = self.source_config.get("cache_dir") or DEFAULT_CACHE_DIR
        self.runtime = runtime or PytdxDataRuntime(
            cache_dir=cache_dir,
            enable_disk_cache=bool(self.source_config.get("enable_disk_cache", False)),
            timeout=float(self.source_config.get("timeout_sec", 5.0)),
            pool_min=int(self.source_config.get("pool_min", 3)),
            pool_max=int(self.source_config.get("pool_max", 12)),
            std_pool_cap=int(self.source_config.get("std_pool_cap", 4)),
            mac_pool_cap=int(self.source_config.get("mac_pool_cap", 2)),
            ex_pool_cap=int(self.source_config.get("ex_pool_cap", 2)),
            max_inflight=int(self.source_config.get("max_inflight", 32)),
            port=int(self.source_config.get("port", 7709)),
            standard_servers=self.source_config.get("standard_servers"),
            mac_servers=self.source_config.get("mac_servers"),
            ex_servers=self.source_config.get("ex_servers"),
        )
        self.factor_engine: Any = None

    def _allowed_exchanges(self) -> set[str]:
        exchanges = self.supported_exchanges or ["SSE", "SZSE", "BSE"]
        return {str(ex).strip().upper() for ex in exchanges if ex}

    async def _initialize_impl(self) -> None:
        if not self.runtime.is_started:
            await self.runtime.start()
        elif not await self.runtime.health_check():
            raise ConnectionError("pytdxdata 共享运行时健康检查失败")

        try:
            from .tdx_factor_engine import TdxFactorEngine

            self.factor_engine = TdxFactorEngine()
        except ImportError:
            pytdxdata_logger.warning("[%s] 因子引擎模块未找到, 跳过", self.name)

    async def health_check(self) -> bool:
        try:
            return await self.runtime.health_check()
        except Exception as exc:
            pytdxdata_logger.error("[%s] 健康检查失败: %s", self.name, exc)
            return False

    async def _reconnect(self) -> bool:
        return await self.runtime.reconnect()

    async def close(self) -> None:
        if self._owns_runtime:
            await self.runtime.close()
        self.is_initialized = False
        pytdxdata_logger.info("[%s] 数据源已关闭", self.name)

    async def _invalidate_kline_if_current(
        self,
        end_date: datetime | date,
        instrument_id: Optional[str] = None,
    ) -> None:
        shanghai_today = get_shanghai_time().date()
        if _as_date(end_date) < shanghai_today:
            return
        if instrument_id is not None:
            try:
                market, code = parse_a_share_market_code(instrument_id)
            except ValueError:
                await self.runtime.invalidate_cache("kline")
                return
            await self.runtime.invalidate_cache("kline", market=market, code=code)
        else:
            await self.runtime.invalidate_cache("kline")

    async def _fetch_daily_bars_count_bounded(
        self,
        psym: str,
        start_date: datetime | date,
        end_date: datetime | date,
    ) -> List[Any]:
        from pytdxdata.models import Adjust, KlinePeriod

        client = self.runtime.get_client()
        count = estimate_daily_bar_count(start_date, end_date)
        lookback_target = _as_date(start_date) - timedelta(days=15)

        bars = await client.get_bars(
            psym,
            KlinePeriod.DAY,
            count=count,
            adjust=Adjust.NONE,
        )
        if not bars:
            return []

        # 若返回根数打满请求上限且最早日期尚未覆盖到回看目标，有界扩容一次
        while len(bars) >= count and count < _MAX_DAILY_COUNT:
            valid_dates = [
                dt for bar in bars if (dt := parse_bar_datetime(bar)) is not None
            ]
            if not valid_dates or min(valid_dates).date() <= lookback_target:
                break
            count = min(_MAX_DAILY_COUNT, count * 2)
            bars = await client.get_bars(
                psym,
                KlinePeriod.DAY,
                count=count,
                adjust=Adjust.NONE,
            )
            if not bars:
                return []

        return list(bars)

    async def get_daily_data(
        self,
        instrument_id: str,
        symbol: str,
        start_date: datetime,
        end_date: datetime,
        instrument_type: str = "stock",
        source_symbol: str = "",
    ) -> List[Dict[str, Any]]:
        """获取非复权日线数据 (精确股数 vol×1, turnover=None)。"""
        self.last_fetch_diagnostic = {}
        if _as_date(start_date) > _as_date(end_date):
            self.last_fetch_diagnostic = {
                "connection_unhealthy": False,
                "reason": "invalid_date_range",
            }
            return []
        try:
            psym = to_pytdxdata_symbol(
                instrument_id, allowed_exchanges=self._allowed_exchanges()
            )
        except ValueError as exc:
            pytdxdata_logger.warning("[%s] 跳过不支持的 ID %s: %s", self.name, instrument_id, exc)
            self.last_fetch_diagnostic = {
                "connection_unhealthy": False,
                "reason": "unsupported_instrument_id",
            }
            return []

        await self.rate_limiter.acquire()
        await self._invalidate_kline_if_current(end_date, instrument_id)

        try:
            bars = await self._fetch_daily_bars_count_bounded(psym, start_date, end_date)
        except Exception as exc:
            if _is_transport_exception(exc):
                self.last_fetch_diagnostic = {
                    "connection_unhealthy": True,
                    "reason": "transport_error",
                    "error": str(exc),
                }
                raise ConnectionError(f"pytdxdata 获取日线传输失败 ({instrument_id}): {exc}") from exc
            pytdxdata_logger.warning(
                "[%s] 获取日线数据级异常 (%s): %s", self.name, instrument_id, exc
            )
            self.last_fetch_diagnostic = {
                "connection_unhealthy": False,
                "reason": "data_error",
                "error": str(exc),
            }
            return []

        has_valid_bars = bool(bars) and any(is_valid_daily_bar(bar) for bar in bars)
        if not has_valid_bars:
            healthy = await self.runtime.health_check()
            if not healthy:
                self.last_fetch_diagnostic = {
                    "connection_unhealthy": True,
                    "reason": "empty_on_unhealthy_runtime" if not bars else "unparseable_on_unhealthy_runtime",
                }
                raise ConnectionError(f"pytdxdata 日线无有效数据且健康探针失败 ({instrument_id})")
            self.last_fetch_diagnostic = {
                "connection_unhealthy": False,
                "reason": "empty_on_healthy_connection" if not bars else "unparseable_on_healthy_connection",
            }
            return []

        return convert_bars_to_quotes(
            bars,
            instrument_id,
            start_date,
            end_date,
            source_name="pytdxdata",
        )

    async def get_daily_data_batch(
        self,
        instruments: List[Dict[str, Any]],
        start_date: datetime,
        end_date: datetime,
        batch_size: int = 50,
    ) -> List[Dict[str, Any]]:
        """批量获取日线数据: 短期窗口走多连接流水线，长窗口或失败回落逐只并隔离故障。"""
        if not instruments or _as_date(start_date) > _as_date(end_date):
            return []

        count = estimate_daily_bar_count(start_date, end_date)
        if count > self._batch_pipeline_max_count or len(instruments) < 2:
            return await self._get_daily_data_batch_sequential(
                instruments, start_date, end_date
            )

        from pytdxdata.models import Adjust, KlinePeriod

        client = self.runtime.get_client()
        allowed = self._allowed_exchanges()
        all_quotes: List[Dict[str, Any]] = []
        chunk_size = max(1, int(batch_size))

        for idx in range(0, len(instruments), chunk_size):
            chunk = instruments[idx:idx + chunk_size]
            symbol_to_id: Dict[str, str] = {}
            valid_items: List[Tuple[str, Dict[str, Any]]] = []
            for inst in chunk:
                iid = str(inst.get("instrument_id", "") or "")
                try:
                    psym = to_pytdxdata_symbol(iid, allowed_exchanges=allowed)
                except ValueError as exc:
                    pytdxdata_logger.warning("[%s] batch 跳过非法 ID %s: %s", self.name, iid, exc)
                    continue
                psym_key = psym.lower()
                if psym_key in symbol_to_id:
                    continue
                symbol_to_id[psym_key] = iid
                valid_items.append((psym, inst))

            if not valid_items:
                continue

            await self.rate_limiter.acquire()
            if _as_date(end_date) >= get_shanghai_time().date():
                await self.runtime.invalidate_cache("kline")

            try:
                flat_bars = await client.get_bars(
                    [psym for psym, _ in valid_items],
                    KlinePeriod.DAY,
                    count=count,
                    adjust=Adjust.NONE,
                )
            except Exception as exc:
                if _is_transport_exception(exc) and not await self.runtime.health_check():
                    self.last_fetch_diagnostic = {
                        "connection_unhealthy": True,
                        "reason": "transport_error",
                        "error": str(exc),
                    }
                    raise ConnectionError(f"pytdxdata batch 传输失败且连接不健康: {exc}") from exc
                pytdxdata_logger.warning(
                    "[%s] batch 流水线异常，回落逐只抓取 (%d 只): %s",
                    self.name,
                    len(valid_items),
                    exc,
                )
                all_quotes.extend(
                    await self._get_daily_data_batch_sequential(
                        [inst for _, inst in valid_items], start_date, end_date
                    )
                )
                continue

            if not flat_bars:
                if not await self.runtime.health_check():
                    self.last_fetch_diagnostic = {
                        "connection_unhealthy": True,
                        "reason": "empty_on_unhealthy_runtime",
                    }
                    raise ConnectionError("pytdxdata batch 返回空且健康探针失败")
                continue

            grouped: Dict[str, List[Any]] = {iid: [] for iid in symbol_to_id.values()}
            for bar in flat_bars:
                bar_sym = str(getattr(bar, "symbol", "") or "").strip().lower()
                target_iid = symbol_to_id.get(bar_sym)
                if target_iid is not None:
                    grouped[target_iid].append(bar)

            for _, inst in valid_items:
                iid = inst["instrument_id"]
                try:
                    quotes = convert_bars_to_quotes(
                        grouped.get(iid, ()),
                        iid,
                        start_date,
                        end_date,
                        source_name="pytdxdata",
                    )
                    all_quotes.extend(quotes)
                except Exception as exc:
                    pytdxdata_logger.error(
                        "[%s] batch 转换失败 %s: %s", self.name, iid, exc
                    )

        return all_quotes

    async def _get_daily_data_batch_sequential(
        self,
        instruments: List[Dict[str, Any]],
        start_date: datetime,
        end_date: datetime,
    ) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        for inst in instruments:
            iid = inst.get("instrument_id", "")
            try:
                rows = await self.get_daily_data(
                    iid,
                    inst.get("symbol", ""),
                    start_date,
                    end_date,
                    instrument_type=inst.get("type", "stock"),
                    source_symbol=inst.get("source_symbol", ""),
                )
                results.extend(rows)
            except ConnectionError:
                if not self.runtime.is_started or not await self.runtime.health_check():
                    raise
                pytdxdata_logger.error("[%s] batch 逐只抓取连接异常 (池健康, 隔离跳过) %s", self.name, iid)
            except Exception as exc:
                pytdxdata_logger.error("[%s] batch 逐只抓取失败 %s: %s", self.name, iid, exc)
        return results

    async def get_latest_daily_data(
        self, instrument_id: str, symbol: str
    ) -> Dict[str, Any]:
        """获取最新一条非复权日线 (取 2 根以推算 pre_close/change/pct_change)。"""
        try:
            psym = to_pytdxdata_symbol(
                instrument_id, allowed_exchanges=self._allowed_exchanges()
            )
        except ValueError:
            return {}

        from pytdxdata.models import Adjust, KlinePeriod

        await self.rate_limiter.acquire()
        await self._invalidate_kline_if_current(get_shanghai_time(), instrument_id)

        client = self.runtime.get_client()
        try:
            bars = await client.get_bars(
                psym,
                KlinePeriod.DAY,
                count=2,
                adjust=Adjust.NONE,
            )
        except Exception as exc:
            if _is_transport_exception(exc):
                raise ConnectionError(
                    f"pytdxdata 获取最新日线传输失败 ({instrument_id}): {exc}"
                ) from exc
            return {}

        if not bars:
            return {}

        quotes = convert_bars_to_quotes(
            bars,
            instrument_id,
            datetime.min,
            datetime.max,
            source_name="pytdxdata",
        )
        return quotes[-1] if quotes else {}

    async def get_xdxr_events(self, instrument_id: str) -> List[Dict[str, Any]]:
        """获取归一化至每 10 股口径的 XDXR 除权除息事件 (category=1)。"""
        try:
            psym = to_pytdxdata_symbol(
                instrument_id, allowed_exchanges=self._allowed_exchanges()
            )
        except ValueError:
            return []

        await self.rate_limiter.acquire()
        client = self.runtime.get_client()
        try:
            raw_records = await client.get_xdxr(psym)
        except Exception as exc:
            if _is_transport_exception(exc):
                raise ConnectionError(
                    f"pytdxdata 获取 XDXR 传输失败 ({instrument_id}): {exc}"
                ) from exc
            pytdxdata_logger.warning("[%s] 获取 XDXR 异常 (%s): %s", self.name, instrument_id, exc)
            return []

        events: List[Dict[str, Any]] = []
        for record in raw_records or ():
            normalized = normalize_xdxr_record(record, instrument_id)
            if normalized is not None:
                events.append(normalized)
        events.sort(key=lambda item: item["date"])
        return events

    async def get_adjustment_factors(
        self,
        instrument_id: str,
        symbol: str,
        start_date: datetime,
        end_date: datetime,
        pre_close_overrides: Optional[Dict[Any, float]] = None,
    ) -> List[Dict[str, Any]]:
        """异步预取缺失 pre_close 后，以纯内存同步适配器复用 TdxFactorEngine 计算审计因子。"""
        if not self.factor_engine:
            return []

        try:
            market, code = parse_a_share_market_code(instrument_id)
        except ValueError:
            return []

        events = await self.get_xdxr_events(instrument_id)
        if not events:
            return []

        in_range = [
            ev
            for ev in events
            if start_date.date() <= ev["date"].date() <= end_date.date()
        ]
        if not in_range:
            return []

        # 解析已有有效本地 pre_close，仅对缺失事件日期异步预取日线
        override_dates = set()
        for raw_date, raw_val in (pre_close_overrides or {}).items():
            try:
                val = float(raw_val or 0.0)
                if not math.isfinite(val) or val <= 0:
                    continue
                if isinstance(raw_date, datetime):
                    override_dates.add(raw_date.date())
                elif hasattr(raw_date, "year") and hasattr(raw_date, "month") and hasattr(raw_date, "day"):
                    override_dates.add(raw_date)
                else:
                    override_dates.add(datetime.fromisoformat(str(raw_date)[:10]).date())
            except (TypeError, ValueError):
                continue

        missing_dates = [
            ev["date"] for ev in in_range if ev["date"].date() not in override_dates
        ]

        prefetched_bars: List[Dict[str, Any]] = []
        if missing_dates:
            earliest_missing = min(missing_dates)
            latest_missing = max(missing_dates)
            fetch_start = earliest_missing - timedelta(days=35)
            psym = to_pytdxdata_symbol(
                instrument_id, allowed_exchanges=self._allowed_exchanges()
            )
            await self.rate_limiter.acquire()
            await self._invalidate_kline_if_current(latest_missing, instrument_id)
            try:
                raw_bars = await self._fetch_daily_bars_count_bounded(
                    psym, fetch_start, latest_missing
                )
            except Exception as exc:
                if _is_transport_exception(exc):
                    raise ConnectionError(
                        f"pytdxdata 复权因子预取日线传输失败 ({instrument_id}): {exc}"
                    ) from exc
                pytdxdata_logger.warning(
                    "[%s] 复权因子预取日线异常 (%s): %s", self.name, instrument_id, exc
                )
                raw_bars = []

            # 不截断左边界 (datetime.min)，以兼容除权前 >35 天长期停牌的股票；
            # 并按最新 -> 最早倒序排列，与 TdxFactorEngine._build_pre_close_map 翻页语义一致。
            quotes = convert_bars_to_quotes(
                raw_bars,
                instrument_id,
                datetime.min,
                latest_missing,
                source_name="pytdxdata",
            )
            prefetched_bars = [
                {
                    "datetime": q["time"].strftime("%Y-%m-%d"),
                    "close": q["close"],
                }
                for q in reversed(quotes)
            ]

        raw_xdxr_dicts = [
            {
                "year": ev["date"].year,
                "month": ev["date"].month,
                "day": ev["date"].day,
                "category": ev["category"],
                "fenhong": ev["fenhong"],
                "songzhuangu": ev["songzhuangu"],
                "peigu": ev["peigu"],
                "peigujia": ev["peigujia"],
                "suogu": ev["suogu"],
            }
            for ev in events
        ]

        def _memory_get_bars(_k: int, _m: int, _c: str, offset: int, count: int) -> List[Dict[str, Any]]:
            if offset >= len(prefetched_bars):
                return []
            return prefetched_bars[offset:offset + count]

        memory_api = SimpleNamespace(
            get_xdxr_info=lambda _m, _c: raw_xdxr_dicts,
            get_security_bars=_memory_get_bars,
        )
        factors = self.factor_engine.compute_factors(
            memory_api,
            market,
            code,
            instrument_id,
            start_date,
            end_date,
            pre_close_overrides=pre_close_overrides,
        )
        for row in factors:
            row["source"] = "pytdxdata_xdxr"
        return factors

    async def get_instrument_list(
        self, exchange: Optional[str] = None, **kwargs: Any
    ) -> List[Dict[str, Any]]:
        """获取辅助品种列表 (SSE/SZSE 走 get_universe; BSE 协议不支持，立即返回 [])。"""
        instrument_types = kwargs.get("instrument_types")
        if instrument_types:
            normalized_types = {str(item).strip().lower() for item in instrument_types if item}
            if normalized_types and "stock" not in normalized_types:
                return []

        target_exchanges = (
            [exchange.upper()]
            if exchange
            else [ex.upper() for ex in self.supported_exchanges if ex.upper() in ("SSE", "SZSE", "BSE")]
        )
        exchange_to_uni = {"SSE": ("sh", ".SH"), "SZSE": ("sz", ".SZ")}
        fetchable_exchanges = [ex for ex in target_exchanges if ex in exchange_to_uni]
        if not fetchable_exchanges:
            return []

        client = self.runtime.get_client()
        results: List[Dict[str, Any]] = []

        for ex in fetchable_exchanges:
            mkt_key, suffix = exchange_to_uni[ex]
            prefixes = STOCK_PREFIXES.get(ex, ())

            await self.rate_limiter.acquire()
            try:
                items = await client.get_universe(mkt_key)
            except Exception as exc:
                if _is_transport_exception(exc):
                    raise ConnectionError(
                        f"pytdxdata 获取品种列表传输失败 ({ex}): {exc}"
                    ) from exc
                raise
            for item in items or ():
                code = str(getattr(item, "code", "") or "").strip()
                if not code or (prefixes and not any(code.startswith(p) for p in prefixes)):
                    continue
                results.append(
                    {
                        "instrument_id": f"{code}{suffix}",
                        "symbol": code,
                        "name": str(getattr(item, "name", "") or "").strip(),
                        "exchange": ex,
                        "type": "stock",
                        "source": "pytdxdata",
                    }
                )

        pytdxdata_logger.info("[%s] 获取到 %d 个品种", self.name, len(results))
        return results
