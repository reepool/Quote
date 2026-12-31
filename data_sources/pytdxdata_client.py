"""pytdxdata 共享运行时与协议口径边界。

职责:
  1. 统一维护 Quote canonical instrument_id 与 pytdxdata 字符串标的映射
     (严格对齐 pytdxdata.symbols: 2 字母前缀无冒号, >2 字母前缀带冒号)
  2. 管理单一 pytdxdata.TdxData 实例生命周期 (start/close/health_check/reconnect/get_client),
     供 PytdxDataSource 及未来多市场/研究/高频适配器复用连接池
  3. 隔离 PYPYTDX_DATA_CACHE_DIR, 默认关闭 SQLite 磁盘缓存, 并提供 invalidate_cache()
     以防内存日线缓存(TTL 至次日 00:30)造成盘后陈旧数据或健康检查假阳性
  4. 提供协议层清洗与金融口径转换原语:
     - 日线过滤 year <= 1990 占位记录与非有限 OHLC
     - 成交量精确股数转换 (vol × 1, 严禁 ×100)
     - XDXR category=1 单位归一化 (fenhong/songzhuangu/peigu × 10; peigujia/suogu × 1)
"""

from __future__ import annotations

import logging
import math
import os
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from utils.date_utils import get_shanghai_time

pytdxdata_logger = logging.getLogger("pytdxdata_source")

DEFAULT_CACHE_DIR = "data/runtime/pytdxdata"
DEFAULT_ALLOWED_EXCHANGES: frozenset[str] = frozenset({"SSE", "SZSE", "BSE"})

def _load_health_probe_symbols() -> tuple[tuple[str, int, str], ...]:
    from utils.config_manager import config_manager

    provider = config_manager.get_settings().data_sources.get_provider("pytdxdata")
    items: list[tuple[str, int, str]] = []
    for raw in (provider.probe_symbols if provider else ()):
        parts = str(raw).strip().upper().split(".", 1)
        if len(parts) != 2:
            continue
        code, suffix = parts
        if suffix == "SH":
            items.append((f"sh{code}", 1, code))
        elif suffix == "SZ":
            items.append((f"sz{code}", 0, code))
        elif suffix == "BJ":
            items.append((f"bj{code}", 2, code))
    return tuple(items)


# 流动性探针标的: (pytdxdata symbol, market_int, code)
HEALTH_PROBE_SYMBOLS: tuple[tuple[str, int, str], ...] = _load_health_probe_symbols()

# Quote 交易所后缀 -> 规范交易所名
SUFFIX_TO_EXCHANGE: dict[str, str] = {
    ".SH": "SSE",
    ".SZ": "SZSE",
    ".BJ": "BSE",
    ".HK": "HKEX",
    ".US": "US",
    ".NASDAQ": "NASDAQ",
    ".NYSE": "NYSE",
    ".CFFEX": "CFFEX",
    ".SHFE": "SHFE",
    ".DCE": "DCE",
    ".ZCE": "ZCE",
    ".GFEX": "GFEX",
}

# 规范交易所名 -> pytdxdata 前缀 (与 pytdxdata.symbols._EX_ALIASES 一致)
EXCHANGE_TO_PREFIX: dict[str, str] = {
    "SSE": "sh",
    "SZSE": "sz",
    "BSE": "bj",
    "HKEX": "hk",
    "US": "us",
    "NASDAQ": "us",
    "NYSE": "us",
    "CFFEX": "cffex",
    "SHFE": "shf",
    "DCE": "dl",
    "ZCE": "zz",
    "GFEX": "gz",
}

# A 股交易所 -> 协议整数市场号
A_SHARE_EXCHANGE_TO_MARKET: dict[str, int] = {
    "SZSE": 0,
    "SSE": 1,
    "BSE": 2,
}

# 严格双射市场的反向映射 (不猜多对一的美股交易所后缀)
BIJECTIVE_PREFIX_TO_SUFFIX: dict[str, str] = {
    "sh": ".SH",
    "sz": ".SZ",
    "bj": ".BJ",
    "hk": ".HK",
    "hk_gem": ".HK",
}


def _format_prefixed_symbol(prefix: str, code: str) -> str:
    """按 pytdxdata.symbols.format_symbol 规则拼接: 2 字母无冒号, >2 字母带冒号。"""
    return f"{prefix}:{code}" if len(prefix) > 2 else f"{prefix}{code}"


def to_pytdxdata_symbol(
    instrument_id: str,
    *,
    allowed_exchanges: Optional[Collection[str]] = None,
    hk_gem: bool = False,
) -> str:
    """将 Quote canonical instrument_id 转换为 pytdxdata 字符串标的。

    例:
      - '600000.SH' -> 'sh600000'
      - '000001.SZ' -> 'sz000001'
      - '920002.BJ' -> 'bj920002'
      - '0700.HK' (allowed_exchanges={'HKEX'}) -> 'hk00700'
      - '08001.HK' (allowed_exchanges={'HKEX'}, hk_gem=True) -> 'hk_gem:08001'
      - 'AAPL.US' (allowed_exchanges={'US'}) -> 'usAAPL'
      - 'IFL0.CFFEX' (allowed_exchanges={'CFFEX'}) -> 'cffex:IFL0'
    """
    text = str(instrument_id or "").strip()
    parts = text.rsplit(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"无法解析 instrument_id: {instrument_id}")

    code, raw_suffix = parts[0].strip(), f".{parts[1].strip().upper()}"
    exchange = SUFFIX_TO_EXCHANGE.get(raw_suffix)
    if exchange is None:
        raise ValueError(f"未知交易所后缀: {raw_suffix} (instrument_id={instrument_id})")

    if allowed_exchanges is not None:
        normalized_allowed = {str(ex).strip().upper() for ex in allowed_exchanges}
        if exchange not in normalized_allowed:
            raise ValueError(
                f"交易所未启用: {exchange} (instrument_id={instrument_id}, "
                f"allowed={sorted(normalized_allowed)})"
            )

    if exchange == "HKEX":
        padded = code.zfill(5) if code.isdigit() else code
        prefix = "hk_gem" if hk_gem else "hk"
        return _format_prefixed_symbol(prefix, padded)

    prefix = EXCHANGE_TO_PREFIX[exchange]
    return _format_prefixed_symbol(prefix, code)


def from_pytdxdata_symbol(symbol: str) -> str:
    """将双射市场 (sh/sz/bj/hk/hk_gem) 的 pytdxdata 标的还原为 Quote instrument_id。

    多对一市场 (如 usAAPL 无法唯一区分 .NASDAQ/.NYSE) 会抛出 ValueError。
    """
    text = str(symbol or "").strip()
    if not text:
        raise ValueError("空的 pytdxdata 标的")

    if ":" in text:
        prefix_raw, code = text.split(":", 1)
        prefix = prefix_raw.strip().lower()
        code = code.strip()
        suffix = BIJECTIVE_PREFIX_TO_SUFFIX.get(prefix)
        if suffix is None or not code:
            raise ValueError(f"不支持反向映射到唯一 Quote 交易所: {symbol}")
        if suffix == ".HK" and code.isdigit():
            code = code.zfill(5)
        return f"{code}{suffix}"

    prefix = text[:2].lower()
    code = text[2:].strip()
    suffix = BIJECTIVE_PREFIX_TO_SUFFIX.get(prefix)
    if suffix is None or not code:
        raise ValueError(f"不支持反向映射到唯一 Quote 交易所: {symbol}")
    if suffix == ".HK" and code.isdigit():
        code = code.zfill(5)
    return f"{code}{suffix}"


def parse_a_share_market_code(instrument_id: str) -> Tuple[int, str]:
    """解析 A 股 instrument_id -> (market_int, code)。"""
    text = str(instrument_id or "").strip()
    parts = text.rsplit(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"无法解析 A 股 instrument_id: {instrument_id}")
    code, suffix = parts[0].strip(), f".{parts[1].strip().upper()}"
    exchange = SUFFIX_TO_EXCHANGE.get(suffix)
    market = A_SHARE_EXCHANGE_TO_MARKET.get(exchange or "")
    if market is None:
        raise ValueError(f"非 A 股交易所后缀: {suffix} (instrument_id={instrument_id})")
    return market, code


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def parse_bar_datetime(bar: Any) -> Optional[datetime]:
    """解析 SecurityBar 或 dict 的日期，丢弃 year <= 1990 的占位记录。"""
    year = _field(bar, "year")
    month = _field(bar, "month")
    day = _field(bar, "day")
    if year is not None and month is not None and day is not None:
        try:
            year_i, month_i, day_i = int(year), int(month), int(day)
            if year_i <= 1990:
                return None
            return datetime(year_i, month_i, day_i)
        except (ValueError, TypeError):
            return None

    dt_val = _field(bar, "datetime")
    if isinstance(dt_val, datetime):
        if dt_val.year <= 1990:
            return None
        return datetime(dt_val.year, dt_val.month, dt_val.day)
    if isinstance(dt_val, date):
        if dt_val.year <= 1990:
            return None
        return datetime(dt_val.year, dt_val.month, dt_val.day)
    if dt_val:
        try:
            parsed = datetime.strptime(str(dt_val)[:10], "%Y-%m-%d")
            return parsed if parsed.year > 1990 else None
        except ValueError:
            return None
    return None


def _is_finite_number(value: Any) -> bool:
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def is_valid_daily_bar(bar: Any) -> bool:
    """校验单根日线是否具备合法日期 (year > 1990) 与有限 OHLC。"""
    if bar is None:
        return False
    if parse_bar_datetime(bar) is None:
        return False
    return all(
        _is_finite_number(_field(bar, key))
        for key in ("open", "high", "low", "close")
    )


def _as_date(value: datetime | date) -> date:
    """将 datetime 或 date 统一规整为 date。"""
    return value.date() if isinstance(value, datetime) else value


def estimate_daily_bar_count(
    start_date: datetime | date,
    end_date: datetime | date,
    *,
    today: Optional[date] = None,
    lookback_calendar_days: int = 20,
    min_count: int = 20,
    max_count: int = 12000,
) -> int:
    """估算 count= 请求所需根数 (覆盖 start_date 前长假回看至 max(end_date, today))。"""
    ref_today = today or get_shanghai_time().date()
    effective_end = max(_as_date(end_date), ref_today)
    lookback_start = _as_date(start_date) - timedelta(days=max(15, lookback_calendar_days))
    span_days = max(1, (effective_end - lookback_start).days + 1)
    estimated = int(math.ceil(span_days * 0.72)) + 15
    return max(min_count, min(max_count, estimated))


def convert_bars_to_quotes(
    bars: Sequence[Any],
    instrument_id: str,
    start_date: datetime | date,
    end_date: datetime | date,
    *,
    source_name: str = "pytdxdata",
) -> List[Dict[str, Any]]:
    """将 pytdxdata 日线列表转换为 Quote 17 字段标准 quote dict 列表。

    关键口径:
      - vol 已是精确到零股的股数 (×1, 严禁 ×100)
      - amount 单位为元
      - turnover 恒为 None (协议不提供换手率)
      - 过滤 year <= 1990 占位记录与非有限 OHLC, 按日期去重升序后推算 pre_close
    """
    seen_dates: set[str] = set()
    unique_bars: list[tuple[datetime, Any]] = []

    for bar in bars or ():
        if not is_valid_daily_bar(bar):
            continue
        dt = parse_bar_datetime(bar)
        if dt is None:
            continue
        date_key = dt.strftime("%Y-%m-%d")
        if date_key in seen_dates:
            continue
        seen_dates.add(date_key)
        unique_bars.append((dt, bar))

    unique_bars.sort(key=lambda item: item[0])

    now_shanghai = get_shanghai_time()
    start_day = _as_date(start_date)
    end_day = _as_date(end_date)
    quotes: List[Dict[str, Any]] = []
    prev_close: float = 0.0

    for dt, bar in unique_bars:
        close_price = float(_field(bar, "close", 0.0))
        if dt.date() < start_day:
            if close_price > 0:
                prev_close = close_price
            continue
        if dt.date() > end_day:
            continue

        open_price = float(_field(bar, "open", 0.0))
        high_price = float(_field(bar, "high", 0.0))
        low_price = float(_field(bar, "low", 0.0))
        vol_raw = _field(bar, "vol", 0.0)
        amt_raw = _field(bar, "amount", 0.0)

        # pytdxdata 日线 vol 已为精确股数 (×1, 绝不乘 100)
        volume = max(0, int(round(float(vol_raw)))) if _is_finite_number(vol_raw) else 0
        amount = float(amt_raw) if _is_finite_number(amt_raw) else 0.0

        change = round(close_price - prev_close, 4) if prev_close > 0 else 0.0
        pct_change = (
            round(change / prev_close * 100.0, 4) if prev_close > 0 else 0.0
        )
        tradestatus = 1 if volume > 0 else 0

        quotes.append(
            {
                "time": dt,
                "instrument_id": instrument_id,
                "open": open_price,
                "high": high_price,
                "low": low_price,
                "close": close_price,
                "volume": volume,
                "amount": amount,
                "turnover": None,
                "pre_close": prev_close if prev_close > 0 else None,
                "change": change,
                "pct_change": pct_change,
                "tradestatus": tradestatus,
                "factor": 1.0,
                "adjustment_type": "none",
                "source": source_name,
                "created_at": now_shanghai,
            }
        )

        if close_price > 0:
            prev_close = close_price

    return quotes


def normalize_xdxr_record(record: Any, instrument_id: str) -> Optional[Dict[str, Any]]:
    """将 pytdxdata XdxrRecord 归一为 Quote 标准除权除息事件 (每 10 股口径)。

    pytdxdata 1.0.1 源码 (protocol/commands/xdxr.py) 已证实:
      - category == 1: fenhong/songzhuangu/peigu 为每股 (raw / 10.0) -> 须 ×10.0 还原为每 10 股
      - peigujia 为每股元 -> 保持 ×1.0
      - suogu 未缩放 (category==1 时为 0.0) -> 保持 ×1.0
    """
    category = _field(record, "category")
    if category != 1:
        return None

    try:
        ex_date = datetime(
            int(_field(record, "year", 0)),
            int(_field(record, "month", 1)),
            int(_field(record, "day", 1)),
        )
    except (ValueError, TypeError):
        return None
    if ex_date.year <= 1990:
        return None

    def _safe_float(name: str) -> float:
        val = _field(record, name, 0.0)
        try:
            num = float(val or 0.0)
            return num if math.isfinite(num) else 0.0
        except (TypeError, ValueError):
            return 0.0

    return {
        "date": ex_date,
        "category": 1,
        "fenhong": round(_safe_float("fenhong") * 10.0, 6),
        "songzhuangu": round(_safe_float("songzhuangu") * 10.0, 6),
        "peigu": round(_safe_float("peigu") * 10.0, 6),
        "peigujia": round(_safe_float("peigujia"), 6),
        "suogu": round(_safe_float("suogu"), 6),
        "instrument_id": instrument_id,
    }


class PytdxDataRuntime:
    """托管单一 pytdxdata.TdxData 实例生命周期与受控缓存/探针治理的共享运行时。"""

    def __init__(
        self,
        *,
        cache_dir: Optional[str | Path] = DEFAULT_CACHE_DIR,
        enable_disk_cache: bool = False,
        timeout: float = 5.0,
        pool_min: int = 3,
        pool_max: int = 12,
        std_pool_cap: int = 4,
        mac_pool_cap: int = 2,
        ex_pool_cap: int = 2,
        max_inflight: int = 32,
        port: int = 7709,
        standard_servers: Optional[Sequence[str]] = None,
        mac_servers: Optional[Sequence[str]] = None,
        ex_servers: Optional[Sequence[str]] = None,
        client_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self._cache_dir = Path(cache_dir) if cache_dir else None
        self._enable_disk_cache = bool(enable_disk_cache)
        self._timeout = float(timeout)
        self._pool_min = max(1, int(pool_min))
        self._pool_max = max(self._pool_min, int(pool_max))
        self._std_pool_cap = max(1, int(std_pool_cap))
        self._mac_pool_cap = max(1, int(mac_pool_cap))
        self._ex_pool_cap = max(1, int(ex_pool_cap))
        self._max_inflight = max(1, int(max_inflight))
        self._port = int(port)
        self._standard_servers = list(standard_servers) if standard_servers else None
        self._mac_servers = list(mac_servers) if mac_servers else None
        self._ex_servers = list(ex_servers) if ex_servers else None
        self._client_factory = client_factory
        self._client: Any = None

    @property
    def is_started(self) -> bool:
        return self._client is not None

    @property
    def cache_dir(self) -> Optional[Path]:
        return self._cache_dir

    def _prepare_cache_env(self) -> Optional[str]:
        """将 PYPYTDX_DATA_CACHE_DIR 指向受控绝对目录，并返回传给 TdxData 的磁盘缓存路径。"""
        if self._cache_dir is not None:
            resolved = self._cache_dir.expanduser().resolve()
            resolved.mkdir(parents=True, exist_ok=True)
            os.environ["PYPYTDX_DATA_CACHE_DIR"] = str(resolved)
            return str(resolved) if self._enable_disk_cache else None
        return None

    def _build_client(self, disk_cache_dir: Optional[str]) -> Any:
        from pytdxdata.models import Adjust

        kwargs: Dict[str, Any] = {
            "standard_servers": self._standard_servers,
            "mac_servers": self._mac_servers,
            "ex_servers": self._ex_servers,
            "port": self._port,
            "timeout": self._timeout,
            "cache_dir": disk_cache_dir,
            "default_adjust": Adjust.NONE,
            "max_inflight": self._max_inflight,
            "pool_min": self._pool_min,
            "pool_max": self._pool_max,
            "std_pool_cap": self._std_pool_cap,
            "mac_pool_cap": self._mac_pool_cap,
            "ex_pool_cap": self._ex_pool_cap,
        }
        if self._client_factory is not None:
            return self._client_factory(**kwargs)

        from pytdxdata import TdxData

        return TdxData(**kwargs)

    def get_client(self) -> Any:
        """获取已启动的共享 TdxData 客户端实例。"""
        if self._client is None:
            raise ConnectionError("pytdxdata runtime 尚未初始化或已关闭")
        return self._client

    async def start(self) -> None:
        """启动 TdxData 连接池并执行真实日线健康探针。"""
        if self._client is not None:
            return

        disk_cache_dir = self._prepare_cache_env()
        client = self._build_client(disk_cache_dir)
        try:
            await client.start()
            self._client = client
            if not await self.health_check():
                raise ConnectionError("pytdxdata 无法获取可解析日线数据")
        except Exception as exc:
            self._client = None
            try:
                await client.close()
            except Exception:
                pass
            if isinstance(exc, ConnectionError):
                raise
            raise ConnectionError(f"pytdxdata 初始化失败: {exc}") from exc

    async def invalidate_cache(
        self,
        category: str,
        *,
        market: Optional[int] = None,
        code: Optional[str] = None,
    ) -> int:
        """失效 pytdxdata 内部缓存 (兼容 Rust NativeCacheAdapter 与 Python CacheManager)。"""
        client = self._client
        if client is None:
            return 0
        cache = getattr(client, "_cache", None)
        invalidate_fn = getattr(cache, "invalidate", None)
        if invalidate_fn is None:
            return 0
        try:
            return int(await invalidate_fn(category, market=market, code=code) or 0)
        except Exception as exc:
            pytdxdata_logger.warning(
                "[PytdxDataRuntime] 缓存失效调用失败 (category=%s, market=%s, code=%s): %s",
                category,
                market,
                code,
                exc,
            )
            return 0

    async def health_check(self) -> bool:
        """绕过内存缓存，对流动性探针标的做真实日线网络探测。"""
        if self._client is None:
            return False

        from pytdxdata.models import Adjust, KlinePeriod

        for psym, market, code in (_load_health_probe_symbols() or HEALTH_PROBE_SYMBOLS):
            try:
                await self.invalidate_cache("kline", market=market, code=code)
                bars = await self._client.get_bars(
                    psym,
                    KlinePeriod.DAY,
                    count=2,
                    adjust=Adjust.NONE,
                )
            except Exception as exc:
                pytdxdata_logger.warning(
                    "[PytdxDataRuntime] 健康探针 %s 失败: %s", psym, exc
                )
                continue
            if bars and any(is_valid_daily_bar(bar) for bar in bars):
                return True
        return False

    async def reconnect(self) -> bool:
        """关闭旧池后重建连接并重新验证健康状态。"""
        await self.close()
        try:
            await self.start()
            return True
        except Exception as exc:
            pytdxdata_logger.error("[PytdxDataRuntime] 重连失败: %s", exc)
            return False

    async def close(self) -> None:
        """关闭共享 TdxData 实例与连接池。"""
        client = self._client
        self._client = None
        if client is not None:
            try:
                await client.close()
            except Exception as exc:
                pytdxdata_logger.warning("[PytdxDataRuntime] 关闭连接异常: %s", exc)
