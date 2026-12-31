"""
Baostock data source implementation.
Specialized for Chinese stock market historical data.
"""

import asyncio
import concurrent.futures
import fcntl
import json
import os
import socket
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo
import pandas as pd
import baostock as bs

from .base_source import BaseDataSource, RateLimitConfig
from .adjustment_config import AdjustmentConfig
from utils.exceptions import DataSourceError, NetworkError, ErrorCodes
from utils import log_execution, data_source_metrics
from utils import baostock_logger


_BAOSTOCK_FACTOR_HISTORY_START = datetime(1990, 1, 1)
_FACTOR_EPSILON = 1e-12
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_HONG_KONG_TZ = ZoneInfo("Asia/Hong_Kong")
_DEFAULT_USAGE_STATE_PATH = "data/runtime/baostock/api_usage.json"
_DEFAULT_SESSION_LOCK_PATH = "data/runtime/baostock/session.lock"
_LEGACY_USAGE_STATE_PATH = "~/.cache/quote/baostock_api_usage.json"
_LEGACY_SESSION_LOCK_PATH = "~/.cache/quote/baostock_session.lock"


class BaostockAccessGovernor:
    """Enforce a single local BaoStock session and a persistent daily quota."""

    def __init__(
        self,
        *,
        daily_request_limit: int,
        state_path: str,
        session_lock_path: str,
        legacy_state_path: Optional[str] = None,
        legacy_session_lock_path: Optional[str] = None,
    ):
        self.daily_request_limit = max(1, int(daily_request_limit))
        self.state_path = self._resolve_path(state_path)
        self.session_lock_path = self._resolve_path(session_lock_path)
        self.legacy_state_path = (
            self._resolve_path(legacy_state_path)
            if legacy_state_path
            else None
        )
        self.legacy_session_lock_path = (
            self._resolve_path(legacy_session_lock_path)
            if legacy_session_lock_path
            else None
        )
        self._session_lock_handles: List[Any] = []
        self._legacy_state_write_disabled = False

    @staticmethod
    def _resolve_path(value: str) -> Path:
        path = Path(value).expanduser()
        return path if path.is_absolute() else _PROJECT_ROOT / path

    def acquire_session(self) -> None:
        """Hold an OS lock for the complete login session."""
        if self._session_lock_handles:
            return
        acquired: List[Any] = []
        try:
            legacy_handle = self._try_acquire_legacy_session_lock()
            if legacy_handle is not None:
                acquired.append(legacy_handle)
            acquired.append(self._acquire_session_lock(self.session_lock_path))
        except Exception:
            self._release_lock_handles(acquired)
            raise
        self._session_lock_handles = acquired

    def release_session(self) -> None:
        handles = self._session_lock_handles
        self._session_lock_handles = []
        self._release_lock_handles(handles)

    @staticmethod
    def _release_lock_handles(handles: List[Any]) -> None:
        for handle in reversed(handles):
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()

    @staticmethod
    def _acquire_session_lock(path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            handle.seek(0)
            handle.truncate()
            handle.write(str(os.getpid()))
            handle.flush()
        except BlockingIOError as exc:
            handle.close()
            raise DataSourceError(
                "Another local process already owns the BaoStock session",
                ErrorCodes.DATASOURCE_RATE_LIMIT,
            ) from exc
        except Exception:
            handle.close()
            raise
        return handle

    def _try_acquire_legacy_session_lock(self):
        path = self.legacy_session_lock_path
        if path is None or path == self.session_lock_path:
            return None
        try:
            return self._acquire_session_lock(path)
        except DataSourceError:
            raise
        except OSError as exc:
            baostock_logger.warning(
                "BaoStock legacy session lock unavailable; "
                "continuing with project-local lock: %s (%s)",
                path,
                exc,
            )
            return None

    def reserve_request(self, method: str, *, allow_cleanup: bool = False) -> int:
        """Persist one actual API call before it is sent to BaoStock."""
        now = datetime.now(_HONG_KONG_TZ)
        today = now.date().isoformat()
        state = self._read_state()
        count = int(state.get("count", 0)) if state.get("date") == today else 0
        if count >= self.daily_request_limit and not allow_cleanup:
            raise DataSourceError(
                "BaoStock daily safety quota reached: "
                f"{count}/{self.daily_request_limit}",
                ErrorCodes.DATASOURCE_RATE_LIMIT,
                context={
                    "date": today,
                    "count": count,
                    "limit": self.daily_request_limit,
                    "method": method,
                },
            )
        count += 1
        self._write_state({
            "date": today,
            "count": count,
            "daily_request_limit": self.daily_request_limit,
            "last_request_at": now.isoformat(),
            "last_method": method,
            "pid": os.getpid(),
        })
        return count

    def usage_snapshot(self) -> Dict[str, Any]:
        """Return current project-wide usage without reserving a request."""
        now = datetime.now(_HONG_KONG_TZ)
        state = self._read_state()
        count = int(state.get("count", 0)) if state.get("date") == now.date().isoformat() else 0
        return {
            "date": now.date().isoformat(),
            "count": count,
            "limit": self.daily_request_limit,
            "remaining": max(self.daily_request_limit - count, 0),
            "state_path": str(self.state_path),
            "session_lock_path": str(self.session_lock_path),
        }

    def _read_state(self) -> Dict[str, Any]:
        states = [self._read_state_path(self.state_path, required=True)]
        if (
            self.legacy_state_path is not None
            and self.legacy_state_path != self.state_path
        ):
            states.append(
                self._read_state_path(
                    self.legacy_state_path,
                    required=False,
                )
            )
        today = datetime.now(_HONG_KONG_TZ).date().isoformat()
        current_states = [
            state for state in states
            if state.get("date") == today
        ]
        if not current_states:
            return {}
        return max(
            current_states,
            key=lambda state: int(state.get("count", 0) or 0),
        )

    @staticmethod
    def _read_state_path(
        path: Path,
        *,
        required: bool,
    ) -> Dict[str, Any]:
        if not path.exists():
            return {}
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            if not required and isinstance(exc, OSError):
                baostock_logger.warning(
                    "BaoStock legacy quota state unavailable: %s (%s)",
                    path,
                    exc,
                )
                return {}
            raise DataSourceError(
                f"BaoStock quota state is unreadable: {path}",
                ErrorCodes.DATASOURCE_RATE_LIMIT,
            ) from exc
        if not isinstance(payload, dict):
            raise DataSourceError(
                f"BaoStock quota state is invalid: {path}",
                ErrorCodes.DATASOURCE_RATE_LIMIT,
            )
        return payload

    def _write_state(self, payload: Dict[str, Any]) -> None:
        self._write_state_path(self.state_path, payload)
        legacy_path = self.legacy_state_path
        if (
            self._legacy_state_write_disabled
            or legacy_path is None
            or legacy_path == self.state_path
        ):
            return
        try:
            self._write_state_path(legacy_path, payload)
        except OSError as exc:
            self._legacy_state_write_disabled = True
            baostock_logger.warning(
                "BaoStock legacy quota state is not writable; "
                "disabling further legacy mirror writes while project-local state remains authoritative: %s (%s)",
                legacy_path,
                exc,
            )

    @staticmethod
    def _write_state_path(path: Path, payload: Dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = path.with_name(
            f"{path.name}.{os.getpid()}.tmp"
        )
        temp_path.write_text(
            json.dumps(payload, ensure_ascii=True, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(temp_path, path)


class BaostockSource(BaseDataSource):
    """Baostock数据源 - 专注中国股市历史数据"""

    # 类级全局锁：BaoStock 使用全局单例 socket，不允许并发操作
    _bs_lock = asyncio.Lock()

    def __init__(
        self,
        name: str,
        rate_limit_config: RateLimitConfig = None,
        *,
        connection_timeout_seconds: float = 30.0,
        login_timeout_seconds: Optional[float] = None,
        daily_request_safety_limit: int = 40000,
        usage_state_path: str = _DEFAULT_USAGE_STATE_PATH,
        session_lock_path: str = _DEFAULT_SESSION_LOCK_PATH,
    ):
        super().__init__(name, rate_limit_config)
        self.supported_exchanges = ['SSE', 'SZSE']  # 上海证券交易所、深圳证券交易所
        self.is_logged_in = False
        self.network_error_count = 0
        self.max_network_errors = 10  # 最大网络错误次数
        self._bs_call_timeout = max(1.0, float(connection_timeout_seconds))
        self._login_timeout = max(
            1.0,
            float(login_timeout_seconds if login_timeout_seconds is not None else self._bs_call_timeout),
        )
        self._bs_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix='bs')
        self._last_success_time: float = 0.0  # 最近一次成功 API 调用的时间戳
        resolved_usage_state_path = BaostockAccessGovernor._resolve_path(
            usage_state_path
        )
        resolved_session_lock_path = BaostockAccessGovernor._resolve_path(
            session_lock_path
        )
        self._access_governor = BaostockAccessGovernor(
            daily_request_limit=daily_request_safety_limit,
            state_path=usage_state_path,
            session_lock_path=session_lock_path,
            legacy_state_path=(
                _LEGACY_USAGE_STATE_PATH
                if resolved_usage_state_path
                == BaostockAccessGovernor._resolve_path(
                    _DEFAULT_USAGE_STATE_PATH
                )
                else None
            ),
            legacy_session_lock_path=(
                _LEGACY_SESSION_LOCK_PATH
                if resolved_session_lock_path
                == BaostockAccessGovernor._resolve_path(
                    _DEFAULT_SESSION_LOCK_PATH
                )
                else None
            ),
        )

    async def _run_bs_call(self, func, *args, timeout: int = None, **kwargs):
        """在线程池中执行 BaoStock 同步调用，带强制超时保护

        与 asyncio.to_thread 不同，此方法在超时后会强制关闭 BaoStock 的底层 socket，
        彻底终止卡死在 C 层 recv() 上的线程，防止永久死锁。
        """
        _timeout = timeout or self._bs_call_timeout
        method_name = getattr(func, "__name__", type(func).__name__)
        request_count = self._access_governor.reserve_request(
            method_name,
            allow_cleanup=method_name == "logout",
        )
        if request_count == 1 or request_count % 1000 == 0:
            baostock_logger.info(
                "BaoStock daily API usage: %d/%d (last_method=%s)",
                request_count,
                self._access_governor.daily_request_limit,
                method_name,
            )
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(self._bs_executor, lambda: func(*args, **kwargs))
        try:
            return await asyncio.wait_for(future, timeout=_timeout)
        except asyncio.TimeoutError:
            baostock_logger.error(
                f"BaoStock 调用 {func.__name__} 超时 ({_timeout}s)，强制关闭 socket"
            )
            self._kill_bs_socket()
            self.is_logged_in = False
            # 重建线程池（旧线程可能仍卡住，隔离它）
            self._bs_executor.shutdown(wait=False)
            self._bs_executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=1, thread_name_prefix='bs'
            )
            raise DataSourceError(
                f"BaoStock {func.__name__} timed out after {_timeout}s",
                ErrorCodes.DATASOURCE_CONNECTION_FAILED
            )

    @staticmethod
    def _kill_bs_socket():
        """强制关闭 BaoStock 底层 socket，解除 recv() 阻塞"""
        try:
            # baostock 把 socket 存在全局变量 bs.bao_stock._bs_socket 中
            if hasattr(bs, 'bao_stock') and hasattr(bs.bao_stock, '_bs_socket'):
                sock = bs.bao_stock._bs_socket
                if sock and isinstance(sock, socket.socket):
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    sock.close()
                    baostock_logger.warning("已强制关闭 BaoStock 底层 socket")
        except Exception as e:
            baostock_logger.error(f"关闭 BaoStock socket 失败: {e}")

    @log_execution("Baostock", "initialize")
    async def _initialize_impl(self):
        """初始化Baostock数据源"""
        try:
            baostock_logger.info("Initializing Baostock data source")
            self._access_governor.acquire_session()

            # 登录Baostock（加锁保护全局 socket）
            async with BaostockSource._bs_lock:
                lg = await self._run_bs_call(bs.login, timeout=self._login_timeout)
            if lg.error_code != '0':
                baostock_logger.error(f"Baostock login failed: {lg.error_msg}")
                raise DataSourceError(
                    f"Baostock login failed: {lg.error_msg}",
                    ErrorCodes.DATASOURCE_CONNECTION_FAILED
                )

            self.is_logged_in = True
            data_source_metrics.increment("connection_success")
            baostock_logger.info("Baostock connection successful")

        except Exception as e:
            self._access_governor.release_session()
            data_source_metrics.increment("initialization_failure")
            if isinstance(e, (ConnectionError, TimeoutError)):
                baostock_logger.error(f"Network error during Baostock initialization: {str(e)}")
                raise NetworkError(
                    f"Failed to initialize Baostock connection: {str(e)}",
                    ErrorCodes.NETWORK_CONNECTION_ERROR
                ) from e
            else:
                baostock_logger.error(f"Error during Baostock initialization: {str(e)}")
                raise DataSourceError(
                    f"Failed to initialize Baostock: {str(e)}",
                    ErrorCodes.DATASOURCE_CONNECTION_FAILED
                ) from e

    # BaoStock type 字段映射: 1=股票, 2=指数, 4=可转债, 5=ETF/基金
    # 注意: BaoStock query_history_k_data_plus 不支持 ETF 日线数据查询
    BAOSTOCK_TYPE_MAP: Dict[str, str] = {'1': 'stock', '2': 'index', '5': 'etf'}

    @staticmethod
    def _load_historical_index_queries() -> Dict[str, str]:
        from utils.config_manager import config_manager

        benchmarks = config_manager.get_settings().policies.market_benchmarks
        return benchmarks.baostock_constituent_queries() if benchmarks is not None else {}

    HISTORICAL_INDEX_QUERIES: Dict[str, str] = {}

    def get_quota_snapshot(self) -> Dict[str, Any]:
        """Expose read-only governed quota state for dry-run planning."""
        return self._access_governor.usage_snapshot()

    async def get_historical_index_constituents(
        self,
        index_instrument_id: str,
        observation_date: date,
    ) -> List[Dict[str, Any]]:
        """Fetch one date-specific core-index membership observation."""
        queries = self.HISTORICAL_INDEX_QUERIES or self._load_historical_index_queries()
        method_name = queries.get(str(index_instrument_id).upper())
        if method_name is None:
            raise ValueError(f"unsupported BaoStock historical index: {index_instrument_id}")
        await self.rate_limiter.acquire()
        await self._ensure_login()
        query = getattr(bs, method_name)
        async with BaostockSource._bs_lock:
            result = await self._run_bs_call(query, observation_date.isoformat())
            if result.error_code != "0":
                raise DataSourceError(
                    f"BaoStock {method_name} failed: {result.error_msg}",
                    ErrorCodes.DATASOURCE_CONNECTION_FAILED,
                )
            rows: List[Dict[str, Any]] = []
            while (result.error_code == "0") & result.next():
                values = result.get_row_data()
                rows.append(dict(zip(result.fields, values)))
        self._last_success_time = asyncio.get_event_loop().time()
        return rows

    async def get_instrument_list(self, exchange: str = None,
                                  instrument_types: List[str] = None) -> List[Dict[str, Any]]:
        """获取交易品种列表

        Args:
            exchange: 交易所代码 (SSE/SZSE)
            instrument_types: 要获取的品种类型列表, 如 ['stock', 'index', 'etf']
                              为 None 时仅获取 stock（保持向后兼容）
        """
        # 默认仅获取股票，保持向后兼容
        if instrument_types is None:
            instrument_types = ['stock']

        try:
            await self.rate_limiter.acquire()

            # 获取品种列表（加锁保护全局 socket）
            async with BaostockSource._bs_lock:
                rs = await self._run_bs_call(
                    bs.query_stock_basic
                )

                if rs.error_code != '0':
                    baostock_logger.error(f"Failed to query stock list: {rs.error_msg}")
                    return []

                # 转换为DataFrame
                data_list = []
                while (rs.error_code == '0') & rs.next():
                    data_list.append(rs.get_row_data())

            self._last_success_time = asyncio.get_event_loop().time()
            df = pd.DataFrame(data_list, columns=rs.fields)

            if df.empty:
                baostock_logger.warning(f"No instruments found for {exchange}")
                return []

            instruments = []
            for _, row in df.iterrows():
                # BaoStock type 映射
                bs_type = row['type']
                mapped_type = self.BAOSTOCK_TYPE_MAP.get(bs_type)

                # 跳过不支持的类型或未启用的类型
                if not mapped_type or mapped_type not in instrument_types:
                    continue

                # 根据交易所过滤数据
                code = row['code']
                if exchange == 'SSE' and not code.startswith('sh.'):
                    continue
                elif exchange == 'SZSE' and not code.startswith('sz.'):
                    continue
                elif exchange == 'BSE' and not code.startswith('bj.'):
                    continue

                # Baostock的代码格式转换
                if exchange == 'SSE':
                    symbol = code.replace('sh.', '')
                    ts_code = f"{symbol}.SH"
                elif exchange == 'BSE':
                    symbol = code.replace('bj.', '')
                    ts_code = f"{symbol}.BJ"
                else:
                    symbol = code.replace('sz.', '')
                    ts_code = f"{symbol}.SZ"

                # 处理上市日期
                listed_date = None
                if pd.notna(row['ipoDate']) and row['ipoDate']:
                    try:
                        listed_date = pd.to_datetime(row['ipoDate']).to_pydatetime()
                    except Exception as e:
                        baostock_logger.warning(f"Failed to parse ipoDate {row['ipoDate']} for {code}: {e}")

                # 处理退市日期
                delisted_date = None
                if pd.notna(row['outDate']) and row['outDate']:
                    try:
                        delisted_date = pd.to_datetime(row['outDate']).to_pydatetime()
                    except Exception as e:
                        baostock_logger.warning(f"Failed to parse outDate {row['outDate']} for {code}: {e}")

                # 判断是否为 ST 股（仅对股票有意义）
                name = row['code_name']
                is_st = mapped_type == 'stock' and ('ST' in name.upper() or '*ST' in name.upper())

                # 基于退市日期判断品种状态（不再硬编码 True/'active'）
                is_delisted = delisted_date is not None and delisted_date <= datetime.now()

                instrument = {
                    'instrument_id': ts_code,
                    'symbol': symbol,
                    'name': name,
                    'exchange': exchange,
                    'type': mapped_type,
                    'currency': 'CNY',
                    'listed_date': listed_date,
                    'delisted_date': delisted_date,
                    'industry': row.get('industry', ''),
                    'sector': row.get('area', ''),  # BaoStock 的 area 映射为 sector
                    'market': row.get('market', ''),
                    'status': 'delisted' if is_delisted else 'active',
                    'is_active': not is_delisted,
                    'is_st': is_st,
                    'trading_status': 1,  # 默认为正常交易状态
                    'source': 'baostock',
                    'source_symbol': code,
                    'created_at': datetime.now(),
                    'updated_at': datetime.now(),
                    'data_version': 1
                }
                instruments.append(instrument)

            # 按类型统计日志
            type_counts = {}
            for inst in instruments:
                t = inst['type']
                type_counts[t] = type_counts.get(t, 0) + 1
            baostock_logger.info(f"Retrieved {len(instruments)} instruments from Baostock for {exchange}: {type_counts}")
            return instruments

        except Exception as e:
            baostock_logger.error(f"Failed to get instrument list from Baostock: {e}")
            return []

    async def get_daily_data(self, instrument_id: str, symbol: str,
                           start_date: datetime, end_date: datetime,
                           instrument_type: str = 'stock',
                           source_symbol: str = '') -> List[Dict[str, Any]]:
        """获取历史日线数据"""
        try:
            await self.rate_limiter.acquire()

            # 确保登录状态
            await self._ensure_login()

            # 重置网络错误计数器（成功请求）
            self.network_error_count = 0

            # 转换为Baostock代码格式
            if 'SH' in instrument_id or 'SSE' in instrument_id:
                baostock_code = f"sh.{symbol}"
            elif 'SZ' in instrument_id:
                baostock_code = f"sz.{symbol}"
            elif 'BJ' in instrument_id or 'BSE' in instrument_id:
                baostock_code = f"bj.{symbol}"
            else:
                baostock_logger.error(f"Cannot parse instrument_id: {instrument_id}")
                return []

            # 转换日期格式
            start_str = start_date.strftime('%Y-%m-%d')
            end_str = end_date.strftime('%Y-%m-%d')

            baostock_logger.debug(f"[BaoStock] Querying {baostock_code} from {start_str} to {end_str}")
            
            # 为阻塞调用添加超时和重试逻辑
            max_retries = self.rate_limiter.config.retry_times
            base_delay = self.rate_limiter.config.retry_interval
            rs = None

            relogin_attempted = False
            for attempt in range(max_retries):
                try:
                    # 获取日线数据 - 使用统一的前复权配置（加锁保护全局 socket）
                    adjustment_config = AdjustmentConfig.get_adjustment_config('baostock')
                    
                    async with BaostockSource._bs_lock:
                        rs = await self._run_bs_call(
                            bs.query_history_k_data_plus,
                            baostock_code,
                            start_date=start_str,
                            end_date=end_str,
                            frequency="d",
                            adjustflag=adjustment_config['adjustflag'],
                            fields="date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg,isST",
                            timeout=120.0  # 设置120秒（2分钟）超时
                        )
                    # 如果成功，跳出循环
                    break
                except asyncio.TimeoutError:
                    baostock_logger.warning(f"Timeout fetching data for {baostock_code} (attempt {attempt + 1}/{max_retries})")
                    self.network_error_count += 1
                    if not relogin_attempted:
                        relogin_attempted = True
                        try:
                            baostock_logger.warning("Timeout detected, attempting BaoStock re-login")
                            await self._relogin()
                            self.network_error_count = 0
                        except Exception as relogin_error:
                            baostock_logger.error(f"BaoStock re-login after timeout failed: {relogin_error}")
                    if attempt < max_retries - 1:
                        delay = base_delay * (2 ** attempt)  # 指数退避
                        baostock_logger.info(f"Retrying in {delay:.1f} seconds...")
                        await asyncio.sleep(delay)
                    else:
                        baostock_logger.error(f"All retry attempts failed for {baostock_code} due to timeout.")
                        raise  # 最终抛出超时异常
                except Exception as inner_e:
                    # 捕获类似 Broken pipe 等 Socket 异常
                    err_msg = str(inner_e).lower()
                    if any(kw in err_msg for kw in ["broken pipe", "pipe", "reset", "abort", "网络", "connection", "timeout", "eof"]):
                        baostock_logger.warning(f"Network error during fetch {baostock_code} (attempt {attempt + 1}/{max_retries}): {inner_e}")
                        self.network_error_count += 1
                        if not relogin_attempted:
                            relogin_attempted = True
                            try:
                                baostock_logger.warning("Network drop detected, attempting BaoStock re-login")
                                await self._relogin()
                                self.network_error_count = 0
                            except Exception as relogin_error:
                                baostock_logger.error(f"BaoStock re-login failed: {relogin_error}")
                        if attempt < max_retries - 1:
                            delay = base_delay * (2 ** attempt)
                            baostock_logger.info(f"Retrying inner exception in {delay:.1f} seconds...")
                            await asyncio.sleep(delay)
                            continue
                    # 对于非网络异常直接向外抛
                    raise

            if rs is None or rs.error_code != '0':
                error_msg = rs.error_msg if rs else "rs is None"
                baostock_logger.error(f"Failed to query daily data: {error_msg}")

                # 特殊处理"用户未登录"或"网络"错误
                if rs and ("用户未登录" in rs.error_msg or "网络" in rs.error_msg):
                    baostock_logger.warning("BaoStock session expired or network error returned, marking as logged out")
                    self.is_logged_in = False

                    # 尝试重新登录并重试一次
                    try:
                        await self._relogin()
                        baostock_logger.info(f"Retrying {baostock_code} after re-login")

                        # 重新查询（加锁保护全局 socket）
                        async with BaostockSource._bs_lock:
                            rs = await self._run_bs_call(
                                bs.query_history_k_data_plus,
                                baostock_code,
                                start_date=start_str,
                                end_date=end_str,
                                frequency="d",
                                adjustflag=adjustment_config['adjustflag'],
                                fields="date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg,isST",
                                timeout=120.0
                            )

                        if rs.error_code != '0':
                            baostock_logger.error(f"Retry failed: {rs.error_msg}")
                            return []
                        else:
                            baostock_logger.info(f"Retry successful for {baostock_code}")
                    except Exception as retry_error:
                        baostock_logger.error(f"Retry attempt failed: {retry_error}")
                        return []

                return []

            # 转换为DataFrame（rs 数据已在锁内获取，迭代可在锁外进行）
            data_list = []
            while (rs.error_code == '0') & rs.next():
                data_list.append(rs.get_row_data())

            self._last_success_time = asyncio.get_event_loop().time()
            df = pd.DataFrame(data_list, columns=rs.fields)

            if df.empty:
                baostock_logger.info(f"No data found for {instrument_id} from {start_str} to {end_str}")
                return []

            # 转换数据格式
            adjustment_config = AdjustmentConfig.get_adjustment_config('baostock')
            quotes = []
            for _, row in df.iterrows():
                quote = {
                    # 基础交易数据
                    'time': pd.to_datetime(row['date']),
                    'instrument_id': instrument_id,
                    'open': float(row['open']) if row['open'] else 0.0,
                    'high': float(row['high']) if row['high'] else 0.0,
                    'low': float(row['low']) if row['low'] else 0.0,
                    'close': float(row['close']) if row['close'] else 0.0,
                    'volume': int(float(row['volume'])) if row['volume'] and float(row['volume']) > 0 else 0,
                    'amount': float(row['amount']) if row['amount'] and float(row['amount']) > 0 else 0.0,

                    # BaoStock 直接提供的扩展字段
                    'pre_close': float(row['preclose']) if row['preclose'] else 0.0,
                    'turnover': float(row['turn']) if row['turn'] else 0.0,
                    'tradestatus': int(row['tradestatus']) if row['tradestatus'] else 1,
                    'pct_change': float(row['pctChg']) if row['pctChg'] else 0.0,

                    # 复权信息 (非复权原始数据, 复权由本地引擎计算)
                    'factor': 1.0,
                    'adjustment_type': 'none',
                    'source': 'baostock'
                }
                quotes.append(quote)

            baostock_logger.info(f"Retrieved {len(quotes)} daily quotes for {instrument_id} ({start_str} to {end_str})")
            return quotes

        except Exception as e:
            # 网络错误处理
            if any(keyword in str(e).lower() for keyword in ["网络", "decode", "decompressing", "connection", "timeout", "urlopen", "broken pipe", "pipe", "reset", "abort", "eof"]):
                self.network_error_count += 1
                baostock_logger.warning(f"Network error #{self.network_error_count} for {instrument_id}: {e}")

                # 如果网络错误次数过多，增加等待时间
                if self.network_error_count >= 3:
                    wait_time = min(self.network_error_count * 5, 30)  # 最多等待30秒
                    baostock_logger.info(f"Waiting {wait_time}s due to consecutive network errors...")
                    await asyncio.sleep(wait_time)

                # 如果网络错误次数过多，强制重新连接
                if self.network_error_count >= self.max_network_errors:
                    baostock_logger.warning("Too many network errors, forcing reconnection...")
                    self.is_logged_in = False
                    try:
                        await self._relogin()
                        self.network_error_count = 0
                    except Exception as reconnect_error:
                        baostock_logger.error(f"Failed to reconnect: {reconnect_error}")
                        return []
            else:
                baostock_logger.error(f"Failed to get daily data from Baostock for {instrument_id}: {e}")
            return []

    
    async def _ensure_login(self):
        """确保登录状态，如果未登录则重新登录"""
        # 如果已经标记为已登录，且最近有成功操作，则跳过检查
        if self.is_logged_in:
            return

        # 如果标记为未登录，执行重新登录
        if not self.is_logged_in:
            baostock_logger.warning("BaoStock session expired, re-logging in...")
            await self._relogin()

    async def _relogin(self):
        """重新登录BaoStock（加锁保护全局 socket）"""
        try:
            async with BaostockSource._bs_lock:
                # 先尝试登出（如果还有连接）
                if self.is_logged_in:
                    try:
                        await self._run_bs_call(bs.logout, timeout=5)
                    except Exception:
                        pass  # 忽略登出错误
                    self.is_logged_in = False

                # 重新登录
                lg = await self._run_bs_call(bs.login, timeout=15)
                if lg.error_code != '0':
                    baostock_logger.error(f"BaoStock re-login failed: {lg.error_msg}")
                    raise DataSourceError(
                        f"BaoStock re-login failed: {lg.error_msg}",
                        ErrorCodes.DATASOURCE_CONNECTION_FAILED
                    )

                self.is_logged_in = True
                baostock_logger.info("BaoStock re-login successful")

        except DataSourceError:
            raise
        except Exception as e:
            baostock_logger.error(f"Error during BaoStock re-login: {e}")
            raise DataSourceError(
                f"Failed to re-login BaoStock: {e}",
                ErrorCodes.DATASOURCE_CONNECTION_FAILED
            ) from e

    async def health_check(self) -> bool:
        """轻量化健康检查

        不再发起实际的数据查询请求，避免与业务任务争抢全局 socket。
        检查逻辑：
            1. 检查 is_logged_in 标记
            2. 检查最近一次成功 API 调用的时间距今是否在 600s 内
            3. 若超过阈值则获取锁后执行一次轻量的 query_trade_dates 探测
        """
        try:
            if not self.is_logged_in:
                return False

            # 如果最近 600s 内有成功调用，直接认为健康
            now = asyncio.get_event_loop().time()
            if self._last_success_time > 0 and (now - self._last_success_time) < 600:
                baostock_logger.debug("Baostock health check: OK (recent success)")
                return True

            # 超过阈值，执行一次轻量探测（加锁保护全局 socket）
            async with BaostockSource._bs_lock:
                rs = await self._run_bs_call(
                    bs.query_trade_dates,
                    start_date='2024-01-02',
                    end_date='2024-01-02',
                    timeout=15.0
                )

            if rs.error_code == '0':
                self._last_success_time = asyncio.get_event_loop().time()
                return True
            return False

        except asyncio.TimeoutError:
            baostock_logger.error("Baostock health check timed out")
            return False
        except Exception as e:
            baostock_logger.error(f"Baostock health check failed: {e}")
            return False

    async def get_latest_daily_data(self, instrument_id: str, symbol: str) -> Optional[Dict[str, Any]]:
        """获取最新日线数据"""
        try:
            await self.rate_limiter.acquire()

            # 转换为Baostock代码格式
            if 'SH' in instrument_id or 'SSE' in instrument_id:
                baostock_code = f"sh.{symbol}"
            elif 'SZ' in instrument_id:
                baostock_code = f"sz.{symbol}"
            else:
                baostock_logger.error(f"Cannot parse instrument_id: {instrument_id}")
                return None

            # 获取最近5个交易日的数据（加锁保护全局 socket）
            end_date = datetime.now().strftime('%Y-%m-%d')
            start_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')

            async with BaostockSource._bs_lock:
                rs = await self._run_bs_call(
                    bs.query_history_k_data_plus,
                    baostock_code,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    fields="date,code,open,high,low,close,preclose,volume,amount"
                )

            if rs.error_code != '0':
                baostock_logger.error(f"Failed to query latest data: {rs.error_msg}")
                return None

            # 获取复权配置
            adjustment_config = AdjustmentConfig.get_adjustment_config('baostock')

            # 转换为DataFrame并获取最新记录
            data_list = []
            while (rs.error_code == '0') & rs.next():
                data_list.append(rs.get_row_data())

            if not data_list:
                return None

            # 获取最新一条记录
            latest_record = data_list[-1]

            return {
                'time': pd.to_datetime(latest_record[0]),
                'instrument_id': instrument_id,
                'open': float(latest_record[2]) if latest_record[2] else 0.0,
                'high': float(latest_record[3]) if latest_record[3] else 0.0,
                'low': float(latest_record[4]) if latest_record[4] else 0.0,
                'close': float(latest_record[5]) if latest_record[5] else 0.0,
                'volume': int(float(latest_record[7])) if latest_record[7] and float(latest_record[7]) > 0 else 0,
                'amount': float(latest_record[8]) if latest_record[8] and float(latest_record[8]) > 0 else 0.0,
                'factor': 1.0,
                'adjustment_type': 'none'
            }

        except Exception as e:
            baostock_logger.error(f"Failed to get latest daily data from Baostock for {instrument_id}: {e}")
            return None

    async def get_trading_calendar(self, exchange: str, start_date: date,
                                  end_date: date) -> List[Dict[str, Any]]:
        """获取交易日历（BaoStock交易字典）"""
        try:
            await self.rate_limiter.acquire()
            await self._ensure_login()

            baostock_logger.info(f"Getting trading calendar for {exchange} from {start_date} to {end_date}")

            # BaoStock使用query_trade_dates接口获取交易日历（加锁保护全局 socket）
            start_str = start_date.strftime('%Y-%m-%d')
            end_str = end_date.strftime('%Y-%m-%d')

            # 获取交易日历数据
            async with BaostockSource._bs_lock:
                rs = await self._run_bs_call(
                    bs.query_trade_dates,
                    start_date=start_str,
                    end_date=end_str,
                    timeout=30.0
                )

                if rs.error_code != '0':
                    baostock_logger.error(f"Failed to query trading calendar: {rs.error_msg}")
                    # 如果错误是登录相关，更新登录状态
                    if '用户未登录' in rs.error_msg or 'not login' in rs.error_msg.lower():
                        baostock_logger.warning("BaoStock login status lost, updating session state")
                        self.is_logged_in = False
                    return []

                # 在锁内完成 rs 数据迭代（rs 与 socket 关联）
                calendar_data = []
                while (rs.error_code == '0') & rs.next():
                    calendar_data.append(rs.get_row_data())

            self._last_success_time = asyncio.get_event_loop().time()

            if not calendar_data:
                baostock_logger.warning(f"No trading calendar data found for {exchange}")
                return []

            df = pd.DataFrame(calendar_data, columns=rs.fields)

            # 转换为标准格式
            trading_calendar = []
            for _, row in df.iterrows():
                trade_date = pd.to_datetime(row['calendar_date'])  # 保持datetime类型，不转换为date
                is_trading = row['is_trading_day'] == '1'

                calendar_entry = {
                    'exchange': exchange,
                    'date': trade_date,
                    'is_trading_day': is_trading,
                    'reason': None if is_trading else 'Non-trading day',
                    'session_type': 'full_day' if is_trading else None,
                    'source': 'baostock',
                    'created_at': datetime.now(),
                    'updated_at': datetime.now()
                }
                trading_calendar.append(calendar_entry)

            baostock_logger.info(f"Retrieved {len(trading_calendar)} trading calendar entries from Baostock for {exchange}")
            return trading_calendar

        except Exception as e:
            baostock_logger.error(f"Failed to get trading calendar from Baostock for {exchange}: {e}")
            return []

    async def get_adjustment_factors(self, instrument_id: str, symbol: str,
                                     start_date: datetime, end_date: datetime
                                     ) -> Optional[List[Dict[str, Any]]]:
        """获取复权因子数据

        调用 bs.query_adjust_factor 获取除权除息因子.
        返回格式: [{instrument_id, ex_date, factor, cumulative_factor, source}, ...]
        """
        try:
            await self.rate_limiter.acquire()
            await self._ensure_login()

            # 转换为 BaoStock 代码格式
            if 'SH' in instrument_id or 'SSE' in instrument_id:
                baostock_code = f"sh.{symbol}"
            elif 'SZ' in instrument_id:
                baostock_code = f"sz.{symbol}"
            elif 'BJ' in instrument_id or 'BSE' in instrument_id:
                baostock_code = f"bj.{symbol}"
            else:
                baostock_logger.error(f"Cannot parse instrument_id for factors: {instrument_id}")
                return []

            # BaoStock returns a sparse cumulative-factor sequence. Query from
            # the market-history anchor so the first requested event can be
            # derived from its predecessor before the result is windowed.
            query_start = min(start_date, _BAOSTOCK_FACTOR_HISTORY_START)
            start_str = query_start.strftime('%Y-%m-%d')
            end_str = end_date.strftime('%Y-%m-%d')

            # 加锁保护全局 socket
            async with BaostockSource._bs_lock:
                rs = await self._run_bs_call(
                    bs.query_adjust_factor,
                    code=baostock_code,
                    start_date=start_str,
                    end_date=end_str
                )

                if rs.error_code != '0':
                    baostock_logger.error(
                        f"Failed to query adjust factors for {baostock_code}: {rs.error_msg}"
                    )
                    return []

                data_list = []
                while (rs.error_code == '0') & rs.next():
                    data_list.append(rs.get_row_data())

            self._last_success_time = asyncio.get_event_loop().time()

            if not data_list:
                baostock_logger.debug(
                    f"No adjustment factors for {instrument_id} ({start_str} to {end_str})"
                )
                return []

            raw_rows = pd.DataFrame(data_list, columns=rs.fields).to_dict('records')
            factors = self._normalize_adjustment_factor_rows(
                raw_rows,
                instrument_id=instrument_id,
                start_date=start_date,
                end_date=end_date,
            )

            baostock_logger.info(
                f"Retrieved {len(factors)} adjustment factors for {instrument_id} ({start_str} to {end_str})"
            )
            return factors

        except DataSourceError as e:
            if e.error_code == ErrorCodes.DATASOURCE_RATE_LIMIT:
                baostock_logger.warning(
                    "BaoStock factor source unavailable due to access governance: %s",
                    e,
                )
                return None
            baostock_logger.error(
                f"Failed to get adjustment factors from Baostock for {instrument_id}: {e}"
            )
            return []
        except Exception as e:
            baostock_logger.error(
                f"Failed to get adjustment factors from Baostock for {instrument_id}: {e}"
            )
            return []

    @staticmethod
    def _positive_float(value: Any) -> Optional[float]:
        """Return a finite positive float, otherwise ``None``."""
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        if pd.isna(number) or number <= 0:
            return None
        return number

    @classmethod
    def _normalize_adjustment_factor_rows(
        cls,
        rows: List[Dict[str, Any]],
        *,
        instrument_id: str,
        start_date: datetime,
        end_date: datetime,
    ) -> List[Dict[str, Any]]:
        """Convert BaoStock cumulative rows into sparse single-event factors.

        ``query_adjust_factor`` is sparse by ``dividOperateDate``. Empirical
        source sequences show ``backAdjustFactor`` (and commonly
        ``adjustFactor``) carrying cumulative semantics, while this project's
        provider contract requires ``factor`` to be the adjacent event ratio.
        """
        parsed_by_date: Dict[datetime, Dict[str, Any]] = {}
        for row in rows:
            try:
                ex_date = pd.to_datetime(row.get('dividOperateDate')).to_pydatetime()
            except (TypeError, ValueError, AttributeError):
                baostock_logger.warning(
                    f"Failed to parse BaoStock factor date for {instrument_id}: "
                    f"{row.get('dividOperateDate')!r}"
                )
                continue
            if pd.isna(ex_date):
                baostock_logger.warning(
                    f"Skipping empty BaoStock factor date for {instrument_id}"
                )
                continue
            cumulative = cls._positive_float(row.get('backAdjustFactor'))
            if cumulative is None:
                cumulative = cls._positive_float(row.get('adjustFactor'))
            if cumulative is None:
                baostock_logger.warning(
                    f"Skipping invalid BaoStock cumulative factor for "
                    f"{instrument_id} on {ex_date.date()}"
                )
                continue
            parsed_by_date[ex_date] = {
                'ex_date': ex_date,
                'cumulative_factor': cumulative,
                'fore_adjust_factor': cls._positive_float(
                    row.get('foreAdjustFactor')
                ) or 1.0,
            }

        previous_cumulative = 1.0
        factors: List[Dict[str, Any]] = []
        for item in sorted(parsed_by_date.values(), key=lambda value: value['ex_date']):
            cumulative = item['cumulative_factor']
            event_factor = cumulative / previous_cumulative
            previous_cumulative = cumulative
            ex_date = item['ex_date']
            if ex_date < start_date or ex_date > end_date:
                continue
            if abs(event_factor - 1.0) <= _FACTOR_EPSILON:
                continue
            factors.append({
                'instrument_id': instrument_id,
                'ex_date': ex_date,
                'factor': event_factor,
                'cumulative_factor': cumulative,
                'fore_adjust_factor': item['fore_adjust_factor'],
                'source': 'baostock',
                'source_profile': 'baostock_query_adjust_factor',
            })
        return factors

    async def close(self):
        """关闭数据源连接（加锁保护全局 socket）"""
        try:
            if self.is_logged_in:
                async with BaostockSource._bs_lock:
                    await self._run_bs_call(bs.logout, timeout=5)
                    self.is_logged_in = False
                baostock_logger.info("Baostock logged out successfully")
        except Exception as e:
            baostock_logger.error(f"Error during Baostock logout: {e}")
        finally:
            self.is_logged_in = False
            self._access_governor.release_session()
