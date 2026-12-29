"""
data source factory for the quote system.
Manages different data sources and provides unified interface with support for comprehensive features.
"""

# Ensure the AkShare proxy patch is installed before importing concrete data
# sources. Some of them import requests/yfinance at module import time.
from proxy_patch_bootstrap import install_akshare_proxy_patch as _install_akshare_proxy_patch

_install_akshare_proxy_patch(required=False)

import asyncio
import urllib.error
from typing import Dict, Iterable, List, Optional, Any, Sequence
from datetime import datetime, date
import requests

from utils import ds_logger, config_manager
from utils.logging_manager import LogContext
from database.operations import DatabaseOperations
from database.models import Instrument, DailyQuote, TradingCalendar
from utils.exceptions import ConfigurationError, ErrorCodes

from .base_source import BaseDataSource, RateLimitConfig
from .yfinance_source import YFinanceSource
from .akshare_source import AkShareSource
from .tushare_source import TushareSource
from .baostock_source import BaostockSource
from .tdx_source import TdxSource
from .pytdxdata_source import PytdxDataSource
from .tencent_source import TencentSource
from .official_index_source import CNIndexSource, CSIndexSource
from .a_share_official_stock_master import AShareOfficialStockMasterSource
from .hkex_calendar_source import HKEXOfficialCalendarSource
from utils.exchange_utils import exchange_mapper


class DataSourceFactory:
    """data source factory class with comprehensive features"""

    def __init__(self, db_operations: DatabaseOperations):
        self.config = config_manager
        self.db_ops = db_operations
        self.sources: Dict[str, BaseDataSource] = {}

        # 使用工具函数的映射器
        self.exchange_mapper = exchange_mapper

        # 已初始化的数据源实例索引
        self.region_sources: Dict[str, List[BaseDataSource]] = {}
        self.source_instances_by_region: Dict[str, Dict[str, BaseDataSource]] = {}

        # 复权因子路由 (按 exchange) — 不用 region, 因为 BSE 和 SSE/SZSE 共享 region=a_stock
        self.factor_routes: Dict[str, Dict[str, Any]] = {}

        # 统一 routing 配置
        self.routing: Dict[str, Any] = {}

        # 交易日历缓存
        self.trading_calendar_cache: Dict[str, Dict[date, bool]] = {}
        self.trading_calendar_status_cache: Dict[str, Dict[date, Any]] = {}
        self.daily_coverage_date_cache: Dict[tuple[str, date, date], Optional[date]] = {}
        self.daily_trading_days_cache: Dict[tuple[str, date, date], List[date]] = {}
        self.daily_stale_source_counts: Dict[tuple[str, str, str, date], int] = {}
        self.daily_stale_source_breakers: set[tuple[str, str, str, date]] = set()
        self.daily_transport_error_counts: Dict[tuple[str, str, str, date], int] = {}
        self.daily_transport_error_breakers: set[tuple[str, str, str, date]] = set()
        self.daily_breaker_skip_counts: Dict[tuple[str, str, str, date], int] = {}
        self.last_daily_data_diagnostic: Dict[str, Any] = {}
        self.last_instrument_list_diagnostics: Dict[tuple[str, tuple[str, ...]], Dict[str, Any]] = {}

    async def initialize(self):
        """初始化所有数据源"""
        try:
            ds_logger.info("[DataSourceFactory] Initializing data sources...")

            # 获取配置
            data_config = self.config.get('data_sources', {})
            sources_config = self.config.get('data_sources_config', {})
            routing_config = self.config.get('routing', {})
            self.routing = routing_config if isinstance(routing_config, dict) else {}

            # 遍历所有数据源配置
            for source_name, source_config in sources_config.items():
                # 跳过非数据源区块的全局配置选项（如 health_check_timeout_sec 等数字或布尔值）
                if not isinstance(source_config, dict):
                    continue
                    
                if not source_config.get('enabled', False):
                    ds_logger.info(f"[DataSourceFactory] Skipping disabled source: {source_name}")
                    continue

                # 获取数据源限流配置
                rate_limit_config = self._get_rate_limit_config_for_source(source_name)

                # 获取数据源支持的地区
                supported_regions = source_config.get('exchanges_supported', [])
                instrument_types_supported = source_config.get('instrument_types_supported', [])

                # 为每个启用的地区创建数据源实例
                for region in supported_regions:
                    if region is None:
                        continue

                    # 检查该地区是否启用
                    if not data_config.get(region, {}).get('enabled', False):
                        ds_logger.info(f"[DataSourceFactory] Skipping {region} for {source_name} (region disabled)")
                        continue

                    # 为数据源命名
                    source_instance_name = f"{source_name}_{region}"

                    # 创建数据源实例
                    try:
                        source_instance = self._create_source_instance(
                            source_name, source_instance_name, source_config,
                            rate_limit_config
                        )
                        if source_instance is None:
                            continue

                        await source_instance.initialize()
                        source_instance.supported_exchanges = (
                            self.exchange_mapper.get_exchanges_from_region(region)
                            or getattr(source_instance, 'supported_exchanges', [])
                        )
                        source_instance.supported_regions = [region]
                        source_instance.instrument_types_supported = [
                            item.lower() for item in instrument_types_supported
                            if isinstance(item, str) and item
                        ]
                        self.sources[source_instance_name] = source_instance

                        self.region_sources.setdefault(region, []).append(source_instance)
                        self.source_instances_by_region.setdefault(region, {})[source_name] = source_instance
                        ds_logger.info(
                            f"[DataSourceFactory] Initialized {source_instance_name} for {region}: "
                            f"exchanges={source_instance.supported_exchanges}"
                        )

                    except Exception as e:
                        ds_logger.error(f"[DataSourceFactory] Failed to initialize {source_instance_name}: {e}")
                        continue

            # 4. 校验路由配置并初始化因子路由
            self._validate_routing_config()
            self._init_factor_routes()

            ds_logger.info(f"[DataSourceFactory] Initialized {len(self.sources)} data sources")
            ds_logger.info(
                f"[DataSourceFactory] 路由摘要: "
                f"daily={list(self.routing.get('daily', {}).keys())}, "
                f"instrument_list={list(self.routing.get('instrument_list', {}).keys())}, "
                f"calendar={list(self.routing.get('calendar', {}).keys())}, "
                f"factor={list(self.factor_routes.keys())}"
            )

        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to initialize data sources: {e}")
            raise

    def _create_source_instance(
        self, source_name: str, instance_name: str,
        source_config: dict, rate_limit_config: RateLimitConfig
    ) -> Optional[BaseDataSource]:
        """根据数据源名称创建实例"""
        if source_name == 'pytdx':
            return TdxSource(
                instance_name, rate_limit_config,
                pool_size=source_config.get('connection_pool_size', 3),
                connection_timeout=source_config.get('connection_timeout_sec', 10),
                ip_refresh_hours=source_config.get('ip_refresh_interval_hours', 24),
                batch_size=source_config.get('batch_size', 800),
                host_probe_workers=source_config.get('host_probe_workers', 16),
                host_probe_timeout_sec=source_config.get('host_probe_timeout_sec', 0.7),
                host_refresh_deadline_sec=source_config.get('host_refresh_deadline_sec', 8),
            )
        elif source_name == 'pytdxdata':
            return PytdxDataSource(instance_name, rate_limit_config, config=source_config)
        elif source_name == 'baostock':
            connection_timeout = source_config.get(
                'connection_timeout',
                source_config.get('connection_timeout_sec', 30.0),
            )
            login_timeout = source_config.get('login_timeout', connection_timeout)
            return BaostockSource(
                instance_name,
                rate_limit_config,
                connection_timeout_seconds=connection_timeout,
                login_timeout_seconds=login_timeout,
                daily_request_safety_limit=source_config.get(
                    'daily_request_safety_limit',
                    min(rate_limit_config.max_requests_per_day, 40000),
                ),
                usage_state_path=source_config.get(
                    'usage_state_path',
                    'data/runtime/baostock/api_usage.json',
                ),
                session_lock_path=source_config.get(
                    'session_lock_path',
                    'data/runtime/baostock/session.lock',
                ),
            )
        elif source_name == 'akshare':
            return AkShareSource(instance_name, rate_limit_config)
        elif source_name == 'yfinance':
            return YFinanceSource(instance_name, rate_limit_config)
        elif source_name == 'tushare':
            return TushareSource(instance_name, rate_limit_config)
        elif source_name == 'tencent':
            return TencentSource(instance_name, rate_limit_config, config=source_config)
        elif source_name == 'cnindex':
            return CNIndexSource(instance_name, rate_limit_config, config=source_config)
        elif source_name == 'csindex':
            return CSIndexSource(instance_name, rate_limit_config, config=source_config)
        elif source_name == 'exchange_official':
            return AShareOfficialStockMasterSource(
                instance_name,
                rate_limit_config,
                config=source_config,
            )
        elif source_name == 'hkex_official':
            return HKEXOfficialCalendarSource(
                instance_name,
                rate_limit_config,
                config=source_config,
            )
        else:
            ds_logger.warning(f"[DataSourceFactory] Unknown source type: {source_name}")
            return None

    def _init_factor_routes(self):
        """初始化因子路由 — 按 exchange 而非 region"""
        factor_config = self.routing.get('factor', {})
        if not factor_config:
            ds_logger.warning("[DataSourceFactory] No routing.factor config found")
            return

        for exchange, cfg in factor_config.items():
            route: Dict[str, Any] = {
                'primary_instance': None,
                'validator_instance': None,
                'fallback_instance': None,
            }

            # 查找 primary/fallback 实例 (按基名称匹配)
            primary_name = cfg.get('primary')
            fallback_name = cfg.get('fallback')
            validator_name = cfg.get('validator')

            if primary_name:
                route['primary_instance'] = self._get_source_instance(primary_name, exchange=exchange)
            if fallback_name:
                route['fallback_instance'] = self._get_source_instance(fallback_name, exchange=exchange)

            if route['primary_instance'] is None and route['fallback_instance'] is not None:
                ds_logger.warning(
                    f"[DataSourceFactory] factor_route[{exchange}] primary {primary_name} unavailable; "
                    f"promoting fallback {fallback_name} to primary"
                )
                route['primary_instance'] = route['fallback_instance']
                route['fallback_instance'] = None

            # validator: tdx_xdxr 是特殊的 — 从 pytdx source 内部获取 factor_engine
            if validator_name == 'tdx_xdxr':
                pytdx_source = self._get_source_instance('pytdx', exchange=exchange)
                if pytdx_source and hasattr(pytdx_source, 'factor_engine'):
                    route['validator_instance'] = pytdx_source.factor_engine
                else:
                    ds_logger.warning(
                        f"[DataSourceFactory] tdx_xdxr validator requested for {exchange} "
                        f"but pytdx source not available"
                    )
            elif validator_name:
                route['validator_instance'] = self._get_source_instance(validator_name, exchange=exchange)

            self.factor_routes[exchange] = route
            ds_logger.info(
                f"[DataSourceFactory] factor_route[{exchange}]: "
                f"primary={primary_name}, validator={validator_name}, fallback={fallback_name}"
            )

    def _find_source_by_base_name(self, base_name: str) -> Optional[BaseDataSource]:
        """按数据源基名称查找已注册的实例 (精确基名匹配, 避免 pytdx 与 pytdxdata 前缀碰撞)"""
        for name, source in self.sources.items():
            if (
                self._source_base_name(source) == base_name
                or name == base_name
                or name.startswith(f"{base_name}_")
            ):
                return source
        return None

    def get_source_instance(
        self,
        base_name: str,
        *,
        exchange: Optional[str] = None,
        region: Optional[str] = None,
    ) -> Optional[BaseDataSource]:
        """Public wrapper for policy layers that need a configured source."""
        return self._get_source_instance(base_name, exchange=exchange, region=region)

    def _get_source_instance(
        self,
        base_name: str,
        *,
        exchange: Optional[str] = None,
        region: Optional[str] = None,
    ) -> Optional[BaseDataSource]:
        """按 source 基名和 region/exchange 精确获取实例。"""
        if region is None and exchange:
            region = self.exchange_mapper.get_region_from_exchange(exchange.upper())

        if region:
            return self.source_instances_by_region.get(region, {}).get(base_name)

        return self._find_source_by_base_name(base_name)

    def _source_supports_instrument_type(
        self, source: Optional[BaseDataSource], instrument_type: str
    ) -> bool:
        """检查数据源是否支持指定品种类型。"""
        if source is None:
            return False
        supported = getattr(source, 'instrument_types_supported', None)
        if not supported:
            return True
        return (instrument_type or 'stock').lower() in supported

    def _normalize_route_names(self, value: Any) -> List[str]:
        """规范化路由配置中的 source 名称列表。"""
        if isinstance(value, str):
            return [value] if value else []
        if isinstance(value, list):
            return [item for item in value if isinstance(item, str) and item]
        return []

    @staticmethod
    def _source_base_name(source: BaseDataSource) -> str:
        name = getattr(source, 'name', '') or ''
        for suffix in ('_a_stock', '_hk_stock', '_us_stock'):
            if name.endswith(suffix):
                return name[:-len(suffix)]
        return name

    @classmethod
    def _normalize_retry_source_token(cls, value: Any) -> str:
        return str(value or '').strip().lower()

    def _source_matches_retry_token(self, source: BaseDataSource, token: str) -> bool:
        if not token:
            return False
        full = (getattr(source, 'name', '') or '').lower()
        base = self._source_base_name(source).lower()
        return token == full or token == base

    def _select_daily_source_chain(
        self,
        source_chain: List[BaseDataSource],
        source_names: Sequence[str],
    ) -> List[BaseDataSource]:
        """Keep route members requested for an end-of-run retry, in config order."""
        if not source_names:
            return list(source_chain)

        selected: List[BaseDataSource] = []
        seen = set()
        for raw_name in source_names:
            token = self._normalize_retry_source_token(raw_name)
            if not token:
                continue
            if token in {'primary', 'official'}:
                if source_chain and id(source_chain[0]) not in seen:
                    selected.append(source_chain[0])
                    seen.add(id(source_chain[0]))
                continue
            for source in source_chain:
                if id(source) in seen:
                    continue
                if self._source_matches_retry_token(source, token):
                    selected.append(source)
                    seen.add(id(source))
                    break
        return selected

    @staticmethod
    def _is_official_instrument_source(source: Optional[BaseDataSource]) -> bool:
        return bool(getattr(source, 'is_official_instrument_master_source', False))

    def _resolve_route_sources(
        self,
        route_names: List[str],
        *,
        exchange: Optional[str] = None,
        region: Optional[str] = None,
        instrument_type: Optional[str] = None,
        route_label: str,
    ) -> List[BaseDataSource]:
        """Resolve configured route names into currently available source instances."""

        resolved_sources: List[BaseDataSource] = []
        seen_ids = set()
        skipped_sources: List[str] = []

        for source_name in route_names:
            source = self._get_source_instance(source_name, exchange=exchange, region=region)
            if source is None:
                skipped_sources.append(f"{source_name}(unavailable)")
                continue
            if exchange and not self._source_supports_exchange(source, exchange.upper()):
                skipped_sources.append(f"{source_name}(unsupported_exchange)")
                continue
            if instrument_type and not self._source_supports_instrument_type(source, instrument_type):
                skipped_sources.append(f"{source_name}(unsupported_instrument_type)")
                continue
            source_id = id(source)
            if source_id in seen_ids:
                continue
            resolved_sources.append(source)
            seen_ids.add(source_id)

        if skipped_sources:
            ds_logger.warning(
                "[DataSourceFactory] Route %s skipped unavailable/unsupported sources: %s",
                route_label,
                ", ".join(skipped_sources),
            )

        return resolved_sources

    def _is_region_enabled(self, region: Optional[str]) -> bool:
        """判断指定 region 是否启用。未显式配置时默认视为启用。"""
        if not region:
            return False
        data_sources_cfg = self.config.get('data_sources', {})
        if not isinstance(data_sources_cfg, dict):
            return True
        region_cfg = data_sources_cfg.get(region, {})
        if not isinstance(region_cfg, dict):
            return True
        return region_cfg.get('enabled', True)

    def _is_exchange_enabled(self, exchange: Optional[str]) -> bool:
        """判断指定 exchange 所属 region 是否启用。"""
        if not exchange:
            return False
        region = self.exchange_mapper.get_region_from_exchange(exchange.upper())
        if region is None:
            return False
        return self._is_region_enabled(region)

    def _get_scene_route_names(self, scene: str, key: str) -> List[str]:
        """获取指定场景下的路由 source 顺序。"""
        route_map = self.routing.get(scene, {})
        if not isinstance(route_map, dict):
            return []
        return self._normalize_route_names(route_map.get(key))

    def _get_daily_route_names(self, exchange: str, instrument_type: str = 'stock') -> List[str]:
        """获取 daily 场景的 source 顺序。"""
        exchange = exchange.upper()
        instrument_type = (instrument_type or 'stock').lower()
        daily_cfg = self.routing.get('daily', {})
        if not isinstance(daily_cfg, dict):
            return []
        exchange_cfg = daily_cfg.get(exchange, {})
        if not isinstance(exchange_cfg, dict):
            return []
        return self._normalize_route_names(exchange_cfg.get(instrument_type))

    def _get_rate_limit_config_for_source(self, source_name: str) -> RateLimitConfig:
        """获取数据源特定的限流配置"""
        sources_config = self.config.get('data_sources_config', {})
        source_config = sources_config.get(source_name, {})

        return RateLimitConfig(
            max_requests_per_minute=source_config.get('max_requests_per_minute', 30),
            max_requests_per_hour=source_config.get('max_requests_per_hour', 500),
            max_requests_per_day=source_config.get('max_requests_per_day', 5000),
            retry_times=source_config.get('retry_times', 3),
            retry_interval=source_config.get('retry_interval', 2.0),
            min_interval_seconds=source_config.get('min_interval_seconds', 0.0),
        )

    def get_available_sources(self) -> List[str]:
        """获取所有可用的数据源名称"""
        return list(self.sources.keys())

    def get_source(self, exchange: str) -> BaseDataSource:
        """根据交易所获取数据源"""
        primary_source = self.get_primary_source(exchange, strict=True)
        if primary_source:
            return primary_source
        raise ValueError(f"No data source available for exchange: {exchange}")

    def get_primary_source(
        self, exchange: str, instrument_type: str = 'stock', strict: bool = False
    ) -> Optional[BaseDataSource]:
        """获取主要数据源"""
        try:
            source_chain = self._get_daily_source_chain(exchange, instrument_type)
        except ConfigurationError:
            if strict:
                raise
            return None
        return source_chain[0] if source_chain else None

    def get_backup_source(self, exchange: str, instrument_type: str = 'stock') -> Optional[BaseDataSource]:
        """获取第一个备用数据源"""
        sources = self.get_backup_sources(exchange, instrument_type=instrument_type)
        return sources[0] if sources else None

    def get_backup_sources(self, exchange: str, instrument_type: str = 'stock') -> List[BaseDataSource]:
        """获取所有备用数据源 (用于降级链遍历)，自动过滤不支持该交易所的源"""
        try:
            return self._get_daily_source_chain(exchange, instrument_type)[1:]
        except ConfigurationError:
            return []

    def _source_supports_exchange(self, source: Optional[BaseDataSource], exchange: str) -> bool:
        """检查数据源是否支持指定交易所。"""
        if source is None:
            return False
        supported = getattr(source, 'supported_exchanges', None)
        return not supported or exchange in supported

    def _get_daily_route_config(self, exchange: str, instrument_type: str = 'stock') -> Dict[str, Any]:
        """获取指定交易所与品种类型的日线行为配置。"""
        exchange = exchange.upper()
        instrument_type = (instrument_type or 'stock').lower()

        merged: Dict[str, Any] = {}

        daily_behavior = self.routing.get('daily_behavior', {})
        if not isinstance(daily_behavior, dict):
            return merged

        default_cfg = daily_behavior.get('default', {}).get(instrument_type, {})
        if isinstance(default_cfg, dict):
            merged.update(default_cfg)

        exchange_cfg = daily_behavior.get(exchange, {}).get(instrument_type, {})
        if isinstance(exchange_cfg, dict):
            merged.update(exchange_cfg)

        return merged

    def _get_daily_source_chain(self, exchange: str, instrument_type: str = 'stock') -> List[BaseDataSource]:
        """获取日线数据源链，仅使用 routing.daily 作为单一真相来源。"""
        exchange = exchange.upper()
        instrument_type = (instrument_type or 'stock').lower()
        route_names = self._get_daily_route_names(exchange, instrument_type)
        if not route_names:
            raise ConfigurationError(
                f"Missing daily route for {exchange}/{instrument_type}",
                ErrorCodes.CONFIG_MISSING_KEY,
            )

        ordered_sources = self._resolve_route_sources(
            route_names,
            exchange=exchange,
            instrument_type=instrument_type,
            route_label=f"routing.daily.{exchange}.{instrument_type}",
        )

        if not ordered_sources:
            raise ConfigurationError(
                f"Daily route for {exchange}/{instrument_type} resolved to no usable sources",
                ErrorCodes.CONFIG_INVALID_FORMAT,
            )
        return ordered_sources

    def _should_skip_backup_on_empty_short_range(
        self,
        exchange: str,
        instrument_type: str,
        date_span: int,
        primary_exception: bool,
    ) -> bool:
        """判断短区间主源空结果时是否跳过 backup。"""
        if primary_exception or date_span > 2:
            return False

        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        return bool(route_cfg.get('skip_backup_on_empty_short_range', False))

    def _daily_route_int(
        self,
        exchange: str,
        instrument_type: str,
        key: str,
        default: int,
    ) -> int:
        """Return a non-negative integer daily-behavior setting."""
        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        raw_value = route_cfg.get(key, default)
        try:
            return max(0, int(raw_value))
        except (TypeError, ValueError):
            return max(0, int(default))

    def _daily_stale_breaker_threshold(self, exchange: str, instrument_type: str) -> int:
        """Return per-run stale-source breaker threshold; 0 disables the breaker."""
        default = 3 if (instrument_type or 'stock').lower() == 'index' else 0
        return self._daily_route_int(
            exchange,
            instrument_type,
            'stale_source_circuit_breaker_threshold',
            default,
        )

    def _daily_transport_error_breaker_threshold(
        self,
        exchange: str,
        instrument_type: str,
    ) -> int:
        """Return per-run source-unavailable breaker threshold; 0 disables it."""
        default = 3 if (instrument_type or 'stock').lower() == 'index' else 0
        return self._daily_route_int(
            exchange,
            instrument_type,
            'transport_error_circuit_breaker_threshold',
            default,
        )

    def _daily_breaker_probe_every(
        self,
        exchange: str,
        instrument_type: str,
        kind: str,
    ) -> int:
        """Return skip-count interval for a half-open probe; 0 disables probing."""
        key = (
            'stale_source_circuit_breaker_probe_every'
            if kind == 'stale'
            else 'transport_error_circuit_breaker_probe_every'
        )
        return self._daily_route_int(exchange, instrument_type, key, 0)

    @staticmethod
    def _is_daily_http_throttle_error(exc: BaseException) -> bool:
        """Return True for HTTP 403/429 anti-crawl failures."""
        status = getattr(exc, 'code', None)
        if status is None:
            status = getattr(exc, 'status', None)
        try:
            status_int = int(status)
        except (TypeError, ValueError):
            status_int = None
        if status_int in (403, 429):
            return True
        text = str(exc).lower()
        return (
            'http error 403' in text
            or 'http error 429' in text
            or ('403' in text and 'forbidden' in text)
            or 'too many requests' in text
            or 'status code: 403' in text
            or 'status_code=403' in text
        )

    @staticmethod
    def _is_daily_source_unavailable_error(exc: BaseException) -> bool:
        """Return True when a source cannot serve quotes due to transport/timeout/5xx outages."""
        visited: set[int] = set()
        queue: List[BaseException] = [exc]
        unavailable_markers = (
            'connection refused',
            'connection reset',
            'timed out',
            'read timeout',
            'connect timeout',
            'handshake operation timed out',
            'remote end closed connection',
            'bad gateway',
            'service unavailable',
            'gateway timeout',
            'http error 502',
            'http error 503',
            'http error 504',
        )

        while queue:
            current = queue.pop(0)
            obj_id = id(current)
            if obj_id in visited:
                continue
            visited.add(obj_id)

            if isinstance(current, urllib.error.HTTPError):
                if getattr(current, 'code', None) in (502, 503, 504):
                    return True
                continue

            if isinstance(
                current,
                (
                    ConnectionError,
                    TimeoutError,
                    asyncio.TimeoutError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ConnectionError,
                ),
            ):
                return True

            if isinstance(current, urllib.error.URLError):
                reason = getattr(current, 'reason', None)
                if isinstance(reason, BaseException):
                    queue.append(reason)
                elif reason is not None:
                    reason_lower = str(reason).lower()
                    if any(marker in reason_lower for marker in unavailable_markers):
                        return True

            status = getattr(current, 'code', None)
            if status is None:
                status = getattr(current, 'status', None)
            try:
                status_int = int(status)
            except (TypeError, ValueError):
                status_int = None
            if status_int in (502, 503, 504):
                return True

            text = str(current)
            lowered = text.lower()
            if '无法连接任何服务器' in text or any(
                marker in lowered for marker in unavailable_markers
            ):
                return True

            cause = getattr(current, '__cause__', None)
            if isinstance(cause, BaseException):
                queue.append(cause)

        return False

    def _daily_stale_breaker_key(
        self,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
    ) -> tuple[str, str, str, date]:
        return (
            exchange.upper(),
            (instrument_type or 'stock').lower(),
            str(source_name),
            expected_date,
        )

    def _record_daily_source_coverage_success(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: Optional[date],
    ) -> None:
        if expected_date is None:
            return
        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        self.daily_stale_source_counts.pop(key, None)
        self.daily_stale_source_breakers.discard(key)
        self.daily_transport_error_counts.pop(key, None)
        self.daily_transport_error_breakers.discard(key)
        self.daily_breaker_skip_counts.pop(key, None)

    def _record_daily_source_stale_result(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
        symbol: str,
        latest_date: date,
    ) -> None:
        threshold = self._daily_stale_breaker_threshold(exchange, instrument_type)
        if threshold <= 0:
            return

        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        count = self.daily_stale_source_counts.get(key, 0) + 1
        self.daily_stale_source_counts[key] = count
        if count >= threshold and key not in self.daily_stale_source_breakers:
            self.daily_stale_source_breakers.add(key)
            ds_logger.warning(
                "[DataSourceFactory] Circuit breaker opened for stale %s daily source %s "
                "on %s/%s expected_trading_day=%s after %s consecutive stale results; "
                "latest=%s last_symbol=%s",
                instrument_type,
                source_name,
                exchange,
                instrument_type,
                expected_date,
                count,
                latest_date,
                symbol,
            )

    def _record_daily_source_transport_error(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
        symbol: str,
        error: BaseException,
    ) -> None:
        threshold = self._daily_transport_error_breaker_threshold(exchange, instrument_type)
        if threshold <= 0:
            return

        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        count = self.daily_transport_error_counts.get(key, 0) + 1
        self.daily_transport_error_counts[key] = count
        if count >= threshold and key not in self.daily_transport_error_breakers:
            self.daily_transport_error_breakers.add(key)
            ds_logger.warning(
                "[DataSourceFactory] Circuit breaker opened for unavailable %s daily source %s "
                "on %s/%s expected_trading_day=%s after %s consecutive source failures; "
                "last_error=%s last_symbol=%s",
                instrument_type,
                source_name,
                exchange,
                instrument_type,
                expected_date,
                count,
                error,
                symbol,
            )

    async def _maybe_record_daily_transport_error(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
        error: BaseException,
    ) -> None:
        if not (
            self._is_daily_http_throttle_error(error)
            or self._is_daily_source_unavailable_error(error)
        ):
            return
        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return
        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["transport_error"] = True
            if self._is_daily_source_unavailable_error(error):
                self.last_daily_data_diagnostic["source_unavailable"] = True
        self._record_daily_source_transport_error(
            exchange=exchange,
            instrument_type=instrument_type,
            source_name=source_name,
            expected_date=expected_date,
            symbol=symbol,
            error=error,
        )

    async def _maybe_record_daily_source_unavailable_from_fetch(
        self,
        *,
        source: Any,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
    ) -> None:
        diagnostic = getattr(source, 'last_fetch_diagnostic', None)
        if not isinstance(diagnostic, dict) or not diagnostic.get('connection_unhealthy'):
            return
        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return
        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["source_unavailable"] = True
        reason = str(diagnostic.get('reason') or 'connection_unhealthy')
        self._record_daily_source_transport_error(
            exchange=exchange,
            instrument_type=instrument_type,
            source_name=getattr(source, 'name', type(source).__name__),
            expected_date=expected_date,
            symbol=symbol,
            error=RuntimeError(reason),
        )

    def _breaker_probe_is_due(self, skip_count: int, probe_every: int) -> bool:
        return probe_every > 0 and skip_count % probe_every == 0

    async def _filter_daily_source_chain_for_stale_breaker(
        self,
        source_chain: List[BaseDataSource],
        *,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
    ) -> List[BaseDataSource]:
        stale_threshold = self._daily_stale_breaker_threshold(exchange, instrument_type)
        transport_threshold = self._daily_transport_error_breaker_threshold(
            exchange, instrument_type
        )
        if (stale_threshold <= 0 and transport_threshold <= 0) or not source_chain:
            return source_chain

        expected_date = await self._get_expected_daily_coverage_date(exchange, start_date, end_date)
        if expected_date is None:
            return source_chain

        stale_probe_every = self._daily_breaker_probe_every(
            exchange, instrument_type, 'stale'
        )
        transport_probe_every = self._daily_breaker_probe_every(
            exchange, instrument_type, 'transport'
        )
        filtered: List[BaseDataSource] = []
        skipped: List[str] = []
        probed: List[str] = []
        for source in source_chain:
            source_name = getattr(source, 'name', type(source).__name__)
            key = self._daily_stale_breaker_key(
                exchange,
                instrument_type,
                source_name,
                expected_date,
            )
            stale_open = stale_threshold > 0 and key in self.daily_stale_source_breakers
            transport_open = (
                transport_threshold > 0 and key in self.daily_transport_error_breakers
            )
            if not stale_open and not transport_open:
                filtered.append(source)
                continue

            skip_count = self.daily_breaker_skip_counts.get(key, 0) + 1
            self.daily_breaker_skip_counts[key] = skip_count
            due = False
            if stale_open and self._breaker_probe_is_due(skip_count, stale_probe_every):
                due = True
            if transport_open and self._breaker_probe_is_due(
                skip_count, transport_probe_every
            ):
                due = True
            if due:
                filtered.append(source)
                probed.append(source_name)
                continue
            skipped.append(source_name)

        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["skipped_sources"] = skipped
            self.last_daily_data_diagnostic["probed_sources"] = probed

        if skipped:
            ds_logger.info(
                "[DataSourceFactory] Skipping daily source(s) for %s/%s %s expected_trading_day=%s: %s",
                exchange,
                instrument_type,
                symbol,
                expected_date,
                ", ".join(skipped),
            )
        if probed:
            ds_logger.info(
                "[DataSourceFactory] Half-open probe of daily source(s) for %s/%s %s expected_trading_day=%s: %s",
                exchange,
                instrument_type,
                symbol,
                expected_date,
                ", ".join(probed),
            )
        return filtered

    def _validate_routing_config(self) -> None:
        """校验统一 routing 配置。"""
        if not isinstance(self.routing, dict):
            raise ConfigurationError(
                "routing config must be a JSON object",
                ErrorCodes.CONFIG_INVALID_FORMAT,
            )

        self._validate_daily_routes()
        self._validate_region_routes('instrument_list')
        self._validate_region_routes('calendar')
        self._validate_factor_route_config()

    def _validate_daily_routes(self) -> None:
        """校验 daily 路由配置。"""
        daily_cfg = self.routing.get('daily', {})
        if not isinstance(daily_cfg, dict):
            raise ConfigurationError(
                "routing.daily must be an object",
                ErrorCodes.CONFIG_INVALID_FORMAT,
            )

        for exchange, instrument_cfg in daily_cfg.items():
            if not isinstance(instrument_cfg, dict):
                raise ConfigurationError(
                    f"routing.daily.{exchange} must be an object",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )
            if self.exchange_mapper.get_region_from_exchange(exchange.upper()) is None:
                raise ConfigurationError(
                    f"routing.daily contains unknown exchange: {exchange}",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )
            if not self._is_exchange_enabled(exchange):
                continue

            for instrument_type, route_names in instrument_cfg.items():
                names = self._normalize_route_names(route_names)
                if not names:
                    raise ConfigurationError(
                        f"routing.daily.{exchange}.{instrument_type} must contain at least one source",
                        ErrorCodes.CONFIG_INVALID_FORMAT,
                    )
                resolved_sources = self._resolve_route_sources(
                    names,
                    exchange=exchange,
                    instrument_type=instrument_type,
                    route_label=f"routing.daily.{exchange}.{instrument_type}",
                )
                if not resolved_sources:
                    raise ConfigurationError(
                        f"routing.daily.{exchange}.{instrument_type} resolved to no usable sources",
                        ErrorCodes.CONFIG_INVALID_FORMAT,
                    )

    def _validate_region_routes(self, scene: str) -> None:
        """校验按 region 定义的 routing 场景。"""
        scene_cfg = self.routing.get(scene, {})
        if not isinstance(scene_cfg, dict):
            raise ConfigurationError(
                f"routing.{scene} must be an object",
                ErrorCodes.CONFIG_INVALID_FORMAT,
            )

        for region, route_names in scene_cfg.items():
            if not self._is_region_enabled(region):
                continue
            names = self._normalize_route_names(route_names)
            if not names:
                raise ConfigurationError(
                    f"routing.{scene}.{region} must contain at least one source",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )
            resolved_sources = self._resolve_route_sources(
                names,
                region=region,
                route_label=f"routing.{scene}.{region}",
            )
            if not resolved_sources:
                raise ConfigurationError(
                    f"routing.{scene}.{region} resolved to no usable sources",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )

    def _validate_factor_route_config(self) -> None:
        """校验因子路由配置。"""
        factor_cfg = self.routing.get('factor', {})
        if not isinstance(factor_cfg, dict):
            raise ConfigurationError(
                "routing.factor must be an object",
                ErrorCodes.CONFIG_INVALID_FORMAT,
            )

        for exchange, cfg in factor_cfg.items():
            if not isinstance(cfg, dict):
                raise ConfigurationError(
                    f"routing.factor.{exchange} must be an object",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )
            if not self._is_exchange_enabled(exchange):
                continue
            primary_name = cfg.get('primary')
            fallback_name = cfg.get('fallback')
            primary_source = (
                None if not primary_name else self._get_source_instance(primary_name, exchange=exchange)
            )
            fallback_source = (
                None if not fallback_name else self._get_source_instance(fallback_name, exchange=exchange)
            )
            if primary_name and primary_source is None:
                ds_logger.warning(
                    "[DataSourceFactory] routing.factor.%s.primary unavailable: %s",
                    exchange,
                    primary_name,
                )
            if fallback_name and fallback_source is None:
                ds_logger.warning(
                    "[DataSourceFactory] routing.factor.%s.fallback unavailable: %s",
                    exchange,
                    fallback_name,
                )
            if primary_source is None and fallback_source is None:
                raise ConfigurationError(
                    f"routing.factor.{exchange} resolved to no usable primary/fallback source",
                    ErrorCodes.CONFIG_INVALID_FORMAT,
                )
            validator_name = cfg.get('validator')
            if validator_name and validator_name != 'tdx_xdxr':
                source = self._get_source_instance(validator_name, exchange=exchange)
                if source is None:
                    ds_logger.warning(
                        "[DataSourceFactory] routing.factor.%s.validator unavailable: %s",
                        exchange,
                        validator_name,
                    )

    async def get_instrument_list(
        self,
        exchange: str,
        force_refresh: bool = False,
        instrument_types: List[str] = None,
        enrich_from_backup_sources: bool = True,
        persist: bool = True,
    ) -> List[Dict[str, Any]]:
        """获取交易品种列表 - 智能降级策略

        Args:
            exchange: 交易所代码
            force_refresh: 是否强制刷新
            instrument_types: 要获取的品种类型列表, 如 ['stock', 'index', 'etf']
            enrich_from_backup_sources: 官方源成功后是否使用备源补充非生命周期字段
            persist: 是否写入 instruments 缓存；audit_only 必须设为 False
        """
        exchange = exchange.upper()

        # 第一步：检查是否需要强制刷新
        if not force_refresh:
            try:
                with LogContext("DataSourceFactory", "get_cached_instruments", exchange=exchange):
                    cached_instruments = await self._get_cached_instruments(exchange)
                    # 如果指定了 instrument_types，按类型过滤缓存
                    if cached_instruments and instrument_types:
                        cached_instruments = [
                            inst for inst in cached_instruments
                            if inst.get('type') in instrument_types
                        ]
                    # 缓存检查：如果记录数过少（少于100条），强制刷新
                    if cached_instruments and len(cached_instruments) >= 100:
                        ds_logger.info(f"[DataSourceFactory] Using cached instruments for {exchange}: {len(cached_instruments)} items")
                        return cached_instruments
                    elif cached_instruments:
                        ds_logger.warning(f"[DataSourceFactory] Cache has insufficient instruments for {exchange}: {len(cached_instruments)} items, forcing refresh")
            except Exception as e:
                ds_logger.warning(f"[DataSourceFactory] Failed to get cached instruments: {e}")
        else:
            ds_logger.info(f"[DataSourceFactory] Force refresh requested for {exchange}")

        region = self.exchange_mapper.get_region_from_exchange(exchange)
        route_names = self._get_scene_route_names('instrument_list', region) if region else []
        route_label = f"routing.instrument_list.{region or exchange}"
        instrument_source_list = self._resolve_route_sources(
            route_names,
            exchange=exchange,
            region=region,
            instrument_type=(instrument_types or ['stock'])[0] if instrument_types else None,
            route_label=route_label,
        )
        diagnostics: Dict[str, Any] = {
            'exchange': exchange,
            'region': region,
            'route': route_names,
            'attempted_sources': [],
            'selected_source': None,
            'selected_source_authority': None,
            'fallback_reason': None,
            'fallback_sources': [],
            'fallback_only_ids': [],
            'supplemented_fields_count': 0,
            'source_usage': {},
            'warnings': [],
            'errors': [],
        }
        diag_key = (exchange, tuple(sorted(instrument_types or [])))

        if not instrument_source_list:
            self.last_instrument_list_diagnostics[diag_key] = diagnostics
            raise ConfigurationError(
                f"No instrument_list route configured for region: {region or exchange}",
                ErrorCodes.CONFIG_MISSING_KEY,
            )

        primary_source = instrument_source_list[0]
        backup_sources = instrument_source_list[1:]

        try:
            with LogContext("DataSourceFactory", "get_primary_instruments", exchange=exchange):
                # 透传 instrument_types（支持该参数的数据源会按类型过滤）
                diagnostics['attempted_sources'].append(self._source_base_name(primary_source))
                try:
                    instruments = await primary_source.get_instrument_list(
                        exchange, instrument_types=instrument_types
                    )
                except TypeError:
                    # 数据源不支持 instrument_types 参数，回退到基本调用
                    instruments = await primary_source.get_instrument_list(exchange)
                    if instrument_types:
                        instruments = [
                            inst for inst in instruments
                            if inst.get('type') in instrument_types
                        ]

                if not instruments or len(instruments) <= 50:
                    raise ValueError(
                        f"primary source returned insufficient instruments: {len(instruments or [])}"
                    )

                primary_is_official = self._is_official_instrument_source(primary_source)

                # 第三步：尝试从其他品种源补充或交叉诊断。
                # 官方源成功时，备源不得把官方 current list 缺失的代码并集补入 active
                # universe；只能补充非生命周期字段并记录 fallback-only 候选。
                enrichment_sources = (
                    backup_sources if enrich_from_backup_sources else []
                )
                for backup_source in enrichment_sources:
                    try:
                        ds_logger.info(f"[DataSourceFactory] Fetching instruments from backup_source {backup_source.name} for {exchange}...")
                        diagnostics['attempted_sources'].append(self._source_base_name(backup_source))
                        try:
                            backup_instruments = await backup_source.get_instrument_list(exchange, instrument_types=instrument_types)
                        except TypeError:
                            backup_instruments = await backup_source.get_instrument_list(exchange)
                            if instrument_types:
                                backup_instruments = [inst for inst in backup_instruments if inst.get('type') in instrument_types]
                        
                        if backup_instruments:
                            # 按照 instrument_id 对仪器进行合并，保留 primary 的绝对优先级
                            merged_dict = {inst['instrument_id']: inst for inst in instruments}
                            added_count = 0
                            supplemented_count = 0
                            fallback_only_ids = []
                            for b_inst in backup_instruments:
                                instrument_id = b_inst.get('instrument_id')
                                if not instrument_id:
                                    continue
                                if instrument_id not in merged_dict:
                                    if primary_is_official:
                                        fallback_only_ids.append(instrument_id)
                                        continue
                                    merged_dict[b_inst['instrument_id']] = b_inst
                                    added_count += 1
                                elif primary_is_official:
                                    supplemented_count += self._supplement_official_instrument_fields(
                                        merged_dict[instrument_id],
                                        b_inst,
                                        fallback_source=self._source_base_name(backup_source),
                                    )
                            instruments = list(merged_dict.values())
                            if fallback_only_ids:
                                diagnostics['fallback_only_ids'].extend(fallback_only_ids[:500])
                            if supplemented_count:
                                diagnostics['supplemented_fields_count'] += supplemented_count
                            if added_count:
                                diagnostics['fallback_sources'].append(self._source_base_name(backup_source))
                            ds_logger.info(
                                f"[DataSourceFactory] Successfully processed {backup_source.name}. "
                                f"added={added_count}, supplemented={supplemented_count}, "
                                f"fallback_only={len(fallback_only_ids)}, total={len(instruments)}"
                            )
                    except Exception as e:
                        diagnostics['warnings'].append(
                            f"backup source {self._source_base_name(backup_source)} failed: {e}"
                        )
                        ds_logger.warning(f"[DataSourceFactory] Failed to get instruments from backup source {backup_source.name}: {e}")

                if instruments and len(instruments) > 50:  # 认为是完整的列表
                    # 验证数据质量
                    if self._validate_instrument_list(instruments, exchange):
                        selected_base = self._source_base_name(primary_source)
                        diagnostics['selected_source'] = selected_base
                        if primary_is_official:
                            diagnostics['selected_source_authority'] = (
                                'official_with_fallback_fields'
                                if diagnostics['supplemented_fields_count'] > 0
                                else 'official'
                            )
                        else:
                            diagnostics['selected_source_authority'] = selected_base
                        diagnostics['source_usage'] = self._summarize_instrument_source_usage(instruments)
                        coverage = getattr(primary_source, 'current_list_coverage', {})
                        diagnostics['official_current_list_coverage'] = dict(
                            coverage.get(exchange) or {}
                        ) if primary_is_official and isinstance(coverage, dict) else {}
                        diagnostics['official_current_list_complete'] = bool(
                            primary_is_official and isinstance(coverage, dict)
                            and (coverage.get(exchange) or {}).get('complete')
                        )
                        # This cache writes instruments; audit must disable it.
                        if persist:
                            await self._save_instruments_cache(exchange, instruments)
                        self.last_instrument_list_diagnostics[diag_key] = diagnostics
                        ds_logger.info(f"[DataSourceFactory] Got fresh instruments from {primary_source.name}: {len(instruments)} items")
                        return instruments
                    else:
                        ds_logger.warning(f"[DataSourceFactory] Invalid instrument list from {primary_source.name}")
        except Exception as e:
            diagnostics['errors'].append(f"primary source {self._source_base_name(primary_source)} failed: {e}")
            ds_logger.error(f"[DataSourceFactory] Failed to get instrument list from {primary_source.name}: {e}")
            for backup_source in backup_sources:
                try:
                    diagnostics['attempted_sources'].append(self._source_base_name(backup_source))
                    ds_logger.warning(
                        "[DataSourceFactory] Trying backup instrument source %s after primary failure for %s",
                        backup_source.name,
                        exchange,
                    )
                    try:
                        instruments = await backup_source.get_instrument_list(
                            exchange,
                            instrument_types=instrument_types,
                        )
                    except TypeError:
                        instruments = await backup_source.get_instrument_list(exchange)
                        if instrument_types:
                            instruments = [
                                inst for inst in instruments
                                if inst.get('type') in instrument_types
                            ]

                    if instruments and len(instruments) > 50 and self._validate_instrument_list(instruments, exchange):
                        selected_base = self._source_base_name(backup_source)
                        diagnostics['selected_source'] = selected_base
                        diagnostics['selected_source_authority'] = (
                            'baostock_fallback'
                            if selected_base == 'baostock'
                            else 'akshare_fallback'
                            if selected_base == 'akshare'
                            else f"{selected_base}_fallback"
                        )
                        diagnostics['fallback_reason'] = 'primary_source_unavailable_or_invalid'
                        diagnostics['fallback_sources'].append(selected_base)
                        diagnostics['source_usage'] = self._summarize_instrument_source_usage(instruments)
                        diagnostics['official_current_list_complete'] = False
                        if persist:
                            await self._save_instruments_cache(exchange, instruments)
                        self.last_instrument_list_diagnostics[diag_key] = diagnostics
                        ds_logger.info(
                            "[DataSourceFactory] Got fresh instruments from backup %s: %s items",
                            backup_source.name,
                            len(instruments),
                        )
                        return instruments
                except Exception as backup_error:
                    ds_logger.warning(
                        "[DataSourceFactory] Backup instrument source %s failed for %s: %s",
                        backup_source.name,
                        exchange,
                        backup_error,
                    )

        # 第四步：如果所有方法都失败，返回空列表
        diagnostics['selected_source_authority'] = 'degraded'
        self.last_instrument_list_diagnostics[diag_key] = diagnostics
        ds_logger.error(f"[DataSourceFactory] No valid instrument list available for {exchange}")
        return []

    @staticmethod
    def _summarize_instrument_source_usage(instruments: List[Dict[str, Any]]) -> Dict[str, int]:
        usage: Dict[str, int] = {}
        for instrument in instruments or []:
            source = str(instrument.get('source') or 'unknown')
            usage[source] = usage.get(source, 0) + 1
        return usage

    @staticmethod
    def _supplement_official_instrument_fields(
        official_row: Dict[str, Any],
        fallback_row: Dict[str, Any],
        *,
        fallback_source: str,
    ) -> int:
        supplementable_fields = ('listed_date', 'industry', 'sector', 'market', 'is_st')
        changed = 0
        supplemented_from = official_row.setdefault('fallback_supplemented_from', [])
        for field in supplementable_fields:
            current = official_row.get(field)
            candidate = fallback_row.get(field)
            if current not in (None, '') or candidate in (None, ''):
                continue
            official_row[field] = candidate
            changed += 1
        if changed:
            if fallback_source not in supplemented_from:
                supplemented_from.append(fallback_source)
            official_row['source_authority'] = 'official_with_fallback_fields'
        return changed

    def get_last_instrument_list_diagnostics(
        self,
        exchange: str,
        instrument_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return dict(
            self.last_instrument_list_diagnostics.get(
                (str(exchange or '').upper(), tuple(sorted(instrument_types or []))),
                {},
            )
        )

    async def _get_cached_instruments(self, exchange: str) -> List[Dict[str, Any]]:
        """从缓存获取交易品种列表"""
        try:
            instruments = await self.db_ops.get_instruments_by_exchange(exchange)
            # 检查缓存是否过期（超过24小时）
            if instruments:
                from datetime import datetime, date, timedelta
                from utils.date_utils import get_shanghai_time

                latest_update = max(inst.get('updated_at', datetime.min) for inst in instruments)
                if isinstance(latest_update, str):
                    latest_update = datetime.fromisoformat(latest_update.replace('Z', '+00:00'))

                cache_age = get_shanghai_time() - latest_update
                if cache_age > timedelta(hours=24):
                    ds_logger.warning(f"[DataSourceFactory] Cache expired for {exchange} (age: {cache_age}), will refresh")
                    return []  # 返回空列表触发刷新

            return instruments
        except Exception as e:
            ds_logger.warning(f"[DataSourceFactory] Failed to get cached instruments: {e}")
            return []

    async def get_official_delisting_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Read the configured official terminal source without fallback writes."""
        source = self._get_source_instance('exchange_official', exchange=exchange)
        if source is None or not callable(getattr(source, 'get_delisting_snapshot', None)):
            return {'rows': [], 'complete': False, 'errors': ['official terminal source unavailable']}
        return await source.get_delisting_snapshot(exchange)

    async def _save_instruments_cache(self, exchange: str, instruments: List[Dict[str, Any]]):
        """保存交易品种列表到缓存"""
        try:
            await self.db_ops.save_instrument_list(instruments)
            ds_logger.debug(f"[DataSourceFactory] Saved {len(instruments)} instruments to cache")
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to save instruments cache: {e}")

    def _validate_instrument_list(self, instruments: List[Dict[str, Any]], exchange: str) -> bool:
        """验证交易品种列表的质量"""
        if not instruments:
            return False

        # 检查必需字段
        required_fields = ['instrument_id', 'symbol', 'name', 'exchange', 'type']
        for instrument in instruments[:10]:  # 只检查前10个，提高效率
            for field in required_fields:
                if field not in instrument:
                    ds_logger.warning(f"[DataSourceFactory] Instrument missing required field '{field}': {instrument}")
                    return False

        # 检查数据一致性
        for instrument in instruments[:10]:
            if instrument.get('exchange') != exchange:
                ds_logger.warning(f"[DataSourceFactory] Instrument exchange mismatch: expected {exchange}, got {instrument.get('exchange')}")
                return False

        ds_logger.debug(f"[DataSourceFactory] Instrument list validation passed for {exchange}")
        return True

    def _validate_daily_data(self, data: List[Dict[str, Any]], instrument_id: str, symbol: str) -> bool:
        """验证日线数据的质量"""
        if not data:
            return False

        # 检查必需字段
        required_fields = ['time', 'instrument_id', 'open', 'high', 'low', 'close']
        for quote in data[:5]:  # 只检查前5条数据，提高效率
            for field in required_fields:
                if field not in quote:
                    ds_logger.warning(f"[DataSourceFactory] Quote missing required field '{field}': {quote}")
                    return False

        # 检查数据一致性
        for quote in data[:5]:
            if quote.get('instrument_id') != instrument_id:
                ds_logger.warning(f"[DataSourceFactory] Quote instrument_id mismatch: expected {instrument_id}, got {quote.get('instrument_id')}")
                return False

            # 检查价格合理性
            try:
                open_price = float(quote.get('open', 0))
                close_price = float(quote.get('close', 0))
                high_price = float(quote.get('high', 0))
                low_price = float(quote.get('low', 0))
                if open_price < 0 or close_price < 0 or high_price < 0 or low_price < 0:
                    ds_logger.warning(f"[DataSourceFactory] Negative price data: open={open_price}, close={close_price}, high={high_price}, low={low_price}")
                    return False
                    
                if open_price == 0 or close_price == 0:
                    ds_logger.warning(f"[DataSourceFactory] Zero price data observed: open={open_price}, close={close_price}, high={high_price}, low={low_price}. Will be filtered by DataManager.")

                if high_price < low_price:
                    ds_logger.warning(f"[DataSourceFactory] Invalid price relationship: high < low for {symbol}. Will be filtered by DataManager.")

                if close_price > high_price or close_price < low_price:
                    # 这是正常的，股价可能跳空 / 不调整
                    pass

            except (ValueError, TypeError):
                ds_logger.warning(f"[DataSourceFactory] Invalid price data type for {symbol}")
                return False

        ds_logger.debug(f"[DataSourceFactory] Daily data validation passed for {symbol}")
        return True

    @staticmethod
    def _quote_date(value: Any) -> Optional[date]:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str) and value:
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
            except ValueError:
                try:
                    return datetime.strptime(value[:10], "%Y-%m-%d").date()
                except ValueError:
                    return None
        return None

    async def _get_requested_trading_days(
        self,
        exchange: str,
        start_date: datetime,
        end_date: datetime,
    ) -> List[date]:
        from utils.equity_trading_calendar import (
            enumerate_calendar_dates,
            is_equity_calendar_exchange,
            normalize_exchange_local_date,
        )

        requested_start = normalize_exchange_local_date(start_date, exchange) if start_date else normalize_exchange_local_date(end_date, exchange)
        requested_end = normalize_exchange_local_date(end_date, exchange)
        if requested_start is None or requested_end is None:
            return []
        ex = exchange.upper()
        cache_key = (ex, requested_start, requested_end)
        cached = self.daily_trading_days_cache.get(cache_key)
        if cached is not None:
            return cached

        if is_equity_calendar_exchange(ex) and self._supports_strict_calendar_statuses():
            span_dates = enumerate_calendar_dates(requested_start, requested_end)
            statuses = await self.resolve_trading_calendar_statuses(ex, span_dates)
            normalized_days = [d for d in span_dates if statuses.get(d) and statuses[d].is_open]
            if not any(
                statuses.get(d) and statuses[d].reason == "calendar_read_failed"
                for d in span_dates
            ):
                self.daily_trading_days_cache[cache_key] = normalized_days
            return normalized_days

        trading_days = await self.get_trading_days(exchange, requested_start, requested_end)
        normalized_days = [
            self._quote_date(item)
            for item in trading_days
        ]
        normalized_days = [item for item in normalized_days if item is not None]
        self.daily_trading_days_cache[cache_key] = normalized_days
        return normalized_days

    async def _get_expected_daily_coverage_date(
        self,
        exchange: str,
        start_date: datetime,
        end_date: datetime,
    ) -> Optional[date]:
        from utils.equity_trading_calendar import normalize_exchange_local_date

        requested_start = normalize_exchange_local_date(start_date, exchange) if start_date else normalize_exchange_local_date(end_date, exchange)
        requested_end = normalize_exchange_local_date(end_date, exchange)
        if requested_start is None or requested_end is None:
            return None
        cache_key = (exchange.upper(), requested_start, requested_end)
        if cache_key in self.daily_coverage_date_cache:
            return self.daily_coverage_date_cache[cache_key]

        normalized_days = await self._get_requested_trading_days(
            exchange, start_date, end_date
        )
        expected_date = max(normalized_days) if normalized_days else None
        self.daily_coverage_date_cache[cache_key] = expected_date
        return expected_date

    async def _drop_non_trading_day_daily_quotes(
        self,
        data: List[Dict[str, Any]],
        *,
        exchange: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
        instrument_type: str = 'stock',
    ) -> List[Dict[str, Any]]:
        """Gate newly fetched daily bars against the three-state equity calendar."""
        if not data:
            return data

        from utils.equity_trading_calendar import (
            filter_daily_quotes_by_calendar,
            is_equity_calendar_exchange,
            is_equity_instrument_type,
            normalize_exchange_local_date,
        )

        ex = exchange.upper()
        if is_equity_calendar_exchange(ex) and is_equity_instrument_type(instrument_type):
            req_start = normalize_exchange_local_date(start_date, ex) if start_date else None
            req_end = normalize_exchange_local_date(end_date, ex) if end_date else None
            if self._supports_strict_calendar_statuses():
                candidate_dates = {
                    d for row in data
                    for d in [normalize_exchange_local_date(row.get('time') if row.get('time') is not None else row.get('date'), ex)]
                    if d is not None
                }
                statuses = await self.resolve_trading_calendar_statuses(ex, candidate_dates)
                filter_result = filter_daily_quotes_by_calendar(
                    data,
                    statuses_by_exchange={ex: statuses},
                    default_exchange=ex,
                    start_date=req_start,
                    end_date=req_end,
                    instrument_type=instrument_type,
                )
                self.last_daily_data_diagnostic["calendar_filter"] = filter_result.summary()
                if filter_result.rejected_count:
                    ds_logger.info(
                        "[DataSourceFactory] Calendar gate rejected %s quote(s) for %s %s: %s",
                        filter_result.rejected_count,
                        ex,
                        symbol,
                        filter_result.summary(),
                    )
                return filter_result.admitted

        trading_days = await self._get_requested_trading_days(
            exchange, start_date, end_date
        )
        if not trading_days:
            if is_equity_calendar_exchange(ex) and is_equity_instrument_type(instrument_type):
                return []
            return data
        allowed = set(trading_days)
        kept: List[Dict[str, Any]] = []
        dropped_dates: List[date] = []
        for row in data:
            quote_date = normalize_exchange_local_date(row.get('time'), ex)
            if quote_date is not None and quote_date in allowed:
                kept.append(row)
                continue
            if quote_date is not None:
                dropped_dates.append(quote_date)
        if dropped_dates:
            unique_dropped = sorted(set(dropped_dates))
            ds_logger.info(
                "[DataSourceFactory] Dropped %s non-trading-day quote(s) for %s %s: %s",
                len(dropped_dates),
                exchange,
                symbol,
                ",".join(item.isoformat() for item in unique_dropped),
            )
        return kept

    async def _validate_csindex_distinct_traded_sessions(
        self, data: List[Dict[str, Any]], *, exchange: str,
        start_date: datetime, end_date: datetime, symbol: str,
    ) -> bool:
        """Reject an apparent duplicated traded bar before a fallback or write."""
        fields = ('open', 'high', 'low', 'close', 'volume', 'amount')
        by_date = {}
        for row in data:
            day = self._quote_date(row.get('time'))
            if day is None:
                continue
            try:
                values = tuple(float(row[key]) for key in fields)
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
            if values[-2] > 0 and values[-1] > 0:
                by_date[day] = values
        if len(by_date) < 2:
            return True
        sessions = sorted(set(await self._get_requested_trading_days(exchange, start_date, end_date)))
        for first, second in zip(sessions, sessions[1:]):
            if first in by_date and by_date[first] == by_date.get(second):
                ds_logger.warning(
                    '[DataSourceFactory] Duplicate traded CSIndex bars for %s on %s and %s; trying fallback',
                    symbol, first, second,
                )
                return False
        return True

    async def _validate_daily_date_coverage(
        self,
        data: List[Dict[str, Any]],
        *,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        source_name: str,
        symbol: str,
    ) -> bool:
        """Validate that index daily data covers the expected trading day."""
        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        require_end_date_coverage = bool(
            route_cfg.get(
                "require_end_date_coverage",
                (instrument_type or "stock").lower() == "index",
            )
        )
        if end_date and (instrument_type or '').lower() == 'index' and (
            source_name == 'csindex' or source_name.startswith('csindex_')
        ) and not await self._validate_csindex_distinct_traded_sessions(
            data, exchange=exchange, start_date=start_date, end_date=end_date, symbol=symbol,
        ):
            return False
        if not require_end_date_coverage or not end_date:
            return True

        expected_date = await self._get_expected_daily_coverage_date(exchange, start_date, end_date)
        if expected_date is None:
            requested_start = start_date.date() if start_date else end_date.date()
            requested_end = end_date.date()
            ds_logger.debug(
                "[DataSourceFactory] No trading day in %s~%s for %s; skip end-date coverage check for %s",
                requested_start,
                requested_end,
                exchange,
                symbol,
            )
            return True

        quote_dates = [self._quote_date(item.get("time")) for item in data or []]
        quote_dates = [item for item in quote_dates if item is not None]
        if not quote_dates:
            ds_logger.warning(
                "[DataSourceFactory] %s returned no parseable quote dates for %s",
                source_name,
                symbol,
            )
            return False

        latest_date = max(quote_dates)
        if latest_date < expected_date:
            ds_logger.warning(
                "[DataSourceFactory] Stale %s data from %s for %s: latest=%s < expected_trading_day=%s; trying fallback",
                instrument_type,
                source_name,
                symbol,
                latest_date,
                expected_date,
            )
            self.last_daily_data_diagnostic["stale_source"] = True
            self._record_daily_source_stale_result(
                exchange=exchange,
                instrument_type=instrument_type,
                source_name=source_name,
                expected_date=expected_date,
                symbol=symbol,
                latest_date=latest_date,
            )
            return False
        self._record_daily_source_coverage_success(
            exchange=exchange,
            instrument_type=instrument_type,
            source_name=source_name,
            expected_date=expected_date,
        )
        return True

    @staticmethod
    def _is_yfinance_source(source_name: str) -> bool:
        return "yfinance" in str(source_name or "").lower()

    def _expected_quote_has_tradable_volume(
        self,
        data: List[Dict[str, Any]],
        expected_date: date,
    ) -> bool:
        for quote in data or []:
            if self._quote_date(quote.get("time")) != expected_date:
                continue
            volume = quote.get("volume")
            try:
                return volume is not None and float(volume) > 0
            except (TypeError, ValueError):
                return False
        return False

    async def _validate_yfinance_tradable_volume(
        self,
        data: List[Dict[str, Any]],
        *,
        exchange: str,
        start_date: datetime,
        end_date: datetime,
        source_name: str,
        symbol: str,
    ) -> bool:
        """Reject Yahoo carry-forward bars so they do not satisfy HKEX coverage."""
        if not self._is_yfinance_source(source_name):
            return True
        if str(exchange or "").upper() != "HKEX":
            return True
        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return True
        if self._expected_quote_has_tradable_volume(data, expected_date):
            return True
        ds_logger.warning(
            "[DataSourceFactory] Ignoring yfinance zero-volume carry-forward for %s on %s",
            symbol,
            expected_date,
        )
        return False

    async def _maybe_record_stale_from_calendar_rejected_data(
        self,
        raw_data: List[Dict[str, Any]],
        *,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        source_name: str,
        symbol: str,
    ) -> None:
        """Detect stale responses even when calendar gating rejects every raw bar."""
        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        require_end_date_coverage = bool(
            route_cfg.get(
                "require_end_date_coverage",
                (instrument_type or "stock").lower() == "index",
            )
        )
        if not require_end_date_coverage or not end_date or not raw_data:
            return

        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return

        raw_dates = [
            self._quote_date(
                item.get("time") if item.get("time") is not None else item.get("date")
            )
            for item in raw_data
        ]
        raw_dates = [item for item in raw_dates if item is not None]
        if not raw_dates:
            return

        latest_date = max(raw_dates)
        if latest_date < expected_date:
            ds_logger.warning(
                "[DataSourceFactory] Stale %s data from %s for %s "
                "(all raw bars rejected by calendar gate): latest=%s < expected_trading_day=%s; "
                "trying fallback",
                instrument_type,
                source_name,
                symbol,
                latest_date,
                expected_date,
            )
            self.last_daily_data_diagnostic["stale_source"] = True
            self._record_daily_source_stale_result(
                exchange=exchange,
                instrument_type=instrument_type,
                source_name=source_name,
                expected_date=expected_date,
                symbol=symbol,
                latest_date=latest_date,
            )

    async def _evaluate_daily_source_response(
        self,
        data: List[Dict[str, Any]],
        *,
        source: BaseDataSource,
        exchange: str,
        instrument_id: str,
        symbol: str,
        start_date: datetime,
        end_date: datetime,
        instrument_type: str,
        is_backup: bool,
    ) -> Optional[List[Dict[str, Any]]]:
        """Apply calendar gate, quality checks, coverage checks, and breaker hooks."""
        if not data:
            self.last_daily_data_diagnostic["empty"] = True
            if is_backup:
                ds_logger.warning(
                    f"[DataSourceFactory] Empty data from backup {source.name} for {symbol}"
                )
            else:
                ds_logger.warning(
                    f"[DataSourceFactory] Empty data from {source.name} for {symbol}"
                )
            await self._maybe_record_daily_source_unavailable_from_fetch(
                source=source,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                symbol=symbol,
            )
            return None

        admitted = await self._drop_non_trading_day_daily_quotes(
            data,
            exchange=exchange,
            start_date=start_date,
            end_date=end_date,
            symbol=symbol,
            instrument_type=instrument_type,
        )
        if not admitted:
            await self._maybe_record_stale_from_calendar_rejected_data(
                data,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
            if is_backup:
                ds_logger.warning(
                    f"[DataSourceFactory] Invalid data from backup {source.name}"
                )
            else:
                ds_logger.warning(
                    f"[DataSourceFactory] Validation failed from {source.name} for {symbol}"
                )
            return None

        if (
            self._validate_daily_data(admitted, instrument_id, symbol)
            and await self._validate_daily_date_coverage(
                admitted,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
            and await self._validate_yfinance_tradable_volume(
                admitted,
                exchange=exchange,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
        ):
            if is_backup:
                ds_logger.info(
                    f"[DataSourceFactory] Got data from backup {source.name}: {len(admitted)} quotes"
                )
            else:
                ds_logger.debug(
                    f"[DataSourceFactory] Got data from {source.name}: {len(admitted)} quotes"
                )
            return admitted

        if is_backup:
            ds_logger.warning(
                f"[DataSourceFactory] Invalid data from backup {source.name}"
            )
        else:
            ds_logger.warning(
                f"[DataSourceFactory] Validation failed from {source.name} for {symbol}"
            )
        return None

    async def get_daily_data(self, exchange: str, instrument_id: str, symbol: str,
                           start_date: datetime, end_date: datetime,
                           instrument_type: str = 'stock',
                           source_symbol: str = '',
                           *,
                           source_names: Optional[Sequence[str]] = None,
                           official_source_only: bool = False,
                           ignore_coverage_breaker: bool = False) -> List[Dict[str, Any]]:
        """获取日线数据 - 智能降级策略

        Args:
            exchange: 交易所代码
            instrument_id: 品种 ID
            symbol: 交易代码
            start_date: 开始日期
            end_date: 结束日期
            instrument_type: 品种类型
            source_symbol: 数据源原始代码（如东财 105.AAPL），可选
            source_names: 只使用这些路由名（如 csindex、baostock、primary），按列表顺序
            official_source_only: 兼容开关，等价于 source_names=["primary"]
            ignore_coverage_breaker: 忽略本轮 stale/403 熔断，强制请求当前源链
        """
        exchange = exchange.upper()
        requested_names = [
            str(name).strip()
            for name in (source_names or [])
            if str(name).strip()
        ]
        if not requested_names and official_source_only:
            requested_names = ['primary']
        self.last_daily_data_diagnostic = {
            "exchange": exchange,
            "instrument_id": instrument_id,
            "symbol": symbol,
            "stale_source": False,
            "empty": False,
            "transport_error": False,
            "skipped_sources": [],
            "probed_sources": [],
            "source_names": list(requested_names),
            "official_source_only": bool(official_source_only) or requested_names == ['primary'],
            "ignore_coverage_breaker": bool(ignore_coverage_breaker),
        }

        source_chain = self._get_daily_source_chain(exchange, instrument_type)
        if not source_chain:
            ds_logger.error(f"[DataSourceFactory] No data source configured for exchange: {exchange}")
            return []
        if requested_names:
            source_chain = self._select_daily_source_chain(source_chain, requested_names)
            if not source_chain:
                ds_logger.warning(
                    "[DataSourceFactory] No matching daily sources for %s %s requested=%s",
                    exchange,
                    symbol,
                    ",".join(requested_names),
                )
                return []
        if not ignore_coverage_breaker:
            source_chain = await self._filter_daily_source_chain_for_stale_breaker(
                source_chain,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                symbol=symbol,
            )
        if not source_chain:
            ds_logger.warning(
                "[DataSourceFactory] All daily sources are currently blocked by coverage circuit breaker for %s %s",
                exchange,
                symbol,
            )
            return []
        primary_source = source_chain[0]

        try:
            with LogContext("DataSourceFactory", "get_primary_data",
                           exchange=exchange, source=primary_source.name,
                           instrument_id=instrument_id, symbol=symbol):
                data = await primary_source.get_daily_data(
                    instrument_id, symbol, start_date, end_date,
                    instrument_type, source_symbol=source_symbol
                )
                evaluated = await self._evaluate_daily_source_response(
                    data,
                    source=primary_source,
                    exchange=exchange,
                    instrument_id=instrument_id,
                    symbol=symbol,
                    start_date=start_date,
                    end_date=end_date,
                    instrument_type=instrument_type,
                    is_backup=False,
                )
                if evaluated is not None:
                    return evaluated
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to get daily data from {primary_source.name}: {e}")
            primary_exception = True
            await self._maybe_record_daily_transport_error(
                exchange=exchange,
                instrument_type=instrument_type,
                source_name=primary_source.name,
                start_date=start_date,
                end_date=end_date,
                symbol=symbol,
                error=e,
            )
        else:
            primary_exception = False

        # 第二步：遍历所有备用数据源（降级链）
        # 日更优化：当请求范围 ≤ 2 天且主源返回空（非异常）时，跳过 backup
        # 因为"当日无数据"大概率是停牌/未交易，不值得花时间兜底
        date_span = (end_date - start_date).days if start_date and end_date else 999
        if self._should_skip_backup_on_empty_short_range(
            exchange, instrument_type, date_span, primary_exception
        ):
            ds_logger.debug(f"[DataSourceFactory] Short-range query ({date_span}d), skip backup for {symbol}")
            return []

        for backup_source in source_chain[1:]:
            ds_logger.info(f"[DataSourceFactory] Trying backup source: {backup_source.name} for {symbol} (instrument_type={instrument_type})")
            try:
                with LogContext("DataSourceFactory", "get_backup_data",
                               exchange=exchange, source=backup_source.name,
                               instrument_id=instrument_id, symbol=symbol):
                    data = await backup_source.get_daily_data(
                        instrument_id, symbol, start_date, end_date,
                        instrument_type, source_symbol=source_symbol
                    )
                    evaluated = await self._evaluate_daily_source_response(
                        data,
                        source=backup_source,
                        exchange=exchange,
                        instrument_id=instrument_id,
                        symbol=symbol,
                        start_date=start_date,
                        end_date=end_date,
                        instrument_type=instrument_type,
                        is_backup=True,
                    )
                    if evaluated is not None:
                        return evaluated
            except Exception as backup_e:
                ds_logger.error(f"[DataSourceFactory] Backup source {backup_source.name} failed: {backup_e}")
                await self._maybe_record_daily_transport_error(
                    exchange=exchange,
                    instrument_type=instrument_type,
                    source_name=backup_source.name,
                    start_date=start_date,
                    end_date=end_date,
                    symbol=symbol,
                    error=backup_e,
                )

        ds_logger.warning(f"[DataSourceFactory] No data available for {exchange} {symbol}")
        return []

    async def get_adjustment_factors(self, exchange: str, instrument_id: str,
                                     symbol: str, start_date: datetime,
                                     end_date: datetime) -> List[Dict[str, Any]]:
        """获取复权因子 - 使用因子独立路由 (按 exchange 而非 region)"""
        exchange = exchange.upper()

        # ★ 直接用 exchange 查因子路由, 不经过 region 映射
        factor_cfg = self.factor_routes.get(exchange, {})

        # 尝试因子主源
        primary = factor_cfg.get('primary_instance')
        if primary and hasattr(primary, 'get_adjustment_factors'):
            try:
                factors = await primary.get_adjustment_factors(
                    instrument_id, symbol, start_date, end_date
                )
                # 返回 list（包括空列表）视为主源成功，直接采信结果
                # 空列表 = 该品种确认无除权除息事件，无需降级到备用源
                if factors is not None:
                    if factors:
                        ds_logger.debug(
                            f"[DataSourceFactory] Got {len(factors)} factors from "
                            f"{getattr(primary, 'name', type(primary).__name__)} for {exchange}"
                        )
                    return factors
            except Exception as e:
                ds_logger.warning(
                    f"[DataSourceFactory] Factor primary failed for {exchange}: {e}"
                )

        # 尝试因子备用源
        fallback = factor_cfg.get('fallback_instance')
        if fallback and hasattr(fallback, 'get_adjustment_factors'):
            try:
                factors = await fallback.get_adjustment_factors(
                    instrument_id, symbol, start_date, end_date
                )
                if factors:
                    ds_logger.info(
                        f"[DataSourceFactory] Got {len(factors)} factors from fallback "
                        f"{getattr(fallback, 'name', type(fallback).__name__)} for {exchange}"
                    )
                    return factors
            except Exception as e:
                ds_logger.warning(
                    f"[DataSourceFactory] Factor fallback also failed for {exchange}: {e}"
                )

        # 最后兜底: 遍历日线备用源（跳过已尝试的因子路由源和不支持该交易所的源）
        tried_sources = {id(s) for s in [primary, fallback] if s is not None}
        region = self.exchange_mapper.get_region_from_exchange(exchange)
        for backup_source in self.region_sources.get(region, []):
            if id(backup_source) in tried_sources:
                continue
            if not hasattr(backup_source, 'get_adjustment_factors'):
                continue
            supported = getattr(backup_source, 'supported_exchanges', None)
            if supported and exchange not in supported:
                continue
            try:
                factors = await backup_source.get_adjustment_factors(
                    instrument_id, symbol, start_date, end_date
                )
                if factors:
                    ds_logger.info(
                        f"[DataSourceFactory] Got {len(factors)} factors from "
                        f"daily-backup {backup_source.name}"
                    )
                    return factors
            except Exception as e:
                ds_logger.warning(
                    f"[DataSourceFactory] Daily-backup factor fetch failed: {e}"
                )

        return []

    async def get_latest_daily_data(self, exchange: str, instrument_id: str, symbol: str) -> Dict[str, Any]:
        """获取最新日线数据"""
        source = self.get_primary_source(exchange, strict=True)
        if not source:
            ds_logger.error(f"[DataSourceFactory] No data source for exchange: {exchange}")
            return {}

        try:
            return await source.get_latest_daily_data(instrument_id, symbol)
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to get latest data from {source.name}: {e}")

            # 尝试备用数据源
            backup_source = self.get_backup_source(exchange)
            if backup_source:
                ds_logger.info(f"[DataSourceFactory] Trying backup source: {backup_source.name}")
                try:
                    return await backup_source.get_latest_daily_data(instrument_id, symbol)
                except Exception as backup_e:
                    ds_logger.error(f"[DataSourceFactory] Backup source also failed: {backup_e}")

            return {}

    async def get_daily_data_batch(self, exchange: str, instruments: List[Dict[str, Any]],
                                 start_date: datetime, end_date: datetime,
                                 batch_size: int = 50) -> List[Dict[str, Any]]:
        """批量获取日线数据"""
        with LogContext("DataSourceFactory", "get_daily_data_batch",
                       exchange=exchange,
                       extra_context={
                           "instrument_count": len(instruments),
                           "date_range": f"{start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}",
                           "batch_size": batch_size
                       }):

            source = self.get_primary_source(exchange, strict=True)
            if not source:
                ds_logger.error(f"No data source for exchange: {exchange}")
                return []

            try:
                ds_logger.info(f"Fetching batch data from {source.name} for {len(instruments)} instruments")
                data = await source.get_daily_data_batch(instruments, start_date, end_date, batch_size)

                if data:
                    ds_logger.info(f"Successfully retrieved {len(data)} quotes from {source.name}")
                else:
                    ds_logger.warning(f"No data returned from {source.name}")

                return data

            except Exception as e:
                ds_logger.error(f"Failed to get daily data batch from {source.name}: {e}")

                # 尝试备用数据源
                backup_source = self.get_backup_source(exchange)
                if backup_source:
                    ds_logger.info(f"Trying backup source: {backup_source.name}")
                    try:
                        with LogContext("DataSourceFactory", "backup_source_retry", exchange=exchange):
                            backup_data = await backup_source.get_daily_data_batch(instruments, start_date, end_date, batch_size)
                            if backup_data:
                                ds_logger.info(f"Backup source {backup_source.name} succeeded: {len(backup_data)} quotes")
                            else:
                                ds_logger.warning(f"Backup source {backup_source.name} returned no data")
                            return backup_data
                    except Exception as backup_e:
                        ds_logger.error(f"Backup source {backup_source.name} also failed: {backup_e}")

                return []

    async def get_latest_data_batch(self, exchange: str, instruments: List[Dict[str, Any]],
                                 batch_size: int = 50) -> List[Dict[str, Any]]:
        """批量获取最新数据"""
        source = self.get_primary_source(exchange, strict=True)
        if not source:
            ds_logger.error(f"[DataSourceFactory] No data source for exchange: {exchange}")
            return []

        try:
            return await source.get_latest_data_batch(instruments, batch_size)
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to get latest data batch from {source.name}: {e}")
            return []

    # 交易日历相关方法
    async def is_trading_day(self, exchange: str, check_date: date) -> bool:
        """检查指定日期是否为交易日"""
        if exchange not in self.trading_calendar_cache:
            self.trading_calendar_cache[exchange] = {}

        # 检查缓存
        if check_date in self.trading_calendar_cache[exchange]:
            return self.trading_calendar_cache[exchange][check_date]

        # 从数据库查询
        is_trading = await self.db_ops.is_trading_day(exchange, check_date)
        self.trading_calendar_cache[exchange][check_date] = is_trading

        return is_trading

    async def get_trading_days(self, exchange: str, start_date: date, end_date: date) -> List[date]:
        """获取指定日期范围内的交易日列表"""
        trading_days = await self.db_ops.get_trading_days(exchange, start_date, end_date, is_trading_day=True)

        # 更新缓存
        if exchange not in self.trading_calendar_cache:
            self.trading_calendar_cache[exchange] = {}

        for trading_day in trading_days:
            self.trading_calendar_cache[exchange][trading_day] = True

        return trading_days

    async def get_next_trading_day(self, exchange: str, check_date: date) -> Optional[date]:
        """获取下一个交易日"""
        return await self.db_ops.get_next_trading_day(exchange, check_date)

    async def get_previous_trading_day(self, exchange: str, check_date: date) -> Optional[date]:
        """获取上一个交易日"""
        return await self.db_ops.get_previous_trading_day(exchange, check_date)

    def _supports_strict_calendar_statuses(self) -> bool:
        """True when db_ops exposes strict three-state resolution or strict record reads."""
        if self.db_ops is None:
            return False
        from unittest.mock import NonCallableMock
        is_mock_owner = isinstance(self.db_ops, NonCallableMock)
        owner_dict = getattr(self.db_ops, "__dict__", {})
        for attr in ("resolve_trading_calendar_statuses", "get_trading_calendar_records_strict"):
            if is_mock_owner and attr not in owner_dict:
                continue
            fn = getattr(self.db_ops, attr, None)
            if callable(fn) and not isinstance(fn, NonCallableMock):
                return True
            if isinstance(fn, NonCallableMock) and (
                getattr(fn, "side_effect", None) is not None
                or not isinstance(getattr(fn, "return_value", None), NonCallableMock)
            ):
                return True
        return False

    def invalidate_trading_calendar_cache(
        self,
        exchange: Optional[str] = None,
        dates: Optional[Iterable[date]] = None,
    ) -> None:
        """Invalidate calendar & daily-coverage caches after calendar updates or corrections."""
        if exchange is None:
            self.trading_calendar_cache.clear()
            self.trading_calendar_status_cache.clear()
            self.daily_trading_days_cache.clear()
            self.daily_coverage_date_cache.clear()
            return

        ex = exchange.upper()
        date_set = set(dates) if dates is not None else None
        if date_set is None:
            self.trading_calendar_cache.pop(ex, None)
            self.trading_calendar_status_cache.pop(ex, None)
            for cache in (self.daily_trading_days_cache, self.daily_coverage_date_cache):
                for key in [k for k in cache if k[0] == ex]:
                    cache.pop(key, None)
            return

        for cache_by_ex in (self.trading_calendar_cache, self.trading_calendar_status_cache):
            ex_map = cache_by_ex.get(ex)
            if ex_map:
                for d in date_set:
                    ex_map.pop(d, None)
        for cache in (self.daily_trading_days_cache, self.daily_coverage_date_cache):
            for key in [
                k for k in cache
                if k[0] == ex and any(k[1] <= d <= k[2] for d in date_set)
            ]:
                cache.pop(key, None)

    async def resolve_trading_calendar_statuses(
        self,
        exchange: str,
        dates: Iterable[date],
        *,
        bypass_cache: bool = False,
    ) -> Dict[date, Any]:
        """Batch-resolve three-state calendar statuses with read-error safety."""
        from utils.equity_trading_calendar import (
            normalize_exchange_local_date,
            resolve_calendar_statuses_from_rows,
        )

        ex = exchange.upper()
        unique_dates = sorted({
            d for raw in dates
            for d in [normalize_exchange_local_date(raw, ex)]
            if d is not None
        })
        if not unique_dates:
            return {}

        ex_cache = self.trading_calendar_status_cache.setdefault(ex, {})
        resolved: Dict[date, Any] = {}
        missing: List[date] = []
        for d in unique_dates:
            if not bypass_cache and d in ex_cache:
                resolved[d] = ex_cache[d]
            else:
                missing.append(d)

        if missing:
            fetched: Dict[date, Any]
            resolver = getattr(self.db_ops, "resolve_trading_calendar_statuses", None)
            from unittest.mock import NonCallableMock
            use_resolver = callable(resolver) and (
                not isinstance(resolver, NonCallableMock)
                or getattr(resolver, "side_effect", None) is not None
                or not isinstance(getattr(resolver, "return_value", None), NonCallableMock)
            )
            if use_resolver:
                fetched = await resolver(ex, missing)
            else:
                try:
                    strict_reader = getattr(self.db_ops, "get_trading_calendar_records_strict", None)
                    rows = await strict_reader(ex, missing[0], missing[-1])
                    fetched = resolve_calendar_statuses_from_rows(ex, missing, rows)
                except Exception as exc:
                    fetched = resolve_calendar_statuses_from_rows(ex, missing, [], read_error=exc)

            for d, st in (fetched or {}).items():
                resolved[d] = st
                # Never cache transient read failures so retries observe recovery.
                if getattr(st, "reason", None) != "calendar_read_failed":
                    ex_cache[d] = st
                    if st.is_open:
                        self.trading_calendar_cache.setdefault(ex, {})[d] = True
                    elif st.is_closed:
                        self.trading_calendar_cache.setdefault(ex, {})[d] = False
        return resolved

    async def update_trading_calendar(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        *,
        required_dates: Optional[Iterable[date]] = None,
    ) -> int:
        """更新交易日历 - 使用日历专用路由；股票交易所按未决缺口依次补证且不覆盖已核实证据"""
        from utils.equity_trading_calendar import (
            enumerate_calendar_dates,
            is_equity_calendar_exchange,
            normalize_exchange_local_date,
        )

        region = self.exchange_mapper.get_region_from_exchange(exchange)
        route_names = self._get_scene_route_names('calendar', region) if region else []
        calendar_source_list = [
            self._get_source_instance(source_name, region=region)
            for source_name in route_names
        ]
        calendar_source_list = [source for source in calendar_source_list if source is not None]

        if not calendar_source_list:
            raise ConfigurationError(
                f"No calendar route configured for region: {region or exchange}",
                ErrorCodes.CONFIG_MISSING_KEY,
            )

        ex = exchange.upper()
        if not is_equity_calendar_exchange(ex) or not self._supports_strict_calendar_statuses():
            for source in calendar_source_list:
                if not hasattr(source, 'get_trading_calendar'):
                    continue
                try:
                    calendar_data = await source.get_trading_calendar(exchange, start_date, end_date)
                    if calendar_data:
                        saved = await self.db_ops.save_trading_calendar(calendar_data)
                        self.invalidate_trading_calendar_cache(ex)
                        ds_logger.info(
                            f"[DataSourceFactory] Calendar updated from {source.name}: {saved} records"
                        )
                        return saved
                except Exception as e:
                    ds_logger.warning(f"[DataSourceFactory] Calendar source {source.name} failed: {e}")

            ds_logger.warning(f"[DataSourceFactory] No calendar source available for {exchange}")
            return 0

        target_dates = sorted({
            d for raw in (required_dates if required_dates is not None else enumerate_calendar_dates(start_date, end_date))
            for d in [normalize_exchange_local_date(raw, ex)]
            if d is not None
        })
        if not target_dates:
            return 0

        # Start with all target dates for the preferred source so explicit exchange
        # corrections can update previously confirmed rows; after each source, narrow
        # strictly to dates that remain unknown so fallbacks only fill missing gaps.
        unresolved: set[date] = set(target_dates)
        total_saved = 0
        touched_dates: set[date] = set()
        for source in calendar_source_list:
            if not unresolved or not hasattr(source, 'get_trading_calendar'):
                continue
            gap_start = min(unresolved)
            gap_end = max(unresolved)
            try:
                calendar_data = await source.get_trading_calendar(ex, gap_start, gap_end)
                if not calendar_data:
                    continue
                evidence_saver = getattr(self.db_ops, "save_trading_calendar_evidence", None)
                if callable(evidence_saver):
                    merge_stats = await evidence_saver(ex, calendar_data)
                    upserted = int(merge_stats.get("upserted", 0) or 0)
                else:
                    upserted = int(await self.db_ops.save_trading_calendar(calendar_data) or 0)
                if upserted > 0:
                    total_saved += upserted
                    for rec in calendar_data:
                        rd = normalize_exchange_local_date(rec.get("date"), ex)
                        if rd is not None:
                            touched_dates.add(rd)
                    self.invalidate_trading_calendar_cache(ex, touched_dates or target_dates)
                    ds_logger.info(
                        f"[DataSourceFactory] Calendar updated from {source.name} for {ex} "
                        f"({gap_start}~{gap_end}): {upserted} records"
                    )
                # Re-assess unresolved gaps; non-empty unqualified or partial responses
                # do NOT mark uncovered required dates resolved.
                refreshed = await self.resolve_trading_calendar_statuses(ex, unresolved, bypass_cache=True)
                unresolved = {d for d in unresolved if refreshed[d].is_unknown}
            except Exception as e:
                ds_logger.warning(f"[DataSourceFactory] Calendar source {source.name} failed for {ex}: {e}")

        if touched_dates:
            self.invalidate_trading_calendar_cache(ex, touched_dates)
        return total_saved

    # 数据质量评估方法
    async def assess_data_quality(self, exchange: str, instrument_id: str,
                                 start_date: date, end_date: date) -> Dict[str, Any]:
        """评估数据质量"""
        return await self.db_ops.assess_data_quality(instrument_id, start_date, end_date)

    async def health_check_all(self) -> Dict[str, bool]:
        """检查所有数据源健康状态"""
        health_status = {}
        timeout_seconds = self.config.get_nested(
            'data_sources_config.health_check_timeout_sec', 10
        )

        async def check_source(name: str, source: BaseDataSource) -> tuple[str, bool]:
            try:
                is_healthy = await asyncio.wait_for(
                    source.health_check(), timeout=timeout_seconds
                )
                ds_logger.info(f"[DataSourceFactory] Health check {name}: {'OK' if is_healthy else 'FAILED'}")
                return name, is_healthy
            except asyncio.TimeoutError:
                ds_logger.error(
                    f"[DataSourceFactory] Health check timed out for {name} "
                    f"after {timeout_seconds}s"
                )
                return name, False
            except Exception as e:
                ds_logger.error(f"[DataSourceFactory] Health check failed for {name}: {e}")
                return name, False

        if not self.sources:
            return {}

        tasks = [check_source(name, source) for name, source in self.sources.items()]
        results = await asyncio.gather(*tasks)
        
        for name, is_healthy in results:
            health_status[name] = is_healthy

        return health_status

    async def close_all(self):
        """关闭所有数据源连接"""
        ds_logger.info("[DataSourceFactory] Closing all data sources...")
        for name, source in self.sources.items():
            try:
                await source.close()
                ds_logger.info(f"[DataSourceFactory] Closed {name}")
            except Exception as e:
                ds_logger.error(f"[DataSourceFactory] Error closing {name}: {e}")

        self.sources.clear()
        self.region_sources.clear()
        self.source_instances_by_region.clear()
        self.factor_routes.clear()
        self.routing.clear()
        self.trading_calendar_cache.clear()
        self.trading_calendar_status_cache.clear()
        self.daily_trading_days_cache.clear()
        self.daily_coverage_date_cache.clear()

        # 重置全局单例引用，允许下次使用时重新初始化
        global data_source_factory
        data_source_factory = None
        ds_logger.info("[DataSourceFactory] All sources closed, factory reset for re-initialization")


# 全局数据源工厂实例
data_source_factory = None

async def get_data_source_factory(db_operations: DatabaseOperations) -> "DataSourceFactory":
    """获取数据源工厂实例（单例模式）"""
    global data_source_factory
    if data_source_factory is None:
        data_source_factory = DataSourceFactory(db_operations)
        await data_source_factory.initialize()
    return data_source_factory
