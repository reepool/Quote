"""
data source factory for the quote system.
Manages different data sources and provides unified interface with support for comprehensive features.
"""

import asyncio
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional, Sequence
from weakref import WeakKeyDictionary

from utils import config_manager, ds_logger
from utils.exceptions import ConfigurationError, ErrorCodes
from utils.exchange_utils import exchange_mapper
from utils.logging_manager import LogContext

if TYPE_CHECKING:
    from database.operations import DatabaseOperations

from .base_source import BaseDataSource, RateLimitConfig
from .source_circuit_breaker import _SourceCircuitBreakerMixin
from .source_registry import (
    ProviderProbeCoordinator,
    SourceActivationState,
    SourceSpec,
    activate_source_on_factory,
    instantiate_source,
    register_specs_on_factory,
    resolve_source_spec,
)
from .source_router import _SourceRouterMixin


class DataSourceFactory(_SourceRouterMixin, _SourceCircuitBreakerMixin):
    """data source factory class with comprehensive features"""

    def __init__(self, db_operations: "DatabaseOperations"):
        self.config = config_manager
        self.db_ops = db_operations
        self.sources: Dict[str, BaseDataSource] = {}

        # 使用工具函数的映射器
        self.exchange_mapper = exchange_mapper

        # 纯内存注册的源规格与按需懒激活状态（避免启动期实例化重型 provider）
        self._source_specs: Dict[str, SourceSpec] = {}
        self._region_source_specs: Dict[str, List[SourceSpec]] = {}
        self._spec_by_region: Dict[str, Dict[str, SourceSpec]] = {}
        self._factor_route_specs: Dict[str, Dict[str, Any]] = {}
        self._activation_states: Dict[str, SourceActivationState] = {}
        self._activation_locks_by_loop: "WeakKeyDictionary[asyncio.AbstractEventLoop, Dict[tuple[str, str], asyncio.Lock]]" = (
            WeakKeyDictionary()
        )
        self.activation_failure_cooldown_sec: float = 60.0
        self.probe_coordinator = ProviderProbeCoordinator(
            default_cooldown_seconds=self.activation_failure_cooldown_sec
        )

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

    async def initialize(self, *, activate_eagerly: bool = False):
        """注册数据源配置并校验路由；默认仅纯内存注册、零联网，按需懒激活。"""
        try:
            ds_logger.info(
                "[DataSourceFactory] Registering data sources (activate_eagerly=%s)...",
                activate_eagerly,
            )
            register_specs_on_factory(self, ds_logger)
            self._validate_routing_config()
            self._init_factor_routes()
            if activate_eagerly:
                await self.activate_all_sources()
            ds_logger.info(
                "[DataSourceFactory] Registered %s data sources (%s active); "
                "routes: daily=%s, instrument_list=%s, calendar=%s, factor=%s",
                len(self._source_specs),
                len(self.sources),
                list(self.routing.get('daily', {}).keys()),
                list(self.routing.get('instrument_list', {}).keys()),
                list(self.routing.get('calendar', {}).keys()),
                list(self.factor_routes.keys()),
            )
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to initialize data sources: {e}")
            raise

    def _resolve_source_spec(
        self, source_name: str, region: Optional[str] = None
    ) -> Optional[SourceSpec]:
        return resolve_source_spec(
            self._source_specs, self._spec_by_region, source_name, region=region
        )

    def get_source_activation_state(self, instance_name: str) -> Optional[SourceActivationState]:
        """返回指定实例当前的懒激活/熔断状态。"""
        return self._activation_states.get(instance_name)

    async def ensure_source_ready(
        self, source_name: str, region: Optional[str] = None, *, force: bool = False
    ) -> Optional[BaseDataSource]:
        """并发安全、幂等地按需激活指定 (source_name, region) 数据源。"""
        return await activate_source_on_factory(
            self, source_name, region=region, force=force, logger=ds_logger
        )

    async def ensure_region_sources_ready(self, region: str) -> List[BaseDataSource]:
        """按需激活指定 region 下所有已注册的数据源（单源失败隔离降级）。"""
        ready: List[BaseDataSource] = []
        seen: set[int] = set()
        for spec in self._region_source_specs.get(region, []):
            source = await self.ensure_source_ready(spec.source_name, region=region)
            if source is not None and id(source) not in seen:
                ready.append(source)
                seen.add(id(source))
        for source in self.region_sources.get(region, []):
            if id(source) not in seen:
                ready.append(source)
                seen.add(id(source))
        return ready

    async def activate_all_sources(self) -> List[BaseDataSource]:
        """显式预热激活全部已注册数据源（用于 activate_eagerly=True 或预热任务）。"""
        activated: List[BaseDataSource] = []
        for region in list(self._region_source_specs.keys()):
            activated.extend(await self.ensure_region_sources_ready(region))
        return activated

    async def _ensure_route_sources_ready(
        self,
        route_names: Sequence[str],
        *,
        exchange: Optional[str] = None,
        region: Optional[str] = None,
    ) -> None:
        if region is None and exchange:
            region = self.exchange_mapper.get_region_from_exchange(exchange.upper())
        for source_name in route_names:
            await self.ensure_source_ready(source_name, region=region)

    def _create_source_instance(
        self, source_name: str, instance_name: str,
        source_config: dict, rate_limit_config: RateLimitConfig
    ) -> Optional[BaseDataSource]:
        """根据数据源名称懒加载并创建实例。"""
        return instantiate_source(
            source_name, instance_name, source_config, rate_limit_config, logger=ds_logger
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

    def get_available_sources(self) -> List[str]:
        """获取所有可用的数据源名称（含已注册但尚未懒激活的源）"""
        names = list(self.sources.keys())
        for name in self._source_specs.keys():
            if name not in self.sources:
                names.append(name)
        return names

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

    async def ensure_primary_source_ready(
        self, exchange: str, instrument_type: str = 'stock', strict: bool = False
    ) -> Optional[BaseDataSource]:
        """按需激活并返回目标交易所的主要数据源。"""
        region = self.exchange_mapper.get_region_from_exchange(exchange)
        if region:
            await self.ensure_region_sources_ready(region)
        return self.get_primary_source(exchange, instrument_type=instrument_type, strict=strict)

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
        await self._ensure_route_sources_ready(route_names, exchange=exchange, region=region)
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
        region = self.exchange_mapper.get_region_from_exchange(exchange.upper())
        source = await self.ensure_source_ready('exchange_official', region=region)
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

        route_names = self._get_daily_route_names(exchange, instrument_type)
        if route_names:
            target_names = route_names
            if requested_names:
                tokens = {self._normalize_retry_source_token(n) for n in requested_names}
                selected = [
                    name for idx, name in enumerate(route_names)
                    if name.lower() in tokens or (idx == 0 and tokens & {'primary', 'official'})
                ]
                target_names = selected or route_names
            await self._ensure_route_sources_ready(target_names, exchange=exchange)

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
        region = self.exchange_mapper.get_region_from_exchange(exchange)
        factor_spec = self._factor_route_specs.get(exchange) or self.routing.get('factor', {}).get(exchange, {})
        factor_cfg = self.factor_routes.get(exchange, {})

        # 尝试因子主源（按需懒激活）
        primary = factor_cfg.get('primary_instance')
        if primary is None and factor_spec.get('primary'):
            primary = await self.ensure_source_ready(factor_spec['primary'], region=region)
            factor_cfg = self.factor_routes.get(exchange, factor_cfg)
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

        # 尝试因子备用源（仅在主源不可用、异常或返回 None 时按需懒激活）
        fallback = factor_cfg.get('fallback_instance')
        if fallback is None and factor_spec.get('fallback'):
            fallback = await self.ensure_source_ready(factor_spec['fallback'], region=region)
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
        await self._ensure_route_sources_ready(
            self._get_daily_route_names(exchange, 'stock'), exchange=exchange
        )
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

            await self._ensure_route_sources_ready(
                self._get_daily_route_names(exchange, 'stock'), exchange=exchange
            )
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
        await self._ensure_route_sources_ready(
            self._get_daily_route_names(exchange, 'stock')[:1], exchange=exchange
        )
        source = self.get_primary_source(exchange, strict=True)
        if not source:
            ds_logger.error(f"[DataSourceFactory] No data source for exchange: {exchange}")
            return []

        try:
            return await source.get_latest_data_batch(instruments, batch_size)
        except Exception as e:
            ds_logger.error(f"[DataSourceFactory] Failed to get latest data batch from {source.name}: {e}")
            return []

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
        await self._ensure_route_sources_ready(route_names, region=region)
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
        self._source_specs.clear()
        self._region_source_specs.clear()
        self._spec_by_region.clear()
        self._factor_route_specs.clear()
        self._activation_states.clear()
        self._activation_locks_by_loop.clear()
        self.probe_coordinator.reset()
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


async def get_data_source_factory(
    db_operations: "DatabaseOperations",
    *,
    activate_eagerly: bool = False,
) -> DataSourceFactory:
    """获取数据源工厂实例；默认仅注册配置、不联网初始化重型 provider。"""
    global data_source_factory
    if data_source_factory is None:
        data_source_factory = DataSourceFactory(db_operations)
        await data_source_factory.initialize(activate_eagerly=activate_eagerly)
    elif activate_eagerly:
        await data_source_factory.activate_all_sources()
    return data_source_factory
