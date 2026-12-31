"""Routing strategy, factor routes, config validation, and daily coverage helpers."""

from __future__ import annotations

from datetime import date, datetime
import math
from typing import Any, Dict, Iterable, List, Optional, Sequence

from utils import ds_logger
from utils.exceptions import ConfigurationError, ErrorCodes

from .base_source import BaseDataSource, RateLimitConfig
from .source_registry import sync_factor_route_instances_on_factory


class _SourceRouterMixin:
    """Exchange/instrument routing, route validation, and daily quote coverage checks."""

    def _sync_factor_route_instances(self, exchange: Optional[str] = None) -> None:
        sync_factor_route_instances_on_factory(self, ds_logger, exchange=exchange)

    def _init_factor_routes(self):
        """初始化因子路由 — 按 exchange 而非 region"""
        factor_config = self.routing.get('factor', {})
        self._factor_route_specs.clear()
        if not factor_config:
            ds_logger.warning("[DataSourceFactory] No routing.factor config found")
            return
        for exchange, cfg in factor_config.items():
            primary_name = cfg.get('primary')
            fallback_name = cfg.get('fallback')
            validator_name = cfg.get('validator')
            self._factor_route_specs[exchange] = {
                'primary': primary_name,
                'fallback': fallback_name,
                'validator': validator_name,
            }
            self._sync_factor_route_instances(exchange)
            if validator_name == 'tdx_xdxr' and self.factor_routes[exchange]['validator_instance'] is None:
                ds_logger.warning(
                    f"[DataSourceFactory] tdx_xdxr validator requested for {exchange} "
                    f"but pytdx source not available"
                )
            ds_logger.info(
                f"[DataSourceFactory] factor_route[{exchange}]: "
                f"primary={primary_name}, validator={validator_name}, fallback={fallback_name}"
            )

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
        allow_specs: bool = False,
    ) -> List[Any]:
        """Resolve configured route names into live instances (or specs during validation)."""
        resolved_sources: List[Any] = []
        seen_ids = set()
        skipped_sources: List[str] = []
        lookup_region = region or (
            self.exchange_mapper.get_region_from_exchange(exchange.upper()) if exchange else None
        )

        for source_name in route_names:
            source = self._get_source_instance(source_name, exchange=exchange, region=region)
            if source is None and allow_specs:
                source = self._resolve_source_spec(source_name, region=lookup_region)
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
                    allow_specs=True,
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
                allow_specs=True,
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
            region = self.exchange_mapper.get_region_from_exchange(exchange.upper())
            primary_source = (
                None
                if not primary_name
                else (
                    self._get_source_instance(primary_name, exchange=exchange)
                    or self._resolve_source_spec(primary_name, region=region)
                )
            )
            fallback_source = (
                None
                if not fallback_name
                else (
                    self._get_source_instance(fallback_name, exchange=exchange)
                    or self._resolve_source_spec(fallback_name, region=region)
                )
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
                source = self._get_source_instance(validator_name, exchange=exchange) or self._resolve_source_spec(validator_name, region=region)
                if source is None:
                    ds_logger.warning(
                        "[DataSourceFactory] routing.factor.%s.validator unavailable: %s",
                        exchange,
                        validator_name,
                    )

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

    @staticmethod
    def _has_valid_ohlc(quote: Dict[str, Any]) -> bool:
        """Check that a bar has finite positive OHLC values with valid bounds."""
        if not isinstance(quote, dict):
            return False
        try:
            open_price = float(quote["open"])
            high_price = float(quote["high"])
            low_price = float(quote["low"])
            close_price = float(quote["close"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return False
        if not all(
            math.isfinite(val) and val > 0
            for val in (open_price, high_price, low_price, close_price)
        ):
            return False
        return (low_price <= open_price <= high_price) and (
            low_price <= close_price <= high_price
        )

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
        expected_rows = [
            item for item in data or []
            if self._quote_date(item.get("time")) == expected_date
        ]
        if expected_rows and not any(self._has_valid_ohlc(item) for item in expected_rows):
            ds_logger.warning(
                "[DataSourceFactory] Invalid OHLC for expected_trading_day=%s from %s for %s; trying fallback",
                expected_date,
                source_name,
                symbol,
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
