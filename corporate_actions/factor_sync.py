"""Adjustment-factor persistence, ex-dividend discovery, sync, audit & backfill.

Migrates verbatim from ``data_manager.py``:
- ``_persist_adjustment_factor_batch`` (L1541-1610)
- ``_batch_sync_adjustment_factors`` (L15728-16082)
- ``_build_factor_target_dates`` (L16390-16410)
- ``_query_ex_dividend_symbols`` (L16412-16556)
- ``_normalize_ex_dividend_discovery`` (L16559-16611)
- ``_tdx_factor_audit`` (L16613-16741)
- ``sync_all_adjustment_factors`` (L16743-16823)
- ``backfill_adjustment_factors`` (L17551-17708)
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional

from corporate_actions.policies import (
    A_SHARE_EXCHANGES,
    build_ex_dividend_report_periods,
    date_from_any,
    date_text,
)

logger = logging.getLogger("quote_system.corporate_actions.factor_sync")


def build_factor_target_dates(stocks: List[Dict[str, Any]]) -> set[date]:
    """Build the ex-dividend dates covered by a factor sync request."""
    target_dates: set[date] = set()
    min_start: Optional[date] = None
    max_end: Optional[date] = None

    for stock in stocks:
        start = date_from_any(stock.get("start_date"))
        end = date_from_any(stock.get("end_date"))
        if start is not None:
            min_start = start if min_start is None else min(min_start, start)
        if end is not None:
            max_end = end if max_end is None else max(max_end, end)

    if min_start is None or max_end is None or max_end < min_start:
        return target_dates

    span_days = (max_end - min_start).days
    return {min_start + timedelta(days=offset) for offset in range(span_days + 1)}


def normalize_ex_dividend_discovery(
    discovery: Any,
    *,
    target_dates: Iterable[Any],
) -> Dict[str, set[date]]:
    """Normalize dated discovery evidence at the internal compatibility edge."""
    normalized_targets: set[date] = set()
    for raw_date in target_dates:
        normalized_date = date_from_any(raw_date)
        if normalized_date is None:
            raise ValueError(f"invalid target date: {raw_date!r}")
        normalized_targets.add(normalized_date)

    if isinstance(discovery, Mapping):
        normalized: Dict[str, set[date]] = {}
        for raw_symbol, raw_dates in discovery.items():
            symbol = str(raw_symbol or "").strip()
            if not symbol:
                raise ValueError("discovery contains an empty symbol")
            if isinstance(raw_dates, (date, datetime, str)):
                date_values = [raw_dates]
            else:
                try:
                    date_values = list(raw_dates)
                except TypeError as exc:
                    raise ValueError(
                        f"invalid event dates for {symbol}: {raw_dates!r}"
                    ) from exc
            if not date_values:
                raise ValueError(
                    f"discovery contains no event date for {symbol}"
                )
            normalized_dates: set[date] = set()
            for raw_date in date_values:
                normalized_date = date_from_any(raw_date)
                if normalized_date is None:
                    raise ValueError(
                        f"invalid event date for {symbol}: {raw_date!r}"
                    )
                normalized_dates.add(normalized_date)
            normalized[symbol] = normalized_dates
        return normalized

    if isinstance(discovery, (set, frozenset, list, tuple)):
        # One-release compatibility for legacy internal tests/callers. The
        # production discovery function always returns dated evidence.
        return {
            str(raw_symbol).strip(): set(normalized_targets)
            for raw_symbol in discovery
            if str(raw_symbol).strip()
        }
    raise ValueError(
        f"unsupported ex-dividend discovery payload: {type(discovery).__name__}"
    )


class _DefaultConfigAdapter:
    """Minimal fallback config accessor when no config object is injected."""

    def get_nested(self, key: str, default: Any = None) -> Any:
        return default


class AdjustmentFactorSyncService:
    """Orchestrates adjustment-factor batch persistence, sync, audit, and backfill."""

    def __init__(
        self,
        *,
        db_ops: Any = None,
        source_factory: Any = None,
        config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        read_service: Any = None,
        cache_invalidator: Optional[Callable[[Optional[str]], None]] = None,
        batch_sync_runner: Optional[Callable[..., Any]] = None,
        persist_batch_runner: Optional[Callable[..., Any]] = None,
        ex_dividend_query_runner: Optional[Callable[..., Any]] = None,
        ex_dividend_normalizer: Optional[Callable[..., Any]] = None,
        target_dates_builder: Optional[Callable[..., Any]] = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.source_factory = source_factory
        self.config = config if config is not None else _DefaultConfigAdapter()
        self.data_config: Mapping[str, Any] = (
            data_config if data_config is not None else {}
        )
        self.read_service = read_service
        self._cache_invalidator = cache_invalidator
        self._batch_sync_runner = batch_sync_runner
        self._persist_batch_runner = persist_batch_runner
        self._ex_dividend_query_runner = ex_dividend_query_runner
        self._ex_dividend_normalizer = ex_dividend_normalizer
        self._target_dates_builder = target_dates_builder
        self._source_factory_provider = source_factory_provider

    def _get_factor_routing_flag(
        self, exchange: str, flag_name: str, default: bool = True
    ) -> bool:
        if hasattr(self.config, "get_settings"):
            return bool(
                self.config.get_settings()
                .routing.factor.get(exchange, {})
                .get(flag_name, default)
            )
        return bool(
            self.config.get_nested(
                f"routing.factor.{exchange}.{flag_name}", default
            )
        )

    def _get_exchange_rules(self) -> Any:
        if hasattr(self.config, "get_exchange_rules"):
            return self.config.get_exchange_rules()
        from config.schemas.data_sources import ExchangeRulesSettings

        return ExchangeRulesSettings()

    def _invalidate_factor_cache(
        self, instrument_id: Optional[str] = None
    ) -> None:
        if self._cache_invalidator is not None:
            self._cache_invalidator(instrument_id)
        elif self.read_service is not None:
            self.read_service.invalidate_factor_cache(instrument_id)

    async def persist_adjustment_factor_batch(
        self,
        exchange: str,
        factors: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Persist factor evidence and contain cumulative source-basis changes."""
        if not factors:
            return {"saved": 0, "observation_stats": {}, "rebase_stats": {}}

        is_a_share = str(exchange).upper() in A_SHARE_EXCHANGES
        governance = self.data_config.get("adjustment_factor_governance", {})
        if not is_a_share:
            saved = await self.db_ops.save_adjustment_factors(factors)
            if int(saved or 0) != len(factors):
                raise RuntimeError(
                    "factor persistence incomplete: "
                    f"expected={len(factors)} saved={int(saved or 0)}"
                )
            return {"saved": saved, "observation_stats": {}, "rebase_stats": {}}

        from data_sources.adjustment_factor_governance import (
            normalize_source_path,
        )

        observations = normalize_source_path(
            factors,
            normalization_version=str(
                governance.get("normalization_version", "event_ratio_v1")
            ),
        )
        if not observations:
            raise RuntimeError(
                "A-share factor rows produced no valid source observations"
            )
        observation_stats: Dict[str, int] = {}
        if governance.get("write_source_observations", True):
            observation_stats = (
                await self.db_ops.save_adjustment_factor_observations(
                    observations,
                    ingestion_run_id=ingestion_run_id,
                )
            )
            processed_observations = sum(
                int(observation_stats.get(key, 0))
                for key in ("inserted", "changed", "unchanged")
            )
            if (
                int(observation_stats.get("failed", 0)) > 0
                or processed_observations != len(observations)
            ):
                raise RuntimeError(
                    "source observation persistence incomplete: "
                    f"expected={len(observations)} stats={observation_stats}"
                )

        legacy_rows = factors
        rebase_stats: Dict[str, int] = {}
        if governance.get("rebase_legacy_appends", True):
            legacy_rows, rebase_stats = (
                await self.db_ops.prepare_legacy_factor_appends(observations)
            )
        saved = (
            await self.db_ops.save_adjustment_factors(legacy_rows)
            if legacy_rows
            else 0
        )
        if legacy_rows and int(saved or 0) != len(legacy_rows):
            raise RuntimeError(
                "factor persistence incomplete: "
                f"expected={len(legacy_rows)} saved={int(saved or 0)}"
            )
        for instrument_id in {
            str(item.get("instrument_id")) for item in factors
        }:
            self._invalidate_factor_cache(instrument_id)
        return {
            "saved": saved,
            "observation_stats": observation_stats,
            "rebase_stats": rebase_stats,
        }

    async def batch_sync_adjustment_factors(
        self,
        exchange: str,
        stocks: List[Dict[str, Any]],
        progress_log_every: int = 500,
        skip_filter: bool = False,
        sync_reason: str = "daily",
    ) -> Dict[str, Any]:
        """Batch-sync adjustment factors after daily quote downloads."""
        total = len(stocks)
        result: Dict[str, Any] = {
            "status": "success",
            "synced": 0,
            "skipped": 0,
            "failed": 0,
            "filtered_total": total,
            "diagnostics": {
                "discovered_symbol_count": 0,
                "discovered_event_count": 0,
                "selected_instrument_count": 0,
                "excluded_out_of_window_count": 0,
                "known_event_empty_count": 0,
                "missing_event_coverage_count": 0,
                "source_failure_count": 0,
                "persistence_failure_count": 0,
                "invalid_window_count": 0,
                "samples": {
                    "selected": [],
                    "excluded_out_of_window": [],
                    "known_event_empty": [],
                    "failures": [],
                },
            },
        }
        discovered_events: Optional[Dict[str, set[date]]] = None
        selected_event_dates: Dict[str, set[date]] = {}
        diagnostics = result["diagnostics"]
        diagnostic_samples = diagnostics["samples"]

        def _stock_sample(
            stock: Mapping[str, Any],
            *,
            event_dates: Iterable[date] = (),
            failure_class: Optional[str] = None,
        ) -> Dict[str, Any]:
            sample: Dict[str, Any] = {
                "instrument_id": str(stock.get("instrument_id") or ""),
                "symbol": str(stock.get("symbol") or ""),
                "request_start": date_text(stock.get("start_date")),
                "request_end": date_text(stock.get("end_date")),
                "discovered_dates": sorted(
                    event_date.isoformat() for event_date in event_dates
                ),
            }
            if failure_class:
                sample["failure_class"] = failure_class
            return sample

        def _append_sample(bucket: str, sample: Dict[str, Any]) -> None:
            values = diagnostic_samples[bucket]
            if len(values) < 10:
                values.append(sample)

        daily_sync_enabled = self._get_factor_routing_flag(
            exchange, "daily_sync_enabled", True
        )
        if sync_reason == "daily" and not daily_sync_enabled:
            logger.info(
                "[AdjustmentFactorSync] Phase 2: factor sync disabled for %s "
                "in daily mode; skipping %d stocks",
                exchange,
                total,
            )
            result["skipped"] = total
            result["status"] = "partial"
            result["reason"] = "daily_factor_sync_disabled"
            return result

        if not skip_filter:
            # 港股/美股暂不支持精准除权除息查询 (stock_fhps_em 仅限 A 股)
            # 自动切换为全量同步模式
            if exchange not in self._get_exchange_rules().a_share_exchanges:
                logger.info(
                    "[AdjustmentFactorSync] Phase 2: exchange=%s not A-stock, "
                    "skipping ex-dividend filter, using full sync",
                    exchange,
                )
                skip_filter = True

        target_dates_fn = (
            self._target_dates_builder
            if self._target_dates_builder is not None
            else build_factor_target_dates
        )
        query_fn = (
            self._ex_dividend_query_runner
            if self._ex_dividend_query_runner is not None
            else self.query_ex_dividend_symbols
        )
        normalize_fn = (
            self._ex_dividend_normalizer
            if self._ex_dividend_normalizer is not None
            else normalize_ex_dividend_discovery
        )
        persist_fn = (
            self._persist_batch_runner
            if self._persist_batch_runner is not None
            else self.persist_adjustment_factor_batch
        )

        if not skip_filter:
            valid_window_stocks: List[Dict[str, Any]] = []
            for stock in stocks:
                start = date_from_any(stock.get("start_date"))
                end = date_from_any(stock.get("end_date"))
                if start is None or end is None or end < start:
                    result["failed"] += 1
                    diagnostics["invalid_window_count"] += 1
                    _append_sample(
                        "failures",
                        _stock_sample(
                            stock,
                            failure_class="invalid_factor_window",
                        ),
                    )
                    continue
                valid_window_stocks.append(
                    {
                        **stock,
                        "start_date": start,
                        "end_date": end,
                    }
                )
            if not valid_window_stocks:
                result["filtered_total"] = 0
                result["status"] = "partial"
                result["reason"] = "invalid_factor_windows"
                return result
            stocks = valid_window_stocks
            target_dates = target_dates_fn(stocks)

            raw_discovery = await query_fn(target_dates)

            if raw_discovery is not None:
                try:
                    discovered_events = normalize_fn(
                        raw_discovery,
                        target_dates=target_dates,
                    )
                except ValueError as exc:
                    logger.warning(
                        "[AdjustmentFactorSync] Phase 2: invalid ex-dividend "
                        "discovery for %s: %s",
                        exchange,
                        exc,
                    )
                    result["status"] = "partial"
                    result["reason"] = "ex_dividend_discovery_invalid"
                    diagnostics["source_failure_count"] += 1
                    _append_sample(
                        "failures",
                        {
                            "failure_class": "invalid_discovery",
                            "detail": str(exc),
                        },
                    )
                    return result

                diagnostics["discovered_symbol_count"] = len(discovered_events)
                diagnostics["discovered_event_count"] = sum(
                    len(event_dates)
                    for event_dates in discovered_events.values()
                )
                filtered_stocks: List[Dict[str, Any]] = []
                undiscovered_count = 0
                for stock in stocks:
                    symbol = str(stock.get("symbol") or "")
                    event_dates = discovered_events.get(symbol, set())
                    if not event_dates:
                        undiscovered_count += 1
                        continue
                    start = date_from_any(stock.get("start_date"))
                    end = date_from_any(stock.get("end_date"))
                    if start is None or end is None or end < start:
                        result["failed"] += 1
                        diagnostics["invalid_window_count"] += 1
                        _append_sample(
                            "failures",
                            _stock_sample(
                                stock,
                                event_dates=event_dates,
                                failure_class="invalid_factor_window",
                            ),
                        )
                        continue
                    in_window_dates = {
                        event_date
                        for event_date in event_dates
                        if start <= event_date <= end
                    }
                    if not in_window_dates:
                        diagnostics["excluded_out_of_window_count"] += 1
                        _append_sample(
                            "excluded_out_of_window",
                            _stock_sample(stock, event_dates=event_dates),
                        )
                        continue
                    filtered_stocks.append(stock)
                    selected_event_dates[
                        str(stock.get("instrument_id") or symbol)
                    ] = in_window_dates
                    _append_sample(
                        "selected",
                        _stock_sample(stock, event_dates=in_window_dates),
                    )

                result["skipped"] = undiscovered_count
                diagnostics["selected_instrument_count"] = len(filtered_stocks)
                result["filtered_total"] = len(filtered_stocks)
                logger.info(
                    "[AdjustmentFactorSync] Phase 2: %s ex-dividend filter: "
                    "selected=%d/%d, out_of_window=%d, events=%d on %s",
                    exchange,
                    len(filtered_stocks),
                    total,
                    diagnostics["excluded_out_of_window_count"],
                    diagnostics["discovered_event_count"],
                    ",".join(str(d) for d in sorted(target_dates)),
                )
                if not filtered_stocks:
                    logger.info(
                        "[AdjustmentFactorSync] %s factor sync has no "
                        "in-window ex-dividend events",
                        exchange,
                    )
                    if result["failed"]:
                        result["status"] = "partial"
                        result["reason"] = "invalid_factor_windows"
                    return result
                stocks = filtered_stocks
            else:
                logger.warning(
                    "[AdjustmentFactorSync] Phase 2: ex-dividend query failed, "
                    "skipping factor sync for %s (will be handled by weekly "
                    "maintenance)",
                    exchange,
                )
                result["skipped"] = total
                result["status"] = "partial"
                result["reason"] = "ex_dividend_discovery_failed"
                diagnostics["source_failure_count"] += 1
                _append_sample(
                    "failures",
                    {"failure_class": "discovery_source_failure"},
                )
                return result

        logger.info(
            "[AdjustmentFactorSync] Phase 2: Syncing adjustment factors for "
            "%s (%d stocks)",
            exchange,
            len(stocks),
        )

        for idx, stock in enumerate(stocks, start=1):
            symbol = str(stock.get("symbol") or "")
            known_dates = selected_event_dates.get(
                str(stock.get("instrument_id") or symbol),
                set(),
            )
            try:
                factors = await self.source_factory.get_adjustment_factors(
                    exchange,
                    stock["instrument_id"],
                    stock["symbol"],
                    datetime.combine(stock["start_date"], datetime.min.time()),
                    datetime.combine(stock["end_date"], datetime.max.time()),
                )
                if factors:
                    factor_dates = {
                        factor_date
                        for factor in factors
                        if (
                            factor_date := date_from_any(factor.get("ex_date"))
                        )
                        is not None
                    }
                    if known_dates and not (factor_dates & known_dates):
                        result["failed"] += 1
                        diagnostics["missing_event_coverage_count"] += 1
                        _append_sample(
                            "failures",
                            _stock_sample(
                                stock,
                                event_dates=known_dates,
                                failure_class="missing_event_coverage",
                            ),
                        )
                        logger.warning(
                            "[AdjustmentFactorSync] Factor source rows do not "
                            "cover known ex-dividend dates for %s (%s): "
                            "known=%s rows=%s",
                            symbol,
                            stock["instrument_id"],
                            sorted(known_dates),
                            sorted(factor_dates),
                        )
                        continue
                    try:
                        await persist_fn(exchange, factors)
                    except Exception as exc:
                        result["failed"] += 1
                        diagnostics["persistence_failure_count"] += 1
                        _append_sample(
                            "failures",
                            _stock_sample(
                                stock,
                                event_dates=known_dates,
                                failure_class="persistence_failure",
                            ),
                        )
                        logger.warning(
                            "[AdjustmentFactorSync] Factor persistence failed "
                            "for %s: %s",
                            symbol,
                            exc,
                        )
                    else:
                        result["synced"] += 1
                elif known_dates:
                    result["failed"] += 1
                    diagnostics["known_event_empty_count"] += 1
                    _append_sample(
                        "known_event_empty",
                        _stock_sample(stock, event_dates=known_dates),
                    )
                    logger.warning(
                        "[AdjustmentFactorSync] Factor source returned no rows "
                        "for known ex-dividend event: %s (%s)",
                        symbol,
                        stock["instrument_id"],
                    )
                else:
                    result["skipped"] += 1
            except Exception as exc:
                result["failed"] += 1
                diagnostics["source_failure_count"] += 1
                _append_sample(
                    "failures",
                    _stock_sample(
                        stock,
                        event_dates=known_dates,
                        failure_class="source_failure",
                    ),
                )
                logger.warning(
                    "[AdjustmentFactorSync] Factor sync failed for %s: %s",
                    symbol,
                    exc,
                )

            if progress_log_every and idx % progress_log_every == 0:
                logger.info(
                    "[AdjustmentFactorSync] Factor sync progress %s: %d/%d "
                    "(synced=%d, failed=%d)",
                    exchange,
                    idx,
                    len(stocks),
                    result["synced"],
                    result["failed"],
                )

        logger.info(
            "[AdjustmentFactorSync] %s factor sync completed: "
            "synced=%d, skipped=%d, failed=%d",
            exchange,
            result["synced"],
            result["skipped"],
            result["failed"],
        )
        if result["failed"]:
            result["status"] = "partial"
            result["reason"] = "factor_download_failures"
        return result

    async def query_ex_dividend_symbols(
        self, target_dates: set
    ) -> Optional[Dict[str, set[date]]]:
        """Query A-share ex-dividend symbols for target dates via AkShare."""
        try:
            import akshare as ak
            import pandas as pd

            target_date_strs = {
                d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d)
                for d in target_dates
                if d is not None
            }
            if not target_date_strs:
                return {}

            report_periods = build_ex_dividend_report_periods(target_dates)
            if not report_periods:
                return {}

            all_records = []
            successful_responses = 0
            failed_periods: List[str] = []
            for period in report_periods:
                try:
                    df = await asyncio.to_thread(ak.stock_fhps_em, date=period)
                    if df is None:
                        failed_periods.append(f"{period}:empty_response")
                        continue
                    if not {"代码", "除权除息日"} <= set(df.columns):
                        logger.warning(
                            "[AdjustmentFactorSync] stock_fhps_em(%s) missing "
                            "required columns",
                            period,
                        )
                        failed_periods.append(f"{period}:missing_columns")
                        continue
                    successful_responses += 1
                    all_records.append(df[["代码", "除权除息日"]].copy())
                    logger.debug(
                        "[AdjustmentFactorSync] stock_fhps_em(%s): %d "
                        "distribution rows",
                        period,
                        len(df),
                    )
                except Exception as exc:
                    failed_periods.append(f"{period}:request_failed")
                    logger.debug(
                        "[AdjustmentFactorSync] stock_fhps_em(%s) failed: %s",
                        period,
                        exc,
                    )

            if failed_periods or successful_responses != len(report_periods):
                logger.warning(
                    "[AdjustmentFactorSync] Ex-dividend discovery incomplete: %s",
                    failed_periods,
                )
                return None
            if not all_records or all(frame.empty for frame in all_records):
                return {}

            merged = pd.concat(all_records, ignore_index=True)
            raw_dates = merged["除权除息日"]
            nonempty_dates = raw_dates.notna() & raw_dates.astype(str).str.strip().ne(
                ""
            )
            parsed_dates = pd.to_datetime(raw_dates, errors="coerce")
            invalid_dates = nonempty_dates & parsed_dates.isna()
            if invalid_dates.any():
                logger.warning(
                    "[AdjustmentFactorSync] Ex-dividend discovery contains "
                    "%d invalid dates",
                    int(invalid_dates.sum()),
                )
                return None
            merged = merged.loc[parsed_dates.notna()].copy()
            if merged.empty:
                return {}
            merged["event_date"] = parsed_dates.loc[merged.index].dt.date

            target_date_values = {
                datetime.fromisoformat(value).date()
                for value in target_date_strs
            }
            matched = merged[merged["event_date"].isin(target_date_values)]
            if matched["代码"].isna().any():
                logger.warning(
                    "[AdjustmentFactorSync] Ex-dividend discovery matched rows "
                    "without symbols"
                )
                return None
            events_by_symbol: Dict[str, set[date]] = defaultdict(set)
            for row in matched.to_dict("records"):
                raw_symbol = str(row.get("代码") or "").strip()
                if raw_symbol.endswith(".0"):
                    raw_symbol = raw_symbol[:-2]
                if not raw_symbol:
                    return None
                symbol = raw_symbol.zfill(6)
                events_by_symbol[symbol].add(row["event_date"])

            logger.info(
                "[AdjustmentFactorSync] Ex-dividend query: %d stocks/%d events "
                "matched for dates %s (from %d total records)",
                len(events_by_symbol),
                sum(len(values) for values in events_by_symbol.values()),
                target_date_strs,
                len(merged),
            )
            return dict(events_by_symbol)

        except ImportError:
            logger.warning(
                "[AdjustmentFactorSync] AkShare not available for ex-dividend query"
            )
            return None
        except Exception as exc:
            logger.warning(
                "[AdjustmentFactorSync] Ex-dividend query failed: %s", exc
            )
            return None

    async def tdx_factor_audit(
        self,
        exchange: str,
        stocks: list[dict],
        phase2_result: dict,
    ) -> None:
        """Phase 2.5: TDX self-computed factor side-channel audit."""
        factor_cfg = self.source_factory.factor_routes.get(exchange, {})
        validator_engine = factor_cfg.get("validator_instance")
        if validator_engine is None:
            return

        from data_sources.tdx_factor_engine import TdxFactorEngine

        if not isinstance(validator_engine, TdxFactorEngine):
            return

        if phase2_result.get("synced", 0) == 0:
            return

        logger.info(
            "[AdjustmentFactorSync] Phase 2.5: Starting tdx audit for %s "
            "(%d synced stocks)",
            exchange,
            phase2_result.get("synced", 0),
        )

        pytdx_source = self.source_factory._find_source_by_base_name("pytdx") or (
            await self.source_factory.ensure_source_ready("pytdx")
            if hasattr(self.source_factory, "ensure_source_ready")
            else None
        )
        if not pytdx_source or not pytdx_source.factor_engine:
            logger.warning(
                "[AdjustmentFactorSync] Phase 2.5: pytdx source not available, "
                "skipping audit"
            )
            return

        from data_sources.tdx_factor_validator import TdxFactorValidator

        validator = TdxFactorValidator(tolerance=0.001)

        audit_factors: list[dict] = []
        audit_count = 0
        conflict_count = 0

        for stock in stocks:
            instrument_id = stock["instrument_id"]
            symbol = stock["symbol"]
            start_dt = datetime.combine(stock["start_date"], datetime.min.time())
            end_dt = datetime.combine(stock["end_date"], datetime.max.time())

            try:
                tdx_factors = await pytdx_source.get_adjustment_factors(
                    instrument_id, symbol, start_dt, end_dt
                )
                if not tdx_factors:
                    continue

                ref_factors_raw = await self.db_ops.get_adjustment_factors(
                    instrument_id, None, end_dt
                )
                ref_factors = [
                    {
                        "instrument_id": r.get("instrument_id"),
                        "ex_date": r.get("ex_date"),
                        "factor": r.get("factor", 1.0),
                        "cumulative_factor": r.get("cumulative_factor", 1.0),
                    }
                    for r in ref_factors_raw
                ]

                report = validator.validate(
                    instrument_id, tdx_factors, ref_factors
                )

                for factor in tdx_factors:
                    ex_date_key = (
                        factor["ex_date"].strftime("%Y-%m-%d")
                        if isinstance(factor["ex_date"], datetime)
                        else str(factor["ex_date"])[:10]
                    )
                    matching_detail = next(
                        (
                            detail
                            for detail in report.details
                            if detail.ex_date.strftime("%Y-%m-%d") == ex_date_key
                        ),
                        None,
                    )
                    factor["validation_result"] = report.result.value
                    if matching_detail:
                        factor["ref_factor"] = matching_detail.ref_factor
                        factor["ref_source"] = factor_cfg.get(
                            "primary_instance", {}
                        )
                        if hasattr(factor["ref_source"], "name"):
                            factor["ref_source"] = factor["ref_source"].name
                        else:
                            factor["ref_source"] = str(factor["ref_source"])
                        factor["ratio_diff_pct"] = matching_detail.ratio_diff_pct
                        factor["conflict_reason"] = (
                            matching_detail.conflict_reason
                        )

                    audit_factors.append(factor)

                if report.conflict_count > 0:
                    conflict_count += 1
                    logger.warning(
                        "[AdjustmentFactorSync] Phase 2.5: %s has %d factor "
                        "conflicts",
                        instrument_id,
                        report.conflict_count,
                    )

                audit_count += 1

            except Exception as exc:
                logger.debug(
                    "[AdjustmentFactorSync] Phase 2.5: audit failed for %s: %s",
                    instrument_id,
                    exc,
                )

        if audit_factors:
            saved = await self.db_ops.save_tdx_audit_factors(audit_factors)
            logger.info(
                "[AdjustmentFactorSync] Phase 2.5: tdx audit for %s: "
                "%d stocks audited, %d records saved, %d conflicts",
                exchange,
                audit_count,
                saved,
                conflict_count,
            )

    async def sync_all_adjustment_factors(
        self,
        exchanges: Optional[List[str]] = None,
        days_back: int = 7,
    ) -> Dict[str, Any]:
        """Weekly full adjustment-factor sync across active equity markets."""
        if exchanges is None:
            rules = self._get_exchange_rules()
            exchanges = list(rules.a_share_exchanges)
            if self.config.get_nested("data_sources.hk_stock.enabled", False):
                exchanges.extend(rules.hkex_exchanges)

        end_date = date.today()
        start_date = end_date - timedelta(days=days_back)
        overall_result: Dict[str, Any] = {}

        logger.info(
            "[AdjustmentFactorSync] Weekly full adjustment factor sync: %s, "
            "range=%s~%s",
            exchanges,
            start_date,
            end_date,
        )

        batch_fn = (
            self._batch_sync_runner
            if self._batch_sync_runner is not None
            else self.batch_sync_adjustment_factors
        )

        for exchange in exchanges:
            try:
                maintenance_sync_enabled = self._get_factor_routing_flag(
                    exchange, "maintenance_sync_enabled", True
                )
                if not maintenance_sync_enabled:
                    logger.info(
                        "[AdjustmentFactorSync] Weekly factor sync disabled "
                        "for %s by config",
                        exchange,
                    )
                    overall_result[exchange] = {
                        "skipped": True,
                        "reason": "maintenance_sync_disabled",
                    }
                    continue

                instruments = await self.db_ops.get_instruments_list(
                    exchange=exchange,
                    type="stock",
                    is_active=True,
                )
                stocks = [
                    {
                        "instrument_id": inst["instrument_id"],
                        "symbol": inst["symbol"],
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                    for inst in instruments
                ]

                if not stocks:
                    logger.info(
                        "[AdjustmentFactorSync] No stocks found for %s, skipping",
                        exchange,
                    )
                    continue

                result = await batch_fn(
                    exchange, stocks, skip_filter=True, sync_reason="maintenance"
                )
                overall_result[exchange] = result

            except Exception as exc:
                logger.error(
                    "[AdjustmentFactorSync] Weekly factor sync failed for %s: %s",
                    exchange,
                    exc,
                )
                overall_result[exchange] = {"error": str(exc)}

        logger.info(
            "[AdjustmentFactorSync] Weekly full factor sync completed: %s",
            overall_result,
        )
        return overall_result

    async def backfill_adjustment_factors(
        self,
        exchanges: Optional[List[str]] = None,
        mode: str = "missing",
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        progress_log_every: int = 200,
    ) -> Dict[str, Any]:
        """Operational adjustment-factor backfill entrypoint."""
        mode = (mode or "missing").lower()
        if mode == "resume":
            mode = "missing"
        if mode not in ("missing", "full"):
            raise ValueError(f"Unsupported factor backfill mode: {mode}")

        if exchanges is None:
            rules = self._get_exchange_rules()
            exchanges = list(rules.a_share_exchanges)
            if self.config.get_nested("data_sources.hk_stock.enabled", False):
                exchanges.extend(rules.hkex_exchanges)
            if self.config.get_nested("data_sources.us_stock.enabled", False):
                exchanges.extend(rules.us_exchanges)

        exchanges = [exchange.upper() for exchange in exchanges]
        exchanges = list(dict.fromkeys(exchanges))

        start_date = start_date or date(1990, 1, 1)
        end_date = end_date or date.today()
        start_dt = datetime.combine(start_date, datetime.min.time())
        end_dt = datetime.combine(end_date, datetime.max.time())

        if not self.source_factory:
            if self._source_factory_provider is not None:
                provided = self._source_factory_provider()
                self.source_factory = (
                    await provided
                    if asyncio.iscoroutine(provided)
                    else provided
                )
            else:
                from data_sources.source_factory import get_data_source_factory

                self.source_factory = await get_data_source_factory(self.db_ops)

        persist_fn = (
            self._persist_batch_runner
            if self._persist_batch_runner is not None
            else self.persist_adjustment_factor_batch
        )

        overall_result: Dict[str, Any] = {
            "mode": mode,
            "exchanges": exchanges,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "by_exchange": {},
            "totals": {
                "stocks_total": 0,
                "skipped_existing": 0,
                "synced_instruments": 0,
                "saved_records": 0,
                "no_factors": 0,
                "errors": 0,
            },
        }

        logger.info(
            "[AdjustmentFactorSync] Starting factor backfill: exchanges=%s, "
            "mode=%s, range=%s~%s",
            exchanges,
            mode,
            start_date,
            end_date,
        )

        for exchange in exchanges:
            instruments = await self.db_ops.get_instruments_list(
                exchange=exchange, type="stock", is_active=True
            )
            exchange_stats: Dict[str, Any] = {
                "stocks_total": len(instruments),
                "skipped_existing": 0,
                "synced_instruments": 0,
                "saved_records": 0,
                "no_factors": 0,
                "errors": 0,
                "sources": {},
            }

            existing_factor_ids = set()
            if mode == "missing":
                existing_rows = await self.db_ops.execute_read_query(
                    """
                    SELECT DISTINCT af.instrument_id
                    FROM adjustment_factors af
                    JOIN instruments i ON i.instrument_id = af.instrument_id
                    WHERE i.exchange = :exchange AND i.type = 'stock' AND i.is_active = 1
                    """,
                    {"exchange": exchange},
                )
                existing_factor_ids = {
                    row["instrument_id"]
                    for row in existing_rows
                    if row.get("instrument_id")
                }

            for idx, inst in enumerate(instruments, start=1):
                instrument_id = inst["instrument_id"]
                symbol = inst["symbol"]

                if mode == "missing" and instrument_id in existing_factor_ids:
                    exchange_stats["skipped_existing"] += 1
                    continue

                try:
                    factors = await self.source_factory.get_adjustment_factors(
                        exchange, instrument_id, symbol, start_dt, end_dt
                    )

                    if factors:
                        persist_result = await persist_fn(exchange, factors)
                        saved_count = int(persist_result.get("saved", 0))
                        source_name = str(
                            factors[0].get("source", "unknown")
                        ).lower()
                        exchange_stats["synced_instruments"] += 1
                        exchange_stats["saved_records"] += saved_count
                        exchange_stats["sources"][source_name] = (
                            exchange_stats["sources"].get(source_name, 0) + 1
                        )
                    else:
                        exchange_stats["no_factors"] += 1

                except Exception as exc:
                    exchange_stats["errors"] += 1
                    logger.warning(
                        "[AdjustmentFactorSync] Factor backfill failed for "
                        "%s (%s): %s",
                        instrument_id,
                        exchange,
                        exc,
                    )

                if progress_log_every and idx % progress_log_every == 0:
                    logger.info(
                        "[AdjustmentFactorSync] Factor backfill progress %s: "
                        "%d/%d (synced=%d, skipped_existing=%d, "
                        "no_factors=%d, errors=%d)",
                        exchange,
                        idx,
                        len(instruments),
                        exchange_stats["synced_instruments"],
                        exchange_stats["skipped_existing"],
                        exchange_stats["no_factors"],
                        exchange_stats["errors"],
                    )

            overall_result["by_exchange"][exchange] = exchange_stats
            for key in (
                "stocks_total",
                "skipped_existing",
                "synced_instruments",
                "saved_records",
                "no_factors",
                "errors",
            ):
                overall_result["totals"][key] += exchange_stats[key]

            logger.info(
                "[AdjustmentFactorSync] Factor backfill %s completed: %s",
                exchange,
                exchange_stats,
            )

        self._invalidate_factor_cache()
        logger.info(
            "[AdjustmentFactorSync] Factor backfill completed: %s",
            overall_result,
        )
        return overall_result
