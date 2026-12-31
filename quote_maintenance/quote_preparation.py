"""Quote validation, calendar admission, preparation, and watermark helpers.

All external collaborators (``db_ops``, ``source_factory``, ``data_config``,
``config_manager``) are explicitly injected via the constructor with zero
module-level import of ``data_manager``.
"""

from __future__ import annotations

import inspect
import logging
import math
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, MutableMapping, Optional, Sequence, Tuple

from utils.date_utils import DateUtils

from .models import DownloadProgress, coerce_date

qm_logger = logging.getLogger("quote_maintenance.preparation")


class QuotePreparationService:
    """Encapsulates quote validation, calendar admission, and watermark semantics."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        data_config: Optional[Dict[str, Any]] = None,
        config_manager: Any = None,
        source_factory: Any = None,
        progress: Optional[DownloadProgress] = None,
    ) -> None:
        self.db_ops = db_ops
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.config = config_manager
        self.source_factory = source_factory
        self.progress = progress if progress is not None else DownloadProgress()

    @staticmethod
    def has_configured_calendar_callable(obj: Any, attr: str) -> bool:
        """Return True when ``obj.attr`` is a real callable or explicitly configured mock."""
        from unittest.mock import NonCallableMock

        if obj is None:
            return False
        if isinstance(obj, NonCallableMock) and attr not in getattr(obj, "__dict__", {}):
            return False
        fn = getattr(obj, attr, None)
        if not callable(fn):
            return False
        if isinstance(fn, NonCallableMock):
            return (
                getattr(fn, "side_effect", None) is not None
                or not isinstance(getattr(fn, "return_value", None), NonCallableMock)
            )
        return True

    def supports_strict_equity_calendar(self) -> bool:
        """True when ``db_ops`` or ``source_factory`` exposes three-state calendar reads."""
        sf = self.source_factory
        if sf is not None:
            from unittest.mock import NonCallableMock

            if not isinstance(sf, NonCallableMock):
                checker = getattr(sf, "_supports_strict_calendar_statuses", None)
                if callable(checker) and checker():
                    return True
            elif self.has_configured_calendar_callable(sf, "resolve_trading_calendar_statuses"):
                return True
        db_ops = self.db_ops
        return (
            self.has_configured_calendar_callable(db_ops, "resolve_trading_calendar_statuses")
            or self.has_configured_calendar_callable(db_ops, "get_trading_calendar_records_strict")
        )

    async def resolve_equity_calendar_statuses(
        self,
        exchange: str,
        dates: Any,
        *,
        bypass_cache: bool = False,
    ) -> Dict[date, Any]:
        """Batch-resolve three-state equity calendar statuses via factory or ``db_ops``."""
        sf = self.source_factory
        if self.has_configured_calendar_callable(sf, "resolve_trading_calendar_statuses"):
            return await sf.resolve_trading_calendar_statuses(
                exchange, dates, bypass_cache=bypass_cache
            )
        return await self.db_ops.resolve_trading_calendar_statuses(exchange, dates)

    async def gate_and_save_daily_quotes(
        self,
        quotes: List[Dict[str, Any]],
        *,
        exchange: str,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        instrument_type: Optional[str] = None,
        return_stats: bool = False,
        calendar_statuses: Optional[Dict[date, Any]] = None,
    ) -> Tuple[Any, Any]:
        """Apply unified three-state equity calendar admission before persisting daily quotes."""
        from utils.equity_trading_calendar import (
            CalendarQuoteFilterResult,
            filter_daily_quotes_by_calendar,
            is_equity_calendar_exchange,
            is_equity_instrument_type,
            normalize_exchange_local_date,
        )

        ex = str(exchange or "").strip().upper()
        filter_result = CalendarQuoteFilterResult(admitted=list(quotes or []))
        resolved_statuses: Optional[Dict[date, Any]] = None

        if (
            quotes
            and is_equity_calendar_exchange(ex)
            and is_equity_instrument_type(instrument_type)
            and self.supports_strict_equity_calendar()
        ):
            resolved_statuses = dict(calendar_statuses or {})
            needed_dates = {
                d
                for row in quotes
                for d in [
                    normalize_exchange_local_date(
                        row.get("time")
                        if row.get("time") is not None
                        else (row.get("date") or row.get("trade_date")),
                        ex,
                    )
                ]
                if d is not None and d not in resolved_statuses
            }
            if needed_dates:
                resolved_statuses.update(await self.resolve_equity_calendar_statuses(ex, needed_dates))
            filter_result = filter_daily_quotes_by_calendar(
                quotes,
                statuses_by_exchange={ex: resolved_statuses},
                default_exchange=ex,
                start_date=start_date,
                end_date=end_date,
                instrument_type=instrument_type,
            )
            if filter_result.rejected_count:
                qm_logger.info(
                    "[QuotePreparation] Calendar write guard rejected %d bar(s) for %s: %s",
                    filter_result.rejected_count,
                    ex,
                    filter_result.summary(),
                )
            quotes = filter_result.admitted

        if not quotes:
            empty = {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "skipped": filter_result.rejected_count,
                "failed": 0,
                "changelog_written": 0,
                "calendar_rejected": filter_result.rejected_count,
            }
            return (empty if return_stats else True), filter_result

        save_kwargs: Dict[str, Any] = {}
        if return_stats:
            save_kwargs["return_stats"] = True
        try:
            sig = inspect.signature(self.db_ops.save_daily_quotes)
            if "enforce_trading_calendar" in sig.parameters and resolved_statuses is not None:
                save_kwargs["enforce_trading_calendar"] = True
                save_kwargs["calendar_statuses"] = {ex: resolved_statuses}
                save_kwargs["calendar_start_date"] = start_date
                save_kwargs["calendar_end_date"] = end_date
                save_kwargs["default_exchange"] = ex
                save_kwargs["instrument_type"] = instrument_type
        except (TypeError, ValueError):
            pass

        result = await self.db_ops.save_daily_quotes(quotes, **save_kwargs)
        if return_stats and isinstance(result, dict) and filter_result.rejected_count:
            result["skipped"] = int(result.get("skipped", 0) or 0) + filter_result.rejected_count
            result["calendar_rejected"] = filter_result.rejected_count
        return result, filter_result

    def calculate_derived_fields(
        self,
        quote: Dict[str, Any],
        index: int,
        sorted_quotes: List[Dict[str, Any]],
        instrument: Dict[str, Any],
    ) -> None:
        """Compute ``pre_close``, ``change``, ``pct_change``, and default ``adjustment_type``."""
        del instrument
        try:
            if "pre_close" not in quote or quote["pre_close"] is None or quote["pre_close"] <= 0:
                if index > 0:
                    quote["pre_close"] = sorted_quotes[index - 1]["close"]
                else:
                    quote["pre_close"] = quote["close"]

            if quote["pre_close"] and quote["pre_close"] > 0:
                quote["change"] = round(quote["close"] - quote["pre_close"], 4)
            else:
                quote["change"] = 0.0

            if "pct_change" not in quote or quote["pct_change"] is None:
                if quote["pre_close"] and quote["pre_close"] > 0:
                    quote["pct_change"] = round((quote["change"] / quote["pre_close"]) * 100, 2)
                else:
                    quote["pct_change"] = 0.0

            if "adjustment_type" not in quote or quote.get("adjustment_type") is None:
                quote["adjustment_type"] = "none"
        except Exception as exc:
            qm_logger.warning("Error calculating derived fields: %s", exc)
            quote.setdefault("change", 0.0)
            quote.setdefault("pct_change", 0.0)

    def check_data_completeness(self, quote: Dict[str, Any]) -> bool:
        """Check OHLCV completeness and price invariants for one bar."""
        try:
            for field in ("open", "high", "low", "close", "volume"):
                if field not in quote or quote[field] is None or quote[field] <= 0:
                    return False
            if not (quote["high"] >= quote["low"] >= 0):
                return False
            if not (quote["high"] >= quote["open"] >= quote["low"]):
                return False
            if not (quote["high"] >= quote["close"] >= quote["low"]):
                return False
            if quote["volume"] < 0:
                return False
            if "amount" in quote and quote["amount"] < 0:
                return False
            return True
        except Exception as exc:
            qm_logger.warning("Error checking data completeness: %s", exc)
            return False

    def validate_quote_data(self, quote: Dict[str, Any]) -> bool:
        """Validate minimum required fields and positive OHLC bounds."""
        try:
            for field in ("time", "open", "high", "low", "close", "volume"):
                if field not in quote or quote[field] is None:
                    return False
            prices = [
                float(quote.get("open", 0)),
                float(quote.get("high", 0)),
                float(quote.get("low", 0)),
                float(quote.get("close", 0)),
            ]
            if any(p <= 0 for p in prices):
                return False
            high, low = float(quote["high"]), float(quote["low"])
            if high < low:
                return False
            return True
        except (ValueError, TypeError):
            return False

    def calculate_quality_score(self, quote: Dict[str, Any], instrument: Dict[str, Any]) -> float:
        """Compute bounded ``[0.0, 1.0]`` data quality score for one bar."""
        del instrument
        score = 1.0
        try:
            prices = {
                "open": float(quote["open"]),
                "high": float(quote["high"]),
                "low": float(quote["low"]),
                "close": float(quote["close"]),
            }
            if prices["high"] < max(prices["open"], prices["close"]):
                score -= 0.1
            if prices["low"] > min(prices["open"], prices["close"]):
                score -= 0.1
            volume = int(quote.get("volume", 0))
            if volume <= 0:
                score -= 0.2
            if quote.get("tradestatus", 1) != 1:
                score -= 0.3
            if not quote.get("is_complete", True):
                score -= 0.1
        except (ValueError, TypeError, KeyError):
            score = 0.0
        return max(0.0, score)

    def prepare_daily_quote_rows(
        self,
        data: List[Dict[str, Any]],
        instrument: Dict[str, Any],
        *,
        batch_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], int]:
        """Validate and enrich daily rows without historical state."""
        valid_rows: List[Dict[str, Any]] = []
        rejected = 0
        resolved_batch_id = batch_id if batch_id is not None else self.progress.batch_id
        for raw in data or []:
            if not isinstance(raw, dict) or not self.validate_quote_data(raw):
                rejected += 1
                continue
            try:
                prices = [float(raw[field]) for field in ("open", "high", "low", "close")]
                if (
                    not all(math.isfinite(value) and value > 0 for value in prices)
                    or not (prices[2] <= prices[0] <= prices[1])
                    or not (prices[2] <= prices[3] <= prices[1])
                ):
                    rejected += 1
                    continue
            except (TypeError, ValueError, OverflowError):
                rejected += 1
                continue
            quote = dict(raw)
            quote["instrument_id"] = instrument["instrument_id"]
            quote.setdefault("batch_id", resolved_batch_id)
            quote["is_complete"] = bool(
                quote.get("is_complete")
                if "is_complete" in quote
                else self.check_data_completeness(quote)
            )
            quote.setdefault("quality_score", self.calculate_quality_score(quote, instrument))
            quote.setdefault("adjustment_type", "none")
            valid_rows.append(quote)
        return valid_rows, rejected

    async def improve_data_quality(
        self,
        data: List[Dict[str, Any]],
        instrument: Dict[str, Any],
        trading_days: List[date],
        *,
        batch_id: Optional[str] = None,
        progress: Optional[DownloadProgress] = None,
    ) -> List[Dict[str, Any]]:
        """Standard quality processing and derived-field calculation for historical bars."""
        improved_data: List[Dict[str, Any]] = []
        active_progress = progress if progress is not None else self.progress
        resolved_batch_id = batch_id if batch_id is not None else active_progress.batch_id
        sorted_data = sorted(data, key=lambda x: x["time"])

        for i, quote in enumerate(sorted_data):
            try:
                if self.validate_quote_data(quote):
                    quote["instrument_id"] = instrument["instrument_id"]
                    quote["batch_id"] = resolved_batch_id
                    self.calculate_derived_fields(quote, i, sorted_data, instrument)
                    quote["is_complete"] = self.check_data_completeness(quote)
                    quote["quality_score"] = self.calculate_quality_score(quote, instrument)

                    time_val = quote.get("time")
                    if isinstance(time_val, datetime):
                        quote_date = time_val.date()
                    elif isinstance(time_val, date):
                        quote_date = time_val
                    else:
                        qm_logger.warning(
                            "Invalid time type for %s: %s",
                            instrument.get("instrument_id"),
                            type(time_val),
                        )
                        continue

                    if quote_date not in trading_days and quote.get("tradestatus", 1) == 1:
                        quote["quality_score"] = max(0.0, quote["quality_score"] - 0.3)

                    improved_data.append(quote)
                else:
                    active_progress.quality_issues += 1
            except Exception as exc:
                qm_logger.warning("Failed to improve quote data: %s", exc)
                active_progress.quality_issues += 1

        return improved_data

    def format_response(self, data: Any, format_type: str) -> Any:
        """Format quote query responses as pandas, json, or csv."""
        if data is None:
            return None
        if format_type == "pandas":
            return data
        if format_type == "json":
            return data if isinstance(data, list) else data.to_dict("records")
        if format_type == "csv":
            return data.to_csv(index=False)
        return data

    async def apply_quote_filters(self, data: Any, filters: Dict[str, Any]) -> Any:
        """Filter quotes using the canonical API missing-value quality semantics."""
        from research.quote_read_semantics import filter_quote_frame

        return filter_quote_frame(data, filters)

    async def generate_quote_statistics(self, data: Any) -> Dict[str, Any]:
        """Generate summary statistics for a quote frame/list."""
        try:
            if data is None or (hasattr(data, "empty") and data.empty):
                return {}
            import pandas as pd

            if not isinstance(data, pd.DataFrame):
                data = pd.DataFrame(data)
            return {
                "total_records": len(data),
                "date_range": {
                    "start": data["time"].min() if not data.empty else None,
                    "end": data["time"].max() if not data.empty else None,
                },
                "price_stats": {
                    "avg_close": data["close"].mean() if "close" in data.columns else None,
                    "min_close": data["close"].min() if "close" in data.columns else None,
                    "max_close": data["close"].max() if "close" in data.columns else None,
                    "avg_volume": data["volume"].mean() if "volume" in data.columns else None,
                    "total_volume": data["volume"].sum() if "volume" in data.columns else 0,
                    "total_amount": data["amount"].sum() if "amount" in data.columns else 0.0,
                },
                "trading_days": (
                    len(data[data["tradestatus"] == 1])
                    if "tradestatus" in data.columns
                    else len(data)
                ),
            }
        except Exception as exc:
            qm_logger.error("[QuotePreparation] Failed to generate quote statistics: %s", exc)
            return {}

    def get_daily_update_catchup_config(self) -> Dict[str, Any]:
        """Return bounded catch-up settings for normal daily quote updates."""
        from utils.config_manager import config_manager

        defaults: Dict[str, Any] = {
            "enabled": True,
            "exchanges": list(config_manager.get_exchange_rules().a_share_exchanges),
            "new_instrument_catchup_days": 10,
            "short_gap_catchup_days": 5,
            "sample_limit": 10,
        }
        raw = self.data_config.get("daily_update_catchup", {})
        if not isinstance(raw, dict):
            raw = {}
        cfg = {**defaults, **raw}
        for key in ("new_instrument_catchup_days", "short_gap_catchup_days", "sample_limit"):
            try:
                cfg[key] = max(0, int(cfg.get(key, defaults[key])))
            except (TypeError, ValueError):
                cfg[key] = defaults[key]
        cfg["exchanges"] = {
            str(exchange).strip().upper()
            for exchange in cfg.get("exchanges", defaults["exchanges"])
            if str(exchange).strip()
        }
        cfg["enabled"] = bool(cfg.get("enabled", True))
        return cfg

    def get_daily_update_unresolved_retry_config(self) -> Dict[str, Any]:
        """Return end-of-run unresolved quote retry settings."""
        from utils.config_manager import config_manager

        defaults: Dict[str, Any] = {
            "enabled": True,
            "max_instruments": 50,
            "sources": ["primary"],
            "exchanges": list(config_manager.get_exchange_rules().a_share_exchanges),
            "ignore_coverage_breaker": True,
        }
        raw = self.data_config.get("daily_update_unresolved_retry")
        if not isinstance(raw, dict):
            raw = self.data_config.get("daily_update_official_retry", {})
        if not isinstance(raw, dict):
            raw = {}
        cfg = {**defaults, **raw}
        try:
            cfg["max_instruments"] = max(0, int(cfg.get("max_instruments", defaults["max_instruments"])))
        except (TypeError, ValueError):
            cfg["max_instruments"] = defaults["max_instruments"]
        sources_raw = cfg.get("sources", defaults["sources"])
        if isinstance(sources_raw, str):
            sources = [sources_raw.strip()] if sources_raw.strip() else []
        elif isinstance(sources_raw, (list, tuple)):
            sources = [str(item).strip() for item in sources_raw if str(item).strip()]
        else:
            sources = list(defaults["sources"])
        cfg["sources"] = sources
        cfg["exchanges"] = {
            str(exchange).strip().upper()
            for exchange in cfg.get("exchanges", defaults["exchanges"])
            if str(exchange).strip()
        }
        cfg["enabled"] = bool(cfg.get("enabled", True))
        cfg["ignore_coverage_breaker"] = bool(cfg.get("ignore_coverage_breaker", True))
        return cfg

    async def resolve_a_share_previous_trading_day(
        self,
        exchange: str,
        target_date: date,
    ) -> Optional[date]:
        """Load the official previous trading day for A-share daily catch-up."""
        getter = getattr(self.db_ops, "get_previous_trading_day", None)
        if not inspect.iscoroutinefunction(getter):
            return None
        try:
            previous_trading_day = coerce_date(await getter(exchange, target_date))
        except Exception as exc:
            qm_logger.warning(
                "[QuotePreparation] Failed to load previous trading day for %s %s: %s",
                exchange,
                target_date,
                exc,
            )
            return None
        if previous_trading_day is None:
            qm_logger.warning(
                "[QuotePreparation] Previous trading day unknown for %s %s; skip short-gap catch-up",
                exchange,
                target_date,
            )
        return previous_trading_day

    def resolve_daily_update_fetch_window(
        self,
        *,
        exchange: str,
        target_date: date,
        latest_quote_date: Optional[datetime],
        listed_date: Optional[Any],
        instrument_type: str = "stock",
        catchup_config: Dict[str, Any],
        previous_trading_day: Optional[date] = None,
    ) -> Dict[str, Any]:
        """Resolve per-instrument daily quote fetch window and catch-up reason."""
        from utils.config_manager import config_manager

        exchange_code = str(exchange or "").upper()
        is_a_stock = exchange_code in config_manager.get_exchange_rules().a_share_exchanges
        is_stock = str(instrument_type or "").lower() == "stock"

        normal_start = target_date - timedelta(days=1)
        catchup_anchor = coerce_date(previous_trading_day)
        if not is_a_stock:
            normal_start = DateUtils.get_previous_trading_day(exchange_code, target_date)
            catchup_anchor = normal_start

        fetch_start = normal_start
        reason = "normal_daily_window"
        capped = False
        skipped_reason = None
        listed = coerce_date(listed_date)
        latest = coerce_date(latest_quote_date)

        catchup_enabled = (
            catchup_config.get("enabled", True)
            and exchange_code in catchup_config.get("exchanges", set())
            and is_stock
        )
        if catchup_enabled and latest is None:
            if listed and listed <= target_date:
                lower_bound = target_date - timedelta(
                    days=int(catchup_config.get("new_instrument_catchup_days", 10))
                )
                fetch_start = max(listed, lower_bound)
                reason = "new_instrument_catchup"
                capped = listed < lower_bound
            elif listed and listed > target_date:
                skipped_reason = "listed_after_target_date"
            else:
                skipped_reason = "missing_listed_date"
        elif (
            catchup_enabled
            and latest is not None
            and catchup_anchor is not None
            and latest < catchup_anchor
        ):
            lower_bound = target_date - timedelta(
                days=int(catchup_config.get("short_gap_catchup_days", 5))
            )
            fetch_start = max(latest, lower_bound)
            reason = "short_gap_catchup"
            capped = latest < lower_bound

        if listed and fetch_start < listed:
            fetch_start = listed

        return {
            "fetch_start_date": fetch_start,
            "end_date": target_date,
            "reason": reason,
            "capped": capped,
            "listed_date": listed,
            "latest_quote_date": latest,
            "skipped_reason": skipped_reason,
        }

    @staticmethod
    def is_index_instrument(instrument: Optional[Mapping[str, Any]]) -> bool:
        return str((instrument or {}).get("type") or "").lower() == "index"

    @classmethod
    def adjust_daily_instrument_failure_counts(
        cls,
        exchange_result: MutableMapping[str, Any],
        update_results: MutableMapping[str, Any],
        instrument: Optional[Mapping[str, Any]],
        delta: int,
    ) -> None:
        """Track mixed and typed daily quote failures for reports vs stock watermarks."""
        typed_key = (
            "index_failure_count"
            if cls.is_index_instrument(instrument)
            else "stock_failure_count"
        )
        for bucket in (exchange_result, update_results):
            bucket["failure_count"] = max(0, int(bucket.get("failure_count") or 0) + delta)
            bucket[typed_key] = max(0, int(bucket.get(typed_key) or 0) + delta)

    @staticmethod
    def quote_exchange_blocks_stock_watermark(quote_state: Mapping[str, Any]) -> bool:
        """Return True when this exchange's stock quote path is not ready."""
        if quote_state.get("error"):
            return True
        if (
            quote_state.get("calendar_status") == "unknown"
            or quote_state.get("calendar_blockers")
        ):
            return True
        write_stats = quote_state.get("changelog_stats")
        write_failures = int(
            (write_stats.get("failed") if isinstance(write_stats, Mapping) else 0) or 0
        )
        if write_failures:
            return True
        return int(quote_state.get("stock_failure_count") or 0) > 0

    async def is_latest_quote_suspended(
        self,
        instrument_id: str,
        latest_quote_date: Optional[Any],
    ) -> bool:
        """Return True when the latest persisted quote row shows ``tradestatus == 0``."""
        if latest_quote_date is None:
            return False
        getter = getattr(self.db_ops, "get_daily_quote", None)
        if not callable(getter) or not inspect.iscoroutinefunction(getter):
            return False
        try:
            row = await getter(instrument_id, latest_quote_date)
        except Exception:
            qm_logger.warning(
                "[QuotePreparation] Failed to load suspension evidence for %s; "
                "treating as not suspended",
                instrument_id,
            )
            return False
        if not isinstance(row, Mapping):
            return False
        return row.get("tradestatus") == 0

    @staticmethod
    def _sum_exchange_stat(
        exchange_stats: Mapping[str, Any],
        exchanges: Sequence[str],
        key: str,
    ) -> int:
        total = 0
        for exchange in exchanges:
            state = exchange_stats.get(exchange)
            if isinstance(state, Mapping):
                total += int(state.get(key) or 0)
        return total

    async def record_a_share_quote_composite_watermark(
        self,
        *,
        target_date: date,
        exchanges: Sequence[str],
        update_results: Mapping[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Persist the successful quote/BaoStock-Sina dependency cutoff."""
        governed_exchanges = sorted(
            {str(value).upper() for value in exchanges} & {"SSE", "SZSE"}
        )
        if not governed_exchanges:
            return None
        exchange_stats = update_results.get("exchange_stats") or {}
        factor_stats = update_results.get("factor_stats") or {}
        failures: List[str] = []
        quote_cutoffs: Dict[str, Optional[date]] = {}
        expected_cutoffs: Dict[str, Optional[date]] = {}
        cutoff_loader = getattr(self.db_ops, "get_previous_trading_day", None)
        for exchange in governed_exchanges:
            if callable(cutoff_loader) and inspect.iscoroutinefunction(cutoff_loader):
                expected_cutoffs[exchange] = coerce_date(
                    await cutoff_loader(exchange, target_date + timedelta(days=1))
                )
            else:
                expected_cutoffs[exchange] = None
        coverage_loader = getattr(
            self.db_ops, "get_latest_stock_quote_dates_by_exchange", None
        )
        persisted_cutoffs: Dict[str, Any] = {}
        if callable(coverage_loader) and inspect.iscoroutinefunction(coverage_loader):
            persisted_cutoffs = await coverage_loader(
                governed_exchanges,
                listed_on_or_before=target_date,
                completed_on_or_before=target_date,
            )
        for exchange in governed_exchanges:
            quote_state = exchange_stats.get(exchange)
            factor_state = factor_stats.get(exchange)
            quote_cutoff = coerce_date(persisted_cutoffs.get(exchange))
            quote_cutoffs[exchange] = quote_cutoff
            if quote_cutoff is None:
                failures.append(f"{exchange}:quote_cutoff_unavailable")
            elif (
                expected_cutoffs.get(exchange) is not None
                and quote_cutoff < expected_cutoffs[exchange]
            ):
                failures.append(f"{exchange}:quote_persisted_coverage_stale")
            if not isinstance(quote_state, Mapping):
                failures.append(f"{exchange}:quote_status_missing")
            elif (
                quote_state.get("calendar_status") == "unknown"
                or quote_state.get("calendar_blockers")
            ):
                failures.append(f"{exchange}:calendar_unknown")
            elif self.quote_exchange_blocks_stock_watermark(quote_state):
                failures.append(f"{exchange}:quote_update_failed")
            if not isinstance(factor_state, Mapping):
                failures.append(f"{exchange}:factor_status_missing")
            elif str(factor_state.get("status") or "success") != "success":
                failures.append(
                    f"{exchange}:factor_{factor_state.get('reason') or 'partial'}"
                )
        status = "success" if not failures else "partial"
        metadata = {
            "exchanges": governed_exchanges,
            "requested_target_date": target_date.isoformat(),
            "quote_cutoff_by_exchange": {
                exchange: cutoff.isoformat() if cutoff is not None else None
                for exchange, cutoff in quote_cutoffs.items()
            },
            "expected_quote_cutoff_by_exchange": {
                exchange: cutoff.isoformat() if cutoff is not None else None
                for exchange, cutoff in expected_cutoffs.items()
            },
            "failure_reasons": failures[:20],
            "quote_failure_count": int(update_results.get("failure_count") or 0),
            "stock_failure_count": self._sum_exchange_stat(
                exchange_stats, governed_exchanges, "stock_failure_count"
            ),
            "index_failure_count": self._sum_exchange_stat(
                exchange_stats, governed_exchanges, "index_failure_count"
            ),
            "factor_stats": {
                exchange: {
                    key: value
                    for key, value in dict(factor_stats.get(exchange) or {}).items()
                    if key
                    in {
                        "status",
                        "synced",
                        "skipped",
                        "failed",
                        "filtered_total",
                        "reason",
                        "diagnostics",
                    }
                }
                for exchange in governed_exchanges
            },
        }
        writer = getattr(self.db_ops, "upsert_operational_watermark", None)
        if not callable(writer) or not inspect.iscoroutinefunction(writer):
            return {
                "status": "unavailable",
                "reason": "watermark_storage_unavailable",
                "attempted_through": target_date.isoformat(),
                "metadata": metadata,
            }
        per_exchange: Dict[str, Any] = {}
        for exchange in governed_exchanges:
            exchange_failures = [
                reason for reason in failures if reason.startswith(f"{exchange}:")
            ]
            per_exchange[exchange] = await writer(
                watermark_name=f"a_share_quote_baostock_sina:{exchange}",
                status="success" if not exchange_failures else "partial",
                attempted_through=quote_cutoffs.get(exchange) or target_date,
                metadata={
                    "exchange": exchange,
                    "failure_reasons": exchange_failures,
                    "quote_stats": dict(exchange_stats.get(exchange) or {}),
                    "factor_stats": dict(factor_stats.get(exchange) or {}),
                },
            )
        aggregate_status = (
            status if set(governed_exchanges) == {"SSE", "SZSE"} else "partial"
        )
        available_cutoffs = [
            cutoff for cutoff in quote_cutoffs.values() if cutoff is not None
        ]
        aggregate_cutoff = (
            min(available_cutoffs)
            if len(available_cutoffs) == len(governed_exchanges)
            else target_date
        )
        aggregate = await writer(
            watermark_name="a_share_quote_baostock_sina",
            status=aggregate_status,
            attempted_through=aggregate_cutoff,
            metadata=metadata,
        )
        return {
            **aggregate,
            "status": aggregate_status,
            "per_exchange": per_exchange,
        }


__all__ = ["QuotePreparationService"]
