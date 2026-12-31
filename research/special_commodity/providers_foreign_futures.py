"""AkShare foreign futures commodity benchmark provider."""

from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .common import (
    _build_observation,
    _coerce_bool,
    _normalize_list,
    _parse_date,
    logger,
)
from .models import CommodityObservation, CommodityProviderResult, CommoditySeries


class AkshareForeignFuturesProvider:
    """Configuration-driven foreign-futures provider with ordered fallback."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})

    @staticmethod
    def _load_akshare(mode: str) -> Any:
        from research.providers.akshare_support import load_akshare

        return load_akshare(mode)

    @staticmethod
    def _ohlc_inconsistency_reason(
        value: float, metadata: Mapping[str, Any]
    ) -> Optional[str]:
        """Return why close/open cannot coexist with the stored intraday range."""
        low = metadata.get("low")
        high = metadata.get("high")
        if low is None or high is None:
            return None
        low = float(low)
        high = float(high)
        if low > high:
            return "low_exceeds_high"
        if value < low or value > high:
            return "close_outside_intraday_range"
        open_price = metadata.get("open")
        if open_price is not None and not low <= float(open_price) <= high:
            return "open_outside_intraday_range"
        return None

    def _ohlc_rescue_rows(
        self,
        akshare: Any,
        candidate: Mapping[str, Any],
        item: "CommoditySeries",
        target_dates: set,
    ) -> tuple[Dict[str, tuple[float, Dict[str, Any], Dict[str, Any]]], Dict[str, Any]]:
        """Fetch one fallback candidate and keep self-consistent OHLC rows only."""
        provider_id = str(candidate.get("provider_id") or "").strip()
        source_symbol = str(
            (item.metadata.get("provider_symbols") or {}).get(provider_id) or ""
        ).strip()
        function_name = str(candidate.get("akshare_function") or "").strip()
        date_column = str(candidate.get("date_column") or "").strip()
        value_column = str(candidate.get("value_column") or "").strip()
        func = getattr(akshare, function_name, None)
        if not provider_id or not source_symbol or func is None:
            return {}, {"provider_id": provider_id, "status": "invalid_mapping"}
        try:
            payload_rows = self._payload_records(func(symbol=source_symbol))
        except Exception as exc:
            return {}, {
                "provider_id": provider_id,
                "source_symbol": source_symbol,
                "status": "request_failed",
                "error": str(exc),
            }
        rescued: Dict[str, tuple[float, Dict[str, Any], Dict[str, Any]]] = {}
        for row in payload_rows:
            observed = _parse_date(str(row.get(date_column) or "")[:10])
            if observed is None or observed.isoformat() not in target_dates:
                continue
            value = self._numeric(row, value_column)
            if value is None:
                continue
            ohlc_meta: Dict[str, Any] = {}
            for target, config_key in (
                ("open", "open_column"),
                ("high", "high_column"),
                ("low", "low_column"),
                ("volume", "volume_column"),
                ("position", "position_column"),
            ):
                numeric = self._numeric(row, str(candidate.get(config_key) or ""))
                if numeric is not None:
                    ohlc_meta[target] = numeric
            if self._ohlc_inconsistency_reason(value, ohlc_meta) is not None:
                continue
            if ohlc_meta.get("low") is None or ohlc_meta.get("high") is None:
                continue
            rescued[observed.isoformat()] = (value, ohlc_meta, row)
        return rescued, {
            "provider_id": provider_id,
            "source_symbol": source_symbol,
            "status": "success",
            "rows": len(payload_rows),
            "rescued_dates": len(rescued),
        }

    @staticmethod
    def _payload_records(payload: Any) -> List[Dict[str, Any]]:
        if hasattr(payload, "to_dict"):
            return [dict(row) for row in payload.to_dict("records")]
        if isinstance(payload, list):
            return [dict(row) for row in payload if isinstance(row, Mapping)]
        return []

    @staticmethod
    def _numeric(row: Mapping[str, Any], column: str) -> Optional[float]:
        if not column:
            return None
        value = row.get(column)
        if value in {None, "", "."}:
            return None
        try:
            numeric = float(value)
            return numeric if math.isfinite(numeric) else None
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _discover_lme_products(akshare: Any) -> List[Dict[str, str]]:
        func = getattr(akshare, "futures_hq_subscribe_exchange_symbol", None)
        if func is None:
            return []
        try:
            rows = AkshareForeignFuturesProvider._payload_records(func())
        except Exception as exc:
            logger.warning(
                "[AkshareForeignFutures] product discovery failed error=%s",
                exc,
            )
            return []
        products: List[Dict[str, str]] = []
        for row in rows:
            name = str(row.get("symbol") or "").strip()
            code = str(row.get("code") or "").strip()
            if name.upper().startswith("LME") and code:
                products.append({"name": name, "code": code})
        return products

    @staticmethod
    def _contract_detail(akshare: Any, function_name: str, source_symbol: str) -> Dict[str, Any]:
        func = getattr(akshare, function_name, None)
        if func is None:
            return {}
        payload = func(symbol=source_symbol)
        rows = AkshareForeignFuturesProvider._payload_records(payload)
        details: Dict[str, str] = {}
        for row in rows:
            values = list(row.values())
            for index in range(0, len(values) - 1, 2):
                key = str(values[index] or "").strip()
                value = str(values[index + 1] or "").strip()
                if key and value and value.lower() != "nan":
                    details[key] = value
        quote_unit = details.get("报价单位", "")
        canonical_unit = ""
        if "美元" in quote_unit and "吨" in quote_unit:
            canonical_unit = "USD/metric_ton"
        multiplier = None
        multiplier_match = re.search(r"每手\s*([0-9.]+)\s*吨", details.get("交易单位", ""))
        if multiplier_match:
            multiplier = float(multiplier_match.group(1))
        tick_size = None
        tick_match = re.search(r"电子盘[：:]\s*([0-9.]+)\s*美元/吨", details.get("最小变动价位", ""))
        if tick_match:
            tick_size = float(tick_match.group(1))
        product_label = details.get("交易品种", "")
        return {
            "fields": details,
            "product_label": product_label,
            "market_data_type": (
                "cfd_proxy_to_lme_3m"
                if "CFD" in product_label.upper() and "并非期货" in product_label
                else "foreign_futures"
            ),
            "source_symbol": details.get("交易代码", ""),
            "exchange_name": details.get("上市交易所", ""),
            "source_unit": quote_unit,
            "canonical_unit": canonical_unit,
            "contract_multiplier": multiplier,
            "tick_size": tick_size,
            "prompt_description": details.get("合约交割月份", ""),
            "trading_hours": details.get("交易时间", ""),
        }

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        chain = [
            dict(item)
            for item in self.source_cfg.get("provider_chain", [])
            if isinstance(item, Mapping)
        ]
        if not chain:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "missing_foreign_futures_provider_chain",
                        "source_profile": self.source_profile,
                    }
                ]
            )
        try:
            akshare = self._load_akshare(str(self.source_cfg.get("akshare_mode") or "direct"))
        except Exception as exc:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "akshare_unavailable",
                        "source_profile": self.source_profile,
                        "error": str(exc),
                    }
                ]
            )

        start = _parse_date(start_date)
        end = _parse_date(end_date)
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        notes: List[Dict[str, Any]] = []
        series_metadata: Dict[str, Dict[str, Any]] = {}
        attempts_by_series: Dict[str, List[Dict[str, Any]]] = {}
        available_lme_products = self._discover_lme_products(akshare)
        detail_function = str(self.source_cfg.get("detail_function") or "").strip()

        for item in series:
            provider_symbols = dict(item.metadata.get("provider_symbols") or {})
            primary_symbol = str(provider_symbols.get("sina") or item.source_symbol)
            contract_detail: Dict[str, Any] = {}
            contract_detail_error = ""
            try:
                contract_detail = self._contract_detail(
                    akshare,
                    detail_function,
                    primary_symbol,
                )
            except Exception as exc:
                contract_detail_error = str(exc)
                logger.warning(
                    "[AkshareForeignFutures] contract detail failed series=%s symbol=%s error=%s",
                    item.series_id,
                    primary_symbol,
                    exc,
                )
            attempts: List[Dict[str, Any]] = []
            selected: Optional[Dict[str, Any]] = None
            selected_rows: List[Dict[str, Any]] = []
            selected_valid_rows: List[tuple[date, float, Dict[str, Any]]] = []

            for candidate_index, candidate in enumerate(chain):
                provider_id = str(candidate.get("provider_id") or "").strip()
                function_name = str(candidate.get("akshare_function") or "").strip()
                source_symbol = str(provider_symbols.get(provider_id) or "").strip()
                if not source_symbol and candidate_index == 0:
                    source_symbol = item.source_symbol
                date_column = str(candidate.get("date_column") or "").strip()
                value_column = str(candidate.get("value_column") or "").strip()
                func = getattr(akshare, function_name, None)
                if not provider_id or not function_name or not source_symbol or func is None:
                    attempts.append(
                        {
                            "provider_id": provider_id,
                            "status": "invalid_mapping",
                            "function": function_name,
                            "source_symbol": source_symbol,
                        }
                    )
                    continue
                try:
                    payload = func(symbol=source_symbol)
                    rows = self._payload_records(payload)
                except Exception as exc:
                    attempts.append(
                        {
                            "provider_id": provider_id,
                            "status": "request_failed",
                            "source_symbol": source_symbol,
                            "error": str(exc),
                        }
                    )
                    logger.warning(
                        "[AkshareForeignFutures] source failed series=%s provider=%s symbol=%s error=%s",
                        item.series_id,
                        provider_id,
                        source_symbol,
                        exc,
                    )
                    continue
                if not rows:
                    attempts.append(
                        {
                            "provider_id": provider_id,
                            "status": "empty_payload",
                            "source_symbol": source_symbol,
                        }
                    )
                    continue
                available_columns = {
                    str(key)
                    for row in rows
                    for key in row.keys()
                }
                missing_columns = [
                    column
                    for column in (date_column, value_column)
                    if not column or column not in available_columns
                ]
                if missing_columns:
                    attempts.append(
                        {
                            "provider_id": provider_id,
                            "status": "required_columns_missing",
                            "source_symbol": source_symbol,
                            "missing_columns": missing_columns,
                            "available_columns": sorted(available_columns),
                        }
                    )
                    continue
                valid_rows: List[tuple[date, float, Dict[str, Any]]] = []
                for row in rows:
                    observed = _parse_date(str(row.get(date_column) or "")[:10])
                    value = self._numeric(row, value_column)
                    if observed is None or value is None:
                        continue
                    valid_rows.append((observed, value, row))
                if not valid_rows:
                    attempts.append(
                        {
                            "provider_id": provider_id,
                            "status": "no_valid_rows",
                            "source_symbol": source_symbol,
                        }
                    )
                    continue
                attempts.append(
                    {
                        "provider_id": provider_id,
                        "status": "success",
                        "source_symbol": source_symbol,
                        "rows": len(valid_rows),
                    }
                )
                selected = {**candidate, "candidate_index": candidate_index, "source_symbol": source_symbol}
                selected_rows = rows
                selected_valid_rows = valid_rows
                break

            attempts_by_series[item.series_id] = attempts
            if selected is None:
                blockers.append(
                    {
                        "reason": "all_foreign_futures_providers_failed",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "attempts": attempts,
                    }
                )
                continue

            provider_id = str(selected.get("provider_id") or "")
            actual_source_profile = str(
                selected.get("actual_source_profile") or provider_id
            )
            source_symbol = str(selected["source_symbol"])
            source_url = str(selected.get("source_url") or f"akshare://{selected.get('akshare_function')}")
            lifecycle_start = min(row[0] for row in selected_valid_rows).isoformat()
            lifecycle_end = max(row[0] for row in selected_valid_rows).isoformat()
            name_column = str(selected.get("name_column") or "")
            source_name = str(item.metadata.get("source_name") or item.source_symbol)
            if name_column:
                source_names = [
                    str(row.get(name_column) or "").strip()
                    for row in selected_rows
                    if str(row.get(name_column) or "").strip()
                ]
                if source_names:
                    source_name = source_names[0]
            series_metadata[item.series_id] = {
                "source_name": source_name,
                "source_frequency": item.frequency,
                "source_currency": item.currency,
                "source_unit": item.unit,
                "lifecycle_start": lifecycle_start,
                "lifecycle_end": lifecycle_end,
                "selected_provider": provider_id,
                "actual_source_profile": actual_source_profile,
                "source_symbol": source_symbol,
                "source_url": source_url,
                "payload_columns": sorted(
                    {str(key) for row in selected_rows for key in row.keys()}
                ),
                "contract_detail": contract_detail,
                "contract_detail_error": contract_detail_error,
            }
            if int(selected.get("candidate_index") or 0) > 0:
                # The fallback provider returned the full series window, so this is a
                # resolved outcome, not an alert: unresolved gaps emit their own
                # `foreign_futures_date_gaps_unresolved` warning below.
                notes.append(
                    {
                        "reason": "primary_provider_failed_fallback_used",
                        "series_id": item.series_id,
                        "selected_provider": provider_id,
                        "source_symbol": source_symbol,
                        "attempts": attempts,
                    }
                )

            before = len(observations)
            for observed, value, row in selected_valid_rows:
                if start and observed < start:
                    continue
                if end and observed > end:
                    continue
                metadata = {
                    "actual_source_profile": actual_source_profile,
                    "selected_provider": provider_id,
                    "provider_attempts": attempts,
                    "underlying_exchange": item.metadata.get("underlying_exchange"),
                    "prompt_tenor": item.metadata.get("prompt_tenor"),
                    "market_data_type": contract_detail.get("market_data_type"),
                    "contract_multiplier": contract_detail.get("contract_multiplier"),
                    "tick_size": contract_detail.get("tick_size"),
                }
                for target, config_key in (
                    ("open", "open_column"),
                    ("high", "high_column"),
                    ("low", "low_column"),
                    ("volume", "volume_column"),
                    ("position", "position_column"),
                ):
                    numeric = self._numeric(row, str(selected.get(config_key) or ""))
                    if numeric is not None:
                        metadata[target] = numeric
                observations.append(
                    _build_observation(
                        item=item,
                        source_profile=self.source_profile,
                        source_cfg=self.source_cfg,
                        observation_date=observed.isoformat(),
                        value=value,
                        source_url=source_url,
                        source_symbol=source_symbol,
                        raw_payload=row,
                        metadata=metadata,
                    )
                )
            if len(observations) == before:
                warnings.append(
                    {
                        "reason": "no_source_observed_dates",
                        "series_id": item.series_id,
                        "selected_provider": provider_id,
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                )
            logger.info(
                "[AkshareForeignFutures] series done series=%s provider=%s symbol=%s fallback=%s coverage=%s..%s requested_rows=%s",
                item.series_id,
                provider_id,
                source_symbol,
                int(selected.get("candidate_index") or 0) > 0,
                lifecycle_start,
                lifecycle_end,
                len(observations) - before,
            )

        gap_fill_diagnostics: Dict[str, Any] = {
            "enabled": False,
            "reference_dates": 0,
            "affected_series": 0,
            "fallback_requests": 0,
            "primary_gap_dates": 0,
            "fallback_filled_dates": 0,
            "governed_exception_dates": 0,
            "unresolved_dates": 0,
            "by_series": {},
        }
        gap_cfg = dict(self.source_cfg.get("date_gap_fill") or {})
        if _coerce_bool(gap_cfg.get("enabled"), False) and len(chain) > 1:
            gap_fill_diagnostics["enabled"] = True
            minimum_peers = max(1, int(gap_cfg.get("minimum_peer_series") or 2))
            max_requests = max(0, int(gap_cfg.get("max_series_requests_per_run") or len(series)))
            fallback_provider_id = str(gap_cfg.get("fallback_provider_id") or chain[1].get("provider_id") or "")
            fallback_cfg = next(
                (candidate for candidate in chain if candidate.get("provider_id") == fallback_provider_id),
                None,
            )
            observations_by_series: Dict[str, List[CommodityObservation]] = {}
            date_peer_counts: Dict[str, int] = {}
            for observation in observations:
                observations_by_series.setdefault(observation.series_id, []).append(observation)
            for rows in observations_by_series.values():
                for observed_date in {row.observation_date for row in rows}:
                    date_peer_counts[observed_date] = date_peer_counts.get(observed_date, 0) + 1
            reference_dates = {
                observed_date
                for observed_date, peer_count in date_peer_counts.items()
                if peer_count >= minimum_peers
            }
            gap_fill_diagnostics["reference_dates"] = len(reference_dates)
            primary_provider_id = str(chain[0].get("provider_id") or "")
            item_by_series = {item.series_id: item for item in series}
            exception_rows = [
                dict(item)
                for item in gap_cfg.get("observation_exceptions", [])
                if isinstance(item, Mapping)
            ]

            for series_id, item in item_by_series.items():
                source_meta = series_metadata.get(series_id) or {}
                if source_meta.get("selected_provider") != primary_provider_id:
                    continue
                primary_dates = {
                    row.observation_date for row in observations_by_series.get(series_id, [])
                }
                gap_dates = sorted(reference_dates - primary_dates)
                if not gap_dates:
                    continue
                governed_exceptions: List[str] = []
                for observed_date in gap_dates:
                    parsed = _parse_date(observed_date)
                    for exception in exception_rows:
                        if str(exception.get("series_id") or "") != series_id:
                            continue
                        exception_start = _parse_date(exception.get("start_date"))
                        exception_end = _parse_date(exception.get("end_date"))
                        if parsed and exception_start and exception_end and exception_start <= parsed <= exception_end:
                            governed_exceptions.append(observed_date)
                            break
                probe_dates = sorted(set(gap_dates) - set(governed_exceptions))
                series_diag: Dict[str, Any] = {
                    "primary_gap_dates": len(gap_dates),
                    "governed_exception_dates": len(governed_exceptions),
                    "fallback_filled_dates": 0,
                    "unresolved_dates": 0,
                    "fallback_requested": False,
                }
                gap_fill_diagnostics["affected_series"] += 1
                gap_fill_diagnostics["primary_gap_dates"] += len(gap_dates)
                gap_fill_diagnostics["governed_exception_dates"] += len(governed_exceptions)
                if not probe_dates:
                    gap_fill_diagnostics["by_series"][series_id] = series_diag
                    continue
                if fallback_cfg is None or gap_fill_diagnostics["fallback_requests"] >= max_requests:
                    series_diag["unresolved_dates"] = len(probe_dates)
                    gap_fill_diagnostics["unresolved_dates"] += len(probe_dates)
                    warnings.append(
                        {
                            "reason": "foreign_futures_date_gaps_unresolved",
                            "series_id": series_id,
                            "dates": probe_dates[:20],
                            "fallback_reason": "missing_or_exhausted_fallback_request_budget",
                        }
                    )
                    gap_fill_diagnostics["by_series"][series_id] = series_diag
                    continue

                provider_symbols = dict(item.metadata.get("provider_symbols") or {})
                fallback_symbol = str(provider_symbols.get(fallback_provider_id) or "").strip()
                function_name = str(fallback_cfg.get("akshare_function") or "").strip()
                date_column = str(fallback_cfg.get("date_column") or "").strip()
                value_column = str(fallback_cfg.get("value_column") or "").strip()
                func = getattr(akshare, function_name, None)
                gap_fill_diagnostics["fallback_requests"] += 1
                series_diag["fallback_requested"] = True
                fallback_rows: List[Dict[str, Any]] = []
                fallback_error = ""
                try:
                    if not fallback_symbol or func is None:
                        raise ValueError("invalid date-gap fallback mapping")
                    fallback_rows = self._payload_records(func(symbol=fallback_symbol))
                except Exception as exc:
                    fallback_error = str(exc)
                fallback_by_date: Dict[str, tuple[float, Dict[str, Any]]] = {}
                for row in fallback_rows:
                    observed = _parse_date(str(row.get(date_column) or "")[:10])
                    value = self._numeric(row, value_column)
                    if observed is not None and value is not None:
                        fallback_by_date[observed.isoformat()] = (value, row)
                filled_dates: List[str] = []
                actual_source_profile = str(
                    fallback_cfg.get("actual_source_profile") or fallback_provider_id
                )
                source_url = str(
                    fallback_cfg.get("source_url")
                    or f"akshare://{fallback_cfg.get('akshare_function')}"
                )
                contract_detail = dict(source_meta.get("contract_detail") or {})
                for observed_date in probe_dates:
                    fallback_value_row = fallback_by_date.get(observed_date)
                    if fallback_value_row is None:
                        continue
                    value, row = fallback_value_row
                    metadata = {
                        "actual_source_profile": actual_source_profile,
                        "selected_provider": fallback_provider_id,
                        "fallback_reason": "primary_date_missing",
                        "primary_source_profile": source_meta.get("actual_source_profile"),
                        "primary_source_symbol": source_meta.get("source_symbol"),
                        "underlying_exchange": item.metadata.get("underlying_exchange"),
                        "prompt_tenor": item.metadata.get("prompt_tenor"),
                        "market_data_type": contract_detail.get("market_data_type"),
                        "contract_multiplier": contract_detail.get("contract_multiplier"),
                        "tick_size": contract_detail.get("tick_size"),
                    }
                    for target, config_key in (
                        ("open", "open_column"),
                        ("high", "high_column"),
                        ("low", "low_column"),
                        ("volume", "volume_column"),
                        ("position", "position_column"),
                    ):
                        numeric = self._numeric(row, str(fallback_cfg.get(config_key) or ""))
                        if numeric is not None:
                            metadata[target] = numeric
                    observations.append(
                        _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=observed_date,
                            value=value,
                            source_url=source_url,
                            source_symbol=fallback_symbol,
                            raw_payload=row,
                            metadata=metadata,
                        )
                    )
                    filled_dates.append(observed_date)
                unresolved_dates = sorted(set(probe_dates) - set(filled_dates))
                series_diag["fallback_filled_dates"] = len(filled_dates)
                series_diag["unresolved_dates"] = len(unresolved_dates)
                gap_fill_diagnostics["fallback_filled_dates"] += len(filled_dates)
                gap_fill_diagnostics["unresolved_dates"] += len(unresolved_dates)
                attempts_by_series.setdefault(series_id, []).append(
                    {
                        "provider_id": fallback_provider_id,
                        "status": "date_gap_fill",
                        "source_symbol": fallback_symbol,
                        "requested_dates": len(probe_dates),
                        "filled_dates": len(filled_dates),
                        "unresolved_dates": len(unresolved_dates),
                        "error": fallback_error,
                    }
                )
                if unresolved_dates:
                    warnings.append(
                        {
                            "reason": "foreign_futures_date_gaps_unresolved",
                            "series_id": series_id,
                            "dates": unresolved_dates[:20],
                            "fallback_error": fallback_error,
                        }
                    )
                gap_fill_diagnostics["by_series"][series_id] = series_diag
                logger.info(
                    "[AkshareForeignFutures] date-gap audit series=%s primary_gaps=%s exceptions=%s fallback_filled=%s unresolved=%s",
                    series_id,
                    len(gap_dates),
                    len(governed_exceptions),
                    len(filled_dates),
                    len(unresolved_dates),
                )

        ohlc_diagnostics: Dict[str, Any] = {
            "close_outside_range": 0,
            "by_series": {},
            "fallback_substituted": 0,
            "fallback_substituted_by_series": {},
        }
        inconsistent_indexes_by_series: Dict[str, List[int]] = {}
        for index, observation in enumerate(observations):
            reason = self._ohlc_inconsistency_reason(
                observation.value, observation.metadata
            )
            if reason is None:
                continue
            observation.metadata["ohlc_consistency"] = reason
            inconsistent_indexes_by_series.setdefault(observation.series_id, []).append(
                index
            )
        if inconsistent_indexes_by_series:
            item_by_series = {item.series_id: item for item in series}
            for series_id, indexes in inconsistent_indexes_by_series.items():
                item = item_by_series.get(series_id)
                if item is None:
                    continue
                source_meta = series_metadata.get(series_id) or {}
                selected_provider = str(source_meta.get("selected_provider") or "")
                contract_detail = dict(source_meta.get("contract_detail") or {})
                remaining = list(indexes)
                rescue_attempts: List[Dict[str, Any]] = []
                substituted: List[Dict[str, Any]] = []
                for candidate in chain:
                    if not remaining:
                        break
                    candidate_provider = str(candidate.get("provider_id") or "").strip()
                    if not candidate_provider or candidate_provider == selected_provider:
                        continue
                    target_dates = {observations[i].observation_date for i in remaining}
                    rescued, attempt = self._ohlc_rescue_rows(
                        akshare, candidate, item, target_dates
                    )
                    rescue_attempts.append(attempt)
                    if not rescued:
                        continue
                    still_remaining: List[int] = []
                    for i in remaining:
                        observation = observations[i]
                        rescue_row = rescued.get(observation.observation_date)
                        if rescue_row is None:
                            still_remaining.append(i)
                            continue
                        value, ohlc_meta, row = rescue_row
                        metadata = {
                            "actual_source_profile": str(
                                candidate.get("actual_source_profile")
                                or candidate_provider
                            ),
                            "selected_provider": candidate_provider,
                            "ohlc_consistency": "primary_inconsistent_fallback_substituted",
                            "ohlc_inconsistent_primary": {
                                "selected_provider": observation.metadata.get(
                                    "selected_provider"
                                ),
                                "reason": observation.metadata.get("ohlc_consistency"),
                                "value": observation.value,
                                "open": observation.metadata.get("open"),
                                "high": observation.metadata.get("high"),
                                "low": observation.metadata.get("low"),
                            },
                            "provider_attempts": rescue_attempts,
                            "underlying_exchange": item.metadata.get("underlying_exchange"),
                            "prompt_tenor": item.metadata.get("prompt_tenor"),
                            "market_data_type": contract_detail.get("market_data_type"),
                            "contract_multiplier": contract_detail.get("contract_multiplier"),
                            "tick_size": contract_detail.get("tick_size"),
                            **ohlc_meta,
                        }
                        observations[i] = _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=observation.observation_date,
                            value=value,
                            source_url=str(
                                candidate.get("source_url")
                                or f"akshare://{candidate.get('akshare_function')}"
                            ),
                            source_symbol=str(
                                (item.metadata.get("provider_symbols") or {})
                                .get(candidate_provider)
                                or candidate_provider
                            ),
                            raw_payload=row,
                            metadata=metadata,
                        )
                        substituted.append(
                            {
                                "observation_date": observation.observation_date,
                                "provider_id": candidate_provider,
                                "value": value,
                            }
                        )
                    remaining = still_remaining
                if substituted:
                    ohlc_diagnostics["fallback_substituted"] += len(substituted)
                    by_series = ohlc_diagnostics["fallback_substituted_by_series"]
                    by_series[series_id] = by_series.get(series_id, 0) + len(substituted)
                    notes.append(
                        {
                            "reason": "ohlc_inconsistent_fallback_substituted",
                            "series_id": series_id,
                            "primary_provider": selected_provider,
                            "selected_provider": substituted[0]["provider_id"],
                            "selected_providers": sorted(
                                {entry["provider_id"] for entry in substituted}
                            ),
                            "dates": sorted(
                                {entry["observation_date"] for entry in substituted}
                            )[:20],
                            "substituted": len(substituted),
                        }
                    )
                if remaining:
                    ohlc_diagnostics["close_outside_range"] += len(remaining)
                    by_series = ohlc_diagnostics["by_series"]
                    by_series[series_id] = by_series.get(series_id, 0) + len(remaining)
                    warnings.append(
                        {
                            "reason": "ohlc_inconsistent_all_sources",
                            "series_id": series_id,
                            "dates": sorted(
                                {observations[i].observation_date for i in remaining}
                            )[:20],
                            "inconsistencies": [
                                {
                                    "observation_date": observations[i].observation_date,
                                    "reason": observations[i].metadata.get(
                                        "ohlc_consistency"
                                    ),
                                    "value": observations[i].value,
                                    "open": observations[i].metadata.get("open"),
                                    "high": observations[i].metadata.get("high"),
                                    "low": observations[i].metadata.get("low"),
                                }
                                for i in remaining[:20]
                            ],
                            "fallback_attempts": rescue_attempts,
                        }
                    )

        configured_primary_codes = set(
            _normalize_list(self.source_cfg.get("known_primary_symbols"), upper=True)
        )
        if not configured_primary_codes:
            configured_primary_codes = {
                str((item.metadata.get("provider_symbols") or {}).get("sina") or item.source_symbol).upper()
                for item in series
            }
        unmapped_products = [
            product
            for product in available_lme_products
            if product["code"].upper() not in configured_primary_codes
        ]
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            notes=notes,
            metadata={
                "provider": "AKSHARE_FOREIGN_FUTURES",
                "series_requested": len(series),
                "rows": len(observations),
                "series_metadata": series_metadata,
                "attempts_by_series": attempts_by_series,
                "available_lme_products": available_lme_products,
                "unmapped_lme_products": unmapped_products,
                "date_gap_fill": gap_fill_diagnostics,
                "quality_diagnostics": {"ohlc": ohlc_diagnostics},
            },
        )
