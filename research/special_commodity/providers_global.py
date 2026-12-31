"""Global public commodity price providers (FRED, EIA, World Bank, source chains)."""

from __future__ import annotations

import importlib
import io
import math
import os
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.http_transport import tls_config_from_source_config

from .common import (
    _build_observation,
    _hash_payload,
    _normalize_list,
    _redact_exception_text,
    _parse_date,
    _redact_url,
    _request_json_with_retry,
    _request_with_retry,
    resolve_facade_override,
)
from .models import (
    CommodityObservation,
    CommodityPriceProvider,
    CommodityProviderResult,
    CommoditySeries,
)


class FredCommodityProvider:
    """FRED series/observations adapter for commodity benchmarks."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.parser_version = str(self.source_cfg.get("parser_version") or "fred_commodity_provider.v1")

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        api_key_env = str(self.source_cfg.get("api_key_env") or "FRED_API_KEY")
        api_key = os.environ.get(api_key_env)
        if not api_key:
            return CommodityProviderResult(
                blockers=[{"reason": "missing_api_key", "api_key_env": api_key_env, "source_profile": self.source_profile}]
            )
        endpoint = str(
            self.source_cfg.get("endpoint_url")
            or "https://api.stlouisfed.org/fred/series/observations"
        )
        timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        headers = {
            "User-Agent": str(self.source_cfg.get("user_agent") or "QuoteSystem/SpecialCommodityMarketData"),
            "Accept": "application/json,text/plain,*/*",
        }
        tls_config = tls_config_from_source_config(self.source_profile, self.source_cfg)
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        for item in series:
            params: Dict[str, Any] = {
                "series_id": item.source_symbol,
                "api_key": api_key,
                "file_type": "json",
            }
            if start_date:
                params["observation_start"] = start_date
            if end_date:
                params["observation_end"] = end_date
            try:
                response, payload = resolve_facade_override("_request_json_with_retry", _request_json_with_retry)(
                    endpoint,
                    params=params,
                    headers=headers,
                    timeout=timeout,
                    tls_config=tls_config,
                    retry_cfg=self.source_cfg.get("request_retry"),
                    log_context=f"fred_observations:{item.source_symbol}",
                )
            except Exception as exc:
                warnings.append(
                    {
                        "reason": "provider_request_failed",
                        "series_id": item.series_id,
                        "source_symbol": item.source_symbol,
                        "error": _redact_exception_text(str(exc)),
                    }
                )
                continue
            for row in payload.get("observations", []):
                value_raw = row.get("value")
                if value_raw in {None, "", "."}:
                    continue
                try:
                    value = float(value_raw)
                except (TypeError, ValueError):
                    warnings.append(
                        {
                            "reason": "invalid_numeric_value",
                            "series_id": item.series_id,
                            "date": row.get("date"),
                            "value": value_raw,
                        }
                    )
                    continue
                obs_date = str(row.get("date") or "")
                if not obs_date:
                    continue
                observations.append(
                    _build_observation(
                        item=item,
                        source_profile=self.source_profile,
                        source_cfg=self.source_cfg,
                        observation_date=obs_date,
                        value=value,
                        source_url=_redact_url(response.url),
                        source_symbol=item.source_symbol,
                        raw_payload=row,
                        metadata={"realtime_start": row.get("realtime_start"), "realtime_end": row.get("realtime_end")},
                    )
                )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            metadata={"provider": "FRED", "series_requested": len(series), "rows": len(observations)},
        )

class EiaCommodityProvider:
    """EIA Open Data adapter for energy commodity series."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        api_key_env = str(self.source_cfg.get("api_key_env") or "EIA_API_KEY")
        api_key = os.environ.get(api_key_env)
        if not api_key:
            return CommodityProviderResult(
                blockers=[{"reason": "missing_api_key", "api_key_env": api_key_env, "source_profile": self.source_profile}]
            )
        endpoint_template = str(self.source_cfg.get("endpoint_url") or "")
        if not endpoint_template:
            return CommodityProviderResult(
                blockers=[{"reason": "missing_endpoint_url", "source_profile": self.source_profile}]
            )
        timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        headers = {
            "User-Agent": str(self.source_cfg.get("user_agent") or "QuoteSystem/SpecialCommodityMarketData"),
            "Accept": "application/json,text/plain,*/*",
        }
        tls_config = tls_config_from_source_config(self.source_profile, self.source_cfg)
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        for item in series:
            endpoint = endpoint_template.replace("{source_symbol}", item.source_symbol)
            data_field = str(item.metadata.get("eia_data_field") or "value")
            page_size = max(1, min(int(item.metadata.get("eia_page_size") or 5000), 5000))
            base_params: Dict[str, Any] = {
                "api_key": api_key,
                "frequency": str(item.metadata.get("eia_frequency") or item.frequency),
                "data[0]": data_field,
                "sort[0][column]": "period",
                "sort[0][direction]": "asc",
                "length": page_size,
            }
            facets = item.metadata.get("eia_facets") or {}
            if not isinstance(facets, Mapping) or not facets:
                warnings.append(
                    {
                        "reason": "missing_eia_facets",
                        "series_id": item.series_id,
                        "source_symbol": item.source_symbol,
                    }
                )
                continue
            for facet_name, facet_values in facets.items():
                base_params[f"facets[{facet_name}][]"] = _normalize_list(facet_values)
            if start_date:
                base_params["start"] = start_date
            if end_date:
                base_params["end"] = end_date

            offset = 0
            while True:
                params = {**base_params, "offset": offset}
                try:
                    response, payload = resolve_facade_override("_request_json_with_retry", _request_json_with_retry)(
                        endpoint,
                        params=params,
                        headers=headers,
                        timeout=timeout,
                        tls_config=tls_config,
                        retry_cfg=self.source_cfg.get("request_retry"),
                        log_context=f"eia_observations:{item.source_symbol}:offset={offset}",
                    )
                except Exception as exc:
                    warnings.append(
                        {
                            "reason": "provider_request_failed",
                            "series_id": item.series_id,
                            "offset": offset,
                            "error": _redact_exception_text(str(exc)),
                        }
                    )
                    break
                response_payload = payload.get("response") if isinstance(payload, Mapping) else None
                rows = response_payload.get("data") or [] if isinstance(response_payload, Mapping) else []
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    obs_date = str(row.get("period") or row.get("date") or "")[:10]
                    value_raw = row.get(data_field)
                    parsed_date = _parse_date(obs_date)
                    if value_raw in {None, "", "."} or parsed_date is None:
                        continue
                    if start_date and parsed_date < date.fromisoformat(start_date[:10]):
                        continue
                    if end_date and parsed_date > date.fromisoformat(end_date[:10]):
                        continue
                    try:
                        value = float(value_raw)
                    except (TypeError, ValueError):
                        warnings.append(
                            {
                                "reason": "invalid_numeric_value",
                                "series_id": item.series_id,
                                "date": obs_date,
                                "value": value_raw,
                            }
                        )
                        continue
                    observations.append(
                        _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=obs_date,
                            value=value,
                            source_url=_redact_url(response.url),
                            source_symbol=item.source_symbol,
                            raw_payload=row,
                            metadata={"eia_facets": dict(facets), "eia_data_field": data_field},
                        )
                    )
                total = int(response_payload.get("total") or len(rows)) if isinstance(response_payload, Mapping) else len(rows)
                offset += len(rows)
                if not rows or offset >= total:
                    break
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            metadata={"provider": "EIA", "series_requested": len(series), "rows": len(observations)},
        )

class ConfiguredSourceChainProvider:
    """Resolve a canonical series from configured primary and fallback sources."""

    PROVIDERS = {
        "fred": FredCommodityProvider,
        "eia": EiaCommodityProvider,
    }

    def __init__(
        self,
        source_profile: str,
        source_cfg: Mapping[str, Any],
        module_cfg: Mapping[str, Any],
    ):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.module_cfg = dict(module_cfg or {})
        self.parser_version = str(
            self.source_cfg.get("parser_version") or "configured_source_chain.v1"
        )

    def _chain_profiles(self) -> List[str]:
        return [
            str(item.get("source_profile") or "")
            for item in self.source_cfg.get("source_chain", [])
            if isinstance(item, Mapping) and item.get("source_profile")
        ]

    def mapped_series(
        self,
        source_profile: str,
        series: Sequence[CommoditySeries],
    ) -> List[CommoditySeries]:
        mapped: List[CommoditySeries] = []
        for item in series:
            source_map = dict((item.metadata.get("source_chain_sources") or {}).get(source_profile) or {})
            source_symbol = str(source_map.get("source_symbol") or "").strip()
            if not source_symbol:
                continue
            metadata = dict(item.metadata)
            metadata.update(dict(source_map.get("metadata") or {}))
            mapped.append(
                CommoditySeries(
                    series_id=item.series_id,
                    commodity_id=item.commodity_id,
                    venue=str(source_map.get("venue") or item.venue).upper(),
                    source_profile=source_profile,
                    source_symbol=source_symbol,
                    frequency=item.frequency,
                    quote_type=item.quote_type,
                    currency=item.currency,
                    unit=item.unit,
                    active=item.active,
                    metadata=metadata,
                )
            )
        return mapped

    def _resolve_provider(self, source_profile: str) -> Optional[CommodityPriceProvider]:
        source_cfg = dict((self.module_cfg.get("source_profiles") or {}).get(source_profile) or {})
        provider_name = str(source_cfg.get("provider_adapter") or "")
        provider_factory = self.PROVIDERS.get(provider_name)
        if provider_factory is None:
            return None
        return provider_factory(source_profile, source_cfg)

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        profiles = self._chain_profiles()
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        results: Dict[str, CommodityProviderResult] = {}
        rows_by_source: Dict[str, Dict[tuple[str, str], CommodityObservation]] = {}
        for profile in profiles:
            mapped = self.mapped_series(profile, series)
            provider = self._resolve_provider(profile)
            if provider is None or len(mapped) != len(series):
                blockers.append(
                    {
                        "reason": "source_chain_adapter_or_mapping_missing",
                        "source_profile": profile,
                        "mapped_series": len(mapped),
                        "expected_series": len(series),
                    }
                )
                continue
            result = provider.fetch(mapped, start_date=start_date, end_date=end_date)
            results[profile] = result
            warnings.extend(
                [{**item, "chain_source_profile": profile} for item in result.warnings]
            )
            blockers.extend(
                [{**item, "chain_source_profile": profile} for item in result.blockers]
            )
            rows_by_source[profile] = {
                (item.series_id, item.observation_date): item
                for item in result.observations
            }

        selected: List[CommodityObservation] = []
        fallback_filled = 0
        conflicts: List[Dict[str, Any]] = []
        selected_by_source = {profile: 0 for profile in profiles}
        for item in series:
            dates = sorted(
                {
                    observed_date
                    for profile in profiles
                    for series_id, observed_date in rows_by_source.get(profile, {})
                    if series_id == item.series_id
                }
            )
            for observed_date in dates:
                candidates = [
                    (profile, rows_by_source.get(profile, {}).get((item.series_id, observed_date)))
                    for profile in profiles
                ]
                available = [(profile, row) for profile, row in candidates if row is not None]
                if not available:
                    continue
                selected_profile, source_row = available[0]
                assert source_row is not None
                if selected_profile != profiles[0]:
                    fallback_filled += 1
                selected_by_source[selected_profile] += 1
                for comparison_profile, comparison in available[1:]:
                    assert comparison is not None
                    if not math.isclose(source_row.value, comparison.value, rel_tol=0.0, abs_tol=1e-12):
                        conflicts.append(
                            {
                                "series_id": item.series_id,
                                "observation_date": observed_date,
                                "selected_source_profile": selected_profile,
                                "selected_value": source_row.value,
                                "comparison_source_profile": comparison_profile,
                                "comparison_value": comparison.value,
                                "absolute_difference": abs(source_row.value - comparison.value),
                            }
                        )
                metadata = dict(source_row.metadata)
                metadata.update(
                    {
                        "actual_source_profile": selected_profile,
                        "canonical_source_profile": self.source_profile,
                        "source_chain": profiles,
                        "source_role": "primary" if selected_profile == profiles[0] else "fallback",
                        "fallback_reason": None if selected_profile == profiles[0] else "primary_date_missing",
                    }
                )
                selected.append(
                    CommodityObservation(
                        series_id=item.series_id,
                        observation_date=source_row.observation_date,
                        value=source_row.value,
                        currency=source_row.currency,
                        unit=source_row.unit,
                        raw_value=source_row.raw_value,
                        raw_currency=source_row.raw_currency,
                        raw_unit=source_row.raw_unit,
                        source_profile=self.source_profile,
                        source_url=source_row.source_url,
                        quality_flag=source_row.quality_flag,
                        source_symbol=source_row.source_symbol,
                        parser_version=self.parser_version,
                        raw_payload_hash=_hash_payload(
                            {
                                "actual_source_profile": selected_profile,
                                "source_hash": source_row.raw_payload_hash,
                            }
                        ),
                        metadata=metadata,
                    )
                )

        diagnostics = {
            "primary_source_profile": profiles[0] if profiles else "",
            "fallback_source_profiles": profiles[1:],
            "selected_by_source": selected_by_source,
            "fallback_filled_dates": fallback_filled,
            "conflict_count": len(conflicts),
            "conflict_samples": conflicts[:20],
            "max_absolute_difference": max(
                (float(item["absolute_difference"]) for item in conflicts),
                default=0.0,
            ),
        }
        # A failed request is a resolved outcome only when the chain primary
        # failed for that series and fallback profiles actually filled dates
        # without value conflicts; fallback-profile failures and series without
        # any fallback coverage stay warnings.
        notes: List[Dict[str, Any]] = []
        unresolved_warnings: List[Dict[str, Any]] = []
        conflict_series = {str(item.get("series_id")) for item in conflicts}
        selected_series_ids = {row.series_id for row in selected}
        fallback_dates_by_series: Dict[str, int] = {}
        for row in selected:
            if row.metadata.get("source_role") == "fallback":
                fallback_dates_by_series[row.series_id] = (
                    fallback_dates_by_series.get(row.series_id, 0) + 1
                )
        primary_profile = profiles[0] if profiles else ""
        for item in warnings:
            if (
                str(item.get("reason") or "") == "provider_request_failed"
                and str(item.get("chain_source_profile") or "") == primary_profile
                and item.get("series_id") in selected_series_ids
                and fallback_dates_by_series.get(str(item.get("series_id")), 0) > 0
                and str(item.get("series_id")) not in conflict_series
            ):
                notes.append(
                    {
                        **item,
                        "reason": "provider_request_failed_fallback_covered",
                        "fallback_filled_dates": fallback_dates_by_series.get(
                            str(item.get("series_id")), 0
                        ),
                    }
                )
            else:
                unresolved_warnings.append(item)
        warnings = unresolved_warnings
        covered_series = {
            series_id
            for series_id, filled in fallback_dates_by_series.items()
            if filled > 0 and series_id in selected_series_ids and series_id not in conflict_series
        }
        classified_blockers: List[Dict[str, Any]] = []
        for blocker in blockers:
            if (
                str(blocker.get("reason") or "") != "missing_api_key"
                or str(blocker.get("chain_source_profile") or "") != primary_profile
            ):
                classified_blockers.append(blocker)
                continue
            target_ids = (
                [str(blocker.get("series_id"))]
                if blocker.get("series_id")
                else [item.series_id for item in series]
            )
            for series_id in target_ids:
                if series_id in covered_series:
                    notes.append(
                        {
                            "reason": "missing_api_key_fallback_covered",
                            "series_id": series_id,
                            "chain_source_profile": primary_profile,
                            "api_key_env": blocker.get("api_key_env"),
                            "fallback_filled_dates": fallback_dates_by_series.get(series_id, 0),
                        }
                    )
                    continue
                classified_blockers.append(
                    {
                        **blocker,
                        "series_id": series_id,
                        "chain_source_profile": primary_profile,
                    }
                )
        blockers = classified_blockers
        return CommodityProviderResult(
            observations=selected,
            warnings=warnings,
            blockers=blockers,
            notes=notes,
            metadata={
                "provider": "CONFIGURED_SOURCE_CHAIN",
                "series_requested": len(series),
                "rows": len(selected),
                "date_gap_fill": {
                    "enabled": True,
                    "fallback_filled_dates": fallback_filled,
                    "unresolved_dates": 0,
                },
                "quality_diagnostics": {"cross_source": diagnostics},
                "cross_source": diagnostics,
            },
        )

class WorldBankCommodityProvider:
    """World Bank Pink Sheet monthly workbook adapter."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        endpoint = str(self.source_cfg.get("endpoint_url") or "")
        if not endpoint:
            return CommodityProviderResult(
                blockers=[{"reason": "missing_endpoint_url", "source_profile": self.source_profile}]
            )
        timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        headers = {
            "User-Agent": str(self.source_cfg.get("user_agent") or "QuoteSystem/SpecialCommodityMarketData"),
            "Accept": "application/json,text/plain,*/*",
        }
        tls_config = tls_config_from_source_config(self.source_profile, self.source_cfg)
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        try:
            response = resolve_facade_override("_request_with_retry", _request_with_retry)(
                endpoint,
                headers=headers,
                timeout=timeout,
                tls_config=tls_config,
                retry_cfg=self.source_cfg.get("request_retry"),
                log_context="world_bank_monthly_workbook",
            )
            pandas = importlib.import_module("pandas")
            frame = pandas.read_excel(
                io.BytesIO(response.content),
                sheet_name=str(self.source_cfg.get("sheet_name") or "Monthly Prices"),
                header=None,
            )
        except Exception as exc:
            return CommodityProviderResult(
                warnings=[{"reason": "provider_request_failed", "source_profile": self.source_profile, "error": str(exc)}],
                metadata={"provider": "WORLD_BANK", "series_requested": len(series), "rows": 0},
            )

        header_row = None
        expected_columns = {item.source_symbol for item in series}
        for row_index in range(min(len(frame), 20)):
            values = {str(value).strip() for value in frame.iloc[row_index].tolist() if value is not None}
            if values & expected_columns:
                header_row = row_index
                break
        if header_row is None:
            return CommodityProviderResult(
                warnings=[{"reason": "world_bank_header_not_found", "expected_columns": sorted(expected_columns)}],
                metadata={"provider": "WORLD_BANK", "series_requested": len(series), "rows": 0},
            )

        headers_by_index = {
            index: str(value).strip()
            for index, value in enumerate(frame.iloc[header_row].tolist())
            if value is not None and str(value).strip() not in {"", "nan"}
        }
        index_by_header = {value: index for index, value in headers_by_index.items()}
        series_metadata: Dict[str, Dict[str, Any]] = {}
        gap_diagnostics: Dict[str, Any] = {
            "enabled": True,
            "governed_exception_dates": 0,
            "unresolved_dates": 0,
            "by_series": {},
        }
        for item in series:
            column_index = index_by_header.get(item.source_symbol)
            if column_index is None:
                warnings.append(
                    {
                        "reason": "world_bank_series_column_not_found",
                        "series_id": item.series_id,
                        "source_symbol": item.source_symbol,
                    }
                )
                continue
            all_periods: List[str] = []
            requested_periods: List[tuple[str, Any]] = []
            available_from = _parse_date(item.metadata.get("source_available_from"))
            for row_index in range(header_row + 2, len(frame)):
                period = str(frame.iat[row_index, 0] or "").strip()
                value_raw = frame.iat[row_index, column_index]
                if len(period) != 7 or period[4] != "M":
                    continue
                try:
                    period_date = date(int(period[:4]), int(period[5:7]), 1)
                except ValueError:
                    continue
                if available_from and period_date < date(
                    available_from.year, available_from.month, 1
                ):
                    continue
                try:
                    numeric = float(value_raw)
                except (TypeError, ValueError):
                    numeric = None
                if numeric is not None and math.isfinite(numeric):
                    all_periods.append(period)
                if start and period_date < date(start.year, start.month, 1):
                    continue
                if end and period_date > date(end.year, end.month, 1):
                    continue
                requested_periods.append((period_date.isoformat(), value_raw))
            configured_exceptions = {
                str(raw.get("observation_date")): dict(raw)
                for raw in self.source_cfg.get("observation_exceptions", [])
                if isinstance(raw, Mapping)
                and str(raw.get("series_id") or "") == item.series_id
                and raw.get("observation_date")
                and raw.get("reason")
                and raw.get("evidence_url")
            }
            missing_dates: List[str] = []
            governed_dates: List[str] = []
            for observation_date, value_raw in requested_periods:
                try:
                    numeric = float(value_raw)
                except (TypeError, ValueError):
                    numeric = None
                if numeric is not None and math.isfinite(numeric):
                    continue
                if observation_date in configured_exceptions:
                    governed_dates.append(observation_date)
                else:
                    missing_dates.append(observation_date)
            if missing_dates:
                warnings.append(
                    {
                        "reason": "world_bank_unresolved_monthly_values",
                        "series_id": item.series_id,
                        "missing_dates": len(missing_dates),
                        "missing_samples": missing_dates[:20],
                    }
                )
            gap_diagnostics["governed_exception_dates"] += len(governed_dates)
            gap_diagnostics["unresolved_dates"] += len(missing_dates)
            gap_diagnostics["by_series"][item.series_id] = {
                "requested_periods": len(requested_periods),
                "observed_periods": len(requested_periods)
                - len(governed_dates)
                - len(missing_dates),
                "governed_exception_dates": len(governed_dates),
                "governed_exception_samples": governed_dates[:20],
                "unresolved_dates": len(missing_dates),
                "unresolved_samples": missing_dates[:20],
            }
            workbook_unit = str(frame.iat[header_row + 1, column_index] or "").strip()
            series_metadata[item.series_id] = {
                "source_name": item.source_symbol,
                "source_frequency": "monthly",
                "source_unit": workbook_unit,
                "lifecycle_start": (
                    f"{min(all_periods)[:4]}-{min(all_periods)[5:7]}-01"
                    if all_periods
                    else None
                ),
                "lifecycle_end": (
                    f"{max(all_periods)[:4]}-{max(all_periods)[5:7]}-01"
                    if all_periods
                    else None
                ),
            }
            for row_index in range(header_row + 2, len(frame)):
                period_raw = frame.iat[row_index, 0]
                value_raw = frame.iat[row_index, column_index]
                period = str(period_raw or "").strip()
                if len(period) != 7 or period[4] != "M":
                    continue
                try:
                    obs_date = date(int(period[:4]), int(period[5:7]), 1)
                    value = float(value_raw)
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(value):
                    continue
                if start and obs_date < date(start.year, start.month, 1):
                    continue
                if end and obs_date > date(end.year, end.month, 1):
                    continue
                observations.append(
                    _build_observation(
                        item=item,
                        source_profile=self.source_profile,
                        source_cfg=self.source_cfg,
                        observation_date=obs_date.isoformat(),
                        value=value,
                        source_url=_redact_url(response.url),
                        source_symbol=item.source_symbol,
                        raw_payload={"period": period, "value": value_raw},
                        metadata={"workbook_sheet": self.source_cfg.get("sheet_name") or "Monthly Prices"},
                    )
                )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            metadata={
                "provider": "WORLD_BANK",
                "series_requested": len(series),
                "rows": len(observations),
                "series_metadata": series_metadata,
                "evidence_url": _redact_url(response.url),
                "date_gap_fill": gap_diagnostics,
            },
        )
