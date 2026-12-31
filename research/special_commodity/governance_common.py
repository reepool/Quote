"""Shared governance helpers and standard source governance adapters."""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.date_utils import get_shanghai_time
from utils.http_transport import tls_config_from_source_config

from .common import (
    _coerce_bool,
    _hash_payload,
    _normalize_list,
    _research_role,
    _parse_date,
    _redact_exception_text,
    _redact_url,
    _request_json_with_retry,
    resolve_facade_override,
)
from .models import (
    CommodityDateGovernanceResult,
    CommodityMasterGovernanceResult,
    CommodityObservation,
    CommodityPriceProvider,
    CommodityProviderResult,
    CommoditySeries,
)


def _normalized_source_unit(value: str) -> str:
    text = str(value or "").strip().lower()
    text = text.replace("u.s. dollars", "usd").replace("us dollars", "usd")
    text = text.replace("dollars", "usd").replace("dollar", "usd")
    text = text.replace("metric_ton", "mt").replace("metric-ton", "mt")
    for token in ("per", " ", "(", ")"):
        text = text.replace(token, "")
    text = text.replace("$", "usd").replace("metricton", "mt").replace("barrel", "bbl")
    return text

def _source_unit_matches(configured_unit: str, source_unit: str) -> bool:
    configured = _normalized_source_unit(configured_unit)
    source = _normalized_source_unit(source_unit)
    aliases = {
        "usd/bbl": {"usd/bbl", "usdbbl"},
        "usd/mt": {"usd/mt", "usdmt"},
        "cny/ton": {"cny/ton", "cnyton"},
    }
    configured_values = aliases.get(configured, {configured})
    source_values = aliases.get(source, {source})
    return bool(configured_values & source_values)

def _master_governance_record(
    item: CommoditySeries,
    *,
    quality_flag: str,
    source_name: str,
    source_frequency: str,
    source_currency: str,
    source_unit: str,
    lifecycle_start: Optional[str],
    lifecycle_end: Optional[str],
    evidence_url: str,
    evidence_payload: Mapping[str, Any],
    metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return {
        "series_id": item.series_id,
        "commodity_id": item.commodity_id,
        "venue": item.venue,
        "source_profile": item.source_profile,
        "governance_status": "success",
        "quality_flag": quality_flag,
        "source_name": source_name,
        "source_frequency": source_frequency,
        "source_currency": source_currency,
        "source_unit": source_unit,
        "lifecycle_start": lifecycle_start,
        "lifecycle_end": lifecycle_end,
        "evidence_url": _redact_url(evidence_url),
        "evidence_hash": _hash_payload(dict(evidence_payload)),
        "governed_at": resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat(),
        "metadata": metadata or {},
    }

def _blocked_master_governance_record(
    item: CommoditySeries,
    *,
    reason: str,
    evidence_url: str = "",
    metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    payload = {"reason": reason, "series_id": item.series_id, **(metadata or {})}
    return {
        "series_id": item.series_id,
        "commodity_id": item.commodity_id,
        "venue": item.venue,
        "source_profile": item.source_profile,
        "governance_status": "blocked",
        "quality_flag": "unverified",
        "source_name": item.source_symbol,
        "source_frequency": item.frequency,
        "source_currency": item.currency,
        "source_unit": item.unit,
        "lifecycle_start": None,
        "lifecycle_end": None,
        "evidence_url": _redact_url(evidence_url),
        "evidence_hash": _hash_payload(payload),
        "governed_at": resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat(),
        "metadata": payload,
    }

def _reused_master_governance_record(
    prior: Mapping[str, Any],
) -> Dict[str, Any]:
    """Carry forward last verified source evidence across a legal empty window."""
    metadata = dict(prior.get("metadata") or {})
    metadata["evidence_reused_for_empty_window"] = True
    return {
        "series_id": prior["series_id"],
        "commodity_id": prior["commodity_id"],
        "venue": prior["venue"],
        "source_profile": prior["source_profile"],
        "governance_status": "success",
        "quality_flag": prior["quality_flag"],
        "source_name": prior["source_name"],
        "source_frequency": prior["source_frequency"],
        "source_currency": prior["source_currency"],
        "source_unit": prior["source_unit"],
        "lifecycle_start": prior.get("lifecycle_start"),
        "lifecycle_end": prior.get("lifecycle_end"),
        "evidence_url": prior.get("evidence_url") or "",
        "evidence_hash": prior["evidence_hash"],
        "governed_at": prior["governed_at"],
        "metadata": metadata,
    }

def _is_governed_empty_provider_window(result: CommodityProviderResult) -> bool:
    diagnostics = result.metadata.get("date_gap_fill")
    if not isinstance(diagnostics, Mapping):
        return False
    return (
        diagnostics.get("search_expected_periods", diagnostics.get("expected_periods"))
        == 0
        and diagnostics.get("unresolved_dates") == 0
        and diagnostics.get("source_failure_dates", 0) == 0
    )

def _source_freshness_warnings(
    series: Sequence[CommoditySeries],
    observations: Sequence[CommodityObservation],
    *,
    latest_stored: Mapping[str, str],
    source_cfg: Mapping[str, Any],
    end_date: Optional[str],
) -> List[Dict[str, Any]]:
    """Warn from local latest observation age; do not invent missing source dates."""
    raw_days = source_cfg.get("freshness_warning_days")
    if raw_days in (None, ""):
        return []
    try:
        freshness_days = int(raw_days)
    except (TypeError, ValueError):
        return []
    if freshness_days <= 0:
        return []
    end = _parse_date(end_date)
    if end is None:
        return []
    latest_by_series = {
        series_id: value
        for series_id, value in latest_stored.items()
        if _parse_date(value) is not None
    }
    for observation in observations:
        previous = latest_by_series.get(observation.series_id)
        if previous is None or observation.observation_date > previous:
            latest_by_series[observation.series_id] = observation.observation_date
    warnings: List[Dict[str, Any]] = []
    role = _research_role(source_cfg)
    stale_reason = (
        "comparison_source_observation_stale"
        if role == "comparison"
        else "source_observation_stale"
    )
    for item in series:
        latest = latest_by_series.get(item.series_id)
        latest_date = _parse_date(latest)
        if latest_date is None:
            if role == "primary":
                warnings.append(
                    {
                        "reason": "research_primary_series_empty",
                        "series_id": item.series_id,
                        "end_date": end_date,
                        "research_role": role,
                    }
                )
            continue
        age_days = (end - latest_date).days
        if age_days <= freshness_days:
            continue
        warnings.append(
            {
                "reason": stale_reason,
                "series_id": item.series_id,
                "latest_observation_date": latest,
                "end_date": end_date,
                "age_days": age_days,
                "freshness_warning_days": freshness_days,
                "research_role": role or None,
            }
        )
    return warnings

class SourceObservedDateGovernanceAdapter:
    """Build date governance only from source-observed rows."""

    def __init__(self, source_cfg: Mapping[str, Any]):
        self.source_cfg = dict(source_cfg or {})

    def govern_dates(
        self,
        series: Sequence[CommoditySeries],
        observations: Sequence[CommodityObservation],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityDateGovernanceResult:
        rows: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []
        calendar_type = str(self.source_cfg.get("calendar_type") or "source_observed")
        quality_flag = str(
            self.source_cfg.get("calendar_quality_flag")
            or "source_observed_verified"
        )
        observations_by_series: Dict[str, List[CommodityObservation]] = {
            item.series_id: [] for item in series
        }
        first_seen_at = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        for observation in observations:
            observations_by_series.setdefault(observation.series_id, []).append(observation)
        for item in series:
            source_rows = observations_by_series.get(item.series_id, [])
            if not source_rows:
                warnings.append(
                    {
                        "reason": "no_source_observed_dates",
                        "series_id": item.series_id,
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                )
                continue
            seen: set[str] = set()
            for observation in sorted(source_rows, key=lambda value: value.observation_date):
                if observation.observation_date in seen:
                    continue
                seen.add(observation.observation_date)
                rows.append(
                    {
                        "series_id": item.series_id,
                        "observation_date": observation.observation_date,
                        "source_profile": item.source_profile,
                        "frequency": item.frequency,
                        "expected_observation": True,
                        "observed": True,
                        "status": "source_observed",
                        "quality_flag": quality_flag,
                        "observation_period_start": observation.observation_date,
                        "observation_period_end": observation.observation_date,
                        "first_seen_at": first_seen_at,
                        "available_at": first_seen_at,
                        "availability_quality": "local_first_seen_timestamp",
                        "release_status": "available",
                        "evidence_url": observation.source_url,
                        "metadata": {
                            "venue": item.venue,
                            "source_symbol": item.source_symbol,
                            "calendar_type": calendar_type,
                            "evidence_type": "provider_observation",
                            "observation_metadata": observation.metadata,
                        },
                    }
                )
        return CommodityDateGovernanceResult(
            calendar_rows=rows,
            warnings=warnings,
            metadata={
                "calendar_type": calendar_type,
                "source_observed_dates": len(rows),
                "weekday_inference_used": False,
            },
        )

class FredCommodityGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        api_key_env = str(self.source_cfg.get("api_key_env") or "FRED_API_KEY")
        api_key = os.environ.get(api_key_env)
        if not api_key:
            return CommodityMasterGovernanceResult(
                blockers=[{"reason": "missing_api_key", "api_key_env": api_key_env}]
            )
        endpoint = str(
            self.source_cfg.get("metadata_endpoint_url")
            or "https://api.stlouisfed.org/fred/series"
        )
        timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        headers = {"User-Agent": str(self.source_cfg.get("user_agent") or "QuoteSystem/SpecialCommodityMarketData")}
        tls_config = tls_config_from_source_config("fred_master_governance", self.source_cfg)
        records: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        for item in series:
            try:
                response, payload = resolve_facade_override("_request_json_with_retry", _request_json_with_retry)(
                    endpoint,
                    params={"series_id": item.source_symbol, "api_key": api_key, "file_type": "json"},
                    headers=headers,
                    timeout=timeout,
                    tls_config=tls_config,
                    retry_cfg=self.source_cfg.get("request_retry"),
                    log_context=f"fred_master:{item.source_symbol}",
                )
                source_row = (payload.get("seriess") or [])[0]
            except Exception as exc:
                redacted_error = _redact_exception_text(str(exc))
                blockers.append(
                    {"reason": "master_metadata_request_failed", "series_id": item.series_id, "error": redacted_error}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_metadata_request_failed",
                        evidence_url=endpoint,
                        metadata={"error": redacted_error},
                    )
                )
                continue
            source_frequency = str(source_row.get("frequency") or item.frequency).lower()
            source_unit = str(source_row.get("units") or "")
            if source_frequency and source_frequency != item.frequency.lower():
                blockers.append(
                    {
                        "reason": "master_frequency_mismatch",
                        "series_id": item.series_id,
                        "configured": item.frequency,
                        "source": source_frequency,
                    }
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_frequency_mismatch",
                        evidence_url=response.url,
                        metadata={"configured": item.frequency, "source": source_frequency},
                    )
                )
                continue
            if source_unit and not _source_unit_matches(item.unit, source_unit):
                blockers.append(
                    {
                        "reason": "master_unit_mismatch",
                        "series_id": item.series_id,
                        "configured": item.unit,
                        "source": source_unit,
                    }
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_unit_mismatch",
                        evidence_url=response.url,
                        metadata={"configured": item.unit, "source": source_unit},
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="official_master_verified",
                    source_name=str(source_row.get("title") or item.source_symbol),
                    source_frequency=source_frequency or item.frequency,
                    source_currency=item.currency,
                    source_unit=source_unit or item.unit,
                    lifecycle_start=str(source_row.get("observation_start") or "") or None,
                    lifecycle_end=None,
                    evidence_url=response.url,
                    evidence_payload=source_row,
                    metadata={
                        "last_updated": source_row.get("last_updated"),
                        "seasonal_adjustment": source_row.get("seasonal_adjustment"),
                        "notes": source_row.get("notes"),
                    },
                )
            )
        return CommodityMasterGovernanceResult(records=records, warnings=warnings, blockers=blockers)

class EiaCommodityGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        api_key_env = str(self.source_cfg.get("api_key_env") or "EIA_API_KEY")
        api_key = os.environ.get(api_key_env)
        if not api_key:
            return CommodityMasterGovernanceResult(
                blockers=[{"reason": "missing_api_key", "api_key_env": api_key_env}]
            )
        endpoint = str(self.source_cfg.get("endpoint_url") or "")
        timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        headers = {"User-Agent": str(self.source_cfg.get("user_agent") or "QuoteSystem/SpecialCommodityMarketData")}
        tls_config = tls_config_from_source_config("eia_master_governance", self.source_cfg)
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        for item in series:
            facets = item.metadata.get("eia_facets") or {}
            params: Dict[str, Any] = {
                "api_key": api_key,
                "frequency": str(item.metadata.get("eia_frequency") or item.frequency),
                "data[0]": str(item.metadata.get("eia_data_field") or "value"),
                "sort[0][column]": "period",
                "sort[0][direction]": "asc",
                "length": 1,
            }
            for facet_name, facet_values in facets.items():
                params[f"facets[{facet_name}][]"] = _normalize_list(facet_values)
            try:
                response, payload = resolve_facade_override("_request_json_with_retry", _request_json_with_retry)(
                    endpoint,
                    params=params,
                    headers=headers,
                    timeout=timeout,
                    tls_config=tls_config,
                    retry_cfg=self.source_cfg.get("request_retry"),
                    log_context=f"eia_master:{item.source_symbol}",
                )
                response_payload = payload.get("response") or {}
                source_row = (response_payload.get("data") or [])[0]
            except Exception as exc:
                redacted_error = _redact_exception_text(str(exc))
                blockers.append(
                    {"reason": "master_metadata_request_failed", "series_id": item.series_id, "error": redacted_error}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_metadata_request_failed",
                        evidence_url=endpoint,
                        metadata={"error": redacted_error},
                    )
                )
                continue
            source_frequency = str(response_payload.get("frequency") or item.frequency).lower()
            source_unit = str(source_row.get("units") or "")
            if source_frequency != item.frequency.lower():
                blockers.append(
                    {"reason": "master_frequency_mismatch", "series_id": item.series_id, "configured": item.frequency, "source": source_frequency}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_frequency_mismatch",
                        evidence_url=response.url,
                        metadata={"configured": item.frequency, "source": source_frequency},
                    )
                )
                continue
            if source_unit and not _source_unit_matches(item.unit, source_unit):
                blockers.append(
                    {"reason": "master_unit_mismatch", "series_id": item.series_id, "configured": item.unit, "source": source_unit}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_unit_mismatch",
                        evidence_url=response.url,
                        metadata={"configured": item.unit, "source": source_unit},
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="official_master_verified",
                    source_name=str(source_row.get("series-description") or item.source_symbol),
                    source_frequency=source_frequency,
                    source_currency=item.currency,
                    source_unit=source_unit or item.unit,
                    lifecycle_start=str(source_row.get("period") or "") or None,
                    lifecycle_end=None,
                    evidence_url=response.url,
                    evidence_payload={"response": response_payload, "row": source_row},
                    metadata={
                        "facets": dict(facets),
                        "product_name": source_row.get("product-name"),
                        "process_name": source_row.get("process-name"),
                    },
                )
            )
        return CommodityMasterGovernanceResult(records=records, blockers=blockers)

class WorldBankCommodityGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        result = provider.fetch(series, start_date=start_date, end_date=end_date)
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        metadata_by_series = result.metadata.get("series_metadata") or {}
        evidence_url = str(result.metadata.get("evidence_url") or self.source_cfg.get("endpoint_url") or "")
        for item in series:
            source_meta = metadata_by_series.get(item.series_id)
            if not isinstance(source_meta, Mapping):
                blockers.append({"reason": "master_metadata_missing", "series_id": item.series_id})
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_metadata_missing",
                        evidence_url=evidence_url,
                    )
                )
                continue
            source_unit = str(source_meta.get("source_unit") or "")
            if source_unit and not _source_unit_matches(item.unit, source_unit):
                blockers.append(
                    {"reason": "master_unit_mismatch", "series_id": item.series_id, "configured": item.unit, "source": source_unit}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_unit_mismatch",
                        evidence_url=evidence_url,
                        metadata={"configured": item.unit, "source": source_unit},
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="official_dataset_master_verified",
                    source_name=str(source_meta.get("source_name") or item.source_symbol),
                    source_frequency=str(source_meta.get("source_frequency") or item.frequency),
                    source_currency=item.currency,
                    source_unit=source_unit or item.unit,
                    lifecycle_start=source_meta.get("lifecycle_start"),
                    lifecycle_end=source_meta.get("lifecycle_end"),
                    evidence_url=evidence_url,
                    evidence_payload=dict(source_meta),
                    metadata={"workbook_sheet": self.source_cfg.get("sheet_name")},
                )
            )
        return CommodityMasterGovernanceResult(
            records=records,
            blockers=blockers,
            prefetched_result=result,
        )

class PublicWebCommodityGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        for item in series:
            required = ["akshare_function", "date_column", "value_column", "raw_unit", "region_or_spec", "source_url"]
            missing = [key for key in required if not item.metadata.get(key)]
            if missing:
                blockers.append(
                    {"reason": "master_mapping_incomplete", "series_id": item.series_id, "missing_fields": missing}
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="master_mapping_incomplete",
                        metadata={"missing_fields": missing},
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="aggregated_master_partial",
                    source_name=str(item.metadata.get("source_name") or item.source_symbol),
                    source_frequency=item.frequency,
                    source_currency=item.currency,
                    source_unit=str(item.metadata.get("raw_unit") or item.unit),
                    lifecycle_start=None,
                    lifecycle_end=None,
                    evidence_url=str(item.metadata.get("source_url") or ""),
                    evidence_payload={key: item.metadata.get(key) for key in required},
                    metadata={"region_or_spec": item.metadata.get("region_or_spec")},
                )
            )
        if blockers:
            return CommodityMasterGovernanceResult(records=records, blockers=blockers)
        result = provider.fetch(series, start_date=start_date, end_date=end_date)
        for observation in result.observations:
            configured = next((item for item in series if item.series_id == observation.series_id), None)
            source_symbol = str(observation.metadata.get("source_row_symbol") or "")
            if configured and source_symbol and source_symbol.upper() != configured.source_symbol.upper():
                blockers.append(
                    {
                        "reason": "master_source_symbol_mismatch",
                        "series_id": observation.series_id,
                        "configured": configured.source_symbol,
                        "source": source_symbol,
                    }
                )
                for record in records:
                    if record.get("series_id") == observation.series_id:
                        record.update(
                            _blocked_master_governance_record(
                                configured,
                                reason="master_source_symbol_mismatch",
                                evidence_url=str(configured.metadata.get("source_url") or ""),
                                metadata={"configured": configured.source_symbol, "source": source_symbol},
                            )
                        )
        return CommodityMasterGovernanceResult(
            records=records,
            blockers=blockers,
            prefetched_result=result,
        )

class OfficialPublicIndicatorGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    """Govern configured identity plus source-observed dates for public indicators."""

    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        required = (
            "data_kind",
            "source_name",
            "source_url",
            "source_available_from",
            "region_or_spec",
            "publication_date_semantics",
        )
        for item in series:
            missing = [key for key in required if not item.metadata.get(key)]
            if item.metadata.get("data_kind") != "industrial_indicator":
                missing.append("data_kind=industrial_indicator")
            if missing:
                blockers.append(
                    {
                        "reason": "industrial_indicator_master_mapping_incomplete",
                        "series_id": item.series_id,
                        "missing_fields": missing,
                    }
                )
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason="industrial_indicator_master_mapping_incomplete",
                        evidence_url=str(item.metadata.get("source_url") or ""),
                        metadata={"missing_fields": missing},
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag="official_public_indicator_master_verified",
                    source_name=str(item.metadata["source_name"]),
                    source_frequency=item.frequency,
                    source_currency=item.currency,
                    source_unit=item.unit,
                    lifecycle_start=str(item.metadata["source_available_from"]),
                    lifecycle_end=None,
                    evidence_url=str(item.metadata["source_url"]),
                    evidence_payload={key: item.metadata.get(key) for key in required},
                    metadata={
                        "data_kind": "industrial_indicator",
                        "region_or_spec": item.metadata["region_or_spec"],
                        "public_history_mode": item.metadata.get("public_history_mode"),
                    },
                )
            )
        if blockers:
            return CommodityMasterGovernanceResult(records=records, blockers=blockers)
        result = provider.fetch(series, start_date=start_date, end_date=end_date)
        return CommodityMasterGovernanceResult(
            records=records,
            prefetched_result=result,
        )

class AssociationPublicPriceGovernanceAdapter(SourceObservedDateGovernanceAdapter):
    """Govern an association-published price benchmark and its observed periods."""

    master_quality_flag = "association_public_price_master_verified"
    incomplete_reason = "association_public_price_master_mapping_incomplete"

    def govern_master(
        self,
        series: Sequence[CommoditySeries],
        provider: CommodityPriceProvider,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        prior_master_records: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> CommodityMasterGovernanceResult:
        records: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        required = (
            "data_kind",
            "source_name",
            "source_url",
            "source_available_from",
            "region_or_spec",
            "publication_date_semantics",
            "source_period_semantics",
            "price_semantics",
            "reuse_policy",
        )
        for item in series:
            missing = [key for key in required if not item.metadata.get(key)]
            if item.metadata.get("data_kind") != "market_price":
                missing.append("data_kind=market_price")
            if not item.currency:
                missing.append("currency")
            if not item.unit:
                missing.append("unit")
            if missing:
                blocker = {
                    "reason": self.incomplete_reason,
                    "series_id": item.series_id,
                    "missing_fields": missing,
                }
                blockers.append(blocker)
                records.append(
                    _blocked_master_governance_record(
                        item,
                        reason=blocker["reason"],
                        evidence_url=str(item.metadata.get("source_url") or ""),
                        metadata=blocker,
                    )
                )
                continue
            records.append(
                _master_governance_record(
                    item,
                    quality_flag=self.master_quality_flag,
                    source_name=str(item.metadata["source_name"]),
                    source_frequency=item.frequency,
                    source_currency=item.currency,
                    source_unit=item.unit,
                    lifecycle_start=str(item.metadata["source_available_from"]),
                    lifecycle_end=None,
                    evidence_url=str(item.metadata["source_url"]),
                    evidence_payload={key: item.metadata.get(key) for key in required},
                    metadata={
                        "data_kind": "market_price",
                        "region_or_spec": item.metadata["region_or_spec"],
                        "source_period_semantics": item.metadata[
                            "source_period_semantics"
                        ],
                        "price_semantics": item.metadata["price_semantics"],
                        "reuse_policy": item.metadata["reuse_policy"],
                    },
                )
            )
        if blockers:
            return CommodityMasterGovernanceResult(
                records=records, blockers=blockers
            )
        result = provider.fetch(series, start_date=start_date, end_date=end_date)
        return CommodityMasterGovernanceResult(
            records=records,
            prefetched_result=result,
        )

class CompilerPublicPriceGovernanceAdapter(AssociationPublicPriceGovernanceAdapter):
    """Govern a compiler-published price benchmark with compiler provenance labels."""

    master_quality_flag = "compiler_public_price_master_verified"
    incomplete_reason = "compiler_public_price_master_mapping_incomplete"
