"""Domestic spot and shipping index providers (AkShare 100ppi, SSE CBCFI)."""

from __future__ import annotations

import importlib
import io
from contextlib import contextmanager
import re
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.http_transport import tls_config_from_source_config

from .common import (
    _build_observation,
    _call_with_progress_logging,
    _observation_quality_diagnostics,
    _parse_date,
    _redact_url,
    _request_with_retry,
    logger,
    resolve_facade_override,
)
from .models import CommodityObservation, CommodityProviderResult, CommoditySeries


_100PPI_HEADER_NAMES = {
    "商品",
    "价格",
    "上海期货交易所",
    "郑州商品交易所",
    "大连商品交易所",
    "广州期货交易所",
    "暂无数据",
}

def _100ppi_row_name(value: Any) -> str:
    """Return the Chinese product name AkShare uses to map a 100ppi row."""
    text = str(value or "")
    news = "".join(re.findall(r"[\u4e00-\u9fa5]", text))
    return news or text.strip()

def _filter_unmapped_100ppi_rows(
    frame: Any,
    *,
    extra_names: Mapping[str, str],
    resolve_known,
    skipped: set[str],
) -> Any:
    """Drop product rows whose Chinese name has no symbol mapping."""
    if frame is None or len(getattr(frame, "columns", [])) == 0:
        return frame
    keep: List[bool] = []
    for raw in frame.iloc[:, 0].tolist():
        name = _100ppi_row_name(raw)
        if name in _100PPI_HEADER_NAMES or not name or name in extra_names:
            keep.append(True)
            continue
        try:
            resolve_known(name)
        except ValueError:
            skipped.add(name)
            keep.append(False)
            continue
        keep.append(True)
    return frame.loc[keep].reset_index(drop=True)

@contextmanager
def _patched_100ppi_symbol_map(
    extra_names: Mapping[str, str],
    skipped: set[str],
) -> Generator[None, None, None]:
    """Map configured Chinese names and skip the rest before AkShare parses a page."""
    import akshare.futures.futures_basis as basis

    original_map = basis.chinese_to_english
    original_check = basis._check_information
    extras = {str(name): str(symbol).upper() for name, symbol in extra_names.items() if name}

    def mapped(name: str) -> str:
        if name in extras:
            return extras[name]
        return original_map(name)

    def check(df_data: Any, day: Any) -> Any:
        basis.chinese_to_english = mapped
        try:
            return original_check(
                _filter_unmapped_100ppi_rows(
                    df_data,
                    extra_names=extras,
                    resolve_known=original_map,
                    skipped=skipped,
                ),
                day,
            )
        finally:
            basis.chinese_to_english = original_map

    basis.chinese_to_english = mapped
    basis._check_information = check
    try:
        yield
    finally:
        basis.chinese_to_english = original_map
        basis._check_information = original_check

class AkshareCommoditySpotProvider:
    """Gateable adapter for 100ppi public-web commodity spot data.

    This provider intentionally requires explicit per-series mapping metadata before
    it fetches data. It prevents ambiguous public-web rows from being silently
    treated as official or comparable inputs.
    """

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
        blockers: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []
        observations: List[CommodityObservation] = []
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        extra_names = {
            str(item.metadata.get("source_name_zh") or "").strip(): str(item.source_symbol or "").strip().upper()
            for item in series
            if str(item.metadata.get("source_name_zh") or "").strip() and item.source_symbol
        }
        skipped_names: set[str] = set()
        for item in series:
            function_name = str(item.metadata.get("akshare_function") or "").strip()
            direct_url = str(item.metadata.get("direct_url") or "").strip()
            if not function_name and not direct_url:
                blockers.append(
                    {
                        "reason": "missing_100ppi_series_mapping",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "required_metadata": ["akshare_function or direct_url", "raw_unit", "region_or_spec"],
                    }
                )
                continue
            if not function_name:
                blockers.append(
                    {
                        "reason": "direct_100ppi_parser_not_configured",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "direct_url": _redact_url(direct_url),
                    }
                )
                continue
            try:
                akshare = importlib.import_module("akshare")
            except Exception as exc:
                blockers.append(
                    {
                        "reason": "akshare_unavailable",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "error": str(exc),
                    }
                )
                continue
            func = getattr(akshare, function_name, None)
            if func is None:
                blockers.append(
                    {
                        "reason": "akshare_function_not_found",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "akshare_function": function_name,
                    }
                )
                continue
            kwargs = dict(item.metadata.get("akshare_kwargs") or {})
            date_format = str(item.metadata.get("akshare_date_format") or "compact")
            start_argument = str(item.metadata.get("akshare_start_argument") or "").strip()
            end_argument = str(item.metadata.get("akshare_end_argument") or "").strip()

            def _format_argument(value: Optional[str]) -> Optional[str]:
                parsed = _parse_date(value)
                if parsed is None:
                    return None
                return parsed.strftime("%Y%m%d") if date_format == "compact" else parsed.isoformat()

            if start_argument and start_date:
                kwargs[start_argument] = _format_argument(start_date)
            if end_argument and end_date:
                kwargs[end_argument] = _format_argument(end_date)

            def _load_payload() -> Any:
                return _call_with_progress_logging(
                    func,
                    kwargs=kwargs,
                    log_context=(
                        f"source={self.source_profile} series={item.series_id} "
                        f"start={start_date} end={end_date}"
                    ),
                    interval_seconds=float(
                        item.metadata.get("progress_log_interval_seconds")
                        or self.source_cfg.get("progress_log_interval_seconds")
                        or 60
                    ),
                )

            try:
                if function_name in {"futures_spot_price", "futures_spot_price_daily"}:
                    with _patched_100ppi_symbol_map(extra_names, skipped_names):
                        payload = _load_payload()
                else:
                    payload = _load_payload()
            except Exception as exc:
                warnings.append(
                    {
                        "reason": "provider_request_failed",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "akshare_function": function_name,
                        "error": str(exc),
                    }
                )
                continue
            if hasattr(payload, "to_dict"):
                rows = payload.to_dict("records")
            elif isinstance(payload, list):
                rows = payload
            else:
                rows = []
            date_column = str(item.metadata.get("date_column") or item.metadata.get("observation_date_column") or "date")
            value_column = str(item.metadata.get("value_column") or "value")
            raw_unit = str(item.metadata.get("raw_unit") or item.unit)
            try:
                provider_value_multiplier_from_raw = float(
                    item.metadata.get("provider_value_multiplier_from_raw") or 1.0
                )
            except (TypeError, ValueError):
                provider_value_multiplier_from_raw = 0.0
            if provider_value_multiplier_from_raw <= 0:
                blockers.append(
                    {
                        "reason": "invalid_provider_value_multiplier_from_raw",
                        "series_id": item.series_id,
                        "value": item.metadata.get("provider_value_multiplier_from_raw"),
                    }
                )
                continue
            source_url = direct_url or str(item.metadata.get("source_url") or f"akshare://{function_name}")
            if not rows:
                warnings.append(
                    {
                        "reason": "empty_provider_payload",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                )
                continue
            available_columns = {str(key) for row in rows if isinstance(row, Mapping) for key in row.keys()}
            missing_columns = [column for column in (date_column, value_column) if column not in available_columns]
            if missing_columns:
                warnings.append(
                    {
                        "reason": "provider_columns_missing",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "missing_columns": missing_columns,
                        "available_columns": sorted(available_columns),
                    }
                )
                continue
            observations_before = len(observations)
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                obs_text = str(row.get(date_column) or "")[:10]
                value_raw = row.get(value_column)
                if not obs_text or value_raw in {None, "", "."}:
                    continue
                obs_date = _parse_date(obs_text)
                if obs_date is None:
                    warnings.append({"reason": "invalid_observation_date", "series_id": item.series_id, "date": obs_text})
                    continue
                if start and obs_date < start:
                    continue
                if end and obs_date > end:
                    continue
                try:
                    value = float(value_raw)
                except (TypeError, ValueError):
                    warnings.append(
                        {
                            "reason": "invalid_numeric_value",
                            "series_id": item.series_id,
                            "date": obs_text,
                            "value": value_raw,
                        }
                    )
                    continue
                observations.append(
                    _build_observation(
                        item=item,
                        source_profile=self.source_profile,
                        source_cfg=self.source_cfg,
                        observation_date=obs_date.isoformat(),
                        value=value,
                        source_url=source_url,
                        source_symbol=item.source_symbol,
                        raw_payload=row,
                        raw_value=value / provider_value_multiplier_from_raw,
                        raw_currency=item.currency,
                        raw_unit=raw_unit,
                        metadata={
                            "akshare_function": function_name,
                            "source_label": "100ppi_public_web",
                            "raw_unit": raw_unit,
                            "provider_value_multiplier_from_raw": provider_value_multiplier_from_raw,
                            "region_or_spec": item.metadata.get("region_or_spec"),
                            "source_row_symbol": row.get("symbol") or row.get("var"),
                        },
                    )
                )
            if len(observations) == observations_before:
                warnings.append(
                    {
                        "reason": "provider_rows_outside_requested_range_or_invalid",
                        "series_id": item.series_id,
                        "source_profile": self.source_profile,
                        "source_rows": len(rows),
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                )
        if skipped_names:
            names = sorted(skipped_names)
            warnings.append(
                {
                    "reason": "unmapped_100ppi_symbol_skipped",
                    "source_profile": self.source_profile,
                    "names": names,
                    "message": (
                        "出现未收录品种："
                        + "、".join(names)
                        + "。已跳过该行，其他品种继续入库。请人工干预。"
                    ),
                }
            )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "100PPI",
                "series_requested": len(series),
                "rows": len(observations),
                "source_label": "100ppi_public_web",
                "quality_diagnostics": {
                    "observations": _observation_quality_diagnostics(observations)
                },
            },
        )

class ShanghaiShippingExchangeCbcfiProvider:
    """Public latest and previous CBCFI composite values from Shanghai Shipping Exchange."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        self.endpoint = str(
            self.source_cfg.get("endpoint_url")
            or "https://www.sse.net.cn/index/singleIndex?indexType=cbcfi"
        )
        self.headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "QuoteSystem/SpecialCommodityMarketData"
            ),
            "Referer": str(
                self.source_cfg.get("referer")
                or "https://www.sse.net.cn/indexIntro?indexName=cbcfi"
            ),
        }
        self.tls_config = tls_config_from_source_config(
            "sse_cbcfi_public_latest", self.source_cfg
        )

    @staticmethod
    def parse_latest_html(html: str) -> Dict[str, Any]:
        """Parse the current and previous CBCFI composite rows from the official page."""
        tables = __import__("pandas").read_html(io.StringIO(html))
        date_pattern = re.compile(r"20\d{2}-\d{2}-\d{2}")
        page_dates = date_pattern.findall(html)
        for table in tables:
            frame = table.fillna("")
            matching_rows = []
            for _, row in frame.iterrows():
                cells = [" ".join(str(value).split()) for value in row.tolist()]
                if any("综合指数" in value for value in cells):
                    matching_rows.append(cells)
            if not matching_rows:
                continue
            cells = matching_rows[0]
            numeric_values: List[float] = []
            for value in cells:
                normalized = str(value).replace(",", "").strip()
                if not normalized or "综合指数" in normalized:
                    continue
                try:
                    numeric_values.append(float(normalized))
                except ValueError:
                    continue
            table_dates = date_pattern.findall(table.to_html())
            dates = table_dates if len(table_dates) >= 2 else page_dates
            if len(numeric_values) < 2 or len(dates) < 2:
                continue
            previous_date, current_date = dates[-2:]
            return {
                "previous_date": previous_date,
                "current_date": current_date,
                "previous_value": numeric_values[0],
                "current_value": numeric_values[1],
                "change": numeric_values[2] if len(numeric_values) > 2 else None,
            }
        raise ValueError("official SSE CBCFI page missing composite index row")

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if start and end and start > end:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "invalid_sse_cbcfi_date_range",
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                ]
            )
        try:
            response = resolve_facade_override("_request_with_retry", _request_with_retry)(
                self.endpoint,
                headers=self.headers,
                timeout=self.timeout,
                tls_config=self.tls_config,
                retry_cfg=self.source_cfg.get("request_retry"),
                log_context="sse_cbcfi_latest",
            )
            parsed = self.parse_latest_html(response.text)
        except Exception as exc:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "official_sse_cbcfi_request_or_parse_failed",
                        "source_url": self.endpoint,
                        "error": str(exc),
                    }
                ]
            )

        current = date.fromisoformat(parsed["current_date"])
        previous = date.fromisoformat(parsed["previous_date"])
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        available = [
            (previous, float(parsed["previous_value"]), "previous"),
            (current, float(parsed["current_value"]), "current"),
        ]
        if end and end < previous:
            blockers.append(
                {
                    "reason": "sse_cbcfi_public_history_requires_entitlement",
                    "requested_end": end.isoformat(),
                    "earliest_public_date": previous.isoformat(),
                    "latest_public_date": current.isoformat(),
                    "history_interface": "authenticated_multi_period_query",
                }
            )
        elif start and start > current:
            warnings.append(
                {
                    "reason": "sse_cbcfi_not_yet_published_for_requested_window",
                    "requested_start": start.isoformat(),
                    "latest_public_date": current.isoformat(),
                }
            )
        else:
            for item in series:
                if item.source_symbol.upper() != "CBCFI_COMPOSITE":
                    blockers.append(
                        {
                            "reason": "unsupported_sse_cbcfi_source_symbol",
                            "series_id": item.series_id,
                            "source_symbol": item.source_symbol,
                        }
                    )
                    continue
                for observation_date, value, period_role in available:
                    if start and observation_date < start:
                        continue
                    if end and observation_date > end:
                        continue
                    observations.append(
                        _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=observation_date.isoformat(),
                            value=value,
                            source_url=self.endpoint,
                            source_symbol=item.source_symbol,
                            raw_payload=parsed,
                            metadata={
                                "data_kind": "industrial_indicator",
                                "publication_date": observation_date.isoformat(),
                                "source_period_start": observation_date.isoformat(),
                                "source_period_end": observation_date.isoformat(),
                                "public_page_period_role": period_role,
                                "previous_observation_date": parsed["previous_date"],
                                "previous_value": parsed["previous_value"],
                                "reported_change": parsed["change"],
                                "region": "China coastal coal shipping market",
                                "public_history_mode": "latest_and_previous_periods_only",
                            },
                        )
                    )
            if start and start < previous:
                blockers.append(
                    {
                        "reason": "sse_cbcfi_public_history_requires_entitlement",
                        "requested_start": start.isoformat(),
                        "earliest_public_date": previous.isoformat(),
                        "latest_public_date": current.isoformat(),
                        "history_interface": "authenticated_multi_period_query",
                    }
                )
        logger.info(
            "[ShanghaiShippingExchangeCBCFI] fetch done range=%s..%s latest=%s "
            "observations=%s warnings=%s blockers=%s",
            start_date,
            end_date,
            current.isoformat(),
            len(observations),
            len(warnings),
            len(blockers),
        )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "Shanghai Shipping Exchange",
                "public_history_mode": "latest_period_only",
                "latest_public_date": current.isoformat(),
                "rows": len(observations),
            },
        )
