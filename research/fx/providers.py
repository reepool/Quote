"""FX market-data providers (CFETS, FRED, ECB, AkShare/Yahoo, manual)."""

from __future__ import annotations

import csv
import io
import json
import logging
import math
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.date_utils import get_shanghai_time
from utils.http_transport import request_get, tls_config_from_source_config

from .models import (
    FxDownloadScope,
    FxObservation,
    FxProvider,
    FxProviderResult,
    FxSeries,
    _as_date,
    _coerce_bool,
    _hash_payload,
    _json_dumps,
    _json_safe_scalar,
    _metadata_from_payload,
)

logger = logging.getLogger(__name__)


class ConfiguredUnavailableFxProvider:
    """Provider gate used until a concrete live parser is verified."""

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = source_cfg

    def fetch(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> FxProviderResult:
        if not _coerce_bool(self.source_cfg.get("enabled"), True):
            return FxProviderResult(
                status="skipped",
                source_profile=self.source_profile,
                warnings=[f"source_profile_disabled:{self.source_profile}"],
                metadata={"series_ids": [item.series_id for item in series]},
            )
        blocker = "live_fx_source_adapter_not_verified"
        return FxProviderResult(
            status="blocked" if not dry_run else "dry_run",
            source_profile=self.source_profile,
            blockers=[] if dry_run else [blocker],
            warnings=[blocker] if dry_run else [],
            metadata={
                "series_ids": [item.series_id for item in series],
                "start_date": start_date,
                "end_date": end_date,
                "source_interface": self.source_cfg.get("source_interface", ""),
            },
        )


class ConfiguredFxSourceProvider:
    """Configured source-profile adapter with explicit live-source gates.

    Live FX endpoints need separate validation for field semantics, licensing, and
    parser drift. Until a profile is marked with reviewed payloads or a verified
    adapter fixture, this provider reports structured blockers instead of making
    implicit network calls.
    """

    adapter_type = "configured_fx_source"

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = source_cfg

    def fetch(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> FxProviderResult:
        gate = self._gate(series=series, start_date=start_date, end_date=end_date, dry_run=dry_run)
        if gate is not None:
            logger.info(
                "[FX][provider:%s] gated status=%s dry_run=%s blockers=%s warnings=%s series=%s start=%s end=%s",
                self.source_profile,
                gate.status,
                dry_run,
                gate.blockers,
                gate.warnings,
                [item.series_id for item in series],
                start_date,
                end_date,
            )
            return gate
        started = time.monotonic()
        logger.info(
            "[FX][provider:%s] fetch start adapter=%s dry_run=%s series=%s start=%s end=%s",
            self.source_profile,
            self.adapter_type,
            dry_run,
            [item.series_id for item in series],
            start_date,
            end_date,
        )
        observations = self._parse_configured_observations(series, start_date=start_date, end_date=end_date)
        diagnostics: Dict[str, Any] = {
            "configured_observation_count": len(observations),
            "live_requests_performed": 0,
        }
        warnings: List[str] = []
        blockers: List[str] = []
        live_fetch_disabled = _coerce_bool(self.source_cfg.get("disable_live_fetch"), False)
        if not observations:
            if live_fetch_disabled:
                live_result = {
                    "observations": [],
                    "warnings": ["live_fx_source_adapter_not_verified"],
                    "blockers": [],
                    "parser_diagnostics": {"live_requests_performed": 0},
                }
            else:
                live_result = self._fetch_live_observations(
                    series=series,
                    start_date=start_date,
                    end_date=end_date,
                )
            observations = live_result.get("observations") or []
            diagnostics.update(live_result.get("parser_diagnostics") or {})
            warnings.extend(live_result.get("warnings") or [])
            blockers.extend(live_result.get("blockers") or [])
        if blockers:
            return FxProviderResult(
                status="blocked",
                source_profile=self.source_profile,
                warnings=warnings,
                blockers=blockers,
                metadata=self._metadata(
                    series=series,
                    start_date=start_date,
                    end_date=end_date,
                    parser_diagnostics=diagnostics,
                ),
            )
        if not observations:
            warning = "fx_source_returned_no_observations" if self.is_live_verified and not live_fetch_disabled else "live_fx_source_adapter_not_verified"
            warnings.append(warning)
            if not dry_run and (not self.is_live_verified or live_fetch_disabled):
                blockers.append(warning)
                logger.warning(
                    "[FX][provider:%s] fetch blocked no observations warning=%s diagnostics=%s elapsed=%.2fs",
                    self.source_profile,
                    warning,
                    diagnostics,
                    time.monotonic() - started,
                )
                return FxProviderResult(
                    status="blocked",
                    source_profile=self.source_profile,
                    warnings=warnings,
                    blockers=blockers,
                    metadata=self._metadata(
                        series=series,
                        start_date=start_date,
                        end_date=end_date,
                        parser_diagnostics=diagnostics,
                    ),
                )
            logger.info(
                "[FX][provider:%s] fetch complete status=%s observations=0 warnings=%s diagnostics=%s elapsed=%.2fs",
                self.source_profile,
                "dry_run" if dry_run else "success",
                warnings,
                diagnostics,
                time.monotonic() - started,
            )
            return FxProviderResult(
                status="dry_run" if dry_run else "success",
                source_profile=self.source_profile,
                warnings=warnings,
                metadata=self._metadata(
                    series=series,
                    start_date=start_date,
                    end_date=end_date,
                    parser_diagnostics=diagnostics,
                ),
            )
        logger.info(
            "[FX][provider:%s] fetch complete status=%s parsed_observations=%s returned_observations=%s warnings=%s diagnostics=%s elapsed=%.2fs",
            self.source_profile,
            "dry_run" if dry_run else "success",
            len(observations),
            0 if dry_run else len(observations),
            warnings,
            diagnostics,
            time.monotonic() - started,
        )
        return FxProviderResult(
            status="dry_run" if dry_run else "success",
            source_profile=self.source_profile,
            observations=[] if dry_run else observations,
            warnings=warnings,
            metadata=self._metadata(
                series=series,
                start_date=start_date,
                end_date=end_date,
                parser_diagnostics=diagnostics,
            ),
        )

    @property
    def is_live_verified(self) -> bool:
        return _coerce_bool(self.source_cfg.get("live_verified"), False)

    def _gate(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> Optional[FxProviderResult]:
        if not _coerce_bool(self.source_cfg.get("enabled"), True):
            return FxProviderResult(
                status="skipped",
                source_profile=self.source_profile,
                warnings=[f"source_profile_disabled:{self.source_profile}"],
                metadata=self._metadata(series=series, start_date=start_date, end_date=end_date),
            )
        dependency = self.source_cfg.get("missing_dependency")
        if dependency:
            blocker = f"fx_provider_missing_dependency:{dependency}"
            return FxProviderResult(
                status="blocked",
                source_profile=self.source_profile,
                blockers=[blocker],
                metadata=self._metadata(series=series, start_date=start_date, end_date=end_date),
            )
        timeout = self.source_cfg.get("timeout_seconds")
        if timeout is not None and float(timeout) <= 0:
            return FxProviderResult(
                status="blocked",
                source_profile=self.source_profile,
                blockers=["fx_provider_invalid_timeout"],
                metadata=self._metadata(series=series, start_date=start_date, end_date=end_date),
            )
        return None

    def _parse_configured_observations(
        self,
        series: Sequence[FxSeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> List[FxObservation]:
        payloads = (
            self.source_cfg.get("observations")
            or self.source_cfg.get("fixture_observations")
            or self.source_cfg.get("reviewed_observations")
            or []
        )
        if not isinstance(payloads, Sequence) or isinstance(payloads, (str, bytes)):
            return []
        series_map = {item.series_id: item for item in series}
        start = _as_date(start_date)
        end = _as_date(end_date)
        observations: List[FxObservation] = []
        for payload in payloads:
            if not isinstance(payload, Mapping):
                continue
            sid = str(payload.get("series_id") or "").upper()
            selected = series_map.get(sid)
            if selected is None:
                continue
            obs_date = str(payload.get("observation_date") or payload.get("fx_date") or "")[:10]
            if not obs_date:
                continue
            obs_dt = _as_date(obs_date)
            if start and obs_dt and obs_dt < start:
                continue
            if end and obs_dt and obs_dt > end:
                continue
            observations.append(
                FxObservation(
                    series_id=sid,
                    observation_date=obs_date,
                    value=float(payload.get("value")),
                    base_currency=str(payload.get("base_currency") or selected.metadata.get("base_currency") or "").upper(),
                    quote_currency=str(payload.get("quote_currency") or selected.metadata.get("quote_currency") or "").upper(),
                    quote_multiplier=float(payload.get("quote_multiplier") or selected.metadata.get("quote_multiplier") or 1.0),
                    source_profile=str(payload.get("source_profile") or self.source_profile),
                    quality_flag=str(payload.get("quality_flag") or self.source_cfg.get("quality_flag") or ""),
                    source_url=str(payload.get("source_url") or payload.get("payload_reference") or ""),
                    publication_time=str(payload.get("publication_time") or ""),
                    revision_id=str(payload.get("revision_id") or "latest"),
                    metadata={
                        **dict(payload.get("metadata") or {}),
                        "adapter_type": self.adapter_type,
                        "parser_version": self.source_cfg.get("parser_version"),
                    },
                )
            )
        return observations

    def _fetch_live_observations(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        return {
            "observations": [],
            "warnings": ["live_fx_source_adapter_not_verified"],
            "blockers": [],
            "parser_diagnostics": {"live_requests_performed": 0},
        }

    def _http_get(
        self,
        url: str,
        *,
        params: Optional[Mapping[str, Any]] = None,
    ):
        timeout = float(self.source_cfg.get("timeout_seconds") or 20)
        headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "Mozilla/5.0 (X11; Linux x86_64) QuoteSystem/FXMarketData"
            ),
            "Accept": "application/json,text/csv,text/plain,*/*",
        }
        tls_config = tls_config_from_source_config(self.source_profile, self.source_cfg)
        return request_get(
            url,
            params=params,
            headers=headers,
            timeout=timeout,
            tls_config=tls_config,
        )

    def _source_url(self, default: str) -> str:
        return str(self.source_cfg.get("endpoint_url") or default)

    def _metadata(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        parser_diagnostics: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return {
            "adapter_type": self.adapter_type,
            "source_profile": self.source_profile,
            "source_interface": self.source_cfg.get("source_interface", ""),
            "source_type": self.source_cfg.get("source_type", ""),
            "quality_flag": self.source_cfg.get("quality_flag", ""),
            "parser_version": self.source_cfg.get("parser_version", ""),
            "series_ids": [item.series_id for item in series],
            "start_date": start_date,
            "end_date": end_date,
            "parser_diagnostics": parser_diagnostics or {},
        }


class CfetsRmbFixingProvider(ConfiguredFxSourceProvider):
    adapter_type = "cfets_rmb_fixing"

    @property
    def is_live_verified(self) -> bool:
        return True

    def _fetch_live_observations(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        endpoint = self._source_url("https://www.chinamoney.com.cn/r/cms/www/chinamoney/data/fx/ccpr.json")
        logger.info(
            "[FX][provider:%s] current endpoint request start url=%s start=%s end=%s",
            self.source_profile,
            endpoint,
            start_date,
            end_date,
        )
        try:
            response = self._http_get(endpoint)
            response.raise_for_status()
            payload = response.json()
        except Exception as e:
            logger.warning(
                "[FX][provider:%s] current endpoint request failed url=%s error=%s",
                self.source_profile,
                endpoint,
                e,
            )
            safe_fallback = self._fallback_to_safe_history_after_current_failure(
                series=series,
                start_date=start_date,
                end_date=end_date,
                warning=f"cfets_current_request_failed:{e}",
                endpoint=endpoint,
            )
            if safe_fallback is not None:
                return safe_fallback
            return {
                "observations": [],
                "warnings": [str(e)],
                "blockers": ["fx_provider_request_failed:cfets_rmb_fixing"],
                "parser_diagnostics": {"live_requests_performed": 1, "endpoint_url": endpoint},
            }
        data = payload.get("data") if isinstance(payload, Mapping) else {}
        records = payload.get("records") if isinstance(payload, Mapping) else []
        published_at = str((data or {}).get("lastDate") or "")[:16]
        observation_date = published_at[:10]
        if not observation_date:
            safe_fallback = self._fallback_to_safe_history_after_current_failure(
                series=series,
                start_date=start_date,
                end_date=end_date,
                warning="cfets_payload_missing_lastDate",
                endpoint=endpoint,
            )
            if safe_fallback is not None:
                return safe_fallback
            return {
                "observations": [],
                "warnings": ["cfets_payload_missing_lastDate"],
                "blockers": ["fx_provider_parser_failed:cfets_rmb_fixing"],
                "parser_diagnostics": {"live_requests_performed": 1, "endpoint_url": endpoint},
            }
        start = _as_date(start_date)
        end = _as_date(end_date)
        obs_dt = _as_date(observation_date)
        current_in_requested_range = True
        parser_warnings: List[str] = []
        if start and obs_dt and obs_dt < start:
            current_in_requested_range = False
            parser_warnings.append("cfets_latest_date_before_requested_start")
        if end and obs_dt and obs_dt > end:
            current_in_requested_range = False
            parser_warnings.append("cfets_latest_date_after_requested_end")
        series_map = {item.series_id: item for item in series}
        pair_to_series = {
            "USD/CNY": "FX.USD_CNY.CFETS.MID.DAILY",
            "EUR/CNY": "FX.EUR_CNY.CFETS.MID.DAILY",
            "100JPY/CNY": "FX.JPY_CNY.CFETS.MID.DAILY",
            "JPY/CNY": "FX.JPY_CNY.CFETS.MID.DAILY",
        }
        series_terms = {
            "FX.USD_CNY.CFETS.MID.DAILY": ("USD", "CNY", 1.0),
            "FX.EUR_CNY.CFETS.MID.DAILY": ("EUR", "CNY", 1.0),
            "FX.JPY_CNY.CFETS.MID.DAILY": ("JPY", "CNY", 100.0),
        }
        observations: List[FxObservation] = []
        current_records_seen = len(records) if isinstance(records, Sequence) else 0
        for record in records if current_in_requested_range and isinstance(records, Sequence) else []:
            if not isinstance(record, Mapping):
                continue
            pair = str(record.get("vrtEName") or "").upper()
            sid = pair_to_series.get(pair)
            selected = series_map.get(sid or "")
            if selected is None:
                continue
            try:
                value = float(str(record.get("price") or "").replace(",", ""))
            except ValueError:
                parser_warnings.append(f"cfets_invalid_price:{pair}")
                continue
            base_currency, quote_currency, quote_multiplier = series_terms.get(
                selected.series_id,
                (
                    str(selected.metadata.get("base_currency") or "").upper(),
                    str(selected.metadata.get("quote_currency") or "").upper(),
                    float(selected.metadata.get("quote_multiplier") or 1.0),
                ),
            )
            observations.append(
                FxObservation(
                    series_id=selected.series_id,
                    observation_date=observation_date,
                    value=value,
                    base_currency=base_currency,
                    quote_currency=quote_currency,
                    quote_multiplier=quote_multiplier,
                    source_profile=self.source_profile,
                    source_url=endpoint,
                    publication_time=published_at,
                    quality_flag=str(self.source_cfg.get("quality_flag") or "official"),
                    raw_payload_hash=_hash_payload(record),
                    metadata={
                        "adapter_type": self.adapter_type,
                        "parser_version": self.source_cfg.get("parser_version"),
                        "source_interface": self.source_cfg.get("source_interface"),
                        "raw_pair": pair,
                        "raw_record": dict(record),
                    },
                )
            )
        safe_history = {"observations": [], "warnings": [], "parser_diagnostics": {}}
        if self._should_fetch_safe_history(start=start, end=end, current_observation_date=obs_dt):
            logger.info(
                "[FX][provider:%s] SAFE historical fetch required current_observation_date=%s current_records=%s current_observations=%s start=%s end=%s",
                self.source_profile,
                observation_date,
                current_records_seen,
                len(observations),
                start_date,
                end_date,
            )
            safe_history = self._fetch_safe_historical_observations(
                series=series,
                start_date=start_date,
                end_date=end_date,
            )
            parser_warnings.extend(safe_history.get("warnings") or [])
            observations = self._deduplicate_observations(
                [*observations, *(safe_history.get("observations") or [])]
            )
        logger.info(
            "[FX][provider:%s] current endpoint parsed latest=%s records=%s observations=%s warnings=%s",
            self.source_profile,
            observation_date,
            current_records_seen,
            len(observations),
            parser_warnings,
        )
        return {
            "observations": observations,
            "warnings": parser_warnings,
            "blockers": [],
            "parser_diagnostics": {
                "live_requests_performed": 1,
                "endpoint_url": endpoint,
                "latest_observation_date": observation_date,
                "records_seen": current_records_seen,
                "observations_parsed": len(observations),
                "safe_historical_enabled": _coerce_bool(self.source_cfg.get("safe_historical_enabled"), False),
                "safe_historical": safe_history.get("parser_diagnostics") or {},
            },
        }

    def _should_fetch_safe_history(
        self,
        *,
        start: Optional[date],
        end: Optional[date],
        current_observation_date: Optional[date],
    ) -> bool:
        if not _coerce_bool(self.source_cfg.get("safe_historical_enabled"), False):
            return False
        if current_observation_date is None:
            return bool(start or end)
        if end and current_observation_date > end:
            return True
        if start and start < current_observation_date:
            return True
        return False

    def _fetch_safe_historical_observations(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        started = time.monotonic()
        logger.info(
            "[FX][provider:%s] SAFE historical request start interface=akshare.fx_central_parity_safe start=%s end=%s series=%s",
            self.source_profile,
            start_date,
            end_date,
            [item.series_id for item in series],
        )
        try:
            import akshare as ak  # type: ignore
        except Exception as e:
            logger.error("[FX][provider:%s] SAFE historical dependency missing error=%s", self.source_profile, e)
            return {
                "observations": [],
                "warnings": [f"fx_provider_missing_dependency:akshare:{e}"],
                "parser_diagnostics": {"live_requests_performed": 0, "source_interface": "akshare.fx_central_parity_safe"},
            }
        try:
            frame = ak.fx_central_parity_safe()
        except Exception as e:
            logger.warning("[FX][provider:%s] SAFE historical request failed error=%s", self.source_profile, e)
            return {
                "observations": [],
                "warnings": [f"cfets_safe_historical_request_failed:{e}"],
                "parser_diagnostics": {"live_requests_performed": 1, "source_interface": "akshare.fx_central_parity_safe"},
            }
        start = _as_date(start_date)
        end = _as_date(end_date)
        series_map = {item.series_id: item for item in series}
        column_map = {
            "美元": ("FX.USD_CNY.CFETS.MID.DAILY", "USD", "CNY", 1.0, 0.01),
            "欧元": ("FX.EUR_CNY.CFETS.MID.DAILY", "EUR", "CNY", 1.0, 0.01),
            "日元": ("FX.JPY_CNY.CFETS.MID.DAILY", "JPY", "CNY", 100.0, 1.0),
        }
        source_url = str(self.source_cfg.get("safe_historical_url") or "https://www.safe.gov.cn/safe/rmbhlzjj/index.html")
        observations: List[FxObservation] = []
        rows_seen = 0
        for _, row in frame.iterrows():
            rows_seen += 1
            obs_date = str(row.get("日期") or "")[:10]
            if not obs_date:
                continue
            obs_dt = _as_date(obs_date)
            if start and obs_dt and obs_dt < start:
                continue
            if end and obs_dt and obs_dt > end:
                continue
            for raw_column, (series_id, base_currency, quote_currency, quote_multiplier, scale) in column_map.items():
                selected = series_map.get(series_id)
                if selected is None:
                    continue
                raw_value = row.get(raw_column)
                try:
                    value = round(float(raw_value) * scale, 10)
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(value):
                    continue
                observations.append(
                    FxObservation(
                        series_id=series_id,
                        observation_date=obs_date,
                        value=value,
                        base_currency=base_currency,
                        quote_currency=quote_currency,
                        quote_multiplier=quote_multiplier,
                        source_profile=self.source_profile,
                        source_url=source_url,
                        quality_flag=str(self.source_cfg.get("quality_flag") or "official"),
                        raw_payload_hash=_hash_payload({"date": obs_date, "column": raw_column, "value": raw_value}),
                        metadata={
                            "adapter_type": self.adapter_type,
                            "parser_version": self.source_cfg.get("parser_version"),
                            "source_interface": self.source_cfg.get("safe_historical_source_interface") or "akshare.fx_central_parity_safe",
                            "source_interface_role": "safe_historical_rmb_fixing",
                            "raw_column": raw_column,
                            "raw_value": raw_value,
                        },
                    )
                )
        logger.info(
            "[FX][provider:%s] SAFE historical parsed rows_seen=%s observations=%s start=%s end=%s elapsed=%.2fs",
            self.source_profile,
            rows_seen,
            len(observations),
            start_date,
            end_date,
            time.monotonic() - started,
        )
        return {
            "observations": observations,
            "warnings": [],
            "parser_diagnostics": {
                "live_requests_performed": 1,
                "source_interface": "akshare.fx_central_parity_safe",
                "source_url": source_url,
                "rows_seen": rows_seen,
                "observations_parsed": len(observations),
            },
        }

    def _fallback_to_safe_history_after_current_failure(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        warning: str,
        endpoint: str,
    ) -> Optional[Dict[str, Any]]:
        if not self._should_fetch_safe_history(
            start=_as_date(start_date),
            end=_as_date(end_date),
            current_observation_date=None,
        ):
            return None
        safe_history = self._fetch_safe_historical_observations(
            series=series,
            start_date=start_date,
            end_date=end_date,
        )
        observations = safe_history.get("observations") or []
        if not observations:
            return None
        return {
            "observations": observations,
            "warnings": [warning, *(safe_history.get("warnings") or [])],
            "blockers": [],
            "parser_diagnostics": {
                "live_requests_performed": 1,
                "endpoint_url": endpoint,
                "current_endpoint_failed": True,
                "observations_parsed": len(observations),
                "safe_historical_enabled": True,
                "safe_historical": safe_history.get("parser_diagnostics") or {},
            },
        }

    @staticmethod
    def _deduplicate_observations(observations: Sequence[FxObservation]) -> List[FxObservation]:
        deduped: Dict[tuple[str, str], FxObservation] = {}
        for observation in observations:
            deduped.setdefault((observation.series_id, observation.observation_date), observation)
        return list(deduped.values())


class FredFxProvider(ConfiguredFxSourceProvider):
    adapter_type = "fred_series"

    @property
    def is_live_verified(self) -> bool:
        return True

    def _fetch_live_observations(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        endpoint = self._source_url("https://fred.stlouisfed.org/graph/fredgraph.csv")
        series_code = str(self.source_cfg.get("series_code") or "DTWEXBGS")
        try:
            response = self._http_get(endpoint, params={"id": series_code})
            response.raise_for_status()
            text = response.text
        except Exception as e:
            return {
                "observations": [],
                "warnings": [str(e)],
                "blockers": ["fx_provider_request_failed:fred_trade_weighted_dollar"],
                "parser_diagnostics": {"live_requests_performed": 1, "endpoint_url": endpoint, "series_code": series_code},
            }
        selected = next((item for item in series if item.series_id == "FXI.USD_TRADE_WEIGHTED.FRED.DAILY"), None)
        if selected is None:
            return {
                "observations": [],
                "warnings": ["fred_requested_series_not_selected"],
                "blockers": [],
                "parser_diagnostics": {"live_requests_performed": 1, "endpoint_url": endpoint, "series_code": series_code},
            }
        start = _as_date(start_date)
        end = _as_date(end_date)
        observations: List[FxObservation] = []
        rows_seen = 0
        for row in csv.DictReader(io.StringIO(text)):
            rows_seen += 1
            obs_date = str(row.get("observation_date") or row.get("DATE") or "")[:10]
            if not obs_date:
                continue
            obs_dt = _as_date(obs_date)
            if start and obs_dt and obs_dt < start:
                continue
            if end and obs_dt and obs_dt > end:
                continue
            raw_value = str(row.get(series_code) or row.get("VALUE") or "").strip()
            if not raw_value or raw_value == ".":
                continue
            try:
                value = float(raw_value)
            except ValueError:
                continue
            observations.append(
                FxObservation(
                    series_id=selected.series_id,
                    observation_date=obs_date,
                    value=value,
                    base_currency=str(selected.metadata.get("base_currency") or "USD").upper(),
                    quote_currency=str(selected.metadata.get("quote_currency") or "").upper(),
                    quote_multiplier=float(selected.metadata.get("quote_multiplier") or 1.0),
                    source_profile=self.source_profile,
                    source_url=endpoint,
                    quality_flag=str(self.source_cfg.get("quality_flag") or "official"),
                    raw_payload_hash=_hash_payload(row),
                    metadata={
                        "adapter_type": self.adapter_type,
                        "parser_version": self.source_cfg.get("parser_version"),
                        "source_interface": self.source_cfg.get("source_interface"),
                        "fred_series_code": series_code,
                        "raw_row": dict(row),
                    },
                )
            )
        return {
            "observations": observations,
            "warnings": [],
            "blockers": [],
            "parser_diagnostics": {
                "live_requests_performed": 1,
                "endpoint_url": endpoint,
                "series_code": series_code,
                "rows_seen": rows_seen,
                "observations_parsed": len(observations),
            },
        }


class EcbReferenceFxProvider(ConfiguredFxSourceProvider):
    adapter_type = "ecb_reference_rates"


class AggregatedPublicFxProvider(ConfiguredFxSourceProvider):
    adapter_type = "aggregated_public_fx"

    @property
    def is_live_verified(self) -> bool:
        return True

    def _fetch_live_observations(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        source_interface = str(self.source_cfg.get("source_interface") or "")
        if "fx_hist_em" in source_interface:
            historical_result = self._fetch_akshare_forex_hist_em(
                series=series,
                start_date=start_date,
                end_date=end_date,
            )
            if historical_result.get("observations"):
                return historical_result
            fallback_result = self._fetch_yahoo_chart_latest(
                series=series,
                start_date=start_date,
                end_date=end_date,
            )
            fallback_result["warnings"] = [
                *(historical_result.get("warnings") or []),
                "akshare_forex_hist_em_empty_or_failed_yahoo_fallback_used",
                *(fallback_result.get("warnings") or []),
            ]
            fallback_result["blockers"] = [
                *(historical_result.get("blockers") or []),
                *(fallback_result.get("blockers") or []),
            ]
            diagnostics = {
                **(historical_result.get("parser_diagnostics") or {}),
                "fallback": fallback_result.get("parser_diagnostics") or {},
            }
            fallback_result["parser_diagnostics"] = diagnostics
            return fallback_result
        return self._fetch_yahoo_chart_latest(series=series, start_date=start_date, end_date=end_date)

    def _fetch_akshare_forex_hist_em(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        symbols = dict(self.source_cfg.get("symbols") or {})
        defaults = {
            "FX.USD_CNH.MARKET.SPOT.DAILY": "USDCNH",
            "FX.EUR_CNH.MARKET.SPOT.DAILY": "EURCNH",
            "FX.JPY_CNH.MARKET.SPOT.DAILY": "JPYCNH",
        }
        start_dt = _as_date(start_date)
        end_dt = _as_date(end_date)
        observations: List[FxObservation] = []
        warnings: List[str] = []
        blockers: List[str] = []
        requests_performed = 0
        rows_seen = 0
        try:
            from research.providers.akshare_support import load_akshare

            ak = load_akshare(mode=str(self.source_cfg.get("akshare_mode") or "direct"))
        except Exception as e:
            logger.warning("[FX][provider:%s] akshare fx_hist_em dependency failed error=%s", self.source_profile, e)
            return {
                "observations": [],
                "warnings": [str(e)],
                "blockers": [],
                "parser_diagnostics": {
                    "akshare_requests_performed": 0,
                    "akshare_rows_seen": 0,
                    "akshare_observations_parsed": 0,
                    "akshare_dependency_failed": True,
                },
            }
        for selected in series:
            symbol = str(symbols.get(selected.series_id) or defaults.get(selected.series_id) or "").upper()
            if not symbol:
                warnings.append(f"akshare_symbol_not_configured:{selected.series_id}")
                continue
            symbol_started = time.monotonic()
            logger.info(
                "[FX][provider:%s] AkShare fx_hist_em request start symbol=%s series_id=%s start=%s end=%s",
                self.source_profile,
                symbol,
                selected.series_id,
                start_date,
                end_date,
            )
            try:
                frame = self._akshare_forex_hist_em(ak, symbol)
                requests_performed += 1
            except Exception as e:
                logger.warning(
                    "[FX][provider:%s] AkShare fx_hist_em request failed symbol=%s error=%s",
                    self.source_profile,
                    symbol,
                    e,
                )
                warnings.append(f"akshare_forex_hist_em_failed:{symbol}:{e}")
                continue
            rows_seen += int(len(frame))
            parsed_for_symbol = 0
            for _, row in frame.iterrows():
                raw_row = {str(k): _json_safe_scalar(row.get(k)) for k in row.index}
                obs_date = str(row.get("日期") or row.get("date") or row.get("Date") or "")
                obs_dt = _as_date(obs_date)
                if not obs_dt:
                    continue
                if start_dt and obs_dt < start_dt:
                    continue
                if end_dt and obs_dt > end_dt:
                    continue
                close_value = row.get("最新价")
                if close_value is None:
                    close_value = row.get("收盘")
                if close_value is None:
                    close_value = row.get("Close")
                if close_value is None:
                    continue
                value = float(close_value)
                observation = FxObservation(
                    series_id=selected.series_id,
                    observation_date=obs_dt.isoformat(),
                    value=value,
                    base_currency=str(selected.metadata.get("base_currency") or "").upper(),
                    quote_currency=str(selected.metadata.get("quote_currency") or "").upper(),
                    quote_multiplier=float(selected.metadata.get("quote_multiplier") or 1.0),
                    source_profile=self.source_profile,
                    source_url="akshare.fx_hist_em",
                    quality_flag=str(self.source_cfg.get("quality_flag") or "aggregated_public"),
                    raw_payload_hash=_hash_payload({"symbol": symbol, "row": raw_row}),
                    metadata={
                        "adapter_type": self.adapter_type,
                        "parser_version": self.source_cfg.get("parser_version"),
                        "source_interface": self.source_cfg.get("source_interface"),
                        "symbol": symbol,
                        "provider": "akshare_forex_hist_em",
                        "raw_row": raw_row,
                        "quote_unit_policy": "value is stored as published by Eastmoney/AkShare; JPYCNH is already per 100 JPY",
                    },
                )
                observations.append(observation)
                parsed_for_symbol += 1
            logger.info(
                "[FX][provider:%s] AkShare fx_hist_em parsed symbol=%s rows_seen=%s observations=%s elapsed=%.2fs",
                self.source_profile,
                symbol,
                len(frame),
                parsed_for_symbol,
                time.monotonic() - symbol_started,
            )
        return {
            "observations": observations,
            "warnings": warnings,
            "blockers": blockers,
            "parser_diagnostics": {
                "akshare_requests_performed": requests_performed,
                "akshare_rows_seen": rows_seen,
                "akshare_observations_parsed": len(observations),
            },
        }

    def _akshare_forex_hist_em(self, ak: Any, symbol: str):
        return ak.fx_hist_em(symbol=symbol)

    def _fetch_yahoo_chart_latest(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> Dict[str, Any]:
        endpoint_template = self._source_url("https://query1.finance.yahoo.com/v8/finance/chart/{symbol}")
        symbols = dict(self.source_cfg.get("fallback_symbols") or self.source_cfg.get("symbols") or {})
        defaults = {
            "FX.USD_CNH.MARKET.SPOT.DAILY": "USDCNH=X",
            "FX.EUR_CNH.MARKET.SPOT.DAILY": "EURCNH=X",
            "FX.JPY_CNH.MARKET.SPOT.DAILY": "JPYCNH=X",
        }
        start_dt = _as_date(start_date) or (get_shanghai_time().date() - timedelta(days=7))
        end_dt = _as_date(end_date) or get_shanghai_time().date()
        # Yahoo period2 is exclusive; add one day so the requested end date is included.
        period1 = int(datetime.combine(start_dt, datetime.min.time(), tzinfo=timezone.utc).timestamp())
        period2 = int(datetime.combine(end_dt + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc).timestamp())
        observations: List[FxObservation] = []
        warnings: List[str] = []
        blockers: List[str] = []
        requests_performed = 0
        rows_seen = 0
        for selected in series:
            symbol = str(symbols.get(selected.series_id) or defaults.get(selected.series_id) or "")
            if not symbol:
                warnings.append(f"yahoo_symbol_not_configured:{selected.series_id}")
                continue
            url = endpoint_template.format(symbol=symbol)
            quote_multiplier = float(selected.metadata.get("quote_multiplier") or 1.0)
            logger.info(
                "[FX][provider:%s] Yahoo chart request start symbol=%s series_id=%s start=%s end=%s multiplier=%s",
                self.source_profile,
                symbol,
                selected.series_id,
                start_dt.isoformat(),
                end_dt.isoformat(),
                quote_multiplier,
            )
            try:
                response = self._http_get(
                    url,
                    params={
                        "period1": period1,
                        "period2": period2,
                        "interval": "1d",
                        "events": "history",
                    },
                )
                requests_performed += 1
                if response.status_code == 429:
                    logger.warning(
                        "[FX][provider:%s] Yahoo chart rate limited symbol=%s status=%s",
                        self.source_profile,
                        symbol,
                        response.status_code,
                    )
                    blockers.append("fx_provider_rate_limited:yahoo_chart")
                    warnings.append(response.text[:200])
                    continue
                response.raise_for_status()
                payload = response.json()
            except Exception as e:
                logger.warning(
                    "[FX][provider:%s] Yahoo chart request failed symbol=%s error=%s",
                    self.source_profile,
                    symbol,
                    e,
                )
                blockers.append("fx_provider_request_failed:yahoo_chart")
                warnings.append(str(e))
                continue
            chart = (payload.get("chart") or {}) if isinstance(payload, Mapping) else {}
            errors = chart.get("error")
            if errors:
                logger.warning(
                    "[FX][provider:%s] Yahoo chart parser failed symbol=%s error=%s",
                    self.source_profile,
                    symbol,
                    _json_dumps(errors),
                )
                blockers.append("fx_provider_parser_failed:yahoo_chart")
                warnings.append(_json_dumps(errors))
                continue
            results = chart.get("result") or []
            if not results:
                logger.info("[FX][provider:%s] Yahoo chart empty result symbol=%s", self.source_profile, symbol)
                warnings.append(f"yahoo_empty_result:{symbol}")
                continue
            result = results[0]
            timestamps = result.get("timestamp") or []
            quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
            close_values = quote.get("close") or []
            parsed_for_symbol = 0
            for ts, close_value in zip(timestamps, close_values):
                rows_seen += 1
                if close_value is None:
                    continue
                obs_date = datetime.fromtimestamp(int(ts), tz=timezone.utc).date().isoformat()
                obs_dt = _as_date(obs_date)
                if obs_dt and (obs_dt < start_dt or obs_dt > end_dt):
                    continue
                normalized_value = float(close_value) * quote_multiplier
                observations.append(
                    FxObservation(
                        series_id=selected.series_id,
                        observation_date=obs_date,
                        value=normalized_value,
                        base_currency=str(selected.metadata.get("base_currency") or "").upper(),
                        quote_currency=str(selected.metadata.get("quote_currency") or "").upper(),
                        quote_multiplier=quote_multiplier,
                        source_profile=self.source_profile,
                        source_url=url,
                        quality_flag=str(self.source_cfg.get("quality_flag") or "aggregated_public"),
                        raw_payload_hash=_hash_payload(
                            {
                                "symbol": symbol,
                                "timestamp": ts,
                                "close": close_value,
                                "quote_multiplier": quote_multiplier,
                                "normalized_value": normalized_value,
                            }
                        ),
                        metadata={
                            "adapter_type": self.adapter_type,
                            "parser_version": self.source_cfg.get("parser_version"),
                            "source_interface": self.source_cfg.get("source_interface"),
                            "symbol": symbol,
                            "provider": "yahoo_finance_chart",
                            "source_close_per_1_base": float(close_value),
                            "quote_unit_policy": "value = source close * configured quote_multiplier",
                        },
                    )
                )
                parsed_for_symbol += 1
            logger.info(
                "[FX][provider:%s] Yahoo chart parsed symbol=%s rows_seen=%s observations=%s",
                self.source_profile,
                symbol,
                len(timestamps),
                parsed_for_symbol,
            )
        return {
            "observations": observations,
            "warnings": warnings,
            "blockers": blockers,
            "parser_diagnostics": {
                "live_requests_performed": requests_performed,
                "endpoint_url": endpoint_template,
                "rows_seen": rows_seen,
                "observations_parsed": len(observations),
            },
        }


def build_configured_fx_provider(source_profile: str, source_cfg: Mapping[str, Any]) -> FxProvider:
    source_interface = str(source_cfg.get("source_interface") or "")
    source = str(source_cfg.get("source") or "")
    if "cfets" in source_interface or source == "cfets":
        return CfetsRmbFixingProvider(source_profile, source_cfg)
    if "fred" in source_interface or source == "fred":
        return FredFxProvider(source_profile, source_cfg)
    if "ecb" in source_interface or source == "ecb":
        return EcbReferenceFxProvider(source_profile, source_cfg)
    if source_cfg.get("source_type") == "aggregated_public" or source == "aggregated_public":
        return AggregatedPublicFxProvider(source_profile, source_cfg)
    return ConfiguredFxSourceProvider(source_profile, source_cfg)


class ManualFxProvider:
    """Import reviewed observations from an in-memory payload or configured list."""

    source_profile = "manual_verified"

    def __init__(self, observations: Optional[Sequence[Mapping[str, Any]]] = None):
        self.observations = list(observations or [])

    def fetch(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> FxProviderResult:
        series_map = {item.series_id: item for item in series}
        start = _as_date(start_date)
        end = _as_date(end_date)
        observations: List[FxObservation] = []
        for payload in self.observations:
            sid = str(payload.get("series_id") or "").upper()
            obs_date = str(payload.get("observation_date") or "")
            if sid not in series_map or not obs_date:
                continue
            obs_dt = _as_date(obs_date)
            if start and obs_dt and obs_dt < start:
                continue
            if end and obs_dt and obs_dt > end:
                continue
            observations.append(
                FxObservation(
                    series_id=sid,
                    observation_date=obs_date,
                    value=float(payload.get("value")),
                    base_currency=str(payload.get("base_currency") or "").upper(),
                    quote_currency=str(payload.get("quote_currency") or "").upper(),
                    quote_multiplier=float(payload.get("quote_multiplier") or 1.0),
                    source_profile=str(payload.get("source_profile") or self.source_profile),
                    quality_flag=str(payload.get("quality_flag") or "manual_verified"),
                    source_url=str(payload.get("source_url") or ""),
                    publication_time=str(payload.get("publication_time") or ""),
                    revision_id=str(payload.get("revision_id") or "latest"),
                    metadata=dict(payload.get("metadata") or {}),
                )
            )
        return FxProviderResult(
            status="success",
            source_profile=self.source_profile,
            observations=[] if dry_run else observations,
            metadata={"dry_run_observation_count": len(observations)} if dry_run else {},
        )
