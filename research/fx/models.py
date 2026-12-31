"""FX market-data models, constants, pure helpers, defaults, and universe selector."""

from __future__ import annotations

import hashlib
import json
import logging
import math
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Protocol, Sequence

from utils.date_utils import get_shanghai_time


logger = logging.getLogger(__name__)

FX_SYNC_VERSION = "fx_market_data_sync.v1"
FX_DERIVATION_VERSION = "fx_derivation.v1"
FX_CALENDAR_VERSION = "fx_publication_calendar.v1"


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _hash_payload(value: Any) -> str:
    return hashlib.sha256(_json_dumps(value).encode("utf-8")).hexdigest()


def _observation_semantic_hash(value: Mapping[str, Any]) -> str:
    """Hash normalized FX meaning while retaining the provider payload hash as lineage."""
    metadata = value.get("metadata")
    if metadata is None and value.get("metadata_json"):
        try:
            metadata = json.loads(str(value["metadata_json"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            metadata = {}
    metadata = metadata if isinstance(metadata, Mapping) else {}
    return _hash_payload(
        {
            "series_id": str(value.get("series_id") or "").upper(),
            "observation_date": str(value.get("observation_date") or ""),
            "value": float(value.get("value") or 0.0),
            "base_currency": str(value.get("base_currency") or "").upper(),
            "quote_currency": str(value.get("quote_currency") or "").upper(),
            "quote_multiplier": float(value.get("quote_multiplier") or 0.0),
            "source_profile": str(value.get("source_profile") or ""),
            "publication_time": str(value.get("publication_time") or ""),
            "quality_flag": str(value.get("quality_flag") or ""),
            "revision_id": str(value.get("revision_id") or "latest"),
            "source_payload_hash": str(value.get("raw_payload_hash") or ""),
            "lineage_hash": metadata.get("input_hash"),
        }
    )


def _json_safe_scalar(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    payload = {key: row[key] for key in row.keys()}
    payload.pop("row_version", None)
    return payload


def _coerce_bool(value: Any, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() not in {"0", "false", "no", "off", "disabled"}
    return bool(value)


def _normalize_values(value: Any, *, upper: bool = False) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        items = [value]
    else:
        try:
            items = list(value)
        except TypeError:
            items = [value]
    normalized: List[str] = []
    seen: set[str] = set()
    for item in items:
        text = str(item or "").strip()
        if not text:
            continue
        if upper:
            text = text.upper()
        key = text.upper() if upper else text
        if key in seen:
            continue
        seen.add(key)
        normalized.append(text)
    return normalized


def _as_date(value: Optional[str]) -> Optional[date]:
    if not value:
        return None
    return date.fromisoformat(str(value)[:10])


def _metadata_from_payload(payload: Mapping[str, Any]) -> Dict[str, Any]:
    metadata = payload.get("metadata")
    if isinstance(metadata, dict):
        return dict(metadata)
    metadata_json = payload.get("metadata_json")
    if isinstance(metadata_json, dict):
        return dict(metadata_json)
    if isinstance(metadata_json, str) and metadata_json:
        try:
            decoded = json.loads(metadata_json)
            return dict(decoded) if isinstance(decoded, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


@dataclass(frozen=True)
class FxCurrency:
    currency_code: str
    name: str
    country_or_region: str
    currency_type: str
    central_bank: str
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "FxCurrency":
        return cls(
            currency_code=str(payload.get("currency_code") or "").upper(),
            name=str(payload.get("name") or ""),
            country_or_region=str(payload.get("country_or_region") or ""),
            currency_type=str(payload.get("currency_type") or "fiat"),
            central_bank=str(payload.get("central_bank") or ""),
            active=_coerce_bool(payload.get("active"), True),
            metadata=_metadata_from_payload(payload),
        )


@dataclass(frozen=True)
class FxInstrument:
    instrument_id: str
    instrument_type: str
    base_currency: str
    quote_currency: str
    quote_multiplier: float
    market_scope: str
    category: str
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "FxInstrument":
        return cls(
            instrument_id=str(payload.get("instrument_id") or "").upper(),
            instrument_type=str(payload.get("instrument_type") or "currency_pair"),
            base_currency=str(payload.get("base_currency") or "").upper(),
            quote_currency=str(payload.get("quote_currency") or "").upper(),
            quote_multiplier=float(payload.get("quote_multiplier") or 1.0),
            market_scope=str(payload.get("market_scope") or "global"),
            category=str(payload.get("category") or ""),
            active=_coerce_bool(payload.get("active"), True),
            metadata=_metadata_from_payload(payload),
        )


@dataclass(frozen=True)
class FxSeries:
    series_id: str
    instrument_id: str
    source_profile: str
    rate_type: str
    frequency: str
    timezone: str
    publication_lag: str
    quality_policy: str
    start_date: str = ""
    end_date: str = ""
    active: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "FxSeries":
        metadata = _metadata_from_payload(payload)
        for key in ("base_currency", "quote_currency", "quote_multiplier", "instrument_type", "market_scope", "category"):
            if key in payload and key not in metadata:
                metadata[key] = payload.get(key)
        return cls(
            series_id=str(payload.get("series_id") or "").upper(),
            instrument_id=str(payload.get("instrument_id") or "").upper(),
            source_profile=str(payload.get("source_profile") or ""),
            rate_type=str(payload.get("rate_type") or ""),
            frequency=str(payload.get("frequency") or "daily"),
            timezone=str(payload.get("timezone") or "Asia/Shanghai"),
            publication_lag=str(payload.get("publication_lag") or ""),
            quality_policy=str(payload.get("quality_policy") or ""),
            start_date=str(payload.get("start_date") or ""),
            end_date=str(payload.get("end_date") or ""),
            active=_coerce_bool(payload.get("active"), True),
            metadata=metadata,
        )


@dataclass(frozen=True)
class FxDownloadScope:
    scope_id: str
    name: str = ""
    currencies: List[str] = field(default_factory=list)
    instrument_types: List[str] = field(default_factory=list)
    market_scopes: List[str] = field(default_factory=list)
    instrument_ids: List[str] = field(default_factory=list)
    series_ids: List[str] = field(default_factory=list)
    source_profiles: List[str] = field(default_factory=list)
    rate_types: List[str] = field(default_factory=list)
    frequencies: List[str] = field(default_factory=list)
    enabled: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "FxDownloadScope":
        return cls(
            scope_id=str(payload.get("scope_id") or "").strip(),
            name=str(payload.get("name") or payload.get("description") or ""),
            currencies=_normalize_values(payload.get("currencies"), upper=True),
            instrument_types=_normalize_values(payload.get("instrument_types")),
            market_scopes=_normalize_values(payload.get("market_scopes")),
            instrument_ids=_normalize_values(payload.get("instrument_ids"), upper=True),
            series_ids=_normalize_values(payload.get("series_ids"), upper=True),
            source_profiles=_normalize_values(payload.get("source_profiles")),
            rate_types=_normalize_values(payload.get("rate_types")),
            frequencies=_normalize_values(payload.get("frequencies")),
            enabled=_coerce_bool(payload.get("enabled"), True),
            metadata=dict(payload.get("metadata") or {}),
        )

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class FxUniverseSelection:
    requested: Dict[str, Any]
    resolved_scope: Dict[str, Any]
    currencies: List[str]
    instrument_types: List[str]
    market_scopes: List[str]
    instrument_ids: List[str]
    series_ids: List[str]
    source_profiles: List[str]
    rate_types: List[str]
    frequencies: List[str]
    blockers: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def status(self) -> str:
        return "blocked" if self.blockers else "success"

    def as_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "requested": self.requested,
            "resolved_scope": self.resolved_scope,
            "currencies": self.currencies,
            "instrument_types": self.instrument_types,
            "market_scopes": self.market_scopes,
            "instrument_ids": self.instrument_ids,
            "series_ids": self.series_ids,
            "source_profiles": self.source_profiles,
            "rate_types": self.rate_types,
            "frequencies": self.frequencies,
            "blockers": self.blockers,
            "warnings": self.warnings,
        }


@dataclass(frozen=True)
class FxObservation:
    series_id: str
    observation_date: str
    value: float
    base_currency: str
    quote_currency: str
    quote_multiplier: float
    source_profile: str
    quality_flag: str
    source_url: str = ""
    publication_time: str = ""
    revision_id: str = "latest"
    metadata: Dict[str, Any] = field(default_factory=dict)
    raw_payload_hash: str = ""
    ingestion_run_id: Optional[int] = None

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class FxProviderResult:
    status: str
    source_profile: str
    observations: List[FxObservation] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    blockers: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)


class FxProvider(Protocol):
    source_profile: str

    def fetch(
        self,
        *,
        series: Sequence[FxSeries],
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> FxProviderResult:
        ...


def default_fx_currencies(module_cfg: Optional[Mapping[str, Any]] = None) -> List[FxCurrency]:
    cfg = module_cfg or {}
    items = cfg.get("currencies") if isinstance(cfg, Mapping) else None
    if items:
        return [FxCurrency.from_dict(item) for item in items]
    return [
        FxCurrency("CNY", "Chinese Yuan Onshore", "Mainland China", "fiat", "PBOC"),
        FxCurrency("CNH", "Chinese Yuan Offshore", "Offshore RMB", "offshore_fiat", "PBOC"),
        FxCurrency("USD", "US Dollar", "United States", "fiat", "Federal Reserve"),
        FxCurrency("EUR", "Euro", "Euro Area", "fiat", "ECB"),
        FxCurrency("JPY", "Japanese Yen", "Japan", "fiat", "Bank of Japan"),
    ]


def default_fx_instruments(module_cfg: Optional[Mapping[str, Any]] = None) -> List[FxInstrument]:
    cfg = module_cfg or {}
    items = cfg.get("instruments") if isinstance(cfg, Mapping) else None
    if items:
        return [FxInstrument.from_dict(item) for item in items]
    return [
        FxInstrument("FX.USD_CNY", "currency_pair", "USD", "CNY", 1.0, "onshore", "rmb"),
        FxInstrument("FX.EUR_CNY", "currency_pair", "EUR", "CNY", 1.0, "onshore", "rmb"),
        FxInstrument("FX.JPY_CNY", "currency_pair", "JPY", "CNY", 100.0, "onshore", "rmb"),
        FxInstrument("FX.USD_CNH", "currency_pair", "USD", "CNH", 1.0, "offshore", "rmb"),
        FxInstrument("FX.EUR_CNH", "currency_pair", "EUR", "CNH", 1.0, "offshore", "cross_rate"),
        FxInstrument("FX.JPY_CNH", "currency_pair", "JPY", "CNH", 100.0, "offshore", "cross_rate"),
        FxInstrument("FXI.DXY", "currency_index", "USD", "", 1.0, "global", "dollar_index"),
        FxInstrument("FXI.USD_TRADE_WEIGHTED", "currency_index", "USD", "", 1.0, "global", "dollar_index"),
    ]


def default_fx_series(module_cfg: Optional[Mapping[str, Any]] = None) -> List[FxSeries]:
    cfg = module_cfg or {}
    items = cfg.get("series") if isinstance(cfg, Mapping) else None
    if items:
        return [FxSeries.from_dict(item) for item in items]
    return [
        FxSeries("FX.USD_CNY.CFETS.MID.DAILY", "FX.USD_CNY", "cfets_rmb_fixing", "mid", "daily", "Asia/Shanghai", "same_day", "official_required"),
        FxSeries("FX.EUR_CNY.CFETS.MID.DAILY", "FX.EUR_CNY", "cfets_rmb_fixing", "mid", "daily", "Asia/Shanghai", "same_day", "official_required"),
        FxSeries("FX.JPY_CNY.CFETS.MID.DAILY", "FX.JPY_CNY", "cfets_rmb_fixing", "mid", "daily", "Asia/Shanghai", "same_day", "official_required"),
        FxSeries("FX.USD_CNH.MARKET.SPOT.DAILY", "FX.USD_CNH", "cnh_market_aggregated_public", "spot", "daily", "Asia/Hong_Kong", "same_day", "aggregated_public_allowed"),
        FxSeries("FX.EUR_CNH.MARKET.SPOT.DAILY", "FX.EUR_CNH", "cnh_market_aggregated_public", "spot", "daily", "Asia/Hong_Kong", "same_day", "aggregated_public_allowed"),
        FxSeries("FX.JPY_CNH.MARKET.SPOT.DAILY", "FX.JPY_CNH", "cnh_market_aggregated_public", "spot", "daily", "Asia/Hong_Kong", "same_day", "aggregated_public_allowed"),
        FxSeries("FX.EUR_CNH.DERIVED.DAILY", "FX.EUR_CNH", "fx_derived_cross", "derived_cross", "daily", "Asia/Hong_Kong", "same_day", "derived_from_governed_sources"),
        FxSeries("FX.JPY_CNH.DERIVED.DAILY", "FX.JPY_CNH", "fx_derived_cross", "derived_cross", "daily", "Asia/Hong_Kong", "same_day", "derived_from_governed_sources"),
        FxSeries("FXI.DXY.ICE.DAILY", "FXI.DXY", "ice_dxy_official", "index_close", "daily", "America/New_York", "same_day", "official_access_required", active=False),
        FxSeries("FXI.USD_TRADE_WEIGHTED.FRED.DAILY", "FXI.USD_TRADE_WEIGHTED", "fred_trade_weighted_dollar", "index_close", "daily", "America/New_York", "next_business_day", "official_public_dataset"),
    ]


class FxUniverseSelector:
    """Resolve configured FX scopes into concrete local series targets."""

    def __init__(self, module_cfg: Optional[Mapping[str, Any]] = None, storage: Optional["FxStorageManager"] = None):
        self.module_cfg: Mapping[str, Any] = module_cfg or {}
        self.storage = storage
        self.currencies = self._load_currencies()
        self.instruments = self._load_instruments()
        self.series = self._load_series()
        self.scope_map = {
            scope.scope_id: scope
            for scope in [
                FxDownloadScope.from_dict(item)
                for item in (self.module_cfg.get("download_scopes") or [])
                if isinstance(item, Mapping)
            ]
            if scope.scope_id
        }

    def resolve(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        currencies: Optional[Sequence[str]] = None,
        instrument_types: Optional[Sequence[str]] = None,
        market_scopes: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        source_profiles: Optional[Sequence[str]] = None,
        rate_types: Optional[Sequence[str]] = None,
        frequencies: Optional[Sequence[str]] = None,
    ) -> FxUniverseSelection:
        requested_scope_ids = _normalize_values(scope_ids or scope_id)
        if not requested_scope_ids:
            default_scope_id = ((self.module_cfg.get("universe") or {}).get("default_scope_id") or "")
            requested_scope_ids = _normalize_values(default_scope_id)
        requested = {
            "scope_ids": requested_scope_ids,
            "currencies": _normalize_values(currencies, upper=True),
            "instrument_types": _normalize_values(instrument_types),
            "market_scopes": _normalize_values(market_scopes),
            "instrument_ids": _normalize_values(instrument_ids, upper=True),
            "series_ids": _normalize_values(series_ids, upper=True),
            "source_profiles": _normalize_values(source_profiles),
            "rate_types": _normalize_values(rate_types),
            "frequencies": _normalize_values(frequencies),
        }
        blockers: List[str] = []
        warnings: List[str] = []
        selected_scope_payloads: List[Dict[str, Any]] = []
        selected_series_ids: List[str] = []

        for sid in requested_scope_ids:
            scope = self.scope_map.get(sid)
            if scope is None:
                blockers.append(f"unknown_fx_scope:{sid}")
                continue
            if not scope.enabled:
                blockers.append(f"disabled_fx_scope:{sid}")
                continue
            selected_scope_payloads.append(scope.as_dict())
            selected_series_ids.extend(self._filter_series(
                currencies=scope.currencies,
                instrument_types=scope.instrument_types,
                market_scopes=scope.market_scopes,
                instrument_ids=scope.instrument_ids,
                series_ids=scope.series_ids,
                source_profiles=scope.source_profiles,
                rate_types=scope.rate_types,
                frequencies=scope.frequencies,
            ))

        if not requested_scope_ids:
            selected_series_ids = [item.series_id for item in self.series if item.active]

        explicit_series_ids = requested["series_ids"]
        if explicit_series_ids:
            selected_series_ids = [sid for sid in explicit_series_ids if sid in {item.series_id for item in self.series if item.active}]
        else:
            selected_series_ids = self._filter_series(
                base_series_ids=selected_series_ids,
                currencies=requested["currencies"],
                instrument_types=requested["instrument_types"],
                market_scopes=requested["market_scopes"],
                instrument_ids=requested["instrument_ids"],
                source_profiles=requested["source_profiles"],
                rate_types=requested["rate_types"],
                frequencies=requested["frequencies"],
            )

        selected_series_ids = sorted(dict.fromkeys(selected_series_ids))
        selected_series = [item for item in self.series if item.series_id in set(selected_series_ids)]
        instrument_by_id = {item.instrument_id: item for item in self.instruments}
        selected_instruments = [
            instrument_by_id[item.instrument_id]
            for item in selected_series
            if item.instrument_id in instrument_by_id
        ]
        if not selected_series_ids and not blockers:
            blockers.append("empty_fx_download_scope")

        return FxUniverseSelection(
            requested=requested,
            resolved_scope={
                "scope_ids": requested_scope_ids,
                "scope_payloads": selected_scope_payloads,
            },
            currencies=sorted({
                currency
                for instrument in selected_instruments
                for currency in (instrument.base_currency, instrument.quote_currency)
                if currency
            }),
            instrument_types=sorted({item.instrument_type for item in selected_instruments if item.instrument_type}),
            market_scopes=sorted({item.market_scope for item in selected_instruments if item.market_scope}),
            instrument_ids=sorted({item.instrument_id for item in selected_instruments}),
            series_ids=selected_series_ids,
            source_profiles=sorted({item.source_profile for item in selected_series if item.source_profile}),
            rate_types=sorted({item.rate_type for item in selected_series if item.rate_type}),
            frequencies=sorted({item.frequency for item in selected_series if item.frequency}),
            blockers=blockers,
            warnings=warnings,
        )

    def _filter_series(
        self,
        *,
        base_series_ids: Optional[Sequence[str]] = None,
        currencies: Optional[Sequence[str]] = None,
        instrument_types: Optional[Sequence[str]] = None,
        market_scopes: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        source_profiles: Optional[Sequence[str]] = None,
        rate_types: Optional[Sequence[str]] = None,
        frequencies: Optional[Sequence[str]] = None,
    ) -> List[str]:
        currency_filter = set(_normalize_values(currencies, upper=True))
        instrument_type_filter = set(_normalize_values(instrument_types))
        market_scope_filter = set(_normalize_values(market_scopes))
        instrument_id_filter = set(_normalize_values(instrument_ids, upper=True))
        series_id_filter = set(_normalize_values(series_ids, upper=True))
        source_profile_filter = set(_normalize_values(source_profiles))
        rate_type_filter = set(_normalize_values(rate_types))
        frequency_filter = set(_normalize_values(frequencies))
        base_filter = set(_normalize_values(base_series_ids, upper=True)) if base_series_ids else None
        instrument_by_id = {item.instrument_id: item for item in self.instruments}
        result: List[str] = []
        for item in self.series:
            if not item.active:
                continue
            instrument = instrument_by_id.get(item.instrument_id)
            if instrument is None or not instrument.active:
                continue
            if base_filter is not None and item.series_id not in base_filter:
                continue
            if series_id_filter and item.series_id not in series_id_filter:
                continue
            if instrument_id_filter and item.instrument_id not in instrument_id_filter:
                continue
            if currency_filter and instrument.base_currency not in currency_filter and instrument.quote_currency not in currency_filter:
                continue
            if instrument_type_filter and instrument.instrument_type not in instrument_type_filter and "all" not in instrument_type_filter:
                continue
            if market_scope_filter and instrument.market_scope not in market_scope_filter and "all" not in market_scope_filter:
                continue
            if source_profile_filter and item.source_profile not in source_profile_filter:
                continue
            if rate_type_filter and item.rate_type not in rate_type_filter and "all" not in rate_type_filter:
                continue
            if frequency_filter and item.frequency not in frequency_filter and "all" not in frequency_filter:
                continue
            result.append(item.series_id)
        return result

    def _load_currencies(self) -> List[FxCurrency]:
        if self.storage is not None:
            rows = self.storage.list_currencies(active_only=False)
            if rows:
                return [FxCurrency.from_dict(row) for row in rows]
        return default_fx_currencies(self.module_cfg)

    def _load_instruments(self) -> List[FxInstrument]:
        if self.storage is not None:
            rows = self.storage.list_instruments(active_only=False)
            if rows:
                return [FxInstrument.from_dict(row) for row in rows]
        return default_fx_instruments(self.module_cfg)

    def _load_series(self) -> List[FxSeries]:
        if self.storage is not None:
            rows = self.storage.list_series(active_only=False)
            if rows:
                return [FxSeries.from_dict(row) for row in rows]
        return default_fx_series(self.module_cfg)
