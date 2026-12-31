"""Futures download-scope and universe selector."""

from __future__ import annotations

from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.models import (
    FuturesDownloadScope,
    FuturesInstrument,
    FuturesSeries,
    FuturesUniverseSelection,
)
from research.futures.policies import _normalize_scope_values
from research.futures.registry import (
    _configured_futures_exchanges,
    default_futures_registry,
)


class FuturesUniverseSelector:
    """Resolve configured futures download scopes into concrete local targets."""

    def __init__(
        self,
        module_cfg: Optional[Dict[str, Any]] = None,
        storage: Optional["FuturesStorageManager"] = None,
    ):
        self.module_cfg = module_cfg or {}
        self.storage = storage
        self.registry = default_futures_registry(self.module_cfg)
        self.instruments = self._load_instruments()
        self.series = self._load_series()
        self.scope_map = self._load_scope_map()

    def resolve(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        exchanges: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        series_types: Optional[Sequence[str]] = None,
    ) -> FuturesUniverseSelection:
        normalized_scope_ids = _normalize_scope_values(scope_ids or scope_id)
        requested = {
            "scope_ids": normalized_scope_ids,
            "exchanges": _normalize_scope_values(exchanges, upper=True),
            "categories": _normalize_scope_values(categories),
            "instrument_ids": _normalize_scope_values(instrument_ids, upper=True),
            "series_ids": _normalize_scope_values(series_ids, upper=True),
            "series_types": _normalize_scope_values(series_types),
        }
        blockers: List[str] = []
        warnings: List[str] = []
        selected_series_ids: List[str] = []
        selected_scope_payloads: List[Dict[str, Any]] = []

        scopes = self._resolve_requested_scopes(normalized_scope_ids, blockers)
        if scopes:
            seen: set[str] = set()
            overlap: set[str] = set()
            for scope in scopes:
                selected_scope_payloads.append(scope.as_dict())
                scope_selection = self._resolve_single_scope(scope, requested, apply_explicit_filters=True)
                if scope_selection.blockers:
                    blockers.extend(scope_selection.blockers)
                for sid in scope_selection.series_ids:
                    if sid in seen:
                        overlap.add(sid)
                    seen.add(sid)
                    selected_series_ids.append(sid)
            if overlap:
                warnings.append(f"overlapping_futures_scopes:{','.join(sorted(overlap)[:20])}")
        else:
            base_scope = FuturesDownloadScope(
                scope_id="explicit" if any(requested.values()) else "all_active",
                exchanges=requested["exchanges"] or ["all"],
                categories=requested["categories"] or ["all"],
                instrument_ids=requested["instrument_ids"],
                series_ids=requested["series_ids"],
                series_types=requested["series_types"] or self._default_series_types(),
            )
            selected_scope_payloads.append(base_scope.as_dict())
            scope_selection = self._resolve_single_scope(base_scope, requested, apply_explicit_filters=False)
            blockers.extend(scope_selection.blockers)
            selected_series_ids.extend(scope_selection.series_ids)

        selected_series_keys = sorted({item.upper() for item in selected_series_ids})
        series_by_id = {item.series_id.upper(): item for item in self.series}
        selected_series = [series_by_id[sid] for sid in selected_series_keys if sid in series_by_id]
        instrument_by_id = {item.instrument_id.upper(): item for item in self.instruments}
        selected_instrument_ids = sorted({item.instrument_id.upper() for item in selected_series})
        selected_instruments = [
            instrument_by_id[item_id]
            for item_id in selected_instrument_ids
            if item_id in instrument_by_id
        ]
        resolved_exchanges = sorted({item.exchange.upper() for item in selected_instruments if item.exchange})
        resolved_categories = sorted({item.category for item in selected_instruments if item.category})
        resolved_series_types = sorted({item.series_type for item in selected_series if item.series_type})
        resolved_series_ids = sorted({item.series_id for item in selected_series})
        if not blockers and not resolved_series_ids:
            blockers.append("empty_futures_download_scope")
        return FuturesUniverseSelection(
            requested=requested,
            resolved_scope={
                "scope_ids": normalized_scope_ids,
                "scopes": selected_scope_payloads,
            },
            exchanges=resolved_exchanges,
            categories=resolved_categories,
            instrument_ids=selected_instrument_ids,
            series_ids=resolved_series_ids,
            series_types=resolved_series_types,
            blockers=sorted(set(blockers)),
            warnings=sorted(set(warnings)),
        )

    def _resolve_requested_scopes(
        self,
        scope_ids: Sequence[str],
        blockers: List[str],
    ) -> List[FuturesDownloadScope]:
        scopes: List[FuturesDownloadScope] = []
        for scope_id in scope_ids:
            scope = self.scope_map.get(scope_id)
            if scope is None:
                blockers.append(f"invalid_futures_scope:{scope_id}")
                continue
            if not scope.enabled:
                blockers.append(f"disabled_futures_scope:{scope_id}")
                continue
            scopes.append(scope)
        return scopes

    def _resolve_single_scope(
        self,
        scope: FuturesDownloadScope,
        requested: Dict[str, List[str]],
        *,
        apply_explicit_filters: bool,
    ) -> FuturesUniverseSelection:
        blockers: List[str] = []
        exchange_filter = self._intersect_or_override(
            scope.exchanges or ["all"],
            requested["exchanges"],
            upper=True,
            apply_explicit_filters=apply_explicit_filters,
        )
        category_filter = self._intersect_or_override(
            scope.categories or ["all"],
            requested["categories"],
            apply_explicit_filters=apply_explicit_filters,
        )
        instrument_filter = self._intersect_or_override(
            scope.instrument_ids,
            requested["instrument_ids"],
            upper=True,
            apply_explicit_filters=apply_explicit_filters,
        )
        series_filter = self._intersect_or_override(
            scope.series_ids,
            requested["series_ids"],
            upper=True,
            apply_explicit_filters=apply_explicit_filters,
        )
        series_type_filter = self._intersect_or_override(
            scope.series_types or self._default_series_types(),
            requested["series_types"],
            apply_explicit_filters=apply_explicit_filters,
        )
        exchanges = self._expand_exchanges(exchange_filter, blockers)
        categories = self._expand_categories(category_filter, exchanges, blockers)

        instrument_by_id = {item.instrument_id.upper(): item for item in self.instruments}
        valid_instrument_ids = set(instrument_by_id)
        invalid_instruments = sorted(set(instrument_filter) - valid_instrument_ids)
        blockers.extend(f"invalid_futures_instrument:{item}" for item in invalid_instruments)

        selected_instruments = [
            item for item in self.instruments
            if item.active
            and item.exchange.upper() in exchanges
            and item.category in categories
            and (not instrument_filter or item.instrument_id.upper() in set(instrument_filter))
        ]
        selected_instrument_ids = {item.instrument_id.upper() for item in selected_instruments}

        series_by_id = {item.series_id.upper(): item for item in self.series}
        valid_series_ids = set(series_by_id)
        invalid_series = sorted(set(series_filter) - valid_series_ids)
        blockers.extend(f"invalid_futures_series:{item}" for item in invalid_series)

        selected_series = [
            item for item in self.series
            if item.active
            and item.instrument_id.upper() in selected_instrument_ids
            and (not series_type_filter or item.series_type in set(series_type_filter))
            and (not series_filter or item.series_id.upper() in set(series_filter))
        ]
        return FuturesUniverseSelection(
            requested=scope.as_dict(),
            resolved_scope=scope.as_dict(),
            exchanges=sorted(exchanges),
            categories=sorted(categories),
            instrument_ids=sorted(selected_instrument_ids),
            series_ids=sorted({item.series_id for item in selected_series}),
            series_types=sorted({item.series_type for item in selected_series}),
            blockers=blockers,
            warnings=[],
        )

    def _expand_exchanges(self, values: Sequence[str], blockers: List[str]) -> set[str]:
        configured = set(_configured_futures_exchanges(self.module_cfg))
        if not values or "all" in {item.lower() for item in values}:
            return configured
        requested = {item.upper() for item in values}
        invalid = sorted(requested - configured)
        blockers.extend(f"invalid_futures_exchange:{item}" for item in invalid)
        return requested & configured

    def _expand_categories(
        self,
        values: Sequence[str],
        exchanges: set[str],
        blockers: List[str],
    ) -> set[str]:
        categories_for_exchange = {
            item.category
            for item in self.instruments
            if item.active and item.exchange.upper() in exchanges
        }
        all_categories = {item.category for item in self.registry.get("categories", [])}
        if not values or "all" in {item.lower() for item in values}:
            return categories_for_exchange
        requested = set(values)
        invalid = sorted(requested - all_categories)
        blockers.extend(f"invalid_futures_category:{item}" for item in invalid)
        return requested & categories_for_exchange

    def _intersect_or_override(
        self,
        base_values: Sequence[str],
        explicit_values: Sequence[str],
        *,
        upper: bool = False,
        apply_explicit_filters: bool,
    ) -> List[str]:
        base = _normalize_scope_values(base_values, upper=upper)
        explicit = _normalize_scope_values(explicit_values, upper=upper)
        if not apply_explicit_filters or not explicit:
            return base
        if not base or "all" in {item.lower() for item in base}:
            return explicit
        if "all" in {item.lower() for item in explicit}:
            return base
        return sorted(set(base) & set(explicit))

    def _default_series_types(self) -> List[str]:
        universe_cfg = self.module_cfg.get("universe") if isinstance(self.module_cfg.get("universe"), dict) else {}
        values = _normalize_scope_values(universe_cfg.get("default_series_types"))
        return values or ["main_continuous"]

    def _load_scope_map(self) -> Dict[str, FuturesDownloadScope]:
        raw_scopes = self.module_cfg.get("download_scopes") or []
        if isinstance(raw_scopes, dict):
            raw_scopes = [
                {"scope_id": key, **value}
                for key, value in raw_scopes.items()
                if isinstance(value, dict)
            ]
        scopes: Dict[str, FuturesDownloadScope] = {}
        for payload in raw_scopes:
            if not isinstance(payload, dict):
                continue
            scope = FuturesDownloadScope.from_dict(payload)
            if scope.scope_id:
                scopes[scope.scope_id] = scope
        return scopes

    def _load_instruments(self) -> List[FuturesInstrument]:
        instruments_by_id: Dict[str, FuturesInstrument] = {
            item.instrument_id.upper(): item
            for item in (self.registry.get("instruments") or [])
        }
        if self.storage is not None:
            for payload in self.storage.list_instruments(active_only=True):
                item = FuturesInstrument(
                    instrument_id=str(payload["instrument_id"]),
                    symbol=str(payload["symbol"]),
                    name=str(payload.get("name") or payload["symbol"]),
                    exchange=str(payload.get("exchange") or ""),
                    category=str(payload.get("category") or "commodity"),
                    currency=str(payload.get("currency") or "CNY"),
                    unit=str(payload.get("unit") or ""),
                    priority=str(payload.get("priority") or "P0"),
                    active=bool(payload.get("active", True)),
                    source_profiles=list(payload.get("source_profiles") or []),
                    metadata=dict(payload.get("metadata") or {}),
                )
                instruments_by_id[item.instrument_id.upper()] = item
        return list(instruments_by_id.values())

    def _load_series(self) -> List[FuturesSeries]:
        series_by_id: Dict[str, FuturesSeries] = {
            item.series_id.upper(): item
            for item in (self.registry.get("series") or [])
        }
        if self.storage is not None:
            for payload in self.storage.list_series(active_only=True):
                item = FuturesSeries(
                    series_id=str(payload["series_id"]),
                    instrument_id=str(payload["instrument_id"]),
                    symbol=str(payload.get("symbol") or ""),
                    series_type=str(payload.get("series_type") or "main_continuous"),
                    source_profile=str(payload.get("source_profile") or "akshare_futures"),
                    source=str(payload.get("source") or "akshare"),
                    source_mode=str(payload.get("source_mode") or "direct"),
                    source_interface=str(payload.get("source_interface") or "futures_zh_daily_sina"),
                    construction_method=str(payload.get("construction_method") or "source_native"),
                    currency=str(payload.get("currency") or "CNY"),
                    unit=str(payload.get("unit") or ""),
                    priority=str(payload.get("priority") or "P0"),
                    active=bool(payload.get("active", True)),
                    metadata=dict(payload.get("metadata") or {}),
                )
                series_by_id[item.series_id.upper()] = item
        return list(series_by_id.values())
