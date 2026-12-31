"""Futures product master-discovery adapters and governance service."""

from __future__ import annotations

from dataclasses import asdict
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Protocol,
    Sequence,
)

from research.futures.constants import (
    EXTRA_DISCOVERY_KNOWN_PRODUCTS,
    FUTURES_CALENDAR_QUALITY_RANK,
    logger,
)
from research.futures.models import (
    FuturesMasterDiscoveryCandidate,
    FuturesProductSpec,
    FuturesUniverseSelection,
)
from research.futures.policies import (
    _date_key,
    _float_or_none,
    make_futures_instrument_id,
    make_futures_series_id,
)
from research.futures.registry import (
    _configured_futures_exchanges,
    default_futures_registry,
)
from research.futures.repository import FuturesStorageManager
from research.futures.universe import FuturesUniverseSelector
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time


class FuturesMasterDiscoveryAdapter(Protocol):
    """Exchange-specific enrichment adapter for futures master discovery."""

    exchange: str

    def discover_from_daily_rows(
        self,
        rows: Sequence[Any],
        *,
        trade_date: str,
        known_symbols: set[str],
    ) -> List[FuturesMasterDiscoveryCandidate]:
        ...

    def enrich_candidate(
        self,
        candidate: FuturesMasterDiscoveryCandidate,
    ) -> FuturesMasterDiscoveryCandidate:
        ...


class ConfiguredProductMasterDiscoveryAdapter:
    """Configured product discovery adapter shared by futures exchanges.

    The adapter never guesses critical master-data fields. It discovers unknown
    varieties from official daily rows for every enabled exchange, then enriches
    candidates only from configured or built-in product metadata.
    """

    def __init__(
        self,
        exchange: str,
        config: Optional[Dict[str, Any]] = None,
        *,
        built_in_products: Optional[Dict[str, Dict[str, Any]]] = None,
        product_specs: Optional[Dict[str, FuturesProductSpec]] = None,
    ):
        self.exchange = str(exchange or "").upper()
        cfg = dict(config or {})
        configured_products = cfg.get("known_products") or {}
        self.known_products: Dict[str, Dict[str, Any]] = {}
        for symbol, payload in dict(built_in_products or {}).items():
            symbol_key = str(symbol or "").upper()
            if not symbol_key:
                continue
            self.known_products[symbol_key] = self._with_field_sources(
                dict(payload),
                source_type="governed_rule_metadata",
                source_ref=str((payload or {}).get("source_url") or "built_in_default_futures_registry"),
                quality_flag="governed_rule_seed",
            )
        for symbol, payload in dict(configured_products or {}).items():
            symbol_key = str(symbol or "").upper()
            if not symbol_key:
                continue
            self.known_products[symbol_key] = self._with_field_sources(
                {
                    **dict(self.known_products.get(symbol_key) or {}),
                    **dict(payload or {}),
                },
                source_type="governed_rule_metadata",
                source_ref=str((payload or {}).get("source_url") or "config/11_futures.json"),
                quality_flag="governed_rule_verified",
            )
        for symbol, spec in dict(product_specs or {}).items():
            symbol_key = str(symbol or spec.symbol or "").upper()
            if not symbol_key:
                continue
            spec_payload = asdict(spec)
            existing = self.known_products.get(symbol_key, {})
            existing_field_sources = dict(existing.get("_field_sources") or {})
            merged = {key: value for key, value in existing.items() if value not in (None, "", [])}
            for key, value in spec_payload.items():
                if value not in (None, "", []):
                    merged[key] = value
            merged["official_product_spec"] = spec_payload
            field_sources = {}
            for field_name in (
                "name",
                "category",
                "currency",
                "unit",
                "contract_multiplier",
                "tick_size",
            ):
                existing_value = existing.get(field_name)
                spec_value = spec_payload.get(field_name)
                if spec_value not in (None, "", []):
                    field_sources[field_name] = (spec.field_sources or {}).get(field_name) or self._field_source(
                        source_type="official_product_spec",
                        source_ref=str(spec.source_interface or spec.source_url or "official_product_spec"),
                        quality_flag=str(spec.quality_flag or "official_product_spec_partial"),
                    )
                elif existing_value not in (None, "", []):
                    field_sources[field_name] = existing_field_sources.get(field_name) or self._field_source(
                        source_type="governed_rule_metadata",
                        source_ref=str(existing.get("source_url") or "config/11_futures.json"),
                        quality_flag="governed_rule_verified",
                    )
            merged["_field_sources"] = field_sources
            self.known_products[symbol_key] = merged
        self.official_product_rules = bool(cfg.get("official_product_rules", True))
        self.official_announcements = bool(cfg.get("official_announcements", True))

    @staticmethod
    def _field_source(
        *,
        source_type: str,
        source_ref: str,
        quality_flag: str,
    ) -> Dict[str, str]:
        return {
            "source_type": source_type,
            "source_ref": source_ref,
            "quality_flag": quality_flag,
        }

    @classmethod
    def _with_field_sources(
        cls,
        payload: Dict[str, Any],
        *,
        source_type: str,
        source_ref: str,
        quality_flag: str,
    ) -> Dict[str, Any]:
        field_sources = dict(payload.get("_field_sources") or {})
        for field_name in (
            "name",
            "category",
            "currency",
            "unit",
            "contract_multiplier",
            "tick_size",
        ):
            if payload.get(field_name) not in (None, ""):
                field_sources.setdefault(
                    field_name,
                    cls._field_source(
                        source_type=source_type,
                        source_ref=source_ref,
                        quality_flag=quality_flag,
                    ),
                )
        payload["_field_sources"] = field_sources
        return payload

    def discover_from_daily_rows(
        self,
        rows: Sequence[Any],
        *,
        trade_date: str,
        known_symbols: set[str],
    ) -> List[FuturesMasterDiscoveryCandidate]:
        grouped: Dict[str, List[str]] = {}
        names_by_variety: Dict[str, str] = {}
        for row in rows:
            variety = str(getattr(row, "variety", "") or "").strip().upper()
            contract = str(getattr(row, "contract", "") or "").strip().upper()
            if not variety or variety in known_symbols:
                continue
            raw_payload = getattr(row, "raw_payload", None)
            candidate_name = self._name_from_raw_payload(raw_payload)
            if candidate_name and variety not in names_by_variety:
                names_by_variety[variety] = candidate_name
            if contract:
                grouped.setdefault(variety, []).append(contract)
            else:
                grouped.setdefault(variety, [])
        from research.futures.master_governance import (
            FuturesMasterGovernanceService,
        )

        candidates: List[FuturesMasterDiscoveryCandidate] = []
        for variety, contracts in sorted(grouped.items()):
            instrument_id = make_futures_instrument_id(variety, self.exchange)
            candidate = FuturesMasterDiscoveryCandidate(
                discovery_id=f"{self.exchange}:{variety}",
                exchange=self.exchange,
                variety_symbol=variety,
                candidate_instrument_id=instrument_id,
                candidate_series_id=make_futures_series_id(instrument_id),
                first_seen_trade_date=trade_date,
                last_seen_trade_date=trade_date,
                observed_contracts=list(dict.fromkeys(contracts))[:50],
                evidence={
                    "source_profile": FuturesMasterGovernanceService.source_profile,
                    "source_interface": getattr(rows[0], "source_interface", "") if rows else "",
                    "observed_trade_dates": [trade_date],
                    "official_product_rules_enabled": self.official_product_rules,
                    "official_announcements_enabled": self.official_announcements,
                    "adapter": "configured_product_master_discovery.v1",
                    "official_daily_variety_name": names_by_variety.get(variety, ""),
                },
                metadata={
                    "discovered_from": "official_daily_rows",
                    "official_daily_variety_name": names_by_variety.get(variety, ""),
                },
            )
            candidates.append(self.enrich_candidate(candidate))
        return candidates

    @staticmethod
    def _name_from_raw_payload(raw_payload: Any) -> str:
        if not isinstance(raw_payload, dict):
            return ""
        for key in (
            "variety",
            "品种名称",
            "productName",
            "product_name",
            "varietyName",
            "variety_name",
            "PRODUCTNAME",
            "PRODUCTGROUPNAME",
            "PRODUCTID",
        ):
            value = str(raw_payload.get(key) or "").strip()
            if value and "小计" not in value and "总计" not in value:
                return value
        return ""

    def enrich_candidate(
        self,
        candidate: FuturesMasterDiscoveryCandidate,
    ) -> FuturesMasterDiscoveryCandidate:
        product = self.known_products.get(candidate.variety_symbol.upper())
        if not product:
            official_name = str((candidate.metadata or {}).get("official_daily_variety_name") or "").strip()
            evidence = {
                **dict(candidate.evidence or {}),
                "enrichment_status": (
                    "official_daily_name_only"
                    if official_name
                    else "configured_product_metadata_missing"
                ),
            }
            return FuturesMasterDiscoveryCandidate(
                **{
                    **asdict(candidate),
                    "candidate_name": official_name,
                    "evidence": evidence,
                    "confidence_score": 0.35,
                    "quality_flag": "discovered_unverified",
                    "review_status": "pending",
                }
            )
        category = str(product.get("category") or "")
        currency = str(product.get("currency") or "CNY")
        unit = str(product.get("unit") or "")
        source_payload = product.get("official_product_spec") or {}
        official_name = str((candidate.metadata or {}).get("official_daily_variety_name") or "").strip()
        name = str(
            product.get("name")
            or (source_payload.get("name") if isinstance(source_payload, dict) else "")
            or official_name
            or ""
        )
        required_complete = bool(name and category and currency and unit)
        field_sources = dict(product.get("_field_sources") or {})
        if official_name and not field_sources.get("name"):
            field_sources["name"] = self._field_source(
                source_type="official_daily_rows",
                source_ref=str((candidate.evidence or {}).get("source_interface") or "official_daily_rows"),
                quality_flag="official_daily_name_evidence",
            )
        missing_required_fields = [
            field_name
            for field_name, value in (
                ("name", name),
                ("category", category),
                ("currency", currency),
                ("unit", unit),
            )
            if value in (None, "")
        ]
        if source_payload:
            enrichment_status = (
                "official_product_spec_complete"
                if required_complete
                else "official_product_spec_partial"
            )
            metadata_source = str(
                source_payload.get("source_interface")
                or source_payload.get("source_url")
                or "official_product_spec"
            )
        else:
            enrichment_status = "configured_product_metadata"
            metadata_source = str(product.get("source_url") or "config/11_futures.json or built_in_seed")
        evidence = {
            **dict(candidate.evidence or {}),
            "enrichment_status": enrichment_status,
            "metadata_source": metadata_source,
            "field_sources": {
                key: value for key, value in field_sources.items()
                if key in {"name", "category", "currency", "unit", "contract_multiplier", "tick_size"}
            },
            "missing_required_fields": missing_required_fields,
            "name_source": (
                str((field_sources.get("name") or {}).get("source_type") or "")
                if field_sources.get("name")
                else "official_product_spec"
                if isinstance(source_payload, dict) and source_payload.get("name")
                else "official_daily_rows"
                if official_name
                else "missing"
            ),
        }
        lineage_keys = (
            "legacy_product",
            "legacy_product_name",
            "successor_family",
            "primary_chronological_successor",
            "oilseed_import_soybean_successor",
            "lineage_note",
        )
        lineage_metadata = {
            key: product.get(key)
            for key in lineage_keys
            if product.get(key) not in (None, "", [])
        }
        if lineage_metadata:
            evidence["product_lineage"] = lineage_metadata
        if source_payload:
            evidence["official_product_spec"] = {
                key: source_payload.get(key)
                for key in (
                    "source_profile",
                    "source_interface",
                    "source_url",
                    "quality_flag",
                    "evidence",
                )
                if source_payload.get(key)
            }
        return FuturesMasterDiscoveryCandidate(
            **{
                **asdict(candidate),
                "candidate_name": name,
                "candidate_category": category,
                "candidate_currency": currency,
                "candidate_unit": unit,
                "contract_multiplier": _float_or_none(product.get("contract_multiplier")),
                "tick_size": _float_or_none(product.get("tick_size")),
                "evidence": evidence,
                "confidence_score": 0.95 if required_complete else 0.65,
                "quality_flag": "discovered_verified" if required_complete else "discovered_verified_partial",
                "review_status": "none" if required_complete else "pending",
            }
        )


class FuturesMasterDiscoveryGovernanceService:
    """Discover and govern unknown futures root varieties before promotion."""

    domain = "futures_master_discovery_governance"
    source_profile = "exchange_official_daily_contract_discovery"

    def __init__(
        self,
        storage: FuturesStorageManager,
        research_config: ResearchConfig,
        module_cfg: Optional[Dict[str, Any]] = None,
    ):
        self.storage = storage
        self.research_config = research_config
        self.module_cfg = module_cfg or research_config.modules.get("commodity_market_data", {})
        self.discovery_cfg = self._discovery_config()
        self._product_specs_by_exchange: Dict[str, Dict[str, FuturesProductSpec]] = {}

    def run(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        exchanges: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        series_types: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
        max_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        universe_selector = FuturesUniverseSelector(self.module_cfg, self.storage)
        scope_selection = universe_selector.resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )
        if scope_selection.blockers:
            return self._blocked(
                reason="; ".join(scope_selection.blockers),
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )
        if not bool(self.discovery_cfg.get("enabled", True)):
            return self._blocked(
                reason="futures_master_discovery_disabled",
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )

        exchange_list = sorted({str(item).upper() for item in scope_selection.exchanges})
        enabled_exchanges = {
            str(item).upper()
            for item in (self.discovery_cfg.get("enabled_exchanges") or exchange_list)
            if item
        }
        exchange_list = [exchange for exchange in exchange_list if exchange in enabled_exchanges]
        if not exchange_list:
            return self._blocked(
                reason="empty_enabled_master_discovery_exchange_scope",
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )

        start = _date_key(start_date or self._default_discovery_start(exchange_list))
        end = _date_key(end_date or get_shanghai_time().date())
        all_candidates: Dict[str, FuturesMasterDiscoveryCandidate] = {}
        warnings: List[Any] = []
        blockers: List[str] = []
        request_count = 0
        by_exchange: Dict[str, Dict[str, Any]] = {}
        provider = None
        try:
            from research.providers.official_futures import (
                OfficialFuturesMarketDataProvider,
                OfficialFuturesSourceUnavailable,
            )

            provider = OfficialFuturesMarketDataProvider(self.research_config)
            for exchange in exchange_list:
                self.load_official_product_specs(exchange, provider, warnings=warnings)
                adapter = self.adapter_for_exchange(exchange)
                if adapter is None:
                    warnings.append({
                        "exchange": exchange,
                        "reason": "master_discovery_adapter_disabled",
                    })
                    continue
                verified_days = self._verified_trading_days(exchange=exchange, start_date=start, end_date=end)
                if max_days:
                    verified_days = verified_days[: max(1, int(max_days))]
                exchange_result = {
                    "exchange": exchange,
                    "verified_trading_days": len(verified_days),
                    "calendar_first": verified_days[0] if verified_days else None,
                    "calendar_last": verified_days[-1] if verified_days else None,
                    "candidates_discovered": 0,
                    "pending_review": 0,
                    "auto_promoted": 0,
                }
                by_exchange[exchange] = exchange_result
                if not verified_days:
                    warnings.append({
                        "exchange": exchange,
                        "reason": "missing_verified_trading_calendar_coverage",
                    })
                    continue
                known_symbols = self._known_symbols(exchange)
                for trade_date in verified_days:
                    try:
                        rows = provider.fetch_exchange_contract_bars_sync(exchange, trade_date)
                        request_count += 1
                    except OfficialFuturesSourceUnavailable as exc:
                        warnings.append({
                            "exchange": exchange,
                            "trade_date": trade_date,
                            "reason": str(exc),
                        })
                        continue
                    for candidate in adapter.discover_from_daily_rows(
                        rows,
                        trade_date=trade_date,
                        known_symbols=known_symbols,
                    ):
                        existing = all_candidates.get(candidate.discovery_id)
                        all_candidates[candidate.discovery_id] = (
                            self._merge_candidate(existing, candidate) if existing else candidate
                        )
                        exchange_result["candidates_discovered"] = len([
                            item for item in all_candidates.values() if item.exchange == exchange
                        ])
            for exchange in exchange_list:
                target_symbols = sorted({
                    item.variety_symbol.upper()
                    for item in all_candidates.values()
                    if item.exchange == exchange
                })
                if not target_symbols:
                    continue
                self.load_official_product_specs(
                    exchange,
                    provider,
                    warnings=warnings,
                    target_symbols=target_symbols,
                    refresh=True,
                )
                adapter = self.adapter_for_exchange(exchange)
                if adapter is None:
                    continue
                for discovery_id, candidate in list(all_candidates.items()):
                    if candidate.exchange != exchange:
                        continue
                    all_candidates[discovery_id] = adapter.enrich_candidate(candidate)
        except Exception as exc:
            return self._blocked(
                reason=f"futures_master_discovery_failed: {exc}",
                scope_selection=scope_selection,
                start_date=start,
                end_date=end,
                dry_run=dry_run,
            )
        finally:
            if provider is not None:
                provider.close()

        candidates = sorted(all_candidates.values(), key=lambda item: item.discovery_id)
        written = 0
        promotion_results: List[Dict[str, Any]] = []
        auto_promote = bool(self.discovery_cfg.get("auto_promote_high_confidence", True))
        if not dry_run and candidates:
            written = self.storage.upsert_master_discoveries(candidates)
            if auto_promote:
                for candidate in candidates:
                    if self._is_auto_promotable(candidate):
                        promotion = self.storage.promote_master_discovery(candidate.discovery_id)
                        promotion_results.append(promotion)
        elif dry_run and auto_promote:
            for candidate in candidates:
                if self._is_auto_promotable(candidate):
                    promotion_results.append({
                        "status": "would_promote",
                        "discovery_id": candidate.discovery_id,
                        "instrument_id": candidate.candidate_instrument_id,
                        "series_id": candidate.candidate_series_id,
                    })

        pending = [
            item for item in candidates
            if item.review_status in {"pending", "approved"} or item.quality_flag in {"discovered_unverified", "conflict"}
        ]
        promoted_count = len([item for item in promotion_results if item.get("status") in {"success", "would_promote"}])
        for exchange_result in by_exchange.values():
            exchange = exchange_result["exchange"]
            exchange_result["pending_review"] = len([item for item in pending if item.exchange == exchange])
            exchange_result["auto_promoted"] = len([
                item for item in promotion_results
                if str(item.get("discovery_id") or "").startswith(f"{exchange}:")
                and item.get("status") in {"success", "would_promote"}
            ])
        strict_blocking = bool(self.discovery_cfg.get("strict_unknown_variety_blocking", False))
        if strict_blocking and pending:
            blockers.append("pending_futures_master_discovery_review")
        status = "blocked" if blockers else ("warning" if warnings or pending else "success")
        return {
            "status": status,
            "domain": self.domain,
            "source_profile": self.source_profile,
            "start_date": start,
            "end_date": end,
            "dry_run": dry_run,
            "scope_selection": scope_selection.as_dict(),
            "counts": {
                "candidates_discovered": len(candidates),
                "candidates_written": written,
                "would_write_candidates": len(candidates) if dry_run else 0,
                "pending_review": len(pending),
                "auto_promoted": promoted_count,
                "official_request_count": request_count,
            },
            "exchanges": list(by_exchange.values()),
            "candidates": [self._candidate_report(item) for item in candidates[:50]],
            "promotion_results": promotion_results[:50],
            "warnings": warnings,
            "blockers": blockers,
        }

    def adapter_for_exchange(self, exchange: str) -> Optional[FuturesMasterDiscoveryAdapter]:
        exchange_key = str(exchange or "").upper()
        adapter_cfg = ((self.discovery_cfg.get("adapters") or {}).get(exchange_key) or {})
        if not bool(adapter_cfg.get("enabled", True)):
            return None
        return ConfiguredProductMasterDiscoveryAdapter(
            exchange_key,
            adapter_cfg,
            built_in_products=self._built_in_discovery_products(exchange_key),
            product_specs=self._product_specs_by_exchange.get(exchange_key),
        )

    def load_official_product_specs(
        self,
        exchange: str,
        provider: Any,
        *,
        warnings: Optional[List[Any]] = None,
        target_symbols: Optional[Sequence[str]] = None,
        refresh: bool = False,
    ) -> Dict[str, FuturesProductSpec]:
        exchange_key = str(exchange or "").upper()
        enrichment_cfg = self.discovery_cfg.get("official_product_spec_enrichment") or {}
        if not bool(enrichment_cfg.get("enabled", False)):
            self._product_specs_by_exchange.setdefault(exchange_key, {})
            return {}
        enabled_exchanges = {
            str(item).upper()
            for item in (enrichment_cfg.get("enabled_exchanges") or [])
            if str(item).strip()
        }
        if enabled_exchanges and exchange_key not in enabled_exchanges:
            self._product_specs_by_exchange.setdefault(exchange_key, {})
            return {}
        target_symbol_set = {
            str(symbol or "").upper()
            for symbol in (target_symbols or [])
            if str(symbol or "").strip()
        }
        if exchange_key in self._product_specs_by_exchange and not refresh and not target_symbol_set:
            return self._product_specs_by_exchange[exchange_key]
        fetch_specs = getattr(provider, "fetch_exchange_product_specs_sync", None)
        if not callable(fetch_specs):
            self._product_specs_by_exchange[exchange_key] = {}
            return {}
        try:
            try:
                specs = fetch_specs(exchange_key, target_symbols=sorted(target_symbol_set) or None) or {}
            except TypeError:
                specs = fetch_specs(exchange_key) or {}
        except Exception as exc:
            logger.warning(
                "[FuturesMasterDiscovery] official product spec enrichment unavailable exchange=%s error=%s",
                exchange_key,
                exc,
            )
            if warnings is not None:
                warnings.append({
                    "exchange": exchange_key,
                    "reason": "official_product_spec_enrichment_unavailable",
                    "error": str(exc),
                    "target_symbols": sorted(target_symbol_set),
                })
            specs = {}
        merged_specs = dict(self._product_specs_by_exchange.get(exchange_key) or {})
        merged_specs.update({
            str(symbol or spec.symbol or "").upper(): spec
            for symbol, spec in specs.items()
            if str(symbol or spec.symbol or "").strip()
        })
        self._product_specs_by_exchange[exchange_key] = merged_specs
        return self._product_specs_by_exchange[exchange_key]

    def discover_from_rows(
        self,
        *,
        exchange: str,
        trade_date: str,
        rows: Sequence[Any],
        known_symbols: set[str],
    ) -> List[FuturesMasterDiscoveryCandidate]:
        adapter = self.adapter_for_exchange(exchange)
        if adapter is None:
            return []
        return adapter.discover_from_daily_rows(rows, trade_date=trade_date, known_symbols=known_symbols)

    def persist_and_promote(
        self,
        candidates: Sequence[FuturesMasterDiscoveryCandidate],
        *,
        dry_run: bool,
    ) -> Dict[str, Any]:
        merged: Dict[str, FuturesMasterDiscoveryCandidate] = {}
        for candidate in candidates:
            existing = merged.get(candidate.discovery_id)
            merged[candidate.discovery_id] = self._merge_candidate(existing, candidate) if existing else candidate
        items = sorted(merged.values(), key=lambda item: item.discovery_id)
        written = 0
        promotions: List[Dict[str, Any]] = []
        auto_promote = bool(self.discovery_cfg.get("auto_promote_high_confidence", True))
        if not dry_run and items:
            written = self.storage.upsert_master_discoveries(items)
            if auto_promote:
                for item in items:
                    if self._is_auto_promotable(item):
                        promotions.append(self.storage.promote_master_discovery(item.discovery_id))
        elif dry_run and auto_promote:
            promotions = [
                {
                    "status": "would_promote",
                    "discovery_id": item.discovery_id,
                    "instrument_id": item.candidate_instrument_id,
                    "series_id": item.candidate_series_id,
                }
                for item in items
                if self._is_auto_promotable(item)
            ]
        pending = [
            item for item in items
            if item.review_status == "pending" or item.quality_flag in {"discovered_unverified", "conflict"}
        ]
        return {
            "status": "warning" if pending else "success",
            "candidates_discovered": len(items),
            "candidates_written": written,
            "would_write_candidates": len(items) if dry_run else 0,
            "pending_review": len(pending),
            "auto_promoted": len([item for item in promotions if item.get("status") in {"success", "would_promote"}]),
            "candidates": [self._candidate_report(item) for item in items[:50]],
            "promotion_results": promotions[:50],
        }

    def _discovery_config(self) -> Dict[str, Any]:
        cfg = self.module_cfg.get("master_data_discovery") or {}
        if not isinstance(cfg, dict):
            cfg = {}
        configured_exchanges = _configured_futures_exchanges(self.module_cfg)
        return {
            "enabled": cfg.get("enabled", True),
            "auto_promote_high_confidence": cfg.get("auto_promote_high_confidence", True),
            "strict_unknown_variety_blocking": cfg.get("strict_unknown_variety_blocking", False),
            "telegram_review_required": cfg.get("telegram_review_required", True),
            "official_product_spec_enrichment": dict(cfg.get("official_product_spec_enrichment") or {}),
            "enabled_exchanges": cfg.get("enabled_exchanges") or configured_exchanges,
            "adapters": {
                **{exchange: {"enabled": True} for exchange in configured_exchanges},
                **dict(cfg.get("adapters") or {}),
            },
        }

    def _built_in_discovery_products(self, exchange: str) -> Dict[str, Dict[str, Any]]:
        exchange_key = str(exchange or "").upper()
        registry = default_futures_registry(self.module_cfg)
        products = {
            item.symbol.upper(): {
                "name": item.name,
                "category": item.category,
                "currency": item.currency,
                "unit": item.unit,
                "source_url": "built_in_default_futures_registry",
            }
            for item in registry["instruments"]
            if item.exchange.upper() == exchange_key and item.active
        }
        products.update(EXTRA_DISCOVERY_KNOWN_PRODUCTS.get(exchange_key, {}))
        return products

    def _default_discovery_start(self, exchanges: Sequence[str]) -> str:
        governance_cfg = self.module_cfg.get("trading_day_governance") or {}
        backfill_cfg = governance_cfg.get("official_calendar_backfill") or {}
        exchange_starts = backfill_cfg.get("exchange_start_dates") or {}
        starts = [str(exchange_starts.get(exchange) or "2000-01-01") for exchange in exchanges]
        return min(starts) if starts else "2000-01-01"

    def _verified_trading_days(self, *, exchange: str, start_date: str, end_date: str) -> List[str]:
        rows = self.storage.list_calendar_days(
            exchange=exchange,
            start_date=start_date,
            end_date=end_date,
            trading_only=True,
        )
        return [
            str(row["trade_date"])
            for row in rows
            if FUTURES_CALENDAR_QUALITY_RANK.get(str(row.get("quality_flag") or ""), 0)
            >= FUTURES_CALENDAR_QUALITY_RANK["backfilled_verified"]
        ]

    def _known_symbols(self, exchange: str) -> set[str]:
        registry = default_futures_registry(self.module_cfg)
        symbols = {
            item.symbol.upper()
            for item in registry["instruments"]
            if item.exchange.upper() == exchange.upper() and item.active
        }
        symbols.update({
            str(item.get("symbol") or "").upper()
            for item in self.storage.list_instruments(active_only=True)
            if str(item.get("exchange") or "").upper() == exchange.upper()
        })
        return {item for item in symbols if item}

    def _merge_candidate(
        self,
        existing: Optional[FuturesMasterDiscoveryCandidate],
        incoming: FuturesMasterDiscoveryCandidate,
    ) -> FuturesMasterDiscoveryCandidate:
        if not existing:
            return incoming
        first_seen = min(
            [item for item in [existing.first_seen_trade_date, incoming.first_seen_trade_date] if item]
            or [None]
        )
        last_seen = max(
            [item for item in [existing.last_seen_trade_date, incoming.last_seen_trade_date] if item]
            or [None]
        )
        observed = list(dict.fromkeys(list(existing.observed_contracts) + list(incoming.observed_contracts)))[:200]
        evidence = {
            **dict(existing.evidence or {}),
            **dict(incoming.evidence or {}),
            "observed_trade_dates": list(dict.fromkeys(
                list((existing.evidence or {}).get("observed_trade_dates") or [])
                + list((incoming.evidence or {}).get("observed_trade_dates") or [])
            ))[:200],
        }
        preferred = incoming if incoming.confidence_score >= existing.confidence_score else existing
        return FuturesMasterDiscoveryCandidate(
            **{
                **asdict(preferred),
                "contract_multiplier": (
                    incoming.contract_multiplier
                    if incoming.contract_multiplier is not None
                    else existing.contract_multiplier
                ),
                "tick_size": incoming.tick_size if incoming.tick_size is not None else existing.tick_size,
                "first_seen_trade_date": first_seen,
                "last_seen_trade_date": last_seen,
                "observed_contracts": observed,
                "evidence": evidence,
            }
        )

    def _is_auto_promotable(self, candidate: FuturesMasterDiscoveryCandidate) -> bool:
        return (
            candidate.quality_flag == "discovered_verified"
            and candidate.review_status == "none"
            and float(candidate.confidence_score or 0.0) >= 0.9
            and bool(candidate.candidate_instrument_id)
            and bool(candidate.candidate_name)
            and bool(candidate.candidate_category)
            and bool(candidate.candidate_currency)
            and bool(candidate.candidate_unit)
        )

    def _candidate_report(self, candidate: FuturesMasterDiscoveryCandidate) -> Dict[str, Any]:
        config_path = (
            "master_data_discovery.adapters."
            f"{candidate.exchange.upper()}.known_products.{candidate.variety_symbol.upper()}"
        )
        suggested_entry = {
            "name": candidate.candidate_name or "TODO",
            "category": candidate.candidate_category or "TODO",
            "currency": candidate.candidate_currency or "CNY",
            "unit": candidate.candidate_unit or "TODO",
            "source_url": (
                (candidate.evidence or {}).get("metadata_source")
                or (candidate.evidence or {}).get("source_interface")
                or "TODO official product/rule source"
            ),
        }
        if candidate.contract_multiplier is not None:
            suggested_entry["contract_multiplier"] = candidate.contract_multiplier
        if candidate.tick_size is not None:
            suggested_entry["tick_size"] = candidate.tick_size
        return {
            "discovery_id": candidate.discovery_id,
            "exchange": candidate.exchange,
            "variety_symbol": candidate.variety_symbol,
            "candidate_instrument_id": candidate.candidate_instrument_id,
            "candidate_series_id": candidate.candidate_series_id,
            "candidate_name": candidate.candidate_name,
            "candidate_category": candidate.candidate_category,
            "candidate_unit": candidate.candidate_unit,
            "first_seen_trade_date": candidate.first_seen_trade_date,
            "last_seen_trade_date": candidate.last_seen_trade_date,
            "observed_contracts": candidate.observed_contracts[:10],
            "confidence_score": candidate.confidence_score,
            "quality_flag": candidate.quality_flag,
            "review_status": candidate.review_status,
            "missing_required_fields": (candidate.evidence or {}).get("missing_required_fields") or [],
            "config_update": {
                "file": "config/11_futures.json",
                "json_path": config_path,
                "suggested_entry": suggested_entry,
                "note": "task writes discovery/master rows to futures.db only; it does not auto-rewrite config files",
            },
            "evidence": candidate.evidence,
        }

    def _blocked(
        self,
        *,
        reason: str,
        scope_selection: FuturesUniverseSelection,
        start_date: Optional[str],
        end_date: Optional[str],
        dry_run: bool,
    ) -> Dict[str, Any]:
        return {
            "status": "blocked",
            "domain": self.domain,
            "source_profile": self.source_profile,
            "start_date": start_date,
            "end_date": end_date,
            "dry_run": dry_run,
            "scope_selection": scope_selection.as_dict(),
            "counts": {
                "candidates_discovered": 0,
                "candidates_written": 0,
                "pending_review": 0,
                "auto_promoted": 0,
                "official_request_count": 0,
            },
            "warnings": [],
            "blockers": [reason],
            "reason": reason,
        }
