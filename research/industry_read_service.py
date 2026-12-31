"""Read-only industry taxonomy, membership, mapping, index-analysis, and risk-free-rate queries."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Tuple

from research.company_and_analytics_read_service import (
    build_empty_industry_response as _default_build_empty_industry_response,
    count_research_target_instruments_by_exchange as _default_count_target_instruments,
    is_research_target_instrument as _default_is_target_instrument,
    list_research_target_instrument_ids_by_exchange as _default_list_target_ids,
)
from research.empty_support import allows_optional_empty_exchange, get_optional_empty_exchanges
from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time


class IndustryReadService:
    """Read-only query service for research industry and risk-free-rate domains."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks) if hooks else {}

    def _hook(self, name: str) -> Optional[Callable[..., Any]]:
        hook = self.hooks.get(name)
        return hook if callable(hook) else None

    def _require_research_storage(self) -> Any:
        hook = self._hook("require_research_storage")
        if hook is not None:
            return hook()
        if callable(self._research_storage_provider):
            return self._research_storage_provider()
        if self._research_storage_provider is not None:
            return self._research_storage_provider
        raise RuntimeError("research storage provider is not configured")

    def _require_research_industry_standard_config(self) -> Dict[str, Any]:
        """Return research industry standard configuration."""
        hook = self._hook("require_research_industry_standard_config")
        if hook is not None:
            return hook()
        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            raise RuntimeError("research industry module is disabled")
        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            raise RuntimeError("research industry standard layer is disabled")
        return standard_cfg

    @staticmethod
    def _industry_index_analysis_field_units() -> Dict[str, Any]:
        """Return normalized field-unit metadata for Shenwan index-analysis rows."""
        from research.providers.base import INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS

        return INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS

    def _get_field_units(self) -> Dict[str, Any]:
        hook = self._hook("industry_index_analysis_field_units")
        return hook() if hook is not None else self._industry_index_analysis_field_units()

    def _resolve_taxonomy(
        self,
        standard_cfg: Mapping[str, Any],
        taxonomy_system: Optional[str],
        taxonomy_version: Optional[str],
    ) -> Tuple[Any, Any]:
        return (
            taxonomy_system or standard_cfg.get("taxonomy_system", "sw"),
            taxonomy_version or standard_cfg.get("taxonomy_version"),
        )

    def _taxonomy_context(
        self,
        taxonomy_system: Optional[str],
        taxonomy_version: Optional[str],
    ) -> Tuple[Any, Dict[str, Any], Any, Any]:
        storage = self._require_research_storage()
        standard_cfg = self._require_research_industry_standard_config()
        resolved_system, resolved_version = self._resolve_taxonomy(
            standard_cfg, taxonomy_system, taxonomy_version
        )
        return storage, standard_cfg, resolved_system, resolved_version

    def _load_research_storage_state(self, loader: Callable[[], Any]) -> Any:
        hook = self._hook("load_research_storage_state")
        return hook(loader) if hook is not None else loader()

    async def _list_target_instrument_ids_by_exchange(self, exchange: str) -> List[str]:
        hook = self._hook("list_research_target_instrument_ids_by_exchange")
        if hook is not None:
            return await hook(exchange)
        is_target = self._hook("is_research_target_instrument") or _default_is_target_instrument
        return await _default_list_target_ids(self.db_ops, exchange, is_target_fn=is_target)

    async def _count_target_instruments_by_exchange(
        self, exchanges: List[str], *, excluded_exchanges: Optional[Set[str]] = None
    ) -> Tuple[Dict[str, int], int]:
        hook = self._hook("count_research_target_instruments_by_exchange")
        if hook is not None:
            return await hook(exchanges, excluded_exchanges=excluded_exchanges)
        return await _default_count_target_instruments(
            exchanges,
            self._list_target_instrument_ids_by_exchange,
            excluded_exchanges=excluded_exchanges,
        )

    async def _get_instrument_info(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        hook = self._hook("get_research_instrument_info")
        if hook is not None:
            return await hook(instrument_id)
        return await self.db_ops.get_instrument_info(instrument_id=instrument_id)

    def _allows_optional_empty_exchange(self, module_name: str, exchange: Optional[str]) -> bool:
        hook = self._hook("module_allows_optional_empty_exchange")
        if hook is not None:
            return hook(module_name, exchange)
        return bool(exchange) and allows_optional_empty_exchange(self.research_config, module_name, exchange)

    def _build_empty_industry_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_industry_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return _default_build_empty_industry_response(
            instrument, self.research_config, include_snapshot=include_snapshot
        )

    async def get_research_industry_standard_coverage_gaps(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        missing_limit_per_exchange: Optional[int] = None,
        include_missing_instrument_ids: bool = True,
    ) -> Dict[str, Any]:
        """Return authoritative-membership coverage gaps for strict Shenwan current membership."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        markets = list(exchanges or self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(self.research_config, "industry")
        missing_limit = (
            None
            if missing_limit_per_exchange is None
            else max(int(missing_limit_per_exchange), 0)
        )

        target_ids_by_exchange: Dict[str, List[str]] = {}
        target_counts_by_exchange: Dict[str, int] = {}
        target_total = 0
        skipped_optional_empty_exchanges: List[str] = []

        for exchange in markets:
            if str(exchange).strip().upper() in optional_empty_exchanges:
                target_ids_by_exchange[exchange] = []
                target_counts_by_exchange[exchange] = 0
                skipped_optional_empty_exchanges.append(exchange)
                continue
            target_ids = await self._list_target_instrument_ids_by_exchange(exchange)
            target_ids_by_exchange[exchange] = target_ids
            target_counts_by_exchange[exchange] = len(target_ids)
            target_total += len(target_ids)

        authoritative_ids_by_exchange = {
            exchange: storage.list_industry_membership_instrument_ids(
                taxonomy_system=resolved_system,
                taxonomy_version=resolved_version,
                mapping_status="authoritative",
                exchange=exchange,
            )
            for exchange in markets
            if str(exchange).strip().upper() not in optional_empty_exchanges
        }

        authoritative_total = 0
        missing_total = 0
        exchange_gaps: List[Dict[str, Any]] = []
        targeted_missing_ids_by_exchange: Dict[str, List[str]] = {}

        for exchange in markets:
            target_ids = target_ids_by_exchange.get(exchange, [])
            target_id_set = set(target_ids)
            optional_empty = str(exchange).strip().upper() in optional_empty_exchanges
            authoritative_ids = sorted(
                target_id_set.intersection(authoritative_ids_by_exchange.get(exchange, []))
            )
            missing_ids = sorted(target_id_set.difference(authoritative_ids))
            authoritative_count = len(authoritative_ids)
            missing_count = len(missing_ids)
            authoritative_total += authoritative_count
            missing_total += missing_count
            sampled = missing_ids if missing_limit is None else missing_ids[:missing_limit]
            if missing_ids:
                targeted_missing_ids_by_exchange[exchange] = sampled

            row: Dict[str, Any] = {
                "exchange": exchange,
                "target_instruments": len(target_ids),
                "authoritative_memberships": authoritative_count,
                "missing_instrument_count": missing_count,
                "coverage_ratio": authoritative_count / len(target_ids) if target_ids else 1.0,
                "ready": missing_count == 0,
                "optional_empty_exchange": optional_empty,
            }
            if include_missing_instrument_ids:
                row["missing_instrument_ids"] = sampled
                row["missing_ids_truncated"] = (
                    missing_limit is not None and len(sampled) < missing_count
                )
            exchange_gaps.append(row)

        return {
            "taxonomy_system": resolved_system,
            "taxonomy_version": resolved_version,
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "optional_empty_exchanges": skipped_optional_empty_exchanges,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_counts_by_exchange,
            "authoritative_membership_total": authoritative_total,
            "missing_authoritative_membership_count": missing_total,
            "ready": missing_total == 0,
            "missing_limit_per_exchange": missing_limit_per_exchange,
            "exchange_gaps": exchange_gaps,
            "targeted_missing_instrument_ids_by_exchange": (
                targeted_missing_ids_by_exchange if include_missing_instrument_ids else {}
            ),
        }

    async def get_research_industry(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain industry membership."""
        storage = self._require_research_storage()
        if not self.research_config.modules.get("industry", {}).get("enabled", False):
            raise RuntimeError("research industry module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        membership = await asyncio.to_thread(
            storage.get_industry_membership,
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if membership is not None:
            return membership

        instrument = await self._get_instrument_info(normalized_id)
        if instrument and self._allows_optional_empty_exchange(
            "industry", instrument.get("exchange")
        ):
            return self._build_empty_industry_response(
                instrument, include_snapshot=include_snapshot
            )
        return None

    async def get_research_industry_as_of(
        self,
        instrument_id: str,
        as_of_date: str,
        *,
        taxonomy_system: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read point-in-time industry membership view (REQ-07.2)."""
        storage = self._require_research_storage()
        if not self.research_config.modules.get("industry", {}).get("enabled", False):
            raise RuntimeError("research industry module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        return await asyncio.to_thread(
            storage.get_industry_membership_as_of,
            normalized_id,
            as_of_date,
            taxonomy_system=taxonomy_system,
            include_snapshot=include_snapshot,
        )

    async def get_research_risk_free_rate(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        order: str = "asc",
    ) -> Dict[str, Any]:
        """Read risk-free-rate series observations (REQ-13); returns empty series if missing."""
        storage = self._require_research_storage()
        if limit is not None:
            return await asyncio.to_thread(
                storage.get_risk_free_rate_page,
                series_id,
                start_date=start_date,
                end_date=end_date,
                order=order,
                limit=limit,
                offset=offset,
            )
        series_list = await asyncio.to_thread(storage.list_risk_free_rate_series)
        series_meta = next((s for s in series_list if s.get("series_id") == series_id), None)
        observations = await asyncio.to_thread(
            storage.get_risk_free_rate_observations,
            series_id,
            start_date=start_date,
            end_date=end_date,
        )
        return {
            "series_id": series_id,
            "series": series_meta,
            "observations": observations,
            "total": len(observations),
        }

    async def list_research_risk_free_rate_series(self) -> List[Dict[str, Any]]:
        """List all risk-free-rate series definitions (REQ-13)."""
        storage = self._require_research_storage()
        return await asyncio.to_thread(storage.list_risk_free_rate_series)

    async def list_research_industry_taxonomy(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        industry_level: Optional[int] = None,
        parent_code: Optional[str] = None,
        industry_code: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        active_only: bool = True,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Read standard industry taxonomy nodes."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        kw = dict(
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            industry_level=industry_level, parent_code=parent_code,
            industry_code=industry_code, sw_index_code=sw_index_code, active_only=active_only,
        )
        items = await asyncio.to_thread(storage.list_industry_taxonomy_records, **kw, limit=limit, offset=offset)
        total = await asyncio.to_thread(storage.count_industry_taxonomy_records, **kw)
        return {**kw, "limit": limit, "offset": offset, "total": total, "items": items}

    async def list_research_industry_component_sets(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        industry_code: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_symbols: bool = True,
    ) -> Dict[str, Any]:
        """Read standard industry component cache records."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        resolved_industry_code = industry_code
        missing_reason = None
        if sw_index_code and not resolved_industry_code:
            nodes = await asyncio.to_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=resolved_system, taxonomy_version=resolved_version,
                sw_index_code=sw_index_code, active_only=True, limit=1, offset=0,
            )
            if nodes:
                resolved_industry_code = str(nodes[0]["industry_code"])
            else:
                missing_reason = "taxonomy_alias_not_found"
        if missing_reason and not resolved_industry_code:
            items: List[Dict[str, Any]] = []
            total = 0
        else:
            kw = dict(
                taxonomy_system=resolved_system, taxonomy_version=resolved_version,
                industry_code=resolved_industry_code, max_age_days=max_age_days,
            )
            items = await asyncio.to_thread(
                storage.list_industry_component_set_records,
                **kw, limit=limit, offset=offset, include_symbols=include_symbols,
            )
            total = await asyncio.to_thread(storage.count_industry_component_sets, **kw)
            if total == 0:
                items, total = await asyncio.to_thread(
                    storage.list_industry_component_set_records_from_memberships,
                    **kw, limit=limit, offset=offset, include_symbols=include_symbols,
                )
        return {
            "taxonomy_system": resolved_system, "taxonomy_version": resolved_version,
            "industry_code": industry_code, "sw_index_code": sw_index_code,
            "resolved_industry_code": resolved_industry_code, "missing_reason": missing_reason,
            "max_age_days": max_age_days, "include_symbols": include_symbols,
            "limit": limit, "offset": offset, "total": total, "items": items,
        }

    async def list_research_industry_index_analysis(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        sw_index_code: Optional[str] = None,
        index_type: Optional[str] = None,
        trade_date: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        include_payload: bool = True,
    ) -> Dict[str, Any]:
        """Read daily Shenwan industry index-analysis records."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        kw = dict(
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            sw_index_code=sw_index_code, index_type=index_type,
            trade_date=trade_date, start_date=start_date, end_date=end_date,
        )
        items = await asyncio.to_thread(
            storage.list_industry_index_analysis_daily,
            **kw, limit=limit, offset=offset, include_payload=include_payload,
        )
        total = await asyncio.to_thread(storage.count_industry_index_analysis_daily, **kw)
        summary = await asyncio.to_thread(
            storage.summarize_industry_index_analysis_daily,
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
        )
        return {
            **kw, "include_payload": include_payload, "limit": limit, "offset": offset,
            "total": total, "summary": summary, "field_units": self._get_field_units(), "items": items,
        }

    async def get_research_industry_index_analysis_latest(
        self,
        sw_index_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_payload: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read latest industry index-analysis row for a single Shenwan index code."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        return await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            sw_index_code=sw_index_code, include_payload=include_payload,
        )

    async def get_research_industry_index_analysis_latest_by_taxonomy(
        self,
        industry_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_payload: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read latest Shenwan index-analysis benchmark via explicit taxonomy index alias."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        nodes = await asyncio.to_thread(
            storage.list_industry_taxonomy_records,
            taxonomy_system=resolved_system,
            taxonomy_version=resolved_version,
            industry_code=industry_code,
            active_only=True,
            limit=1,
            offset=0,
        )
        if not nodes:
            return None

        node = nodes[0]
        sw_index_code = node.get("sw_index_code")
        if not sw_index_code:
            return {
                "taxonomy_system": resolved_system,
                "taxonomy_version": resolved_version,
                "industry_code": industry_code,
                "sw_index_code": None,
                "missing_reason": "taxonomy_node_has_no_sw_index_code",
                "taxonomy_node": node,
                "index_analysis": None,
            }

        latest = await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=resolved_system,
            taxonomy_version=resolved_version,
            sw_index_code=str(sw_index_code),
            include_payload=include_payload,
        )
        return {
            "taxonomy_system": resolved_system,
            "taxonomy_version": resolved_version,
            "industry_code": industry_code,
            "sw_index_code": str(sw_index_code),
            "missing_reason": None if latest else "index_analysis_not_found",
            "taxonomy_node": node,
            "index_analysis": latest,
        }

    async def _get_research_industry_index_benchmark_for_membership(
        self,
        storage: Any,
        industry_membership: Optional[Dict[str, Any]],
        benchmark_field: Optional[str],
        *,
        include_payload: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Resolve official SWS index-analysis benchmark from explicit membership aliases."""
        if not industry_membership or not benchmark_field:
            return None
        alias_field_map = {
            "sw_l1_code": "sw_l1_index_code",
            "sw_l2_code": "sw_l2_index_code",
            "sw_l3_code": "sw_l3_index_code",
        }
        alias_field = alias_field_map.get(str(benchmark_field))
        if not alias_field:
            return None

        sw_index_code = str(industry_membership.get(alias_field) or "").strip()
        payload: Dict[str, Any] = {
            "benchmark_field": benchmark_field,
            "alias_field": alias_field,
            "sw_index_code": sw_index_code or None,
            "missing_reason": None,
            "index_analysis": None,
        }
        if not sw_index_code:
            payload["missing_reason"] = "membership_has_no_sw_index_alias"
            return payload

        latest = await asyncio.to_thread(
            storage.get_latest_industry_index_analysis,
            taxonomy_system=industry_membership.get("taxonomy_system", "sw"),
            taxonomy_version=industry_membership.get("taxonomy_version"),
            sw_index_code=sw_index_code,
            include_payload=include_payload,
        )
        payload["index_analysis"] = latest
        if latest is None:
            payload["missing_reason"] = "index_analysis_not_found"
        return payload

    async def list_research_official_industry_code_mappings(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        mapping_status: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
    ) -> Dict[str, Any]:
        """List official Shenwan six-digit code mapping cache rows."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        base_kw = dict(
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            source=source, source_mode=source_mode, max_age_days=max_age_days,
        )
        kw = {**base_kw, "mapping_status": mapping_status}
        items = await asyncio.to_thread(
            storage.list_official_industry_code_mappings,
            **kw, limit=limit, offset=offset, include_mapping=include_mapping,
        )
        total = await asyncio.to_thread(storage.count_official_industry_code_mappings, **kw)
        mapping_status_counts = await asyncio.to_thread(
            storage.summarize_official_industry_code_mappings, **base_kw
        )
        return {
            **kw, "limit": limit, "offset": offset, "total": total,
            "mapping_status_counts": mapping_status_counts, "items": items,
        }

    async def get_research_official_industry_code_mapping(
        self,
        official_industry_code: str,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        include_mapping: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read a single official Shenwan six-digit code mapping cache row."""
        storage, _std, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        return await asyncio.to_thread(
            storage.get_official_industry_code_mapping,
            official_industry_code,
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            include_mapping=include_mapping,
        )

    async def list_research_unmapped_official_industry_code_backlog(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
        override_candidate_ready_only: bool = False,
    ) -> Dict[str, Any]:
        """Read the unmapped official-code backlog view."""
        storage, standard_cfg, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        cfg_fn = self._hook("official_mapping_backlog_review_config")
        backlog_review_cfg = (
            cfg_fn(standard_cfg) if cfg_fn is not None else self._official_mapping_backlog_review_config(standard_cfg)
        )
        kw = dict(
            taxonomy_system=resolved_system, taxonomy_version=resolved_version,
            source=source, source_mode=source_mode, max_age_days=max_age_days,
        )
        items = await asyncio.to_thread(
            storage.list_unmapped_official_industry_code_backlog,
            **kw, limit=limit, offset=offset, include_mapping=include_mapping,
        )
        backlog_summary = await asyncio.to_thread(
            storage.summarize_unmapped_official_industry_code_backlog, **kw
        )
        enrich_fn = self._hook("enrich_unmapped_backlog_item") or self._enrich_unmapped_backlog_item
        enriched_items = [enrich_fn(item, backlog_review_cfg) for item in items]
        if override_candidate_ready_only:
            enriched_items = [
                item for item in enriched_items if bool(item.get("override_candidate_ready"))
            ]

        review_priority_counts: Dict[str, int] = {}
        override_candidate_total = 0
        filtered_current_classification_total = 0
        for item in enriched_items:
            priority = str(item.get("review_priority") or "unknown")
            review_priority_counts[priority] = review_priority_counts.get(priority, 0) + 1
            if bool(item.get("override_candidate_ready")):
                override_candidate_total += 1
            filtered_current_classification_total += int(
                item.get("current_classification_count", 0) or 0
            )

        return {
            "taxonomy_system": resolved_system,
            "taxonomy_version": resolved_version,
            "source": source,
            "source_mode": source_mode,
            "max_age_days": max_age_days,
            "limit": limit,
            "offset": offset,
            "total": (
                len(enriched_items)
                if override_candidate_ready_only
                else int(backlog_summary.get("official_code_total", 0))
            ),
            "current_classification_total": (
                filtered_current_classification_total
                if override_candidate_ready_only
                else int(backlog_summary.get("current_classification_total", 0))
            ),
            "override_candidate_total": override_candidate_total,
            "review_priority_counts": review_priority_counts,
            "items": enriched_items,
        }

    async def list_research_official_mapping_override_candidates(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        include_mapping: bool = True,
    ) -> Dict[str, Any]:
        """Export official-code override candidates ready for manual_overrides review."""
        backlog_fn = (
            self._hook("list_research_unmapped_official_industry_code_backlog")
            or self.list_research_unmapped_official_industry_code_backlog
        )
        backlog_payload = await backlog_fn(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=limit,
            offset=offset,
            include_mapping=include_mapping,
            override_candidate_ready_only=True,
        )
        manual_overrides: Dict[str, Dict[str, Any]] = {}
        for item in backlog_payload.get("items", []):
            suggestion = item.get("manual_override_suggestion") or {}
            official_code = suggestion.get("official_industry_code")
            taxonomy_code = suggestion.get("taxonomy_industry_code")
            if not official_code or not taxonomy_code:
                continue
            manual_overrides[str(official_code)] = {
                "taxonomy_industry_code": str(taxonomy_code),
                "confidence": suggestion.get("confidence"),
                "reason": suggestion.get("reason"),
            }
        return {
            "taxonomy_system": backlog_payload.get("taxonomy_system"),
            "taxonomy_version": backlog_payload.get("taxonomy_version"),
            "source": backlog_payload.get("source"),
            "source_mode": backlog_payload.get("source_mode"),
            "max_age_days": backlog_payload.get("max_age_days"),
            "limit": backlog_payload.get("limit"),
            "offset": backlog_payload.get("offset"),
            "total": backlog_payload.get("total", 0),
            "current_classification_total": backlog_payload.get("current_classification_total", 0),
            "override_candidate_total": backlog_payload.get("override_candidate_total", 0),
            "review_priority_counts": backlog_payload.get("review_priority_counts", {}),
            "manual_overrides": manual_overrides,
            "items": backlog_payload.get("items", []),
        }

    async def get_research_official_mapping_override_review(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        max_age_days: Optional[int] = None,
        include_mapping: bool = True,
        attention_only: bool = False,
        review_status: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Aggregate configured/ready/applied official override review view."""
        storage, standard_cfg, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        cfg_overrides_fn = (
            self._hook("configured_official_mapping_overrides")
            or self._configured_official_mapping_overrides
        )
        configured_overrides = cfg_overrides_fn(standard_cfg)
        candidates_fn = (
            self._hook("list_research_official_mapping_override_candidates")
            or self.list_research_official_mapping_override_candidates
        )
        ready_payload = await candidates_fn(
            taxonomy_system=resolved_system,
            taxonomy_version=resolved_version,
            source=source,
            source_mode=source_mode,
            max_age_days=max_age_days,
            limit=500,
            offset=0,
            include_mapping=include_mapping,
        )
        persisted_rows = await asyncio.to_thread(
            storage.get_official_industry_code_mappings,
            taxonomy_system=resolved_system,
            taxonomy_version=resolved_version,
            max_age_days=max_age_days,
        )

        applied_overrides: Dict[str, Dict[str, Any]] = {}
        for row in persisted_rows:
            mapping = row.get("mapping") or {}
            if str(mapping.get("mapping_source") or "") != "manual_override":
                continue
            official_code = str(row.get("official_industry_code") or "").strip()
            if not official_code:
                continue
            applied_overrides[official_code] = {
                "official_industry_code": official_code,
                "taxonomy_industry_code": (
                    row.get("mapped_industry_code") or row.get("best_taxonomy_industry_code")
                ),
                "mapping_source": mapping.get("mapping_source"),
                "override_reason": mapping.get("override_reason"),
                "built_at": row.get("built_at"),
                "source": row.get("source"),
                "source_mode": row.get("source_mode"),
            }

        ready_candidates = {
            str(code): dict(payload)
            for code, payload in (ready_payload.get("manual_overrides") or {}).items()
        }
        union_codes = sorted(
            set(configured_overrides) | set(ready_candidates) | set(applied_overrides)
        )
        requested_statuses = {
            str(status).strip() for status in (review_status or []) if str(status).strip()
        }
        classify_fn = (
            self._hook("classify_official_override_review_status")
            or self._classify_official_override_review_status
        )
        items: List[Dict[str, Any]] = []
        for official_code in union_codes:
            configured = configured_overrides.get(official_code)
            ready_candidate = ready_candidates.get(official_code)
            applied = applied_overrides.get(official_code)
            item_status, status_reason = classify_fn(
                configured_override=configured,
                ready_candidate=ready_candidate,
                applied_override=applied,
            )
            items.append(
                {
                    "official_industry_code": official_code,
                    "review_status": item_status,
                    "status_reason": status_reason,
                    "configured_override": configured,
                    "ready_candidate": ready_candidate,
                    "applied_override": applied,
                }
            )

        if attention_only:
            items = [
                item
                for item in items
                if str(item.get("review_status") or "") != "configured_and_applied"
            ]
        if requested_statuses:
            items = [
                item for item in items if str(item.get("review_status") or "") in requested_statuses
            ]

        status_counts: Dict[str, int] = {}
        pending_manual_overrides: Dict[str, Dict[str, Any]] = {}
        for item in items:
            item_status = str(item.get("review_status") or "")
            status_counts[item_status] = status_counts.get(item_status, 0) + 1
            ready_candidate = item.get("ready_candidate")
            if item_status == "ready_candidate_pending_config" and ready_candidate:
                pending_manual_overrides[str(item.get("official_industry_code"))] = dict(
                    ready_candidate
                )

        return {
            "taxonomy_system": resolved_system,
            "taxonomy_version": resolved_version,
            "source": source,
            "source_mode": source_mode,
            "max_age_days": max_age_days,
            "attention_only": attention_only,
            "review_status": sorted(requested_statuses),
            "configured_override_total": len(configured_overrides),
            "ready_candidate_total": int(ready_payload.get("override_candidate_total", 0)),
            "applied_override_total": len(applied_overrides),
            "pending_manual_override_total": len(pending_manual_overrides),
            "status_counts": status_counts,
            "pending_manual_overrides": pending_manual_overrides,
            "items": items,
        }

    async def get_research_industry_standard_readiness(
        self,
        *,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return strict Shenwan readiness and relative-valuation rollout status."""
        storage, standard_cfg, resolved_system, resolved_version = self._taxonomy_context(
            taxonomy_system, taxonomy_version
        )
        mapping_cfg = standard_cfg.get("official_mapping", {})
        readiness_backlog_limit = int(mapping_cfg.get("readiness_backlog_limit", 5))
        readiness_override_review_limit = int(mapping_cfg.get("readiness_override_review_limit", 5))
        markets = list(self.research_config.markets)
        optional_empty_exchanges: Set[str] = set()
        if not bool(standard_cfg.get("classification_primary_enabled", False)):
            optional_empty_exchanges = get_optional_empty_exchanges(self.research_config, "industry")

        target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
            markets, excluded_exchanges=optional_empty_exchanges
        )

        def _load_storage_state() -> Dict[str, Any]:
            kw = {"taxonomy_system": resolved_system, "taxonomy_version": resolved_version}
            return {
                "mapping_counts": storage.summarize_official_industry_code_mappings(**kw),
                "mapping_cache_info": storage.get_latest_official_industry_code_mapping_cache_info(
                    **kw
                ),
                "official_classifications": storage.summarize_official_industry_classifications(
                    **kw
                ),
                "memberships": storage.summarize_industry_memberships(**kw),
                "authoritative_by_exchange": storage.count_industry_memberships_by_exchange(
                    **kw, mapping_status="authoritative"
                ),
                "unmapped_backlog_summary": storage.summarize_unmapped_official_industry_code_backlog(
                    **kw
                ),
                "top_unmapped_backlog": storage.list_unmapped_official_industry_code_backlog(
                    **kw, limit=readiness_backlog_limit, offset=0, include_mapping=False
                ),
                "index_analysis": storage.summarize_industry_index_analysis_daily(**kw),
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        override_review_fn = (
            self._hook("get_research_official_mapping_override_review")
            or self.get_research_official_mapping_override_review
        )
        override_review = await override_review_fn(
            taxonomy_system=resolved_system,
            taxonomy_version=resolved_version,
            include_mapping=True,
        )
        mapping_counts = storage_state["mapping_counts"]
        mapping_cache_info = storage_state["mapping_cache_info"]
        official_classifications = storage_state["official_classifications"]
        memberships = storage_state["memberships"]
        authoritative_by_exchange = storage_state["authoritative_by_exchange"]
        unmapped_backlog_summary = storage_state["unmapped_backlog_summary"]
        top_unmapped_backlog = storage_state["top_unmapped_backlog"]
        index_analysis_summary = storage_state["index_analysis"]

        latest_built_at = None if not mapping_cache_info else mapping_cache_info.get("built_at")
        latest_updated_at = None if not mapping_cache_info else mapping_cache_info.get("updated_at")
        cache_max_age_days = int(mapping_cfg.get("cache_max_age_days", 7))
        minimum_mapping_rows = int(mapping_cfg.get("minimum_mapping_rows", 0))
        minimum_mapped_rows = int(mapping_cfg.get("minimum_mapped_rows", 0))
        mapped_count = int(mapping_counts.get("mapped", 0))
        unmapped_count = int(mapping_counts.get("unmapped", 0))
        mapping_total = mapped_count + unmapped_count

        cache_fresh = False
        if latest_built_at:
            try:
                built_at_dt = datetime.fromisoformat(str(latest_built_at))
                cache_fresh = get_shanghai_time() - built_at_dt <= timedelta(days=cache_max_age_days)
            except ValueError:
                cache_fresh = False

        classification_total = int(official_classifications.get("total", 0))
        membership_total = int(memberships.get("total", 0))
        authoritative_total = int(memberships.get("counts", {}).get("authoritative", 0))
        override_status_counts = dict(override_review.get("status_counts", {}) or {})
        attention_status_counts = {
            status: int(count)
            for status, count in override_status_counts.items()
            if status != "configured_and_applied" and int(count or 0) > 0
        }
        override_top_items = [
            {
                "official_industry_code": item.get("official_industry_code"),
                "review_status": item.get("review_status"),
                "status_reason": item.get("status_reason"),
            }
            for item in (override_review.get("items", []) or [])
            if str(item.get("review_status") or "") != "configured_and_applied"
        ][:readiness_override_review_limit]

        exchange_coverage = []
        for exchange in markets:
            target_instruments = int(target_by_exchange.get(exchange, 0))
            authoritative_memberships = int(authoritative_by_exchange.get(exchange, 0))
            exchange_coverage.append(
                {
                    "exchange": exchange,
                    "target_instruments": target_instruments,
                    "authoritative_memberships": authoritative_memberships,
                    "coverage_ratio": (
                        authoritative_memberships / target_instruments
                        if target_instruments > 0
                        else 1.0
                    ),
                    "ready": authoritative_memberships >= target_instruments,
                }
            )

        blockers: List[str] = []
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if target_total > 0 and authoritative_total < target_total:
            blockers.append("authoritative_membership_coverage_incomplete")

        industry_standard_ready = len(blockers) == 0
        valuation_relative_cfg = self.research_config.modules.get("valuation", {}).get(
            "relative", {}
        )
        require_authoritative = bool(valuation_relative_cfg.get("require_authoritative", True))
        if require_authoritative:
            relative_valuation_ready = industry_standard_ready
            relative_valuation_blockers = blockers.copy()
        else:
            membership_coverage_ready = target_total > 0 and membership_total >= target_total
            relative_valuation_ready = membership_coverage_ready
            relative_valuation_blockers = (
                [] if membership_coverage_ready else ["membership_coverage_incomplete"]
            )

        return {
            "taxonomy_system": resolved_system,
            "taxonomy_version": resolved_version,
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "official_mapping_cache": {
                "total": mapping_total,
                "mapped": mapped_count,
                "unmapped": unmapped_count,
                "latest_built_at": latest_built_at,
                "latest_updated_at": latest_updated_at,
                "source": None if not mapping_cache_info else mapping_cache_info.get("source"),
                "source_mode": (
                    None if not mapping_cache_info else mapping_cache_info.get("source_mode")
                ),
                "cache_max_age_days": cache_max_age_days,
                "minimum_mapping_rows": minimum_mapping_rows,
                "minimum_mapped_rows": minimum_mapped_rows,
                "fresh": cache_fresh,
                "meets_minimum_rows": mapping_total >= minimum_mapping_rows,
                "meets_minimum_mapped_rows": mapped_count >= minimum_mapped_rows,
            },
            "official_classifications": {
                "total": classification_total,
                "counts": official_classifications.get("counts", {}),
                "latest_updated_at": official_classifications.get("latest_updated_at"),
                "latest_data_as_of": official_classifications.get("latest_official_update_time"),
                "meets_target_universe": (
                    classification_total >= target_total if target_total > 0 else False
                ),
            },
            "memberships": {
                "total": membership_total,
                "counts": memberships.get("counts", {}),
                "latest_updated_at": memberships.get("latest_updated_at"),
                "latest_data_as_of": memberships.get("latest_data_as_of"),
                "meets_target_universe": (
                    authoritative_total >= target_total if target_total > 0 else False
                ),
            },
            "unmapped_backlog": {
                "official_code_total": int(unmapped_backlog_summary.get("official_code_total", 0)),
                "current_classification_total": int(
                    unmapped_backlog_summary.get("current_classification_total", 0)
                ),
                "top_items": [
                    {
                        "official_industry_code": item.get("official_industry_code"),
                        "best_taxonomy_industry_code": item.get("best_taxonomy_industry_code"),
                        "current_classification_count": int(
                            item.get("current_classification_count", 0)
                        ),
                        "impacted_exchange_counts": item.get("impacted_exchange_counts", {}),
                        "sample_instruments": item.get("sample_instruments", []),
                    }
                    for item in top_unmapped_backlog
                ],
            },
            "override_review": {
                "requires_attention": bool(attention_status_counts),
                "configured_override_total": int(override_review.get("configured_override_total", 0)),
                "ready_candidate_total": int(override_review.get("ready_candidate_total", 0)),
                "applied_override_total": int(override_review.get("applied_override_total", 0)),
                "pending_manual_override_total": int(
                    override_review.get("pending_manual_override_total", 0)
                ),
                "status_counts": override_status_counts,
                "top_items": override_top_items,
            },
            "exchange_coverage": exchange_coverage,
            "industry_standard_ready": industry_standard_ready,
            "blockers": blockers,
            "relative_valuation": {
                "require_authoritative": require_authoritative,
                "benchmark_level": int(valuation_relative_cfg.get("benchmark_level", 2)),
                "ready": relative_valuation_ready,
                "blockers": relative_valuation_blockers,
            },
            "index_analysis": {
                "enabled": bool(
                    self.research_config.sources.get("swsresearch", {})
                    .get("index_analysis", {})
                    .get("enabled", False)
                ),
                "total": int(index_analysis_summary.get("total", 0)),
                "distinct_index_codes": int(index_analysis_summary.get("distinct_index_codes", 0)),
                "latest_trade_date": index_analysis_summary.get("latest_trade_date"),
                "latest_updated_at": index_analysis_summary.get("latest_updated_at"),
                "index_type_counts": index_analysis_summary.get("index_type_counts", {}),
            },
        }

    @staticmethod
    def _official_mapping_backlog_review_config(standard_cfg: Dict[str, Any]) -> Dict[str, Any]:
        review_cfg = standard_cfg.get("official_mapping", {}).get("backlog_review", {})
        return {
            "minimum_current_classification_count": max(
                1, int(review_cfg.get("minimum_current_classification_count", 1))
            ),
            "minimum_overlap_count": max(1, int(review_cfg.get("minimum_overlap_count", 1))),
            "minimum_precision": float(review_cfg.get("minimum_precision", 0.0)),
            "minimum_recall": float(review_cfg.get("minimum_recall", 0.0)),
            "minimum_top_candidate_overlap_gap": max(
                0, int(review_cfg.get("minimum_top_candidate_overlap_gap", 0))
            ),
        }

    @staticmethod
    def _configured_official_mapping_overrides(
        standard_cfg: Dict[str, Any],
    ) -> Dict[str, Dict[str, Any]]:
        raw = standard_cfg.get("official_mapping", {}).get("manual_overrides", {}) or {}
        if not isinstance(raw, dict):
            return {}
        normalized: Dict[str, Dict[str, Any]] = {}
        for official_code, payload in raw.items():
            code = str(official_code or "").strip()
            if not code or not isinstance(payload, dict):
                continue
            taxonomy_code = str(payload.get("taxonomy_industry_code") or "").strip()
            if not taxonomy_code:
                continue
            normalized[code] = {
                "taxonomy_industry_code": taxonomy_code,
                "confidence": payload.get("confidence"),
                "reason": payload.get("reason"),
            }
        return normalized

    @staticmethod
    def _classify_official_override_review_status(
        *,
        configured_override: Optional[Dict[str, Any]],
        ready_candidate: Optional[Dict[str, Any]],
        applied_override: Optional[Dict[str, Any]],
    ) -> Tuple[str, str]:
        configured_code = (
            str(configured_override.get("taxonomy_industry_code") or "").strip()
            if configured_override
            else ""
        )
        ready_code = (
            str(ready_candidate.get("taxonomy_industry_code") or "").strip()
            if ready_candidate
            else ""
        )
        applied_code = (
            str(applied_override.get("taxonomy_industry_code") or "").strip()
            if applied_override
            else ""
        )
        if configured_override and applied_override:
            if configured_code and configured_code == applied_code:
                if ready_candidate and ready_code and ready_code != configured_code:
                    return (
                        "configured_ready_candidate_mismatch",
                        "ready_candidate_differs_from_configured_override",
                    )
                return ("configured_and_applied", "configured_override_reflected_in_mapping_cache")
            return (
                "configured_applied_mismatch",
                "applied_manual_override_differs_from_current_config",
            )
        if configured_override and not applied_override:
            if ready_candidate and ready_code and ready_code != configured_code:
                return (
                    "configured_ready_candidate_mismatch",
                    "configured_override_differs_from_ready_candidate",
                )
            return ("configured_not_applied", "configured_override_not_reflected_in_mapping_cache")
        if applied_override and not configured_override:
            return (
                "applied_not_configured",
                "mapping_cache_contains_manual_override_without_config_entry",
            )
        if ready_candidate and not configured_override:
            return ("ready_candidate_pending_config", "ready_candidate_not_yet_configured")
        return ("review_only", "review_state_could_not_be_classified")

    @classmethod
    def _enrich_unmapped_backlog_item(
        cls,
        item: Dict[str, Any],
        review_cfg: Dict[str, Any],
    ) -> Dict[str, Any]:
        enriched = dict(item)
        candidate_rankings = list((enriched.get("mapping") or {}).get("candidate_rankings") or [])
        current_count = int(enriched.get("current_classification_count", 0) or 0)
        best_candidate = candidate_rankings[0] if candidate_rankings else None
        second_candidate = candidate_rankings[1] if len(candidate_rankings) > 1 else None
        top_gap = None
        if best_candidate is not None and second_candidate is not None:
            top_gap = int(best_candidate.get("overlap_count", 0) or 0) - int(
                second_candidate.get("overlap_count", 0) or 0
            )
        has_current_impact = current_count >= review_cfg["minimum_current_classification_count"]
        has_best_candidate = bool(
            best_candidate and str(best_candidate.get("taxonomy_industry_code") or "").strip()
        )
        candidate_strength_ready = (
            has_best_candidate
            and int(best_candidate.get("overlap_count", 0) or 0)
            >= review_cfg["minimum_overlap_count"]
            and float(best_candidate.get("precision", 0.0) or 0.0)
            >= review_cfg["minimum_precision"]
            and float(best_candidate.get("recall", 0.0) or 0.0) >= review_cfg["minimum_recall"]
        )
        gap_ready = second_candidate is None or (
            top_gap is not None and top_gap >= review_cfg["minimum_top_candidate_overlap_gap"]
        )
        override_candidate_ready = (
            has_current_impact and has_best_candidate and candidate_strength_ready and gap_ready
        )
        if override_candidate_ready:
            reason = (
                "single_strong_candidate_with_current_impact"
                if second_candidate is None
                else "top_candidate_clearly_leads_with_current_impact"
            )
            priority = "high"
        elif not has_best_candidate:
            reason = "no_candidate_rankings"
            priority = "low" if current_count <= 0 else "medium"
        elif not has_current_impact:
            reason = "no_current_impact"
            priority = "low"
        elif not candidate_strength_ready:
            reason = "candidate_strength_below_threshold"
            priority = "medium"
        else:
            reason = "top_candidate_gap_too_small"
            priority = "medium"

        enriched["review_priority"] = priority
        enriched["override_candidate_ready"] = override_candidate_ready
        enriched["override_candidate_reason"] = reason
        enriched["candidate_count"] = len(candidate_rankings)
        enriched["top_candidate_overlap_gap"] = top_gap
        enriched["manual_override_suggestion"] = cls._build_manual_override_suggestion(
            enriched,
            best_candidate=best_candidate,
            override_candidate_ready=override_candidate_ready,
        )
        return enriched

    @staticmethod
    def _build_manual_override_suggestion(
        item: Dict[str, Any],
        *,
        best_candidate: Optional[Dict[str, Any]],
        override_candidate_ready: bool,
    ) -> Optional[Dict[str, Any]]:
        if not override_candidate_ready or not best_candidate:
            return None
        taxonomy_code = str(best_candidate.get("taxonomy_industry_code") or "").strip()
        if not taxonomy_code:
            return None
        official_code = str(item.get("official_industry_code") or "").strip()
        reason = (
            "Suggested from official mapping backlog: "
            f"{item.get('override_candidate_reason')} "
            f"(current_classification_count={int(item.get('current_classification_count', 0) or 0)}, "
            f"overlap={int(best_candidate.get('overlap_count', 0) or 0)}, "
            f"precision={float(best_candidate.get('precision', 0.0) or 0.0):.4f}, "
            f"recall={float(best_candidate.get('recall', 0.0) or 0.0):.4f})"
        )
        return {
            "official_industry_code": official_code,
            "taxonomy_industry_code": taxonomy_code,
            "confidence": "review_candidate",
            "reason": reason,
        }
