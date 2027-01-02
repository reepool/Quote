"""Valuation and professional DCF orchestration service.

Extracted from ``data_manager.py`` without importing ``data_manager``,
``api``, ``scheduler``, ``main``, ``utils.task_manager``, ``scripts``,
``tests``, or ``openspec``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

from research.dcf_context_assembler import DcfContextAssembler
from utils.bounded_cache import BoundedTTLCache
from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time


class DcfOrchestrationService:
    """Orchestrate valuation queries, professional DCF runs, and bounded run cache."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        context_assembler: Optional[DcfContextAssembler] = None,
        dcf_run_cache: Optional[Dict[str, Dict[str, Any]]] = None,
        max_entries: Optional[int] = None,
        ttl_seconds: Optional[float] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self._hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})
        modules = getattr(research_config, "modules", None)
        valuation_cfg = (
            modules.get("valuation", {}) if isinstance(modules, Mapping) else {}
        )
        init_cache_cfg = self._dcf_cache_config(valuation_cfg)
        resolved_max_entries = (
            int(max_entries)
            if max_entries is not None
            else int(init_cache_cfg.get("max_entries", 128) or 128)
        )
        resolved_ttl_seconds = (
            float(ttl_seconds)
            if ttl_seconds is not None
            else float((init_cache_cfg.get("ttl_hours", 24) or 24) * 3600)
        )
        self._dcf_run_cache: Any = (
            dcf_run_cache
            if dcf_run_cache is not None
            else BoundedTTLCache(
                max_entries=max(0, resolved_max_entries),
                ttl_seconds=max(0.0, resolved_ttl_seconds),
            )
        )
        self.context_assembler = (
            context_assembler
            if context_assembler is not None
            else DcfContextAssembler(
                db_ops=db_ops,
                research_storage_provider=research_storage_provider,
                research_config=research_config,
                hooks=self._hooks,
            )
        )

    def _hook(self, name: str, fallback: Callable[..., Any]) -> Callable[..., Any]:
        candidate = self._hooks.get(name)
        return candidate if callable(candidate) else fallback

    async def _to_thread(
        self, func: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        runner = self._hooks.get("to_thread")
        if callable(runner):
            return await runner(func, *args, **kwargs)
        return await asyncio.to_thread(func, *args, **kwargs)

    def _require_research_storage(self) -> Any:
        hook = self._hooks.get("require_research_storage")
        if callable(hook):
            return hook()
        if callable(self._research_storage_provider):
            return self._research_storage_provider()
        raise RuntimeError("research storage is unavailable")

    def _run_financial_storage_call(
        self,
        storage: Any,
        method_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        runner = self._hook(
            "run_financial_storage_call",
            DcfContextAssembler._run_financial_storage_call,
        )
        return runner(storage, method_name, *args, **kwargs)

    async def get_research_valuation_history(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 120,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 valuation history。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        rows = await self._to_thread(
            query_service.get_valuation_history_rows,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            limit=limit,
            include_details=include_details,
            calc_method=identity["calc_method"],
            calc_version=identity["calc_version"],
            parameter_hash=identity["parameter_hash"],
            parameter_hashes=identity.get("compatible_parameter_hashes"),
        )
        return valuation_service.build_history_response(rows)

    async def get_research_valuation_percentile(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[date] = None,
        quarters: int = 12,
        metrics: Optional[List[str]] = None,
        min_points: int = 60,
        negative_policy: str = "flag",
        include_series: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域单品种估值历史分位。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        rows = await self._to_thread(
            query_service.get_valuation_history_rows,
            normalized_id,
            start_date=None,
            end_date=None if as_of_date is None else as_of_date.isoformat(),
            limit=0,
            include_details=False,
            calc_method=identity["calc_method"],
            calc_version=identity["calc_version"],
            parameter_hash=identity["parameter_hash"],
            parameter_hashes=identity.get("compatible_parameter_hashes"),
        )
        return valuation_service.build_history_percentile_response(
            rows,
            instrument=instrument,
            as_of_date=None if as_of_date is None else as_of_date.isoformat(),
            quarters=quarters,
            metrics=metrics,
            min_points=min_points,
            negative_policy=negative_policy,
            include_series=include_series,
        )

    async def get_research_relative_valuation(
        self,
        instrument_id: str,
        *,
        max_pe: Optional[float] = None,
        max_pb: Optional[float] = None,
        as_of_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域相对估值。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None

        target_as_of = str(as_of_date)[:10] if as_of_date else None

        from research.query_service import ResearchQueryService
        from research.valuation_service import ResearchValuationService

        query_service = ResearchQueryService(storage)
        module_cfg = deepcopy(module_cfg)
        for key, value in (("max_pe", max_pe), ("max_pb", max_pb)):
            if value is not None:
                if not math.isfinite(value) or value <= 0:
                    raise ValueError(f"{key} must be finite and positive")
                module_cfg.setdefault("relative", {})[key] = value
        valuation_service = ResearchValuationService(module_cfg)
        identity = valuation_service.history_identity()
        subject_kwargs: Dict[str, Any] = {
            "include_details": True,
            "calc_method": identity["calc_method"],
            "calc_version": identity["calc_version"],
            "parameter_hash": identity["parameter_hash"],
            "parameter_hashes": identity.get("compatible_parameter_hashes"),
        }
        if target_as_of is not None:
            subject_kwargs["as_of_date"] = target_as_of
        subject_row = await self._to_thread(
            query_service.get_latest_valuation_history_row,
            normalized_id,
            **subject_kwargs,
        )
        if target_as_of is not None and subject_row is None:
            unavail = valuation_service._relative_unavailable(
                instrument,
                missing_reason="no_valuation_on_or_before_as_of_date",
            )
            unavail["status"] = "unavailable"
            unavail["as_of_date"] = target_as_of
            unavail["valuation_date"] = None
            unavail["data_available_cutoff"] = None
            unavail["extended_multiples"] = {}
            unavail["industry_index_benchmark"] = None
            return unavail

        if target_as_of is not None:
            get_membership = self._hook(
                "_get_dcf_industry_membership",
                self.context_assembler._get_dcf_industry_membership,
            )
            industry_membership = await get_membership(
                storage,
                normalized_id,
                valuation_date=target_as_of,
                historical_request=True,
            )
        else:
            industry_membership = await self._to_thread(
                query_service.get_industry_membership,
                normalized_id,
                include_snapshot=True,
            )

        peer_rows: list[Dict[str, Any]] = []
        relative_cfg = module_cfg.get("relative", {})
        if industry_membership is not None:
            benchmark_context = valuation_service.resolve_relative_benchmark_context(
                industry_membership
            )
            require_authoritative = bool(relative_cfg.get("require_authoritative", True))
            membership_eligible = (
                not require_authoritative
                or industry_membership.get("mapping_status") == "authoritative"
            )
        else:
            benchmark_context = {}
            membership_eligible = False

        if (
            membership_eligible
            and benchmark_context.get("supported")
            and benchmark_context.get("benchmark_code")
        ):
            peer_kwargs: Dict[str, Any] = {
                "exclude_instrument_id": normalized_id,
                "taxonomy_system": industry_membership.get("taxonomy_system", "sw"),
                "taxonomy_version": industry_membership.get("taxonomy_version"),
                "benchmark_field": benchmark_context["benchmark_field"],
                "limit": int(relative_cfg.get("max_peer_rows", 20)),
                "include_details": True,
                "calc_method": identity["calc_method"],
                "calc_version": identity["calc_version"],
                "parameter_hash": identity["parameter_hash"],
                "parameter_hashes": identity.get("compatible_parameter_hashes"),
            }
            if target_as_of is not None:
                peer_kwargs["as_of_date"] = target_as_of
            peer_rows = await self._to_thread(
                storage.get_latest_peer_valuation_rows,
                benchmark_context["benchmark_code"],
                **peer_kwargs,
            )

        subject_val_date = (
            str(subject_row.get("as_of_date") or "")[:10] or None
            if subject_row is not None
            else None
        )
        if target_as_of and subject_val_date:
            rel_cutoff: Optional[str] = min(subject_val_date, target_as_of)
        else:
            rel_cutoff = target_as_of or subject_val_date or (
                str(subject_row.get("data_as_of") or "")[:10] or None
                if subject_row is not None
                else None
            )

        extended_multiples: Dict[str, Any] = {}
        if subject_row is not None and hasattr(storage, "get_financial_statement_bundles"):
            try:
                fin_hist = await self._to_thread(self._run_financial_storage_call, storage, "get_financial_statement_bundles", normalized_id, include_statements=True, limit=24)
                if isinstance(fin_hist, list) and fin_hist:
                    merged_facts, pit_hist = valuation_service.prepare_pit_relative_facts(fin_hist, as_of_date=rel_cutoff, exchange=instrument.get("exchange"))
                    if merged_facts.get("shares_outstanding") is None and hasattr(storage, "get_latest_valuation_input") and rel_cutoff:
                        vi = await self._to_thread(storage.get_latest_valuation_input, normalized_id, as_of_date=rel_cutoff, include_diagnostics=False)
                        if isinstance(vi, dict) and vi.get("shares_outstanding"):
                            merged_facts["shares_outstanding"] = vi["shares_outstanding"]
                    corp_rows: List[Dict[str, Any]] = []
                    if hasattr(storage, "get_canonical_corporate_actions"):
                        loaded = await self._to_thread(storage.get_canonical_corporate_actions, normalized_id)
                        corp_rows = loaded if isinstance(loaded, list) else []
                    if not corp_rows:
                        from research.dcf_input_governance import load_canonical_dividend_rows
                        qdb = getattr(self.db_ops, "db_path", None) or getattr(getattr(self.db_ops, "db", None), "db_path", None)
                        corp_rows = await self._to_thread(load_canonical_dividend_rows, str(qdb) if qdb else None, normalized_id)
                    extended_multiples = valuation_service.compute_extended_relative_multiples(
                        market_cap=subject_row.get("market_cap"), latest_facts=merged_facts,
                        pe_ttm=subject_row.get("pe_ttm") or subject_row.get("pe_ratio"),
                        financial_history=pit_hist, corporate_action_rows=corp_rows, as_of_date=rel_cutoff,
                    )
            except Exception:
                extended_multiples = {}

        result = valuation_service.build_relative_valuation(
            instrument=instrument,
            subject_row=subject_row,
            industry_membership=industry_membership,
            peer_rows=peer_rows,
            extended_multiples=extended_multiples,
        )
        result["as_of_date"] = target_as_of or subject_val_date
        result["valuation_date"] = subject_val_date
        peer_dates = [
            str(r.get("as_of_date") or "")[:10]
            for r in peer_rows
            if r.get("as_of_date")
        ]
        cutoff_candidates = [d for d in (subject_val_date, *peer_dates) if d]
        if target_as_of is not None:
            bounded_candidates = [d for d in cutoff_candidates if d <= target_as_of]
            result["data_available_cutoff"] = (
                max(bounded_candidates) if bounded_candidates else target_as_of
            )
            result["data_as_of"] = result["data_available_cutoff"]
        else:
            result["data_available_cutoff"] = (
                max(cutoff_candidates) if cutoff_candidates else subject_val_date
            )

        if target_as_of is not None:
            alias_map = {
                "sw_l1_code": "sw_l1_index_code",
                "sw_l2_code": "sw_l2_index_code",
                "sw_l3_code": "sw_l3_index_code",
            }
            bm_field = benchmark_context.get("benchmark_field")
            alias_field = alias_map.get(str(bm_field or ""))
            sw_idx = (
                str((industry_membership or {}).get(alias_field) or "").strip()
                if alias_field
                else ""
            )
            if not sw_idx and bm_field and alias_field:
                sw_idx = await self.context_assembler.resolve_historical_sw_index_code(
                    storage, industry_membership, bm_field
                ) or ""
            if sw_idx and hasattr(storage, "list_industry_index_analysis_daily"):
                rows = await self._to_thread(
                    storage.list_industry_index_analysis_daily,
                    taxonomy_system=(industry_membership or {}).get("taxonomy_system", "sw"),
                    taxonomy_version=(industry_membership or {}).get("taxonomy_version"),
                    sw_index_code=sw_idx,
                    end_date=target_as_of,
                    limit=1,
                    include_payload=False,
                )
                latest_bm = rows[0] if rows else None
                result["industry_index_benchmark"] = {
                    "benchmark_field": bm_field,
                    "alias_field": alias_field,
                    "sw_index_code": sw_idx,
                    "missing_reason": None if latest_bm else "index_analysis_not_found",
                    "index_analysis": latest_bm,
                }
            elif bm_field and alias_field:
                result["industry_index_benchmark"] = {
                    "benchmark_field": bm_field,
                    "alias_field": alias_field,
                    "sw_index_code": sw_idx or None,
                    "missing_reason": "membership_has_no_sw_index_alias" if not sw_idx else "index_analysis_not_found",
                    "index_analysis": None,
                }
            else:
                result["industry_index_benchmark"] = None
        else:
            benchmark_hook = self._hooks.get(
                "get_research_industry_index_benchmark_for_membership"
            )
            if not callable(benchmark_hook):
                raise RuntimeError(
                    "get_research_industry_index_benchmark_for_membership hook is unavailable"
                )
            result["industry_index_benchmark"] = await benchmark_hook(
                storage,
                industry_membership,
                benchmark_context.get("benchmark_field"),
                include_payload=False,
            )
        return result

    async def _prepare_dcf_context(
        self,
        storage: Any,
        instrument: Dict[str, Any],
        normalized_id: str,
        *,
        target_valuation_date: str,
        historical_request: bool,
        allow_empty_bundle: bool = False,
    ) -> Optional[tuple[Dict[str, Any], Dict[str, Any], Optional[Dict[str, Any]], Dict[str, Any]]]:
        """Shared PIT financial normalization and local enrichment pipeline for DCF & readiness."""
        financial_history: List[Dict[str, Any]] = []
        if hasattr(storage, "get_financial_statement_bundles"):
            financial_history = await self._to_thread(
                self._run_financial_storage_call,
                storage,
                "get_financial_statement_bundles",
                normalized_id,
                include_statements=False,
                limit=80 if historical_request else 16,
            )
            if not isinstance(financial_history, list):
                financial_history = []
        if not financial_history and hasattr(storage, "get_financial_statement_bundle"):
            latest_bundle = await self._to_thread(
                self._run_financial_storage_call,
                storage,
                "get_financial_statement_bundle",
                normalized_id,
                include_statements=False,
            )
            if isinstance(latest_bundle, dict):
                financial_history = [latest_bundle]
        if not financial_history:
            if not allow_empty_bundle:
                return None
            financial_history = [{"instrument_id": normalized_id}]

        from research.dcf_input_governance import (
            derive_capital_expenditure,
            derive_cash_and_debt,
            derive_tier0_financial_fields,
            derive_ttm_financial_flows,
            derive_working_capital_change,
            enrich_instrument_with_industry,
            resolve_financial_availability,
            select_financial_bundle_as_of,
        )

        exchange = instrument.get("exchange")
        any_resolvable_date = any(
            resolve_financial_availability(item, exchange=exchange).get("data_available_date")
            for item in financial_history
            if isinstance(item, dict)
        )
        if any_resolvable_date:
            pit_financial_history = [
                item
                for item in financial_history
                if isinstance(item, dict)
                and (
                    (avail_date := resolve_financial_availability(item, exchange=exchange).get("data_available_date"))
                    and avail_date <= target_valuation_date
                )
            ]
        else:
            pit_financial_history = list(financial_history)

        financial_bundle = select_financial_bundle_as_of(
            pit_financial_history,
            valuation_date=target_valuation_date,
            exchange=exchange,
        )
        if financial_bundle is None:
            if historical_request or any_resolvable_date:
                financial_bundle = {
                    "instrument_id": normalized_id,
                    "latest_facts": {},
                    "blockers": ["no_pit_financial_data_before_valuation_date"],
                    "warnings": ["all_local_financial_statements_after_valuation_date"],
                    "data_available_date": None,
                    "report_period": None,
                    "lineage": {
                        "pit_filtered_out_count": len(financial_history),
                        "valuation_date": target_valuation_date,
                    },
                }
            else:
                # Compatibility strictly for synthetic/test bundles without top-level period metadata.
                financial_bundle = deepcopy(financial_history[0])

        get_membership = self._hook(
            "_get_dcf_industry_membership",
            self.context_assembler._get_dcf_industry_membership,
        )
        industry_membership = await get_membership(
            storage,
            normalized_id,
            valuation_date=target_valuation_date,
            historical_request=historical_request,
        )
        instrument = enrich_instrument_with_industry(instrument, industry_membership)
        lineage = financial_bundle.get("lineage")
        if not isinstance(lineage, dict):
            lineage = {}
            financial_bundle["lineage"] = lineage
        if industry_membership:
            financial_bundle["dcf_industry_membership"] = deepcopy(industry_membership)
            lineage["industry_membership"] = {
                "taxonomy_system": industry_membership.get("taxonomy_system"),
                "taxonomy_version": industry_membership.get("taxonomy_version"),
                "industry_code": industry_membership.get("industry_code"),
                "sw_l1_code": industry_membership.get("sw_l1_code"),
                "sw_l2_code": industry_membership.get("sw_l2_code"),
                "sw_l3_code": industry_membership.get("sw_l3_code"),
                "mapping_status": industry_membership.get("mapping_status"),
                "effective_date": industry_membership.get("effective_date"),
                "source": industry_membership.get("source"),
                "source_mode": industry_membership.get("source_mode"),
                "data_as_of": industry_membership.get("data_as_of"),
            }

        resolve_profile = self._hook(
            "_resolve_business_profile_context",
            self.context_assembler._resolve_business_profile_context,
        )
        business_profile_context = await resolve_profile(
            storage,
            normalized_id,
            valuation_date=target_valuation_date,
            industry_membership=industry_membership,
            include_candidates=False,
        )
        financial_bundle["business_profile_context"] = business_profile_context
        lineage["business_profile_context"] = {
            "profile_version": business_profile_context.get("profile_version"),
            "lineage_hash": business_profile_context.get("lineage_hash"),
            "data_available_cutoff": business_profile_context.get("data_available_cutoff"),
            "status": business_profile_context.get("status"),
            "knowledge_module_id": business_profile_context.get("knowledge_module_id"),
        }

        report_period = str(
            financial_bundle.get("report_period")
            or (financial_bundle.get("latest_facts") or {}).get("report_period")
            or ""
        )[:10]
        latest_facts = financial_bundle.get("latest_facts")
        if not isinstance(latest_facts, dict):
            latest_facts = {}
            financial_bundle["latest_facts"] = latest_facts

        if report_period:
            ttm_context = derive_ttm_financial_flows(
                pit_financial_history,
                selected_report_period=report_period,
            )
            financial_bundle["ttm_financial_flows_context"] = ttm_context
            financial_bundle["ttm_bridge_status"] = ttm_context.get("status")
            financial_bundle["ttm_bridge_incomplete_fields"] = list(
                ttm_context.get("incomplete_fields") or []
            )
            for field_name, ttm_value in (ttm_context.get("values") or {}).items():
                financial_bundle[field_name] = ttm_value
                latest_facts[field_name] = ttm_value
            lineage["ttm_financial_flows"] = ttm_context

            capex_context = derive_capital_expenditure(
                pit_financial_history,
                selected_report_period=report_period,
            )
            financial_bundle["capital_expenditure_context"] = capex_context
            if capex_context.get("value") is not None:
                financial_bundle["capital_expenditure"] = capex_context["value"]
                latest_facts["capital_expenditure"] = capex_context["value"]
                lineage["capital_expenditure"] = capex_context

            da_context = (ttm_context.get("fields") or {}).get("depreciation_and_amortization")
            if isinstance(da_context, dict):
                financial_bundle["depreciation_and_amortization_context"] = da_context
                if da_context.get("value") is not None:
                    financial_bundle["depreciation_and_amortization"] = da_context["value"]
                    latest_facts["depreciation_and_amortization"] = da_context["value"]
                    lineage["depreciation_and_amortization"] = da_context

            nwc_context = derive_working_capital_change(
                pit_financial_history,
                selected_report_period=report_period,
            )
            financial_bundle["working_capital_change_context"] = nwc_context
            if nwc_context.get("value") is not None:
                financial_bundle["change_in_working_capital"] = nwc_context["value"]
                latest_facts["change_in_working_capital"] = nwc_context["value"]
                lineage["change_in_working_capital"] = nwc_context

        balance_sheet_context = derive_cash_and_debt(financial_bundle)
        financial_bundle["cash_and_debt_context"] = balance_sheet_context
        for field_name in (
            "cash_and_equivalents",
            "total_debt",
            "lease_liabilities",
            "minority_interest",
            "investment_property",
        ):
            if balance_sheet_context.get(field_name) is not None:
                financial_bundle[field_name] = balance_sheet_context[field_name]
                latest_facts[field_name] = balance_sheet_context[field_name]
        lineage["cash_and_debt"] = balance_sheet_context

        tier0_context = derive_tier0_financial_fields(financial_bundle)
        for field_name, value in (tier0_context.get("values") or {}).items():
            if financial_bundle.get(field_name) is None:
                financial_bundle[field_name] = value
            latest_facts.setdefault(field_name, value)
        if tier0_context.get("values"):
            lineage["tier0_financial_fields"] = tier0_context

        enrich_shares = self._hook(
            "_enrich_dcf_bundle_with_local_shares",
            self.context_assembler._enrich_dcf_bundle_with_local_shares,
        )
        financial_bundle = await enrich_shares(
            storage,
            normalized_id,
            financial_bundle,
            valuation_date=target_valuation_date,
        )
        enrich_broker = self._hook(
            "_enrich_dcf_bundle_with_broker_risk_control_facts",
            self.context_assembler._enrich_dcf_bundle_with_broker_risk_control_facts,
        )
        try:
            financial_bundle = await self._to_thread(
                enrich_broker,
                storage,
                normalized_id,
                financial_bundle,
                valuation_date=target_valuation_date,
            )
        except TypeError:
            financial_bundle = await self._to_thread(
                enrich_broker,
                storage,
                normalized_id,
                financial_bundle,
            )

        enrich_dividends = self._hook(
            "_enrich_dcf_bundle_with_corporate_action_dividends",
            self.context_assembler._enrich_dcf_bundle_with_corporate_action_dividends,
        )
        financial_bundle = await self._to_thread(
            enrich_dividends,
            storage,
            normalized_id,
            financial_bundle,
            valuation_date=target_valuation_date,
        )
        enrich_regulatory = self._hook(
            "_enrich_dcf_bundle_with_regulatory_facts",
            self.context_assembler._enrich_dcf_bundle_with_regulatory_facts,
        )
        financial_bundle = await self._to_thread(
            enrich_regulatory,
            storage,
            normalized_id,
            financial_bundle,
            valuation_date=target_valuation_date,
        )
        return instrument, financial_bundle, industry_membership, business_profile_context

    async def get_research_dcf_valuation(
        self,
        instrument_id: str,
        *,
        growth_rate: Optional[float] = None,
        discount_rate: Optional[float] = None,
        terminal_growth: Optional[float] = None,
        projection_years: Optional[int] = None,
        model_profile: Optional[str] = None,
        model_strategy: Optional[str] = None,
        valuation_date: Optional[str] = None,
        scenario_set: Optional[str] = None,
        terminal_method: Optional[str] = None,
        cash_flow_model: Optional[str] = None,
        include_forecast_rows: bool = True,
        include_sensitivity: bool = True,
        include_lineage: bool = True,
        include_model_comparison: bool = False,
        include_workbook: bool = False,
        workbook_style: Optional[str] = None,
        force_model: bool = False,
        research_mode: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """读取研究域 DCF 估值。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_valuation_date = str(
            valuation_date or get_shanghai_time().date().isoformat()
        )[:10]

        prepared = await self._prepare_dcf_context(
            storage,
            instrument,
            normalized_id,
            target_valuation_date=target_valuation_date,
            historical_request=valuation_date is not None,
            allow_empty_bundle=False,
        )
        if prepared is None:
            return None
        instrument, financial_bundle, industry_membership, business_profile_context = prepared

        latest_quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            end_date=(
                datetime.fromisoformat(target_valuation_date)
                + timedelta(days=1)
                - timedelta(microseconds=1)
            ),
            limit=1,
            return_format="pandas",
        )
        latest_close = None
        if latest_quotes is not None and not latest_quotes.empty:
            latest_close = float(latest_quotes.iloc[0]["close"])

        overrides = {
            key: value
            for key, value in {
                "growth_rate": growth_rate,
                "discount_rate": discount_rate,
                "terminal_growth": terminal_growth,
                "projection_years": projection_years,
                "model_profile": model_profile,
                "model_strategy": model_strategy,
                "valuation_date": target_valuation_date,
                "scenario_set": scenario_set,
                "terminal_method": terminal_method,
                "cash_flow_model": cash_flow_model,
                "include_forecast_rows": include_forecast_rows,
                "include_sensitivity": include_sensitivity,
                "include_lineage": include_lineage,
                "include_model_comparison": include_model_comparison,
                "include_workbook": include_workbook,
                "workbook_style": workbook_style,
                "force_model": force_model,
                "research_mode": research_mode,
            }.items()
            if value is not None
        }
        overrides["business_profile_context"] = business_profile_context
        await self._attach_dcf_market_inputs(
            storage,
            module_cfg,
            normalized_id,
            instrument,
            financial_bundle,
            target_valuation_date,
            overrides,
        )

        explicit_commodity_price_assumption = "commodity_price_assumption" in overrides
        explicit_cycle_index_level = "cycle_index_level" in overrides
        get_futures_ctx = self._hook(
            "_get_dcf_futures_cycle_context",
            self.context_assembler._get_dcf_futures_cycle_context,
        )
        futures_cycle_context = await get_futures_ctx(
            normalized_id,
            valuation_date=target_valuation_date,
            industry_membership=industry_membership,
            business_profile_context=business_profile_context,
        )
        if futures_cycle_context:
            overrides.setdefault(
                "commodity_price_assumption",
                futures_cycle_context.get("commodity_price_assumption"),
            )
            overrides.setdefault(
                "cycle_index_level",
                futures_cycle_context.get("cycle_index_level"),
            )
            overrides["futures_cycle_context"] = futures_cycle_context

        get_special_ctx = self._hook(
            "_get_dcf_special_commodity_context",
            self.context_assembler._get_dcf_special_commodity_context,
        )
        special_commodity_context = await get_special_ctx(
            valuation_date=overrides.get("valuation_date"),
            target_currency="CNY",
            business_profile_context=business_profile_context,
        )
        if special_commodity_context:
            overrides["special_commodity_market_data_context"] = special_commodity_context
            if special_commodity_context.get("status") == "ready":
                overrides["commodity_cycle_context"] = special_commodity_context
                if not explicit_commodity_price_assumption:
                    overrides["commodity_price_assumption"] = special_commodity_context.get(
                        "commodity_price_assumption"
                    )
                if not explicit_cycle_index_level:
                    overrides["cycle_index_level"] = special_commodity_context.get(
                        "cycle_index_level"
                    )
        elif futures_cycle_context:
            overrides["commodity_cycle_context"] = futures_cycle_context

        get_fx_ctx = self._hook(
            "_get_dcf_fx_context",
            self.context_assembler._get_dcf_fx_context,
        )
        fx_context = await get_fx_ctx(
            valuation_date=overrides.get("valuation_date"),
            research_mode=research_mode,
        )
        if fx_context:
            for assumption_key, assumption in (fx_context.get("assumptions") or {}).items():
                if assumption.get("value") is None:
                    continue
                overrides[assumption_key] = assumption["value"]
                overrides[f"{assumption_key}_source"] = assumption.get("source")
                overrides[f"{assumption_key}_quality_flag"] = assumption.get("quality_flag")
                overrides[f"{assumption_key}_fallback_used"] = assumption.get(
                    "fallback_used", False
                )
                overrides[f"{assumption_key}_as_of_date"] = assumption.get("as_of_date")
                overrides[f"{assumption_key}_last_updated_at"] = assumption.get("last_updated_at")
                overrides[f"{assumption_key}_lineage_hash"] = assumption.get("lineage_hash")
                overrides[f"{assumption_key}_metadata"] = assumption.get("metadata") or {}
            overrides["fx_market_data_context"] = fx_context

        build_key = self._hook("_build_dcf_run_cache_key", self._build_dcf_run_cache_key)
        cache_key = build_key(normalized_id, financial_bundle, latest_close, overrides)
        get_cache = self._hook("_get_dcf_run_cache", self._get_dcf_run_cache)
        cached_result = get_cache(cache_key, module_cfg)
        if cached_result is not None:
            return cached_result

        from research.valuation_service import ResearchValuationService

        valuation_service = ResearchValuationService(module_cfg)
        result = valuation_service.run_dcf(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            overrides=overrides,
        )
        result = deepcopy(result)
        result["business_profile_context"] = business_profile_context
        if futures_cycle_context:
            cyclical_diagnostics = result.setdefault("cyclical_model_diagnostics", {})
            if isinstance(cyclical_diagnostics, dict):
                cyclical_diagnostics["futures_market_data"] = futures_cycle_context
        if special_commodity_context:
            result = deepcopy(result)
            cyclical_diagnostics = result.setdefault("cyclical_model_diagnostics", {})
            if isinstance(cyclical_diagnostics, dict):
                cyclical_diagnostics["special_commodity_market_data"] = special_commodity_context
            if special_commodity_context.get("blockers"):
                result.setdefault("warnings", [])
                for blocker in special_commodity_context.get("blockers") or []:
                    warning = f"special_commodity_market_data_{blocker}"
                    if warning not in result["warnings"]:
                        result["warnings"].append(warning)
        if fx_context:
            result = deepcopy(result)
            result["fx_market_data"] = fx_context
            if fx_context.get("blockers"):
                result.setdefault("warnings", [])
                for blocker in fx_context.get("blockers") or []:
                    warning = f"fx_market_data_{blocker}"
                    if warning not in result["warnings"]:
                        result["warnings"].append(warning)
        if isinstance(result.get("warnings"), list):
            result["warnings"] = list(dict.fromkeys(result["warnings"]))
        store_cache = self._hook("_store_dcf_run_cache", self._store_dcf_run_cache)
        store_cache(cache_key, result, module_cfg)
        return result

    async def get_research_dcf_assumptions(
        self,
        *,
        market: str = "SSE",
        currency: str = "CNY",
    ) -> Dict[str, Any]:
        """读取专业 DCF 本地假设参数。"""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        assumptions = engine.get_assumptions(market=market, currency=currency)
        return {
            "market": market,
            "currency": currency,
            "assumptions": list(assumptions.values()),
            "source_registry": engine.list_assumption_sources(),
        }

    async def refresh_research_dcf_assumptions(
        self,
        *,
        source_profile: str = "manual_config",
        timeout_seconds: Optional[int] = None,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """显式刷新专业 DCF 假设参数。"""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return engine.refresh_assumptions(
            source_profile=source_profile,
            timeout_seconds=timeout_seconds,
            dry_run=dry_run,
        )

    async def get_research_dcf_workbook_artifact(self, artifact_id: str) -> Optional[Path]:
        """Resolve a DCF workbook artifact inside the configured report directory."""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")
        if not artifact_id.startswith("dcf_"):
            raise ValueError("invalid DCF workbook artifact id")
        allowed_chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
        if any(ch not in allowed_chars for ch in artifact_id):
            raise ValueError("invalid DCF workbook artifact id")

        dcf_cfg = module_cfg.get("dcf", {}) if isinstance(module_cfg, dict) else {}
        professional = dcf_cfg.get("professional", {}) if isinstance(dcf_cfg, dict) else {}
        workbook_cfg = professional.get("workbook") or dcf_cfg.get("workbook") or {}
        artifact_dir = Path(workbook_cfg.get("artifact_dir", "data/reports/dcf_workbooks"))
        candidate = (artifact_dir / f"{artifact_id}.xlsx").resolve()
        root = artifact_dir.resolve()
        if root not in candidate.parents:
            raise ValueError("invalid DCF workbook artifact path")
        if not candidate.exists() or not candidate.is_file():
            return None
        return candidate

    def _build_dcf_run_cache_key(
        self,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Dict[str, Any],
    ) -> str:
        hash_fn = self._hook("_stable_hash", self._stable_hash)
        payload = {
            "instrument_id": instrument_id,
            "financial_bundle_hash": hash_fn(financial_bundle),
            "latest_close": latest_close,
            "overrides": overrides,
        }
        return hash_fn(payload)

    def _get_dcf_run_cache(
        self,
        cache_key: str,
        module_cfg: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        cache_cfg_fn = self._hook("_dcf_cache_config", self._dcf_cache_config)
        cache_cfg = cache_cfg_fn(module_cfg)
        if not cache_cfg.get("enabled", False):
            return None
        entry = self._dcf_run_cache.get(cache_key)
        if not entry:
            return None
        now = datetime.now(timezone.utc)
        if entry["expires_at_dt"] <= now:
            self._dcf_run_cache.pop(cache_key, None)
            return None
        result = deepcopy(entry["result"])
        result["cache_info"] = {
            "enabled": True,
            "cache_hit": True,
            "cache_key": cache_key,
            "cached_at": entry["cached_at"],
            "created_at": entry["cached_at"],
            "expires_at": entry["expires_at"],
            "input_hash": entry.get("input_hash"),
            "parameter_hash": entry.get("parameter_hash"),
            "entry_count": len(self._dcf_run_cache),
            "invalidation_policy": entry["invalidation_policy"],
        }
        return result

    def _store_dcf_run_cache(
        self,
        cache_key: str,
        result: Dict[str, Any],
        module_cfg: Dict[str, Any],
    ) -> None:
        cache_cfg_fn = self._hook("_dcf_cache_config", self._dcf_cache_config)
        cache_cfg = cache_cfg_fn(module_cfg)
        if not cache_cfg.get("enabled", False):
            if isinstance(result, dict):
                result["cache_info"] = {"enabled": False, "cache_hit": False}
            return
        now = datetime.now(timezone.utc).replace(microsecond=0)
        ttl_hours = int(cache_cfg.get("ttl_hours", 24) or 24)
        expires_at_dt = now + timedelta(hours=ttl_hours)
        cache_result = deepcopy(result)
        cache_result["cache_info"] = {
            "enabled": True,
            "cache_hit": False,
            "cache_key": cache_key,
            "cached_at": now.isoformat(),
            "created_at": now.isoformat(),
            "expires_at": expires_at_dt.isoformat(),
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "entry_count": len(self._dcf_run_cache)
            + (0 if cache_key in self._dcf_run_cache else 1),
            "invalidation_policy": "financial_bundle_hash/latest_close/overrides_identity_change",
        }
        result["cache_info"] = deepcopy(cache_result["cache_info"])
        summary_fn = self._hook("_dcf_run_cache_summary", self._dcf_run_cache_summary)
        entry = {
            "created_at": now.isoformat(),
            "cached_at": now.isoformat(),
            "expires_at": expires_at_dt.isoformat(),
            "expires_at_dt": expires_at_dt,
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "invalidation_policy": cache_result["cache_info"]["invalidation_policy"],
            "summary": summary_fn(cache_result),
            "result": cache_result,
        }
        if isinstance(self._dcf_run_cache, BoundedTTLCache):
            self._dcf_run_cache.set(
                cache_key,
                entry,
                ttl_seconds=float(ttl_hours * 3600),
            )
        else:
            self._dcf_run_cache[cache_key] = entry
        trim_fn = self._hook("_trim_dcf_run_cache", self._trim_dcf_run_cache)
        trim_fn(cache_cfg)

    def _dcf_run_cache_summary(self, result: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "instrument_id": result.get("instrument_id"),
            "model_profile": result.get("model_profile"),
            "status": result.get("status"),
            "valuation_date": result.get("valuation_date"),
            "input_hash": result.get("input_hash"),
            "parameter_hash": result.get("parameter_hash"),
            "assumption_snapshot": result.get("assumptions"),
            "forecast_rows": result.get("forecast_rows", []),
            "sensitivity": result.get("sensitivity", []),
            "workbook": result.get("workbook"),
        }

    def _trim_dcf_run_cache(self, cache_cfg: Dict[str, Any]) -> None:
        max_entries = int(cache_cfg.get("max_entries", 128) or 128)
        if len(self._dcf_run_cache) <= max_entries:
            return
        if isinstance(self._dcf_run_cache, BoundedTTLCache):
            snapshot = self._dcf_run_cache.items()
            while len(snapshot) > max_entries:
                oldest_key, _ = min(snapshot, key=lambda pair: pair[1]["created_at"])
                self._dcf_run_cache.pop(oldest_key, None)
                snapshot = [pair for pair in snapshot if pair[0] != oldest_key]
            return
        while len(self._dcf_run_cache) > max_entries:
            oldest_key = min(
                self._dcf_run_cache,
                key=lambda key: self._dcf_run_cache[key]["created_at"],
            )
            self._dcf_run_cache.pop(oldest_key, None)

    @staticmethod
    def _dcf_cache_config(module_cfg: Dict[str, Any]) -> Dict[str, Any]:
        dcf_cfg = module_cfg.get("dcf", {}) if isinstance(module_cfg, dict) else {}
        professional = dcf_cfg.get("professional", {}) if isinstance(dcf_cfg, dict) else {}
        cache_cfg = professional.get("bounded_cache") or dcf_cfg.get("bounded_cache") or {}
        return cache_cfg if isinstance(cache_cfg, dict) else {}

    @staticmethod
    def _stable_hash(payload: Any) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:16]

    async def get_research_dcf_model_profiles(self) -> Dict[str, Any]:
        """读取专业 DCF 模型 profile 注册表。"""
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return {"model_profiles": engine.list_model_profiles()}

    async def get_research_dcf_input_gaps(
        self,
        instrument_id: str,
        *,
        model_profile: str = "nonfinancial_fcff.v1",
        valuation_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取专业 DCF 输入缺口（与 DCF 估值共享统一富集管线）。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_valuation_date = str(
            valuation_date or get_shanghai_time().date().isoformat()
        )[:10]
        prepared = await self._prepare_dcf_context(
            storage,
            instrument,
            normalized_id,
            target_valuation_date=target_valuation_date,
            historical_request=valuation_date is not None,
            allow_empty_bundle=True,
        )
        assert prepared is not None
        instrument, financial_bundle, _, _ = prepared

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        return engine.build_input_gaps(
            instrument=instrument,
            financial_bundle=financial_bundle,
            model_profile=model_profile,
        )

    async def get_research_dcf_readiness(
        self,
        instrument_id: str,
        *,
        valuation_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取单公司专业 DCF profile readiness（与 DCF 估值共享统一富集管线）。"""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_valuation_date = str(
            valuation_date or get_shanghai_time().date().isoformat()
        )[:10]
        prepared = await self._prepare_dcf_context(
            storage,
            instrument,
            normalized_id,
            target_valuation_date=target_valuation_date,
            historical_request=valuation_date is not None,
            allow_empty_bundle=True,
        )
        assert prepared is not None
        instrument, financial_bundle, _, _ = prepared

        from research.professional_dcf import ProfessionalDcfEngine

        engine = ProfessionalDcfEngine(
            module_cfg.get("dcf", {}).get("professional")
            or module_cfg.get("professional_dcf")
            or module_cfg.get("dcf")
        )
        profile_rows = []
        for profile in engine.list_model_profiles():
            profile_name = profile["model_profile"]
            gaps = engine.build_input_gaps(
                instrument=instrument,
                financial_bundle=financial_bundle,
                model_profile=profile_name,
            )
            implementation_status = profile.get("implementation_status", "unknown")
            blockers = [f"missing_{item['field']}" for item in gaps["missing_fields"]]
            if implementation_status != "implemented":
                blockers.append("model_profile_not_implemented")
            profile_rows.append(
                {
                    "model_profile": profile_name,
                    "implementation_status": implementation_status,
                    "supported_company_types": profile.get("supported_company_types", []),
                    "ready": gaps["ready"] and implementation_status == "implemented",
                    "missing_fields": gaps["missing_fields"],
                    "blockers": blockers,
                    "warnings": [] if implementation_status == "implemented" else ["guardrail_only"],
                }
            )

        return {
            "instrument_id": instrument.get("instrument_id", normalized_id),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "ready": any(item["ready"] for item in profile_rows),
            "profiles": profile_rows,
            "coverage_diagnostics": {
                "profile_count": len(profile_rows),
                "implemented_profile_count": sum(
                    1 for item in profile_rows if item["implementation_status"] == "implemented"
                ),
                "ready_profile_count": sum(1 for item in profile_rows if item["ready"]),
            },
        }

    async def get_research_dcf_v2_valuation(
        self, instrument_id: str, *, valuation_date: Optional[str] = None,
        request_payload: Optional[Dict[str, Any]] = None, overrides: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Execute Institutional DCF v2 through the unified PIT enrichment pipeline."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research valuation module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_valuation_date = str(
            valuation_date or (request_payload or {}).get("valuation_date") or get_shanghai_time().date().isoformat()
        )[:10]
        is_hist = valuation_date is not None or bool((request_payload or {}).get("valuation_date"))
        prepared = await self._prepare_dcf_context(
            storage, instrument, normalized_id, target_valuation_date=target_valuation_date,
            historical_request=is_hist, allow_empty_bundle=False,
        )
        if prepared is None:
            return None
        instrument, financial_bundle, _membership, business_profile_context = prepared
        latest_quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            end_date=datetime.fromisoformat(target_valuation_date) + timedelta(days=1) - timedelta(microseconds=1),
            limit=1, return_format="pandas",
        )
        latest_close = float(latest_quotes.iloc[0]["close"]) if (latest_quotes is not None and not latest_quotes.empty) else None
        from research.dcf.v2 import DcfV2Request, InstitutionalDcfV2Engine
        dcf_cfg = module_cfg.get("dcf", {}).get("professional") or module_cfg.get("professional_dcf") or module_cfg.get("dcf")
        engine = InstitutionalDcfV2Engine(dcf_cfg)
        extra_ov: Dict[str, Any] = {**dict(overrides or {}), "valuation_date": target_valuation_date, "business_profile_context": business_profile_context}
        if request_payload is not None:
            for exp_key in ("risk_free_rate", "beta"):
                if request_payload.get(exp_key) is not None and exp_key not in extra_ov:
                    extra_ov[exp_key] = request_payload[exp_key]
        await self._attach_dcf_market_inputs(
            storage,
            module_cfg,
            normalized_id,
            instrument,
            financial_bundle,
            target_valuation_date,
            extra_ov,
        )
        if extra_ov.get("commodity_cycle_context") is None:
            cyc_ctx = await self.context_assembler.resolve_cyclical_commodity_context(
                normalized_id,
                valuation_date=target_valuation_date,
                business_profile_context=business_profile_context,
            )
            if cyc_ctx is not None:
                extra_ov["commodity_cycle_context"] = cyc_ctx
        if request_payload is not None:
            req_data = {**dict(request_payload), "instrument_id": normalized_id}
            req_data.setdefault("valuation_date", target_valuation_date)
            result = engine.run_request(DcfV2Request.model_validate(req_data), instrument=instrument, financial_bundle=financial_bundle, latest_close=latest_close, extra_overrides=extra_ov)
        else:
            result = engine.run(instrument=instrument, financial_bundle=financial_bundle, latest_close=latest_close, overrides=extra_ov)
        result["business_profile_context"] = business_profile_context
        return result

    async def _attach_dcf_market_inputs(
        self,
        storage: Any,
        module_cfg: Dict[str, Any],
        normalized_id: str,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        target_valuation_date: str,
        overrides: Dict[str, Any],
    ) -> None:
        """Attach PIT local Treasury risk-free rate and quality-gated Beta shared by DCF v1 & v2."""
        if overrides.get("risk_free_rate") is None:
            get_rf_ctx = self._hook(
                "_get_dcf_risk_free_rate_context",
                self.context_assembler._get_dcf_risk_free_rate_context,
            )
            risk_free_rate_context = await get_rf_ctx(
                storage,
                valuation_date=target_valuation_date,
                exchange=instrument.get("exchange"),
                currency=str(financial_bundle.get("currency") or "CNY"),
            )
            if risk_free_rate_context and risk_free_rate_context.get("value") is not None:
                overrides["risk_free_rate"] = risk_free_rate_context["value"]
                overrides["risk_free_rate_source"] = risk_free_rate_context.get("source")
                overrides["risk_free_rate_source_profile"] = risk_free_rate_context.get(
                    "source_profile"
                )
                overrides["risk_free_rate_quality_flag"] = risk_free_rate_context.get(
                    "quality_flag"
                )
                overrides["risk_free_rate_as_of_date"] = risk_free_rate_context.get("as_of_date")
                overrides["risk_free_rate_last_updated_at"] = risk_free_rate_context.get(
                    "last_updated_at"
                )
                overrides["risk_free_rate_lineage_hash"] = risk_free_rate_context.get(
                    "lineage_hash"
                )
                overrides["risk_free_rate_metadata"] = risk_free_rate_context
        dcf_beta_cfg = module_cfg.get("dcf", {}).get("beta", {})
        if overrides.get("beta") is None and dcf_beta_cfg.get("enabled", True):
            beta_hook = self._hooks.get("get_research_beta")
            beta_payload = None
            if callable(beta_hook):
                try:
                    beta_payload = await beta_hook(
                        normalized_id,
                        benchmark_family=dcf_beta_cfg.get("benchmark_family", "market_default"),
                        benchmark_instrument_id=dcf_beta_cfg.get("benchmark_instrument_id"),
                        window_days=int(dcf_beta_cfg.get("window_days", 252)),
                        as_of_date=date.fromisoformat(target_valuation_date),
                        include_details=False,
                    )
                except RuntimeError:
                    beta_payload = None
            if beta_payload:
                beta_result = next(
                    (
                        item
                        for item in beta_payload.get("items", [])
                        if item.get("status") == "success" and item.get("beta") is not None
                    ),
                    None,
                )
                if beta_result:
                    overrides["beta"] = float(beta_result["beta"])
                    overrides["beta_source"] = "beta_on_demand"
                    overrides["beta_quality_flag"] = beta_result.get("quality_flag")
                    overrides["beta_interpretation_flags"] = (
                        beta_result.get("interpretation_flags") or []
                    )
                    overrides["beta_r_squared"] = beta_result.get("r_squared")
                    overrides["beta_p_value"] = beta_result.get("p_value_beta")
                    overrides["beta_benchmark"] = {
                        "benchmark_family": beta_result.get("benchmark_family"),
                        "benchmark_instrument_id": beta_result.get("benchmark_instrument_id"),
                        "benchmark_name": beta_result.get("benchmark_name"),
                        "window_days": beta_result.get("window_days"),
                        "as_of_date": beta_result.get("as_of_date"),
                    }

    async def get_research_financial_quality(
        self, instrument_id: str, *, as_of_date: Optional[str] = None, is_financial: Optional[bool] = None,
    ) -> Optional[Dict[str, Any]]:
        """Run strict PIT financial_quality.v1 diagnostics for one instrument."""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        target_date = str(as_of_date or get_shanghai_time().date().isoformat())[:10]
        history: List[Dict[str, Any]] = []
        if hasattr(storage, "get_financial_statement_bundles"):
            loaded = await self._to_thread(self._run_financial_storage_call, storage, "get_financial_statement_bundles", normalized_id, include_statements=True, limit=20)
            history = loaded if isinstance(loaded, list) else []
        elif hasattr(storage, "get_financial_statement_bundle"):
            single = await self._to_thread(self._run_financial_storage_call, storage, "get_financial_statement_bundle", normalized_id, include_statements=True)
            history = [single] if isinstance(single, dict) else []
        from research.financial_quality import analyze_financial_quality
        return analyze_financial_quality(instrument, history, as_of_date=target_date, is_financial=is_financial)
