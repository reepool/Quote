"""Read-only financial statements, summary, shareholders, and domain readiness query service."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Tuple

from research.company_and_analytics_read_service import (
    build_empty_financial_statements_response as _default_build_empty_financial_statements_response,
    build_empty_financial_summary_response as _default_build_empty_financial_summary_response,
    build_empty_shareholder_response as _default_build_empty_shareholder_response,
    count_research_target_instruments_by_exchange as _default_count_target_instruments,
    empty_placeholder_timestamps as _default_empty_placeholder_timestamps,
    is_research_target_instrument as _default_is_target_instrument,
    list_research_target_instrument_ids_by_exchange as _default_list_target_ids,
    normalize_research_adjustment as _default_normalize_adjustment,
)
from research.empty_support import allows_optional_empty_exchange, get_optional_empty_exchanges
from research.financial_industry_fact_packs import (
    INDUSTRY_FACT_PACK_VERSION,
    build_industry_pack_payload,
    get_local_core_industry_canonical_facts,
)
from research.financial_source_field_mapping import MAPPING_VERSION as FINANCIAL_MAPPING_VERSION
from research.financial_statement_profile import resolve_financial_statement_profile
from research.shareholder_snapshot_policy import actual_shareholder_coverage_scope
from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time


class FinancialReadService:
    """Read-only query service for financial statements, summaries, shareholders, and readiness."""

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

    def _require_research_shareholders_config(
        self,
        *,
        require_snapshot_api: bool = False,
    ) -> Dict[str, Any]:
        """Return research shareholders config and enforce API mode gate when requested."""
        hook = self._hook("require_research_shareholders_config")
        if hook is not None:
            return hook(require_snapshot_api=require_snapshot_api)
        module_cfg = self.research_config.modules.get("shareholders", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research shareholders module is disabled")
        if require_snapshot_api:
            required_mode = module_cfg.get("snapshot_api_requires_mode")
            delivery_mode = module_cfg.get("delivery_mode")
            if required_mode and delivery_mode != required_mode:
                raise RuntimeError(
                    "research shareholder snapshot API requires "
                    f"{required_mode}, current delivery_mode is {delivery_mode}"
                )
        return module_cfg

    def _load_research_storage_state(self, loader: Callable[[], Any]) -> Any:
        hook = self._hook("load_research_storage_state")
        return hook(loader) if hook is not None else loader()

    @staticmethod
    def _build_exchange_coverage(
        markets: List[str],
        target_by_exchange: Mapping[str, Any],
        actual_by_exchange: Mapping[str, Any],
        count_key: str,
    ) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for exchange in markets:
            target = int(target_by_exchange.get(exchange, 0))
            actual = int(actual_by_exchange.get(exchange, 0))
            rows.append(
                {
                    "exchange": exchange,
                    "target_instruments": target,
                    count_key: actual,
                    "coverage_ratio": actual / target if target > 0 else 1.0,
                    "ready": actual >= target,
                }
            )
        return rows

    async def _list_target_instrument_ids_by_exchange(self, exchange: str) -> List[str]:
        hook = self._hook("list_research_target_instrument_ids_by_exchange")
        if hook is not None:
            return await hook(exchange)
        is_target = self._hook("is_research_target_instrument") or _default_is_target_instrument
        return await _default_list_target_ids(self.db_ops, exchange, is_target_fn=is_target)

    async def _collect_target_instrument_ids(
        self, markets: List[str], excluded_exchanges: Set[str]
    ) -> List[str]:
        ids: List[str] = []
        for exchange in markets:
            if str(exchange).strip().upper() in excluded_exchanges:
                continue
            ids.extend(await self._list_target_instrument_ids_by_exchange(exchange))
        return sorted(set(ids))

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

    def _empty_placeholder_timestamps(self) -> Tuple[str, str, str]:
        hook = self._hook("empty_placeholder_timestamps")
        return hook() if hook is not None else _default_empty_placeholder_timestamps()

    def _normalize_adjustment(self, adjustment: str) -> str:
        hook = self._hook("normalize_research_adjustment")
        return hook(adjustment) if hook is not None else _default_normalize_adjustment(adjustment)

    def _build_empty_financial_summary_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_financial_summary_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return _default_build_empty_financial_summary_response(
            instrument, include_snapshot=include_snapshot, timestamps=self._empty_placeholder_timestamps()
        )

    def _build_empty_shareholder_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_shareholder_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return _default_build_empty_shareholder_response(
            instrument, include_snapshot=include_snapshot, timestamps=self._empty_placeholder_timestamps()
        )

    def _build_empty_financial_statements_response(
        self, instrument: Dict[str, Any], *, include_statements: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_financial_statements_response")
        if hook is not None:
            return hook(instrument, include_statements=include_statements)
        return _default_build_empty_financial_statements_response(
            instrument, include_statements=include_statements, timestamps=self._empty_placeholder_timestamps()
        )

    def _invoke_storage_call(
        self, storage: Any, method_name: str, *args: Any, **kwargs: Any
    ) -> Any:
        hook = self._hook("run_financial_storage_call")
        fn = hook if hook is not None else self._run_financial_storage_call
        return fn(storage, method_name, *args, **kwargs)

    async def get_research_shareholder_readiness(self) -> Dict[str, Any]:
        """Return shareholder-domain readiness and rollout blockers."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("shareholders", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config, "shareholders"
        )
        target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
            markets, excluded_exchanges=optional_empty_exchanges
        )

        def _load_storage_state() -> Dict[str, Any]:
            summary = storage.summarize_shareholder_snapshots()
            target_exchanges = [e for e in markets if e not in optional_empty_exchanges]
            if target_exchanges != markets and hasattr(
                storage, "summarize_shareholder_snapshots_by_exchanges"
            ):
                target_summary = storage.summarize_shareholder_snapshots_by_exchanges(
                    target_exchanges
                )
            else:
                target_summary = summary
            return {
                "summary": summary,
                "target_summary": target_summary,
                "by_exchange": storage.count_shareholder_snapshots_by_exchange(),
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        target_summary = storage_state["target_summary"]
        snapshots_by_exchange = storage_state["by_exchange"]
        enabled = bool(module_cfg.get("enabled", False))
        delivery_mode = str(module_cfg.get("delivery_mode", "free_best_effort"))
        required_mode = module_cfg.get("snapshot_api_requires_mode")
        required_scope = [str(s).strip() for s in module_cfg.get("allowed_scope", []) if str(s).strip()]
        snapshot_api_enabled = enabled and (not required_mode or delivery_mode == required_mode)
        target_instrument_ids = await self._collect_target_instrument_ids(
            markets, optional_empty_exchanges
        )
        snapshot_total = int(target_summary.get("total", 0))
        scope_counts = {
            str(scope): int(count or 0)
            for scope, count in (target_summary.get("scope_counts") or {}).items()
            if str(scope).strip()
        }
        target_snapshot_rows = (
            self._load_research_storage_state(
                lambda: storage.get_shareholder_snapshots(target_instrument_ids)
            )
            if target_instrument_ids
            else {}
        )
        exchange_coverage = self._build_exchange_coverage(
            markets, target_by_exchange, snapshots_by_exchange, "snapshot_count"
        )
        scope_coverage = [
            {
                "scope": scope,
                "target_instruments": target_total,
                "snapshot_count": int(scope_counts.get(scope, 0)),
                "coverage_ratio": (
                    int(scope_counts.get(scope, 0)) / target_total if target_total > 0 else 1.0
                ),
                "ready": int(scope_counts.get(scope, 0)) >= target_total,
            }
            for scope in required_scope
        ]
        complete_instrument_ids = [
            instrument_id
            for instrument_id, snapshot in target_snapshot_rows.items()
            if set(required_scope).issubset(
                actual_shareholder_coverage_scope(
                    exchange=str(snapshot.get("exchange") or ""),
                    snapshot_json=snapshot.get("snapshot"),
                    holder_count=snapshot.get("holder_count"),
                )
            )
        ]
        complete_instrument_count = len(complete_instrument_ids)
        missing_required_scope_count = max(target_total - complete_instrument_count, 0)

        blockers: List[str] = []
        if not enabled:
            blockers.append("shareholders_module_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if snapshot_total <= 0:
            blockers.append("no_shareholder_snapshots")
        if target_total > 0 and snapshot_total < target_total:
            blockers.append("shareholder_snapshot_coverage_incomplete")
        if target_total > 0 and missing_required_scope_count > 0:
            blockers.append("required_scope_coverage_incomplete")
        if required_mode and delivery_mode != required_mode:
            blockers.append("delivery_mode_gate_not_satisfied")

        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "delivery_mode": delivery_mode,
            "snapshot_api_requires_mode": required_mode,
            "snapshot_api_enabled": snapshot_api_enabled,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "snapshot_total": snapshot_total,
            "missing_snapshot_count": max(target_total - snapshot_total, 0),
            "required_scope": required_scope,
            "coverage_status_counts": target_summary.get("coverage_status_counts", {}),
            "source_counts": target_summary.get("source_counts", {}),
            "source_mode_counts": target_summary.get("source_mode_counts", {}),
            "scope_counts": scope_counts,
            "complete_required_scope_instrument_count": complete_instrument_count,
            "missing_required_scope_count": missing_required_scope_count,
            "missing_required_scope_instrument_ids": sorted(
                set(target_instrument_ids) - set(complete_instrument_ids)
            )[:100],
            "latest_updated_at": target_summary.get("latest_updated_at"),
            "latest_data_as_of": target_summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "scope_coverage": scope_coverage,
            "ready_for_paid_high_availability_rollout": len(blockers) == 0 and snapshot_api_enabled,
            "blockers": blockers,
        }

    async def get_research_financial_statements_readiness(self) -> Dict[str, Any]:
        """Return financial-statement warehouse readiness and rollout blockers."""
        from research.financial_statements_sync import build_financial_report_periods

        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("financial_statements", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(
            self.research_config, "financial_statements"
        )
        target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
            markets, excluded_exchanges=optional_empty_exchanges
        )
        target_instrument_ids = await self._collect_target_instrument_ids(
            markets, optional_empty_exchanges
        )
        history_cfg = module_cfg.get("history", {})
        hot_anchor_policy = module_cfg.get("storage", {}).get("hot_anchor_policy", {})
        expected_periods = build_financial_report_periods(
            baseline_report_period=str(history_cfg.get("baseline_report_period", "2024Q1")),
            rolling_min_quarters=int(history_cfg.get("rolling_min_quarters", 8)),
            optional_anchor_period=history_cfg.get("optional_ttm_anchor_period"),
            include_optional_anchor=bool(hot_anchor_policy.get("include_ttm_anchor_period", True)),
        )

        def _load_readiness() -> Dict[str, Any]:
            readiness_cfg = module_cfg.get("readiness", {})
            readiness = self._invoke_storage_call(
                storage,
                "validate_financial_statement_readiness",
                expected_periods=expected_periods,
                instrument_ids=target_instrument_ids,
                required_core_facts=list(readiness_cfg.get("required_core_facts", [])),
                fallback_sources=list(
                    module_cfg.get("fallback_policy", {}).get(
                        "fallback_source_priority", ["akshare"]
                    )
                ),
                readiness_config=readiness_cfg,
            )
            return readiness if isinstance(readiness, dict) else {}

        readiness = self._load_research_storage_state(_load_readiness)
        blockers = list(readiness.get("blockers", []))
        if not bool(module_cfg.get("enabled", False)):
            blockers.insert(0, "financial_statements_module_disabled")
        blockers = list(dict.fromkeys(str(item) for item in blockers if str(item)))
        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": bool(module_cfg.get("enabled", False)),
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "expected_report_periods": expected_periods,
            "readiness": readiness,
            "ready_for_rollout": bool(readiness.get("ready_for_rollout", False)) and not blockers,
            "blockers": blockers,
        }

    async def get_research_valuation_readiness(self) -> Dict[str, Any]:
        """Return valuation-domain readiness and rollout blockers."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("valuation", {})
        markets = list(self.research_config.markets)
        optional_empty_exchanges = get_optional_empty_exchanges(self.research_config, "valuation")
        target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
            markets, excluded_exchanges=optional_empty_exchanges
        )
        relative_cfg = module_cfg.get("relative", {})
        metric_fields = [
            str(item)
            for item in relative_cfg.get("metric_variants", ["pe_ttm", "pb_mrq", "ps_ttm"])
            if str(item).strip()
        ]
        from research.valuation_service import ResearchValuationService

        history_identity = ResearchValuationService(module_cfg).history_identity()

        def _load_storage_state() -> Dict[str, Any]:
            id_kwargs = {
                "calc_method": history_identity["calc_method"],
                "calc_version": history_identity["calc_version"],
                "parameter_hash": history_identity["parameter_hash"],
                "parameter_hashes": history_identity.get("compatible_parameter_hashes"),
            }
            metric_coverage: Dict[str, Any] = {}
            input_coverage: Dict[str, Any] = {}
            try:
                candidate = storage.summarize_valuation_metric_coverage(
                    metric_fields=metric_fields, **id_kwargs
                )
                if isinstance(candidate, dict):
                    metric_coverage = candidate
            except Exception:
                metric_coverage = {}
            try:
                candidate = storage.summarize_valuation_input_coverage()
                if isinstance(candidate, dict):
                    input_coverage = candidate
            except Exception:
                input_coverage = {}
            return {
                "summary": storage.summarize_valuation_history(**id_kwargs),
                "by_exchange": storage.count_valuation_history_by_exchange(**id_kwargs),
                "metric_coverage": metric_coverage,
                "input_coverage": input_coverage,
            }

        storage_state = self._load_research_storage_state(_load_storage_state)
        summary = storage_state["summary"]
        valuation_by_exchange = storage_state["by_exchange"]
        metric_coverage = storage_state.get("metric_coverage", {})
        input_coverage = storage_state.get("input_coverage", {})

        enabled = bool(module_cfg.get("enabled", False))
        require_authoritative = bool(relative_cfg.get("require_authoritative", True))
        benchmark_level = int(relative_cfg.get("benchmark_level", 2))
        benchmark_field = str(relative_cfg.get("benchmark_field", "sw_l2_code"))
        valuation_history_total = int(summary.get("total", 0))
        valuation_input_total = int(input_coverage.get("usable_input_count", 0) or 0)

        exchange_coverage = self._build_exchange_coverage(
            markets, target_by_exchange, valuation_by_exchange, "valuation_history_count"
        )

        industry_readiness_error = None
        try:
            industry_readiness_fn = self._hook("get_research_industry_standard_readiness")
            if industry_readiness_fn is None:
                raise RuntimeError("get_research_industry_standard_readiness hook is not configured")
            industry_readiness = await industry_readiness_fn()
            industry_relative = industry_readiness.get("relative_valuation", {})
            industry_relative_ready = bool(industry_relative.get("ready", False))
            industry_relative_blockers = [
                str(b) for b in industry_relative.get("blockers", []) if str(b)
            ]
        except Exception as exc:
            industry_readiness_error = str(exc)
            industry_relative_ready = False
            industry_relative_blockers = ["industry_standard_readiness_unavailable"]

        blockers: List[str] = []
        if not enabled:
            blockers.append("valuation_module_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if valuation_history_total <= 0:
            blockers.append("no_valuation_history")
        if target_total > 0 and valuation_history_total < target_total:
            blockers.append("valuation_history_coverage_incomplete")
        if valuation_input_total <= 0:
            blockers.append("no_valuation_inputs")
        if target_total > 0 and valuation_input_total < target_total:
            blockers.append("valuation_input_coverage_incomplete")
        blockers.extend(b for b in industry_relative_blockers if b not in blockers)

        history_ready = (
            target_total > 0
            and valuation_history_total >= target_total
            and valuation_history_total > 0
            and valuation_input_total >= target_total
        )
        financial_readiness_payload: Optional[Dict[str, Any]] = None
        financial_ready = True
        if bool(self.research_config.modules.get("financial_statements", {}).get("enabled", False)):
            if not history_ready:
                financial_readiness_payload = {
                    "ready_for_rollout": None,
                    "status": "skipped",
                    "reason": "skipped_until_valuation_input_and_history_coverage_pass",
                    "blockers": [],
                }
            else:
                try:
                    fin_readiness_fn = (
                        self._hook("get_research_financial_statements_readiness")
                        or self.get_research_financial_statements_readiness
                    )
                    financial_readiness_payload = await fin_readiness_fn()
                    financial_ready = bool(financial_readiness_payload.get("ready_for_rollout", False))
                except Exception as exc:
                    financial_ready = False
                    financial_readiness_payload = {
                        "ready_for_rollout": False,
                        "blockers": ["financial_statement_readiness_unavailable"],
                        "error": str(exc),
                    }
        if not financial_ready and "financial_statement_readiness_incomplete" not in blockers:
            blockers.append("financial_statement_readiness_incomplete")

        relative_valuation_ready = (
            enabled and history_ready and industry_relative_ready and financial_ready
        )
        valuation_blocker_keys = {
            "valuation_module_disabled",
            "no_target_instruments",
            "no_valuation_history",
            "valuation_history_coverage_incomplete",
            "no_valuation_inputs",
            "valuation_input_coverage_incomplete",
        }
        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "valuation_history_total": valuation_history_total,
            "missing_valuation_history_count": max(target_total - valuation_history_total, 0),
            "valuation_input_total": valuation_input_total,
            "missing_valuation_input_count": max(target_total - valuation_input_total, 0),
            "valuation_inputs": input_coverage,
            "valuation_storage": {"db_path": getattr(storage, "valuation_db_path", None)},
            "source_counts": summary.get("source_counts", {}),
            "source_mode_counts": summary.get("source_mode_counts", {}),
            "calc_method_counts": summary.get("calc_method_counts", {}),
            "calc_version_counts": summary.get("calc_version_counts", {}),
            "metric_coverage": metric_coverage,
            "latest_as_of_date": summary.get("latest_as_of_date"),
            "latest_updated_at": summary.get("latest_updated_at"),
            "latest_data_as_of": summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "relative_valuation": {
                "require_authoritative": require_authoritative,
                "benchmark_level": benchmark_level,
                "benchmark_field": benchmark_field,
                "ready": relative_valuation_ready,
                "blockers": (
                    []
                    if relative_valuation_ready
                    else list(
                        dict.fromkeys(
                            industry_relative_blockers
                            + [b for b in blockers if b in valuation_blocker_keys]
                        )
                    )
                ),
                "industry_standard_ready": industry_relative_ready,
                "industry_standard_error": industry_readiness_error,
            },
            "financial_statements": financial_readiness_payload,
            "ready_for_rollout": len(blockers) == 0 and relative_valuation_ready,
            "blockers": blockers,
        }

    async def get_research_metadata_readiness(self) -> Dict[str, Any]:
        """Return readiness for external research metadata domains."""
        storage = self._require_research_storage()
        markets = list(self.research_config.markets)
        domain_specs = [
            {
                "domain": "analyst_forecasts",
                "summary_loader": storage.summarize_analyst_forecasts,
                "exchange_loader": storage.count_analyst_forecasts_by_exchange,
                "empty_blocker": "no_analyst_forecasts",
                "coverage_blocker": "analyst_forecast_coverage_incomplete",
            },
            {
                "domain": "research_reports",
                "summary_loader": storage.summarize_research_reports,
                "exchange_loader": storage.count_research_reports_by_exchange,
                "empty_blocker": "no_research_reports",
                "coverage_blocker": "research_report_coverage_incomplete",
            },
            {
                "domain": "sentiment_events",
                "summary_loader": storage.summarize_sentiment_events,
                "exchange_loader": storage.count_sentiment_events_by_exchange,
                "empty_blocker": "no_sentiment_events",
                "coverage_blocker": "sentiment_event_coverage_incomplete",
            },
        ]
        storage_state = self._load_research_storage_state(
            lambda: {
                spec["domain"]: {
                    "summary": spec["summary_loader"](),
                    "by_exchange": spec["exchange_loader"](),
                }
                for spec in domain_specs
            }
        )

        domains = []
        ready_domain_count = 0
        grouped_blockers: List[str] = []
        for spec in domain_specs:
            domain = spec["domain"]
            enabled = bool(self.research_config.modules.get(domain, {}).get("enabled", False))
            optional_empty = get_optional_empty_exchanges(self.research_config, domain)
            target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
                markets, excluded_exchanges=optional_empty
            )
            summary = storage_state[domain]["summary"]
            by_exchange = storage_state[domain]["by_exchange"]
            instrument_total = int(summary.get("instrument_total", 0))
            exchange_coverage = self._build_exchange_coverage(
                markets, target_by_exchange, by_exchange, "instrument_count"
            )
            blockers: List[str] = []
            if not enabled:
                blockers.append(f"{domain}_module_disabled")
            if target_total <= 0:
                blockers.append("no_target_instruments")
            if instrument_total <= 0:
                blockers.append(spec["empty_blocker"])
            if target_total > 0 and instrument_total < target_total:
                blockers.append(spec["coverage_blocker"])
            ready = len(blockers) == 0
            if ready:
                ready_domain_count += 1
            grouped_blockers.extend(f"{domain}:{b}" for b in blockers)
            domains.append(
                {
                    "domain": domain,
                    "module_enabled": enabled,
                    "target_instrument_count": target_total,
                    "target_instruments_by_exchange": target_by_exchange,
                    "instrument_total": instrument_total,
                    "row_total": int(summary.get("row_total", 0)),
                    "missing_instrument_count": max(target_total - instrument_total, 0),
                    "source_counts": summary.get("source_counts", {}),
                    "source_mode_counts": summary.get("source_mode_counts", {}),
                    "extra_counts": {
                        k: v
                        for k, v in summary.items()
                        if k.endswith("_counts") and k not in {"source_counts", "source_mode_counts"}
                    },
                    "latest_item_date": summary.get("latest_item_date"),
                    "latest_updated_at": summary.get("latest_updated_at"),
                    "latest_data_as_of": summary.get("latest_data_as_of"),
                    "exchange_coverage": exchange_coverage,
                    "ready_for_rollout": ready,
                    "blockers": blockers,
                }
            )
        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "domain_count": len(domain_specs),
            "ready_domain_count": ready_domain_count,
            "ready_for_rollout": ready_domain_count == len(domain_specs),
            "blockers": grouped_blockers,
            "domains": domains,
        }

    async def get_research_technical_cache_readiness(self) -> Dict[str, Any]:
        """Return readiness for persisted latest technical indicator snapshots."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("technical", {})
        markets = list(self.research_config.markets)
        latest_cache_cfg = module_cfg.get("latest_cache", {})
        cache_enabled = bool(latest_cache_cfg.get("enabled", True))
        period = str(latest_cache_cfg.get("period", "1d"))
        adjustment = self._normalize_adjustment(
            str(latest_cache_cfg.get("adjustment") or module_cfg.get("default_adjustment", "qfq"))
        )
        optional_empty = get_optional_empty_exchanges(self.research_config, "technical")
        target_by_exchange, target_total = await self._count_target_instruments_by_exchange(
            markets, excluded_exchanges=optional_empty
        )
        storage_state = self._load_research_storage_state(
            lambda: {
                "summary": storage.summarize_technical_indicator_latest(
                    period=period, adjustment=adjustment
                ),
                "by_exchange": storage.count_technical_indicator_latest_by_exchange(
                    period=period, adjustment=adjustment
                ),
            }
        )
        summary = storage_state["summary"]
        by_exchange = storage_state["by_exchange"]
        enabled = bool(module_cfg.get("enabled", False))
        snapshot_total = int(summary.get("instrument_total", 0))
        exchange_coverage = self._build_exchange_coverage(
            markets, target_by_exchange, by_exchange, "snapshot_count"
        )
        blockers: List[str] = []
        if not enabled:
            blockers.append("technical_module_disabled")
        if not cache_enabled:
            blockers.append("technical_latest_cache_disabled")
        if target_total <= 0:
            blockers.append("no_target_instruments")
        if snapshot_total <= 0:
            blockers.append("no_technical_indicator_latest")
        if target_total > 0 and snapshot_total < target_total:
            blockers.append("technical_indicator_latest_coverage_incomplete")
        return {
            "generated_at": get_shanghai_time().isoformat(),
            "markets": markets,
            "module_enabled": enabled,
            "cache_enabled": cache_enabled,
            "period": period,
            "adjustment": adjustment,
            "target_instrument_count": target_total,
            "target_instruments_by_exchange": target_by_exchange,
            "snapshot_total": snapshot_total,
            "row_total": int(summary.get("row_total", 0)),
            "missing_snapshot_count": max(target_total - snapshot_total, 0),
            "source_counts": summary.get("source_counts", {}),
            "source_mode_counts": summary.get("source_mode_counts", {}),
            "calc_method_counts": summary.get("calc_method_counts", {}),
            "calc_version_counts": summary.get("calc_version_counts", {}),
            "status_counts": summary.get("status_counts", {}),
            "signal_counts": summary.get("signal_counts", {}),
            "latest_as_of_date": summary.get("latest_as_of_date"),
            "latest_updated_at": summary.get("latest_updated_at"),
            "latest_data_as_of": summary.get("latest_data_as_of"),
            "exchange_coverage": exchange_coverage,
            "ready_for_rollout": len(blockers) == 0,
            "blockers": blockers,
        }

    async def get_research_financial_summary(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain financial summary."""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        summary = await asyncio.to_thread(
            self._invoke_storage_call,
            storage,
            "get_financial_summary",
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if summary is not None:
            return summary
        instrument = await self._get_instrument_info(normalized_id)
        if instrument and self._allows_optional_empty_exchange(
            "financial_summary", instrument.get("exchange")
        ):
            return self._build_empty_financial_summary_response(
                instrument, include_snapshot=include_snapshot
            )
        return None

    async def get_research_shareholders(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain shareholder snapshot."""
        storage = self._require_research_storage()
        self._require_research_shareholders_config(require_snapshot_api=True)
        normalized_id = convert_to_database_format(instrument_id)
        snapshot = await asyncio.to_thread(
            storage.get_shareholder_snapshot,
            normalized_id,
            include_snapshot=include_snapshot,
        )
        if snapshot is not None:
            return snapshot
        instrument = await self._get_instrument_info(normalized_id)
        if instrument and self._allows_optional_empty_exchange(
            "shareholders", instrument.get("exchange")
        ):
            return self._build_empty_shareholder_response(
                instrument, include_snapshot=include_snapshot
            )
        return None

    async def get_research_financial_statements(
        self,
        instrument_id: str,
        *,
        include_statements: bool = True,
        view: str = "full",
        fields: Optional[List[str]] = None,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain financial statements bundle."""
        from research.financial_read_projection import financial_projection, parse_financial_fields

        if view not in {"summary", "full"}:
            raise ValueError("view must be summary or full")
        fields = parse_financial_fields(fields)
        projection_kwargs = {"include_details": False} if view == "summary" or fields is not None else {}
        storage = self._require_research_storage()
        if not self.research_config.modules.get("financial_statements", {}).get("enabled", False):
            raise RuntimeError("research financial_statements module is disabled")

        normalized_id = convert_to_database_format(instrument_id)
        bundle = await asyncio.to_thread(
            self._invoke_storage_call,
            storage,
            "get_financial_statement_bundle",
            normalized_id,
            include_statements=include_statements,
            report_period=report_period,
            **projection_kwargs,
        )
        service_layers_fn = (
            self._hook("get_research_financial_statement_service_layers")
            or self._get_research_financial_statement_service_layers
        )
        if bundle is not None:
            service_layers = await service_layers_fn(
                storage,
                normalized_id,
                bundle=bundle,
                report_period=report_period,
                requested_canonical_facts=requested_canonical_facts,
                profile=profile,
                mapping_version=mapping_version,
                include_local_core=include_local_core,
                include_industry_facts=include_industry_facts,
                allow_remote_extension=allow_remote_extension,
            )
            if service_layers:
                bundle["service_layers"] = service_layers
            return financial_projection(bundle, view=view, fields=fields)

        instrument = await self._get_instrument_info(normalized_id)
        service_layers = await service_layers_fn(
            storage,
            normalized_id,
            instrument=instrument,
            report_period=report_period,
            requested_canonical_facts=requested_canonical_facts,
            profile=profile,
            mapping_version=mapping_version,
            include_local_core=include_local_core,
            include_industry_facts=include_industry_facts,
            allow_remote_extension=allow_remote_extension,
        )
        has_data_fn = (
            self._hook("financial_statement_service_layers_have_data")
            or self._financial_statement_service_layers_have_data
        )
        if service_layers and has_data_fn(service_layers):
            build_fn = (
                self._hook("build_financial_statements_service_layer_response")
                or self._build_financial_statements_service_layer_response
            )
            service_payload = build_fn(
                normalized_id, instrument, service_layers, report_period=report_period
            )
            return financial_projection(service_payload, view=view, fields=fields)
        if instrument and self._allows_optional_empty_exchange(
            "financial_statements", instrument.get("exchange")
        ):
            placeholder = self._build_empty_financial_statements_response(
                instrument, include_statements=include_statements
            )
            if service_layers:
                placeholder["service_layers"] = service_layers
            return financial_projection(placeholder, view=view, fields=fields)
        return None

    async def get_research_financial_statements_history(
        self,
        instrument_id: str,
        *,
        include_statements: bool = False,
        view: str = "full",
        fields: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 12,
        report_periods: Optional[List[str]] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Read multi-period financial statements history."""
        from research.financial_read_projection import financial_projection, parse_financial_fields

        if view not in {"summary", "full"}:
            raise ValueError("view must be summary or full")
        fields = parse_financial_fields(fields)
        projection_kwargs = {"include_details": False} if view == "summary" or fields is not None else {}
        storage = self._require_research_storage()
        if not self.research_config.modules.get("financial_statements", {}).get("enabled", False):
            raise RuntimeError("research financial_statements module is disabled")
        if period_window != "latest" and not report_periods:
            raise ValueError(
                "Only period_window=latest is supported unless report_periods is supplied"
            )

        normalized_id = convert_to_database_format(instrument_id)
        limit = max(1, min(int(rolling_quarters), 40))
        requested_periods = [str(item).strip() for item in (report_periods or []) if str(item).strip()]
        bundles = await asyncio.to_thread(
            self._invoke_storage_call,
            storage,
            "get_financial_statement_bundles",
            normalized_id,
            include_statements=include_statements,
            report_periods=requested_periods or None,
            limit=limit,
            **projection_kwargs,
        )
        instrument = await self._get_instrument_info(normalized_id)
        service_layers_fn = (
            self._hook("get_research_financial_statement_service_layers")
            or self._get_research_financial_statement_service_layers
        )
        items: List[Dict[str, Any]] = []
        for bundle in bundles:
            service_layers = await service_layers_fn(
                storage,
                normalized_id,
                bundle=bundle,
                instrument=instrument,
                report_period=bundle.get("report_period"),
                requested_canonical_facts=requested_canonical_facts,
                profile=profile,
                mapping_version=mapping_version,
                include_local_core=include_local_core,
                include_industry_facts=include_industry_facts,
                allow_remote_extension=allow_remote_extension,
            )
            if service_layers:
                bundle["service_layers"] = service_layers
            items.append(financial_projection(bundle, view=view, fields=fields))

        if not items and instrument is None:
            return None
        return {
            "instrument_id": normalized_id,
            "symbol": (
                (items[0].get("symbol") if items else None)
                or (instrument or {}).get("symbol")
                or normalized_id.split(".")[0]
            ),
            "exchange": (
                (items[0].get("exchange") if items else None)
                or (instrument or {}).get("exchange")
                or ""
            ),
            "period_window": period_window,
            "rolling_quarters": limit,
            "requested_report_periods": requested_periods,
            "report_periods": [item.get("report_period") for item in items],
            "period_count": len(items),
            "items": items,
        }

    async def get_research_industry_memberships_as_of(
        self,
        as_of_date: str,
        *,
        taxonomy_system: Optional[str] = None,
        exchange: Optional[str] = None,
        limit: int = 2000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Batch point-in-time industry membership query (REQ-07.2)."""
        storage = self._require_research_storage()
        return await asyncio.to_thread(
            self._invoke_storage_call,
            storage,
            "list_industry_memberships_as_of",
            as_of_date,
            taxonomy_system=taxonomy_system,
            exchange=exchange,
            limit=limit,
            offset=offset,
        )

    def _financial_statement_service_layer_config(self) -> Dict[str, Any]:
        hook = self._hook("financial_statement_service_layer_config")
        if hook is not None:
            return hook()
        module_layers = self.research_config.modules.get("financial_statements", {}).get(
            "service_layers"
        )
        if isinstance(module_layers, dict):
            return module_layers
        layers = (
            self.research_config.sources.get("akshare", {})
            .get("financial_statements", {})
            .get("service_layers", {})
        )
        return layers if isinstance(layers, dict) else {}

    async def _get_research_financial_statement_service_layers(
        self,
        storage: Any,
        instrument_id: str,
        *,
        bundle: Optional[Dict[str, Any]] = None,
        instrument: Optional[Dict[str, Any]] = None,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_local_core: bool = False,
        include_industry_facts: bool = False,
        allow_remote_extension: bool = False,
    ) -> Dict[str, Any]:
        requested = [str(item) for item in (requested_canonical_facts or []) if str(item)]
        if (
            not include_local_core
            and not include_industry_facts
            and not allow_remote_extension
            and not requested
        ):
            return {}

        layers_cfg = self._financial_statement_service_layer_config()
        result: Dict[str, Any] = {}
        local_cfg = layers_cfg.get("local_core", {})
        resolved_mapping_version = (
            mapping_version or local_cfg.get("mapping_version") or FINANCIAL_MAPPING_VERSION
        )
        profile_resolution = None
        resolved_profile = profile
        if (include_local_core or include_industry_facts or requested) and resolved_profile is None:
            resolve_profile_fn = (
                self._hook("resolve_research_financial_statement_profile")
                or self._resolve_research_financial_statement_profile
            )
            profile_resolution = await resolve_profile_fn(
                storage, instrument_id, instrument=instrument or bundle
            )
            resolved_profile = profile_resolution.get("profile") if profile_resolution else None

        if include_local_core or requested:
            if not local_cfg.get("enabled", False):
                result["local_core"] = {
                    "status": "disabled_by_config",
                    "ready": False,
                    "instrument_id": instrument_id,
                    "report_period": report_period,
                    "profile": resolved_profile,
                    "profile_resolution": profile_resolution,
                    "mapping_version": resolved_mapping_version,
                    "requested_canonical_facts": requested,
                    "facts": {},
                    "missing_fields": [
                        {
                            "canonical_fact": item,
                            "reason": "local_core_disabled_by_config",
                            "mapping_version": resolved_mapping_version,
                            "profile": resolved_profile,
                        }
                        for item in requested
                    ],
                }
            else:
                local_core_payload = await asyncio.to_thread(
                    self._invoke_storage_call,
                    storage,
                    "get_financial_local_core_facts",
                    instrument_id,
                    report_period=report_period,
                    requested_canonical_facts=requested or None,
                    profile=resolved_profile,
                    mapping_version=resolved_mapping_version,
                    include_history=True,
                )
                local_core_payload["profile_resolution"] = profile_resolution
                local_core_payload["status"] = (
                    "passed" if local_core_payload.get("ready") else "partial"
                )
                result["local_core"] = local_core_payload

        if include_industry_facts:
            industry_cfg = layers_cfg.get("industry_pack", {})
            industry_pack_version = industry_cfg.get("pack_version", INDUSTRY_FACT_PACK_VERSION)
            if not bool(industry_cfg.get("enabled", True)):
                result["industry_pack"] = {
                    "status": "disabled_by_config",
                    "ready": False,
                    "is_optional": True,
                    "instrument_id": instrument_id,
                    "report_period": report_period,
                    "profile": resolved_profile,
                    "profile_resolution": profile_resolution,
                    "pack_version": industry_pack_version,
                    "facts": {},
                    "missing_fields": [
                        {
                            "canonical_fact": None,
                            "reason": "industry_pack_disabled_by_config",
                            "profile": resolved_profile,
                            "pack_version": industry_pack_version,
                            "report_period": report_period,
                        }
                    ],
                }
            else:
                industry_requested_facts = get_local_core_industry_canonical_facts(
                    profile=resolved_profile, pack_version=industry_pack_version
                )
                industry_local_result = (
                    await asyncio.to_thread(
                        self._invoke_storage_call,
                        storage,
                        "get_financial_local_core_facts",
                        instrument_id,
                        report_period=report_period,
                        requested_canonical_facts=industry_requested_facts,
                        profile=resolved_profile,
                        mapping_version=resolved_mapping_version,
                        include_history=True,
                    )
                    if industry_requested_facts
                    else None
                )
                industry_numeric_rows = await asyncio.to_thread(
                    self._invoke_storage_call,
                    storage,
                    "get_financial_numeric_facts",
                    instrument_id,
                    report_period=report_period,
                    include_history=True,
                )
                industry_payload = build_industry_pack_payload(
                    instrument_id=instrument_id,
                    report_period=report_period,
                    profile=resolved_profile,
                    local_fact_result=industry_local_result,
                    numeric_fact_rows=industry_numeric_rows,
                    pack_version=industry_pack_version,
                )
                industry_payload["profile_resolution"] = profile_resolution
                result["industry_pack"] = industry_payload

        if allow_remote_extension:
            remote_cfg = layers_cfg.get("remote_extension", {})
            if not remote_cfg.get("enabled", False):
                result["remote_extension"] = {
                    "status": "disabled_by_config",
                    "is_remote": True,
                    "source": remote_cfg.get("source", "akshare"),
                    "statement_interface": remote_cfg.get("statement_interface", "eastmoney_report"),
                    "instrument_id": instrument_id,
                    "requested_canonical_facts": requested,
                    "facts": [],
                    "missing_fields": [
                        {"canonical_fact": item, "reason": "remote_extension_disabled_by_config"}
                        for item in requested
                    ],
                }
            elif requested:
                remote_instrument = instrument or {
                    "instrument_id": instrument_id,
                    "symbol": (bundle or {}).get("symbol"),
                    "exchange": (bundle or {}).get("exchange"),
                }
                exchange = remote_instrument.get("exchange") or (bundle or {}).get("exchange") or ""
                from research.financial_remote_extension import FinancialRemoteExtensionService

                service = FinancialRemoteExtensionService(
                    provider_config={
                        "statement_interface_order": [
                            remote_cfg.get("statement_interface", "eastmoney_report")
                        ],
                        "request_timeout_seconds": remote_cfg.get("request_timeout_seconds", 30.0),
                        "request_interval_seconds": remote_cfg.get("request_interval_seconds", 0.5),
                        "retry_attempts": remote_cfg.get("retry_attempts", 2),
                        "retry_backoff_seconds": remote_cfg.get("retry_backoff_seconds", 1.0),
                    }
                )
                result["remote_extension"] = await service.fetch_facts(
                    instrument=remote_instrument,
                    exchange=exchange,
                    requested_canonical_facts=requested,
                    report_periods=[report_period] if report_period else None,
                    allow_remote_extension=True,
                )
        return result

    @staticmethod
    def _run_financial_storage_call(
        storage: Any,
        method_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run a financial-domain storage call inside the split financial DB scope when available."""
        method = getattr(storage, method_name)
        try:
            inspect.getattr_static(storage, "financial_database_scope")
        except AttributeError:
            scope_factory = None
        else:
            scope_factory = getattr(storage, "financial_database_scope", None)
        if callable(scope_factory):
            try:
                scope = scope_factory()
                enter = getattr(scope, "__enter__")
                getattr(scope, "__exit__")
            except (AttributeError, TypeError):
                scope = None
            if scope is not None and callable(enter):
                with scope:
                    return method(*args, **kwargs)
        return method(*args, **kwargs)

    async def _resolve_research_financial_statement_profile(
        self,
        storage: Any,
        instrument_id: str,
        *,
        instrument: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        industry_membership = await asyncio.to_thread(
            storage.get_industry_membership, instrument_id, include_snapshot=False
        )
        if isinstance(industry_membership, dict) and not industry_membership.get("instrument_id"):
            industry_membership = {**industry_membership, "instrument_id": instrument_id}
        company_profile = await asyncio.to_thread(
            storage.get_company_profile, instrument_id, include_snapshot=False
        )
        return resolve_financial_statement_profile(
            industry_membership=industry_membership,
            company_profile=company_profile,
            instrument=instrument,
        ).to_dict()

    @staticmethod
    def _financial_statement_service_layers_have_data(service_layers: Dict[str, Any]) -> bool:
        if (service_layers.get("local_core") or {}).get("facts"):
            return True
        if (service_layers.get("industry_pack") or {}).get("facts"):
            return True
        return bool((service_layers.get("remote_extension") or {}).get("facts"))

    def _build_financial_statements_service_layer_response(
        self,
        instrument_id: str,
        instrument: Optional[Dict[str, Any]],
        service_layers: Dict[str, Any],
        *,
        report_period: Optional[str] = None,
    ) -> Dict[str, Any]:
        data_as_of, created_at, updated_at = self._empty_placeholder_timestamps()
        selected_period = (
            report_period
            or (service_layers.get("local_core") or {}).get("report_period")
            or (service_layers.get("industry_pack") or {}).get("report_period")
            or self._latest_remote_extension_report_period(service_layers)
            or ""
        )
        return {
            "instrument_id": instrument_id,
            "symbol": (instrument or {}).get("symbol") or instrument_id.split(".")[0],
            "exchange": (instrument or {}).get("exchange") or instrument_id.split(".")[-1],
            "report_period": selected_period,
            "publish_date": None,
            "fiscal_year": self._fiscal_year_from_report_period(selected_period),
            "fiscal_quarter": self._fiscal_quarter_from_report_period(selected_period),
            "currency": "CNY",
            "schema_version": "financial_service_layers.v1",
            "source": "service_layers",
            "source_mode": "local_or_explicit_remote",
            "data_as_of": data_as_of,
            "ingestion_run_id": None,
            "created_at": created_at,
            "updated_at": updated_at,
            "facts": self._flatten_financial_service_layer_facts(service_layers),
            "indicators": None,
            "statements": [],
            "service_layers": service_layers,
        }

    @staticmethod
    def _flatten_financial_service_layer_facts(service_layers: Dict[str, Any]) -> Dict[str, Any]:
        facts: Dict[str, Any] = {}
        for canonical_fact, row in (service_layers.get("local_core") or {}).get("facts", {}).items():
            facts[canonical_fact] = row.get("fact_value")
        for row in (service_layers.get("remote_extension") or {}).get("facts", []):
            canonical_fact = row.get("canonical_fact_name")
            if canonical_fact and canonical_fact not in facts:
                facts[canonical_fact] = row.get("fact_value")
        return facts

    @staticmethod
    def _latest_remote_extension_report_period(service_layers: Dict[str, Any]) -> Optional[str]:
        periods = [
            str(row.get("report_period"))
            for row in (service_layers.get("remote_extension") or {}).get("facts", [])
            if row.get("report_period")
        ]
        return max(periods) if periods else None

    @staticmethod
    def _fiscal_year_from_report_period(report_period: Optional[str]) -> Optional[int]:
        if not report_period:
            return None
        try:
            return int(str(report_period)[:4])
        except ValueError:
            return None

    @staticmethod
    def _fiscal_quarter_from_report_period(report_period: Optional[str]) -> Optional[int]:
        if not report_period:
            return None
        text = str(report_period)
        for suffix, quarter in (
            ("Q1", 1), ("-03-31", 1),
            ("Q2", 2), ("-06-30", 2),
            ("Q3", 3), ("-09-30", 3),
            ("Q4", 4), ("-12-31", 4),
        ):
            if text.endswith(suffix):
                return quarter
        return None
