"""Read-only company, analyst, report, sentiment, risk, beta, overview, and technical queries."""

from __future__ import annotations

import asyncio
import inspect
import logging
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Tuple

import pandas as pd

from research.empty_support import (
    EMPTY_PLACEHOLDER_MODE,
    EMPTY_PLACEHOLDER_REASON,
    EMPTY_PLACEHOLDER_SOURCE,
    allows_optional_empty_exchange,
)
from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.research.company_and_analytics_read_service")


def is_research_target_instrument(instrument: Dict[str, Any]) -> bool:
    """Return whether one instrument belongs to the research stock universe."""
    instrument_type = instrument.get("type")
    return True if instrument_type is None else str(instrument_type).upper() == "STOCK"


async def list_research_target_instrument_ids_by_exchange(
    db_ops: Any, exchange: str, *, is_target_fn: Optional[Callable[[Dict[str, Any]], bool]] = None
) -> List[str]:
    """Return current research target instrument ids for one exchange."""
    reader = getattr(db_ops, "get_research_target_instrument_ids_by_exchange", None)
    if reader is not None:
        result = reader(exchange, is_active=True)
        if inspect.isawaitable(result):
            return await result
        if isinstance(result, (list, tuple, set)):
            return sorted({str(i).strip() for i in result if str(i).strip()})
    checker = is_target_fn or is_research_target_instrument
    instruments = await db_ops.get_instruments_by_exchange(exchange)
    return sorted(
        {str(i.get("instrument_id", "")).strip() for i in instruments if checker(i) and str(i.get("instrument_id", "")).strip()}
    )


async def count_research_target_instruments_by_exchange(
    exchanges: List[str],
    list_ids_fn: Callable[[str], Any],
    *,
    excluded_exchanges: Optional[Set[str]] = None,
) -> Tuple[Dict[str, int], int]:
    """Count current target research instruments by exchange."""
    excluded = {str(e).strip().upper() for e in (excluded_exchanges or set()) if str(e).strip()}
    counts: Dict[str, int] = {}
    total = 0
    for exchange in exchanges:
        if str(exchange).strip().upper() in excluded:
            counts[exchange] = 0
            continue
        count = len(await list_ids_fn(exchange))
        counts[exchange] = count
        total += count
    return counts, total


def normalize_research_adjustment(adjustment: str) -> str:
    """Normalize adjustment mode alias to qfq, hfq, or none."""
    normalized = (adjustment or "qfq").lower().strip()
    if normalized in {"qfq", "forward"}:
        return "qfq"
    if normalized in {"hfq", "backward"}:
        return "hfq"
    if normalized == "none":
        return "none"
    raise ValueError("adjust must be one of qfq, hfq, none")


def empty_placeholder_timestamps() -> Tuple[str, str, str]:
    now = get_shanghai_time().isoformat()
    return now, now, now


def build_empty_industry_response(
    instrument: Dict[str, Any],
    research_config: Any,
    *,
    include_snapshot: bool = True,
    timestamps: Optional[Tuple[str, str, str]] = None,
) -> Dict[str, Any]:
    data_as_of, created_at, updated_at = timestamps or empty_placeholder_timestamps()
    standard_cfg = research_config.modules.get("industry", {}).get("standard", {})
    payload: Dict[str, Any] = {
        "instrument_id": instrument.get("instrument_id"),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "taxonomy_system": standard_cfg.get("taxonomy_system", "sw"),
        "taxonomy_version": standard_cfg.get("taxonomy_version"),
        "industry_code": "unsupported_exchange", "industry_name": "未覆盖",
        "industry_level": 0, "parent_code": None,
        "mapping_status": "optional_empty_exchange",
        "effective_date": None, "source_classification": None, "source_industry_name": None,
        "sw_l1_code": None, "sw_l1_name": None, "sw_l2_code": None, "sw_l2_name": None,
        "sw_l3_code": None, "sw_l3_name": None,
        "sw_l1_index_code": None, "sw_l2_index_code": None, "sw_l3_index_code": None,
        "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
        "data_as_of": data_as_of, "ingestion_run_id": None,
        "created_at": created_at, "updated_at": updated_at,
    }
    if include_snapshot:
        payload["membership"] = {"status": "empty", "missing_reason": EMPTY_PLACEHOLDER_REASON, "optional_empty_exchange": instrument.get("exchange")}
    return payload


def build_empty_financial_summary_response(
    instrument: Dict[str, Any],
    *,
    include_snapshot: bool = True,
    timestamps: Optional[Tuple[str, str, str]] = None,
) -> Dict[str, Any]:
    data_as_of, created_at, updated_at = timestamps or empty_placeholder_timestamps()
    payload: Dict[str, Any] = {
        "instrument_id": instrument.get("instrument_id"),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "report_date": None, "pub_date": None, "fiscal_year": None, "fiscal_quarter": None,
        "currency": "CNY", "schema_version": "financial_summary.v1",
        "roe": None, "gross_margin": None, "net_margin": None,
        "current_ratio": None, "quick_ratio": None, "liability_to_asset": None,
        "yoy_asset": None, "yoy_equity": None, "yoy_net_profit": None,
        "cfo_to_revenue": None, "cfo_to_net_profit": None, "asset_turnover": None, "eps": None,
        "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
        "data_as_of": data_as_of, "ingestion_run_id": None,
        "created_at": created_at, "updated_at": updated_at,
    }
    if include_snapshot:
        payload["summary"] = {"status": "empty", "missing_reason": EMPTY_PLACEHOLDER_REASON, "optional_empty_exchange": instrument.get("exchange")}
    return payload


def build_empty_shareholder_response(
    instrument: Dict[str, Any],
    *,
    include_snapshot: bool = True,
    timestamps: Optional[Tuple[str, str, str]] = None,
) -> Dict[str, Any]:
    data_as_of, created_at, updated_at = timestamps or empty_placeholder_timestamps()
    payload: Dict[str, Any] = {
        "instrument_id": instrument.get("instrument_id"),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "coverage_status": "optional_empty_exchange",
        "holder_count": None, "holder_count_report_date": None,
        "top_holders_report_date": None, "top_holders_count": None,
        "top_holders_total_ratio": None, "control_owner_name": None,
        "control_owner_ratio": None, "schema_version": "shareholders.v1",
        "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
        "data_as_of": data_as_of, "ingestion_run_id": None,
        "created_at": created_at, "updated_at": updated_at,
    }
    if include_snapshot:
        payload["snapshot"] = {"coverage_scope": [], "scope_sources": {}, "missing_reason": EMPTY_PLACEHOLDER_REASON, "optional_empty_exchange": instrument.get("exchange")}
    return payload


def build_empty_financial_statements_response(
    instrument: Dict[str, Any],
    *,
    include_statements: bool = True,
    timestamps: Optional[Tuple[str, str, str]] = None,
) -> Dict[str, Any]:
    data_as_of, created_at, updated_at = timestamps or empty_placeholder_timestamps()
    payload: Dict[str, Any] = {
        "instrument_id": instrument.get("instrument_id"),
        "symbol": instrument.get("symbol"),
        "exchange": instrument.get("exchange"),
        "report_period": "unsupported_exchange",
        "publish_date": None, "fiscal_year": None, "fiscal_quarter": None,
        "currency": "CNY", "schema_version": "financial_facts.v1",
        "revenue": None, "gross_profit": None, "operating_profit": None,
        "pre_tax_profit": None, "net_income": None, "operating_cf": None, "total_cf": None,
        "total_assets": None, "total_liabilities": None, "equity": None,
        "current_assets": None, "current_liabilities": None, "inventory": None,
        "receivables": None, "fixed_assets": None, "intangible_assets": None,
        "shares_outstanding": None,
        "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
        "data_as_of": data_as_of, "ingestion_run_id": None,
        "created_at": created_at, "updated_at": updated_at,
        "facts": {"status": "empty", "missing_reason": EMPTY_PLACEHOLDER_REASON, "optional_empty_exchange": instrument.get("exchange")},
        "indicators": None, "statements": [],
    }
    if not include_statements:
        payload["statements"] = []
    return payload


class CompanyAndAnalyticsReadService:
    """Read-only query service for company profiles, research metadata, risk, beta, and technicals."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        adjustment_factor_reader: Optional[Callable[[str], Any]] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.data_config: Mapping[str, Any] = data_config if data_config is not None else {}
        self._adjustment_factor_reader = adjustment_factor_reader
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

    def _optional_research_storage(self) -> Any:
        hook = self._hook("optional_research_storage")
        if hook is not None:
            return hook()
        if callable(self._research_storage_provider):
            try:
                return self._research_storage_provider()
            except RuntimeError:
                return None
        return self._research_storage_provider

    @staticmethod
    def _load_research_storage_state(loader: Callable[[], Any]) -> Any:
        """Run a lightweight synchronous research SQLite aggregate read consistently."""
        return loader()

    @staticmethod
    def _is_research_target_instrument(instrument: Dict[str, Any]) -> bool:
        """Return whether one instrument belongs to the research stock universe."""
        return is_research_target_instrument(instrument)

    async def _list_research_target_instrument_ids_by_exchange(self, exchange: str) -> List[str]:
        """Return current research target instrument ids for one exchange."""
        hook = self._hook("list_research_target_instrument_ids_by_exchange")
        if hook is not None:
            return await hook(exchange)
        is_target = self._hook("is_research_target_instrument") or self._is_research_target_instrument
        return await list_research_target_instrument_ids_by_exchange(
            self.db_ops, exchange, is_target_fn=is_target
        )

    async def _count_research_target_instruments_by_exchange(
        self, exchanges: List[str], *, excluded_exchanges: Optional[Set[str]] = None
    ) -> Tuple[Dict[str, int], int]:
        """Count current target research instruments by exchange."""
        hook = self._hook("count_research_target_instruments_by_exchange")
        if hook is not None:
            return await hook(exchanges, excluded_exchanges=excluded_exchanges)
        return await count_research_target_instruments_by_exchange(
            exchanges,
            self._list_research_target_instrument_ids_by_exchange,
            excluded_exchanges=excluded_exchanges,
        )

    async def _get_research_instrument_info(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        hook = self._hook("get_research_instrument_info")
        if hook is not None:
            return await hook(instrument_id)
        return await self.db_ops.get_instrument_info(instrument_id=instrument_id)

    def _module_allows_optional_empty_exchange(
        self, module_name: str, exchange: Optional[str]
    ) -> bool:
        hook = self._hook("module_allows_optional_empty_exchange")
        if hook is not None:
            return hook(module_name, exchange)
        if not exchange:
            return False
        return allows_optional_empty_exchange(self.research_config, module_name, exchange)

    @staticmethod
    def _empty_placeholder_timestamps() -> Tuple[str, str, str]:
        return empty_placeholder_timestamps()

    def _timestamps(self) -> Tuple[str, str, str]:
        hook = self._hook("empty_placeholder_timestamps")
        return hook() if hook is not None else self._empty_placeholder_timestamps()

    def _build_empty_company_profile_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_company_profile_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        data_as_of, created_at, updated_at = self._timestamps()
        name = instrument.get("name") or instrument.get("symbol") or instrument.get("instrument_id")
        payload: Dict[str, Any] = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "company_name": name,
            "short_name": name,
            "exchange": instrument.get("exchange"),
            "market": instrument.get("market"),
            "listed_date": instrument.get("listed_date"),
            "industry_raw": None, "sector_raw": None,
            "status": "active" if instrument.get("is_active", True) else "delisted",
            "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of, "ingestion_run_id": None,
            "created_at": created_at, "updated_at": updated_at,
        }
        if include_snapshot:
            payload["profile"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_industry_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_industry_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return build_empty_industry_response(
            instrument, self.research_config, include_snapshot=include_snapshot, timestamps=self._timestamps()
        )

    def _build_empty_financial_summary_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_financial_summary_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return build_empty_financial_summary_response(
            instrument, include_snapshot=include_snapshot, timestamps=self._timestamps()
        )

    def _build_empty_shareholder_response(
        self, instrument: Dict[str, Any], *, include_snapshot: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_shareholder_response")
        if hook is not None:
            return hook(instrument, include_snapshot=include_snapshot)
        return build_empty_shareholder_response(
            instrument, include_snapshot=include_snapshot, timestamps=self._timestamps()
        )

    def _build_empty_financial_statements_response(
        self, instrument: Dict[str, Any], *, include_statements: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_financial_statements_response")
        if hook is not None:
            return hook(instrument, include_statements=include_statements)
        return build_empty_financial_statements_response(
            instrument, include_statements=include_statements, timestamps=self._timestamps()
        )

    def _build_empty_analyst_coverage_response(
        self, instrument: Dict[str, Any], *, include_details: bool = True
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_analyst_coverage_response")
        if hook is not None:
            return hook(instrument, include_details=include_details)
        data_as_of, created_at, updated_at = self._timestamps()
        payload: Dict[str, Any] = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "status": "empty",
            "missing_reason": EMPTY_PLACEHOLDER_REASON,
            "as_of_date": get_shanghai_time().date().isoformat(),
            "rating_summary": None, "report_count": None, "institution_count": None,
            "buy_count": None, "overweight_count": None, "neutral_count": None,
            "underperform_count": None, "sell_count": None,
            "eps_fy1": None, "eps_fy2": None, "net_profit_fy1": None,
            "net_profit_fy2": None, "pe_fy1": None, "pe_fy2": None,
            "source": EMPTY_PLACEHOLDER_SOURCE, "source_mode": EMPTY_PLACEHOLDER_MODE,
            "data_as_of": data_as_of, "ingestion_run_id": None,
            "created_at": created_at, "updated_at": updated_at,
        }
        if include_details:
            payload["forecast"] = {
                "status": "empty",
                "missing_reason": EMPTY_PLACEHOLDER_REASON,
                "optional_empty_exchange": instrument.get("exchange"),
            }
        return payload

    def _build_empty_reports_response(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        hook = self._hook("build_empty_reports_response")
        if hook is not None:
            return hook(instrument)
        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "data_points": 0,
            "window_start": None,
            "window_end": None,
            "items": [],
        }

    def _build_empty_sentiment_events_response(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        hook = self._hook("build_empty_sentiment_events_response")
        if hook is not None:
            return hook(instrument)
        return {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "data_points": 0,
            "window_start": None,
            "window_end": None,
            "items": [],
        }

    def _build_empty_company_overview_response(
        self,
        instrument: Dict[str, Any],
        *,
        include_profile_snapshot: bool,
        include_industry_snapshot: bool,
        include_financial_snapshot: bool,
    ) -> Dict[str, Any]:
        hook = self._hook("build_empty_company_overview_response")
        if hook is not None:
            return hook(
                instrument,
                include_profile_snapshot=include_profile_snapshot,
                include_industry_snapshot=include_industry_snapshot,
                include_financial_snapshot=include_financial_snapshot,
            )
        now = get_shanghai_time().isoformat()
        payload: Dict[str, Any] = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "market": instrument.get("market"),
            "company_name": instrument.get("name"),
            "short_name": instrument.get("name"),
            "listed_date": instrument.get("listed_date"),
            "industry_raw": None, "sector_raw": None,
            "industry_system": None, "industry_taxonomy_version": None,
            "industry_code": None, "industry_name": None,
            "industry_level": None, "industry_mapping_status": None,
            "sw_l1_code": None, "sw_l1_name": None, "sw_l2_code": None, "sw_l2_name": None,
            "sw_l3_code": None, "sw_l3_name": None,
            "status": "active" if instrument.get("is_active", True) else "delisted",
            "report_date": None, "pub_date": None, "fiscal_year": None, "fiscal_quarter": None,
            "currency": None, "schema_version": None,
            "roe": None, "gross_margin": None, "net_margin": None,
            "current_ratio": None, "quick_ratio": None, "liability_to_asset": None,
            "yoy_asset": None, "yoy_equity": None, "yoy_net_profit": None,
            "cfo_to_revenue": None, "cfo_to_net_profit": None, "asset_turnover": None, "eps": None,
            "data_as_of": now,
            "source_summary": {
                "company_profile": {
                    "available": False, "source": None, "source_mode": None,
                    "data_as_of": None, "missing_reason": EMPTY_PLACEHOLDER_REASON,
                },
                "industry": {
                    "available": False, "source": None, "source_mode": None, "data_as_of": None,
                    "missing_reason": (
                        EMPTY_PLACEHOLDER_REASON
                        if self._module_allows_optional_empty_exchange(
                            "industry", instrument.get("exchange")
                        )
                        else "snapshot_not_available"
                    ),
                },
                "financial_summary": {
                    "available": False, "source": None, "source_mode": None,
                    "data_as_of": None, "missing_reason": EMPTY_PLACEHOLDER_REASON,
                },
            },
            "missing_sections": ["company_profile", "industry", "financial_summary"],
        }
        if include_profile_snapshot:
            payload["company_profile"] = self._build_empty_company_profile_response(
                instrument, include_snapshot=True
            )
        if include_industry_snapshot:
            payload["industry"] = self._build_empty_industry_response(
                instrument, include_snapshot=True
            )
        if include_financial_snapshot:
            payload["financial_summary"] = self._build_empty_financial_summary_response(
                instrument, include_snapshot=True
            )
        return payload

    async def get_research_company_profile(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
        as_of_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain company profile."""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        profile = await asyncio.to_thread(
            storage.get_company_profile, normalized_id, include_snapshot=include_snapshot
        )
        if profile is not None:
            cutoff = str(as_of_date or get_shanghai_time().date().isoformat())[:10]
            profile["shareholder_context"] = await asyncio.to_thread(
                storage.get_shareholder_profile_projection,
                normalized_id,
                knowledge_cutoff=cutoff,
            )
            return profile
        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and self._module_allows_optional_empty_exchange(
            "company_profile", instrument.get("exchange")
        ):
            return self._build_empty_company_profile_response(
                instrument, include_snapshot=include_snapshot
            )
        return None

    async def get_research_company_business_profile(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[str] = None,
        include_candidates: bool = False,
    ) -> Dict[str, Any]:
        """Legacy endpoint retired (ARCH-17); preserve deprecation contract independent of DCF."""
        from research.company_profile.legacy_context_fallback import (
            build_empty_business_profile_context,
        )

        del include_candidates
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        cutoff = str(as_of_date or get_shanghai_time().date().isoformat())[:10]
        membership_hook = self._hook("get_dcf_industry_membership")
        if membership_hook is None:
            raise RuntimeError("get_dcf_industry_membership hook is not configured")
        membership = await membership_hook(
            storage,
            normalized_id,
            valuation_date=cutoff,
            historical_request=as_of_date is not None,
        )
        payload = build_empty_business_profile_context(
            normalized_id,
            as_of_date=cutoff,
            warning="legacy_business_profile_retired",
        )
        if isinstance(membership, dict):
            payload["industry_default_profile"] = deepcopy(membership)
        payload["source_assets"] = {"annual_report_asset": None}
        payload["consumer_processing_status"] = None
        asset_access_hook = self._hook("get_announcement_asset_access")
        if asset_access_hook is None:
            return payload
        try:
            access = asset_access_hook(initialize_schema=False)
            if not access.repository.schema_initialized():
                return payload
            asset = await asyncio.to_thread(
                access.get_effective_asset,
                normalized_id,
                knowledge_cutoff=f"{cutoff}T23:59:59+08:00",
            )
            payload["source_assets"] = {"annual_report_asset": asset}
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning(
                "[CompanyAndAnalyticsReadService] shared annual-report lineage unavailable for %s: %s",
                normalized_id,
                exc,
            )
        return payload

    async def get_research_company_business_profile_history(
        self,
        instrument_id: str,
        *,
        limit: int = 5000,
    ) -> Dict[str, Any]:
        """Legacy endpoint retired (ARCH-17); direct clients to /annual-profile."""
        from research.company_profile.legacy_context_fallback import (
            LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
        )

        self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        return {
            "status": "empty",
            "instrument_id": normalized_id,
            "history": {},
            "deprecation_notice": LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
            "replacement_endpoint": f"/api/v1/research/company/{normalized_id}/annual-profile",
        }

    async def get_research_company_commodity_exposures(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[str] = None,
        include_candidates: bool = False,
    ) -> Dict[str, Any]:
        """Read governed and executable commodity exposure for one company."""
        profile_fn = (
            self._hook("get_research_company_business_profile")
            or self.get_research_company_business_profile
        )
        context = await profile_fn(
            instrument_id, as_of_date=as_of_date, include_candidates=include_candidates
        )
        return {
            "status": context.get("status"),
            "market_link_status": context.get("market_link_status", "not_applicable"),
            "instrument_id": context.get("instrument_id"),
            "data_available_cutoff": context.get("data_available_cutoff"),
            "approved_exposures": context.get("approved_exposures") or [],
            "candidate_exposures": context.get("candidate_exposures") or [],
            "approved_exposure_facts": (
                context.get("company_specific_profile", {}).get("commodity_exposure_facts") or []
            ),
            "candidate_exposure_facts": (
                context.get("candidate_facts", {}).get("exposure_facts") or []
            ),
            "exceptions": [
                item
                for item in (context.get("exceptions") or [])
                if item.get("field_family")
                in {"commodity_exposure_facts", "commodity_exposure_publication"}
            ],
            "executable_exposure_mappings": context.get("executable_exposure_mappings") or [],
            "industry_default_profile": context.get("industry_default_profile") or {},
            "conflicts": context.get("conflicts") or [],
            "readiness": context.get("readiness") or {},
            "warnings": context.get("warnings") or [],
            "profile_version": context.get("profile_version"),
            "lineage_hash": context.get("lineage_hash"),
            "deprecation_notice": context.get("deprecation_notice"),
            "replacement_endpoint": context.get("replacement_endpoint"),
        }

    async def get_research_business_profile_review_queue(
        self,
        *,
        instrument_id: Optional[str] = None,
        record_type: Optional[str] = None,
        limit: int = 200,
    ) -> Dict[str, Any]:
        """Legacy endpoint retired (ARCH-17); direct clients to /annual-profiles."""
        from research.company_profile.legacy_context_fallback import (
            LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
        )

        self._require_research_storage()
        return {
            "status": "empty",
            "row_count": 0,
            "candidate_count": 0,
            "machine_rework_count": 0,
            "quick_review_count": 0,
            "deep_review_count": 0,
            "rows": [],
            "deprecation_notice": LEGACY_BUSINESS_PROFILE_SUNSET_NOTICE,
            "replacement_endpoint": "/api/v1/research/company/annual-profiles",
        }

    async def get_research_analyst_coverage(
        self,
        instrument_id: str,
        *,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain analyst coverage."""
        storage = self._require_research_storage()
        if not self.research_config.modules.get("analyst_forecasts", {}).get("enabled", False):
            raise RuntimeError("research analyst_forecasts module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        from research.query_service import ResearchQueryService

        forecast = await asyncio.to_thread(
            ResearchQueryService(storage).get_latest_analyst_forecast,
            normalized_id,
            include_details=include_details,
        )
        if forecast is None:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "analyst_forecasts", instrument.get("exchange")
            ):
                return self._build_empty_analyst_coverage_response(
                    instrument, include_details=include_details
                )
            return None
        forecast["status"] = "success"
        forecast["missing_reason"] = None
        return forecast

    async def get_research_reports(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 20,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain research reports."""
        storage = self._require_research_storage()
        if not self.research_config.modules.get("research_reports", {}).get("enabled", False):
            raise RuntimeError("research research_reports module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        from research.query_service import ResearchQueryService

        rows = await asyncio.to_thread(
            ResearchQueryService(storage).list_research_reports,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            limit=limit,
            include_details=include_details,
        )
        if not rows:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "research_reports", instrument.get("exchange")
            ):
                return self._build_empty_reports_response(instrument)
            return None
        return {
            "instrument_id": normalized_id,
            "symbol": rows[0].get("symbol"),
            "exchange": rows[0].get("exchange"),
            "data_points": len(rows),
            "window_start": rows[-1].get("publish_date"),
            "window_end": rows[0].get("publish_date"),
            "items": rows,
        }

    async def get_research_sentiment_events(
        self,
        instrument_id: str,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        event_types: Optional[List[str]] = None,
        limit: int = 50,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain sentiment events."""
        storage = self._require_research_storage()
        if not self.research_config.modules.get("sentiment_events", {}).get("enabled", False):
            raise RuntimeError("research sentiment_events module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        from research.query_service import ResearchQueryService

        rows = await asyncio.to_thread(
            ResearchQueryService(storage).list_sentiment_events,
            normalized_id,
            start_date=None if start_date is None else start_date.isoformat(),
            end_date=None if end_date is None else end_date.isoformat(),
            event_types=event_types,
            limit=limit,
            include_details=include_details,
        )
        if not rows:
            instrument = await self._get_research_instrument_info(normalized_id)
            if instrument and self._module_allows_optional_empty_exchange(
                "sentiment_events", instrument.get("exchange")
            ):
                return self._build_empty_sentiment_events_response(instrument)
            return None
        return {
            "instrument_id": normalized_id,
            "symbol": rows[0].get("symbol"),
            "exchange": rows[0].get("exchange"),
            "data_points": len(rows),
            "window_start": rows[-1].get("event_date"),
            "window_end": rows[0].get("event_date"),
            "items": rows,
        }

    async def get_research_risk(
        self,
        instrument_id: str,
        *,
        include_details: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain risk snapshot."""
        storage = self._require_research_storage()
        module_cfg = self.research_config.modules.get("risk", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research risk module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        from research.query_service import ResearchQueryService
        from research.risk_service import ResearchRiskService

        snapshot = await asyncio.to_thread(
            ResearchQueryService(storage).get_latest_risk_snapshot,
            normalized_id,
            include_details=include_details,
        )
        if snapshot is None:
            return None
        return ResearchRiskService(module_cfg).build_response(snapshot)

    async def get_research_beta(
        self,
        instrument_id: str,
        *,
        benchmark_family: str = "market_default",
        benchmark_instrument_id: Optional[str] = None,
        window_days: Optional[int] = None,
        as_of_date: Optional[date] = None,
        include_details: bool = True,
        adjustment_method: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Compute benchmark-aware beta on demand."""
        module_cfg = self.research_config.modules.get("beta", {})
        if not module_cfg.get("enabled", False):
            raise RuntimeError("research beta module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        windows = (
            [int(window_days)]
            if window_days is not None
            else [int(item) for item in module_cfg.get("windows", [60, 120, 252])]
        )
        if not windows or any(item < 2 for item in windows):
            raise ValueError("window_days must be at least 2")

        normalize_fn = self._hook("normalize_research_adjustment") or self._normalize_research_adjustment
        apply_fn = self._hook("apply_research_adjustment") or self._apply_research_adjustment
        stock_adjustment = normalize_fn(str(module_cfg.get("stock_adjustment", "qfq")))
        benchmark_adjustment = str(module_cfg.get("benchmark_adjustment", "none"))
        quote_limit_days = max(int(module_cfg.get("quote_limit_days", 0) or 0), max(windows) + 40)
        end_datetime = (
            None
            if as_of_date is None
            else datetime(as_of_date.year, as_of_date.month, as_of_date.day, 23, 59, 59)
        )
        raw_stock_quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            end_date=end_datetime,
            limit=quote_limit_days,
            return_format="pandas",
        )
        stock_quotes = raw_stock_quotes
        applied_stock_adjustment = "none"
        if raw_stock_quotes is not None and not raw_stock_quotes.empty:
            stock_quotes, applied_stock_adjustment = await apply_fn(
                raw_stock_quotes, normalized_id, instrument, stock_adjustment
            )

        resolve_fn = (
            self._hook("resolve_research_beta_benchmarks") or self._resolve_research_beta_benchmarks
        )
        try:
            benchmarks = await resolve_fn(
                instrument,
                benchmark_family=benchmark_family,
                benchmark_instrument_id=benchmark_instrument_id,
                as_of_date=as_of_date,
            )
        except TypeError:
            benchmarks = await resolve_fn(
                instrument,
                benchmark_family=benchmark_family,
                benchmark_instrument_id=benchmark_instrument_id,
            )
        if not benchmarks:
            benchmarks = [
                {
                    "benchmark_family": benchmark_family or "custom",
                    "benchmark_instrument_id": benchmark_instrument_id or "",
                    "benchmark_name": None,
                    "selection_rule": "benchmark_not_resolved",
                    "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
                }
            ]

        from research.beta_service import ResearchBetaService

        service = ResearchBetaService(module_cfg)
        quotes_fn = (
            self._hook("get_research_beta_benchmark_quotes")
            or self._get_research_beta_benchmark_quotes
        )
        to_dict_fn = (
            self._hook("research_beta_result_to_dict") or self._research_beta_result_to_dict
        )
        items: List[Dict[str, Any]] = []
        benchmark_cache: Dict[str, Optional[pd.DataFrame]] = {}
        for benchmark in benchmarks:
            benchmark_quotes = await quotes_fn(
                benchmark,
                quote_limit_days=quote_limit_days,
                end_date=end_datetime,
                cache=benchmark_cache,
            )
            for result in service.build_results(
                stock_quotes=stock_quotes,
                benchmark_quotes=benchmark_quotes,
                instrument=instrument,
                benchmark=benchmark,
                windows=windows,
                stock_adjustment=applied_stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                adjustment_method=adjustment_method,
            ):
                items.append(to_dict_fn(result, include_details=include_details))
        flags_fn = (
            self._hook("attach_research_beta_window_stability_flags")
            or self._attach_research_beta_window_stability_flags
        )
        flags_fn(items)
        return {
            "instrument_id": normalized_id,
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "benchmark_family": benchmark_family,
            "benchmark_instrument_id": benchmark_instrument_id,
            "window_days": window_days,
            "windows": windows,
            "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
            "data_points": len(items),
            "items": items,
        }

    async def _resolve_research_beta_benchmarks(
        self,
        instrument: Dict[str, Any],
        *,
        benchmark_family: str,
        benchmark_instrument_id: Optional[str],
        as_of_date: Optional[date] = None,
    ) -> List[Dict[str, Any]]:
        family = (benchmark_family or "market_default").strip()
        if benchmark_instrument_id:
            return [
                {
                    "benchmark_family": "custom" if family == "all" else family,
                    "benchmark_instrument_id": benchmark_instrument_id,
                    "benchmark_name": None,
                    "selection_rule": "explicit_benchmark_instrument_id",
                }
            ]
        beta_cfg = self.research_config.modules.get("beta", {})
        board_fn = (
            self._hook("resolve_research_beta_board_benchmark")
            or self._resolve_research_beta_board_benchmark
        )
        exchange = str(instrument.get("exchange") or "").upper()
        a_share_exchanges = {"SSE", "SZSE", "BSE"}
        if family == "market_default":
            board = board_fn(instrument)
            if board:
                return [
                    {
                        **board,
                        "benchmark_family": "market_default",
                        "selection_rule": f"market_default_from_{board.get('selection_rule')}",
                    }
                ]
            if exchange and exchange not in a_share_exchanges:
                return [
                    {
                        "benchmark_family": "market_default",
                        "benchmark_instrument_id": "",
                        "benchmark_name": None,
                        "selection_rule": f"no_configured_benchmark_for_exchange_{exchange}",
                        "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
                    }
                ]
            broad = beta_cfg.get("benchmarks", {}).get("market_broad", [])
            if broad:
                item = broad[0]
                return [
                    {
                        "benchmark_family": "market_default",
                        "benchmark_instrument_id": item.get("instrument_id"),
                        "benchmark_name": item.get("name"),
                        "selection_rule": "fallback_first_market_broad",
                    }
                ]
        if family == "market_broad":
            return [
                {
                    "benchmark_family": "market_broad",
                    "benchmark_instrument_id": item.get("instrument_id"),
                    "benchmark_name": item.get("name"),
                    "selection_rule": "configured_market_broad",
                }
                for item in beta_cfg.get("benchmarks", {}).get("market_broad", [])
                if item.get("instrument_id")
            ]
        if family == "board":
            board = board_fn(instrument)
            return [] if board is None else [board]
        if family == "industry_sw_l2":
            industry_fn = (
                self._hook("resolve_research_beta_industry_benchmark")
                or self._resolve_research_beta_industry_benchmark
            )
            try:
                return [await industry_fn(instrument, as_of_date=as_of_date)]
            except TypeError:
                return [await industry_fn(instrument)]
        if family == "all":
            candidates: List[Dict[str, Any]] = []
            for target_family in ["market_default", "board", "market_broad", "industry_sw_l2"]:
                candidates.extend(
                    await self._resolve_research_beta_benchmarks(
                        instrument,
                        benchmark_family=target_family,
                        benchmark_instrument_id=None,
                        as_of_date=as_of_date,
                    )
                )
            return self._dedupe_research_beta_benchmarks(candidates)
        if family == "custom":
            raise ValueError("benchmark_instrument_id is required when benchmark_family=custom")
        raise ValueError(
            "benchmark_family must be one of market_default, market_broad, board, industry_sw_l2, custom, all"
        )

    @staticmethod
    def _dedupe_research_beta_benchmarks(
        benchmarks: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        deduped: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for benchmark in benchmarks:
            benchmark_id = str(benchmark.get("benchmark_instrument_id") or "")
            key = benchmark_id or f"{benchmark.get('benchmark_family')}:{benchmark.get('selection_rule')}"
            if key in seen:
                continue
            seen.add(key)
            deduped.append(benchmark)
        return deduped

    def _resolve_research_beta_board_benchmark(
        self, instrument: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        beta_cfg = self.research_config.modules.get("beta", {})
        symbol = str(instrument.get("symbol") or "")
        exchange = str(instrument.get("exchange") or "")
        for rule in beta_cfg.get("board_benchmark_rules", []):
            exchanges = rule.get("exchanges") or []
            prefixes = rule.get("symbol_prefixes") or []
            if exchanges and exchange not in exchanges:
                continue
            if prefixes and not any(symbol.startswith(str(prefix)) for prefix in prefixes):
                continue
            return {
                "benchmark_family": "board",
                "benchmark_instrument_id": rule.get("benchmark_instrument_id"),
                "benchmark_name": rule.get("benchmark_name"),
                "selection_rule": rule.get("name", "configured_board_rule"),
            }
        return None

    async def _resolve_research_beta_industry_benchmark(
        self,
        instrument: Dict[str, Any],
        *,
        as_of_date: Optional[date] = None,
    ) -> Dict[str, Any]:
        storage = self._optional_research_storage()
        if storage is None:
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": None,
                "selection_rule": "research_storage_required_for_industry_beta",
            }
        membership_source = "current"
        if as_of_date is not None and hasattr(storage, "get_industry_membership_as_of"):
            membership = await asyncio.to_thread(
                storage.get_industry_membership_as_of,
                instrument["instrument_id"],
                as_of_date.isoformat(),
                taxonomy_system="sw",
                include_snapshot=True,
            )
            membership_source = "as_of_date"
        else:
            membership = await asyncio.to_thread(
                storage.get_industry_membership, instrument["instrument_id"], include_snapshot=False
            )
        if not membership or (
            membership_source == "current" and membership.get("mapping_status") != "authoritative"
        ):
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": None,
                "selection_rule": (
                    "historical_sw_l2_membership_not_available"
                    if membership_source == "as_of_date"
                    else "authoritative_sw_l2_membership_required"
                ),
            }
        sw_index_code = membership.get("sw_l2_index_code")
        sw_l2_name = membership.get("sw_l2_name")
        start_code = str(
            membership.get("mapped_industry_code")
            or membership.get("official_industry_code")
            or membership.get("sw_l3_code")
            or membership.get("sw_l2_code")
            or ""
        )
        if not sw_index_code and not sw_l2_name and start_code and hasattr(storage, "list_industry_taxonomy_records"):
            current_code = start_code
            taxonomy_system = str(membership.get("taxonomy_system") or "sw")
            taxonomy_version = str(membership.get("taxonomy_version") or "")
            seen_codes: set[str] = set()
            while current_code and current_code not in seen_codes:
                seen_codes.add(current_code)
                rows = await asyncio.to_thread(
                    storage.list_industry_taxonomy_records,
                    taxonomy_system=taxonomy_system,
                    taxonomy_version=taxonomy_version,
                    industry_code=current_code,
                    active_only=False,
                    limit=1,
                )
                if not rows:
                    break
                node = rows[0]
                if int(node.get("industry_level") or 0) == 2:
                    sw_l2_name = node.get("industry_name")
                    sw_index_code = node.get("sw_index_code") or sw_index_code
                    break
                current_code = str(node.get("parent_code") or "")
        if not sw_index_code and sw_l2_name:
            lookup_fn = (
                self._hook("lookup_research_beta_industry_index_code_by_name")
                or self._lookup_research_beta_industry_index_code_by_name
            )
            sw_index_code = await asyncio.to_thread(lookup_fn, sw_l2_name)
        if not sw_index_code:
            return {
                "benchmark_family": "industry_sw_l2",
                "benchmark_instrument_id": "",
                "benchmark_name": sw_l2_name,
                "selection_rule": "industry_benchmark_index_code_not_available",
            }
        return {
            "benchmark_family": "industry_sw_l2",
            "benchmark_instrument_id": str(sw_index_code),
            "benchmark_name": sw_l2_name,
            "selection_rule": (
                "historical_pit_sw_l2_membership"
                if membership_source == "as_of_date"
                else "authoritative_sw_l2_membership"
            ),
            "taxonomy_system": membership.get("taxonomy_system", "sw"),
            "taxonomy_version": membership.get("taxonomy_version", "sw_2021"),
            "as_of_date": None if as_of_date is None else as_of_date.isoformat(),
        }

    def _lookup_research_beta_industry_index_code_by_name(self, sw_l2_name: str) -> Optional[str]:
        storage = self._optional_research_storage()
        if storage is None:
            return None
        normalized = str(sw_l2_name or "").replace("Ⅱ", "").replace("II", "").strip()
        if not normalized:
            return None
        with storage.get_connection() as conn:
            storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT sw_index_code
                FROM industry_index_analysis_daily
                WHERE sw_index_name = ?
                   OR REPLACE(REPLACE(sw_index_name, 'Ⅱ', ''), 'II', '') = ?
                GROUP BY sw_index_code
                ORDER BY COUNT(*) DESC
                LIMIT 1
                """,
                (sw_l2_name, normalized),
            ).fetchone()
        return None if row is None else str(row["sw_index_code"])

    async def _get_research_beta_benchmark_quotes(
        self,
        benchmark: Dict[str, Any],
        *,
        quote_limit_days: int,
        end_date: Optional[datetime],
        cache: Dict[str, Optional[pd.DataFrame]],
    ) -> Optional[pd.DataFrame]:
        benchmark_id = benchmark.get("benchmark_instrument_id")
        if not benchmark_id:
            return None
        family = benchmark.get("benchmark_family")
        cache_key = f"{family}:{benchmark_id}:{quote_limit_days}:{end_date}"
        if cache_key in cache:
            return cache[cache_key]
        if family == "industry_sw_l2":
            storage = self._optional_research_storage()
            if storage is None:
                cache[cache_key] = None
                return None
            rows = await asyncio.to_thread(
                storage.list_industry_index_analysis_daily,
                taxonomy_system=str(benchmark.get("taxonomy_system", "sw")),
                taxonomy_version=str(benchmark.get("taxonomy_version", "sw_2021")),
                sw_index_code=str(benchmark_id),
                end_date=None if end_date is None else end_date.date().isoformat(),
                limit=quote_limit_days,
                include_payload=False,
            )
            if not rows:
                cache[cache_key] = None
                return None
            frame = pd.DataFrame(
                [{"time": item.get("trade_date"), "close": item.get("close_index")} for item in rows]
            )
            cache[cache_key] = frame
            return frame
        frame = await self.db_ops.get_daily_data(
            instrument_id=str(benchmark_id),
            end_date=end_date,
            limit=quote_limit_days,
            return_format="pandas",
        )
        cache[cache_key] = frame
        return frame

    @staticmethod
    def _research_beta_result_to_dict(result: Any, *, include_details: bool) -> Dict[str, Any]:
        data = dict(result.__dict__)
        details = data.pop("details_json", {})
        if include_details:
            data["diagnostics"] = details
        return data

    @staticmethod
    def _attach_research_beta_window_stability_flags(items: List[Dict[str, Any]]) -> None:
        grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        for item in items:
            if item.get("status") != "success" or item.get("beta") is None:
                continue
            key = (
                str(item.get("benchmark_family") or ""),
                str(item.get("benchmark_instrument_id") or ""),
            )
            grouped.setdefault(key, []).append(item)
        for group_items in grouped.values():
            if len(group_items) < 2:
                continue
            betas = [float(item["beta"]) for item in group_items]
            beta_range = max(betas) - min(betas)
            if beta_range < 0.4:
                continue
            for item in group_items:
                flags = list(item.get("interpretation_flags") or [])
                if "unstable_across_windows" not in flags:
                    flags.append("unstable_across_windows")
                item["interpretation_flags"] = flags
                diagnostics = item.get("diagnostics")
                if isinstance(diagnostics, dict):
                    diagnostics["beta_range_across_returned_windows"] = beta_range

    async def get_research_company_overview(
        self,
        instrument_id: str,
        *,
        include_profile_snapshot: bool = False,
        include_industry_snapshot: bool = False,
        include_financial_snapshot: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain company overview."""
        storage = self._require_research_storage()
        normalized_id = convert_to_database_format(instrument_id)
        from research.query_service import ResearchQueryService

        overview = await asyncio.to_thread(
            ResearchQueryService(storage).get_company_overview,
            normalized_id,
            include_profile_snapshot=include_profile_snapshot,
            include_industry_snapshot=include_industry_snapshot,
            include_financial_snapshot=include_financial_snapshot,
        )
        if overview is not None:
            return overview
        instrument = await self._get_research_instrument_info(normalized_id)
        if instrument and any(
            self._module_allows_optional_empty_exchange(module, instrument.get("exchange"))
            for module in ("company_profile", "industry", "financial_summary")
        ):
            return self._build_empty_company_overview_response(
                instrument,
                include_profile_snapshot=include_profile_snapshot,
                include_industry_snapshot=include_industry_snapshot,
                include_financial_snapshot=include_financial_snapshot,
            )
        return None

    async def get_research_technical_summary(
        self,
        instrument_id: str,
        *,
        adjust: str = "qfq",
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain technical summary."""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        technical_config = self.research_config.modules.get("technical", {})
        if not technical_config.get("enabled", False):
            raise RuntimeError("research technical module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        normalize_fn = self._hook("normalize_research_adjustment") or self._normalize_research_adjustment
        apply_fn = self._hook("apply_research_adjustment") or self._apply_research_adjustment
        requested_adjustment = normalize_fn(adjust or technical_config.get("default_adjustment", "qfq"))
        summary_config = technical_config.get("summary", {})
        quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            limit=int(summary_config.get("lookback_bars", 180)),
            return_format="pandas",
        )
        if quotes is None or quotes.empty:
            return None
        processed_quotes, applied_adjustment = await apply_fn(
            quotes, normalized_id, instrument, requested_adjustment
        )
        from research.technical_service import ResearchTechnicalAnalysisService

        return ResearchTechnicalAnalysisService(summary_config).build_summary(
            processed_quotes,
            instrument,
            requested_adjustment=requested_adjustment,
            applied_adjustment=applied_adjustment,
        )

    async def get_research_technical_indicators(
        self,
        instrument_id: str,
        *,
        adjust: str = "qfq",
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        limit: int = 120,
    ) -> Optional[Dict[str, Any]]:
        """Read research-domain technical indicators time series."""
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        technical_config = self.research_config.modules.get("technical", {})
        if not technical_config.get("enabled", False):
            raise RuntimeError("research technical module is disabled")
        normalized_id = convert_to_database_format(instrument_id)
        instrument = await self.db_ops.get_instrument_by_id(normalized_id)
        if not instrument:
            return None
        normalize_fn = self._hook("normalize_research_adjustment") or self._normalize_research_adjustment
        apply_fn = self._hook("apply_research_adjustment") or self._apply_research_adjustment
        requested_adjustment = normalize_fn(adjust or technical_config.get("default_adjustment", "qfq"))
        summary_config = technical_config.get("summary", {})
        lookback_bars = int(summary_config.get("lookback_bars", 180))
        quotes = await self.db_ops.get_daily_data(
            instrument_id=normalized_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit if start_date or end_date else max(limit, lookback_bars),
            return_format="pandas",
        )
        if quotes is None or quotes.empty:
            return None
        processed_quotes, applied_adjustment = await apply_fn(
            quotes, normalized_id, instrument, requested_adjustment
        )
        from research.technical_service import ResearchTechnicalAnalysisService

        return ResearchTechnicalAnalysisService(summary_config).build_indicator_series(
            processed_quotes,
            instrument,
            requested_adjustment=requested_adjustment,
            applied_adjustment=applied_adjustment,
            limit=limit,
        )

    async def _apply_research_adjustment(
        self,
        quotes: pd.DataFrame,
        instrument_id: str,
        instrument: Dict[str, Any],
        adjustment: str,
    ) -> Tuple[pd.DataFrame, str]:
        """Apply the requested adjustment for research technical calculations."""
        from utils.adjustment import AdjustmentEngine

        records = quotes.to_dict("records")
        if adjustment in {"qfq", "hfq"} and str(instrument.get("type", "")).lower() == "stock":
            reader = self._hook("get_cached_adjustment_factors") or self._adjustment_factor_reader
            factors = None
            if callable(reader):
                result = reader(instrument_id)
                factors = await result if inspect.isawaitable(result) else result
            if factors:
                return (
                    pd.DataFrame(AdjustmentEngine.apply_adjustment(records, factors, adjustment)),
                    adjustment,
                )
        return pd.DataFrame(AdjustmentEngine.no_adjust(records)), "none"

    @staticmethod
    def _normalize_research_adjustment(adjustment: str) -> str:
        return normalize_research_adjustment(adjustment)
