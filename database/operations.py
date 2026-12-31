"""Transitional thin aggregate delegate shell for ``quotes.db`` operations.

All domain persistence, query, CDC, calendar, corporate-action, and watermark
implementations live in ``database.repositories.*``. This module preserves the
legacy ``DatabaseOperations`` facade and ``database_operations`` singleton for
backward compatibility during the Stage 2C -> Stage 4B migration window.

New application services should depend directly on narrow repositories
(``InstrumentRepository``, ``DailyQuoteRepository``, ``CalendarRepository``,
``CorporateActionQuoteRepository``, ``WatermarkRepository``). Removal target:
Stage 4B (see ``COMPAT_OPERATIONS_DELEGATE_REGISTRY``).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Union

import pandas as pd

from utils import config_manager, db_logger

from .connection import db_manager
from .models import (
    AdjustmentFactorDecisionDB,
    AdjustmentFactorSeriesStatusDB,
    CorporateActionObservationDB,
    CorporateActionResolvedTermsDB,
    DataChangeLogDB,
    InstrumentDB,
)
from .repositories.calendar_repository import CalendarRepository
from .repositories.canonical_factor_promotion_repository import (
    CanonicalFactorPromotionRepository,
)
from .repositories.canonical_factor_repository import CanonicalFactorRepository
from .repositories.common import (
    DAILY_FACTOR_RETRY_END,
    DAILY_FACTOR_RETRY_PROFILE,
    DAILY_FACTOR_RETRY_SOURCE,
    DAILY_FACTOR_RETRY_START,
    DAILY_FACTOR_RETRY_STATUS,
    GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
    adjustment_factor_hash,
    adjustment_factor_payload,
    chunked_values,
    canonical_hash_value,
    coerce_date_value,
    coerce_datetime,
    daily_quote_hash,
    daily_quote_payload,
    empty_write_stats,
    normalize_sequence_filter,
    optional_float,
    semantic_hash,
    serialize_instrument_row,
)
from .repositories.corporate_action_evidence_repository import (
    CorporateActionEvidenceRepository,
)
from .repositories.corporate_action_quote_repository import (
    CorporateActionQuoteRepository,
)
from .repositories.daily_quote_repository import DailyQuoteRepository
from .repositories.factor_observation_repository import FactorObservationRepository
from .repositories.instrument_repository import InstrumentRepository
from .repositories.watermark_repository import WatermarkRepository


COMPAT_OPERATIONS_DELEGATE_REGISTRY: Dict[str, Dict[str, str]] = {
    "instrument_repo": {
        "replacement": "database.repositories.instrument_repository.InstrumentRepository",
        "domain": "instruments, lifecycle, delisted coverage, master metadata",
        "removal_target": "Stage 4B",
    },
    "daily_quote_repo": {
        "replacement": "database.repositories.daily_quote_repository.DailyQuoteRepository",
        "domain": "daily_quotes, CDC writes, coverage, data_updates, stats, read queries",
        "removal_target": "Stage 4B",
    },
    "calendar_repo": {
        "replacement": "database.repositories.calendar_repository.CalendarRepository",
        "domain": "trading_calendar, trading_sessions, calendar status resolution",
        "removal_target": "Stage 4B",
    },
    "corporate_action_repo": {
        "replacement": "database.repositories.corporate_action_quote_repository.CorporateActionQuoteRepository",
        "domain": "adjustment factors, canonical series, promotion, corporate action evidence & reviews",
        "removal_target": "Stage 4B",
    },
    "watermark_repo": {
        "replacement": "database.repositories.watermark_repository.WatermarkRepository",
        "domain": "operational_watermarks, change_watermark & changelog helpers",
        "removal_target": "Stage 4B",
    },
}


class DatabaseOperations:
    """Thin transitional aggregate delegating all ``quotes.db`` ops to narrow repos."""

    _OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE = (
        CorporateActionQuoteRepository._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
    )

    def __init__(self, auto_initialize=False):
        self.db = db_manager
        self.engine = None
        self.async_engine = None
        self.SessionLocal = None
        self.AsyncSessionLocal = None
        self.db_logger = db_logger
        self.config_manager = config_manager
        self._instrument_repo: Optional[InstrumentRepository] = None
        self._daily_quote_repo: Optional[DailyQuoteRepository] = None
        self._calendar_repo: Optional[CalendarRepository] = None
        self._corporate_action_repo: Optional[CorporateActionQuoteRepository] = None
        self._watermark_repo: Optional[WatermarkRepository] = None
        if auto_initialize:
            self.ensure_initialized()

    def ensure_initialized(self, *, read_only: bool = False):
        """Ensure underlying DB engines and session factories are initialized."""
        db = getattr(self, "db", db_manager)
        self.db = db
        logger = getattr(self, "db_logger", db_logger)
        if getattr(self, "SessionLocal", None) and (
            read_only or getattr(db, "_schema_initialized", True)
        ):
            return
        db.initialize(read_only=read_only)
        self.engine = db.sync_engine
        self.async_engine = db.async_engine
        self.SessionLocal = db.SessionLocal
        self.AsyncSessionLocal = db.TaskAsyncSessionLocal
        logger.info("DatabaseOperations initialized successfully")

    async def initialize(self, *, read_only: bool = False):
        """Initialize database operations asynchronously."""
        logger = getattr(self, "db_logger", db_logger)
        try:
            logger.info("Initializing DatabaseOperations...")
            self.ensure_initialized(read_only=read_only)
        except Exception as exc:
            logger.error(f"Failed to initialize DatabaseOperations: {exc}")
            raise

    def get_async_session(self):
        """Get async database session routed by ``db_workload_context``."""
        db = getattr(self, "db", db_manager)
        self.db = db
        if not db.TaskAsyncSessionLocal or not db.ApiAsyncSessionLocal:
            self.ensure_initialized()
        return db.get_async_session()

    def get_session(self):
        """Get synchronous database session."""
        if not getattr(self, "SessionLocal", None):
            self.ensure_initialized()
        return self.SessionLocal()

    def _resolve_async_session(self):
        """Resolve ``self.get_async_session`` dynamically so monkeypatches apply live."""
        return self.get_async_session()

    def _resolve_sync_session(self):
        """Resolve ``self.get_session`` dynamically so monkeypatches apply live."""
        return self.get_session()

    def _repo_init_kwargs(self) -> Dict[str, Any]:
        return {
            "db": getattr(self, "db", db_manager),
            "session_provider": self._resolve_async_session,
            "sync_session_provider": self._resolve_sync_session,
            "db_logger": getattr(self, "db_logger", db_logger),
            "config_manager": getattr(self, "config_manager", config_manager),
        }

    def _sync_repo_bindings(self, repo: Any, _seen: Optional[set[int]] = None) -> Any:
        """Keep ``db``, ``db_logger``, and ``config_manager`` aligned with live ``self``."""
        if repo is None:
            return repo
        seen = _seen if _seen is not None else set()
        if id(repo) in seen:
            return repo
        seen.add(id(repo))
        live_db = getattr(self, "db", db_manager)
        live_logger = getattr(self, "db_logger", db_logger)
        live_config = getattr(self, "config_manager", config_manager)
        if getattr(repo, "db", None) is not live_db:
            repo.db = live_db
        if getattr(repo, "db_logger", None) is not live_logger:
            repo.db_logger = live_logger
        if getattr(repo, "config_manager", None) is not live_config:
            repo.config_manager = live_config
        for attr in (
            "_lifecycle_repo",
            "_calendar_repo",
            "_watermark_repo",
            "_maintenance_ops",
            "factor_observation_repo",
            "corporate_action_evidence_repo",
            "corporate_action_review_repo",
            "canonical_factor_repo",
            "canonical_factor_promotion_repo",
        ):
            child = getattr(repo, attr, None)
            if child is not None:
                self._sync_repo_bindings(child, seen)
        return repo

    @property
    def instrument_repo(self) -> InstrumentRepository:
        """Lazy narrow repository for instrument master and lifecycle operations."""
        repo = getattr(self, "_instrument_repo", None)
        if repo is None:
            repo = InstrumentRepository(**self._repo_init_kwargs())
            self._instrument_repo = repo
        return self._sync_repo_bindings(repo)

    @property
    def calendar_repo(self) -> CalendarRepository:
        """Lazy narrow repository for trading calendar and session operations."""
        repo = getattr(self, "_calendar_repo", None)
        if repo is None:
            repo = CalendarRepository(**self._repo_init_kwargs())
            self._calendar_repo = repo
        return self._sync_repo_bindings(repo)

    @property
    def watermark_repo(self) -> WatermarkRepository:
        """Lazy narrow repository for operational watermark and changelog helpers."""
        repo = getattr(self, "_watermark_repo", None)
        if repo is None:
            repo = WatermarkRepository(**self._repo_init_kwargs())
            self._watermark_repo = repo
        return self._sync_repo_bindings(repo)

    @property
    def daily_quote_repo(self) -> DailyQuoteRepository:
        """Lazy narrow repository for daily quote, update, and stats operations."""
        repo = getattr(self, "_daily_quote_repo", None)
        if repo is None:
            repo = DailyQuoteRepository(
                **self._repo_init_kwargs(),
                calendar_repo=self.calendar_repo,
                watermark_repo=self.watermark_repo,
            )
            self._daily_quote_repo = repo
        return self._sync_repo_bindings(repo)

    @property
    def corporate_action_repo(self) -> CorporateActionQuoteRepository:
        """Lazy narrow repository for corporate action and adjustment factor ops."""
        repo = getattr(self, "_corporate_action_repo", None)
        if repo is None:
            repo = CorporateActionQuoteRepository(**self._repo_init_kwargs())
            self._corporate_action_repo = repo
        return self._sync_repo_bindings(repo)


    @staticmethod
    def _coerce_datetime(value: Any) -> Optional[datetime]:
        return coerce_datetime(value)

    @staticmethod
    def _canonical_hash_value(value: Any) -> Any:
        return canonical_hash_value(value)

    @classmethod
    def _semantic_hash(cls, values: Dict[str, Any]) -> str:
        return semantic_hash(values)

    @classmethod
    def _daily_quote_payload(cls, quote: Dict[str, Any]) -> Dict[str, Any]:
        return daily_quote_payload(quote)

    @classmethod
    def _daily_quote_hash(cls, payload: Dict[str, Any]) -> str:
        return daily_quote_hash(payload)

    @classmethod
    def _adjustment_factor_payload(cls, factor: Dict[str, Any]) -> Dict[str, Any]:
        return adjustment_factor_payload(factor)

    @classmethod
    def _adjustment_factor_hash(cls, payload: Dict[str, Any]) -> str:
        return adjustment_factor_hash(payload)

    @staticmethod
    def _optional_float(value: Any) -> Optional[float]:
        return optional_float(value)

    @staticmethod
    def _empty_write_stats() -> Dict[str, int]:
        return empty_write_stats()

    def _change_watermark_config(self) -> Dict[str, Any]:
        return self.watermark_repo._change_watermark_config()

    def _change_watermark_int_config(self, key: str, default: int) -> int:
        return self.watermark_repo._change_watermark_int_config(key, default)

    def _change_watermark_enabled_map(self, key: str, defaults: Dict[str, bool]) -> Dict[str, bool]:
        return self.watermark_repo._change_watermark_enabled_map(key, defaults)

    def _is_changelog_enabled(self, domain: str, dataset: str) -> bool:
        return self.watermark_repo._is_changelog_enabled(domain, dataset)

    @staticmethod
    def _change_log_record(*, domain: str, dataset: str, change_type: str, business_key: Dict[str, Any], instrument_id: Optional[str]=None, series_id: Optional[str]=None, observation_date: Optional[datetime]=None, period: Optional[str]=None, old_hash: Optional[str]=None, new_hash: Optional[str]=None, row_version: Optional[int]=None, source: Optional[str]=None, source_mode: Optional[str]=None, source_profile: Optional[str]=None, ingestion_run_id: Optional[str]=None, batch_id: Optional[str]=None) -> DataChangeLogDB:
        return WatermarkRepository._change_log_record(domain=domain, dataset=dataset, change_type=change_type, business_key=business_key, instrument_id=instrument_id, series_id=series_id, observation_date=observation_date, period=period, old_hash=old_hash, new_hash=new_hash, row_version=row_version, source=source, source_mode=source_mode, source_profile=source_profile, ingestion_run_id=ingestion_run_id, batch_id=batch_id)

    @staticmethod
    def _serialize_instrument_row(instrument: InstrumentDB) -> Dict[str, Any]:
        return serialize_instrument_row(instrument)

    async def get_instruments_by_exchange(self, exchange: str, is_active: bool=True) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_instruments_by_exchange(exchange, is_active)

    @staticmethod
    def _is_research_target_instrument_type(instrument_type: Optional[str]) -> bool:
        return InstrumentRepository._is_research_target_instrument_type(instrument_type)

    def get_research_target_instrument_ids_by_exchange_sync(self, exchange: str, *, is_active: bool=True) -> List[str]:
        return self.instrument_repo.get_research_target_instrument_ids_by_exchange_sync(exchange, is_active=is_active)

    async def get_research_target_instrument_ids_by_exchange(self, exchange: str, *, is_active: bool=True) -> List[str]:
        return await self.instrument_repo.get_research_target_instrument_ids_by_exchange(exchange, is_active=is_active)

    def get_research_target_instruments_by_exchange_sync(self, exchange: str, *, is_active: bool=True) -> List[Dict[str, Any]]:
        return self.instrument_repo.get_research_target_instruments_by_exchange_sync(exchange, is_active=is_active)

    async def get_research_target_instruments_by_exchange(self, exchange: str, *, is_active: bool=True) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_research_target_instruments_by_exchange(exchange, is_active=is_active)

    async def get_active_instruments(self, exchange: str=None, instrument_types: Optional[List[str]]=None, tradable_only: bool=False) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_active_instruments(exchange, instrument_types, tradable_only)

    async def get_repair_universe_instruments(self, exchange: str=None, instrument_types: Optional[List[str]]=None) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_repair_universe_instruments(exchange, instrument_types)

    @staticmethod
    def _normalize_sequence_filter(values: Optional[List[Any]]) -> List[str]:
        return normalize_sequence_filter(values)

    @staticmethod
    def _coerce_date_value(value: Any) -> Optional[date]:
        return coerce_date_value(value)

    @staticmethod
    def _chunked_values(values: List[str], size: int=800) -> List[List[str]]:
        return chunked_values(values, size)

    async def get_delisted_a_share_quote_backfill_candidates(self, *, exchanges: Optional[List[str]]=None, delisted_year_start: Optional[int]=None, delisted_year_end: Optional[int]=None, delisted_start_date: Optional[Union[str, date, datetime]]=None, delisted_end_date: Optional[Union[str, date, datetime]]=None, instrument_ids: Optional[List[str]]=None, include_already_covered: bool=False, limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_delisted_a_share_quote_backfill_candidates(exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end, delisted_start_date=delisted_start_date, delisted_end_date=delisted_end_date, instrument_ids=instrument_ids, include_already_covered=include_already_covered, limit=limit)

    async def get_delisted_a_share_quote_coverage_by_year(self, *, exchanges: Optional[List[str]]=None, delisted_year_start: Optional[int]=None, delisted_year_end: Optional[int]=None) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_delisted_a_share_quote_coverage_by_year(exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end)

    async def get_existing_data_dates(self, instrument_id: str, start_date: date, end_date: date) -> List[date]:
        return await self.daily_quote_repo.get_existing_data_dates(instrument_id, start_date, end_date)

    async def get_instruments_with_filters(self, exchange: str=None, instrument_type: str=None, industry: str=None, sector: str=None, market: str=None, status: str=None, is_active: bool=None, is_st: bool=None, trading_status: int=None, listed_after: date=None, listed_before: date=None, delisted_after: date=None, delisted_before: date=None, limit: int=100, offset: int=0, sort_by: str='symbol', sort_order: str='asc') -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_instruments_with_filters(exchange, instrument_type, industry, sector, market, status, is_active, is_st, trading_status, listed_after, listed_before, delisted_after, delisted_before, limit, offset, sort_by, sort_order)

    async def count_quotes_by_instrument(self, instrument_id: str, start_date: date=None, end_date: date=None) -> int:
        return await self.daily_quote_repo.count_quotes_by_instrument(instrument_id, start_date, end_date)

    async def get_daily_coverage(self, as_of: date, exchange: Optional[str]=None, instrument_type: str='stock') -> Dict[str, Any]:
        return await self.daily_quote_repo.get_daily_coverage(as_of, exchange, instrument_type)

    async def get_instrument_date_range(self, instrument_id: str, start_date: date=None, end_date: date=None) -> Dict[str, Any]:
        return await self.daily_quote_repo.get_instrument_date_range(instrument_id, start_date, end_date)

    async def get_daily_quotes(self, instrument_id: str=None, symbol: str=None, start_date: datetime=None, end_date: datetime=None, tradestatus: int=None, is_complete: bool=None, min_volume: int=None, include_quality: bool=True, limit: int=None, return_format: str='pandas') -> Any:
        return await self.daily_quote_repo.get_daily_quotes(instrument_id, symbol, start_date, end_date, tradestatus, is_complete, min_volume, include_quality, limit, return_format)

    async def save_instrument_list(self, instruments: List[Dict[str, Any]]) -> bool:
        return await self.instrument_repo.save_instrument_list(instruments)

    @staticmethod
    def _apply_delisted_status(record) -> None:
        return InstrumentRepository._apply_delisted_status(record)

    @staticmethod
    def _should_preserve_protected_inactive_status(existing_status: str, incoming_source: str, incoming_delisted_date) -> bool:
        return InstrumentRepository._should_preserve_protected_inactive_status(existing_status, incoming_source, incoming_delisted_date)

    async def save_instruments_batch(self, instruments: List[Dict[str, Any]]) -> bool:
        return await self.instrument_repo.save_instruments_batch(instruments)

    async def mark_instrument_delisted(self, instrument_id: str, *, delisted_date: Optional[Union[str, date, datetime]]=None, source: str='cninfo_bse_delisting', evidence: Optional[Dict[str, Any]]=None, plan_keys: Sequence[str]=(), date_correction: Optional[Dict[str, Any]]=None) -> bool:
        return await self.instrument_repo.mark_instrument_delisted(instrument_id, delisted_date=delisted_date, source=source, evidence=evidence, plan_keys=plan_keys, date_correction=date_correction)

    async def load_a_share_delisting_state(self, exchanges: Sequence[str]) -> Dict[str, Any]:
        return await self.instrument_repo.load_a_share_delisting_state(exchanges)

    async def mark_instrument_active(self, instrument_id: str, *, source: str, listed_date: Optional[Union[str, date, datetime]]=None) -> bool:
        return await self.instrument_repo.mark_instrument_active(instrument_id, source=source, listed_date=listed_date)

    async def mark_instrument_suspended(self, instrument_id: str, *, source: str, market: Optional[str]=None) -> bool:
        return await self.instrument_repo.mark_instrument_suspended(instrument_id, source=source, market=market)

    async def mark_instrument_untradable(self, instrument_id: str, *, source: str) -> bool:
        return await self.instrument_repo.mark_instrument_untradable(instrument_id, source=source)

    async def mark_index_lifecycle_state(self, instrument_id: str, *, lifecycle_state: str, source: str, effective_date: Optional[Union[str, date, datetime]]=None, last_quote_date: Optional[Union[str, date, datetime]]=None) -> bool:
        return await self.instrument_repo.mark_index_lifecycle_state(instrument_id, lifecycle_state=lifecycle_state, source=source, effective_date=effective_date, last_quote_date=last_quote_date)

    async def mark_instruments_excluded(self, instrument_ids: List[str], *, source: str='hkex_product_scope_exclusion') -> int:
        return await self.instrument_repo.mark_instruments_excluded(instrument_ids, source=source)

    async def save_instrument_master_metadata_batch(self, rows: List[Dict[str, Any]]) -> int:
        return await self.instrument_repo.save_instrument_master_metadata_batch(rows)

    async def get_instrument_master_listing_date_reviews(self, instrument_ids: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        return await self.instrument_repo.get_instrument_master_listing_date_reviews(instrument_ids)

    async def get_instrument_master_lineage_metadata(self, instrument_ids: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        if "execute_read_query" in getattr(self, "__dict__", ()):
            lifecycle_repo = self.instrument_repo._lifecycle_repo
            override = self.__dict__["execute_read_query"]
            had_override = "execute_read_query" in lifecycle_repo.__dict__
            prev_override = lifecycle_repo.__dict__.get("execute_read_query")

            async def _delegated_read(query: str, params: Optional[Dict[str, Any]] = None, *, session: Any = None):
                return await override(query, params)

            lifecycle_repo.execute_read_query = _delegated_read
            try:
                return await self.instrument_repo.get_instrument_master_lineage_metadata(instrument_ids)
            finally:
                if had_override:
                    lifecycle_repo.execute_read_query = prev_override
                else:
                    lifecycle_repo.__dict__.pop("execute_read_query", None)
        return await self.instrument_repo.get_instrument_master_lineage_metadata(instrument_ids)

    @staticmethod
    def _preserve_reviewed_lineage_metadata(existing_metadata_json: Optional[str], incoming_row: Dict[str, Any]) -> Dict[str, Any]:
        return InstrumentRepository._preserve_reviewed_lineage_metadata(existing_metadata_json, incoming_row)

    async def save_instrument_master_discrepancies(self, rows: List[Dict[str, Any]], *, exchange: str, run_id: str) -> int:
        return await self.instrument_repo.save_instrument_master_discrepancies(rows, exchange=exchange, run_id=run_id)

    async def save_index_lifecycle_evidence(self, rows: List[Dict[str, Any]]) -> int:
        return await self.instrument_repo.save_index_lifecycle_evidence(rows)

    async def get_index_lifecycle_evidence(self, *, exchanges: Optional[List[str]]=None, states: Optional[List[str]]=None) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_index_lifecycle_evidence(exchanges=exchanges, states=states)

    async def cleanup_ghost_instruments(self, grace_days: int, zombie_grace_days: int=180) -> int:
        return await self.instrument_repo.cleanup_ghost_instruments(grace_days, zombie_grace_days)

    async def get_instruments_list(self, exchange: str=None, type: str=None, is_active: bool=True, status: str=None, industry: str=None, limit: int=None, offset: int=0) -> List[Dict[str, Any]]:
        return await self.instrument_repo.get_instruments_list(exchange, type, is_active, status, industry, limit, offset)

    async def get_instrument_info(self, symbol: str=None, instrument_id: str=None) -> Optional[Dict[str, Any]]:
        return await self.instrument_repo.get_instrument_info(symbol, instrument_id)

    async def get_instrument_by_id(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        return await self.instrument_repo.get_instrument_by_id(instrument_id)

    async def get_instrument_by_symbol(self, symbol: str) -> Optional[Dict[str, Any]]:
        return await self.instrument_repo.get_instrument_by_symbol(symbol)

    async def save_daily_data(self, quotes: List[Dict[str, Any]], *, return_stats: bool=False, insert_only: bool=False, enforce_trading_calendar: Optional[bool]=None, calendar_statuses: Optional[Dict[str, Dict[date, Any]]]=None, calendar_start_date: Optional[date]=None, calendar_end_date: Optional[date]=None, default_exchange: Optional[str]=None, instrument_type: Optional[str]=None) -> Union[bool, Dict[str, int]]:
        return await self.daily_quote_repo.save_daily_data(quotes, return_stats=return_stats, insert_only=insert_only, enforce_trading_calendar=enforce_trading_calendar, calendar_statuses=calendar_statuses, calendar_start_date=calendar_start_date, calendar_end_date=calendar_end_date, default_exchange=default_exchange, instrument_type=instrument_type)

    async def save_daily_quotes(self, quotes: List[Dict[str, Any]], *, return_stats: bool=False, insert_only: bool=False, enforce_trading_calendar: Optional[bool]=None, calendar_statuses: Optional[Dict[str, Dict[date, Any]]]=None, calendar_start_date: Optional[date]=None, calendar_end_date: Optional[date]=None, default_exchange: Optional[str]=None, instrument_type: Optional[str]=None) -> Union[bool, Dict[str, int]]:
        return await self.daily_quote_repo.save_daily_quotes(quotes, return_stats=return_stats, insert_only=insert_only, enforce_trading_calendar=enforce_trading_calendar, calendar_statuses=calendar_statuses, calendar_start_date=calendar_start_date, calendar_end_date=calendar_end_date, default_exchange=default_exchange, instrument_type=instrument_type)

    async def get_daily_data(self, instrument_id: str=None, symbol: str=None, start_date: datetime=None, end_date: datetime=None, tradestatus: int=None, is_complete: bool=None, min_volume: int=None, limit: int=None, return_format: str='pandas') -> Union[pd.DataFrame, List[Dict]]:
        return await self.daily_quote_repo.get_daily_data(instrument_id, symbol, start_date, end_date, tradestatus, is_complete, min_volume, limit, return_format)

    @staticmethod
    def _serialize_change_log_row(row: DataChangeLogDB) -> Dict[str, Any]:
        return WatermarkRepository._serialize_change_log_row(row)

    async def get_change_watermark(self, *, domain: Optional[str]=None, dataset: Optional[str]=None) -> Dict[str, Any]:
        return await self.watermark_repo.get_change_watermark(domain=domain, dataset=dataset)

    async def get_data_changes(self, *, since_sequence: int=0, domain: Optional[str]=None, dataset: Optional[str]=None, instrument_id: Optional[str]=None, series_id: Optional[str]=None, start_date: Optional[datetime]=None, end_date: Optional[datetime]=None, limit: Optional[int]=None) -> Dict[str, Any]:
        return await self.watermark_repo.get_data_changes(since_sequence=since_sequence, domain=domain, dataset=dataset, instrument_id=instrument_id, series_id=series_id, start_date=start_date, end_date=end_date, limit=limit)

    async def get_change_watermark_health(self) -> Dict[str, Any]:
        return await self.watermark_repo.get_change_watermark_health()

    async def get_latest_quote_date(self, instrument_id: str) -> Optional[datetime]:
        return await self.daily_quote_repo.get_latest_quote_date(instrument_id)

    async def get_daily_quote(self, instrument_id: str, quote_date: Union[date, datetime]) -> Optional[Dict[str, Any]]:
        return await self.daily_quote_repo.get_daily_quote(instrument_id, quote_date)

    async def get_latest_stock_quote_dates_by_exchange(self, exchanges: List[str], *, listed_on_or_before: Optional[date]=None, completed_on_or_before: Optional[date]=None) -> Dict[str, date]:
        return await self.daily_quote_repo.get_latest_stock_quote_dates_by_exchange(exchanges, listed_on_or_before=listed_on_or_before, completed_on_or_before=completed_on_or_before)

    async def get_corporate_action_daily_factor_retry_instrument_ids(self, instrument_ids: Optional[List[str]]=None) -> List[str]:
        return await self.corporate_action_repo.get_corporate_action_daily_factor_retry_instrument_ids(instrument_ids)

    async def replace_corporate_action_daily_factor_retry_instruments(self, pending_instrument_ids: List[str], *, scope_instrument_ids: List[str]) -> Dict[str, int]:
        return await self.corporate_action_repo.replace_corporate_action_daily_factor_retry_instruments(pending_instrument_ids, scope_instrument_ids=scope_instrument_ids)

    async def save_trading_calendar(self, calendar_data: List[Dict[str, Any]]) -> bool:
        return await self.calendar_repo.save_trading_calendar(calendar_data)

    async def save_trading_calendar_evidence(self, exchange: str, calendar_data: List[Dict[str, Any]], *, complete_contract: Optional[Any]=None) -> Dict[str, int]:
        return await self.calendar_repo.save_trading_calendar_evidence(exchange, calendar_data, complete_contract=complete_contract)

    async def resolve_trading_calendar_statuses(self, exchange: str, dates: Iterable[date], *, legacy_provenance_verifier: Optional[Any]=None) -> Dict[date, Any]:
        return await self.calendar_repo.resolve_trading_calendar_statuses(exchange, dates, legacy_provenance_verifier=legacy_provenance_verifier)

    async def get_trading_days(self, exchange: str=None, start_date: Union[str, date]=None, end_date: Union[str, date]=None, is_trading_day: bool=None) -> List[date]:
        return await self.calendar_repo.get_trading_days(exchange, start_date, end_date, is_trading_day)

    async def get_next_trading_day(self, exchange: str, check_date: Union[str, date]) -> Optional[date]:
        return await self.calendar_repo.get_next_trading_day(exchange, check_date)

    async def get_previous_trading_day(self, exchange: str, check_date: Union[str, date]) -> Optional[date]:
        return await self.calendar_repo.get_previous_trading_day(exchange, check_date)

    async def is_trading_day(self, exchange: str, check_date: Union[str, date]) -> bool:
        return await self.calendar_repo.is_trading_day(exchange, check_date)

    async def create_data_update(self, update_info: Dict[str, Any]) -> str:
        return await self.daily_quote_repo.create_data_update(update_info)

    async def update_data_update_progress(self, batch_id: str, progress: float, status: str=None) -> bool:
        return await self.daily_quote_repo.update_data_update_progress(batch_id, progress, status)

    async def get_data_updates(self, batch_id: str=None, status: str=None, limit: int=None) -> List[Dict[str, Any]]:
        return await self.daily_quote_repo.get_data_updates(batch_id, status, limit)

    async def get_database_statistics(self, fast_mode: bool=False) -> Dict[str, Any]:
        return await self.daily_quote_repo.get_database_statistics(fast_mode)

    async def get_stats_supplement(self) -> Dict[str, Any]:
        return await self.daily_quote_repo.get_stats_supplement()

    async def optimize_database(self) -> bool:
        return await self.daily_quote_repo.optimize_database()

    async def assess_data_quality(self, instrument_id: str, start_date: date, end_date: date) -> float:
        return await self.daily_quote_repo.assess_data_quality(instrument_id, start_date, end_date)

    async def execute_read_query(self, query: str, params: Dict[str, Any]=None) -> List[Dict[str, Any]]:
        return await self.daily_quote_repo.execute_read_query(query, params)

    async def execute_query(self, query: str, params: Dict[str, Any]=None) -> bool:
        return await self.daily_quote_repo.execute_query(query, params)

    async def validate_data_integrity(self) -> Dict[str, Any]:
        return await self.daily_quote_repo.validate_data_integrity()

    async def backup_database(self, backup_path: str=None) -> bool:
        return await self.daily_quote_repo.backup_database(backup_path)

    async def get_existing_data_dates_by_exchange(self, exchange: str, start_date: date, end_date: date) -> set:
        return await self.daily_quote_repo.get_existing_data_dates_by_exchange(exchange, start_date, end_date)

    async def get_trading_calendar_records_strict(self, exchange: str, start_date: date, end_date: date) -> List[Dict[str, Any]]:
        return await self.calendar_repo.get_trading_calendar_records_strict(exchange, start_date, end_date)

    async def get_trading_calendar_records(self, exchange: str, start_date: date, end_date: date) -> List[Dict[str, Any]]:
        return await self.calendar_repo.get_trading_calendar_records(exchange, start_date, end_date)

    async def get_latest_calendar_record(self, exchange: str) -> Optional[Dict[str, Any]]:
        return await self.calendar_repo.get_latest_calendar_record(exchange)

    async def get_calendar_statistics(self, exchange: str) -> Dict[str, Any]:
        return await self.calendar_repo.get_calendar_statistics(exchange)

    async def save_adjustment_factors(self, factors: List[Dict[str, Any]], *, return_stats: bool=False) -> Union[int, Dict[str, int]]:
        return await self.corporate_action_repo.save_adjustment_factors(factors, return_stats=return_stats)

    async def get_adjustment_factors(self, instrument_id: str, start_date: Optional[datetime]=None, end_date: Optional[datetime]=None) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factors(instrument_id, start_date, end_date)

    async def get_latest_cumulative_factor(self, instrument_id: str) -> float:
        return await self.corporate_action_repo.get_latest_cumulative_factor(instrument_id)

    async def save_adjustment_factor_observations(self, observations: List[Dict[str, Any]], *, ingestion_run_id: Optional[str]=None) -> Dict[str, int]:
        return await self.corporate_action_repo.save_adjustment_factor_observations(observations, ingestion_run_id=ingestion_run_id)

    async def save_adjustment_factor_provider_snapshot(self, observations: List[Dict[str, Any]], *, instrument_id: str, source: str, source_profile: str, status_source: str, series_version: str, coverage_status: str, start_date: Union[str, date, datetime], end_date: Union[str, date, datetime], ingestion_run_id: str) -> Dict[str, int]:
        return await self.corporate_action_repo.save_adjustment_factor_provider_snapshot(observations, instrument_id=instrument_id, source=source, source_profile=source_profile, status_source=status_source, series_version=series_version, coverage_status=coverage_status, start_date=start_date, end_date=end_date, ingestion_run_id=ingestion_run_id)

    async def replace_adjustment_factor_observations(self, observations: List[Dict[str, Any]], *, instrument_ids: List[str], source: str, source_profile: str, cleanup_source_event_keys: Optional[List[str]]=None, additional_keys: Optional[List[tuple[str, date]]]=None, ingestion_run_id: Optional[str]=None) -> Dict[str, int]:
        return await self.corporate_action_repo.replace_adjustment_factor_observations(observations, instrument_ids=instrument_ids, source=source, source_profile=source_profile, cleanup_source_event_keys=cleanup_source_event_keys, additional_keys=additional_keys, ingestion_run_id=ingestion_run_id)

    @staticmethod
    def _corporate_action_observation_values(row: Dict[str, Any], *, ingestion_run_id: Optional[str]) -> Dict[str, Any]:
        return FactorObservationRepository._corporate_action_observation_values(row, ingestion_run_id=ingestion_run_id)

    async def save_corporate_action_observations(self, observations: List[Dict[str, Any]], *, ingestion_run_id: Optional[str]=None, include_event_keys: bool=False) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_observations(observations, ingestion_run_id=ingestion_run_id, include_event_keys=include_event_keys)

    @staticmethod
    def _corporate_action_row_in_requested_range(row: CorporateActionObservationDB, start_date: date, end_date: date) -> bool:
        return FactorObservationRepository._corporate_action_row_in_requested_range(row, start_date, end_date)

    async def reconcile_corporate_action_observation_snapshot(self, *, instrument_id: str, source: str, source_profile: str, requested_start_date: Union[str, date, datetime], requested_end_date: Union[str, date, datetime], seen_event_keys: List[str], ingestion_run_id: Optional[str]) -> int:
        return await self.corporate_action_repo.reconcile_corporate_action_observation_snapshot(instrument_id=instrument_id, source=source, source_profile=source_profile, requested_start_date=requested_start_date, requested_end_date=requested_end_date, seen_event_keys=seen_event_keys, ingestion_run_id=ingestion_run_id)

    async def upsert_corporate_action_instrument_status(self, row: Dict[str, Any]) -> None:
        return await self.corporate_action_repo.upsert_corporate_action_instrument_status(row)

    async def get_corporate_action_observations(self, *, instrument_id: Optional[str]=None, source_event_key: Optional[str]=None, source: Optional[str]=None, source_profile: Optional[str]=None, action_type: Optional[str]=None, quality_status: Optional[str]=None, include_inactive: bool=False, start_date: Optional[date]=None, end_date: Optional[date]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_observations(instrument_id=instrument_id, source_event_key=source_event_key, source=source, source_profile=source_profile, action_type=action_type, quality_status=quality_status, include_inactive=include_inactive, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def get_corporate_action_instrument_status_page(self, *, instrument_id: Optional[str]=None, source_profile: Optional[str]=None, coverage_status: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_instrument_status_page(instrument_id=instrument_id, source_profile=source_profile, coverage_status=coverage_status, limit=limit, offset=offset)

    async def save_corporate_action_effective_date_evidence(self, evidence_rows: List[Dict[str, Any]], *, ingestion_run_id: Optional[str]=None) -> Dict[str, int]:
        return await self.corporate_action_repo.save_corporate_action_effective_date_evidence(evidence_rows, ingestion_run_id=ingestion_run_id)

    async def save_corporate_action_document_bundle(self, artifact: Dict[str, Any], pages: List[Dict[str, Any]]) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_document_bundle(artifact, pages)

    async def get_corporate_action_document_bundle(self, *, announcement_id: Optional[str]=None, content_hash: Optional[str]=None, source_event_key: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_document_bundle(announcement_id=announcement_id, content_hash=content_hash, source_event_key=source_event_key, limit=limit, offset=offset)

    async def save_corporate_action_llm_analysis(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_llm_analysis(row)

    async def get_corporate_action_llm_analyses(self, *, instrument_id: Optional[str]=None, source_event_key: Optional[str]=None, validation_status: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_llm_analyses(instrument_id=instrument_id, source_event_key=source_event_key, validation_status=validation_status, limit=limit, offset=offset)

    async def get_corporate_action_review_queue(self, *, instrument_id: Optional[str]=None, validation_status: Optional[str]=None, review_tier: Optional[str]=None, failed_gate: Optional[str]=None, gate_signature: Optional[str]=None, source_profile: Optional[str]=None, action_type: Optional[str]=None, event_type: Optional[str]=None, reviewed_state: Optional[str]=None, include_machine_rework: bool=False, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_review_queue(instrument_id=instrument_id, validation_status=validation_status, review_tier=review_tier, failed_gate=failed_gate, gate_signature=gate_signature, source_profile=source_profile, action_type=action_type, event_type=event_type, reviewed_state=reviewed_state, include_machine_rework=include_machine_rework, limit=limit, offset=offset)

    async def save_corporate_action_resolution_review(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_resolution_review(row)

    async def get_corporate_action_resolution_reviews(self, *, source_event_key: Optional[str]=None, decision: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_resolution_reviews(source_event_key=source_event_key, decision=decision, limit=limit, offset=offset)

    async def save_corporate_action_resolved_terms(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_resolved_terms(row)

    async def save_corporate_action_review_bundle(self, *, review_row: Dict[str, Any], terms_row: Optional[Dict[str, Any]]=None, evidence_row: Optional[Dict[str, Any]]=None, ingestion_run_id: Optional[str]=None, reject_if_prior_event_review: bool=False) -> Dict[str, Any]:
        return await self.corporate_action_repo.save_corporate_action_review_bundle(review_row=review_row, terms_row=terms_row, evidence_row=evidence_row, ingestion_run_id=ingestion_run_id, reject_if_prior_event_review=reject_if_prior_event_review)

    async def get_corporate_action_resolved_terms(self, source_event_keys: List[str]) -> Dict[str, Dict[str, Any]]:
        return await self.corporate_action_repo.get_corporate_action_resolved_terms(source_event_keys)

    @staticmethod
    def _resolved_terms_payload(row: CorporateActionResolvedTermsDB) -> Dict[str, Any]:
        return CorporateActionEvidenceRepository._resolved_terms_payload(row)

    async def get_corporate_action_resolved_terms_page(self, *, instrument_id: Optional[str]=None, source_event_key: Optional[str]=None, active_only: bool=True, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_resolved_terms_page(instrument_id=instrument_id, source_event_key=source_event_key, active_only=active_only, limit=limit, offset=offset)

    async def upsert_corporate_action_resolution_states(self, rows: List[Dict[str, Any]], *, ingestion_run_id: Optional[str]=None) -> Dict[str, int]:
        return await self.corporate_action_repo.upsert_corporate_action_resolution_states(rows, ingestion_run_id=ingestion_run_id)

    async def get_corporate_action_resolution_states(self, *, instrument_id: Optional[str]=None, source_event_key: Optional[str]=None, resolution_state: Optional[str]=None, is_terminal: Optional[bool]=None, factor_blocking: Optional[bool]=None, next_action: Optional[str]=None, current_only: bool=True, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_resolution_states(instrument_id=instrument_id, source_event_key=source_event_key, resolution_state=resolution_state, is_terminal=is_terminal, factor_blocking=factor_blocking, next_action=next_action, current_only=current_only, limit=limit, offset=offset)

    async def get_corporate_action_effective_date_evidence(self, *, instrument_id: Optional[str]=None, source_event_key: Optional[str]=None, source_profile: Optional[str]=None, evidence_source: Optional[str]=None, resolution_status: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_corporate_action_effective_date_evidence(instrument_id=instrument_id, source_event_key=source_event_key, source_profile=source_profile, evidence_source=evidence_source, resolution_status=resolution_status, limit=limit, offset=offset)

    async def get_resolved_corporate_action_effective_dates(self, source_event_keys: List[str], *, _session: Any=None) -> Dict[str, Dict[str, Any]]:
        return await self.corporate_action_repo.get_resolved_corporate_action_effective_dates(source_event_keys, _session=_session)

    async def reset_cninfo_corporate_action_resolution_data(self, *, start_date: date, end_date: date, exchanges: List[str], instrument_ids: Optional[List[str]]=None, source_event_keys: Optional[List[str]]=None, include_unanchored: bool=False, dry_run: bool=True) -> Dict[str, Any]:
        return await self.corporate_action_repo.reset_cninfo_corporate_action_resolution_data(start_date=start_date, end_date=end_date, exchanges=exchanges, instrument_ids=instrument_ids, source_event_keys=source_event_keys, include_unanchored=include_unanchored, dry_run=dry_run)

    async def get_adjustment_factor_observations(self, *, instrument_id: Optional[str]=None, source: Optional[str]=None, source_profile: Optional[str]=None, start_date: Optional[date]=None, end_date: Optional[date]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_adjustment_factor_observations(instrument_id=instrument_id, source=source, source_profile=source_profile, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def list_adjustment_factor_observations(self, *, instrument_ids: Optional[List[str]]=None, sources: Optional[List[str]]=None, source_profiles: Optional[List[str]]=None, start_date: Optional[date]=None, end_date: Optional[date]=None) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.list_adjustment_factor_observations(instrument_ids=instrument_ids, sources=sources, source_profiles=source_profiles, start_date=start_date, end_date=end_date)

    async def get_quote_evidence_for_event_dates(self, event_dates: List[tuple[str, date]], *, effective_end_date: Optional[date]=None, effective_end_dates_by_instrument: Optional[Mapping[str, date]]=None, align_to_next_observed_trade: bool=False) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.get_quote_evidence_for_event_dates(event_dates, effective_end_date=effective_end_date, effective_end_dates_by_instrument=effective_end_dates_by_instrument, align_to_next_observed_trade=align_to_next_observed_trade)

    async def replace_canonical_adjustment_factors(self, rows: List[Dict[str, Any]], *, series_version: str, instrument_ids: Optional[List[str]]=None) -> int:
        return await self.corporate_action_repo.replace_canonical_adjustment_factors(rows, series_version=series_version, instrument_ids=instrument_ids)

    @staticmethod
    async def _load_cninfo_reference_price_keys(session: Any, rows: List[Any]) -> Dict[tuple[str, date, str], Optional[float]]:
        return await CorporateActionQuoteRepository._load_cninfo_reference_price_keys(session, rows)

    @staticmethod
    def _is_cninfo_reference_price_row(row: Any, ref_price_factors: Dict[tuple[str, date, str], Optional[float]]) -> bool:
        return CorporateActionQuoteRepository._is_cninfo_reference_price_row(row, ref_price_factors)

    async def get_canonical_adjustment_factors(self, instrument_id: str, series_version: str, start_date: Optional[datetime]=None, end_date: Optional[datetime]=None) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.get_canonical_adjustment_factors(instrument_id, series_version, start_date, end_date)

    async def get_canonical_adjustment_factor_page(self, *, series_version: str, instrument_id: Optional[str]=None, start_date: Optional[date]=None, end_date: Optional[date]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_canonical_adjustment_factor_page(series_version=series_version, instrument_id=instrument_id, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def upsert_adjustment_factor_series_status(self, series_version: str, report: Dict[str, Any]) -> None:
        return await self.corporate_action_repo.upsert_adjustment_factor_series_status(series_version, report)

    @staticmethod
    def _adjustment_factor_decision_payload(series_version: str, decision: Mapping[str, Any]) -> Dict[str, Any]:
        return CanonicalFactorRepository._adjustment_factor_decision_payload(series_version, decision)

    async def _replace_adjustment_factor_decisions_in_session(self, session: Any, *, series_version: str, decisions: Sequence[Mapping[str, Any]], instrument_ids: Optional[Sequence[str]]=None) -> int:
        return await self.corporate_action_repo.canonical_factor_repo._replace_adjustment_factor_decisions_in_session(session, series_version=series_version, decisions=decisions, instrument_ids=instrument_ids)

    async def replace_adjustment_factor_decisions(self, decisions: Sequence[Mapping[str, Any]], *, series_version: str, instrument_ids: Optional[Sequence[str]]=None) -> int:
        return await self.corporate_action_repo.replace_adjustment_factor_decisions(decisions, series_version=series_version, instrument_ids=instrument_ids)

    def _adjustment_factor_series_status_values(self, report: Dict[str, Any]) -> Dict[str, Any]:
        return self.corporate_action_repo.canonical_factor_repo._adjustment_factor_series_status_values(report)

    async def get_adjustment_factor_series_status(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factor_series_status(series_version)

    async def get_adjustment_factor_series_status_light(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factor_series_status_light(series_version)

    async def get_adjustment_factor_series_quality(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factor_series_quality(series_version)

    async def list_adjustment_factor_series_versions(self) -> List[str]:
        return await self.corporate_action_repo.list_adjustment_factor_series_versions()

    async def upsert_operational_watermark(self, *, watermark_name: str, status: str, attempted_through: Union[date, datetime, str], metadata: Optional[Mapping[str, Any]]=None) -> Dict[str, Any]:
        return await self.watermark_repo.upsert_operational_watermark(watermark_name=watermark_name, status=status, attempted_through=attempted_through, metadata=metadata)

    async def get_operational_watermark(self, watermark_name: str) -> Optional[Dict[str, Any]]:
        return await self.watermark_repo.get_operational_watermark(watermark_name)

    @staticmethod
    def _adjustment_factor_decision_dict(row: AdjustmentFactorDecisionDB) -> Dict[str, Any]:
        return CanonicalFactorRepository._adjustment_factor_decision_dict(row)

    async def get_adjustment_factor_decisions(self, *, series_version: str, instrument_id: str) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factor_decisions(series_version=series_version, instrument_id=instrument_id)

    async def get_adjustment_factor_decision_page(self, *, series_version: str, instrument_id: Optional[str]=None, confidence: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_adjustment_factor_decision_page(series_version=series_version, instrument_id=instrument_id, confidence=confidence, limit=limit, offset=offset)

    async def migrate_adjustment_factor_series_decisions(self, *, series_versions: Sequence[str], dry_run: bool=True, confirm: bool=False) -> Dict[str, Any]:
        return await self.corporate_action_repo.migrate_adjustment_factor_series_decisions(series_versions=series_versions, dry_run=dry_run, confirm=confirm)

    async def _canonical_factor_fingerprint_in_session(self, session: Any, *, series_version: str) -> Dict[str, Any]:
        return await self.corporate_action_repo.canonical_factor_promotion_repo._canonical_factor_fingerprint_in_session(session, series_version=series_version)

    async def _refresh_adjustment_factor_series_summary_in_session(self, session: Any, *, series_row: AdjustmentFactorSeriesStatusDB, decision_rows: Optional[Sequence[Mapping[str, Any]]]=None, apply: bool) -> Dict[str, Any]:
        return await self.corporate_action_repo.canonical_factor_promotion_repo._refresh_adjustment_factor_series_summary_in_session(session, series_row=series_row, decision_rows=decision_rows, apply=apply)

    async def refresh_adjustment_factor_series_summaries(self, *, series_versions: Sequence[str], dry_run: bool=True, confirm: bool=False) -> Dict[str, Any]:
        return await self.corporate_action_repo.refresh_adjustment_factor_series_summaries(series_versions=series_versions, dry_run=dry_run, confirm=confirm)

    async def maintain_adjustment_factor_operational_storage(self, *, active_series_version: str, protected_series_versions: Optional[Sequence[str]]=None, keep_recent_staging: int=2, keep_recent_benchmarks: int=5, endpoint_status_retention_days: int=90, dry_run: bool=True, confirm: bool=False) -> Dict[str, Any]:
        return await self.corporate_action_repo.maintain_adjustment_factor_operational_storage(active_series_version=active_series_version, protected_series_versions=protected_series_versions, keep_recent_staging=keep_recent_staging, keep_recent_benchmarks=keep_recent_benchmarks, endpoint_status_retention_days=endpoint_status_retention_days, dry_run=dry_run, confirm=confirm)

    async def replace_adjustment_factor_instrument_statuses(self, rows: List[Dict[str, Any]], *, series_version: str, instrument_ids: Optional[List[str]]=None) -> int:
        return await self.corporate_action_repo.replace_adjustment_factor_instrument_statuses(rows, series_version=series_version, instrument_ids=instrument_ids)

    async def get_adjustment_factor_instrument_status(self, instrument_id: str, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.corporate_action_repo.get_adjustment_factor_instrument_status(instrument_id, series_version)

    async def list_adjustment_factor_instrument_statuses(self, *, series_version: str, instrument_ids: Optional[List[str]]=None) -> List[Dict[str, Any]]:
        return await self.corporate_action_repo.list_adjustment_factor_instrument_statuses(series_version=series_version, instrument_ids=instrument_ids)

    @staticmethod
    def _canonical_candidate_validation_errors(*, staging_series_version: str, target_series_version: str, persisted_status: str, report: Mapping[str, Any], canonical_row_count: int, canonical_instrument_ids: set[str], status_rows: Sequence[Mapping[str, Any]], decision_count: int, decision_instrument_ids: Optional[set[str]]=None, require_full_market: bool) -> List[str]:
        return CanonicalFactorPromotionRepository._canonical_candidate_validation_errors(staging_series_version=staging_series_version, target_series_version=target_series_version, persisted_status=persisted_status, report=report, canonical_row_count=canonical_row_count, canonical_instrument_ids=canonical_instrument_ids, status_rows=status_rows, decision_count=decision_count, decision_instrument_ids=decision_instrument_ids, require_full_market=require_full_market)

    async def _inspect_canonical_candidate_in_session(self, session: Any, *, staging_series_version: str, target_series_version: str, require_full_market: bool) -> Dict[str, Any]:
        return await self.corporate_action_repo.canonical_factor_promotion_repo._inspect_canonical_candidate_in_session(session, staging_series_version=staging_series_version, target_series_version=target_series_version, require_full_market=require_full_market)

    async def inspect_canonical_adjustment_factor_candidate(self, *, staging_series_version: str, target_series_version: str, require_full_market: bool=True) -> Dict[str, Any]:
        return await self.corporate_action_repo.inspect_canonical_adjustment_factor_candidate(staging_series_version=staging_series_version, target_series_version=target_series_version, require_full_market=require_full_market)

    async def promote_canonical_adjustment_factor_series(self, *, staging_series_version: str, target_series_version: str, report: Optional[Dict[str, Any]]=None) -> Dict[str, int]:
        return await self.corporate_action_repo.promote_canonical_adjustment_factor_series(staging_series_version=staging_series_version, target_series_version=target_series_version, report=report)

    async def merge_canonical_adjustment_factor_subset(self, *, staging_series_version: str, target_series_version: str, expected_instrument_ids: Sequence[str]) -> Dict[str, int]:
        return await self.corporate_action_repo.merge_canonical_adjustment_factor_subset(staging_series_version=staging_series_version, target_series_version=target_series_version, expected_instrument_ids=expected_instrument_ids)

    async def prepare_legacy_factor_appends(self, factors: List[Dict[str, Any]]) -> tuple[List[Dict[str, Any]], Dict[str, int]]:
        return await self.corporate_action_repo.prepare_legacy_factor_appends(factors)

    async def get_xdxr_pre_close_overrides(self, instrument_id: str, event_dates: List[Union[datetime, date, str]]) -> Dict[date, float]:
        return await self.corporate_action_repo.get_xdxr_pre_close_overrides(instrument_id, event_dates)

    @staticmethod
    def _resolve_xdxr_pre_close_candidate(suspended_pre_close: Any, prior_trading_close: Any) -> float:
        return CorporateActionQuoteRepository._resolve_xdxr_pre_close_candidate(suspended_pre_close, prior_trading_close)

    async def get_tdx_audit_factors(self, instrument_id: Optional[str]=None, start_date: Optional[Union[datetime, date]]=None, end_date: Optional[Union[datetime, date]]=None, validation_result: Optional[str]=None, limit: int=100, offset: int=0) -> Dict[str, Any]:
        return await self.corporate_action_repo.get_tdx_audit_factors(instrument_id, start_date, end_date, validation_result, limit, offset)

    async def save_tdx_audit_factors(self, factors: list[dict[str, Any]], *, preserve_computed_fields: bool=False) -> int:
        return await self.corporate_action_repo.save_tdx_audit_factors(factors, preserve_computed_fields=preserve_computed_fields)


database_operations = DatabaseOperations(auto_initialize=False)
