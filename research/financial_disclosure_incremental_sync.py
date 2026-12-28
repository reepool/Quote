"""
Financial statement maintenance driven by CNInfo disclosure announcements.
"""

from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Mapping, Optional, Sequence, Tuple

from research.announcements import (
    AnnouncementAcquisitionService,
    AnnouncementRouteConfig,
    AnnouncementQuery,
    AnnouncementRecord,
    AnnouncementScope,
    ProviderCursor,
    build_announcement_key,
    load_announcement_acquisition_config,
)
from research.financial_disclosure_events import (
    ACCEPTED_FINANCIAL_DISCLOSURE_CLASSIFICATIONS,
    FINANCIAL_DISCLOSURE_GAP_CLASSIFICATION,
    FINANCIAL_PERIODIC_REPORT_CLASSIFICATION,
    PENDING_DELISTING_RISK_CLASSIFICATION,
    FinancialDisclosureEvent,
    build_financial_disclosure_events,
    build_financial_symbol_index,
    financial_disclosure_anomaly_filter,
    financial_disclosure_event_filter,
    infer_report_periods_from_title,
    is_financial_disclosure_like_title,
    is_non_primary_financial_announcement_title,
)
from research.financial_pit_dirty import DisclosurePitDirty, Pair
from research.financial_pit_panel import FinancialPitPanelStore
from research.financial_source_fact_reconciliation import (
    merge_reconciliation_summaries,
)
from research.financial_source_field_mapping import MAPPING_VERSION
from research.financial_statement_maintenance_repair import (
    FinancialMaintenanceRepairRouter,
    FinancialMaintenanceRepairTarget,
)
from research.financial_statement_profile import resolve_financial_statement_profile
from research.financial_statements_sync import build_financial_report_periods
from research.providers.cninfo_http import (
    begin_cninfo_access_observation,
    snapshot_cninfo_access_runtime,
)
from research.providers.registry import OfficialAnnouncementProviderRegistry
from research.storage import ResearchStorageManager
from scripts.dev_validation.audit_financial_numeric_fact_coverage import (
    DEFAULT_REQUIRED_CANONICAL_FACTS,
)
from utils import dm_logger
from utils import worker_context
from utils.config_manager import ResearchConfig, config_manager
from utils.date_utils import get_shanghai_time


MAPPING_POLICY_GAP_REASONS = {"mapping_catalog_empty", "outside_approved_local_core"}
ACCEPTED_LIFECYCLE_GAP_CLASSIFICATIONS = frozenset(
    {
        "pre_listing_period",
        "post_delisting_or_no_disclosure",
    }
)
ACCEPTED_MAINTENANCE_GAP_CLASSIFICATIONS = (
    ACCEPTED_FINANCIAL_DISCLOSURE_CLASSIFICATIONS
    | ACCEPTED_LIFECYCLE_GAP_CLASSIFICATIONS
)
DISCLOSURE_RISK_SELECTION_REASONS = frozenset(
    {
        "pending_delisting_risk",
        "periodic_report_delayed",
        "periodic_report_related_trading_risk",
    }
)
PERIODIC_REPORT_ANNOUNCEMENT_CATEGORY = "periodic_report"
PERIODIC_REPORT_ANOMALY_CATEGORY = "periodic_report_anomaly"
DISCLOSURE_ANOMALY_SEARCH_KEYS = ("披露", "定期报告")
_BSE_PERIODIC_ANNOUNCEMENT_ENDPOINT = (
    "https://www.bse.cn/disclosureInfoController/companyAnnouncement.do"
)
DEFAULT_STALE_RUNNING_TIMEOUT_SECONDS = 6 * 60 * 60
DEFAULT_MAX_CANDIDATES = 0  # 0 = unlimited; finish every selected candidate in the same run
DEFAULT_MAX_PAGES_PER_MARKET = 0  # 0 = no page cap; stop at watermark/last page/reported total
# Progress-report cadence for reconciliation scans. Cancellation also yields
# after each readiness read; a row count alone cannot bound slow synchronous I/O.
DEFAULT_CHECKPOINT_EVERY_CANDIDATES = 200
# Lower end of the proposed 25–50 range; not an optimized production size.
_PIT_DISCLOSURE_BATCH_SIZE = 25
STALE_FINANCIAL_JOB_NAMES = (
    "financial_disclosure_incremental_sync",
    "financial_disclosure_reconciliation_sync",
    "financial_statements_shadow_sync",
)
STALE_LOCAL_GAP_STATE_STATUSES = (
    "blocking_gap",
    "mapping_policy_gap",
    "source_missing",
)


@dataclass
class FinancialDisclosureMaintenanceCandidate:
    instrument_id: str
    symbol: str
    exchange: str
    report_period: str
    profile: str
    reasons: List[str] = field(default_factory=list)
    events: List[FinancialDisclosureEvent] = field(default_factory=list)
    lifecycle_classification: Optional[str] = None
    listed_date: Optional[str] = None

    @property
    def key(self) -> Tuple[str, str]:
        return (self.instrument_id, self.report_period)

    def has_post_listing_formal_periodic_announcement(self) -> bool:
        listed_at = FinancialDisclosureIncrementalSyncService._parse_date_text(
            self.listed_date
        )
        if listed_at is None:
            return False
        for event in self.events:
            if event.report_period != self.report_period:
                continue
            if not _event_is_formal_periodic_report(event):
                continue
            announced_at = FinancialDisclosureIncrementalSyncService._parse_date_text(
                event.announcement_time
            )
            if announced_at is None:
                continue
            if announced_at.date() >= listed_at.date():
                return True
        return False

    @property
    def classification(self) -> str:
        if (
            self.lifecycle_classification == "pre_listing_period"
            and self.has_post_listing_formal_periodic_announcement()
        ):
            pass
        elif self.lifecycle_classification:
            return self.lifecycle_classification
        if any(
            event.classification == PENDING_DELISTING_RISK_CLASSIFICATION
            or "pending_delisting_risk" in event.reasons
            for event in self.events
        ):
            return PENDING_DELISTING_RISK_CLASSIFICATION
        if any(
            event.classification == FINANCIAL_DISCLOSURE_GAP_CLASSIFICATION
            or "periodic_report_delayed" in event.reasons
            for event in self.events
        ):
            return FINANCIAL_DISCLOSURE_GAP_CLASSIFICATION
        return FINANCIAL_PERIODIC_REPORT_CLASSIFICATION


FORMAL_PERIODIC_EVENT_REASONS = frozenset(
    {"periodic_report", "periodic_report_correction"}
)


def _event_is_formal_periodic_report(event: FinancialDisclosureEvent) -> bool:
    title = str(event.title or "")
    if title and is_non_primary_financial_announcement_title(title):
        return False
    reasons = {str(item) for item in event.reasons or []}
    if reasons & FORMAL_PERIODIC_EVENT_REASONS:
        return True
    if "periodic_report_delayed" in reasons or "pending_delisting_risk" in reasons:
        return False
    return bool(title) and bool(infer_report_periods_from_title(title)) and (
        "半年度报告" in title
        or "半年报" in title
        or "年度报告" in title
        or "年报" in title
        or "季度报告" in title
    )


@dataclass
class _DisclosurePitRun:
    dirty: DisclosurePitDirty
    batch_size: int = 1
    pending: Dict[Pair, int] = field(default_factory=dict)
    store: Optional[FinancialPitPanelStore] = None


class FinancialDisclosureIncrementalSyncService:
    """Run targeted Financial L1 maintenance from CNInfo disclosure events."""

    purpose_key = "financial_disclosure_incremental_sync"

    def __init__(
        self,
        *,
        db_ops: Any,
        storage: ResearchStorageManager,
        research_config: Optional[ResearchConfig] = None,
        announcement_service: Optional[AnnouncementAcquisitionService] = None,
        repair_router: Optional[FinancialMaintenanceRepairRouter] = None,
    ) -> None:
        self.db_ops = db_ops
        self.storage = storage
        self.research_config = research_config or config_manager.get_research_config()
        self.announcement_service = (
            announcement_service or self._build_announcement_service()
        )
        self.repair_router = repair_router or FinancialMaintenanceRepairRouter(
            storage=storage,
            research_config=self.research_config,
        )
        self._last_repair_source_summary: Dict[str, Any] = {}
        self._last_candidate_source_summary: Dict[str, int] = {}
        self._last_candidate_unlimited_count: int = 0
        self._last_candidate_limit: int = 0
        self._last_expired_pending_count: int = 0
        self._pit_run: ContextVar[Optional[_DisclosurePitRun]] = ContextVar(
            "disclosure_pit_run", default=None,
        )

    async def sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        overlap_days: Optional[int] = None,
        page_size: Optional[int] = None,
        max_pages_per_market: Optional[int] = None,
        max_candidates: Optional[int] = None,
        pending_recheck_days: Optional[int] = None,
        target_instrument_ids: Optional[List[str]] = None,
        target_symbols: Optional[List[str]] = None,
        announcement_search_key: Optional[str] = None,
        report_periods: Optional[List[str]] = None,
        period_window: str = "latest",
        rolling_quarters: int = 10,
        baseline_report_period: str = "2024Q1",
        latest_report_period: Optional[str] = None,
        db_path: Optional[str] = None,
        request_interval_seconds: float = 0.2,
        request_timeout_seconds: float = 20.0,
        dry_run: bool = False,
        reconciliation: bool = False,
    ) -> Dict[str, Any]:
        started_at = time.monotonic()
        begin_cninfo_access_observation()
        module_cfg = self.research_config.modules.get("financial_statements", {})
        maintenance_cfg = module_cfg.get("disclosure_incremental_sync", {})
        target_exchanges = exchanges or list(self.research_config.markets)
        lookback = int(maintenance_cfg.get("lookback_days", 14) if lookback_days is None else lookback_days)
        overlap = int(maintenance_cfg.get("overlap_days", 3) if overlap_days is None else overlap_days)
        scan_page_size = int(maintenance_cfg.get("page_size", 30) if page_size is None else page_size)
        max_pages = int(
            maintenance_cfg.get("max_pages_per_market", DEFAULT_MAX_PAGES_PER_MARKET)
            if max_pages_per_market is None
            else max_pages_per_market
        )
        candidate_limit = int(
            maintenance_cfg.get("max_candidates", DEFAULT_MAX_CANDIDATES)
            if max_candidates is None
            else max_candidates
        )
        recheck_days = int(
            maintenance_cfg.get("pending_recheck_days", 7)
            if pending_recheck_days is None
            else pending_recheck_days
        )
        required_facts = list(
            module_cfg.get("readiness", {}).get(
                "required_core_facts",
                DEFAULT_REQUIRED_CANONICAL_FACTS,
            )
        )
        target_periods = self._resolve_report_periods(
            report_periods=report_periods,
            period_window=period_window,
            rolling_quarters=rolling_quarters,
            baseline_report_period=baseline_report_period,
            latest_report_period=latest_report_period,
        )
        financial_db_path = Path(
            db_path
            or getattr(self.research_config.storage, "financials_db_path", None)
            or "data/financials.db"
        )

        job_name = (
            "financial_disclosure_reconciliation_sync"
            if reconciliation
            else self.purpose_key
        )
        stale_running_timeout_seconds = max(
            1,
            int(
                maintenance_cfg.get(
                    "stale_running_timeout_seconds",
                    DEFAULT_STALE_RUNNING_TIMEOUT_SECONDS,
                )
            )
        )
        stale_runs: List[Dict[str, Any]] = []
        run_id: Optional[int] = None
        if not dry_run:
            with self.storage.financial_database_scope():
                stale_runs = self.storage.finalize_stale_ingestion_runs(
                    domain="financial_statements",
                    job_names=STALE_FINANCIAL_JOB_NAMES,
                    stale_before=(
                        get_shanghai_time()
                        - timedelta(seconds=stale_running_timeout_seconds)
                    ).isoformat(),
                )
                run_id = self.storage.start_ingestion_run(
                    domain="financial_statements",
                    job_name=job_name,
                    market=",".join(target_exchanges),
                    metadata={
                        "exchanges": target_exchanges,
                        "report_periods": target_periods,
                        "target_instrument_ids": list(target_instrument_ids or []),
                        "target_symbols": list(target_symbols or []),
                        "announcement_search_key": announcement_search_key,
                        "dry_run": dry_run,
                        "reconciliation": reconciliation,
                    },
                )

        # Local to this invocation: concurrent sync runs must not share counters.
        progress: Dict[str, Any] = {
            "processed_count": 0,
            "written_count": 0,
            "accepted_gap_count": 0,
        }
        pit_scope = self._pit_run.set(None)
        try:
            if not dry_run:
                dirty = self._disclosure_pit_dirty()
                if dirty is not None:
                    self._pit_run.set(_DisclosurePitRun(
                        dirty,
                        batch_size=(
                            _PIT_DISCLOSURE_BATCH_SIZE
                            if os.environ.get("QUOTE_ENABLE_DISCLOSURE_PIT_BATCH") == "1"
                            else 1
                        ),
                    ))
                    await self._recover_disclosure_pit()
            instruments = await self._load_active_instruments(
                target_exchanges,
                target_instrument_ids=target_instrument_ids,
                target_symbols=target_symbols,
            )
            scan_result = (
                {
                    "events": [],
                    "announcements_scanned": 0,
                    "selected_announcements": 0,
                    "financial_like_announcements": 0,
                    "filtered_financial_like_announcements": 0,
                    "selected_without_event_count": 0,
                    "selected_announcements_preview": [],
                    "event_count": 0,
                    "pages_scanned": 0,
                    "errors": [],
                }
                if reconciliation or not instruments
                else self._scan_announcements(
                    exchanges=target_exchanges,
                    instruments=instruments,
                    lookback_days=lookback,
                    overlap_days=overlap,
                    page_size=scan_page_size,
                    max_pages_per_market=max_pages,
                    search_key=announcement_search_key,
                    run_id=run_id,
                    dry_run=dry_run,
                )
            )
            candidates = await self._build_candidates(
                instruments=instruments,
                events=scan_result["events"],
                report_periods=target_periods if reconciliation else None,
                required_core_facts=required_facts,
                mapping_version=MAPPING_VERSION,
                max_candidates=candidate_limit,
                run_id=run_id,
                dry_run=dry_run,
                checkpoint_every_candidates=int(
                    maintenance_cfg.get(
                        "scan_checkpoint_every_candidates",
                        DEFAULT_CHECKPOINT_EVERY_CANDIDATES,
                    )
                    or DEFAULT_CHECKPOINT_EVERY_CANDIDATES
                ),
                checkpoint_interval_seconds=float(
                    maintenance_cfg.get("scan_checkpoint_interval_seconds", 30) or 30
                ),
            )
            write_result = await self._apply_candidates(
                candidates=list(candidates.values()),
                required_core_facts=required_facts,
                mapping_version=MAPPING_VERSION,
                db_path=financial_db_path,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
                pending_recheck_days=recheck_days,
                run_id=run_id,
                dry_run=dry_run,
                progress=progress,
            )
            stale_local_gap_cleared = await self._clear_stale_ready_local_gap_states(
                instruments=instruments,
                required_core_facts=required_facts,
                mapping_version=MAPPING_VERSION,
                dry_run=dry_run,
            )
            await self._flush_disclosure_pit(tail=True)
            elapsed = round(time.monotonic() - started_at, 3)
            cninfo_access = snapshot_cninfo_access_runtime(
                sources=getattr(self.research_config, "sources", None)
            )
            dm_logger.info(
                "[FinancialDisclosure] CNInfo hop snapshot: %s",
                cninfo_access,
            )
            status = self._derive_status(
                candidate_count=len(candidates),
                failed_count=write_result["failed_count"],
                blocking_count=write_result["blocking_gap_count"],
                mapping_policy_gap_count=write_result["mapping_policy_gap_count"],
                pending_recheck_count=write_result["pending_recheck_count"],
                source_routing=write_result["source_routing"],
                scan_errors=scan_result["errors"],
            )
            result = {
                "status": status,
                "job_name": job_name,
                "dry_run": dry_run,
                "reconciliation": reconciliation,
                "db_path": str(financial_db_path),
                "exchanges": target_exchanges,
                "report_periods": target_periods,
                "target_instrument_ids": list(target_instrument_ids or []),
                "target_symbols": list(target_symbols or []),
                "announcement_search_key": announcement_search_key,
                "announcements_scanned": scan_result["announcements_scanned"],
                "selected_announcements": scan_result["selected_announcements"],
                "financial_like_announcements": scan_result.get(
                    "financial_like_announcements",
                    0,
                ),
                "filtered_financial_like_announcements": scan_result.get(
                    "filtered_financial_like_announcements",
                    0,
                ),
                "selected_without_event_count": scan_result.get(
                    "selected_without_event_count",
                    0,
                ),
                "selected_announcements_preview": scan_result.get(
                    "selected_announcements_preview",
                    [],
                ),
                "event_count": scan_result.get("event_count", 0),
                "pages_scanned": scan_result["pages_scanned"],
                "candidate_count": len(candidates),
                "candidate_unlimited_count": self._last_candidate_unlimited_count,
                "candidate_limit": self._last_candidate_limit,
                "candidate_sources": dict(self._last_candidate_source_summary),
                "expired_pending_count": self._last_expired_pending_count,
                "scan_errors": scan_result["errors"][:10],
                "stale_run_count": len(stale_runs),
                "stale_run_samples": stale_runs[:10],
                "stale_local_gap_cleared": stale_local_gap_cleared,
                "scan_rate_per_sec": getattr(self, "_last_scan_rate_per_sec", None),
                "elapsed_seconds": elapsed,
                **write_result,
                "cninfo_access": cninfo_access,
            }
            if run_id is not None:
                with self.storage.financial_database_scope():
                    self.storage.finish_ingestion_run(
                        run_id,
                        status=status,
                        rows_written=write_result["written_count"],
                        error_message=(
                            "; ".join(scan_result["errors"][:3])
                            if status == "failed"
                            else None
                        ),
                        metadata=result,
                    )
            return result
        except asyncio.CancelledError as exc:
            # CancelledError is a BaseException: the ordinary failure handler
            # below cannot finalize it. Only finish the ingestion run we own.
            try:
                if run_id is not None:
                    with self.storage.financial_database_scope():
                        self.storage.finish_ingestion_run(
                            run_id,
                            status="failed",
                            rows_written=progress["written_count"],
                            error_message=f"CancelledError: {exc}",
                            metadata={
                                "exchanges": target_exchanges,
                                "report_periods": target_periods,
                                "reconciliation": reconciliation,
                                "target_instrument_ids": list(target_instrument_ids or []),
                                "target_symbols": list(target_symbols or []),
                                "announcement_search_key": announcement_search_key,
                                "dry_run": dry_run,
                                "cancelled": True,
                                **progress,
                                "elapsed_seconds": round(time.monotonic() - started_at, 3),
                            },
                        )
            except Exception:
                dm_logger.exception(
                    "[FinancialDisclosure] cancellation finalization failed run_id=%s",
                    run_id,
                )
            raise
        except Exception as exc:
            if run_id is not None:
                with self.storage.financial_database_scope():
                    self.storage.finish_ingestion_run(
                        run_id,
                        status="failed",
                        rows_written=0,
                        error_message=str(exc),
                        metadata={
                            "exchanges": target_exchanges,
                            "dry_run": dry_run,
                            "elapsed_seconds": round(time.monotonic() - started_at, 3),
                        },
                    )
            raise
        finally:
            # No PIT I/O in finalization: cancellation leaves dirty intents.
            self._pit_run.reset(pit_scope)

    def _build_announcement_service(self) -> AnnouncementAcquisitionService:
        acquisition_config = load_announcement_acquisition_config(
            self.research_config
        )
        purpose_routes = {
            purpose: dict(routes)
            for purpose, routes in acquisition_config.purpose_routes.items()
        }
        purpose_routes.setdefault(self.purpose_key, {})["BSE"] = (
            AnnouncementRouteConfig(sources=("bse",))
        )
        acquisition_config = replace(
            acquisition_config,
            purpose_routes=purpose_routes,
        )
        bse_config = acquisition_config.provider_configs.get("bse", {})
        bse_options = {
            **dict(bse_config.get("options") or {}),
            "endpoint_mode": "instrument",
            "supports_market_scope": True,
        }
        return AnnouncementAcquisitionService(
            registry=OfficialAnnouncementProviderRegistry(
                research_config=self.research_config,
                provider_config_overrides={
                    "bse": {
                        "endpoint_url": _BSE_PERIODIC_ANNOUNCEMENT_ENDPOINT,
                        "options": bse_options,
                    }
                },
            ),
            config=acquisition_config,
        )

    async def _load_active_instruments(
        self,
        exchanges: Sequence[str],
        *,
        target_instrument_ids: Optional[Sequence[str]] = None,
        target_symbols: Optional[Sequence[str]] = None,
    ) -> List[Dict[str, Any]]:
        target_ids = {
            str(item).strip().upper()
            for item in target_instrument_ids or []
            if str(item).strip()
        }
        target_symbol_set = {
            str(item).strip()
            for item in target_symbols or []
            if str(item).strip()
        }
        instruments: List[Dict[str, Any]] = []
        for exchange in exchanges:
            rows = await self.db_ops.get_instruments_by_exchange(exchange)
            for row in rows:
                instrument_id = str(row.get("instrument_id") or "").strip().upper()
                symbol = str(row.get("symbol") or "").strip()
                if target_ids and instrument_id not in target_ids:
                    continue
                if target_symbol_set and symbol not in target_symbol_set:
                    continue
                delisted = self._parse_date_text(row.get("delisted_date"))
                if row.get("status") == "delisted" or (
                    delisted is not None and delisted.date() <= get_shanghai_time().date()
                ):
                    if row.get("is_active"):
                        dm_logger.warning("Financial current scope rejected inconsistent delisted row: %s", instrument_id)
                    continue
                if row.get("type") == "stock" and row.get("is_active", True):
                    instruments.append(dict(row))
        return instruments

    def _scan_announcements(
        self,
        *,
        exchanges: Sequence[str],
        instruments: Sequence[Mapping[str, Any]],
        lookback_days: int,
        overlap_days: int,
        page_size: int,
        max_pages_per_market: int,
        search_key: Optional[str],
        run_id: Optional[int],
        dry_run: bool,
    ) -> Dict[str, Any]:
        if self.announcement_service is None:
            raise RuntimeError("announcement acquisition service is not configured")
        now = get_shanghai_time()
        end_date = now.date().isoformat()
        symbol_index = build_financial_symbol_index(instruments)
        selected_by_key: Dict[str, AnnouncementRecord] = {}
        pages_scanned = 0
        announcements_scanned = 0
        selected_announcements = 0
        financial_like_announcements = 0
        errors: List[str] = []

        start_date = (
            now - timedelta(days=max(lookback_days, overlap_days))
        ).date().isoformat()
        for exchange in exchanges:
            normalized_exchange = str(exchange).strip().upper()
            stream_specs = [
                {
                    "category": (
                        PERIODIC_REPORT_ANNOUNCEMENT_CATEGORY
                        if normalized_exchange in {"SSE", "SZSE", "BSE"}
                        else None
                    ),
                    "keyword": search_key,
                    "selector": financial_disclosure_event_filter,
                    "kind": "periodic_report",
                }
            ]
            if search_key is None and normalized_exchange in {"SSE", "SZSE"}:
                stream_specs.extend(
                    {
                        "category": None,
                        "keyword": keyword,
                        "selector": financial_disclosure_anomaly_filter,
                        "kind": "disclosure_anomaly",
                    }
                    for keyword in DISCLOSURE_ANOMALY_SEARCH_KEYS
                )
            elif search_key is None and normalized_exchange == "BSE":
                stream_specs.append(
                    {
                        "category": PERIODIC_REPORT_ANOMALY_CATEGORY,
                        "keyword": None,
                        "selector": financial_disclosure_anomaly_filter,
                        "kind": "disclosure_anomaly",
                    }
                )

            for stream in stream_specs:
                scope = AnnouncementScope(
                    exchange=normalized_exchange,
                    market=normalized_exchange,
                    keyword=stream["keyword"],
                    category=stream["category"],
                    start_date=start_date,
                    end_date=end_date,
                    page_size=page_size,
                    max_pages=max_pages_per_market,
                    overlap_days=overlap_days,
                    source_options={"adaptive_pagination": True},
                )
                with self.storage.financial_database_scope():
                    state = self.storage.get_announcement_scan_state(
                        purpose_key=self.purpose_key,
                        source=(
                            "bse" if normalized_exchange == "BSE" else "cninfo"
                        ),
                        scope_key=scope.scope_key,
                    )
                if state and state.get("committed_cursor"):
                    cursor = state["committed_cursor"]
                    scope = AnnouncementScope(
                        **{
                            **scope.__dict__,
                            "cursor": ProviderCursor(
                                kind=str(cursor["kind"]),
                                value=str(cursor["value"]),
                            ),
                        }
                    )
                route_result = self.announcement_service.acquire(
                    AnnouncementQuery(purpose_key=self.purpose_key, scope=scope),
                    selectors=[stream["selector"]],
                )
                result = route_result.scan_result
                stream_label = (
                    f"category={scope.category}"
                    if scope.category
                    else f"keyword={scope.keyword or 'none'}"
                )
                if result is None:
                    errors.append(
                        f"{normalized_exchange}:{stream_label}:"
                        "announcement_route_returned_no_result"
                    )
                    continue
                pages_scanned += result.pages_scanned
                announcements_scanned += result.announcements_seen
                exchange_financial_like = sum(
                    1
                    for record in result.records
                    if is_financial_disclosure_like_title(record.title)
                )
                financial_like_announcements += exchange_financial_like
                for record in result.selected_records:
                    selected_by_key.setdefault(record.announcement_key, record)
                errors.extend(result.errors)
                if not result.is_complete:
                    errors.append(
                        f"{normalized_exchange}:{stream_label}:{result.source}:"
                        f"{result.status}:{result.stop_reason or 'incomplete'}"
                    )
                if not dry_run:
                    with self.storage.financial_database_scope():
                        self.storage.upsert_announcement_scan_state(
                            scan_result=result,
                            selected_announcements=len(result.selected_records),
                            attempts=[asdict(item) for item in route_result.attempts],
                            metadata={
                                "stream_kind": stream["kind"],
                                "financial_like_announcements": exchange_financial_like,
                                "filtered_financial_like_announcements": max(
                                    0,
                                    exchange_financial_like
                                    - len(result.selected_records),
                                ),
                                "overlap_days": overlap_days,
                            },
                        )
                        for record in result.selected_records:
                            for symbol in record.symbols or ("",):
                                instrument = symbol_index.get(symbol)
                                self.storage.store_announcement_audit(
                                    purpose_key=self.purpose_key,
                                    record=record,
                                    instrument_id=(
                                        None
                                        if instrument is None
                                        else str(instrument.get("instrument_id") or "")
                                    ),
                                    symbol=symbol or None,
                                    ingestion_run_id=run_id,
                                )

        all_selected = list(selected_by_key.values())
        selected_announcements = len(all_selected)
        events = build_financial_disclosure_events(all_selected, symbol_index)
        selected_event_ids = {
            str(event.announcement_id)
            for event in events
            if event.announcement_id
        }
        selected_ids = {
            str(record.source_announcement_id)
            for record in all_selected
            if record.source_announcement_id
        }
        return {
            "events": events,
            "pages_scanned": pages_scanned,
            "announcements_scanned": announcements_scanned,
            "selected_announcements": selected_announcements,
            "financial_like_announcements": financial_like_announcements,
            "filtered_financial_like_announcements": max(
                0,
                financial_like_announcements - selected_announcements,
            ),
            "selected_without_event_count": max(
                0,
                len(selected_ids - selected_event_ids),
            ),
            "selected_announcements_preview": [
                {
                    "announcement_id": record.source_announcement_id,
                    "announcement_time": record.published_at,
                    "market": record.market,
                    "symbols": list(record.symbols),
                    "title": record.title,
                    "selection_reasons": list(record.selection_reasons),
                    "mapped_event": record.source_announcement_id
                    in selected_event_ids,
                }
                for record in all_selected[:20]
            ],
            "event_count": len(events),
            "errors": errors,
        }

    async def _build_candidates(
        self,
        *,
        instruments: Sequence[Mapping[str, Any]],
        events: Sequence[FinancialDisclosureEvent],
        report_periods: Optional[Sequence[str]],
        required_core_facts: Sequence[str],
        mapping_version: str,
        max_candidates: int,
        run_id: Optional[int],
        dry_run: bool,
        checkpoint_every_candidates: int = DEFAULT_CHECKPOINT_EVERY_CANDIDATES,
        checkpoint_interval_seconds: float = 30.0,
    ) -> Dict[Tuple[str, str], FinancialDisclosureMaintenanceCandidate]:
        instruments_by_id = {
            str(instrument.get("instrument_id") or ""): instrument
            for instrument in instruments
            if instrument.get("instrument_id")
        }
        candidates: Dict[Tuple[str, str], FinancialDisclosureMaintenanceCandidate] = {}
        filtered_stale_pending = 0
        expired_pending = 0
        self._last_expired_pending_count = 0
        risk_audits_by_instrument = self._load_disclosure_risk_audits_by_instrument(
            instruments_by_id.keys()
        )
        periodic_audits_by_instrument = self._load_periodic_report_audits_by_instrument(
            instruments_by_id.keys()
        )
        for event in events:
            instrument = instruments_by_id.get(event.instrument_id)
            if instrument is None:
                continue
            candidate = self._candidate_for_event(instrument, event)
            existing = candidates.setdefault(candidate.key, candidate)
            if existing is not candidate:
                self._merge_candidate_event(existing, event)
        persisted_statuses = [
            "pending_recheck",
            "pending_delisting_risk",
            "pending_recheck_expired",
        ]
        if report_periods:
            persisted_statuses.append("accepted_disclosure_gap")
        with self.storage.financial_database_scope():
            pending_states = self.storage.list_financial_disclosure_event_states(
                statuses=persisted_statuses,
            )
        now = get_shanghai_time()
        for state in pending_states:
            instrument = instruments_by_id.get(str(state.get("instrument_id") or ""))
            if instrument is None:
                continue
            state_status = str(state.get("status") or "")
            has_risk = self._state_has_disclosure_risk_reasons(state)
            if (
                state_status != "accepted_disclosure_gap"
                and not has_risk
                and self._is_stale_filtered_pending_state(state)
            ):
                filtered_stale_pending += 1
                await self._record_filtered_stale_pending_state(
                    state,
                    instrument=instrument,
                    run_id=run_id,
                    dry_run=dry_run,
                )
                await asyncio.sleep(0)
                await self._flush_disclosure_pit()
                continue
            horizon_expired = (
                state_status in {"pending_recheck", "pending_delisting_risk"}
                and self._pending_state_is_expired(state, now=now)
            )
            if horizon_expired:
                expired_pending += 1
                await self._record_expired_pending_state(
                    state,
                    run_id=run_id,
                    dry_run=dry_run,
                )
                await asyncio.sleep(0)
                await self._flush_disclosure_pit()
                if not has_risk:
                    self._remove_expired_state_event(candidates, state)
                    continue
            elif state_status == "pending_recheck_expired" and not has_risk:
                continue
            state_reasons = list(state.get("selection_reasons") or [])
            if state_status and state_status not in state_reasons:
                state_reasons.append(state_status)
            if has_risk and (
                horizon_expired or state_status == "pending_recheck_expired"
            ):
                if "pending_recheck_expired" not in state_reasons:
                    state_reasons.append("pending_recheck_expired")
            event = FinancialDisclosureEvent(
                instrument_id=str(state.get("instrument_id") or ""),
                report_period=str(state.get("report_period") or ""),
                classification=str(
                    state.get("classification") or FINANCIAL_DISCLOSURE_GAP_CLASSIFICATION
                ),
                reasons=state_reasons or ["pending_recheck"],
                announcement_id=str(state.get("announcement_id") or "pending"),
                announcement_time=state.get("announcement_time"),
                title=state.get("title"),
            )
            candidate = self._candidate_for_event(instrument, event)
            existing = candidates.setdefault(candidate.key, candidate)
            if existing is not candidate:
                self._merge_candidate_event(existing, event)
        # Scan counters initialized before the optional reconciliation block so
        # the tail scan-rate bookkeeping below stays defined in incremental
        # mode (no report_periods) as well.
        scanned_total = 0
        scan_started_at = time.monotonic()
        if report_periods:
            scanned_since_checkpoint = 0
            last_checkpoint_at = scan_started_at
            with self._reusable_read_connections():
                for instrument in instruments:
                    for report_period in report_periods:
                        if max_candidates > 0 and len(candidates) >= max_candidates:
                            break
                        scanned_total += 1
                        scanned_since_checkpoint += 1
                        # Checkpoint contract: yield control at batch boundaries so
                        # worker-loop cancellation lands within the configured bound.
                        if (
                            scanned_since_checkpoint >= checkpoint_every_candidates
                            or time.monotonic() - last_checkpoint_at >= checkpoint_interval_seconds
                        ):
                            scanned_since_checkpoint = 0
                            last_checkpoint_at = time.monotonic()
                            scan_elapsed = max(1e-6, last_checkpoint_at - scan_started_at)
                            await worker_context.yield_checkpoint(
                                phase="reconciliation_scan",
                                scanned=scanned_total,
                                candidates=len(candidates),
                                scan_rate_per_sec=round(scanned_total / scan_elapsed, 2),
                            )
                        candidate = self._candidate_for_period(instrument, report_period)
                        if candidate.key in candidates:
                            continue
                        readiness = self._readiness_for_candidate(
                            candidate,
                            required_core_facts=self._required_core_facts_for_profile(
                                candidate.profile,
                                required_core_facts,
                            ),
                            mapping_version=mapping_version,
                        )
                        # Do not wait for 200 slow reads or the reporting interval.
                        # One synchronous candidate remains the cancellation bound.
                        await asyncio.sleep(0)
                        if not readiness.get("ready"):
                            audit_event = self._disclosure_risk_event_for_candidate(
                                candidate,
                                risk_audits_by_instrument.get(candidate.instrument_id, []),
                            )
                            if audit_event is not None:
                                candidate.events.append(audit_event)
                                candidate.reasons.extend(
                                    reason
                                    for reason in audit_event.reasons
                                    if reason not in candidate.reasons
                                )
                            elif candidate.lifecycle_classification:
                                candidate.reasons.append(
                                    f"lifecycle:{candidate.lifecycle_classification}"
                                )
                            else:
                                candidate.reasons.append("missing_or_incomplete_local_core")
                            candidates[candidate.key] = candidate
                    if max_candidates > 0 and len(candidates) >= max_candidates:
                        break
        for candidate in candidates.values():
            if candidate.lifecycle_classification != "pre_listing_period":
                continue
            if candidate.has_post_listing_formal_periodic_announcement():
                continue
            audit_event = self._post_listing_periodic_event_for_candidate(
                candidate,
                periodic_audits_by_instrument.get(candidate.instrument_id, []),
            )
            if audit_event is None:
                continue
            self._merge_candidate_event(candidate, audit_event)
        self._last_candidate_unlimited_count = len(candidates)
        self._last_candidate_limit = int(max_candidates)
        self._last_expired_pending_count = expired_pending
        if scanned_total:
            scan_elapsed_total = max(1e-6, time.monotonic() - scan_started_at)
            self._last_scan_rate_per_sec = round(scanned_total / scan_elapsed_total, 2)
        limited = self._limit_candidates_balanced(candidates, max_candidates)
        self._last_candidate_source_summary = self._summarize_candidate_sources(
            limited.values(),
            filtered_stale_pending=filtered_stale_pending,
            expired_pending=expired_pending,
        )
        return limited

    async def _clear_stale_ready_local_gap_states(
        self,
        *,
        instruments: Sequence[Mapping[str, Any]],
        required_core_facts: Sequence[str],
        mapping_version: str,
        dry_run: bool,
    ) -> int:
        """Delete leftover local-gap bookmarks once current readiness is already complete.

        Each state runs a full readiness query against the financial database
        (the 2026-11-02 nightly stall: Q3-season state backlog held the main
        loop for hours in this loop), so it yields at batch boundaries under
        the worker checkpoint contract.
        """
        instruments_by_id = {
            str(instrument.get("instrument_id") or ""): instrument
            for instrument in instruments
            if instrument.get("instrument_id")
        }
        if not instruments_by_id:
            return 0
        with self.storage.financial_database_scope():
            states = self.storage.list_financial_disclosure_event_states(
                statuses=list(STALE_LOCAL_GAP_STATE_STATUSES),
            )
        cleared = 0
        scanned_states = 0
        last_checkpoint_at = time.monotonic()
        with self._reusable_read_connections():
            for state in states:
                scanned_states += 1
                if scanned_states % 20 == 0 or time.monotonic() - last_checkpoint_at >= 30:
                    last_checkpoint_at = time.monotonic()
                    await worker_context.yield_checkpoint(
                        phase="clear_stale_local_gap_states",
                        scanned=scanned_states,
                        total=len(states),
                        cleared=cleared,
                    )
                instrument_id = str(state.get("instrument_id") or "")
                report_period = str(state.get("report_period") or "")
                announcement_id = str(state.get("announcement_id") or "")
                instrument = instruments_by_id.get(instrument_id)
                if instrument is None or not report_period:
                    continue
                if announcement_id != f"local-gap:{instrument_id}:{report_period}":
                    continue
                candidate = self._candidate_for_period(instrument, report_period)
                readiness = self._readiness_for_candidate(
                    candidate,
                    required_core_facts=self._required_core_facts_for_profile(
                        candidate.profile,
                        required_core_facts,
                    ),
                    mapping_version=mapping_version,
                )
                # The batch timer reports progress; cancellation must not wait for
                # another 20 potentially slow readiness reads, including the tail.
                await asyncio.sleep(0)
                if not readiness.get("ready"):
                    continue
                cleared += 1
                if dry_run:
                    continue
                with self.storage.financial_database_scope():
                    self.storage.delete_financial_disclosure_event_state(
                        instrument_id=instrument_id,
                        report_period=report_period,
                        announcement_id=announcement_id,
                        statuses=list(STALE_LOCAL_GAP_STATE_STATUSES),
                    )
        if cleared:
            dm_logger.info(
                "[FinancialDisclosure] Cleared stale ready local-gap states count=%s dry_run=%s",
                cleared,
                dry_run,
            )
        return cleared

    @staticmethod
    def _limit_candidates_balanced(
        candidates: Mapping[Tuple[str, str], FinancialDisclosureMaintenanceCandidate],
        max_candidates: int,
    ) -> Dict[Tuple[str, str], FinancialDisclosureMaintenanceCandidate]:
        if max_candidates <= 0 or len(candidates) <= max_candidates:
            return dict(candidates)
        grouped: Dict[Tuple[str, str, str], List[FinancialDisclosureMaintenanceCandidate]] = {}
        for candidate in sorted(
            candidates.values(),
            key=lambda item: (
                item.exchange,
                item.profile,
                item.report_period,
                item.instrument_id,
            ),
        ):
            grouped.setdefault(
                (candidate.exchange, candidate.profile, candidate.report_period),
                [],
            ).append(candidate)
        selected: Dict[Tuple[str, str], FinancialDisclosureMaintenanceCandidate] = {}
        keys = sorted(grouped)
        while keys and len(selected) < max_candidates:
            next_keys: List[Tuple[str, str, str]] = []
            for key in keys:
                bucket = grouped[key]
                if bucket and len(selected) < max_candidates:
                    candidate = bucket.pop(0)
                    selected[candidate.key] = candidate
                if bucket:
                    next_keys.append(key)
            keys = next_keys
        return selected

    @staticmethod
    def _summarize_candidate_sources(
        candidates: Sequence[FinancialDisclosureMaintenanceCandidate],
        *,
        filtered_stale_pending: int,
        expired_pending: int,
    ) -> Dict[str, int]:
        summary = {
            "new_event": 0,
            "pending_state": 0,
            "accepted_state": 0,
            "local_gap": 0,
            "filtered_stale_pending": filtered_stale_pending,
            "expired_pending": expired_pending,
        }
        for candidate in candidates:
            if candidate.events:
                if any(
                    "accepted_disclosure_gap" in event.reasons
                    for event in candidate.events
                ):
                    summary["accepted_state"] += 1
                elif any(
                    event.announcement_id == "pending"
                    or "pending_recheck" in event.reasons
                    or "pending_delisting_risk" in event.reasons
                    for event in candidate.events
                ):
                    summary["pending_state"] += 1
                else:
                    summary["new_event"] += 1
            elif "missing_or_incomplete_local_core" in candidate.reasons:
                summary["local_gap"] += 1
        return summary

    @classmethod
    def _pending_state_is_expired(
        cls,
        state: Mapping[str, Any],
        *,
        now: datetime,
    ) -> bool:
        deadline = cls._parse_date_text(state.get("pending_recheck_until"))
        if deadline is None:
            return False
        if deadline.tzinfo is None and now.tzinfo is not None:
            deadline = deadline.replace(tzinfo=now.tzinfo)
        elif deadline.tzinfo is not None and now.tzinfo is None:
            now = now.replace(tzinfo=deadline.tzinfo)
        return deadline < now

    @staticmethod
    def _remove_expired_state_event(
        candidates: Dict[Tuple[str, str], FinancialDisclosureMaintenanceCandidate],
        state: Mapping[str, Any],
    ) -> None:
        key = (
            str(state.get("instrument_id") or ""),
            str(state.get("report_period") or ""),
        )
        candidate = candidates.get(key)
        if candidate is None:
            return
        expired_announcement_id = str(state.get("announcement_id") or "")
        candidate.events = [
            event
            for event in candidate.events
            if str(event.announcement_id or "") != expired_announcement_id
        ]
        if not candidate.events:
            candidates.pop(key, None)
            return
        candidate.reasons = []
        for event in candidate.events:
            candidate.reasons.extend(
                reason for reason in event.reasons if reason not in candidate.reasons
            )

    async def _record_expired_pending_state(
        self,
        state: Mapping[str, Any],
        *,
        run_id: Optional[int],
        dry_run: bool,
    ) -> None:
        if dry_run:
            return
        now = get_shanghai_time().isoformat()
        reasons = list(state.get("selection_reasons") or [])
        if "pending_recheck_expired" not in reasons:
            reasons.append("pending_recheck_expired")
        keep_as_accepted_gap = self._state_has_disclosure_risk_reasons(state)
        pair = (str(state.get("instrument_id") or ""), str(state.get("report_period") or ""))
        async with self._pit_disclosure_write(pair):
            self.storage.upsert_financial_disclosure_event_state(
                instrument_id=pair[0],
                report_period=pair[1],
                announcement_id=str(state.get("announcement_id") or "pending"),
                symbol=state.get("symbol"),
                exchange=state.get("exchange"),
                status=(
                    "accepted_disclosure_gap"
                    if keep_as_accepted_gap
                    else "pending_recheck_expired"
                ),
                classification=str(
                    state.get("classification") or FINANCIAL_PERIODIC_REPORT_CLASSIFICATION
                ),
                title=state.get("title"),
                announcement_time=state.get("announcement_time"),
                selection_reasons=reasons,
                missing_fields=list(state.get("missing_fields") or []),
                first_pending_at=state.get("first_pending_at"),
                pending_recheck_until=state.get("pending_recheck_until"),
                processed_at=now,
                metadata={
                    **dict(state.get("metadata") or {}),
                    "terminal_reason": "pending_recheck_horizon_expired",
                },
                ingestion_run_id=run_id,
            )

    def _disclosure_pit_dirty(self) -> Optional[DisclosurePitDirty]:
        # Use the database the disclosure state actually commits to, not the
        # optional repair/import path supplied by the caller.
        path = getattr(self.storage, "financials_db_path", None) or getattr(
            self.storage, "db_path", None,
        )
        return DisclosurePitDirty(path) if path else None

    @asynccontextmanager
    async def _pit_disclosure_write(self, pair: Pair) -> AsyncIterator[None]:
        run = self._pit_run.get()
        dirty = run.dirty if run else self._disclosure_pit_dirty()
        key = pair[0], pair[1][:10]
        if dirty is None or not key[0] or len(key[1]) != 10:
            with self.storage.financial_database_scope():
                yield
            return
        async with dirty.async_disclosure_write(key) as generation:
            with self.storage.financial_database_scope():
                yield
        if run is not None:
            run.pending[key] = generation

    async def _recover_disclosure_pit(self) -> None:
        run = self._pit_run.get()
        if run is None:
            return
        try:
            through = await run.dirty.high_water()
            after = 0
            while after < through:
                await asyncio.sleep(0)
                batch = await run.dirty.startup_page(_PIT_DISCLOSURE_BATCH_SIZE, after=after, through=through)
                if not batch:
                    break
                after = max(batch.values())
                await self._run_disclosure_pit(run, batch)
        except Exception:
            dm_logger.exception("[FinancialDisclosure] PIT recovery queue unavailable")

    async def _flush_disclosure_pit(self, *, tail: bool = False) -> None:
        run = self._pit_run.get()
        if run is None or not run.pending:
            return
        if not tail and len(run.pending) < run.batch_size:
            return
        # Only attempt each in-memory batch once. Failed or cancelled attempts
        # remain in the on-disk queue for a later normal run.
        batch = dict(run.pending)
        run.pending.clear()
        try:
            await self._run_disclosure_pit(run, batch)
        except Exception:
            dm_logger.exception("[FinancialDisclosure] PIT batch remains pending")

    async def _run_disclosure_pit(self, run: _DisclosurePitRun, batch: Dict[Pair, int]) -> None:
        if not batch:
            return
        await asyncio.sleep(0)
        if run.store is None:
            storage_cfg = self.research_config.storage
            store = FinancialPitPanelStore(
                run.dirty.db_path,
                quotes_db_path=getattr(storage_cfg, "quotes_db_path", None),
                valuation_db_path=getattr(storage_cfg, "valuation_db_path", None),
            )
            store.initialize(busy_timeout_ms=0)
            run.store = store
        if run.batch_size == 1:
            for pair, generation in batch.items():
                await run.store.refresh_disclosure_batch(run.dirty, {pair: generation})
        else:
            await run.store.refresh_disclosure_batch(run.dirty, batch)

    @classmethod
    def _state_has_disclosure_risk_reasons(cls, state: Mapping[str, Any]) -> bool:
        classification = str(state.get("classification") or "")
        if classification in ACCEPTED_FINANCIAL_DISCLOSURE_CLASSIFICATIONS:
            return True
        reasons = {str(item) for item in state.get("selection_reasons") or []}
        if reasons & DISCLOSURE_RISK_SELECTION_REASONS:
            return True
        title = str(state.get("title") or "")
        if not title:
            return False
        current_reasons = financial_disclosure_event_filter(
            AnnouncementRecord(
                source="local_pending_state",
                source_announcement_id=str(
                    state.get("announcement_id") or "pending"
                ),
                announcement_key=build_announcement_key(
                    "local_pending_state",
                    str(state.get("announcement_id") or "pending"),
                ),
                title=title,
                published_at=state.get("announcement_time"),
                market=str(state.get("exchange") or ""),
                exchange=str(state.get("exchange") or ""),
                symbols=(str(state.get("symbol") or ""),),
            )
        )
        return bool(set(current_reasons) & DISCLOSURE_RISK_SELECTION_REASONS)

    @staticmethod
    def _is_stale_filtered_pending_state(state: Mapping[str, Any]) -> bool:
        title = str(state.get("title") or "")
        if not title:
            return False
        current_reasons = financial_disclosure_event_filter(
            AnnouncementRecord(
                source="local_pending_state",
                source_announcement_id=str(
                    state.get("announcement_id") or "pending"
                ),
                announcement_key=build_announcement_key(
                    "local_pending_state",
                    str(state.get("announcement_id") or "pending"),
                ),
                title=title,
                published_at=state.get("announcement_time"),
                market=str(state.get("exchange") or ""),
                exchange=str(state.get("exchange") or ""),
                symbols=(str(state.get("symbol") or ""),),
            )
        )
        if not current_reasons:
            return True
        if any(
            reason in current_reasons
            for reason in ("pending_delisting_risk", "periodic_report_delayed")
        ):
            return False
        report_period = str(state.get("report_period") or "")
        return report_period not in infer_report_periods_from_title(title)

    async def _record_filtered_stale_pending_state(
        self,
        state: Mapping[str, Any],
        *,
        instrument: Mapping[str, Any],
        run_id: Optional[int],
        dry_run: bool,
    ) -> None:
        if dry_run:
            return
        now = get_shanghai_time().isoformat()
        reasons = list(state.get("selection_reasons") or [])
        if "filtered_by_current_announcement_rules" not in reasons:
            reasons.append("filtered_by_current_announcement_rules")
        pair = (str(state.get("instrument_id") or ""), str(state.get("report_period") or ""))
        async with self._pit_disclosure_write(pair):
            self.storage.upsert_financial_disclosure_event_state(
                instrument_id=pair[0],
                report_period=pair[1],
                announcement_id=str(state.get("announcement_id") or "pending"),
                symbol=str(state.get("symbol") or instrument.get("symbol") or ""),
                exchange=str(state.get("exchange") or instrument.get("exchange") or ""),
                status="filtered_stale_noise",
                classification=str(state.get("classification") or "stale_noise"),
                title=state.get("title"),
                announcement_time=state.get("announcement_time"),
                selection_reasons=reasons,
                missing_fields=list(state.get("missing_fields") or []),
                first_pending_at=state.get("first_pending_at"),
                pending_recheck_until=None,
                processed_at=now,
                metadata={
                    **dict(state.get("metadata") or {}),
                    "filtered_stale_pending": True,
                    "filter_version": "financial_disclosure_event_filter.current",
                },
                ingestion_run_id=run_id,
            )

    def _candidate_for_event(
        self,
        instrument: Mapping[str, Any],
        event: FinancialDisclosureEvent,
    ) -> FinancialDisclosureMaintenanceCandidate:
        candidate = self._candidate_for_period(instrument, event.report_period)
        candidate.reasons = list(event.reasons)
        candidate.events = [event]
        if candidate.lifecycle_classification:
            lifecycle_reason = f"lifecycle:{candidate.lifecycle_classification}"
            if lifecycle_reason not in candidate.reasons:
                candidate.reasons.append(lifecycle_reason)
        return candidate

    @staticmethod
    def _merge_candidate_event(
        candidate: FinancialDisclosureMaintenanceCandidate,
        event: FinancialDisclosureEvent,
    ) -> None:
        event_key = (
            event.announcement_id,
            event.report_period,
            event.classification,
        )
        existing_keys = {
            (
                item.announcement_id,
                item.report_period,
                item.classification,
            )
            for item in candidate.events
        }
        if event_key not in existing_keys:
            candidate.events.append(event)
        for reason in event.reasons:
            if reason not in candidate.reasons:
                candidate.reasons.append(reason)

    def _candidate_for_period(
        self,
        instrument: Mapping[str, Any],
        report_period: str,
    ) -> FinancialDisclosureMaintenanceCandidate:
        instrument_id = str(instrument.get("instrument_id") or "")
        getter = getattr(self.storage, "get_reconciliation_profile_inputs", None)
        if getter is None:
            industry_membership = self._load_profile_industry_membership(instrument_id)
            company_profile = self._load_profile_company_profile(instrument_id)
        else:
            industry_membership, company_profile = getter(instrument_id)
        resolution = resolve_financial_statement_profile(
            industry_membership=industry_membership,
            company_profile=company_profile,
            instrument=instrument,
        )
        return FinancialDisclosureMaintenanceCandidate(
            instrument_id=instrument_id,
            symbol=str(instrument.get("symbol") or instrument_id.split(".")[0]),
            exchange=str(instrument.get("exchange") or ""),
            report_period=report_period,
            profile=resolution.profile,
            lifecycle_classification=self._classify_report_period_lifecycle(
                instrument,
                report_period,
            ),
            listed_date=(
                None
                if instrument.get("listed_date") is None
                else str(instrument.get("listed_date"))
            ),
        )

    def _load_profile_industry_membership(
        self,
        instrument_id: str,
    ) -> Optional[Mapping[str, Any]]:
        getter = getattr(self.storage, "get_industry_membership", None)
        if getter is None or not instrument_id:
            return None
        try:
            return getter(instrument_id, include_snapshot=False)
        except TypeError:
            return getter(instrument_id)

    def _load_profile_company_profile(
        self,
        instrument_id: str,
    ) -> Optional[Mapping[str, Any]]:
        getter = getattr(self.storage, "get_company_profile", None)
        if getter is None or not instrument_id:
            return None
        try:
            return getter(instrument_id, include_snapshot=False)
        except TypeError:
            return getter(instrument_id)

    def _load_disclosure_risk_audits_by_instrument(
        self,
        instrument_ids: Sequence[str],
    ) -> Dict[str, List[Mapping[str, Any]]]:
        loader = getattr(self.storage, "list_announcement_audit", None)
        if loader is None:
            return {}
        with self.storage.financial_database_scope():
            rows = loader(
                purpose_key=self.purpose_key,
                instrument_ids=[str(item) for item in instrument_ids if str(item)],
            )
        result: Dict[str, List[Mapping[str, Any]]] = {}
        accepted_reasons = {"pending_delisting_risk", "periodic_report_delayed"}
        for row in rows:
            reasons = {str(item) for item in row.get("selection_reasons") or []}
            if not reasons & accepted_reasons:
                continue
            if not infer_report_periods_from_title(str(row.get("title") or "")):
                continue
            instrument_id = str(row.get("instrument_id") or "")
            if not instrument_id:
                continue
            result.setdefault(instrument_id, []).append(row)
        return result

    def _disclosure_risk_event_for_candidate(
        self,
        candidate: FinancialDisclosureMaintenanceCandidate,
        audits: Sequence[Mapping[str, Any]],
    ) -> Optional[FinancialDisclosureEvent]:
        period_end = self._parse_date_text(candidate.report_period)
        if period_end is None:
            return None
        for audit in audits:
            announcement_time = self._parse_date_text(
                audit.get("published_at") or audit.get("announcement_time")
            )
            if announcement_time is None:
                continue
            days_after_period = (announcement_time.date() - period_end.date()).days
            title_matches_period = candidate.report_period in infer_report_periods_from_title(
                str(audit.get("title") or "")
            )
            if days_after_period < 0:
                continue
            if not title_matches_period and days_after_period > 180:
                continue
            reasons = [str(item) for item in audit.get("selection_reasons") or []]
            classification = (
                PENDING_DELISTING_RISK_CLASSIFICATION
                if "pending_delisting_risk" in reasons
                else FINANCIAL_DISCLOSURE_GAP_CLASSIFICATION
            )
            return FinancialDisclosureEvent(
                instrument_id=candidate.instrument_id,
                report_period=candidate.report_period,
                classification=classification,
                reasons=reasons,
                announcement_id=str(
                    audit.get("source_announcement_id")
                    or audit.get("announcement_id")
                    or "audit-risk"
                ),
                announcement_time=(
                    audit.get("published_at") or audit.get("announcement_time")
                ),
                title=audit.get("title"),
            )
        return None

    def _load_periodic_report_audits_by_instrument(
        self,
        instrument_ids: Sequence[str],
    ) -> Dict[str, List[Mapping[str, Any]]]:
        loader = getattr(self.storage, "list_announcement_audit", None)
        if loader is None:
            return {}
        with self.storage.financial_database_scope():
            try:
                rows = loader(
                    purpose_key=self.purpose_key,
                    instrument_ids=[str(item) for item in instrument_ids if str(item)],
                    limit=1000,
                )
            except TypeError:
                rows = loader(
                    purpose_key=self.purpose_key,
                    instrument_ids=[str(item) for item in instrument_ids if str(item)],
                )
        result: Dict[str, List[Mapping[str, Any]]] = {}
        for row in rows:
            title = str(row.get("title") or "")
            reasons = {str(item) for item in row.get("selection_reasons") or []}
            if is_non_primary_financial_announcement_title(title):
                continue
            if not infer_report_periods_from_title(title):
                continue
            if not (
                reasons & FORMAL_PERIODIC_EVENT_REASONS
                or "半年度报告" in title
                or "半年报" in title
                or "年度报告" in title
                or "年报" in title
                or "季度报告" in title
            ):
                continue
            instrument_id = str(row.get("instrument_id") or "")
            if not instrument_id:
                continue
            result.setdefault(instrument_id, []).append(row)
        return result

    def _post_listing_periodic_event_for_candidate(
        self,
        candidate: FinancialDisclosureMaintenanceCandidate,
        audits: Sequence[Mapping[str, Any]],
    ) -> Optional[FinancialDisclosureEvent]:
        listed_at = self._parse_date_text(candidate.listed_date)
        if listed_at is None:
            return None
        for audit in audits:
            title = str(audit.get("title") or "")
            if candidate.report_period not in infer_report_periods_from_title(title):
                continue
            reasons = [str(item) for item in audit.get("selection_reasons") or []]
            event = FinancialDisclosureEvent(
                instrument_id=candidate.instrument_id,
                report_period=candidate.report_period,
                classification=FINANCIAL_PERIODIC_REPORT_CLASSIFICATION,
                reasons=reasons or ["periodic_report"],
                announcement_id=str(
                    audit.get("source_announcement_id")
                    or audit.get("announcement_id")
                    or "audit-periodic"
                ),
                announcement_time=(
                    audit.get("published_at") or audit.get("announcement_time")
                ),
                title=title,
            )
            if not _event_is_formal_periodic_report(event):
                continue
            announced_at = self._parse_date_text(event.announcement_time)
            if announced_at is None or announced_at.date() < listed_at.date():
                continue
            return event
        return None

    @staticmethod
    def _parse_date_text(value: Any) -> Optional[datetime]:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(text[:26], fmt)
            except ValueError:
                continue
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None

    @classmethod
    def _classify_report_period_lifecycle(
        cls,
        instrument: Mapping[str, Any],
        report_period: str,
    ) -> Optional[str]:
        period_end = cls._parse_date_text(report_period)
        if period_end is None:
            return None
        listed_at = cls._parse_date_text(instrument.get("listed_date"))
        if listed_at is not None and period_end.date() < listed_at.date():
            return "pre_listing_period"
        delisted_at = cls._parse_date_text(instrument.get("delisted_date"))
        if delisted_at is not None and period_end.date() > delisted_at.date():
            return "post_delisting_or_no_disclosure"
        return None

    async def _apply_candidates(
        self,
        *,
        candidates: Sequence[FinancialDisclosureMaintenanceCandidate],
        required_core_facts: Sequence[str],
        mapping_version: str,
        db_path: Path,
        request_interval_seconds: float,
        request_timeout_seconds: float,
        pending_recheck_days: int,
        run_id: Optional[int],
        dry_run: bool,
        progress: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        before_ready: Dict[Tuple[str, str], Dict[str, Any]] = {}
        with self._reusable_read_connections():
            for candidate in candidates:
                before_ready[candidate.key] = self._readiness_for_candidate(
                    candidate,
                    required_core_facts=self._required_core_facts_for_profile(
                        candidate.profile,
                        required_core_facts,
                    ),
                    mapping_version=mapping_version,
                )
                # Candidate I/O is variable-cost; yield after every read rather
                # than allowing 200 slow candidates to defer cancellation.
                await worker_context.yield_checkpoint(
                    phase="apply_precheck",
                    processed=len(before_ready),
                )
        to_fetch = [
            candidate
            for candidate in candidates
            if not before_ready[candidate.key].get("ready")
            and not self._has_mapping_policy_gap(before_ready[candidate.key])
            and candidate.classification
            not in ACCEPTED_MAINTENANCE_GAP_CLASSIFICATIONS
        ]
        unchanged = sum(
            1
            for candidate in candidates
            if before_ready[candidate.key].get("ready")
        )
        written = 0
        failed = 0
        blocking = 0
        accepted = 0
        pending = 0
        pending_delisting = 0
        mapping_policy = 0
        source_missing = 0
        changed = 0
        blocker_samples: List[Dict[str, Any]] = []
        lifecycle_summary = {
            "pre_listing": 0,
            "post_delisting": 0,
            "disclosure_events": 0,
        }
        outcomes: List[Dict[str, Any]] = []
        if to_fetch and not dry_run:
            dm_logger.info(
                "[FinancialDisclosureIncremental] targeted import start candidates=%s",
                len(to_fetch),
            )
            try:
                repair_summary = await self._run_targeted_import(
                    candidates=to_fetch,
                    required_core_facts=required_core_facts,
                    mapping_version=mapping_version,
                    db_path=db_path,
                    request_interval_seconds=request_interval_seconds,
                    request_timeout_seconds=request_timeout_seconds,
                )
                self._last_repair_source_summary = repair_summary
            except Exception as exc:
                dm_logger.warning(
                    "[FinancialDisclosureIncremental] targeted import failed: %s",
                    exc,
                )
                failed = len(to_fetch)
                self._last_repair_source_summary = self.repair_router.default_summary()
                self._last_repair_source_summary["errors"] = [str(exc)]
        applied_total = 0
        with self._reusable_read_connections():
            for candidate in candidates:
                applied_total += 1
                before = before_ready[candidate.key]
                after = self._readiness_for_candidate(
                    candidate,
                    required_core_facts=self._required_core_facts_for_profile(
                        candidate.profile,
                        required_core_facts,
                    ),
                    mapping_version=mapping_version,
                    allow_fresh_read=True,
                )
                status = "unchanged" if before.get("ready") else "pending_recheck"
                if after.get("ready") and not before.get("ready"):
                    status = "changed"
                    changed += 1
                    written += 1
                elif after.get("ready"):
                    status = "unchanged"
                elif failed and candidate in to_fetch:
                    status = "failed"
                elif candidate.classification in ACCEPTED_LIFECYCLE_GAP_CLASSIFICATIONS:
                    status = "accepted_disclosure_gap"
                    accepted += 1
                    if candidate.classification == "pre_listing_period":
                        lifecycle_summary["pre_listing"] += 1
                    elif candidate.classification == "post_delisting_or_no_disclosure":
                        lifecycle_summary["post_delisting"] += 1
                elif candidate.classification == PENDING_DELISTING_RISK_CLASSIFICATION:
                    status = (
                        "accepted_disclosure_gap"
                        if "pending_recheck_expired" in candidate.reasons
                        else "pending_delisting_risk"
                    )
                    pending_delisting += 1
                    accepted += 1
                    lifecycle_summary["disclosure_events"] += 1
                elif candidate.classification in ACCEPTED_FINANCIAL_DISCLOSURE_CLASSIFICATIONS:
                    status = "accepted_disclosure_gap"
                    accepted += 1
                    lifecycle_summary["disclosure_events"] += 1
                elif self._has_mapping_policy_gap(after):
                    status = "mapping_policy_gap"
                    mapping_policy += 1
                elif candidate.events:
                    status = "pending_recheck"
                    pending += 1
                else:
                    status = "blocking_gap"
                    blocking += 1
                    if self._has_source_missing_gap(after):
                        source_missing += 1
                if status == "failed":
                    failed += 0
                outcome = await self._record_candidate_state(
                    candidate=candidate,
                    status=status,
                    readiness=after,
                    pending_recheck_days=pending_recheck_days,
                    run_id=run_id,
                    dry_run=dry_run,
                )
                outcomes.append(outcome)
                # Publish only after this candidate's state has been persisted.
                # These counters survive cancellation before the result is returned.
                if progress is not None:
                    progress.update(
                        processed_count=len(outcomes),
                        written_count=written,
                        changed_count=changed,
                        accepted_gap_count=accepted,
                        pending_recheck_count=pending,
                        blocking_gap_count=blocking,
                        mapping_policy_gap_count=mapping_policy,
                        failed_count=failed,
                    )
                if status in {"blocking_gap", "mapping_policy_gap", "failed"}:
                    blocker_samples.append(outcome)
                # Yield after committing this candidate and publishing its counters,
                # including the final candidate (which may be fewer than 200).
                await worker_context.yield_checkpoint(
                    phase="apply_candidates",
                    applied=applied_total,
                    changed=changed,
                    written=written,
                )
                await self._flush_disclosure_pit()
        return {
            "changed_count": changed,
            "unchanged_count": unchanged,
            "pending_recheck_count": pending,
            "pending_delisting_risk_count": pending_delisting,
            "accepted_gap_count": accepted,
            "mapping_policy_gap_count": mapping_policy,
            "source_missing_gap_count": source_missing,
            "blocking_gap_count": blocking,
            "failed_count": failed,
            "written_count": written,
            "report_period_lifecycle_summary": lifecycle_summary,
            "source_routing": self._last_repair_source_summary
            or self.repair_router.default_summary(),
            "outcomes": outcomes[:50],
            "pending_recheck_samples": [
                {
                    "instrument_id": item.get("instrument_id"),
                    "report_period": item.get("report_period"),
                    "missing_field_count": item.get("missing_field_count"),
                    "missing_fields": item.get("missing_fields") or [],
                    "pending_recheck_until": item.get("pending_recheck_until"),
                }
                for item in outcomes
                if item.get("status") == "pending_recheck"
            ][:5],
            "blocker_samples": blocker_samples[:10],
        }

    async def _run_targeted_import(
        self,
        *,
        candidates: Sequence[FinancialDisclosureMaintenanceCandidate],
        required_core_facts: Sequence[str],
        mapping_version: str,
        db_path: Path,
        request_interval_seconds: float,
        request_timeout_seconds: float,
    ) -> Dict[str, Any]:
        merged = self.repair_router.default_summary()
        grouped: Dict[Tuple[str, ...], List[FinancialDisclosureMaintenanceCandidate]] = {}
        for candidate in candidates:
            profile_required = tuple(
                self._required_core_facts_for_profile(
                    candidate.profile,
                    required_core_facts,
                )
            )
            grouped.setdefault(profile_required, []).append(candidate)
        if grouped and self._source_fact_reconciliation_enabled():
            # One clear per maintenance run at the run boundary: each profile
            # group below invokes repair_targets, and per-invocation clearing
            # would drop earlier groups' records when profiles require
            # different core facts.
            self.storage.clear_financial_source_fact_comparison_results()
        for profile_required, group in grouped.items():
            summary = await self.repair_router.repair_targets(
                targets=[
                    self._repair_target_for_candidate(candidate)
                    for candidate in group
                ],
                required_core_facts=list(profile_required),
                mapping_version=mapping_version,
                db_path=db_path,
                request_interval_seconds=request_interval_seconds,
                request_timeout_seconds=request_timeout_seconds,
                accepted_gap_classifications=ACCEPTED_FINANCIAL_DISCLOSURE_CLASSIFICATIONS,
                clear_source_fact_comparison=False,
            )
            merged = self._merge_repair_summaries(merged, summary)
        return merged

    def _source_fact_reconciliation_cfg(self) -> Dict[str, Any]:
        module_cfg = self.research_config.modules.get(
            "financial_statements", {}
        )
        return (
            module_cfg.get("disclosure_incremental_sync", {}).get(
                "source_fact_reconciliation"
            )
            or {}
        )

    def _source_fact_reconciliation_enabled(self) -> bool:
        return bool(self._source_fact_reconciliation_cfg().get("enabled", True))

    def _reusable_read_connections(self):
        # Keep the shared incremental service compatible with injected
        # storage adapters that do not offer scoped SQLite readers.
        scope = getattr(self.storage, "reusable_read_connections", nullcontext)
        return scope()

    def _readiness_for_candidate(
        self,
        candidate: FinancialDisclosureMaintenanceCandidate,
        *,
        required_core_facts: Sequence[str],
        mapping_version: str,
        allow_fresh_read: bool = False,
    ) -> Dict[str, Any]:
        target = self._repair_target_for_candidate(candidate)
        readiness = self.repair_router.readiness_for_target(
            target,
            required_core_facts=required_core_facts,
            mapping_version=mapping_version,
        )
        if readiness.get("ready") or not allow_fresh_read:
            return readiness
        try:
            fresh_storage = ResearchStorageManager(self.research_config)
            fresh_router = FinancialMaintenanceRepairRouter(
                storage=fresh_storage,
                research_config=self.research_config,
            )
            fresh_readiness = fresh_router.readiness_for_target(
                target,
                required_core_facts=required_core_facts,
                mapping_version=mapping_version,
            )
        except Exception:
            return readiness
        return fresh_readiness if fresh_readiness.get("ready") else readiness

    def _required_core_facts_for_profile(
        self,
        profile: str,
        default_required_core_facts: Sequence[str],
    ) -> List[str]:
        module_cfg = self.research_config.modules.get("financial_statements", {})
        readiness_cfg = module_cfg.get("readiness", {})
        by_profile = readiness_cfg.get("required_core_facts_by_profile")
        if isinstance(by_profile, Mapping):
            profile_required = by_profile.get(profile)
            if isinstance(profile_required, Sequence) and not isinstance(profile_required, str):
                return [str(item) for item in profile_required if str(item)]
        return [str(item) for item in default_required_core_facts if str(item)]

    @staticmethod
    def _missing_reasons(readiness: Mapping[str, Any]) -> set[str]:
        return {
            str(item.get("reason") or "")
            for item in readiness.get("missing_fields") or []
            if str(item.get("reason") or "")
        }

    @classmethod
    def _has_mapping_policy_gap(cls, readiness: Mapping[str, Any]) -> bool:
        return bool(cls._missing_reasons(readiness) & MAPPING_POLICY_GAP_REASONS)

    @classmethod
    def _has_source_missing_gap(cls, readiness: Mapping[str, Any]) -> bool:
        reasons = cls._missing_reasons(readiness)
        return bool(reasons) and not bool(reasons - {"missing_local_core_fact"})

    def _merge_repair_summaries(
        self,
        left: Dict[str, Any],
        right: Dict[str, Any],
    ) -> Dict[str, Any]:
        merged = dict(left)
        for key in (
            "cninfo_attempts",
            "cninfo_successes",
            "cninfo_batch_successes",
            "cninfo_failed_instrument_periods",
            "cninfo_source_failures",
            "cninfo_parsed_instrument_periods",
            "cninfo_partial_instrument_periods",
            "cninfo_numeric_facts",
            "cninfo_missing_or_ambiguous",
            "fallback_attempts",
            "fallback_successes",
        ):
            merged[key] = int(merged.get(key, 0) or 0) + int(right.get(key, 0) or 0)
        merged["errors"] = list(merged.get("errors") or []) + list(right.get("errors") or [])
        merged["cninfo_missing_required_core_facts"] = sorted(
            {
                str(item)
                for source in (left, right)
                for item in source.get("cninfo_missing_required_core_facts", [])
                if str(item)
            }
        )
        merged["source_order"] = list(right.get("source_order") or merged.get("source_order") or [])
        merged["fallback_sources"] = list(
            right.get("fallback_sources") or merged.get("fallback_sources") or []
        )
        self._merge_reconciliation_into_repair_summary(merged, left, right)
        cninfo_successes = int(merged.get("cninfo_successes", 0) or 0)
        cninfo_parsed = int(
            merged.get("cninfo_parsed_instrument_periods", 0) or 0
        )
        fallback_successes = int(merged.get("fallback_successes", 0) or 0)
        cninfo_attempts = int(merged.get("cninfo_attempts", 0) or 0)
        fallback_attempts = int(merged.get("fallback_attempts", 0) or 0)
        completed = cninfo_successes + fallback_successes
        attempted = max(cninfo_attempts, fallback_attempts)
        if completed <= 0:
            final_source = "none"
        elif (cninfo_successes or cninfo_parsed) and fallback_successes:
            final_source = "mixed"
        elif cninfo_successes:
            final_source = "cninfo"
        else:
            final_source = "fallback"
        merged["final_source"] = final_source
        merged["final_source_counts"] = {
            "cninfo": cninfo_successes,
            "fallback": fallback_successes,
        }
        merged["source_collection_complete"] = completed >= attempted
        return merged

    def _merge_reconciliation_into_repair_summary(
        self,
        merged: Dict[str, Any],
        left: Mapping[str, Any],
        right: Mapping[str, Any],
    ) -> None:
        """Merge per-profile fill/reconciliation report data in place.

        Without this, a multi-profile run keeps only the first profile's
        `source_fact_reconciliation` / `official_core_fill` (dict(left)
        copies extras) and drops every later profile's counts.
        """
        reconciliation_cfg = self._source_fact_reconciliation_cfg()
        reconciliation_summaries = [
            summary
            for summary in (
                left.get("source_fact_reconciliation"),
                right.get("source_fact_reconciliation"),
            )
            if summary
        ]
        if reconciliation_summaries:
            merged["source_fact_reconciliation"] = (
                merge_reconciliation_summaries(
                    reconciliation_summaries,
                    report_top_n=int(reconciliation_cfg.get("report_top_n", 5)),
                )
            )
        fills = [
            fill
            for fill in (
                left.get("official_core_fill"),
                right.get("official_core_fill"),
            )
            if fill
        ]
        if fills:
            official_sources: List[str] = []
            for fill in fills:
                for source in fill.get("official_sources") or []:
                    if source not in official_sources:
                        official_sources.append(str(source))
            merged["official_core_fill"] = {
                "enabled": any(bool(fill.get("enabled")) for fill in fills),
                "official_sources": official_sources,
            }
        fact_samples: Dict[str, List[str]] = {}
        for source in (left, right):
            for fact, instrument_ids in (
                source.get("cninfo_missing_required_core_fact_samples") or {}
            ).items():
                entry = fact_samples.setdefault(str(fact), [])
                for instrument_id in instrument_ids or []:
                    if instrument_id not in entry:
                        entry.append(str(instrument_id))
        if fact_samples:
            merged["cninfo_missing_required_core_fact_samples"] = fact_samples

    @staticmethod
    def _repair_target_for_candidate(
        candidate: FinancialDisclosureMaintenanceCandidate,
    ) -> FinancialMaintenanceRepairTarget:
        return FinancialMaintenanceRepairTarget(
            instrument_id=candidate.instrument_id,
            symbol=candidate.symbol,
            exchange=candidate.exchange,
            report_period=candidate.report_period,
            profile=candidate.profile,
            classification=candidate.classification if candidate.events else "local_core_gap",
        )

    async def _record_candidate_state(
        self,
        *,
        candidate: FinancialDisclosureMaintenanceCandidate,
        status: str,
        readiness: Mapping[str, Any],
        pending_recheck_days: int,
        run_id: Optional[int],
        dry_run: bool,
    ) -> Dict[str, Any]:
        now = get_shanghai_time()
        pending_until = None
        first_pending = None
        if status in {"pending_recheck", "pending_delisting_risk"}:
            first_pending = now.isoformat()
            pending_until = (now + timedelta(days=pending_recheck_days)).isoformat()
        event = candidate.events[0] if candidate.events else None
        local_gap_announcement_id = f"local-gap:{candidate.instrument_id}:{candidate.report_period}"
        announcement_id = (
            event.announcement_id
            if event and event.announcement_id
            else local_gap_announcement_id
        )
        outcome = {
            "instrument_id": candidate.instrument_id,
            "report_period": candidate.report_period,
            "status": status,
            "classification": (
                candidate.classification
                if candidate.events or candidate.lifecycle_classification
                else "local_core_gap"
            ),
            "missing_field_count": len(readiness.get("missing_fields") or []),
        }
        missing_names = [
            str(item.get("canonical_fact") or item.get("reason") or "")
            for item in readiness.get("missing_fields") or []
            if str(item.get("canonical_fact") or item.get("reason") or "")
        ]
        if missing_names:
            outcome["missing_fields"] = missing_names[:8]
        if pending_until:
            outcome["pending_recheck_until"] = pending_until
        if not dry_run:
            async with self._pit_disclosure_write(candidate.key):
                self.storage.upsert_financial_disclosure_event_state(
                    instrument_id=candidate.instrument_id,
                    report_period=candidate.report_period,
                    announcement_id=str(announcement_id),
                    symbol=candidate.symbol,
                    exchange=candidate.exchange,
                    status=status,
                    classification=outcome["classification"],
                    title=None if event is None else event.title,
                    announcement_time=None if event is None else event.announcement_time,
                    selection_reasons=list(candidate.reasons),
                    missing_fields=list(readiness.get("missing_fields") or []),
                    first_pending_at=first_pending,
                    pending_recheck_until=pending_until,
                    processed_at=now.isoformat(),
                    metadata={
                        "event_count": len(candidate.events),
                        "lifecycle_classification": candidate.lifecycle_classification,
                    },
                    ingestion_run_id=run_id,
                )
                if (
                    str(announcement_id) != local_gap_announcement_id
                    and status
                    in {
                        "accepted_disclosure_gap",
                        "pending_delisting_risk",
                        "changed",
                        "unchanged",
                    }
                ):
                    self.storage.delete_financial_disclosure_event_state(
                        instrument_id=candidate.instrument_id,
                        report_period=candidate.report_period,
                        announcement_id=local_gap_announcement_id,
                        statuses=["blocking_gap", "mapping_policy_gap", "source_missing"],
                    )
        return outcome

    @staticmethod
    def _resolve_report_periods(
        *,
        report_periods: Optional[Sequence[str]],
        period_window: str,
        rolling_quarters: int,
        baseline_report_period: str,
        latest_report_period: Optional[str],
    ) -> List[str]:
        if report_periods:
            return [str(item) for item in report_periods if str(item)]
        if period_window != "latest":
            return []
        return build_financial_report_periods(
            baseline_report_period=baseline_report_period,
            rolling_min_quarters=rolling_quarters,
            latest_report_period=latest_report_period,
        )

    @staticmethod
    def _derive_status(
        *,
        candidate_count: int,
        failed_count: int,
        blocking_count: int,
        scan_errors: Sequence[str],
        mapping_policy_gap_count: int = 0,
        pending_recheck_count: int = 0,
        source_routing: Optional[Mapping[str, Any]] = None,
    ) -> str:
        if scan_errors and candidate_count <= 0:
            return "failed"
        routing_errors = list((source_routing or {}).get("errors") or [])
        source_collection_complete = (source_routing or {}).get(
            "source_collection_complete"
        )
        if source_collection_complete is None:
            completed = int((source_routing or {}).get("cninfo_successes", 0) or 0)
            completed += int((source_routing or {}).get("fallback_successes", 0) or 0)
            attempted = max(
                int((source_routing or {}).get("cninfo_attempts", 0) or 0),
                int((source_routing or {}).get("fallback_attempts", 0) or 0),
            )
            source_collection_complete = completed >= attempted
        if (
            failed_count
            or blocking_count
            or mapping_policy_gap_count
            or pending_recheck_count
            or scan_errors
        ):
            return "degraded"
        if routing_errors and source_collection_complete is not True:
            return "degraded"
        return "success"
