"""Unified adjustment-factor service facade.

Migrates verbatim from ``data_manager.py``:
- ``_canonical_predecessor_readiness`` (L16134-16387)
- ``rebuild_a_share_adjustment_factor_governance`` (L16825-17549)

And delegates cleanly to:
- ``CorporateActionReadService`` (cache, activation, bundle & read queries)
- ``AdjustmentFactorSyncService`` (batch persistence, sync, audit, backfill)
- ``rebuild_cninfo_primary_adjustment_factors`` (CNInfo-primary rebuild)
- ``CorporateActionStateMachine`` (explicit stage guardrails & audit trail)
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from corporate_actions.cninfo_primary_rebuild import (
    rebuild_cninfo_primary_adjustment_factors as _rebuild_cninfo_primary,
)
from corporate_actions.factor_sync import (
    AdjustmentFactorSyncService,
    build_factor_target_dates,
    normalize_ex_dividend_discovery,
)
from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import (
    SINA_FACTOR_SNAPSHOT_SERIES,
    SINA_FACTOR_SOURCE_PROFILE,
    SINA_FACTOR_STATUS_SOURCE,
    date_from_any,
)
from corporate_actions.read_service import CorporateActionReadService
from corporate_actions.state_machine import CorporateActionStateMachine

logger = logging.getLogger("quote_system.corporate_actions.factor_service")


class AdjustmentFactorService:
    """High-level facade for A-share/HKEX adjustment-factor operations."""

    def __init__(
        self,
        *,
        db_ops: Any = None,
        source_factory: Any = None,
        config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        research_config: Optional[Mapping[str, Any]] = None,
        read_service: Optional[CorporateActionReadService] = None,
        sync_service: Optional[AdjustmentFactorSyncService] = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
        factor_cache: Optional[Dict[str, Tuple[float, Dict[str, Any]]]] = None,
        ttl_seconds: float = 3600.0,
        max_entries: Optional[int] = None,
        activation_loader: Optional[Callable[[], Tuple[Dict[str, Any], Dict[str, Any]]]] = None,
        cache_invalidator: Optional[Callable[[Optional[str]], None]] = None,
        batch_sync_runner: Optional[Callable[..., Any]] = None,
        persist_batch_runner: Optional[Callable[..., Any]] = None,
        ex_dividend_query_runner: Optional[Callable[..., Any]] = None,
        ex_dividend_normalizer: Optional[Callable[..., Any]] = None,
        target_dates_builder: Optional[Callable[..., Any]] = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.source_factory = source_factory
        self.config = config
        self.data_config: Mapping[str, Any] = data_config if data_config is not None else {}
        self.research_config: Mapping[str, Any] = (
            research_config if research_config is not None else {}
        )
        self.state_machine = (
            state_machine if state_machine is not None else CorporateActionStateMachine()
        )
        self.read_service = (
            read_service
            if read_service is not None
            else CorporateActionReadService(
                db_ops=db_ops,
                data_config=self.data_config,
                factor_cache=factor_cache,
                ttl_seconds=ttl_seconds,
                max_entries=max_entries,
                activation_loader=activation_loader,
                state_machine=self.state_machine,
            )
        )
        self._cache_invalidator = cache_invalidator
        self.sync_service = (
            sync_service
            if sync_service is not None
            else AdjustmentFactorSyncService(
                db_ops=db_ops,
                source_factory=source_factory,
                config=config,
                data_config=self.data_config,
                read_service=self.read_service,
                cache_invalidator=self.invalidate_factor_cache,
                batch_sync_runner=batch_sync_runner,
                persist_batch_runner=persist_batch_runner,
                ex_dividend_query_runner=ex_dividend_query_runner,
                ex_dividend_normalizer=ex_dividend_normalizer,
                target_dates_builder=target_dates_builder,
                source_factory_provider=source_factory_provider,
            )
        )

    # ------------------------------------------------------------------
    # Read & cache delegation
    # ------------------------------------------------------------------

    def effective_adjustment_factor_governance(self) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Return effective governance config merged with runtime activation."""
        return self.read_service.effective_adjustment_factor_governance()

    async def get_cached_adjustment_factors(self, instrument_id: str) -> List[Dict[str, Any]]:
        """Get cached adjustment factors for one instrument."""
        return await self.read_service.get_cached_adjustment_factors(instrument_id)

    async def get_cached_adjustment_factor_bundle(self, instrument_id: str) -> Dict[str, Any]:
        """Get cached adjustment-factor bundle with provenance metadata."""
        return await self.read_service.get_cached_adjustment_factor_bundle(instrument_id)

    def invalidate_factor_cache(self, instrument_id: Optional[str] = None) -> None:
        """Invalidate factor cache via external hook (if set) or read_service."""
        if self._cache_invalidator is not None:
            self._cache_invalidator(instrument_id)
        else:
            self.read_service.invalidate_factor_cache(instrument_id)

    async def get_tdx_xdxr_pending_factor_summary(
        self, *, start_date: date, end_date: date, instrument_ids: List[str], sample_limit: int = 20
    ) -> Dict[str, Any]:
        """Summarize pending XDXR events lacking prior-close evidence."""
        return await self.read_service.get_tdx_xdxr_pending_factor_summary(
            start_date=start_date, end_date=end_date,
            instrument_ids=instrument_ids, sample_limit=sample_limit,
        )

    # ------------------------------------------------------------------
    # Sync, discovery, audit & backfill delegation
    # ------------------------------------------------------------------

    @staticmethod
    def build_factor_target_dates(stocks: List[Dict[str, Any]]) -> set[date]:
        """Build ex-dividend target dates covered by a factor sync request."""
        return build_factor_target_dates(stocks)

    @staticmethod
    def normalize_ex_dividend_discovery(
        discovery: Any, *, target_dates: Any
    ) -> Dict[str, set[date]]:
        """Normalize dated discovery evidence."""
        return normalize_ex_dividend_discovery(discovery, target_dates=target_dates)

    async def persist_adjustment_factor_batch(
        self, exchange: str, factors: List[Dict[str, Any]], *, ingestion_run_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Persist factor evidence and contain cumulative source-basis changes."""
        return await self.sync_service.persist_adjustment_factor_batch(
            exchange, factors, ingestion_run_id=ingestion_run_id
        )

    async def batch_sync_adjustment_factors(
        self, exchange: str, stocks: List[Dict[str, Any]],
        progress_log_every: int = 500, skip_filter: bool = False, sync_reason: str = "daily",
    ) -> Dict[str, Any]:
        """Batch-sync adjustment factors for an exchange."""
        return await self.sync_service.batch_sync_adjustment_factors(
            exchange, stocks, progress_log_every=progress_log_every,
            skip_filter=skip_filter, sync_reason=sync_reason,
        )

    async def query_ex_dividend_symbols(self, target_dates: set) -> Optional[Dict[str, set[date]]]:
        """Query A-share ex-dividend symbols via AkShare."""
        return await self.sync_service.query_ex_dividend_symbols(target_dates)

    async def tdx_factor_audit(
        self, exchange: str, stocks: list[dict], phase2_result: dict
    ) -> None:
        """Run Phase 2.5 TDX side-channel factor audit."""
        await self.sync_service.tdx_factor_audit(exchange, stocks, phase2_result)

    async def sync_all_adjustment_factors(
        self, exchanges: Optional[List[str]] = None, days_back: int = 7
    ) -> Dict[str, Any]:
        """Weekly full adjustment-factor sync."""
        return await self.sync_service.sync_all_adjustment_factors(
            exchanges=exchanges, days_back=days_back
        )

    async def backfill_adjustment_factors(
        self, exchanges: Optional[List[str]] = None, mode: str = "missing",
        start_date: Optional[date] = None, end_date: Optional[date] = None,
        progress_log_every: int = 200,
    ) -> Dict[str, Any]:
        """Operational adjustment-factor backfill entrypoint."""
        return await self.sync_service.backfill_adjustment_factors(
            exchanges=exchanges, mode=mode, start_date=start_date,
            end_date=end_date, progress_log_every=progress_log_every,
        )

    # ------------------------------------------------------------------
    # CNInfo-primary rebuild delegation
    # ------------------------------------------------------------------

    async def rebuild_cninfo_primary_adjustment_factors(
        self, *, start_date: Union[str, date, datetime], end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None, instrument_ids: Optional[List[str]] = None,
        dry_run: bool = True, build_canonical: bool = False,
        series_version: str = "a_share_cninfo_primary_v1",
        source_selection_mode: str = "deferred", field_tolerance: float = 0.0001,
        factor_relative_tolerance: float = 0.001, max_session_shift: int = 3,
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Persist independent CNInfo/TDX paths and benchmark all references."""
        return await _rebuild_cninfo_primary(
            self.db_ops, start_date=start_date, end_date=end_date, exchanges=exchanges,
            instrument_ids=instrument_ids, dry_run=dry_run, build_canonical=build_canonical,
            series_version=series_version, source_selection_mode=source_selection_mode,
            field_tolerance=field_tolerance, factor_relative_tolerance=factor_relative_tolerance,
            max_session_shift=max_session_shift, sample_limit=sample_limit,
            cache_invalidator=self.invalidate_factor_cache, state_machine=self.state_machine,
        )

    # ------------------------------------------------------------------
    # Migrated from data_manager.py L16134-16387
    # ------------------------------------------------------------------

    async def canonical_predecessor_readiness(
        self,
        factor_cutoff: Optional[date],
        exchanges: Sequence[str] = ("SSE", "SZSE"),
        instrument_ids: Sequence[str] = (),
        source_completeness: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Evaluate the durable quote/composite cutoff for canonical merge."""
        if factor_cutoff is None:
            return {"eligible": False, "reason": "factor_cutoff_unavailable", "required_through": None}
        loader = getattr(self.db_ops, "get_operational_watermark", None)
        if not callable(loader) or not inspect.iscoroutinefunction(loader):
            return {
                "eligible": False,
                "reason": "predecessor_watermark_storage_unavailable",
                "required_through": factor_cutoff.isoformat(),
            }
        required_exchanges = sorted(
            {str(value).upper() for value in exchanges} & {"SSE", "SZSE"}
        ) or ["SSE", "SZSE"]
        rows: Dict[str, Mapping[str, Any]] = {}
        for exchange in required_exchanges:
            row = await loader(f"a_share_quote_baostock_sina:{exchange}")
            if isinstance(row, Mapping):
                rows[exchange] = row
        if len(rows) != len(required_exchanges):
            legacy_row = await loader("a_share_quote_baostock_sina")
            legacy_exchanges = {
                str(value).upper()
                for value in (
                    (legacy_row or {}).get("metadata", {}).get("exchanges", [])
                    if isinstance(legacy_row, Mapping) else []
                )
            }
            if isinstance(legacy_row, Mapping) and set(required_exchanges) <= legacy_exchanges:
                rows = {exchange: legacy_row for exchange in required_exchanges}

        def _successful_date(row: Mapping[str, Any]) -> Optional[date]:
            raw_value = row.get("successful_through")
            if isinstance(raw_value, datetime):
                return raw_value.date()
            if isinstance(raw_value, date):
                return raw_value
            try:
                return datetime.fromisoformat(str(raw_value)[:10]).date()
            except (TypeError, ValueError):
                return None

        successful_dates = {exchange: _successful_date(row) for exchange, row in rows.items()}
        missing_exchanges = sorted(set(required_exchanges) - set(successful_dates))
        recovery: Dict[str, Any] = {
            "attempted": False, "eligible": False, "recovered_exchanges": [],
        }
        if missing_exchanges:
            recovery["attempted"] = True
            coverage_loader = getattr(self.db_ops, "get_latest_stock_quote_dates_by_exchange", None)
            writer = getattr(self.db_ops, "upsert_operational_watermark", None)
            composite = (source_completeness or {}).get("baostock_sina_composite") or {}
            normalized_instrument_ids = sorted(
                {str(value).strip() for value in instrument_ids if str(value).strip()}
            )
            composite_eligible_ids = {
                str(value).strip()
                for value in (composite.get("eligible_instrument_ids") or [])
                if str(value).strip()
            }
            try:
                composite_incomplete_count = int(composite.get("incomplete_instruments"))
            except (TypeError, ValueError):
                composite_incomplete_count = -1
            composite_eligible = (
                composite.get("eligible_instrument_ids_complete") is True
                and composite_incomplete_count == 0
                and set(normalized_instrument_ids) <= composite_eligible_ids
            )
            recovery.update({
                "instrument_count": len(normalized_instrument_ids),
                "composite_path_eligible": composite_eligible,
                "composite_eligible_instrument_count": len(composite_eligible_ids),
                "quote_cutoff_by_exchange": {},
            })
            if (
                normalized_instrument_ids and composite_eligible
                and callable(coverage_loader) and callable(writer)
            ):
                quote_cutoffs_raw = coverage_loader(
                    missing_exchanges,
                    listed_on_or_before=factor_cutoff,
                    completed_on_or_before=factor_cutoff,
                )
                if inspect.isawaitable(quote_cutoffs_raw):
                    quote_cutoffs_raw = await quote_cutoffs_raw
                quote_cutoffs = {
                    exchange: date_from_any(value)
                    for exchange, value in dict(quote_cutoffs_raw or {}).items()
                }
                recovery["quote_cutoff_by_exchange"] = {
                    exchange: (cutoff.isoformat() if cutoff is not None else None)
                    for exchange, cutoff in sorted(quote_cutoffs.items())
                }
                recoverable_exchanges = [
                    exchange for exchange in missing_exchanges
                    if quote_cutoffs.get(exchange) is not None
                    and quote_cutoffs[exchange] >= factor_cutoff
                ]
                if len(recoverable_exchanges) == len(missing_exchanges):
                    for exchange in recoverable_exchanges:
                        try:
                            recovered_row = writer(
                                watermark_name=f"a_share_quote_baostock_sina:{exchange}",
                                status="success",
                                attempted_through=factor_cutoff,
                                metadata={
                                    "exchange": exchange,
                                    "recovery_mode": "verified_existing_data",
                                    "quote_cutoff": quote_cutoffs[exchange].isoformat(),
                                    "instrument_count": len(normalized_instrument_ids),
                                    "composite_path_eligible_instruments": int(
                                        composite.get("path_eligible_instruments", 0) or 0
                                    ),
                                },
                            )
                            if inspect.isawaitable(recovered_row):
                                recovered_row = await recovered_row
                        except Exception as exc:
                            recovery.setdefault("errors", []).append(f"{exchange}:{exc}")
                            continue
                        rows[exchange] = (
                            recovered_row if isinstance(recovered_row, Mapping)
                            else {"successful_through": factor_cutoff}
                        )
                        successful_dates[exchange] = factor_cutoff
                        recovery["recovered_exchanges"].append(exchange)
                    missing_exchanges = sorted(set(required_exchanges) - set(successful_dates))
                    recovery["eligible"] = not missing_exchanges
        stale_exchanges = sorted(
            exchange for exchange, successful in successful_dates.items()
            if successful is None or successful < factor_cutoff
        )
        eligible = not missing_exchanges and not stale_exchanges
        successful_through = (
            min(successful_dates.values()) if eligible and successful_dates else None
        )
        factor_diagnostics_by_exchange: Dict[str, Dict[str, Any]] = {}
        predecessor_failure_reasons_by_exchange: Dict[str, List[str]] = {}
        for exchange, row in rows.items():
            if not isinstance(row, Mapping):
                continue
            row_metadata = row.get("metadata") or {}
            factor_payload = row_metadata.get("factor_stats") or {}
            if isinstance(factor_payload.get(exchange), Mapping):
                factor_payload = factor_payload[exchange]
            factor_diagnostics_by_exchange[exchange] = dict(factor_payload.get("diagnostics") or {})
            all_failure_reasons = list(row_metadata.get("failure_reasons") or [])
            predecessor_failure_reasons_by_exchange[exchange] = [
                reason for reason in all_failure_reasons
                if str(reason).startswith(f"{exchange}:")
            ][:20]
        return {
            "eligible": eligible,
            "reason": (
                "verified_existing_data" if eligible and recovery.get("eligible")
                else "ready" if eligible
                else "predecessor_watermark_missing" if missing_exchanges
                else "predecessor_watermark_stale"
            ),
            "required_through": factor_cutoff.isoformat(),
            "required_exchanges": required_exchanges,
            "missing_exchanges": missing_exchanges,
            "stale_exchanges": stale_exchanges,
            "successful_through_by_exchange": {
                exchange: (successful.isoformat() if successful is not None else None)
                for exchange, successful in successful_dates.items()
            },
            "successful_through": (
                successful_through.isoformat() if successful_through is not None else None
            ),
            "factor_diagnostics_by_exchange": factor_diagnostics_by_exchange,
            "failure_reasons_by_exchange": predecessor_failure_reasons_by_exchange,
            "recovery": recovery,
        }

    # ------------------------------------------------------------------
    # Migrated from data_manager.py L16825-17549
    # ------------------------------------------------------------------

    async def rebuild_a_share_adjustment_factor_governance(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source: str = "akshare",
        dry_run: bool = True,
        resume: bool = True,
        chunk_size: int = 100,
        request_interval_seconds: float = 1.0,
        checkpoint_id: Optional[str] = None,
        build_canonical: bool = True,
    ) -> Dict[str, Any]:
        """Backfill isolated observations and build a gated canonical series."""
        from data_sources.adjustment_factor_governance import (
            build_canonical_series,
            build_event_product_path,
            compare_normalized_cumulative_paths,
            normalize_source_path,
            reconcile_factor_events,
            source_transition_metrics,
        )
        from utils.a_share_historical_backfill import (
            AShareBackfillCheckpointStore,
            coerce_date,
            normalize_string_list,
        )

        normalized_start = coerce_date(start_date, field_name="start_date")
        normalized_end = coerce_date(end_date, field_name="end_date")
        if normalized_end < normalized_start:
            raise ValueError("end_date must not be earlier than start_date")
        from utils.config_manager import config_manager

        a_share = list(config_manager.get_exchange_rules().a_share_exchanges)
        normalized_exchanges = [
            item.upper() for item in normalize_string_list(exchanges)
        ] or list(a_share)
        unsupported = sorted(set(normalized_exchanges) - set(a_share))
        if unsupported:
            raise ValueError(f"unsupported A-share exchanges: {unsupported}")
        normalized_ids = set(normalize_string_list(instrument_ids))
        normalized_source = str(source or "akshare").strip().lower()
        if normalized_source not in {"akshare", "baostock"}:
            raise ValueError("source must be akshare or baostock")
        chunk_size = max(1, min(int(chunk_size), 1000))
        request_interval_seconds = max(0.0, float(request_interval_seconds))

        universe: List[Dict[str, Any]] = []
        for exchange in normalized_exchanges:
            instruments = await self.db_ops.get_instruments_list(
                exchange=exchange, type="stock", is_active=None
            )
            for instrument in instruments:
                instrument_id = str(instrument.get("instrument_id") or "")
                if normalized_ids and instrument_id not in normalized_ids:
                    continue
                universe.append({
                    "instrument_id": instrument_id,
                    "symbol": str(instrument.get("symbol") or ""),
                    "exchange": exchange,
                    "listed_date": instrument.get("listed_date"),
                    "delisted_date": instrument.get("delisted_date"),
                })
        universe.sort(key=lambda item: (item["exchange"], item["instrument_id"]))
        universe_ids = {item["instrument_id"] for item in universe}
        missing_requested_ids = sorted(normalized_ids - universe_ids)
        if missing_requested_ids:
            raise ValueError(
                "requested instruments are absent from the selected historical universe: "
                f"{missing_requested_ids[:20]}"
            )
        if not universe:
            raise ValueError("A-share historical factor universe is empty")

        governance = self.data_config.get("adjustment_factor_governance", {})
        target_series_version = str(
            governance.get("canonical_series_version", "a_share_event_product_v1")
        ).strip()
        if not target_series_version or len(target_series_version) > 64:
            raise ValueError("canonical_series_version must contain 1 to 64 characters")
        source_priority = list(
            governance.get("source_priority") or ["akshare", "tdx_xdxr", "baostock"]
        )
        parameters = {
            "start_date": normalized_start, "end_date": normalized_end,
            "exchanges": normalized_exchanges, "instrument_ids": sorted(normalized_ids),
            "source": normalized_source, "dry_run": bool(dry_run), "resume": bool(resume),
            "chunk_size": chunk_size, "request_interval_seconds": request_interval_seconds,
            "build_canonical": bool(build_canonical), "series_version": target_series_version,
        }
        identity = hashlib.sha256(json.dumps(
            {
                key: value.isoformat() if isinstance(value, date) else value
                for key, value in parameters.items() if key not in {"resume", "dry_run"}
            },
            sort_keys=True,
        ).encode("utf-8")).hexdigest()[:16]
        checkpoint_store = AShareBackfillCheckpointStore(self.data_config.get("data_dir", "data"))
        resolved_checkpoint_id = checkpoint_id or f"a_share_factor_{identity}"
        staging_suffix = f"__staging__{identity}"
        staging_series_version = (
            f"{target_series_version[:64 - len(staging_suffix)]}{staging_suffix}"
        )
        target_ids = [item["instrument_id"] for item in universe]
        existing_observations = await self.db_ops.list_adjustment_factor_observations(
            instrument_ids=target_ids, sources=[normalized_source],
            start_date=normalized_start, end_date=normalized_end,
        )
        existing_snapshot_statuses = (
            await self.db_ops.list_adjustment_factor_instrument_statuses(
                series_version=SINA_FACTOR_SNAPSHOT_SERIES, instrument_ids=target_ids
            )
            if normalized_source == "akshare" else []
        )
        valid_snapshot_ids = {
            str(row.get("instrument_id") or "").strip()
            for row in existing_snapshot_statuses
            if str(row.get("coverage_status") or "").strip()
            in {"complete_with_events", "complete_no_events"}
            and (date_from_any(row.get("start_date")) is not None
                 and date_from_any(row.get("start_date")) <= normalized_start)
            and (date_from_any(row.get("end_date")) is not None
                 and date_from_any(row.get("end_date")) >= normalized_end)
        }
        checkpoint_parameters = {key: value for key, value in parameters.items() if key != "dry_run"}
        checkpoint = None
        stage: Dict[str, Any] = {"completed_instruments": [], "empty_instruments": [], "errors": []}
        completed: set[str] = set()
        if not dry_run:
            checkpoint = (
                checkpoint_store.load(resolved_checkpoint_id, checkpoint_parameters)
                if resume else None
            )
            if checkpoint is None:
                checkpoint = checkpoint_store.initialize(
                    resolved_checkpoint_id, checkpoint_parameters, universe
                )
            stage = checkpoint.setdefault("stages", {}).setdefault(
                "factor_governance",
                {"completed_instruments": [], "empty_instruments": [], "errors": []},
            )
            completed = set(stage.get("completed_instruments") or []) if resume else set()
            if normalized_source == "akshare":
                completed &= valid_snapshot_ids
                stage["completed_instruments"] = sorted(completed)
            stage["errors"] = [
                error for error in (stage.get("errors") or [])
                if error.get("instrument_id") not in completed
            ]
        pending = [item for item in universe if item["instrument_id"] not in completed]

        result: Dict[str, Any] = {
            "status": "dry_run" if dry_run else "running",
            "dry_run": bool(dry_run),
            "checkpoint_id": resolved_checkpoint_id,
            "parameters": {
                **parameters,
                "start_date": normalized_start.isoformat(),
                "end_date": normalized_end.isoformat(),
            },
            "universe": {
                "instrument_count": len(universe),
                "completed_count": len(completed),
                "pending_count": len(pending),
            },
            "observations": {
                "existing_rows": len(existing_observations),
                "existing_instruments": len({row["instrument_id"] for row in existing_observations}),
            },
            "canonical": {},
            "target_series_version": target_series_version,
            "staging_series_version": staging_series_version,
        }
        if dry_run:
            return result

        source_instance = self.source_factory._find_source_by_base_name(normalized_source) or (
            await self.source_factory.ensure_source_ready(normalized_source)
            if hasattr(self.source_factory, "ensure_source_ready") else None
        )
        if source_instance is None:
            result.update({"status": "failed", "errors": [f"source unavailable: {normalized_source}"]})
            return result

        counters = {
            "requested_instruments": 0,
            "completed_instruments": len(completed),
            "empty_instruments": len(set(stage.get("empty_instruments") or [])),
            "observation_inserted": 0,
            "observation_changed": 0,
            "observation_unchanged": 0,
            "errors": 0,
        }
        for index, item in enumerate(pending, start=1):
            instrument_id = item["instrument_id"]
            stage["errors"] = [
                error for error in (stage.get("errors") or [])
                if error.get("instrument_id") != instrument_id
            ]
            try:
                counters["requested_instruments"] += 1
                requested_start = datetime.combine(normalized_start, datetime.min.time())
                requested_end = datetime.combine(normalized_end, datetime.max.time())
                provider_profile = SINA_FACTOR_SOURCE_PROFILE if normalized_source == "akshare" else ""
                source_kwargs: Dict[str, Any] = {}
                if normalized_source == "akshare":
                    listed_date = date_from_any(item.get("listed_date"))
                    source_kwargs["required_coverage_start_date"] = (
                        max(normalized_start, listed_date)
                        if listed_date is not None else normalized_start
                    )
                factors = await source_instance.get_adjustment_factors(
                    instrument_id, item["symbol"], requested_start, requested_end, **source_kwargs
                )
                if factors is None:
                    raise RuntimeError("source returned indeterminate factor response")
                observations = normalize_source_path(
                    factors,
                    normalization_version=str(
                        governance.get("normalization_version", "event_ratio_v1")
                    ),
                )
                observed_sources = {str(row.get("source") or "").lower() for row in observations}
                if observed_sources - {normalized_source}:
                    raise RuntimeError(
                        f"source identity mismatch: expected {normalized_source}, "
                        f"got {sorted(observed_sources)}"
                    )
                if normalized_source == "akshare" and any(
                    str(row.get("source_profile") or "").strip() != SINA_FACTOR_SOURCE_PROFILE
                    for row in observations
                ):
                    raise RuntimeError("Sina factor snapshot contains an unexpected profile")
                snapshot_payload = {
                    "instrument_id": instrument_id,
                    "source_profile": provider_profile,
                    "start_date": normalized_start.isoformat(),
                    "end_date": normalized_end.isoformat(),
                    "events": [
                        {"ex_date": str(row.get("ex_date") or ""), "normalized_factor": row.get("normalized_factor")}
                        for row in observations
                    ],
                }
                snapshot_digest = hashlib.sha256(
                    json.dumps(snapshot_payload, ensure_ascii=True, default=str, sort_keys=True).encode("utf-8")
                ).hexdigest()[:20]
                snapshot_run_id = f"factor_snapshot_{snapshot_digest}"
                if normalized_source == "akshare":
                    write_stats = await self.db_ops.save_adjustment_factor_provider_snapshot(
                        observations,
                        instrument_id=instrument_id,
                        source=normalized_source,
                        source_profile=provider_profile,
                        status_source=SINA_FACTOR_STATUS_SOURCE,
                        series_version=SINA_FACTOR_SNAPSHOT_SERIES,
                        coverage_status="complete_with_events" if observations else "complete_no_events",
                        start_date=normalized_start,
                        end_date=normalized_end,
                        ingestion_run_id=snapshot_run_id,
                    )
                else:
                    write_stats = await self.db_ops.save_adjustment_factor_observations(
                        observations, ingestion_run_id=snapshot_run_id
                    )
                processed_observations = sum(
                    int(write_stats.get(key, 0)) for key in ("inserted", "changed", "unchanged")
                )
                if int(write_stats.get("failed", 0)) > 0 or processed_observations != len(observations):
                    raise RuntimeError(
                        f"source observation persistence incomplete: "
                        f"expected={len(observations)} stats={write_stats}"
                    )
                if normalized_source == "akshare" and int(write_stats.get("status_saved", 0)) != 1:
                    raise RuntimeError("AkShare provider snapshot status persistence incomplete")
                for key in ("inserted", "changed", "unchanged"):
                    counters[f"observation_{key}"] += int(write_stats.get(key, 0))
                if not observations:
                    stage["empty_instruments"] = sorted(
                        set(stage.get("empty_instruments") or []) | {instrument_id}
                    )
                else:
                    stage["empty_instruments"] = sorted(
                        set(stage.get("empty_instruments") or []) - {instrument_id}
                    )
                stage["completed_instruments"] = sorted(
                    set(stage.get("completed_instruments") or []) | {instrument_id}
                )
                completed.add(instrument_id)
                counters["completed_instruments"] += 1
            except Exception as exc:
                stage.setdefault("errors", []).append({"instrument_id": instrument_id, "reason": str(exc)})
            counters["empty_instruments"] = len(stage.get("empty_instruments") or [])
            counters["errors"] = len(stage.get("errors") or [])
            assert checkpoint is not None
            checkpoint_store.save(checkpoint)
            if index % chunk_size == 0:
                logger.info(
                    "[AdjustmentFactorService] A-share factor rebuild progress: %d/%d completed=%d errors=%d",
                    index, len(pending), counters["completed_instruments"], counters["errors"],
                )
            if request_interval_seconds:
                await asyncio.sleep(request_interval_seconds)

        observation_rows = await self.db_ops.list_adjustment_factor_observations(
            instrument_ids=target_ids, sources=[normalized_source],
            start_date=normalized_start, end_date=normalized_end,
        )
        snapshot_statuses = (
            await self.db_ops.list_adjustment_factor_instrument_statuses(
                series_version=SINA_FACTOR_SNAPSHOT_SERIES, instrument_ids=target_ids
            )
            if normalized_source == "akshare" else []
        )
        current_snapshot_by_instrument: Dict[str, Any] = {}
        if normalized_source == "akshare":
            current_snapshot_by_instrument = {
                str(row.get("instrument_id") or "").strip(): row
                for row in snapshot_statuses
                if str(row.get("coverage_status") or "").strip()
                in {"complete_with_events", "complete_no_events"}
                and (date_from_any(row.get("start_date")) is not None
                     and date_from_any(row.get("start_date")) <= normalized_start)
                and (date_from_any(row.get("end_date")) is not None
                     and date_from_any(row.get("end_date")) >= normalized_end)
            }
            observation_rows = [
                row for row in observation_rows
                if (snapshot := current_snapshot_by_instrument.get(
                    str(row.get("instrument_id") or "").strip()
                )) is not None
                and str(row.get("ingestion_run_id") or "").strip()
                == str(snapshot.get("ingestion_run_id") or "").strip()
                and str(row.get("source_profile") or "").strip() == SINA_FACTOR_SOURCE_PROFILE
                and str(snapshot.get("source") or "").strip() == SINA_FACTOR_STATUS_SOURCE
            ]
        provider_profile_counts = (
            {SINA_FACTOR_SOURCE_PROFILE: len(current_snapshot_by_instrument)}
            if normalized_source == "akshare" else {}
        )
        canonical_rows, canonical_summary = build_canonical_series(
            observation_rows,
            series_version=staging_series_version,
            source_priority=source_priority,
            target_instruments=target_ids,
            completed_sources={normalized_source: sorted(completed)},
        )

        legacy_rows: List[Dict[str, Any]] = []
        tdx_rows: List[Dict[str, Any]] = []
        for offset in range(0, len(target_ids), 500):
            chunk = target_ids[offset : offset + 500]
            placeholders = ", ".join(f":id_{index}" for index in range(len(chunk)))
            query_parameters: Dict[str, Any] = {
                f"id_{index}": instrument_id for index, instrument_id in enumerate(chunk)
            }
            query_parameters.update({
                "start_date": normalized_start.isoformat(),
                "end_date": normalized_end.isoformat(),
            })
            legacy_rows.extend(await self.db_ops.execute_read_query(
                f"""
                SELECT instrument_id, date(ex_date) AS ex_date,
                       factor, cumulative_factor, source
                FROM adjustment_factors
                WHERE instrument_id IN ({placeholders})
                  AND date(ex_date) BETWEEN :start_date AND :end_date
                ORDER BY instrument_id, ex_date
                """,
                query_parameters,
            ))
            tdx_rows.extend(await self.db_ops.execute_read_query(
                f"""
                SELECT instrument_id, date(ex_date) AS ex_date,
                       factor, cumulative_factor, validation_result
                FROM adjustment_factors_tdx
                WHERE instrument_id IN ({placeholders})
                  AND date(ex_date) BETWEEN :start_date AND :end_date
                  AND factor IS NOT NULL
                  AND factor > 0
                  AND (COALESCE(validation_result, '') NOT LIKE 'pending_%'
                       OR validation_result = 'pending_cumulative_missing_pre_close')
                ORDER BY instrument_id, ex_date
                """,
                query_parameters,
            ))

        sessions_by_exchange: Dict[str, List[date]] = {}
        for exchange in normalized_exchanges:
            calendar_rows = await self.db_ops.get_trading_calendar_records(
                exchange, normalized_start - timedelta(days=14), normalized_end + timedelta(days=14)
            )
            sessions_by_exchange[exchange] = [
                parsed_date for row in calendar_rows
                if row.get("is_trading_day")
                if (parsed_date := date_from_any(row.get("date"))) is not None
            ]

        event_reconciliation = reconcile_factor_events(
            canonical_rows, tdx_rows,
            sessions_by_exchange=sessions_by_exchange,
            factor_tolerance_pct=float(
                governance.get("quality_thresholds", {}).get("max_tdx_factor_error_pct", 0.5)
            ),
        )
        incomplete_tdx_paths = {
            row["instrument_id"] for row in tdx_rows
            if row.get("validation_result") == "pending_cumulative_missing_pre_close"
        }
        tdx_event_product_rows = build_event_product_path(
            row for row in tdx_rows if row["instrument_id"] not in incomplete_tdx_paths
        )
        tdx_path_comparison = compare_normalized_cumulative_paths(
            canonical_rows, tdx_event_product_rows
        )
        legacy_path_comparison = compare_normalized_cumulative_paths(canonical_rows, legacy_rows)
        legacy_transition_metrics = source_transition_metrics(legacy_rows)

        coverage_ratio = len(completed) / len(universe) if universe else 1.0
        thresholds = governance.get("quality_thresholds", {})
        conflict_ratio = (
            canonical_summary["conflict_count"] / canonical_summary["row_count"]
            if canonical_summary["row_count"] else 0.0
        )
        from utils.config_manager import config_manager

        full_market_parameters = (
            not normalized_ids
            and set(normalized_exchanges) == set(config_manager.get_exchange_rules().a_share_exchanges)
            and normalized_start <= date(1990, 12, 19)
        )
        latest_trading_dates: Dict[str, Optional[date]] = {}
        if full_market_parameters:
            for exchange in normalized_exchanges:
                latest_trading_dates[exchange] = date_from_any(
                    await self.db_ops.get_previous_trading_day(exchange, date.today() + timedelta(days=1))
                )
        full_market_scope = (
            full_market_parameters
            and all(latest_trading_dates.values())
            and normalized_end >= max(
                trading_date for trading_date in latest_trading_dates.values()
                if trading_date is not None
            )
        )
        tdx_discrepancy_ratio = event_reconciliation.get("discrepancy_ratio")
        tdx_adjusted_error = tdx_path_comparison.get("max_adjusted_price_error_pct")
        quality_gates = {
            "full_market_scope": full_market_scope,
            "coverage": coverage_ratio >= float(thresholds.get("min_instrument_coverage_ratio", 0.99)),
            "source_internal_consistency": conflict_ratio <= float(thresholds.get("max_conflict_ratio", 0.001)),
            "tdx_event_reconciliation": (
                tdx_discrepancy_ratio is not None
                and tdx_discrepancy_ratio <= float(thresholds.get("max_tdx_discrepancy_ratio", 0.02))
            ),
            "tdx_adjusted_price_equivalence": (
                tdx_adjusted_error is not None
                and tdx_adjusted_error <= float(
                    thresholds.get(
                        "max_tdx_adjusted_price_error_pct",
                        thresholds.get("warning_cumulative_error_pct", 0.5),
                    )
                )
            ),
            "no_download_errors": counters["errors"] == 0,
        }
        promotion_eligible = all(quality_gates.values())
        combined_samples = [
            *(canonical_summary.get("samples") or []),
            *(event_reconciliation.get("samples") or []),
            *(tdx_path_comparison.get("samples") or []),
            *(legacy_path_comparison.get("samples") or []),
        ][:20]
        canonical_summary.update({
            "status": "success" if promotion_eligible else "partial",
            "source_priority": source_priority,
            "start_date": normalized_start.isoformat(),
            "end_date": normalized_end.isoformat(),
            "coverage_ratio": coverage_ratio,
            "conflict_ratio": conflict_ratio,
            "event_reconciliation": event_reconciliation,
            "tdx_adjusted_price_comparison": tdx_path_comparison,
            "legacy_adjusted_price_comparison": legacy_path_comparison,
            "legacy_source_transition_metrics": legacy_transition_metrics,
            "max_cumulative_error_pct": tdx_adjusted_error,
            "quality_gates": quality_gates,
            "latest_trading_dates": {
                exchange: trading_date.isoformat() if trading_date else None
                for exchange, trading_date in latest_trading_dates.items()
            },
            "samples": combined_samples,
            "promotion_eligible": promotion_eligible,
            "target_series_version": target_series_version,
            "staging_series_version": staging_series_version,
        })
        candidate_write_success = True
        if build_canonical:
            event_counts: Dict[str, int] = {}
            for row in canonical_rows:
                instrument_id = str(row.get("instrument_id") or "")
                event_counts[instrument_id] = event_counts.get(instrument_id, 0) + 1
            instrument_status_rows = [{
                "instrument_id": item["instrument_id"],
                "source": normalized_source,
                "coverage_status": (
                    "complete_with_events"
                    if item["instrument_id"] in completed and event_counts.get(item["instrument_id"], 0) > 0
                    else "complete_no_events" if item["instrument_id"] in completed
                    else "incomplete"
                ),
                "event_count": event_counts.get(item["instrument_id"], 0),
                "start_date": normalized_start,
                "end_date": normalized_end,
                "ingestion_run_id": resolved_checkpoint_id,
            } for item in universe]
            canonical_summary["saved_rows"] = await self.db_ops.replace_canonical_adjustment_factors(
                canonical_rows, series_version=staging_series_version, instrument_ids=target_ids
            )
            canonical_summary["saved_instrument_statuses"] = (
                await self.db_ops.replace_adjustment_factor_instrument_statuses(
                    instrument_status_rows, series_version=staging_series_version, instrument_ids=target_ids
                )
            )
            candidate_write_success = (
                canonical_summary["saved_rows"] == len(canonical_rows)
                and canonical_summary["saved_instrument_statuses"] == len(instrument_status_rows)
            )
            blocking_quality_gates = {
                "full_market_scope": bool(quality_gates.get("full_market_scope")),
                "no_cninfo_pending_factor_events": bool(
                    quality_gates.get("coverage") and quality_gates.get("no_download_errors")
                ),
                "no_historical_factor_gaps": bool(quality_gates.get("coverage")),
                "no_unverified_tdx_fallback": bool(quality_gates.get("tdx_event_reconciliation")),
                "no_blocked_selection_segments": bool(
                    quality_gates.get("source_internal_consistency")
                    and quality_gates.get("tdx_adjusted_price_equivalence")
                ),
                "candidate_write_success": candidate_write_success,
            }
            staging_report = {
                **canonical_summary,
                "status": "validated_staging" if promotion_eligible and candidate_write_success else "partial",
                "blocking_quality_gates": blocking_quality_gates,
                "candidate_promotion_eligible": promotion_eligible and candidate_write_success,
                "blocked_segment_count": 0,
                "promotion_eligible": False,
            }
            await self.db_ops.upsert_adjustment_factor_series_status(staging_series_version, staging_report)
            canonical_summary["promotion_eligible"] = promotion_eligible and candidate_write_success
            canonical_summary["status"] = "success" if canonical_summary["promotion_eligible"] else "partial"
            canonical_summary["status_persisted"] = True
            canonical_summary["promoted"] = False
            if staging_report["candidate_promotion_eligible"]:
                self.state_machine.assert_can_promote(
                    CorporateActionStage.REVIEW,
                    candidate_key=target_series_version,
                    approved=True,
                    reason="governance_quality_gates_passed",
                )
                self.state_machine.record_transition(
                    CorporateActionStage.REVIEW,
                    CorporateActionStage.CANONICAL_PROMOTION,
                    candidate_key=target_series_version,
                    approved=True,
                    reason="governance_quality_gates_passed",
                )
                canonical_summary["promotion_result"] = (
                    await self.db_ops.promote_canonical_adjustment_factor_series(
                        staging_series_version=staging_series_version,
                        target_series_version=target_series_version,
                        report=canonical_summary,
                    )
                )
                canonical_summary["promoted"] = True
                self.state_machine.record_transition(
                    CorporateActionStage.CANONICAL_PROMOTION,
                    CorporateActionStage.FACTOR_REBUILD,
                    candidate_key=target_series_version,
                    promoted=True,
                    reason="canonical_series_promoted",
                )
        result["observations"] = counters
        result["observations"].update({
            "provider_profile_counts": provider_profile_counts,
            "provider_failure_instruments": counters["errors"],
        })
        result["canonical"] = canonical_summary
        result["status"] = "success" if promotion_eligible and candidate_write_success else "partial"
        result["universe"]["completed_count"] = len(completed)
        result["universe"]["pending_count"] = len(universe) - len(completed)
        assert checkpoint is not None
        checkpoint_store.save(checkpoint)
        self.invalidate_factor_cache()
        return result
