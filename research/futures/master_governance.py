"""Futures master-data governance service."""

from __future__ import annotations

import time

from dataclasses import asdict
from typing import (
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
)

from research.futures.constants import (
    FUTURES_CALENDAR_QUALITY_RANK,
    logger,
)
from research.futures.master_discovery import FuturesMasterDiscoveryGovernanceService
from research.futures.models import (
    FuturesContract,
    FuturesInstrument,
    FuturesMasterDiscoveryCandidate,
    FuturesSeries,
    FuturesUniverseSelection,
)
from research.futures.policies import (
    _contract_spec_from_instrument_metadata,
    _contract_spec_metadata,
    _date_key,
    _date_key_or_none,
    _metadata_with_governed_lifecycle,
    _metadata_with_observed_contract_lifecycle,
    _metric_delta,
    _provider_metrics_for_exchange,
    infer_contract_month,
    make_futures_contract_id,
    make_futures_series_id,
)
from research.futures.registry import _configured_futures_exchanges
from research.futures.repository import FuturesStorageManager
from research.futures.universe import FuturesUniverseSelector
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time


class FuturesMasterGovernanceService:
    """Govern futures root instruments, series, and contracts before price sync."""

    domain = "futures_master_governance"
    source_profile = "exchange_official_daily_contract_discovery"

    def __init__(
        self,
        storage: FuturesStorageManager,
        research_config: ResearchConfig,
        module_cfg: Optional[Dict[str, Any]] = None,
        *,
        official_provider: Optional[Any] = None,
    ):
        self.storage = storage
        self.research_config = research_config
        self.module_cfg = module_cfg or research_config.modules.get("commodity_market_data", {})
        self.official_provider = official_provider
        master_cfg = self.module_cfg.get("master_data") if isinstance(self.module_cfg, dict) else {}
        if not isinstance(master_cfg, dict):
            master_cfg = {}
        try:
            self.progress_log_every = max(1, int(master_cfg.get("progress_log_every", 250)))
        except (TypeError, ValueError):
            self.progress_log_every = 250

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

        requested_exchanges = sorted({str(item).upper() for item in scope_selection.exchanges})
        if len(requested_exchanges) != 1:
            return self._blocked(
                reason=f"futures_master_governance_requires_single_exchange: {','.join(requested_exchanges)}",
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
        )
        exchange = requested_exchanges[0]
        supported_exchanges = self._supported_official_exchanges()
        unsupported = [item for item in requested_exchanges if item not in supported_exchanges]
        if unsupported:
            return self._blocked(
                reason=f"unsupported_futures_master_governance_exchange: {','.join(unsupported)}",
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )

        selected_instrument_ids = {item.upper() for item in scope_selection.instrument_ids}
        selected_series_ids = {item.upper() for item in scope_selection.series_ids}
        instruments = [
            item for item in universe_selector.instruments
            if item.instrument_id.upper() in selected_instrument_ids and item.exchange.upper() == exchange
        ]
        series = [
            item for item in universe_selector.series
            if item.series_id.upper() in selected_series_ids and item.instrument_id.upper() in selected_instrument_ids
        ]
        if not instruments:
            return self._blocked(
                reason=f"empty_{exchange.lower()}_master_governance_scope",
                scope_selection=scope_selection,
                start_date=start_date,
                end_date=end_date,
                dry_run=dry_run,
            )

        start = _date_key(start_date or self._default_contract_discovery_start(exchange))
        end = _date_key(end_date or get_shanghai_time().date())
        verified_days = self._verified_trading_days(exchange=exchange, start_date=start, end_date=end)
        if max_days:
            verified_days = verified_days[: max(1, int(max_days))]
        if not verified_days:
            return self._blocked(
                reason=f"missing_verified_{exchange.lower()}_trading_calendar_coverage",
                scope_selection=scope_selection,
                start_date=start,
                end_date=end,
                dry_run=dry_run,
            )
        logger.info(
            "[FuturesMasterGovernance] start exchange=%s start=%s end=%s dry_run=%s "
            "verified_trading_days=%s first=%s last=%s instruments=%s series=%s max_days=%s",
            exchange,
            start,
            end,
            dry_run,
            len(verified_days),
            verified_days[0],
            verified_days[-1],
            len(instruments),
            len(series),
            max_days,
        )

        result = {
            "status": "success",
            "domain": self.domain,
            "exchange": exchange,
            "source_profile": self.source_profile,
            "start_date": start,
            "end_date": end,
            "dry_run": dry_run,
            "scope_selection": scope_selection.as_dict(),
            "calendar": {
                "verified_trading_days": len(verified_days),
                "first_trade_date": verified_days[0],
                "last_trade_date": verified_days[-1],
                "truncated_by_max_days": bool(max_days),
            },
            "counts": {
                "initial_instruments": len(instruments),
                "initial_series": len(series),
                "instruments": len(instruments),
                "series": len(series),
                "refreshed_instruments": 0,
                "refreshed_series": 0,
                "contracts_discovered": 0,
                "contracts_written": 0,
                "official_request_count": 0,
                "challenge_count": 0,
                "challenge_backoff_seconds": 0.0,
                "dce_proxy_lease_count": 0,
                "dce_proxy_rotation_count": 0,
                "dce_proxy_success_count": 0,
                "dce_proxy_failure_count": 0,
                "dce_proxy_expired_count": 0,
                "dce_route_rate_limit_count": 0,
                "dce_payload_request_count": 0,
                "dce_payload_cache_hit_count": 0,
                "dce_browser_timeout_count": 0,
                "dce_circuit_break_count": 0,
                "dce_circuit_break_hit_count": 0,
                "batch_pause_count": 0,
                "batch_pause_seconds": 0.0,
                "retry_backoff_count": 0,
                "retry_backoff_seconds": 0.0,
                "task_retry_passes": 0,
                "task_retry_resolved": 0,
                "failed_trade_dates": 0,
                "auto_promoted_reprocessed_varieties": 0,
            },
            "warnings": [],
            "blockers": [],
            "contracts": [],
        }

        contracts_by_id: Dict[str, FuturesContract] = {}
        unmapped_varieties: Dict[str, int] = {}
        discovery_candidates: List[FuturesMasterDiscoveryCandidate] = []
        failed_fetches: Dict[str, str] = {}
        rows_by_trade_date: Dict[str, Sequence[Any]] = {}
        discovery_service = FuturesMasterDiscoveryGovernanceService(
            self.storage,
            self.research_config,
            self.module_cfg,
        )
        try:
            from research.providers.official_futures import (
                OfficialFuturesMarketDataProvider,
                OfficialFuturesSourceUnavailable,
            )

            provider = self.official_provider or OfficialFuturesMarketDataProvider(self.research_config)
            owns_provider = self.official_provider is None
            try:
                metrics_before = _provider_metrics_for_exchange(provider, exchange)
                logger.info(
                    "[FuturesMasterGovernance] product spec enrichment start exchange=%s instruments=%s series=%s",
                    exchange,
                    len(instruments),
                    len(series),
                )
                existing_root_symbols = sorted({
                    str(item.symbol or "").upper()
                    for item in instruments
                    if str(item.symbol or "").strip()
                })
                enrichment_cfg = (
                    discovery_service.discovery_cfg.get("official_product_spec_enrichment")
                    or {}
                )
                refresh_existing_cfg = enrichment_cfg.get(
                    "refresh_existing_on_governance_by_exchange"
                )
                refresh_existing = True
                if isinstance(refresh_existing_cfg, Mapping):
                    refresh_existing = bool(
                        refresh_existing_cfg.get(exchange, True)
                    )
                if refresh_existing:
                    discovery_service.load_official_product_specs(
                        exchange,
                        provider,
                        warnings=result["warnings"],
                        target_symbols=existing_root_symbols or None,
                    )
                    instruments, series, refresh_counts = self._refresh_existing_master_data(
                        exchange=exchange,
                        instruments=instruments,
                        series=series,
                        discovery_service=discovery_service,
                    )
                else:
                    refresh_counts = {"instruments": 0, "series": 0}
                    logger.info(
                        "[FuturesMasterGovernance] routine existing product spec refresh skipped "
                        "exchange=%s",
                        exchange,
                    )
                result["counts"]["refreshed_instruments"] = refresh_counts["instruments"]
                result["counts"]["refreshed_series"] = refresh_counts["series"]
                result["counts"]["instruments"] = len(instruments)
                result["counts"]["series"] = len(series)
                logger.info(
                    "[FuturesMasterGovernance] product spec enrichment done exchange=%s "
                    "refreshed_instruments=%s refreshed_series=%s warnings=%s",
                    exchange,
                    refresh_counts["instruments"],
                    refresh_counts["series"],
                    len(result["warnings"]),
                )
                instrument_by_symbol = {item.symbol.upper(): item for item in instruments}
                first_seen: Dict[str, str] = {}
                last_seen: Dict[str, str] = {}
                def process_rows(
                    trade_date: str,
                    rows: Sequence[Any],
                    *,
                    collect_discovery: bool = True,
                    track_unmapped: bool = True,
                ) -> None:
                    if collect_discovery:
                        discovery_candidates.extend(
                            discovery_service.discover_from_rows(
                                exchange=exchange,
                                trade_date=trade_date,
                                rows=rows,
                                known_symbols=set(instrument_by_symbol),
                            )
                        )
                    for row in rows:
                        variety = str(row.variety or "").upper()
                        instrument = instrument_by_symbol.get(variety)
                        if not instrument:
                            if track_unmapped:
                                unmapped_varieties[variety] = unmapped_varieties.get(variety, 0) + 1
                            continue
                        contract_code = str(row.contract or "").upper()
                        contract_id = make_futures_contract_id(instrument.instrument_id, contract_code)
                        first_seen.setdefault(contract_id, trade_date)
                        last_seen[contract_id] = trade_date
                        contract_spec = _contract_spec_from_instrument_metadata(instrument.metadata or {})
                        contract_multiplier = contract_spec.get("contract_multiplier")
                        tick_size = contract_spec.get("tick_size")
                        metadata_limitations = [
                            "listing_date_not_available_from_daily_quote",
                            "last_trade_date_not_available_from_daily_quote",
                        ]
                        contract_quality_flag = "official_daily_discovered_with_product_spec"
                        if contract_multiplier is None and tick_size is None:
                            metadata_limitations.append("contract_spec_not_available_from_daily_quote")
                            contract_quality_flag = "official_daily_discovered_partial"
                        else:
                            metadata_limitations.append("contract_spec_from_instrument_master")
                        contracts_by_id[contract_id] = FuturesContract(
                            contract_id=contract_id,
                            instrument_id=instrument.instrument_id,
                            exchange=exchange,
                            exchange_contract_code=contract_code,
                            contract_month=infer_contract_month(
                                contract_code,
                                exchange=exchange,
                                trade_date=trade_date,
                            ),
                            delivery_month=infer_contract_month(
                                contract_code,
                                exchange=exchange,
                                trade_date=trade_date,
                            ),
                            contract_multiplier=contract_multiplier,
                            tick_size=tick_size,
                            currency=instrument.currency,
                            unit=instrument.unit,
                            active=True,
                            source="exchange_official",
                            quality_flag=contract_quality_flag,
                            metadata={
                                "source_profile": self.source_profile,
                                "source_interface": row.source_interface,
                                "first_observed_trade_date": first_seen.get(contract_id),
                                "last_observed_trade_date": last_seen.get(contract_id),
                                "metadata_limitations": metadata_limitations,
                                "contract_spec_source": (
                                    "instrument_master_governance"
                                    if contract_multiplier is not None or tick_size is not None
                                    else ""
                                ),
                            },
                        )
                for day_index, trade_date in enumerate(verified_days, start=1):
                    try:
                        result["counts"]["official_request_count"] += 1
                        rows = provider.fetch_exchange_contract_bars_sync(exchange, trade_date)
                    except OfficialFuturesSourceUnavailable as exc:
                        failed_fetches[trade_date] = str(exc)
                        logger.warning(
                            "[FuturesMasterGovernance] official contract discovery failed exchange=%s "
                            "trade_date=%s index=%s/%s error=%s",
                            exchange,
                            trade_date,
                            day_index,
                            len(verified_days),
                            exc,
                        )
                        continue
                    rows_by_trade_date[trade_date] = rows
                    process_rows(trade_date, rows)
                    if day_index == 1 or day_index % self.progress_log_every == 0 or day_index == len(verified_days):
                        logger.info(
                            "[FuturesMasterGovernance] progress exchange=%s scanned=%s/%s trade_date=%s "
                            "contracts=%s unknown_varieties=%s discovery_candidates=%s failed_dates=%s requests=%s",
                            exchange,
                            day_index,
                            len(verified_days),
                            trade_date,
                            len(contracts_by_id),
                            len(unmapped_varieties),
                            len(discovery_candidates),
                            len(failed_fetches),
                            result["counts"]["official_request_count"],
                        )
                retry_cfg = self._contract_discovery_retry_config()
                retry_pass_limit = int(retry_cfg["retry_passes"])
                retry_pause_seconds = float(retry_cfg["retry_pause_seconds"])
                for retry_pass in range(1, retry_pass_limit + 1):
                    if not failed_fetches:
                        break
                    if retry_pause_seconds > 0:
                        logger.info(
                            "[FuturesMasterGovernance] retry pause exchange=%s pass=%s failed_dates=%s pause_seconds=%s",
                            exchange,
                            retry_pass,
                            len(failed_fetches),
                            retry_pause_seconds,
                        )
                        time.sleep(retry_pause_seconds)
                    result["counts"]["task_retry_passes"] = retry_pass
                    retry_dates = list(failed_fetches)
                    logger.info(
                        "[FuturesMasterGovernance] retry start exchange=%s pass=%s dates=%s first=%s last=%s",
                        exchange,
                        retry_pass,
                        len(retry_dates),
                        retry_dates[0] if retry_dates else None,
                        retry_dates[-1] if retry_dates else None,
                    )
                    pass_resolved = 0
                    for retry_index, trade_date in enumerate(retry_dates, start=1):
                        try:
                            result["counts"]["official_request_count"] += 1
                            rows = provider.fetch_exchange_contract_bars_sync(exchange, trade_date)
                        except OfficialFuturesSourceUnavailable as exc:
                            failed_fetches[trade_date] = str(exc)
                            logger.warning(
                                "[FuturesMasterGovernance] retry failed exchange=%s pass=%s "
                                "index=%s/%s trade_date=%s error=%s",
                                exchange,
                                retry_pass,
                                retry_index,
                                len(retry_dates),
                                trade_date,
                                exc,
                            )
                            continue
                        rows_by_trade_date[trade_date] = rows
                        process_rows(trade_date, rows)
                        failed_fetches.pop(trade_date, None)
                        result["counts"]["task_retry_resolved"] += 1
                        pass_resolved += 1
                    logger.info(
                        "[FuturesMasterGovernance] retry end exchange=%s pass=%s resolved=%s remaining=%s requests=%s",
                        exchange,
                        retry_pass,
                        pass_resolved,
                        len(failed_fetches),
                        result["counts"]["official_request_count"],
                    )
                for contract_id, item in list(contracts_by_id.items()):
                    metadata = dict(item.metadata)
                    metadata["first_observed_trade_date"] = first_seen.get(contract_id)
                    metadata["last_observed_trade_date"] = last_seen.get(contract_id)
                    contracts_by_id[contract_id] = FuturesContract(**{**asdict(item), "metadata": metadata})
                if unmapped_varieties and discovery_candidates:
                    logger.info(
                        "[FuturesMasterGovernance] unknown varieties detected exchange=%s varieties=%s "
                        "candidates=%s refresh_specs=True",
                        exchange,
                        sorted(unmapped_varieties.items())[:20],
                        len(discovery_candidates),
                    )
                    discovery_service.load_official_product_specs(
                        exchange,
                        provider,
                        warnings=result["warnings"],
                        target_symbols=sorted(unmapped_varieties),
                        refresh=True,
                    )
                    adapter = discovery_service.adapter_for_exchange(exchange)
                    if adapter is not None:
                        discovery_candidates = [
                            adapter.enrich_candidate(candidate)
                            for candidate in discovery_candidates
                        ]
                    logger.info(
                        "[FuturesMasterGovernance] unknown varieties enrichment done exchange=%s candidates=%s",
                        exchange,
                        len(discovery_candidates),
                    )
                metrics_after = _provider_metrics_for_exchange(provider, exchange)
                source_metrics = _metric_delta(metrics_before, metrics_after)
                result["counts"]["challenge_count"] = int(source_metrics.get("challenge_count", 0))
                result["counts"]["challenge_backoff_seconds"] = float(
                    source_metrics.get("challenge_backoff_seconds", 0.0)
                )
                for metric_key in (
                    "dce_proxy_lease_count",
                    "dce_proxy_rotation_count",
                    "dce_proxy_success_count",
                    "dce_proxy_failure_count",
                    "dce_proxy_expired_count",
                    "dce_route_rate_limit_count",
                    "dce_payload_request_count",
                    "dce_payload_cache_hit_count",
                    "dce_browser_timeout_count",
                    "dce_circuit_break_count",
                    "dce_circuit_break_hit_count",
                ):
                    result["counts"][metric_key] = int(source_metrics.get(metric_key, 0))
                result["counts"]["batch_pause_count"] = int(source_metrics.get("batch_pause_count", 0))
                result["counts"]["batch_pause_seconds"] = float(source_metrics.get("batch_pause_seconds", 0.0))
                result["counts"]["retry_backoff_count"] = int(source_metrics.get("retry_backoff_count", 0))
                result["counts"]["retry_backoff_seconds"] = float(source_metrics.get("retry_backoff_seconds", 0.0))
            finally:
                if owns_provider:
                    provider.close()
        except Exception as exc:
            return self._blocked(
                reason=f"{exchange.lower()}_contract_discovery_failed: {exc}",
                scope_selection=scope_selection,
                start_date=start,
                end_date=end,
                dry_run=dry_run,
            )
        if failed_fetches:
            result["counts"]["failed_trade_dates"] = len(failed_fetches)
            result["warnings"].extend(
                {
                    "trade_date": trade_date,
                    "reason": reason,
                }
                for trade_date, reason in sorted(failed_fetches.items())
            )
            contracts = sorted(contracts_by_id.values(), key=lambda item: item.contract_id)
            result["counts"]["contracts_discovered"] = len(contracts)
            result["contracts"] = [
                {
                    "contract_id": item.contract_id,
                    "instrument_id": item.instrument_id,
                    "exchange_contract_code": item.exchange_contract_code,
                    "contract_month": item.contract_month,
                    "first_observed_trade_date": item.metadata.get("first_observed_trade_date"),
                    "last_observed_trade_date": item.metadata.get("last_observed_trade_date"),
                }
                for item in contracts[:50]
            ]
            failed_dates = sorted(failed_fetches)
            blocker = (
                f"incomplete_{exchange.lower()}_contract_discovery:"
                + ",".join(failed_dates)
            )
            result["status"] = "blocked"
            result["blockers"].append(blocker)
            result["reason"] = blocker
            logger.warning(
                "[FuturesMasterGovernance] blocked incomplete official discovery exchange=%s "
                "failed_dates=%s contracts_discovered=%s writes_suppressed=True",
                exchange,
                failed_dates,
                len(contracts),
            )
            return result

        if unmapped_varieties:
            logger.info(
                "[FuturesMasterGovernance] discovery promotion start exchange=%s dry_run=%s "
                "unknown_varieties=%s candidates=%s",
                exchange,
                dry_run,
                sorted(unmapped_varieties.items())[:20],
                len(discovery_candidates),
            )
            discovery_result = discovery_service.persist_and_promote(
                discovery_candidates,
                dry_run=dry_run,
            )
            remapped_symbols: set[str] = set()
            if not dry_run and discovery_result.get("auto_promoted"):
                refreshed = {
                    str(item.get("symbol") or "").upper(): item
                    for item in self.storage.list_instruments(active_only=True)
                    if str(item.get("exchange") or "").upper() == exchange
                }
                for symbol in sorted(unmapped_varieties):
                    row = refreshed.get(symbol)
                    if not row:
                        continue
                    instrument = FuturesInstrument(
                        instrument_id=str(row["instrument_id"]),
                        symbol=str(row["symbol"]),
                        name=str(row.get("name") or ""),
                        exchange=str(row.get("exchange") or exchange),
                        category=str(row.get("category") or ""),
                        currency=str(row.get("currency") or "CNY"),
                        unit=str(row.get("unit") or ""),
                        priority=str(row.get("priority") or "P0"),
                        active=bool(row.get("active", True)),
                        source_profiles=list(row.get("source_profiles") or []),
                        metadata=dict(row.get("metadata") or {}),
                    )
                    instrument_by_symbol[symbol] = instrument
                    instruments.append(instrument)
                    series.append(
                        FuturesSeries(
                            series_id=make_futures_series_id(instrument.instrument_id),
                            instrument_id=instrument.instrument_id,
                            symbol=f"{instrument.symbol}0",
                            series_type="main_continuous",
                            source_profile="akshare_futures",
                            source="akshare",
                            source_mode="direct",
                            source_interface="futures_zh_daily_sina",
                            construction_method="source_native",
                            currency=instrument.currency,
                            unit=instrument.unit,
                            priority=instrument.priority,
                            active=True,
                            metadata={"master_discovery_id": instrument.metadata.get("master_discovery_id")},
                        )
                    )
                    remapped_symbols.add(symbol)
                if remapped_symbols:
                    for trade_date, rows in rows_by_trade_date.items():
                        process_rows(
                            trade_date,
                            rows,
                            collect_discovery=False,
                            track_unmapped=False,
                        )
                    unmapped_varieties = {
                        symbol: count
                        for symbol, count in unmapped_varieties.items()
                        if symbol not in remapped_symbols
                    }
                    result["counts"]["auto_promoted_reprocessed_varieties"] = len(remapped_symbols)
                    logger.info(
                        "[FuturesMasterGovernance] auto-promoted varieties reprocessed exchange=%s varieties=%s "
                        "contracts=%s",
                        exchange,
                        sorted(remapped_symbols),
                        len(contracts_by_id),
                    )
            result["discovery"] = discovery_result
            result["counts"]["master_discovery_candidates"] = discovery_result.get("candidates_discovered", 0)
            result["counts"]["master_discovery_pending_review"] = discovery_result.get("pending_review", 0)
            result["counts"]["master_discovery_auto_promoted"] = discovery_result.get("auto_promoted", 0)
            if dry_run and discovery_result.get("auto_promoted"):
                promotion_ids = {
                    str(item.get("discovery_id") or "")
                    for item in discovery_result.get("promotion_results") or []
                    if item.get("status") == "would_promote"
                }
                merged_candidates: Dict[str, FuturesMasterDiscoveryCandidate] = {}
                for candidate in discovery_candidates:
                    existing = merged_candidates.get(candidate.discovery_id)
                    merged_candidates[candidate.discovery_id] = (
                        discovery_service._merge_candidate(existing, candidate) if existing else candidate
                    )
                remapped_symbols: set[str] = set()
                for discovery_id in sorted(promotion_ids):
                    candidate = merged_candidates.get(discovery_id)
                    if candidate is None or not discovery_service._is_auto_promotable(candidate):
                        continue
                    instrument, series_item = self._candidate_to_master_rows(candidate)
                    instrument_by_symbol[instrument.symbol.upper()] = instrument
                    instruments.append(instrument)
                    series.append(series_item)
                    remapped_symbols.add(instrument.symbol.upper())
                if remapped_symbols:
                    for trade_date, rows in rows_by_trade_date.items():
                        process_rows(
                            trade_date,
                            rows,
                            collect_discovery=False,
                            track_unmapped=False,
                        )
                    unmapped_varieties = {
                        symbol: count
                        for symbol, count in unmapped_varieties.items()
                        if symbol not in remapped_symbols
                    }
                    result["counts"]["auto_promoted_reprocessed_varieties"] = len(remapped_symbols)
                    logger.info(
                        "[FuturesMasterGovernance] dry-run auto-promoted varieties simulated exchange=%s "
                        "varieties=%s contracts=%s",
                        exchange,
                        sorted(remapped_symbols),
                        len(contracts_by_id),
                    )
            if unmapped_varieties:
                result["warnings"].append({
                    "reason": f"unmapped_{exchange.lower()}_varieties",
                    "samples": sorted(unmapped_varieties.items())[:20],
                    "discovery_candidates": discovery_result.get("candidates") or [],
                })
            if (
                discovery_service.discovery_cfg.get("strict_unknown_variety_blocking")
                and discovery_result.get("pending_review")
            ):
                result["blockers"].append("pending_futures_master_discovery_review")
                result["status"] = "blocked"
                logger.warning(
                    "[FuturesMasterGovernance] blocked by pending discovery review exchange=%s pending=%s",
                    exchange,
                    discovery_result.get("pending_review"),
                )
                return result
            logger.info(
                "[FuturesMasterGovernance] discovery promotion done exchange=%s candidates=%s "
                "auto_promoted=%s pending_review=%s remaining_unknown=%s",
                exchange,
                discovery_result.get("candidates_discovered", 0),
                discovery_result.get("auto_promoted", 0),
                discovery_result.get("pending_review", 0),
                len(unmapped_varieties),
            )
        contracts = sorted(contracts_by_id.values(), key=lambda item: item.contract_id)
        observed_windows_by_instrument: Dict[str, Dict[str, Any]] = {}
        for contract in contracts:
            instrument_key = str(contract.instrument_id or "").upper()
            if not instrument_key:
                continue
            metadata = dict(contract.metadata or {})
            first_observed = _date_key_or_none(metadata.get("first_observed_trade_date"))
            last_observed = _date_key_or_none(metadata.get("last_observed_trade_date"))
            window = observed_windows_by_instrument.setdefault(
                instrument_key,
                {"valid_from": None, "valid_to": None, "contract_count": 0},
            )
            if first_observed and (not window["valid_from"] or first_observed < window["valid_from"]):
                window["valid_from"] = first_observed
            if last_observed and (not window["valid_to"] or last_observed > window["valid_to"]):
                window["valid_to"] = last_observed
            window["contract_count"] = int(window.get("contract_count") or 0) + 1
        if observed_windows_by_instrument:
            updated_instruments: Dict[str, FuturesInstrument] = {}
            for item in instruments:
                instrument_key = item.instrument_id.upper()
                window = observed_windows_by_instrument.get(instrument_key)
                metadata = dict(item.metadata or {})
                if window:
                    metadata = _metadata_with_observed_contract_lifecycle(
                        metadata,
                        valid_from=window.get("valid_from"),
                        valid_to=window.get("valid_to"),
                        governance_end_date=verified_days[-1] if verified_days else end,
                        contract_count=int(window.get("contract_count") or 0),
                    )
                updated_instruments[instrument_key] = FuturesInstrument(**{**asdict(item), "metadata": metadata})
            instruments = sorted(updated_instruments.values(), key=lambda item: item.instrument_id)
        result["counts"]["contracts_discovered"] = len(contracts)
        result["contracts"] = [
            {
                "contract_id": item.contract_id,
                "instrument_id": item.instrument_id,
                "exchange_contract_code": item.exchange_contract_code,
                "contract_month": item.contract_month,
                "first_observed_trade_date": item.metadata.get("first_observed_trade_date"),
                "last_observed_trade_date": item.metadata.get("last_observed_trade_date"),
            }
            for item in contracts[:50]
        ]
        if not contracts:
            result["status"] = "blocked"
            result["blockers"].append(f"no_{exchange.lower()}_contracts_discovered")
            return result
        if result["warnings"]:
            result["status"] = "warning"

        if not dry_run:
            logger.info(
                "[FuturesMasterGovernance] write start exchange=%s instruments=%s series=%s contracts=%s",
                exchange,
                len(instruments),
                len(series),
                len(contracts),
            )
            self.storage.upsert_instruments_and_series(instruments, series)
            result["counts"]["contracts_written"] = self.storage.upsert_contracts(contracts) if contracts else 0
            final_instruments = [
                item for item in self.storage.list_instruments(active_only=True)
                if str(item.get("exchange") or "").upper() == exchange
            ]
            final_instrument_ids = {
                str(item.get("instrument_id") or "").upper()
                for item in final_instruments
            }
            final_series = [
                item for item in self.storage.list_series(active_only=True)
                if str(item.get("instrument_id") or "").upper() in final_instrument_ids
            ]
            result["counts"]["final_instruments"] = len(final_instruments)
            result["counts"]["final_series"] = len(final_series)
            logger.info(
                "[FuturesMasterGovernance] write done exchange=%s contracts_written=%s "
                "final_instruments=%s final_series=%s",
                exchange,
                result["counts"]["contracts_written"],
                result["counts"]["final_instruments"],
                result["counts"]["final_series"],
            )
        else:
            simulated_promotions = int(result["counts"].get("auto_promoted_reprocessed_varieties", 0) or 0)
            result["counts"]["final_instruments"] = (
                len(instruments)
                if simulated_promotions
                else len(instruments) + int(result["counts"].get("master_discovery_auto_promoted", 0) or 0)
            )
            result["counts"]["final_series"] = (
                len(series)
                if simulated_promotions
                else len(series) + int(result["counts"].get("master_discovery_auto_promoted", 0) or 0)
            )
            result["counts"]["would_write_instruments"] = len(instruments)
            result["counts"]["would_write_series"] = len(series)
            result["counts"]["would_write_contracts"] = len(contracts)
        logger.info(
            "[FuturesMasterGovernance] exchange done exchange=%s status=%s requests=%s "
            "contracts_discovered=%s contracts_written=%s warnings=%s challenges=%s "
            "challenge_backoff_seconds=%s batch_pauses=%s batch_pause_seconds=%s dry_run=%s",
            exchange,
            result["status"],
            result["counts"]["official_request_count"],
            result["counts"]["contracts_discovered"],
            result["counts"]["contracts_written"],
            len(result["warnings"]),
            result["counts"]["challenge_count"],
            result["counts"]["challenge_backoff_seconds"],
            result["counts"]["batch_pause_count"],
            result["counts"]["batch_pause_seconds"],
            dry_run,
        )
        return result

    @staticmethod
    def _candidate_to_master_rows(
        candidate: FuturesMasterDiscoveryCandidate,
    ) -> tuple[FuturesInstrument, FuturesSeries]:
        contract_spec = _contract_spec_metadata(
            contract_multiplier=candidate.contract_multiplier,
            tick_size=candidate.tick_size,
            source=str((candidate.evidence or {}).get("metadata_source") or "master_discovery_evidence"),
            quality_flag=str(candidate.quality_flag or ""),
        )
        metadata = {
            "master_discovery_id": candidate.discovery_id,
            "master_discovery_quality": candidate.quality_flag,
            "master_discovery_first_seen_trade_date": candidate.first_seen_trade_date,
            "master_discovery_last_seen_trade_date": candidate.last_seen_trade_date,
            "master_discovery_evidence": candidate.evidence or {},
        }
        if contract_spec:
            metadata["contract_spec"] = contract_spec
        instrument = FuturesInstrument(
            instrument_id=candidate.candidate_instrument_id,
            symbol=candidate.variety_symbol,
            name=candidate.candidate_name,
            exchange=candidate.exchange.upper(),
            category=candidate.candidate_category,
            currency=candidate.candidate_currency,
            unit=candidate.candidate_unit,
            priority="P0",
            active=True,
            source_profiles=["exchange_official", "akshare_futures"],
            metadata=_metadata_with_governed_lifecycle(metadata),
        )
        series = FuturesSeries(
            series_id=candidate.candidate_series_id or make_futures_series_id(instrument.instrument_id),
            instrument_id=instrument.instrument_id,
            symbol=f"{instrument.symbol}0",
            series_type="main_continuous",
            source_profile="akshare_futures",
            source="akshare",
            source_mode="direct",
            source_interface="futures_zh_daily_sina",
            construction_method="source_native",
            currency=instrument.currency,
            unit=instrument.unit,
            priority="P0",
            active=True,
            metadata={"master_discovery_id": candidate.discovery_id},
        )
        return instrument, series

    def _refresh_existing_master_data(
        self,
        *,
        exchange: str,
        instruments: Sequence[FuturesInstrument],
        series: Sequence[FuturesSeries],
        discovery_service: FuturesMasterDiscoveryGovernanceService,
    ) -> tuple[List[FuturesInstrument], List[FuturesSeries], Dict[str, int]]:
        adapter = discovery_service.adapter_for_exchange(exchange)
        if adapter is None:
            return list(instruments), list(series), {"instruments": 0, "series": 0}
        refreshed_by_id: Dict[str, FuturesInstrument] = {}
        changed_instrument_ids: set[str] = set()
        changed_instruments = 0
        for item in instruments:
            candidate = FuturesMasterDiscoveryCandidate(
                discovery_id=f"{exchange}:{item.symbol.upper()}:existing",
                exchange=exchange,
                variety_symbol=item.symbol.upper(),
                candidate_instrument_id=item.instrument_id,
                candidate_series_id=make_futures_series_id(item.instrument_id),
                candidate_name=item.name,
                candidate_category=item.category,
                candidate_currency=item.currency,
                candidate_unit=item.unit,
                first_seen_trade_date=None,
                last_seen_trade_date=None,
                observed_contracts=[],
                evidence={
                    "source_profile": self.source_profile,
                    "adapter": "configured_product_master_discovery.v1",
                    "refresh_target": "existing_futures_instrument",
                },
                metadata={"existing_instrument_id": item.instrument_id},
            )
            enriched = adapter.enrich_candidate(candidate)
            if not discovery_service._is_auto_promotable(enriched):
                refreshed_by_id[item.instrument_id] = item
                continue
            core_changed = (
                (enriched.candidate_name or item.name) != item.name
                or (enriched.candidate_category or item.category) != item.category
                or (enriched.candidate_currency or item.currency) != item.currency
                or (enriched.candidate_unit or item.unit) != item.unit
            )
            enrichment_status = str((enriched.evidence or {}).get("enrichment_status") or "")
            has_official_product_spec = bool((enriched.evidence or {}).get("official_product_spec")) or (
                enrichment_status.startswith("official_product_spec")
            )
            if not core_changed and not has_official_product_spec:
                metadata = _metadata_with_governed_lifecycle(dict(item.metadata or {}))
                refreshed = FuturesInstrument(
                    instrument_id=item.instrument_id,
                    symbol=item.symbol,
                    name=item.name,
                    exchange=item.exchange,
                    category=item.category,
                    currency=item.currency,
                    unit=item.unit,
                    priority=item.priority,
                    active=item.active,
                    source_profiles=list(item.source_profiles or []),
                    metadata=metadata,
                )
                if refreshed.metadata != item.metadata:
                    changed_instruments += 1
                    changed_instrument_ids.add(item.instrument_id)
                refreshed_by_id[item.instrument_id] = refreshed
                continue
            metadata = dict(item.metadata or {})
            metadata["master_governance_evidence"] = enriched.evidence
            contract_spec = _contract_spec_metadata(
                contract_multiplier=enriched.contract_multiplier,
                tick_size=enriched.tick_size,
                source=str((enriched.evidence or {}).get("metadata_source") or "master_governance_evidence"),
                quality_flag=str(enriched.quality_flag or ""),
            )
            if contract_spec:
                metadata["contract_spec"] = contract_spec
            metadata = _metadata_with_governed_lifecycle(metadata)
            refreshed = FuturesInstrument(
                instrument_id=item.instrument_id,
                symbol=item.symbol,
                name=enriched.candidate_name or item.name,
                exchange=item.exchange,
                category=enriched.candidate_category or item.category,
                currency=enriched.candidate_currency or item.currency,
                unit=enriched.candidate_unit or item.unit,
                priority=item.priority,
                active=item.active,
                source_profiles=(
                    sorted(set(list(item.source_profiles or []) + ["exchange_official"]))
                    if has_official_product_spec
                    else list(item.source_profiles or [])
                ),
                metadata=metadata,
            )
            if (
                refreshed.name != item.name
                or refreshed.category != item.category
                or refreshed.currency != item.currency
                or refreshed.unit != item.unit
                or refreshed.metadata != item.metadata
                or refreshed.source_profiles != item.source_profiles
            ):
                changed_instruments += 1
                changed_instrument_ids.add(item.instrument_id)
            refreshed_by_id[item.instrument_id] = refreshed
        refreshed_instruments = [refreshed_by_id.get(item.instrument_id, item) for item in instruments]
        refreshed_series: List[FuturesSeries] = []
        changed_series = 0
        for item in series:
            instrument = refreshed_by_id.get(item.instrument_id)
            if instrument is None:
                refreshed_series.append(item)
                continue
            metadata = dict(item.metadata or {})
            if item.instrument_id in changed_instrument_ids:
                metadata["master_governance_refreshed_from_instrument"] = instrument.instrument_id
            refreshed = FuturesSeries(
                series_id=item.series_id,
                instrument_id=item.instrument_id,
                symbol=item.symbol,
                series_type=item.series_type,
                source_profile=item.source_profile,
                source=item.source,
                source_mode=item.source_mode,
                source_interface=item.source_interface,
                construction_method=item.construction_method,
                currency=instrument.currency or item.currency,
                unit=instrument.unit or item.unit,
                priority=item.priority,
                active=item.active,
                metadata=metadata,
            )
            if refreshed.currency != item.currency or refreshed.unit != item.unit or refreshed.metadata != item.metadata:
                changed_series += 1
            refreshed_series.append(refreshed)
        return refreshed_instruments, refreshed_series, {
            "instruments": changed_instruments,
            "series": changed_series,
        }

    def _supported_official_exchanges(self) -> set[str]:
        try:
            from research.providers.official_futures import OfficialFuturesMarketDataProvider

            supported = {
                str(item).upper()
                for item in OfficialFuturesMarketDataProvider.supported_exchanges
            }
        except Exception:
            supported = set(_configured_futures_exchanges(self.module_cfg))
        source_cfg = (self.module_cfg.get("sources") or {}).get("exchange_official") or {}
        enabled = source_cfg.get("enabled_exchanges")
        if enabled:
            enabled_set = {str(item).upper() for item in enabled if str(item).strip()}
            supported &= enabled_set
        return supported

    def _contract_discovery_retry_config(self) -> Dict[str, Any]:
        master_cfg = self.module_cfg.get("master_data") or {}
        retry_cfg = master_cfg.get("contract_discovery_retry") or {}
        return {
            "retry_passes": max(0, int(retry_cfg.get("retry_passes", 1))),
            "retry_pause_seconds": max(0.0, float(retry_cfg.get("retry_pause_seconds", 2))),
        }

    def _default_contract_discovery_start(self, exchange: str) -> str:
        governance_cfg = self.module_cfg.get("trading_day_governance") or {}
        backfill_cfg = governance_cfg.get("official_calendar_backfill") or {}
        exchange_starts = backfill_cfg.get("exchange_start_dates") or {}
        exchange_key = str(exchange or "").upper()
        return str(exchange_starts.get(exchange_key) or "2000-01-01")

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
            "exchange": self._blocked_exchange(scope_selection),
            "source_profile": self.source_profile,
            "start_date": start_date,
            "end_date": end_date,
            "dry_run": dry_run,
            "scope_selection": scope_selection.as_dict(),
            "counts": {
                "instruments": 0,
                "series": 0,
                "contracts_discovered": 0,
                "contracts_written": 0,
                "official_request_count": 0,
                "challenge_count": 0,
                "challenge_backoff_seconds": 0.0,
                "batch_pause_count": 0,
                "batch_pause_seconds": 0.0,
                "retry_backoff_count": 0,
                "retry_backoff_seconds": 0.0,
            },
            "warnings": [],
            "blockers": [reason],
            "reason": reason,
        }

    @staticmethod
    def _blocked_exchange(scope_selection: FuturesUniverseSelection) -> str:
        exchanges = sorted({str(item).upper() for item in scope_selection.exchanges if item})
        if len(exchanges) == 1:
            return exchanges[0]
        return ",".join(exchanges) if exchanges else "N/A"
