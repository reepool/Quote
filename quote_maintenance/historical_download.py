"""Historical and single-instrument quote download mixin."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from utils.date_utils import get_shanghai_time, normalize_date_range
from utils.sync_contracts import ExecutionResult, SyncMode

from .models import DownloadProgress, coerce_date, normalize_instrument_id
from .reporting import save_json_report

qm_logger = logging.getLogger("quote_maintenance.historical_download")


class HistoricalDownloadMixin:
    """Provides historical batch and single-instrument download methods."""

    async def _update_trading_calendar(
        self,
        exchange: str,
        start_date: Optional[date],
        end_date: Optional[date],
    ) -> int:
        if self._calendar_updater is not None:
            return int(await self._calendar_updater(exchange, start_date, end_date) or 0)
        try:
            qm_logger.info("Updating trading calendar for %s", exchange)
            calendar_start = start_date or date(1990, 12, 19)
            calendar_end = end_date or date.today()
            updated_count = await self.source_factory.update_trading_calendar(
                exchange, calendar_start, calendar_end
            )
            qm_logger.info("Updated %s trading days for %s", updated_count, exchange)
            return int(updated_count or 0)
        except Exception as exc:
            qm_logger.warning("Failed to update trading calendar for %s: %s", exchange, exc)
            return 0

    async def download_all_historical_data(
        self,
        exchanges: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        resume: bool = True,
        quality_threshold: float = 0.7,
        force_update_calendar: bool = True,
        instrument_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Download historical quotes for all active instruments of the given exchanges."""
        self._sync_collaborators()
        started_at = get_shanghai_time()

        if self.is_running:
            qm_logger.warning("download already in progress")
            exec_res = ExecutionResult(
                job_name="historical_download",
                mode=SyncMode.BACKFILL,
                status="skipped",
                warnings=["download already in progress"],
                started_at=started_at.isoformat(),
                finished_at=get_shanghai_time().isoformat(),
                elapsed_sec=0.0,
            )
            return {"status": "skipped", "reason": "already_running", "execution_result": exec_res.to_dict()}

        self.is_running = True
        if instrument_types is None:
            instrument_types = self.data_config.get("instrument_types", ["stock"])
        qm_logger.info("Instrument types to download: %s", instrument_types)

        has_existing_progress = (
            self.progress.processed_instruments > 0 and self.progress.total_instruments > 0
        )
        if resume and has_existing_progress:
            qm_logger.info(
                "Resume mode: %s/%s instruments already processed",
                self.progress.processed_instruments,
                self.progress.total_instruments,
            )
        else:
            if has_existing_progress:
                qm_logger.warning(
                    "Reset mode: Found existing progress (%s/%s instruments)",
                    self.progress.processed_instruments,
                    self.progress.total_instruments,
                )
            self.progress = DownloadProgress()
            self.preparation.progress = self.progress

        report_file: Optional[str] = None
        download_report: Dict[str, Any] = {}
        error_text: Optional[str] = None
        try:
            qm_logger.info("Starting historical data download process")
            if exchanges is None:
                from utils.config_manager import config_manager

                exchanges = list(config_manager.get_exchange_rules().a_share_exchanges)
                qm_logger.info("Using default exchanges: %s", exchanges)

            all_instruments: Dict[str, List[Dict[str, Any]]] = {}
            if not (resume and has_existing_progress):
                self.progress.total_instruments = 0
                for exchange in exchanges:
                    instruments = await self.db_ops.get_instruments_by_exchange(exchange)
                    if instrument_types:
                        instruments = [
                            inst for inst in instruments if inst.get("type") in instrument_types
                        ]
                    all_instruments[exchange] = instruments
                    self.progress.total_instruments += len(instruments)
            await self._save_progress()

            if end_date is None:
                end_date = date.today() - timedelta(days=1)

            if force_update_calendar:
                qm_logger.info("Updating trading calendar from data source...")
                for exchange in exchanges:
                    await self._update_trading_calendar(exchange, start_date, end_date)
            else:
                qm_logger.info("Using cached trading calendar (no force update)")

            for exchange in exchanges:
                if exchange not in all_instruments:
                    instruments = await self.db_ops.get_instruments_by_exchange(exchange)
                    if instrument_types:
                        instruments = [
                            inst for inst in instruments if inst.get("type") in instrument_types
                        ]
                    all_instruments[exchange] = instruments
                await self._download_exchange_precise(
                    exchange,
                    all_instruments[exchange],
                    start_date,
                    end_date,
                    quality_threshold,
                    resume,
                )

            await self._post_download_analysis(exchanges, start_date, end_date)
            download_report = await self._generate_download_report(exchanges)
            if self.persist_reports:
                report_file = os.path.join(
                    self._resolved_reports_dir(),
                    f"download_report_{self.progress.batch_id}.json",
                )
                save_json_report(download_report, report_file, use_rich_serializer=True)
        except Exception as exc:
            error_text = str(exc)
            qm_logger.error("historical download failed: %s", exc)
        finally:
            self.is_running = False
            await self._save_progress()

        finished_at = get_shanghai_time()
        status = "failed" if error_text else (
            "partial" if self.progress.failed_downloads > 0 and self.progress.successful_downloads > 0
            else ("failed" if self.progress.failed_downloads > 0 and self.progress.total_quotes == 0 else "success")
        )
        exec_result = ExecutionResult(
            job_name="historical_download",
            mode=SyncMode.BACKFILL,
            status=status,
            counts={
                "total_instruments": int(self.progress.total_instruments),
                "processed_instruments": int(self.progress.processed_instruments),
                "successful_downloads": int(self.progress.successful_downloads),
                "failed_downloads": int(self.progress.failed_downloads),
                "total_quotes": int(self.progress.total_quotes),
                "data_gaps_detected": int(self.progress.data_gaps_detected),
            },
            errors=[error_text] if error_text else [],
            started_at=started_at.isoformat(),
            finished_at=finished_at.isoformat(),
            elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
            metadata={
                "exchanges": list(exchanges or []),
                "batch_id": self.progress.batch_id,
                "report_file": report_file,
            },
        )
        return {
            "status": status,
            "batch_id": self.progress.batch_id,
            "report": download_report,
            "report_file": report_file,
            "error": error_text,
            "execution_result": exec_result.to_dict(),
        }

    async def _download_exchange_precise(
        self,
        exchange: str,
        instruments: List[Dict[str, Any]],
        start_date: Optional[date],
        end_date: date,
        quality_threshold: float,
        resume: bool = False,
    ) -> None:
        try:
            self.progress.current_exchange = exchange
            qm_logger.info("Starting precise download for exchange: %s", exchange)
            if not instruments:
                qm_logger.warning("No instruments found for %s", exchange)
                return

            batch_size = int(self.data_config.get("batch_size", 50) or 50)
            batches = [
                instruments[i : i + batch_size]
                for i in range(0, len(instruments), batch_size)
            ]
            self.progress.total_batches = len(batches)
            for batch_idx, batch in enumerate(batches, 1):
                self.progress.current_batch = batch_idx
                await self._download_batch_precise(
                    batch, exchange, start_date, end_date, quality_threshold, resume
                )
                if batch_idx < len(batches):
                    await asyncio.sleep(2.0)
        except Exception as exc:
            qm_logger.error("Failed to download precise data: %s", exc)
            self.progress.add_error(f"Exchange {exchange}: {exc}")

    async def _download_batch_precise(
        self,
        instruments: List[Dict[str, Any]],
        exchange: str,
        start_date: Optional[date],
        end_date: date,
        quality_threshold: float,
        resume: bool = False,
    ) -> None:
        batch_data: List[Dict[str, Any]] = []
        batch_quality_scores: List[float] = []
        skipped_in_loop = 0

        for instrument in instruments:
            try:
                instrument_start: Optional[Any] = None
                if resume:
                    last_update = await self.db_ops.get_latest_quote_date(instrument["instrument_id"])
                    if last_update:
                        if isinstance(last_update, datetime):
                            last_update = last_update.date()
                        if last_update >= end_date:
                            self.progress.processed_instruments += 1
                            skipped_in_loop += 1
                            continue
                        instrument_start = last_update + timedelta(days=1)

                if instrument_start is None:
                    listed_date = instrument.get("listed_date")
                    instrument_start = listed_date if listed_date else start_date
                if instrument_start is None:
                    default_year = self.data_config.get("default_start_years", {}).get(exchange, 1990)
                    instrument_start = date(default_year, 1, 1)

                instrument_start_date = (
                    instrument_start.date()
                    if isinstance(instrument_start, datetime)
                    else coerce_date(instrument_start)
                )
                if instrument_start_date and instrument_start_date > end_date:
                    continue

                start_q, end_q = normalize_date_range(instrument_start, end_date)
                trading_days = await self.source_factory.get_trading_days(exchange, start_q, end_q)
                if not trading_days:
                    qm_logger.warning("No trading days found for %s", instrument["instrument_id"])
                    continue

                instrument_data = await self._download_instrument_by_trading_days(
                    instrument, exchange, trading_days, quality_threshold, start_date, end_date
                )
                if instrument_data:
                    batch_data.extend(instrument_data)
                    batch_quality_scores.extend(d.get("quality_score", 1.0) for d in instrument_data)
            except Exception as exc:
                qm_logger.error("Failed to download %s: %s", instrument.get("instrument_id", "unknown"), exc)

        if batch_data:
            success, filter_result = await self.preparation.gate_and_save_daily_quotes(
                batch_data,
                exchange=exchange,
                start_date=start_date,
                end_date=end_date,
            )
            admitted_batch = filter_result.admitted
            if success and admitted_batch:
                self.progress.successful_downloads += len(instruments)
                self.progress.total_quotes += len(admitted_batch)
                batch_quality = (
                    sum(batch_quality_scores) / len(batch_quality_scores)
                    if batch_quality_scores
                    else 0
                )
                if batch_quality < quality_threshold:
                    self.progress.quality_issues += len(batch_data)
                stocks_needing_factors = [
                    {
                        "instrument_id": inst["instrument_id"],
                        "symbol": inst["symbol"],
                        "start_date": start_date or date(1990, 1, 1),
                        "end_date": end_date,
                    }
                    for inst in instruments
                    if inst.get("type", "stock") == "stock"
                ]
                if stocks_needing_factors:
                    await self._run_factor_sync(
                        exchange, stocks_needing_factors, skip_filter=True, sync_reason="daily"
                    )
            else:
                self.progress.failed_downloads += len(instruments)
                self.progress.add_error(f"Failed to save precise batch for {exchange}")

        self.progress.processed_instruments += len(instruments) - skipped_in_loop
        await self._save_progress()

    async def _download_instrument_by_trading_days(
        self,
        instrument: Dict[str, Any],
        exchange: str,
        trading_days: List[date],
        quality_threshold: float,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[Dict[str, Any]]:
        del quality_threshold
        all_data: List[Dict[str, Any]] = []
        if not trading_days:
            return []

        if self.download_chunk_days == 0:
            filtered = [
                day
                for day in trading_days
                if (start_date is None or start_date <= day)
                and (end_date is None or day <= end_date)
            ]
            if not filtered:
                return []
            start_dt = datetime.combine(filtered[0], datetime.min.time())
            end_dt = datetime.combine(filtered[-1], datetime.max.time())
            try:
                response = await self.source_factory.get_daily_data(
                    exchange,
                    instrument["instrument_id"],
                    instrument["symbol"],
                    start_dt,
                    end_dt,
                    instrument.get("type", "stock"),
                    source_symbol=instrument.get("source_symbol", ""),
                )
                if response:
                    improved = await self.preparation.improve_data_quality(
                        response, instrument, filtered, progress=self.progress
                    )
                    all_data.extend(improved)
            except Exception as exc:
                qm_logger.error("One-shot download failed for %s: %s", instrument["instrument_id"], exc)
            return all_data

        chunk_groups: List[List[date]] = []
        current_chunk: List[date] = []
        for trading_day in trading_days:
            if not current_chunk or (trading_day - current_chunk[0]).days < self.download_chunk_days:
                current_chunk.append(trading_day)
            else:
                chunk_groups.append(current_chunk)
                current_chunk = [trading_day]
        if current_chunk:
            chunk_groups.append(current_chunk)

        for idx, chunk_days in enumerate(chunk_groups, 1):
            try:
                c_start = datetime.combine(chunk_days[0], datetime.min.time())
                c_end = datetime.combine(chunk_days[-1], datetime.max.time())
                chunk_data = await self.source_factory.get_daily_data(
                    exchange,
                    instrument["instrument_id"],
                    instrument["symbol"],
                    c_start,
                    c_end,
                    instrument.get("type", "stock"),
                    source_symbol=instrument.get("source_symbol", ""),
                )
                if chunk_data:
                    improved = await self.preparation.improve_data_quality(
                        chunk_data, instrument, trading_days, progress=self.progress
                    )
                    all_data.extend(improved)
                await asyncio.sleep(0.5)
            except Exception as exc:
                qm_logger.error(
                    "Chunk %d download failed for %s: %s", idx, instrument["instrument_id"], exc
                )
        return all_data

    async def _post_download_analysis(
        self,
        exchanges: List[str],
        start_date: Optional[date],
        end_date: Optional[date],
    ) -> None:
        if self._gap_detector is None:
            return
        try:
            gaps = await self._gap_detector(exchanges, start_date, end_date)
            self.progress.data_gaps_detected = len(gaps or [])
        except Exception as exc:
            qm_logger.error("Post-download analysis failed: %s", exc)


    async def download_single_instrument_data(
        self,
        instrument_id: str,
        instrument_info: Dict[str, Any],
        start_date: date,
        end_date: date,
        resume: bool = True,
    ) -> bool:
        """Download historical daily bars for one instrument with lazy source activation."""
        del resume
        self._sync_collaborators()
        try:
            exchange = instrument_info.get("exchange")
            instrument_type = (instrument_info.get("type") or "stock").lower()
            source_symbol = instrument_info.get("source_symbol") or ""
            db_instrument_id, _ = normalize_instrument_id(instrument_id, exchange=exchange)

            if not self.source_factory:
                from data_sources.source_factory import DataSourceFactory

                self.source_factory = DataSourceFactory(self.db_ops)
                await self.source_factory.initialize()
                self.preparation.source_factory = self.source_factory

            use_routed_daily = (
                instrument_type != "stock" and hasattr(self.source_factory, "get_daily_data")
            )
            primary_source = None
            if not use_routed_daily:
                primary_source = (
                    await self.source_factory.ensure_primary_source_ready(exchange)
                    if hasattr(self.source_factory, "ensure_primary_source_ready")
                    else self.source_factory.get_primary_source(exchange)
                )
                if not primary_source:
                    qm_logger.error("No data source available for exchange: %s", exchange)
                    return False

            from utils.equity_trading_calendar import (
                assess_required_calendar_dates,
                enumerate_calendar_dates,
                is_equity_calendar_exchange,
            )

            start_q, end_q = normalize_date_range(start_date, end_date)
            has_unknown_required_dates = False
            calendar_statuses_map = None
            if is_equity_calendar_exchange(exchange) and self.preparation.supports_strict_equity_calendar():
                span_dates = enumerate_calendar_dates(start_q, end_q)
                calendar_statuses_map = await self.preparation.resolve_equity_calendar_statuses(
                    exchange, span_dates
                )
                assessment = assess_required_calendar_dates(exchange, span_dates, calendar_statuses_map)
                has_unknown_required_dates = assessment.has_calendar_blocker
                trading_days = list(assessment.open_dates)
            else:
                trading_days = await self.source_factory.get_trading_days(exchange, start_q, end_q)

            existing_dates = await self.db_ops.get_existing_data_dates(db_instrument_id, start_date, end_date)
            missing_dates = set(trading_days) - set(existing_dates)
            if not missing_dates:
                return not has_unknown_required_dates

            sorted_missing = sorted(missing_dates)
            download_start = datetime.combine(sorted_missing[0], datetime.min.time())
            download_end = datetime.combine(sorted_missing[-1], datetime.max.time())
            if use_routed_daily:
                data = await self.source_factory.get_daily_data(
                    exchange,
                    db_instrument_id,
                    instrument_info.get("symbol"),
                    download_start,
                    download_end,
                    instrument_type=instrument_type,
                    source_symbol=source_symbol,
                )
            else:
                data = await primary_source.get_daily_data(
                    instrument_id=db_instrument_id,
                    symbol=instrument_info.get("symbol"),
                    start_date=download_start,
                    end_date=download_end,
                )
            if not data:
                return False

            for quote in data:
                quote["instrument_id"] = db_instrument_id
            success, filter_result = await self.preparation.gate_and_save_daily_quotes(
                data,
                exchange=exchange,
                start_date=download_start.date(),
                end_date=download_end.date(),
                instrument_type=instrument_type,
                calendar_statuses=calendar_statuses_map,
            )
            if not success:
                return False
            saved_count = len(filter_result.admitted)
            total_required = len(missing_dates)
            success_rate = (saved_count / total_required * 100) if total_required > 0 else 0
            return (not has_unknown_required_dates) and success_rate >= 80.0
        except Exception as exc:
            qm_logger.error("Failed to download single instrument %s: %s", instrument_id, exc)
            return False


__all__ = ["HistoricalDownloadMixin"]
