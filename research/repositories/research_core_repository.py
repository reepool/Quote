"""Narrow repository for company profiles, analyst forecasts, reports, sentiment, risk, and technical snapshots."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from dataclasses import asdict
from typing import Any, Dict, Optional, Tuple

from research.change_watermarks import append_change_record
from research.providers.base import (
    AnalystForecastSnapshot,
    CompanyProfileSnapshot,
    ResearchReportSnapshot,
    RiskSnapshot,
    SentimentEventSnapshot,
    TechnicalIndicatorLatestSnapshot,
)
from utils.date_utils import get_shanghai_time

_FinancialProfileInputs = Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]


class ResearchCoreRepository:
    """Persist and query company profiles, analyst forecasts, reports, sentiment, risk, and technical snapshots."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def upsert_company_profile(
        self, snapshot: CompanyProfileSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one normalized company profile snapshot."""
        now = get_shanghai_time().isoformat()
        profile_payload = asdict(snapshot)
        # Provider display labels are useful profile metadata but are not a
        # counterparty identity source.  Keep a legal name only when the
        # payload states one of the governed authorities understood by the
        # semantic resolver.
        legal_name_authorities = {
            "official_company_registration",
            "official_legal_name",
            "exchange_registered_issuer",
        }
        authority = str(profile_payload.get("legal_name_authority") or "").strip()
        legal_name = str(profile_payload.get("legal_name") or "").strip()
        if not legal_name or authority not in legal_name_authorities:
            profile_payload["legal_name"] = None
            profile_payload["legal_name_authority"] = None
        else:
            profile_payload["legal_name"] = legal_name
            profile_payload["legal_name_authority"] = authority
        profile_json = json.dumps(profile_payload, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO company_profiles (
                    instrument_id, symbol, company_name, short_name, exchange, market, listed_date,
                    industry_raw, sector_raw, status, source, source_mode, data_as_of, profile_json,
                    ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id)
                DO UPDATE SET
                    symbol = excluded.symbol, company_name = excluded.company_name,
                    short_name = excluded.short_name, exchange = excluded.exchange, market = excluded.market,
                    listed_date = excluded.listed_date, industry_raw = excluded.industry_raw,
                    sector_raw = excluded.sector_raw, status = excluded.status, source = excluded.source,
                    source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                    profile_json = excluded.profile_json, ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id, snapshot.symbol, snapshot.company_name, snapshot.short_name,
                    snapshot.exchange, snapshot.market, snapshot.listed_date, snapshot.industry_raw,
                    snapshot.sector_raw, snapshot.status, snapshot.source, snapshot.source_mode, now,
                    profile_json, ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def get_reconciliation_profile_inputs(self, instrument_id: str) -> _FinancialProfileInputs:
        """Reuse only metadata; observe committed changes on the same reader."""
        if not instrument_id:
            return None, None

        from research.storage import _READ_CONNECTION_SCOPE, _read_worker

        def load() -> _FinancialProfileInputs:
            return (
                self.storage.get_industry_membership(instrument_id, include_snapshot=False),
                self.get_company_profile(instrument_id, include_snapshot=False),
            )

        scope = _READ_CONNECTION_SCOPE.get()
        if scope is None or scope.storage is not self.storage or scope.worker != _read_worker():
            return load()
        path = os.path.abspath(self.storage.active_storage_db_path())
        with self.storage.pinned_financial_read_connection(), self.storage.get_connection() as conn:
            # data_version is comparable only on one connection; any outside
            # commit (including a delete or insert with unchanged timestamps)
            # invalidates the metadata for this path. Never cache facts here.
            try:
                with closing(conn.execute("PRAGMA data_version")) as cursor:
                    row = cursor.fetchone()
            except sqlite3.Error:
                row = None
            if row is None or not isinstance(row[0], int):
                scope.profile_inputs.pop(path, None)
                return load()
            version = row[0]
            cached = scope.profile_inputs.get(path)
            if cached is None or cached[0] != version:
                cached = (version, {})
                scope.profile_inputs[path] = cached
            inputs = cached[1]
            if instrument_id not in inputs:
                inputs[instrument_id] = load()
            return inputs[instrument_id]

    def get_company_profile(
        self, instrument_id: str, *, include_snapshot: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch one normalized company profile row."""
        with self.storage.get_connection() as conn:
            self.storage._apply_read_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, company_name, short_name, exchange, market, listed_date,
                    industry_raw, sector_raw, status, source, source_mode, data_as_of, profile_json,
                    ingestion_run_id, created_at, updated_at
                FROM company_profiles
                WHERE instrument_id = ?
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        profile_json = data.pop("profile_json", None)
        if include_snapshot:
            data["profile"] = self.storage._deserialize_json(profile_json)
        return data

    def upsert_analyst_forecast(
        self, snapshot: AnalystForecastSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one analyst forecast snapshot."""
        now = get_shanghai_time().isoformat()
        forecast_json = json.dumps(
            snapshot.forecast_json,
            ensure_ascii=False,
            sort_keys=True,
        )

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO analyst_forecasts (
                    instrument_id, symbol, exchange, as_of_date, rating_summary, report_count,
                    institution_count, buy_count, overweight_count, neutral_count, underperform_count,
                    sell_count, eps_fy1, eps_fy2, net_profit_fy1, net_profit_fy2, pe_fy1, pe_fy2, source,
                    source_mode, data_as_of, forecast_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id, as_of_date, source, source_mode)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    rating_summary = excluded.rating_summary, report_count = excluded.report_count,
                    institution_count = excluded.institution_count, buy_count = excluded.buy_count,
                    overweight_count = excluded.overweight_count, neutral_count = excluded.neutral_count,
                    underperform_count = excluded.underperform_count, sell_count = excluded.sell_count,
                    eps_fy1 = excluded.eps_fy1, eps_fy2 = excluded.eps_fy2,
                    net_profit_fy1 = excluded.net_profit_fy1, net_profit_fy2 = excluded.net_profit_fy2,
                    pe_fy1 = excluded.pe_fy1, pe_fy2 = excluded.pe_fy2, data_as_of = excluded.data_as_of,
                    forecast_json = excluded.forecast_json, ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id, snapshot.symbol, snapshot.exchange, snapshot.as_of_date,
                    snapshot.rating_summary, snapshot.report_count, snapshot.institution_count,
                    snapshot.buy_count, snapshot.overweight_count, snapshot.neutral_count,
                    snapshot.underperform_count, snapshot.sell_count, snapshot.eps_fy1, snapshot.eps_fy2,
                    snapshot.net_profit_fy1, snapshot.net_profit_fy2, snapshot.pe_fy1, snapshot.pe_fy2,
                    snapshot.source, snapshot.source_mode, now, forecast_json, ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def upsert_research_report(
        self, snapshot: ResearchReportSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one research report metadata row."""
        now = get_shanghai_time().isoformat()
        report_json = json.dumps(snapshot.report_json, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO research_reports (
                    report_id, instrument_id, symbol, exchange, publish_date, report_title, institution_name,
                    analyst_name, rating, rating_change, target_price, report_url, source, source_mode,
                    data_as_of, report_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(report_id)
                DO UPDATE SET
                    instrument_id = excluded.instrument_id, symbol = excluded.symbol,
                    exchange = excluded.exchange, publish_date = excluded.publish_date,
                    report_title = excluded.report_title, institution_name = excluded.institution_name,
                    analyst_name = excluded.analyst_name, rating = excluded.rating,
                    rating_change = excluded.rating_change, target_price = excluded.target_price,
                    report_url = excluded.report_url, source = excluded.source,
                    source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                    report_json = excluded.report_json, ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at""",
                (
                    snapshot.report_id, snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                    snapshot.publish_date, snapshot.report_title, snapshot.institution_name,
                    snapshot.analyst_name, snapshot.rating, snapshot.rating_change, snapshot.target_price,
                    snapshot.report_url, snapshot.source, snapshot.source_mode, now, report_json,
                    ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def upsert_sentiment_event(
        self, snapshot: SentimentEventSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one sentiment event row."""
        now = get_shanghai_time().isoformat()
        details_json = json.dumps(snapshot.details_json, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO sentiment_events (
                    event_id, instrument_id, symbol, exchange, event_date, event_type, event_subtype, title,
                    sentiment_score, severity, source, source_mode, data_as_of, details_json, ingestion_run_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id)
                DO UPDATE SET
                    instrument_id = excluded.instrument_id, symbol = excluded.symbol,
                    exchange = excluded.exchange, event_date = excluded.event_date,
                    event_type = excluded.event_type, event_subtype = excluded.event_subtype,
                    title = excluded.title, sentiment_score = excluded.sentiment_score,
                    severity = excluded.severity, source = excluded.source, source_mode = excluded.source_mode,
                    data_as_of = excluded.data_as_of, details_json = excluded.details_json,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.event_id, snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                    snapshot.event_date, snapshot.event_type, snapshot.event_subtype, snapshot.title,
                    snapshot.sentiment_score, snapshot.severity, snapshot.source, snapshot.source_mode, now,
                    details_json, ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def upsert_risk_snapshot(
        self, snapshot: RiskSnapshot, *, ingestion_run_id: Optional[int] = None, return_stats: bool = False
    ) -> Optional[Dict[str, int]]:
        """Upsert one derived risk snapshot row."""
        now = get_shanghai_time().isoformat()
        details_json = json.dumps(snapshot.details_json, ensure_ascii=False, sort_keys=True)
        row_hash = self.storage._semantic_hash(asdict(snapshot))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            existing = conn.execute(
                """
                SELECT * FROM risk_snapshots
                WHERE instrument_id = ? AND as_of_date = ?
                  AND calc_method = ? AND calc_version = ? AND parameter_hash = ?
                """,
                (
                    snapshot.instrument_id, snapshot.as_of_date, snapshot.calc_method, snapshot.calc_version,
                    snapshot.parameter_hash,
                ),
            ).fetchone()
            old_hash = None
            if existing is not None:
                old_payload = dict(existing)
                old_payload["details_json"] = self.storage._deserialize_json(
                    old_payload.get("details_json")
                ) or {}
                for key in (
                    "data_as_of",
                    "row_hash",
                    "row_version",
                    "ingestion_run_id",
                    "created_at",
                    "updated_at",
                ):
                    old_payload.pop(key, None)
                old_hash = existing["row_hash"] or self.storage._semantic_hash(old_payload)
            changed = existing is None or old_hash != row_hash
            row_version = (
                1
                if existing is None
                else int(existing["row_version"] or 1) + int(changed)
            )
            conn.execute(
                """
                INSERT INTO risk_snapshots (
                    instrument_id, symbol, exchange, as_of_date, benchmark_instrument_id, volatility_20d,
                    volatility_60d, beta_60d, max_drawdown_252d, average_turnover_20d, average_amount_20d,
                    liability_to_asset, current_ratio, operating_cf_to_net_income, negative_event_count_30d,
                    risk_score, risk_level, calc_method, calc_version, parameter_hash, source, source_mode,
                    data_as_of, details_json, row_hash, row_version, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id, as_of_date, calc_method, calc_version, parameter_hash)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    benchmark_instrument_id = excluded.benchmark_instrument_id,
                    volatility_20d = excluded.volatility_20d, volatility_60d = excluded.volatility_60d,
                    beta_60d = excluded.beta_60d, max_drawdown_252d = excluded.max_drawdown_252d,
                    average_turnover_20d = excluded.average_turnover_20d,
                    average_amount_20d = excluded.average_amount_20d,
                    liability_to_asset = excluded.liability_to_asset, current_ratio = excluded.current_ratio,
                    operating_cf_to_net_income = excluded.operating_cf_to_net_income,
                    negative_event_count_30d = excluded.negative_event_count_30d,
                    risk_score = excluded.risk_score, risk_level = excluded.risk_level,
                    source = excluded.source, source_mode = excluded.source_mode,
                    data_as_of = excluded.data_as_of, details_json = excluded.details_json,
                    row_hash = excluded.row_hash, row_version = excluded.row_version,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id, snapshot.symbol, snapshot.exchange, snapshot.as_of_date,
                    snapshot.benchmark_instrument_id, snapshot.volatility_20d, snapshot.volatility_60d,
                    snapshot.beta_60d, snapshot.max_drawdown_252d, snapshot.average_turnover_20d,
                    snapshot.average_amount_20d, snapshot.liability_to_asset, snapshot.current_ratio,
                    snapshot.operating_cf_to_net_income, snapshot.negative_event_count_30d, snapshot.risk_score,
                    snapshot.risk_level, snapshot.calc_method, snapshot.calc_version, snapshot.parameter_hash,
                    snapshot.source, snapshot.source_mode, now, details_json, row_hash, row_version,
                    ingestion_run_id, now, now,
                ),
            )
            changelog_written = False
            if changed:
                changelog_written = append_change_record(
                    conn,
                    config=self.storage.change_watermark_config,
                    domain="risk",
                    dataset="risk_snapshots",
                    change_type="update" if existing else "insert",
                    business_key={
                        "instrument_id": snapshot.instrument_id, "as_of_date": snapshot.as_of_date,
                        "calc_method": snapshot.calc_method, "calc_version": snapshot.calc_version,
                        "parameter_hash": snapshot.parameter_hash,
                    },
                    instrument_id=snapshot.instrument_id,
                    observation_date=snapshot.as_of_date,
                    old_hash=old_hash,
                    new_hash=row_hash,
                    row_version=row_version,
                    source=snapshot.source,
                    source_mode=snapshot.source_mode,
                    source_profile=snapshot.calc_version,
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                )
            conn.commit()
        stats = {
            "inserted": int(existing is None),
            "changed": int(existing is not None and changed),
            "unchanged": int(existing is not None and not changed),
            "changelog_written": int(changelog_written),
        }
        return stats if return_stats else None

    def upsert_technical_indicator_latest(
        self, snapshot: TechnicalIndicatorLatestSnapshot, *, ingestion_run_id: Optional[int] = None,
        return_stats: bool = False
    ) -> Optional[Dict[str, int]]:
        """Upsert one latest technical indicator snapshot."""
        now = get_shanghai_time().isoformat()
        summary_json = json.dumps(
            snapshot.summary_json,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
        row_hash = self.storage._semantic_hash(asdict(snapshot))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            existing = conn.execute(
                """
                SELECT * FROM technical_indicator_latest
                WHERE instrument_id = ? AND period = ? AND adjustment = ?
                  AND calc_method = ? AND calc_version = ? AND parameter_hash = ?
                """,
                (
                    snapshot.instrument_id, snapshot.period, snapshot.adjustment, snapshot.calc_method,
                    snapshot.calc_version, snapshot.parameter_hash,
                ),
            ).fetchone()
            old_hash = None
            if existing is not None:
                old_payload = dict(existing)
                old_payload["summary_json"] = self.storage._deserialize_json(
                    old_payload.get("summary_json")
                ) or {}
                for key in (
                    "data_as_of",
                    "row_hash",
                    "row_version",
                    "ingestion_run_id",
                    "created_at",
                    "updated_at",
                ):
                    old_payload.pop(key, None)
                old_hash = existing["row_hash"] or self.storage._semantic_hash(old_payload)
            changed = existing is None or old_hash != row_hash
            row_version = (
                1
                if existing is None
                else int(existing["row_version"] or 1) + int(changed)
            )
            conn.execute(
                """
                INSERT INTO technical_indicator_latest (
                    instrument_id, symbol, exchange, period, as_of_date, adjustment, applied_adjustment,
                    calc_method, calc_version, parameter_hash, status, missing_reason, signal, trend_score,
                    close_price, pct_change_1d, pct_change_20d, sma20, sma60, ema12, ema26, macd, macd_signal,
                    macd_hist, rsi14, adx, plus_di, minus_di, stoch_k, stoch_d, cci, williams_r, boll_upper,
                    boll_middle, boll_lower, atr14, volume_ratio, distance_to_sma20, distance_to_sma60, source,
                    source_mode, data_as_of, summary_json, row_hash, row_version, ingestion_run_id, created_at,
                    updated_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                ON CONFLICT(instrument_id, period, adjustment, calc_method, calc_version, parameter_hash)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange, as_of_date = excluded.as_of_date,
                    applied_adjustment = excluded.applied_adjustment, status = excluded.status,
                    missing_reason = excluded.missing_reason, signal = excluded.signal,
                    trend_score = excluded.trend_score, close_price = excluded.close_price,
                    pct_change_1d = excluded.pct_change_1d, pct_change_20d = excluded.pct_change_20d,
                    sma20 = excluded.sma20, sma60 = excluded.sma60, ema12 = excluded.ema12,
                    ema26 = excluded.ema26, macd = excluded.macd, macd_signal = excluded.macd_signal,
                    macd_hist = excluded.macd_hist, rsi14 = excluded.rsi14, adx = excluded.adx,
                    plus_di = excluded.plus_di, minus_di = excluded.minus_di, stoch_k = excluded.stoch_k,
                    stoch_d = excluded.stoch_d, cci = excluded.cci, williams_r = excluded.williams_r,
                    boll_upper = excluded.boll_upper, boll_middle = excluded.boll_middle,
                    boll_lower = excluded.boll_lower, atr14 = excluded.atr14,
                    volume_ratio = excluded.volume_ratio, distance_to_sma20 = excluded.distance_to_sma20,
                    distance_to_sma60 = excluded.distance_to_sma60, source = excluded.source,
                    source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                    summary_json = excluded.summary_json, row_hash = excluded.row_hash,
                    row_version = excluded.row_version, ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id, snapshot.symbol, snapshot.exchange, snapshot.period,
                    snapshot.as_of_date, snapshot.adjustment, snapshot.applied_adjustment, snapshot.calc_method,
                    snapshot.calc_version, snapshot.parameter_hash, snapshot.status, snapshot.missing_reason,
                    snapshot.signal, snapshot.trend_score, snapshot.close_price, snapshot.pct_change_1d,
                    snapshot.pct_change_20d, snapshot.sma20, snapshot.sma60, snapshot.ema12, snapshot.ema26,
                    snapshot.macd, snapshot.macd_signal, snapshot.macd_hist, snapshot.rsi14, snapshot.adx,
                    snapshot.plus_di, snapshot.minus_di, snapshot.stoch_k, snapshot.stoch_d, snapshot.cci,
                    snapshot.williams_r, snapshot.boll_upper, snapshot.boll_middle, snapshot.boll_lower,
                    snapshot.atr14, snapshot.volume_ratio, snapshot.distance_to_sma20,
                    snapshot.distance_to_sma60, snapshot.source, snapshot.source_mode, now, summary_json,
                    row_hash, row_version, ingestion_run_id, now, now,
                ),
            )
            changelog_written = False
            if changed:
                changelog_written = append_change_record(
                    conn,
                    config=self.storage.change_watermark_config,
                    domain="technical",
                    dataset="technical_indicator_latest",
                    change_type="update" if existing else "insert",
                    business_key={
                        "instrument_id": snapshot.instrument_id, "period": snapshot.period,
                        "adjustment": snapshot.adjustment, "calc_method": snapshot.calc_method,
                        "calc_version": snapshot.calc_version, "parameter_hash": snapshot.parameter_hash,
                    },
                    instrument_id=snapshot.instrument_id,
                    observation_date=snapshot.as_of_date,
                    old_hash=old_hash,
                    new_hash=row_hash,
                    row_version=row_version,
                    source=snapshot.source,
                    source_mode=snapshot.source_mode,
                    source_profile=snapshot.calc_version,
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                )
            conn.commit()
        stats = {
            "inserted": int(existing is None),
            "changed": int(existing is not None and changed),
            "unchanged": int(existing is not None and not changed),
            "changelog_written": int(changelog_written),
        }
        return stats if return_stats else None

    def get_latest_analyst_forecast(
        self, instrument_id: str, *, include_details: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch the latest analyst forecast snapshot for one instrument."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, as_of_date, rating_summary, report_count,
                    institution_count, buy_count, overweight_count, neutral_count, underperform_count,
                    sell_count, eps_fy1, eps_fy2, net_profit_fy1, net_profit_fy2, pe_fy1, pe_fy2, source,
                    source_mode, data_as_of, forecast_json, ingestion_run_id, created_at, updated_at
                FROM analyst_forecasts
                WHERE instrument_id = ?
                ORDER BY as_of_date DESC, updated_at DESC
                LIMIT 1
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        forecast_json = data.pop("forecast_json", None)
        if include_details:
            data["forecast"] = self.storage._deserialize_json(forecast_json)
        return data

    def summarize_analyst_forecasts(self) -> Dict[str, Any]:
        """Return aggregate summary for analyst forecast metadata coverage."""
        return self._summarize_metadata_table(
            table_name="analyst_forecasts",
            date_column="as_of_date",
            extra_group_columns=(),
        )

    def count_analyst_forecasts_by_exchange(self) -> Dict[str, int]:
        """Count instruments with analyst forecast metadata per exchange."""
        return self._count_metadata_instruments_by_exchange("analyst_forecasts")

    def list_research_reports(
        self, instrument_id: str, *, start_date: Optional[str] = None, end_date: Optional[str] = None,
        limit: int = 20, include_details: bool = True
    ) -> list[Dict[str, Any]]:
        """List research report metadata rows for one instrument."""
        query = """
            SELECT
                report_id, instrument_id, symbol, exchange, publish_date, report_title, institution_name,
                analyst_name, rating, rating_change, target_price, report_url, source, source_mode, data_as_of,
                report_json, ingestion_run_id, created_at, updated_at
            FROM research_reports
            WHERE instrument_id = ?
        """
        parameters: list[Any] = [instrument_id]
        if start_date:
            query += " AND publish_date >= ?"
            parameters.append(start_date)
        if end_date:
            query += " AND publish_date <= ?"
            parameters.append(end_date)
        query += " ORDER BY publish_date DESC, updated_at DESC"
        if limit > 0:
            query += " LIMIT ?"
            parameters.append(limit)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(query, tuple(parameters)).fetchall()

        items = []
        for row in rows:
            item = dict(row)
            report_json = item.pop("report_json", None)
            if include_details:
                item["report"] = self.storage._deserialize_json(report_json)
            items.append(item)
        return items

    def summarize_research_reports(self) -> Dict[str, Any]:
        """Return aggregate summary for research report metadata coverage."""
        return self._summarize_metadata_table(
            table_name="research_reports",
            date_column="publish_date",
            extra_group_columns=("institution_name", "rating"),
        )

    def count_research_reports_by_exchange(self) -> Dict[str, int]:
        """Count instruments with research report metadata per exchange."""
        return self._count_metadata_instruments_by_exchange("research_reports")

    def list_sentiment_events(
        self, instrument_id: str, *, start_date: Optional[str] = None, end_date: Optional[str] = None,
        event_types: Optional[list[str]] = None, limit: int = 50, include_details: bool = True
    ) -> list[Dict[str, Any]]:
        """List sentiment events for one instrument."""
        query = """
            SELECT
                event_id, instrument_id, symbol, exchange, event_date, event_type, event_subtype, title,
                sentiment_score, severity, source, source_mode, data_as_of, details_json, ingestion_run_id,
                created_at, updated_at
            FROM sentiment_events
            WHERE instrument_id = ?
        """
        parameters: list[Any] = [instrument_id]
        if start_date:
            query += " AND event_date >= ?"
            parameters.append(start_date)
        if end_date:
            query += " AND event_date <= ?"
            parameters.append(end_date)
        if event_types:
            placeholders = ", ".join("?" for _ in event_types)
            query += f" AND event_type IN ({placeholders})"
            parameters.extend(event_types)
        query += " ORDER BY event_date DESC, updated_at DESC"
        if limit > 0:
            query += " LIMIT ?"
            parameters.append(limit)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(query, tuple(parameters)).fetchall()

        items = []
        for row in rows:
            item = dict(row)
            details_json = item.pop("details_json", None)
            if include_details:
                item["details"] = self.storage._deserialize_json(details_json)
            items.append(item)
        return items

    def summarize_sentiment_events(self) -> Dict[str, Any]:
        """Return aggregate summary for sentiment event metadata coverage."""
        return self._summarize_metadata_table(
            table_name="sentiment_events",
            date_column="event_date",
            extra_group_columns=("event_type", "severity"),
        )

    def count_sentiment_events_by_exchange(self) -> Dict[str, int]:
        """Count instruments with sentiment event metadata per exchange."""
        return self._count_metadata_instruments_by_exchange("sentiment_events")

    def get_sentiment_event_count(
        self, instrument_id: str, *, start_date: Optional[str] = None, end_date: Optional[str] = None,
        negative_only: bool = False
    ) -> int:
        """Count sentiment events for one instrument."""
        query = """
            SELECT COUNT(1)
            FROM sentiment_events
            WHERE instrument_id = ?
        """
        parameters: list[Any] = [instrument_id]
        if start_date:
            query += " AND event_date >= ?"
            parameters.append(start_date)
        if end_date:
            query += " AND event_date <= ?"
            parameters.append(end_date)
        if negative_only:
            query += " AND sentiment_score < 0"

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count = conn.execute(query, tuple(parameters)).fetchone()[0]

        return int(count or 0)

    def _summarize_metadata_table(
        self,
        *,
        table_name: str,
        date_column: str,
        extra_group_columns: tuple[str, ...],
    ) -> Dict[str, Any]:
        allowed_tables = {
            "analyst_forecasts",
            "research_reports",
            "sentiment_events",
        }
        allowed_columns = {
            "as_of_date",
            "publish_date",
            "event_date",
            "institution_name",
            "rating",
            "event_type",
            "severity",
        }
        if table_name not in allowed_tables:
            raise ValueError(f"unsupported metadata table: {table_name}")
        if date_column not in allowed_columns:
            raise ValueError(f"unsupported metadata date column: {date_column}")
        for column in extra_group_columns:
            if column not in allowed_columns:
                raise ValueError(f"unsupported metadata group column: {column}")

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            summary_row = conn.execute(
                f"""
                SELECT
                    COUNT(1) AS row_total,
                    COUNT(DISTINCT instrument_id) AS instrument_total,
                    MAX({date_column}) AS latest_item_date,
                    MAX(updated_at) AS latest_updated_at,
                    MAX(data_as_of) AS latest_data_as_of
                FROM {table_name}
                """
            ).fetchone()
            source_rows = conn.execute(
                f"""
                SELECT source, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM {table_name}
                GROUP BY source
                """
            ).fetchall()
            mode_rows = conn.execute(
                f"""
                SELECT source_mode, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM {table_name}
                GROUP BY source_mode
                """
            ).fetchall()
            extra_counts: Dict[str, Dict[str, int]] = {}
            for column in extra_group_columns:
                rows = conn.execute(
                    f"""
                    SELECT {column} AS group_value, COUNT(1) AS row_count
                    FROM {table_name}
                    GROUP BY {column}
                    """
                ).fetchall()
                extra_counts[f"{column}_counts"] = {
                    str(row["group_value"]): int(row["row_count"] or 0)
                    for row in rows
                    if row["group_value"] is not None
                }

        return {
            "row_total": int(
                (summary_row["row_total"] if summary_row is not None else 0) or 0
            ),
            "instrument_total": int(
                (summary_row["instrument_total"] if summary_row is not None else 0) or 0
            ),
            "source_counts": {
                str(row["source"]): int(row["instrument_count"] or 0)
                for row in source_rows
                if row["source"] is not None
            },
            "source_mode_counts": {
                str(row["source_mode"]): int(row["instrument_count"] or 0)
                for row in mode_rows
                if row["source_mode"] is not None
            },
            "latest_item_date": (
                None if summary_row is None else summary_row["latest_item_date"]
            ),
            "latest_updated_at": (
                None if summary_row is None else summary_row["latest_updated_at"]
            ),
            "latest_data_as_of": (
                None if summary_row is None else summary_row["latest_data_as_of"]
            ),
            **extra_counts,
        }

    def _count_metadata_instruments_by_exchange(self, table_name: str) -> Dict[str, int]:
        allowed_tables = {
            "analyst_forecasts",
            "research_reports",
            "sentiment_events",
        }
        if table_name not in allowed_tables:
            raise ValueError(f"unsupported metadata table: {table_name}")
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT exchange, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM {table_name}
                GROUP BY exchange
                """
            ).fetchall()
        return {
            str(row["exchange"]): int(row["instrument_count"] or 0)
            for row in rows
            if row["exchange"] is not None
        }

    def get_latest_technical_indicator_snapshot(
        self, instrument_id: str, *, period: str = "1d", adjustment: Optional[str] = None,
        include_summary: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch the latest persisted technical indicator snapshot."""
        query = """
            SELECT
                instrument_id, symbol, exchange, period, as_of_date, adjustment, applied_adjustment,
                calc_method, calc_version, parameter_hash, status, missing_reason, signal, trend_score,
                close_price, pct_change_1d, pct_change_20d, sma20, sma60, ema12, ema26, macd, macd_signal,
                macd_hist, rsi14, adx, plus_di, minus_di, stoch_k, stoch_d, cci, williams_r, boll_upper,
                boll_middle, boll_lower, atr14, volume_ratio, distance_to_sma20, distance_to_sma60, source,
                source_mode, data_as_of, summary_json, ingestion_run_id, created_at, updated_at
            FROM technical_indicator_latest
            WHERE instrument_id = ? AND period = ?
        """
        parameters: list[Any] = [instrument_id, period]
        if adjustment:
            query += " AND adjustment = ?"
            parameters.append(adjustment)
        query += " ORDER BY as_of_date DESC, updated_at DESC LIMIT 1"

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(query, tuple(parameters)).fetchone()

        if row is None:
            return None

        data = dict(row)
        summary_json = data.pop("summary_json", None)
        if include_summary:
            data["summary"] = self.storage._deserialize_json(summary_json) or {}
        return data

    def summarize_technical_indicator_latest(
        self, *, period: Optional[str] = None, adjustment: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return aggregate summary for persisted latest technical snapshots."""
        filters = []
        parameters: list[Any] = []
        if period:
            filters.append("period = ?")
            parameters.append(period)
        if adjustment:
            filters.append("adjustment = ?")
            parameters.append(adjustment)
        where_clause = "WHERE " + " AND ".join(filters) if filters else ""

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            summary_row = conn.execute(
                f"""
                SELECT
                    COUNT(1) AS row_total,
                    COUNT(DISTINCT instrument_id) AS instrument_total,
                    MAX(as_of_date) AS latest_as_of_date,
                    MAX(updated_at) AS latest_updated_at,
                    MAX(data_as_of) AS latest_data_as_of
                FROM technical_indicator_latest
                {where_clause}
                """,
                tuple(parameters),
            ).fetchone()
            source_rows = conn.execute(
                f"""
                SELECT source, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY source
                """,
                tuple(parameters),
            ).fetchall()
            mode_rows = conn.execute(
                f"""
                SELECT source_mode, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY source_mode
                """,
                tuple(parameters),
            ).fetchall()
            method_rows = conn.execute(
                f"""
                SELECT calc_method, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY calc_method
                """,
                tuple(parameters),
            ).fetchall()
            version_rows = conn.execute(
                f"""
                SELECT calc_version, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY calc_version
                """,
                tuple(parameters),
            ).fetchall()
            status_rows = conn.execute(
                f"""
                SELECT status, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY status
                """,
                tuple(parameters),
            ).fetchall()
            signal_rows = conn.execute(
                f"""
                SELECT signal, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY signal
                """,
                tuple(parameters),
            ).fetchall()

        return {
            "row_total": int(
                (summary_row["row_total"] if summary_row is not None else 0) or 0
            ),
            "instrument_total": int(
                (summary_row["instrument_total"] if summary_row is not None else 0) or 0
            ),
            "source_counts": {
                str(row["source"]): int(row["instrument_count"] or 0)
                for row in source_rows
                if row["source"] is not None
            },
            "source_mode_counts": {
                str(row["source_mode"]): int(row["instrument_count"] or 0)
                for row in mode_rows
                if row["source_mode"] is not None
            },
            "calc_method_counts": {
                str(row["calc_method"]): int(row["instrument_count"] or 0)
                for row in method_rows
                if row["calc_method"] is not None
            },
            "calc_version_counts": {
                str(row["calc_version"]): int(row["instrument_count"] or 0)
                for row in version_rows
                if row["calc_version"] is not None
            },
            "status_counts": {
                str(row["status"]): int(row["instrument_count"] or 0)
                for row in status_rows
                if row["status"] is not None
            },
            "signal_counts": {
                str(row["signal"]): int(row["instrument_count"] or 0)
                for row in signal_rows
                if row["signal"] is not None
            },
            "latest_as_of_date": (
                None if summary_row is None else summary_row["latest_as_of_date"]
            ),
            "latest_updated_at": (
                None if summary_row is None else summary_row["latest_updated_at"]
            ),
            "latest_data_as_of": (
                None if summary_row is None else summary_row["latest_data_as_of"]
            ),
        }

    def count_technical_indicator_latest_by_exchange(
        self, *, period: Optional[str] = None, adjustment: Optional[str] = None
    ) -> Dict[str, int]:
        """Count instruments with latest technical snapshots by exchange."""
        filters = []
        parameters: list[Any] = []
        if period:
            filters.append("period = ?")
            parameters.append(period)
        if adjustment:
            filters.append("adjustment = ?")
            parameters.append(adjustment)
        where_clause = "WHERE " + " AND ".join(filters) if filters else ""

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT exchange, COUNT(DISTINCT instrument_id) AS instrument_count
                FROM technical_indicator_latest
                {where_clause}
                GROUP BY exchange
                """,
                tuple(parameters),
            ).fetchall()
        return {
            str(row["exchange"]): int(row["instrument_count"] or 0)
            for row in rows
            if row["exchange"] is not None
        }

    def get_latest_risk_snapshot(
        self, instrument_id: str, *, include_details: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch the latest risk snapshot for one instrument."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, as_of_date, benchmark_instrument_id, volatility_20d,
                    volatility_60d, beta_60d, max_drawdown_252d, average_turnover_20d, average_amount_20d,
                    liability_to_asset, current_ratio, operating_cf_to_net_income, negative_event_count_30d,
                    risk_score, risk_level, calc_method, calc_version, parameter_hash, source, source_mode,
                    data_as_of, details_json, ingestion_run_id, created_at, updated_at
                FROM risk_snapshots
                WHERE instrument_id = ?
                ORDER BY as_of_date DESC, updated_at DESC
                LIMIT 1
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        details_json = data.pop("details_json", None)
        if include_details:
            data["details"] = self.storage._deserialize_json(details_json)
        return data
