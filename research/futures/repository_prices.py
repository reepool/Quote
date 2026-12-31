"""Futures SQLite price bars, cycle diagnostics, spreads, exposure, and readiness mixin."""

from __future__ import annotations

import sqlite3

from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.change_watermarks import append_change_record
from research.futures.constants import FUTURES_WRITE_SEMANTIC_DATE_KEYS
from research.futures.models import (
    FuturesBar,
    FuturesContractBar,
    FuturesCycleDiagnostic,
    FuturesExposureMapping,
    FuturesSpreadDefinition,
)
from research.futures.policies import (
    _date_key,
    _empty_futures_write_result,
    _hash_payload,
    _json_dumps,
    _json_loads,
    _row_to_dict,
    _stored_futures_bar_is_provisional,
)
from utils.date_utils import get_shanghai_time


class FuturesStoragePricesMixin:
    """CRUD operations for contract/series bars, coverage, diagnostics, spreads, exposures, and readiness snapshots."""

    def upsert_contract_price_bars(
        self,
        bars: Sequence[FuturesContractBar],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        result = _empty_futures_write_result()
        semantic_dates = {key: set() for key in FUTURES_WRITE_SEMANTIC_DATE_KEYS}
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for bar in bars:
                business_existing = conn.execute(
                    """
                    SELECT source, source_profile FROM futures_contract_price_bars
                    WHERE contract_id = ? AND trade_date = ? AND source_mode = ?
                    LIMIT 1
                    """,
                    (bar.contract_id, bar.trade_date, bar.source_mode),
                ).fetchone()
                existing = conn.execute(
                    """
                    SELECT raw_payload_hash, row_version, quality_flag, metadata_json,
                           created_at, trade_date
                    FROM futures_contract_price_bars
                    WHERE contract_id = ? AND trade_date = ? AND source = ? AND source_mode = ?
                    """,
                    (bar.contract_id, bar.trade_date, bar.source, bar.source_mode),
                ).fetchone()
                if existing and existing["raw_payload_hash"] == bar.raw_payload_hash:
                    metadata = dict(bar.metadata or {})
                    incoming_final = metadata.get("publication_state") == "final"
                    existing_provisional = _stored_futures_bar_is_provisional(
                        dict(existing),
                        timezone_name=str(metadata.get("publication_timezone") or "Asia/Shanghai"),
                        cutoff=str(metadata.get("publication_cutoff") or "18:00"),
                    )
                    result["unchanged"] += 1
                    if incoming_final and existing_provisional:
                        row_version = int(existing["row_version"] or 1) + 1
                        conn.execute(
                            """
                            UPDATE futures_contract_price_bars
                            SET quality_flag = ?, metadata_json = ?, ingestion_run_id = ?,
                                row_version = ?, updated_at = ?
                            WHERE contract_id = ? AND trade_date = ? AND source = ? AND source_mode = ?
                            """,
                            (
                                bar.quality_flag,
                                _json_dumps(metadata),
                                ingestion_run_id,
                                row_version,
                                now,
                                bar.contract_id,
                                bar.trade_date,
                                bar.source,
                                bar.source_mode,
                            ),
                        )
                        result["post_cutoff_verified_unchanged_rows"] += 1
                        semantic_dates["post_cutoff_verified_dates"].add(bar.trade_date)
                        semantic_dates["finalized_dates"].add(bar.trade_date)
                    continue
                if existing:
                    result["changed"] += 1
                    result["same_source_correction_rows"] += 1
                    semantic_dates["same_source_correction_dates"].add(bar.trade_date)
                else:
                    result["inserted"] += 1
                    if business_existing:
                        result["source_upgrade_rows"] += 1
                        semantic_dates["source_upgrade_dates"].add(bar.trade_date)
                    else:
                        result["new_business_date_rows"] += 1
                        semantic_dates["new_business_dates"].add(bar.trade_date)
                if (bar.metadata or {}).get("publication_state") == "final":
                    semantic_dates["finalized_dates"].add(bar.trade_date)
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                conn.execute(
                    """
                    INSERT INTO futures_contract_price_bars (
                        contract_id, instrument_id, trade_date, source, source_mode,
                        open, high, low, close, settlement, volume, open_interest,
                        amount, currency, unit, source_profile, source_interface,
                        parser_version, quality_flag, raw_payload_hash, row_version,
                        metadata_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(contract_id, trade_date, source, source_mode) DO UPDATE SET
                        instrument_id=excluded.instrument_id,
                        open=excluded.open,
                        high=excluded.high,
                        low=excluded.low,
                        close=excluded.close,
                        settlement=excluded.settlement,
                        volume=excluded.volume,
                        open_interest=excluded.open_interest,
                        amount=excluded.amount,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        source_profile=excluded.source_profile,
                        source_interface=excluded.source_interface,
                        parser_version=excluded.parser_version,
                        quality_flag=excluded.quality_flag,
                        raw_payload_hash=excluded.raw_payload_hash,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        ingestion_run_id=excluded.ingestion_run_id,
                        updated_at=excluded.updated_at
                    """,
                    (
                        bar.contract_id,
                        bar.instrument_id,
                        bar.trade_date,
                        bar.source,
                        bar.source_mode,
                        bar.open,
                        bar.high,
                        bar.low,
                        bar.close,
                        bar.settlement,
                        bar.volume,
                        bar.open_interest,
                        bar.amount,
                        bar.currency,
                        bar.unit,
                        bar.source_profile,
                        bar.source_interface,
                        bar.parser_version,
                        bar.quality_flag,
                        bar.raw_payload_hash,
                        row_version,
                        _json_dumps(bar.metadata),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="futures",
                    dataset="futures_contract_price_bars",
                    change_type="update" if existing else "insert",
                    business_key={
                        "contract_id": bar.contract_id,
                        "trade_date": bar.trade_date,
                        "source": bar.source,
                        "source_mode": bar.source_mode,
                    },
                    instrument_id=bar.instrument_id,
                    observation_date=bar.trade_date,
                    old_hash=existing["raw_payload_hash"] if existing else None,
                    new_hash=bar.raw_payload_hash,
                    row_version=row_version,
                    source=bar.source,
                    source_mode=bar.source_mode,
                    source_profile=bar.source_profile,
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                ):
                    result["changelog_written"] += 1
        for key, values in semantic_dates.items():
            result[key] = sorted(values)
        return result

    def get_contract_price_bars(
        self,
        contract_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses = ["contract_id = ?"]
        params: List[Any] = [contract_id]
        if start_date:
            clauses.append("trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("trade_date <= ?")
            params.append(_date_key(end_date))
        sql = f"""
            SELECT * FROM futures_contract_price_bars
            WHERE {' AND '.join(clauses)}
            ORDER BY trade_date ASC
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._contract_bar_payload(row) for row in rows]

    def get_exchange_price_coverage(
        self,
        exchange: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        series_ids: Optional[Sequence[str]] = None,
        publication_timezone: str = "Asia/Shanghai",
        publication_cutoff: str = "18:00",
    ) -> Dict[str, Any]:
        clauses = ["i.exchange = ?"]
        params: List[Any] = [str(exchange).upper()]
        if start_date:
            clauses.append("b.trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("b.trade_date <= ?")
            params.append(_date_key(end_date))
        scoped_series_ids = sorted({str(item) for item in (series_ids or []) if item})
        if scoped_series_ids:
            placeholders = ",".join("?" for _ in scoped_series_ids)
            clauses.append(f"b.series_id IN ({placeholders})")
            params.extend(scoped_series_ids)
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT b.series_id, b.trade_date, b.quality_flag, b.metadata_json,
                       b.created_at
                FROM futures_price_bars b
                JOIN futures_series s ON s.series_id = b.series_id
                JOIN futures_instruments i ON i.instrument_id = s.instrument_id
                WHERE {' AND '.join(clauses)}
                ORDER BY b.trade_date, b.series_id
                """,
                params,
            ).fetchall()
        final_by_date_series: Dict[str, Dict[str, bool]] = {}
        for row in rows:
            trade_date = str(row["trade_date"])
            series_id = str(row["series_id"])
            is_final = not _stored_futures_bar_is_provisional(
                dict(row),
                timezone_name=publication_timezone,
                cutoff=publication_cutoff,
            )
            series_state = final_by_date_series.setdefault(trade_date, {})
            series_state[series_id] = bool(series_state.get(series_id)) or is_final
        dates = sorted(final_by_date_series)
        finalized_dates = sorted(
            trade_date
            for trade_date, series_state in final_by_date_series.items()
            if series_state and all(series_state.values())
        )
        provisional_dates = sorted(
            trade_date
            for trade_date, series_state in final_by_date_series.items()
            if any(not is_final for is_final in series_state.values())
        )
        return {
            "exchange": str(exchange).upper(),
            "covered_dates": dates,
            "series_count_by_date": {
                trade_date: len(series_state)
                for trade_date, series_state in final_by_date_series.items()
            },
            "finalized_series_count_by_date": {
                trade_date: sum(1 for is_final in series_state.values() if is_final)
                for trade_date, series_state in final_by_date_series.items()
            },
            "provisional_series_count_by_date": {
                trade_date: sum(1 for is_final in series_state.values() if not is_final)
                for trade_date, series_state in final_by_date_series.items()
            },
            "finalized_dates": finalized_dates,
            "provisional_dates": provisional_dates,
            "actual_latest_price_date": dates[-1] if dates else None,
            "finalized_latest_price_date": finalized_dates[-1] if finalized_dates else None,
        }

    def upsert_price_bars(
        self,
        bars: Sequence[FuturesBar],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        result = _empty_futures_write_result()
        semantic_dates = {key: set() for key in FUTURES_WRITE_SEMANTIC_DATE_KEYS}
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for bar in bars:
                business_existing = conn.execute(
                    """
                    SELECT source, source_profile FROM futures_price_bars
                    WHERE series_id = ? AND trade_date = ? AND source_mode = ?
                    LIMIT 1
                    """,
                    (bar.series_id, bar.trade_date, bar.source_mode),
                ).fetchone()
                source_upgrade = False
                if str(bar.source_profile or "") == "exchange_official":
                    superseded_rows = conn.execute(
                        """
                        SELECT source, source_mode, source_profile,
                               raw_payload_hash, row_version
                        FROM futures_price_bars
                        WHERE series_id = ?
                          AND trade_date = ?
                          AND source_mode = ?
                          AND source_profile != 'exchange_official'
                        """,
                        (bar.series_id, bar.trade_date, bar.source_mode),
                    ).fetchall()
                    source_upgrade = bool(superseded_rows)
                    conn.execute(
                        """
                        DELETE FROM futures_price_bars
                        WHERE series_id = ?
                          AND trade_date = ?
                          AND source_mode = ?
                          AND source_profile != 'exchange_official'
                        """,
                        (bar.series_id, bar.trade_date, bar.source_mode),
                    )
                    for superseded in superseded_rows:
                        if append_change_record(
                            conn,
                            config=self.change_watermark_config,
                            domain="futures",
                            dataset="futures_price_bars",
                            change_type="delete_marker",
                            business_key={
                                "series_id": bar.series_id,
                                "trade_date": bar.trade_date,
                                "source": superseded["source"],
                                "source_mode": superseded["source_mode"],
                            },
                            series_id=bar.series_id,
                            observation_date=bar.trade_date,
                            old_hash=superseded["raw_payload_hash"],
                            new_hash=None,
                            row_version=int(superseded["row_version"] or 1) + 1,
                            source=superseded["source"],
                            source_mode=superseded["source_mode"],
                            source_profile=superseded["source_profile"],
                            ingestion_run_id=ingestion_run_id,
                            changed_at=now,
                        ):
                            result["changelog_written"] += 1
                else:
                    official_existing = conn.execute(
                        """
                        SELECT 1 FROM futures_price_bars
                        WHERE series_id = ?
                          AND trade_date = ?
                          AND source_mode = ?
                          AND source_profile = 'exchange_official'
                        LIMIT 1
                        """,
                        (bar.series_id, bar.trade_date, bar.source_mode),
                    ).fetchone()
                    if official_existing:
                        result["unchanged"] += 1
                        continue
                existing = conn.execute(
                    """
                    SELECT raw_payload_hash, row_version, quality_flag, metadata_json,
                           created_at, trade_date
                    FROM futures_price_bars
                    WHERE series_id = ? AND trade_date = ? AND source = ? AND source_mode = ?
                    """,
                    (bar.series_id, bar.trade_date, bar.source, bar.source_mode),
                ).fetchone()
                if existing and existing["raw_payload_hash"] == bar.raw_payload_hash:
                    metadata = dict(bar.metadata or {})
                    incoming_final = metadata.get("publication_state") == "final"
                    existing_provisional = _stored_futures_bar_is_provisional(
                        dict(existing),
                        timezone_name=str(metadata.get("publication_timezone") or "Asia/Shanghai"),
                        cutoff=str(metadata.get("publication_cutoff") or "18:00"),
                    )
                    result["unchanged"] += 1
                    if incoming_final and existing_provisional:
                        row_version = int(existing["row_version"] or 1) + 1
                        conn.execute(
                            """
                            UPDATE futures_price_bars
                            SET quality_flag = ?, metadata_json = ?, ingestion_run_id = ?,
                                row_version = ?, updated_at = ?
                            WHERE series_id = ? AND trade_date = ? AND source = ? AND source_mode = ?
                            """,
                            (
                                bar.quality_flag,
                                _json_dumps(metadata),
                                ingestion_run_id,
                                row_version,
                                now,
                                bar.series_id,
                                bar.trade_date,
                                bar.source,
                                bar.source_mode,
                            ),
                        )
                        result["post_cutoff_verified_unchanged_rows"] += 1
                        semantic_dates["post_cutoff_verified_dates"].add(bar.trade_date)
                        semantic_dates["finalized_dates"].add(bar.trade_date)
                    continue
                if existing:
                    result["changed"] += 1
                    result["same_source_correction_rows"] += 1
                    semantic_dates["same_source_correction_dates"].add(bar.trade_date)
                else:
                    result["inserted"] += 1
                    if source_upgrade or business_existing:
                        result["source_upgrade_rows"] += 1
                        semantic_dates["source_upgrade_dates"].add(bar.trade_date)
                    else:
                        result["new_business_date_rows"] += 1
                        semantic_dates["new_business_dates"].add(bar.trade_date)
                if (bar.metadata or {}).get("publication_state") == "final":
                    semantic_dates["finalized_dates"].add(bar.trade_date)
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                conn.execute(
                    """
                    INSERT INTO futures_price_bars (
                        series_id, trade_date, source, source_mode, open, high, low,
                        close, settlement, volume, open_interest, amount, currency,
                        unit, source_profile, source_interface, parser_version,
                        quality_flag, raw_payload_hash, row_version, metadata_json,
                        ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id, trade_date, source, source_mode) DO UPDATE SET
                        open=excluded.open,
                        high=excluded.high,
                        low=excluded.low,
                        close=excluded.close,
                        settlement=excluded.settlement,
                        volume=excluded.volume,
                        open_interest=excluded.open_interest,
                        amount=excluded.amount,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        source_profile=excluded.source_profile,
                        source_interface=excluded.source_interface,
                        parser_version=excluded.parser_version,
                        quality_flag=excluded.quality_flag,
                        raw_payload_hash=excluded.raw_payload_hash,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        ingestion_run_id=excluded.ingestion_run_id,
                        updated_at=excluded.updated_at
                    """,
                    (
                        bar.series_id,
                        bar.trade_date,
                        bar.source,
                        bar.source_mode,
                        bar.open,
                        bar.high,
                        bar.low,
                        bar.close,
                        bar.settlement,
                        bar.volume,
                        bar.open_interest,
                        bar.amount,
                        bar.currency,
                        bar.unit,
                        bar.source_profile,
                        bar.source_interface,
                        bar.parser_version,
                        bar.quality_flag,
                        bar.raw_payload_hash,
                        row_version,
                        _json_dumps(bar.metadata),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="futures",
                    dataset="futures_price_bars",
                    change_type="update" if existing else "insert",
                    business_key={
                        "series_id": bar.series_id,
                        "trade_date": bar.trade_date,
                        "source": bar.source,
                        "source_mode": bar.source_mode,
                    },
                    series_id=bar.series_id,
                    observation_date=bar.trade_date,
                    old_hash=existing["raw_payload_hash"] if existing else None,
                    new_hash=bar.raw_payload_hash,
                    row_version=row_version,
                    source=bar.source,
                    source_mode=bar.source_mode,
                    source_profile=bar.source_profile,
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                ):
                    result["changelog_written"] += 1
        for key, values in semantic_dates.items():
            result[key] = sorted(values)
        return result

    def get_price_bars(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses = ["series_id = ?"]
        params: List[Any] = [series_id]
        if start_date:
            clauses.append("trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("trade_date <= ?")
            params.append(_date_key(end_date))
        sql = f"""
            SELECT * FROM futures_price_bars
            WHERE {' AND '.join(clauses)}
            ORDER BY trade_date ASC
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._bar_payload(row) for row in rows]

    def get_latest_bar(self, series_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM futures_price_bars
                WHERE series_id = ?
                ORDER BY trade_date DESC
                LIMIT 1
                """,
                (series_id,),
            ).fetchone()
        return self._bar_payload(row) if row else None

    def upsert_cycle_diagnostics(
        self,
        diagnostics: Sequence[FuturesCycleDiagnostic],
    ) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in diagnostics:
                conn.execute(
                    """
                    INSERT INTO futures_cycle_diagnostics (
                        series_id, as_of_date, lookback_years, latest_price,
                        mean_price, median_price, percentile, mean_deviation_pct,
                        rolling_volatility, window_high, window_low,
                        drawdown_from_high, distance_from_low, cycle_state,
                        history_coverage_ratio, observation_count,
                        min_required_observations, calc_method, calc_version,
                        input_hash, warnings_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id, as_of_date, lookback_years) DO UPDATE SET
                        latest_price=excluded.latest_price,
                        mean_price=excluded.mean_price,
                        median_price=excluded.median_price,
                        percentile=excluded.percentile,
                        mean_deviation_pct=excluded.mean_deviation_pct,
                        rolling_volatility=excluded.rolling_volatility,
                        window_high=excluded.window_high,
                        window_low=excluded.window_low,
                        drawdown_from_high=excluded.drawdown_from_high,
                        distance_from_low=excluded.distance_from_low,
                        cycle_state=excluded.cycle_state,
                        history_coverage_ratio=excluded.history_coverage_ratio,
                        observation_count=excluded.observation_count,
                        min_required_observations=excluded.min_required_observations,
                        calc_method=excluded.calc_method,
                        calc_version=excluded.calc_version,
                        input_hash=excluded.input_hash,
                        warnings_json=excluded.warnings_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.series_id,
                        item.as_of_date,
                        item.lookback_years,
                        item.latest_price,
                        item.mean_price,
                        item.median_price,
                        item.percentile,
                        item.mean_deviation_pct,
                        item.rolling_volatility,
                        item.window_high,
                        item.window_low,
                        item.drawdown_from_high,
                        item.distance_from_low,
                        item.cycle_state,
                        item.history_coverage_ratio,
                        item.observation_count,
                        item.min_required_observations,
                        item.calc_method,
                        item.calc_version,
                        item.input_hash,
                        _json_dumps(item.warnings),
                        now,
                        now,
                    ),
                )
        return len(diagnostics)

    def get_cycle_diagnostics(
        self,
        series_id: str,
        *,
        as_of_date: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        params: List[Any] = [series_id]
        if as_of_date:
            date_filter = """
            AND as_of_date = (
                SELECT MAX(as_of_date)
                FROM futures_cycle_diagnostics
                WHERE series_id = ? AND as_of_date <= ?
            )
            """
            params.append(series_id)
            params.append(_date_key(as_of_date))
        else:
            date_filter = """
            AND as_of_date = (
                SELECT MAX(as_of_date)
                FROM futures_cycle_diagnostics
                WHERE series_id = ?
            )
            """
            params.append(series_id)
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_cycle_diagnostics
                WHERE series_id = ?
                {date_filter}
                ORDER BY lookback_years
                """,
                params,
            ).fetchall()
        return [self._diagnostic_payload(row) for row in rows]

    def upsert_spread_definitions(self, definitions: Sequence[FuturesSpreadDefinition]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in definitions:
                conn.execute(
                    """
                    INSERT INTO futures_spread_definitions (
                        spread_id, name, formula_version, legs_json, unit, currency,
                        valid_from, valid_to, active, notes, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(spread_id) DO UPDATE SET
                        name=excluded.name,
                        formula_version=excluded.formula_version,
                        legs_json=excluded.legs_json,
                        unit=excluded.unit,
                        currency=excluded.currency,
                        valid_from=excluded.valid_from,
                        valid_to=excluded.valid_to,
                        active=excluded.active,
                        notes=excluded.notes,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.spread_id,
                        item.name,
                        item.formula_version,
                        _json_dumps(item.legs),
                        item.unit,
                        item.currency,
                        item.valid_from,
                        item.valid_to,
                        1 if item.active else 0,
                        item.notes,
                        now,
                        now,
                    ),
                )
        return len(definitions)

    def list_spread_definitions(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            where = "WHERE active = 1" if active_only else ""
            rows = conn.execute(
                f"SELECT * FROM futures_spread_definitions {where} ORDER BY spread_id"
            ).fetchall()
        return [self._spread_definition_payload(row) for row in rows]

    def get_spread_values(
        self,
        spread_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses = ["spread_id = ?"]
        params: List[Any] = [spread_id]
        if start_date:
            clauses.append("trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("trade_date <= ?")
            params.append(_date_key(end_date))
        sql = f"""
            SELECT * FROM futures_spread_values
            WHERE {' AND '.join(clauses)}
            ORDER BY trade_date ASC
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [_row_to_dict(row) for row in rows]

    def upsert_spread_values(self, values: Sequence[Dict[str, Any]]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in values:
                conn.execute(
                    """
                    INSERT INTO futures_spread_values (
                        spread_id, trade_date, value, currency, unit, calc_version,
                        input_hash, quality_flag, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(spread_id, trade_date, calc_version) DO UPDATE SET
                        value=excluded.value,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        input_hash=excluded.input_hash,
                        quality_flag=excluded.quality_flag,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item["spread_id"],
                        item["trade_date"],
                        item.get("value"),
                        item.get("currency") or "CNY",
                        item.get("unit") or "",
                        item.get("calc_version") or "futures_spread.v1",
                        item.get("input_hash") or "",
                        item.get("quality_flag") or "ok",
                        now,
                        now,
                    ),
                )
        return len(values)

    def upsert_exposure_mappings(self, mappings: Sequence[FuturesExposureMapping]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in mappings:
                conn.execute(
                    """
                    INSERT INTO futures_exposure_mappings (
                        mapping_id, scope_type, scope_id, product_name,
                        revenue_series_id, cost_series_ids_json, spread_ids_json,
                        direction, transmission_strength, lag_days, confidence,
                        source, valid_from, valid_to, notes, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(mapping_id) DO UPDATE SET
                        scope_type=excluded.scope_type,
                        scope_id=excluded.scope_id,
                        product_name=excluded.product_name,
                        revenue_series_id=excluded.revenue_series_id,
                        cost_series_ids_json=excluded.cost_series_ids_json,
                        spread_ids_json=excluded.spread_ids_json,
                        direction=excluded.direction,
                        transmission_strength=excluded.transmission_strength,
                        lag_days=excluded.lag_days,
                        confidence=excluded.confidence,
                        source=excluded.source,
                        valid_from=excluded.valid_from,
                        valid_to=excluded.valid_to,
                        notes=excluded.notes,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.mapping_id,
                        item.scope_type,
                        item.scope_id,
                        item.product_name,
                        item.revenue_series_id,
                        _json_dumps(item.cost_series_ids),
                        _json_dumps(item.spread_ids),
                        item.direction,
                        item.transmission_strength,
                        item.lag_days,
                        item.confidence,
                        item.source,
                        item.valid_from,
                        item.valid_to,
                        item.notes,
                        now,
                        now,
                    ),
                )
        return len(mappings)

    def get_exposure_mappings(self, *, scope_type: str, scope_id: str) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM futures_exposure_mappings
                WHERE scope_type = ? AND scope_id = ?
                ORDER BY product_name, mapping_id
                """,
                (scope_type, scope_id),
            ).fetchall()
        return [self._exposure_payload(row) for row in rows]

    def save_readiness_snapshot(self, payload: Dict[str, Any]) -> str:
        now = get_shanghai_time().isoformat()
        snapshot_id = _hash_payload({"as_of": now, "payload": payload})[:24]
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO futures_readiness_snapshots (
                    snapshot_id, as_of_date, status, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    snapshot_id,
                    now[:10],
                    str(payload.get("status") or "unknown"),
                    _json_dumps(payload),
                    now,
                ),
            )
        return snapshot_id

    @staticmethod
    def _contract_bar_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _bar_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _diagnostic_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["warnings"] = _json_loads(payload.pop("warnings_json", None), [])
        return payload

    @staticmethod
    def _spread_definition_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["active"] = bool(payload.get("active"))
        payload["legs"] = _json_loads(payload.pop("legs_json", None), [])
        return payload

    @staticmethod
    def _exposure_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["cost_series_ids"] = _json_loads(payload.pop("cost_series_ids_json", None), [])
        payload["spread_ids"] = _json_loads(payload.pop("spread_ids_json", None), [])
        return payload
