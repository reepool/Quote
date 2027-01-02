"""Narrow repository for valuation history and valuation input SQLite tables."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict
from typing import Any, Dict, Generator, List, Optional

from research.change_watermarks import append_change_record
from research.providers.base import (
    ValuationHistorySnapshot,
    ValuationInputSnapshot,
)
from research.repositories.valuation_payload_codec import (
    compact_metric_detail,
    compact_valuation_history_details_payload,
    deserialize_valuation_json,
    expand_metric_detail,
    expand_valuation_history_details_payload,
    first_metric_numerator,
    keep_compact_json_value,
    map_compact_json_keys,
    unmap_compact_json_keys,
    valuation_history_details_json,
)
from utils.date_utils import get_shanghai_time


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _semantic_hash(value: Dict[str, Any]) -> str:
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _is_share_unit(unit: Optional[str]) -> bool:
    normalized = str(unit or "").strip().lower()
    return normalized in {"share", "shares", "股"}


_VALUATION_HISTORY_UPSERT_SQL = """
    INSERT INTO valuation_history (
        instrument_id, symbol, exchange, as_of_date, currency,
        close_price, market_cap, float_market_cap,
        pe_ratio, pb_ratio, ps_ratio,
        pe_static, pe_ttm, pe_forward, pb_mrq,
        ps_static, ps_ttm, ps_forward,
        calc_method, calc_version, parameter_hash,
        source, source_mode, data_as_of, details_json,
        row_hash, row_version, ingestion_run_id, created_at, updated_at
    ) VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
    )
    ON CONFLICT(instrument_id, as_of_date, calc_method, calc_version, parameter_hash)
    DO UPDATE SET
        symbol = excluded.symbol, exchange = excluded.exchange,
        currency = excluded.currency, close_price = excluded.close_price,
        market_cap = excluded.market_cap, float_market_cap = excluded.float_market_cap,
        pe_ratio = excluded.pe_ratio, pb_ratio = excluded.pb_ratio,
        ps_ratio = excluded.ps_ratio, pe_static = excluded.pe_static,
        pe_ttm = excluded.pe_ttm, pe_forward = excluded.pe_forward,
        pb_mrq = excluded.pb_mrq, ps_static = excluded.ps_static,
        ps_ttm = excluded.ps_ttm, ps_forward = excluded.ps_forward,
        source = excluded.source, source_mode = excluded.source_mode,
        data_as_of = excluded.data_as_of, details_json = excluded.details_json,
        row_hash = excluded.row_hash, row_version = excluded.row_version,
        ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
"""


def _valuation_history_row_tuple(
    snapshot: ValuationHistorySnapshot,
    *,
    now: str,
    details_json: str,
    row_hash: str,
    row_version: int,
    ingestion_run_id: Optional[int],
) -> tuple[Any, ...]:
    return (
        snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
        snapshot.as_of_date, snapshot.currency, snapshot.close_price,
        snapshot.market_cap, snapshot.float_market_cap, snapshot.pe_ratio,
        snapshot.pb_ratio, snapshot.ps_ratio, snapshot.pe_static,
        snapshot.pe_ttm, snapshot.pe_forward, snapshot.pb_mrq,
        snapshot.ps_static, snapshot.ps_ttm, snapshot.ps_forward,
        snapshot.calc_method, snapshot.calc_version, snapshot.parameter_hash,
        snapshot.source, snapshot.source_mode, now, details_json,
        row_hash, row_version, ingestion_run_id, now, now,
    )


class ValuationRepository:
    """Narrow repository for valuation_history and valuation_inputs persistence."""

    def __init__(self, storage: Any):
        self._storage = storage

    @contextmanager
    def _valuation_scope(self) -> Generator[None, None, None]:
        uses_separate = getattr(self._storage, "_uses_separate_valuation_database", None)
        active_db_path = getattr(self._storage, "_active_db_path", None)
        if callable(uses_separate) and uses_separate() and active_db_path is None:
            with self._storage.valuation_database_scope():
                yield
        elif not callable(uses_separate):
            with self._storage.valuation_database_scope():
                yield
        else:
            yield

    @staticmethod
    def _valuation_history_details_json(value: Dict[str, Any]) -> str:
        return valuation_history_details_json(value)

    @staticmethod
    def compact_valuation_history_details_payload(
        value: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        return compact_valuation_history_details_payload(value)

    @staticmethod
    def expand_valuation_history_details_payload(value: Dict[str, Any]) -> Dict[str, Any]:
        return expand_valuation_history_details_payload(value)

    @staticmethod
    def _compact_metric_detail(
        metric_detail: Dict[str, Any], *, shared_numerator: Any
    ) -> Dict[str, Any]:
        return compact_metric_detail(metric_detail, shared_numerator=shared_numerator)

    @staticmethod
    def _expand_metric_detail(
        metric_name: str, metric_detail: Dict[str, Any], *, shared_numerator: Any
    ) -> Dict[str, Any]:
        return expand_metric_detail(
            metric_name, metric_detail, shared_numerator=shared_numerator
        )

    @staticmethod
    def _map_compact_json_keys(
        value: Dict[str, Any], key_map: Dict[str, str]
    ) -> Dict[str, Any]:
        return map_compact_json_keys(value, key_map)

    @staticmethod
    def _unmap_compact_json_keys(
        value: Dict[str, Any], key_map: Dict[str, str]
    ) -> Dict[str, Any]:
        return unmap_compact_json_keys(value, key_map)

    @staticmethod
    def _first_metric_numerator(metrics: Dict[str, Any]) -> Optional[Any]:
        return first_metric_numerator(metrics)

    @staticmethod
    def _keep_compact_json_value(value: Any) -> bool:
        return keep_compact_json_value(value)

    def _compute_history_change_state(
        self,
        conn: sqlite3.Connection,
        snapshot: ValuationHistorySnapshot,
    ) -> tuple[str, Optional[sqlite3.Row], Optional[str], str, int, bool]:
        details_json = self._valuation_history_details_json(snapshot.details_json)
        semantic_payload = asdict(snapshot)
        semantic_payload["details_json"] = deserialize_valuation_json(details_json) or {}
        row_hash = _semantic_hash(semantic_payload)
        existing = conn.execute(
            """
            SELECT * FROM valuation_history
            WHERE instrument_id = ? AND as_of_date = ? AND calc_method = ?
              AND calc_version = ? AND parameter_hash = ?
            """,
            (
                snapshot.instrument_id, snapshot.as_of_date,
                snapshot.calc_method, snapshot.calc_version, snapshot.parameter_hash,
            ),
        ).fetchone()
        old_hash = None
        if existing is not None:
            old_payload = dict(existing)
            old_payload["details_json"] = deserialize_valuation_json(
                old_payload.get("details_json")
            ) or {}
            for key in (
                "data_as_of", "row_hash", "row_version",
                "ingestion_run_id", "created_at", "updated_at",
            ):
                old_payload.pop(key, None)
            old_hash = existing["row_hash"] or _semantic_hash(old_payload)
        changed = existing is None or old_hash != row_hash
        row_version = (
            1 if existing is None else int(existing["row_version"] or 1) + int(changed)
        )
        return details_json, existing, old_hash, row_hash, row_version, changed

    def upsert_valuation_history(
        self,
        snapshot: ValuationHistorySnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
        return_stats: bool = False,
    ) -> Optional[Dict[str, int]]:
        """Upsert one derived valuation history row."""
        with self._valuation_scope():
            now = get_shanghai_time().isoformat()
            change_watermark_config = getattr(self._storage, "change_watermark_config", None)
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                (
                    details_json, existing, old_hash, row_hash, row_version, changed,
                ) = self._compute_history_change_state(conn, snapshot)
                conn.execute(
                    _VALUATION_HISTORY_UPSERT_SQL,
                    _valuation_history_row_tuple(
                        snapshot, now=now, details_json=details_json,
                        row_hash=row_hash, row_version=row_version,
                        ingestion_run_id=ingestion_run_id,
                    ),
                )
                changelog_written = False
                if changed:
                    changelog_written = append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="valuation",
                        dataset="valuation_history",
                        change_type="update" if existing else "insert",
                        business_key={
                            "instrument_id": snapshot.instrument_id,
                            "as_of_date": snapshot.as_of_date,
                            "calc_method": snapshot.calc_method,
                            "calc_version": snapshot.calc_version,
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

    def upsert_valuation_history_many(
        self,
        snapshots: list[ValuationHistorySnapshot],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert derived valuation history rows in one transaction."""
        if not snapshots:
            return
        with self._valuation_scope():
            now = get_shanghai_time().isoformat()
            change_watermark_config = getattr(self._storage, "change_watermark_config", None)
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = []
                change_states = []
                for snapshot in snapshots:
                    (
                        details_json, existing, old_hash, row_hash, row_version, changed,
                    ) = self._compute_history_change_state(conn, snapshot)
                    rows.append(
                        _valuation_history_row_tuple(
                            snapshot, now=now, details_json=details_json,
                            row_hash=row_hash, row_version=row_version,
                            ingestion_run_id=ingestion_run_id,
                        )
                    )
                    change_states.append(
                        (snapshot, existing, old_hash, row_hash, row_version, changed)
                    )
                conn.executemany(_VALUATION_HISTORY_UPSERT_SQL, rows)
                for snapshot, existing, old_hash, row_hash, row_version, changed in change_states:
                    if not changed:
                        continue
                    append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="valuation",
                        dataset="valuation_history",
                        change_type="update" if existing else "insert",
                        business_key={
                            "instrument_id": snapshot.instrument_id,
                            "as_of_date": snapshot.as_of_date,
                            "calc_method": snapshot.calc_method,
                            "calc_version": snapshot.calc_version,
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

    def get_existing_valuation_history_dates(
        self,
        instrument_id: str,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        calc_method: str,
        calc_version: str,
        parameter_hash: str,
        parameter_hashes: Optional[List[str]] = None,
    ) -> set[str]:
        """Return dates already present for one valuation-history identity."""
        with self._valuation_scope():
            hash_values = [
                str(item) for item in (parameter_hashes or [parameter_hash]) if str(item)
            ]
            if not hash_values:
                hash_values = [parameter_hash]
            hash_placeholders = ", ".join("?" for _ in hash_values)
            query = """
                SELECT as_of_date FROM valuation_history
                WHERE instrument_id = ? AND calc_method = ? AND calc_version = ?
                  AND parameter_hash IN ({hash_placeholders})
            """.format(hash_placeholders=hash_placeholders)
            parameters: list[Any] = [instrument_id, calc_method, calc_version, *hash_values]
            if start_date:
                query += " AND as_of_date >= ?"
                parameters.append(start_date)
            if end_date:
                query += " AND as_of_date <= ?"
                parameters.append(end_date)

            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(query, tuple(parameters)).fetchall()
            return {str(row[0]) for row in rows}

    def upsert_valuation_input(
        self,
        snapshot: ValuationInputSnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
        return_stats: bool = False,
    ) -> Optional[Dict[str, int]]:
        """Upsert one explicit valuation input row into valuation storage."""
        with self._valuation_scope():
            if (
                snapshot.shares_outstanding is not None or snapshot.float_shares is not None
            ) and not _is_share_unit(snapshot.unit):
                raise ValueError(
                    "share-count valuation inputs require an explicit share unit"
                )
            now = get_shanghai_time().isoformat()
            diagnostics_json = json.dumps(
                snapshot.diagnostics_json, ensure_ascii=False, sort_keys=True
            )
            data_as_of = snapshot.data_as_of or snapshot.as_of_date
            semantic_payload = asdict(snapshot)
            semantic_payload["data_as_of"] = data_as_of
            row_hash = _semantic_hash(semantic_payload)
            change_watermark_config = getattr(self._storage, "change_watermark_config", None)
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                existing = conn.execute(
                    """
                    SELECT * FROM valuation_inputs
                    WHERE instrument_id = ? AND as_of_date = ? AND source = ?
                      AND source_mode = ? AND input_kind = ?
                    """,
                    (
                        snapshot.instrument_id, snapshot.as_of_date,
                        snapshot.source, snapshot.source_mode, snapshot.input_kind,
                    ),
                ).fetchone()
                old_hash = None
                if existing is not None:
                    old_payload = dict(existing)
                    old_payload["diagnostics_json"] = deserialize_valuation_json(
                        old_payload.get("diagnostics_json")
                    ) or {}
                    for key in (
                        "row_hash", "row_version", "ingestion_run_id",
                        "created_at", "updated_at",
                    ):
                        old_payload.pop(key, None)
                    old_hash = existing["row_hash"] or _semantic_hash(old_payload)
                changed = existing is None or old_hash != row_hash
                row_version = (
                    1 if existing is None else int(existing["row_version"] or 1) + int(changed)
                )
                conn.execute(
                    """
                    INSERT INTO valuation_inputs (
                        instrument_id, symbol, exchange, as_of_date, currency,
                        market_cap, shares_outstanding, float_market_cap, float_shares,
                        source, source_mode, input_kind, unit, data_as_of,
                        diagnostics_json, row_hash, row_version,
                        ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(instrument_id, as_of_date, source, source_mode, input_kind)
                    DO UPDATE SET
                        symbol = excluded.symbol, exchange = excluded.exchange,
                        currency = excluded.currency, market_cap = excluded.market_cap,
                        shares_outstanding = excluded.shares_outstanding,
                        float_market_cap = excluded.float_market_cap,
                        float_shares = excluded.float_shares, unit = excluded.unit,
                        data_as_of = excluded.data_as_of,
                        diagnostics_json = excluded.diagnostics_json,
                        row_hash = excluded.row_hash, row_version = excluded.row_version,
                        ingestion_run_id = excluded.ingestion_run_id,
                        updated_at = excluded.updated_at
                    """,
                    (
                        snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                        snapshot.as_of_date, snapshot.currency, snapshot.market_cap,
                        snapshot.shares_outstanding, snapshot.float_market_cap,
                        snapshot.float_shares, snapshot.source, snapshot.source_mode,
                        snapshot.input_kind, snapshot.unit, data_as_of, diagnostics_json,
                        row_hash, row_version, ingestion_run_id, now, now,
                    ),
                )
                changelog_written = False
                if changed:
                    changelog_written = append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="valuation",
                        dataset="valuation_inputs",
                        change_type="update" if existing else "insert",
                        business_key={
                            "instrument_id": snapshot.instrument_id,
                            "as_of_date": snapshot.as_of_date,
                            "source": snapshot.source,
                            "source_mode": snapshot.source_mode,
                            "input_kind": snapshot.input_kind,
                        },
                        instrument_id=snapshot.instrument_id,
                        observation_date=snapshot.as_of_date,
                        old_hash=old_hash,
                        new_hash=row_hash,
                        row_version=row_version,
                        source=snapshot.source,
                        source_mode=snapshot.source_mode,
                        source_profile=snapshot.input_kind,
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

    def get_valuation_history_rows(
        self,
        instrument_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 120,
        include_details: bool = True,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> list[Dict[str, Any]]:
        """Fetch valuation history rows for one instrument."""
        with self._valuation_scope():
            query = """
                SELECT instrument_id, symbol, exchange, as_of_date, currency,
                       close_price, market_cap, float_market_cap,
                       pe_ratio, pb_ratio, ps_ratio, pe_static, pe_ttm, pe_forward,
                       pb_mrq, ps_static, ps_ttm, ps_forward,
                       calc_method, calc_version, parameter_hash,
                       source, source_mode, data_as_of, details_json,
                       ingestion_run_id, created_at, updated_at
                FROM valuation_history
                WHERE instrument_id = ?
            """
            parameters: list[Any] = [instrument_id]
            if start_date:
                query += " AND as_of_date >= ?"
                parameters.append(start_date)
            if end_date:
                query += " AND as_of_date <= ?"
                parameters.append(end_date)
            if calc_method:
                query += " AND calc_method = ?"
                parameters.append(calc_method)
            if calc_version:
                query += " AND calc_version = ?"
                parameters.append(calc_version)
            hash_values = [
                str(item)
                for item in (parameter_hashes or ([parameter_hash] if parameter_hash else []))
                if str(item)
            ]
            if hash_values:
                placeholders = ", ".join("?" for _ in hash_values)
                query += f" AND parameter_hash IN ({placeholders})"
                parameters.extend(hash_values)
            query += " ORDER BY as_of_date DESC"
            if parameter_hash and hash_values:
                query += ", CASE WHEN parameter_hash = ? THEN 0 ELSE 1 END"
                parameters.append(parameter_hash)
            query_limit = limit
            if parameter_hash and len(hash_values) > 1 and limit > 0:
                query_limit = limit * len(hash_values)
            if query_limit > 0:
                query += " LIMIT ?"
                parameters.append(query_limit)

            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(query, tuple(parameters)).fetchall()

            items = []
            seen_dates: set[str] = set()
            for row in rows:
                item = dict(row)
                if parameter_hash and len(hash_values) > 1:
                    as_of_date = str(item.get("as_of_date") or "")
                    if as_of_date in seen_dates:
                        continue
                    seen_dates.add(as_of_date)
                details_json = item.pop("details_json", None)
                if include_details:
                    item["details"] = deserialize_valuation_json(details_json)
                items.append(item)
            if limit > 0:
                items = items[:limit]
            return items

    def get_valuation_inputs(
        self,
        instrument_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 0,
        include_diagnostics: bool = True,
    ) -> list[Dict[str, Any]]:
        """Fetch explicit valuation inputs for one instrument."""
        with self._valuation_scope():
            query = """
                SELECT instrument_id, symbol, exchange, as_of_date, currency,
                       market_cap, shares_outstanding, float_market_cap, float_shares,
                       source, source_mode, input_kind, unit, data_as_of,
                       diagnostics_json, ingestion_run_id, created_at, updated_at
                FROM valuation_inputs
                WHERE instrument_id = ?
            """
            parameters: list[Any] = [instrument_id]
            if start_date:
                query += " AND as_of_date >= ?"
                parameters.append(start_date)
            if end_date:
                query += " AND as_of_date <= ?"
                parameters.append(end_date)
            query += " ORDER BY as_of_date DESC, updated_at DESC"
            if limit > 0:
                query += " LIMIT ?"
                parameters.append(limit)

            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(query, tuple(parameters)).fetchall()

            items = []
            for row in rows:
                item = dict(row)
                diagnostics_json = item.pop("diagnostics_json", None)
                if include_diagnostics:
                    item["diagnostics"] = deserialize_valuation_json(diagnostics_json) or {}
                items.append(item)
            return items

    def get_latest_valuation_input(
        self,
        instrument_id: str,
        *,
        as_of_date: str,
        include_diagnostics: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Fetch the latest valuation input available on or before as_of_date."""
        rows = self.get_valuation_inputs(
            instrument_id, end_date=as_of_date, limit=0, include_diagnostics=include_diagnostics
        )
        available_rows = [
            row for row in rows
            if str(row.get("data_as_of") or row.get("as_of_date") or "") <= as_of_date
        ]
        return available_rows[0] if available_rows else None

    def get_latest_valuation_history_row(
        self,
        instrument_id: str,
        *,
        as_of_date: Optional[str] = None,
        include_details: bool = True,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch the latest valuation history row for one instrument."""
        end_date = None if as_of_date is None else str(as_of_date)[:10]
        rows = self.get_valuation_history_rows(
            instrument_id, end_date=end_date, limit=1, include_details=include_details,
            calc_method=calc_method, calc_version=calc_version,
            parameter_hash=parameter_hash, parameter_hashes=parameter_hashes,
        )
        return rows[0] if rows else None

    def summarize_valuation_history(
        self,
        *,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Return aggregate summary for instruments with valuation history."""
        return self.summarize_valuation_history_for_identity(
            calc_method=calc_method, calc_version=calc_version,
            parameter_hash=parameter_hash, parameter_hashes=parameter_hashes,
        )

    def summarize_valuation_history_for_identity(
        self,
        *,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Return aggregate summary for instruments with valuation history."""
        with self._valuation_scope():
            filters: list[str] = []
            params: list[Any] = []
            if calc_method:
                filters.append("calc_method = ?")
                params.append(calc_method)
            if calc_version:
                filters.append("calc_version = ?")
                params.append(calc_version)
            hash_values = [
                str(item)
                for item in (parameter_hashes or ([parameter_hash] if parameter_hash else []))
                if str(item)
            ]
            if hash_values:
                placeholders = ", ".join("?" for _ in hash_values)
                filters.append(f"parameter_hash IN ({placeholders})")
                params.extend(hash_values)
            where_clause = "" if not filters else "WHERE " + " AND ".join(filters)
            latest_where = where_clause
            latest_rows_query = """
                WITH latest AS (
                    SELECT instrument_id, MAX(as_of_date) AS latest_as_of_date
                    FROM valuation_history
                    {latest_where}
                    GROUP BY instrument_id
                )
                SELECT vh.* FROM valuation_history vh
                JOIN latest ON latest.instrument_id = vh.instrument_id
                           AND latest.latest_as_of_date = vh.as_of_date
                {where_clause}
            """.format(
                latest_where=latest_where,
                where_clause=where_clause.replace("calc_", "vh.calc_").replace(
                    "parameter_hash", "vh.parameter_hash"
                ),
            )
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                summary_row = conn.execute(
                    f"""
                    SELECT COUNT(DISTINCT instrument_id) AS total,
                           MAX(as_of_date) AS latest_as_of_date,
                           MAX(updated_at) AS latest_updated_at,
                           MAX(data_as_of) AS latest_data_as_of
                    FROM valuation_history
                    {where_clause}
                    """,
                    tuple(params),
                ).fetchone()
                dist_rows = {
                    col: conn.execute(
                        f"SELECT {col}, COUNT(DISTINCT instrument_id) AS row_count "
                        f"FROM ({latest_rows_query}) GROUP BY {col}",
                        tuple(params + params),
                    ).fetchall()
                    for col in ("source", "source_mode", "calc_method", "calc_version")
                }

            def _counts(col: str) -> Dict[str, int]:
                return {
                    str(row[col]): int(row["row_count"] or 0)
                    for row in dist_rows[col]
                    if row[col] is not None
                }

            return {
                "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
                "source_counts": _counts("source"),
                "source_mode_counts": _counts("source_mode"),
                "calc_method_counts": _counts("calc_method"),
                "calc_version_counts": _counts("calc_version"),
                "latest_as_of_date": None if summary_row is None else summary_row["latest_as_of_date"],
                "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
                "latest_data_as_of": None if summary_row is None else summary_row["latest_data_as_of"],
            }

    def count_valuation_history_by_exchange(
        self,
        *,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Dict[str, int]:
        """Count instruments with valuation history per exchange."""
        return self.count_valuation_history_by_exchange_for_identity(
            calc_method=calc_method, calc_version=calc_version,
            parameter_hash=parameter_hash, parameter_hashes=parameter_hashes,
        )

    def count_valuation_history_by_exchange_for_identity(
        self,
        *,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Dict[str, int]:
        """Count instruments with valuation history per exchange."""
        with self._valuation_scope():
            filters: list[str] = []
            params: list[Any] = []
            if calc_method:
                filters.append("calc_method = ?")
                params.append(calc_method)
            if calc_version:
                filters.append("calc_version = ?")
                params.append(calc_version)
            hash_values = [
                str(item)
                for item in (parameter_hashes or ([parameter_hash] if parameter_hash else []))
                if str(item)
            ]
            if hash_values:
                placeholders = ", ".join("?" for _ in hash_values)
                filters.append(f"parameter_hash IN ({placeholders})")
                params.extend(hash_values)
            where_clause = "" if not filters else "WHERE " + " AND ".join(filters)
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"SELECT exchange, COUNT(DISTINCT instrument_id) AS row_count "
                    f"FROM valuation_history {where_clause} GROUP BY exchange",
                    tuple(params),
                ).fetchall()
            return {
                str(row["exchange"]): int(row["row_count"] or 0)
                for row in rows
                if row["exchange"] is not None
            }

    def summarize_valuation_input_coverage(
        self, *, instrument_ids: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """Return aggregate coverage for explicit market-cap/share-count inputs."""
        with self._valuation_scope():
            filters: List[str] = []
            params: List[Any] = []
            if instrument_ids is not None:
                normalized_ids = [
                    str(item).strip() for item in instrument_ids if str(item).strip()
                ]
                if not normalized_ids:
                    return {
                        "instrument_count": 0, "market_cap_count": 0,
                        "shares_outstanding_count": 0, "source_counts": {},
                        "source_mode_counts": {}, "latest_as_of_date": None,
                        "latest_updated_at": None,
                    }
                placeholders = ", ".join("?" for _ in normalized_ids)
                filters.append(f"vi.instrument_id IN ({placeholders})")
                params.extend(normalized_ids)
            where_clause = "" if not filters else "WHERE " + " AND ".join(filters)
            latest_rows_query = f"""
                WITH latest AS (
                    SELECT instrument_id, MAX(as_of_date) AS latest_as_of_date
                    FROM valuation_inputs GROUP BY instrument_id
                )
                SELECT vi.* FROM valuation_inputs vi
                JOIN latest ON latest.instrument_id = vi.instrument_id
                           AND latest.latest_as_of_date = vi.as_of_date
                {where_clause}
            """
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                row = conn.execute(
                    f"""
                    SELECT
                        COUNT(DISTINCT instrument_id) AS instrument_count,
                        COUNT(DISTINCT CASE WHEN market_cap IS NOT NULL AND market_cap > 0 THEN instrument_id END) AS market_cap_count,
                        COUNT(DISTINCT CASE WHEN shares_outstanding IS NOT NULL AND shares_outstanding > 0 THEN instrument_id END) AS shares_outstanding_count,
                        COUNT(DISTINCT CASE WHEN (market_cap IS NOT NULL AND market_cap > 0) OR (shares_outstanding IS NOT NULL AND shares_outstanding > 0) THEN instrument_id END) AS usable_input_count,
                        MAX(as_of_date) AS latest_as_of_date,
                        MAX(updated_at) AS latest_updated_at
                    FROM ({latest_rows_query})
                    """,
                    tuple(params),
                ).fetchone()
                source_rows = conn.execute(
                    f"SELECT source, COUNT(DISTINCT instrument_id) AS row_count FROM ({latest_rows_query}) GROUP BY source",
                    tuple(params),
                ).fetchall()
                mode_rows = conn.execute(
                    f"SELECT source_mode, COUNT(DISTINCT instrument_id) AS row_count FROM ({latest_rows_query}) GROUP BY source_mode",
                    tuple(params),
                ).fetchall()

            return {
                "instrument_count": int((row["instrument_count"] if row is not None else 0) or 0),
                "market_cap_count": int((row["market_cap_count"] if row is not None else 0) or 0),
                "shares_outstanding_count": int((row["shares_outstanding_count"] if row is not None else 0) or 0),
                "usable_input_count": int((row["usable_input_count"] if row is not None else 0) or 0),
                "source_counts": {
                    str(item["source"]): int(item["row_count"] or 0)
                    for item in source_rows if item["source"] is not None
                },
                "source_mode_counts": {
                    str(item["source_mode"]): int(item["row_count"] or 0)
                    for item in mode_rows if item["source_mode"] is not None
                },
                "latest_as_of_date": None if row is None else row["latest_as_of_date"],
                "latest_updated_at": None if row is None else row["latest_updated_at"],
            }

    def summarize_valuation_metric_coverage(
        self,
        *,
        metric_fields: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Summarize latest valuation metric coverage by metric variant."""
        with self._valuation_scope():
            allowed_fields = {
                "pe_ratio", "pb_ratio", "ps_ratio", "pe_static", "pe_ttm",
                "pe_forward", "pb_mrq", "ps_static", "ps_ttm", "ps_forward",
            }
            fields = [
                field for field in (metric_fields or sorted(allowed_fields))
                if field in allowed_fields
            ]
            if not fields:
                return {"metrics": {}, "instrument_count": 0}

            filters: List[str] = []
            params: List[Any] = []
            if instrument_ids is not None:
                normalized_ids = [
                    str(item).strip() for item in instrument_ids if str(item).strip()
                ]
                if not normalized_ids:
                    return {"metrics": {}, "instrument_count": 0}
                placeholders = ", ".join("?" for _ in normalized_ids)
                filters.append(f"vh.instrument_id IN ({placeholders})")
                params.extend(normalized_ids)
            latest_filters: List[str] = []
            latest_params: List[Any] = []
            if calc_method:
                filters.append("vh.calc_method = ?")
                params.append(calc_method)
                latest_filters.append("calc_method = ?")
                latest_params.append(calc_method)
            if calc_version:
                filters.append("vh.calc_version = ?")
                params.append(calc_version)
                latest_filters.append("calc_version = ?")
                latest_params.append(calc_version)
            hash_values = [
                str(item)
                for item in (parameter_hashes or ([parameter_hash] if parameter_hash else []))
                if str(item)
            ]
            if hash_values:
                placeholders = ", ".join("?" for _ in hash_values)
                filters.append(f"vh.parameter_hash IN ({placeholders})")
                params.extend(hash_values)
                latest_filters.append(f"parameter_hash IN ({placeholders})")
                latest_params.extend(hash_values)
            where_clause = "" if not filters else "WHERE " + " AND ".join(filters)
            latest_where_clause = (
                "" if not latest_filters else "WHERE " + " AND ".join(latest_filters)
            )
            metric_selects = ",\n                        ".join(
                f"COUNT(DISTINCT CASE WHEN vh.{field} IS NOT NULL AND vh.{field} > 0 "
                f"THEN vh.instrument_id END) AS {field}_count"
                for field in fields
            )
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                row = conn.execute(
                    f"""
                    WITH latest AS (
                        SELECT instrument_id, MAX(as_of_date) AS latest_as_of_date
                        FROM valuation_history {latest_where_clause}
                        GROUP BY instrument_id
                    )
                    SELECT COUNT(DISTINCT vh.instrument_id) AS instrument_count,
                           {metric_selects}
                    FROM valuation_history vh
                    JOIN latest ON latest.instrument_id = vh.instrument_id
                               AND latest.latest_as_of_date = vh.as_of_date
                    {where_clause}
                    """,
                    tuple(latest_params + params),
                ).fetchone()

            instrument_count = int((row["instrument_count"] if row is not None else 0) or 0)
            metrics = {}
            for field in fields:
                covered = int((row[f"{field}_count"] if row is not None else 0) or 0)
                metrics[field] = {
                    "covered_instruments": covered,
                    "coverage_ratio": covered / instrument_count if instrument_count > 0 else None,
                }
            return {"instrument_count": instrument_count, "metrics": metrics}

    def get_latest_peer_valuation_rows(
        self,
        benchmark_code: str,
        *,
        exclude_instrument_id: Optional[str] = None,
        taxonomy_system: str = "sw",
        taxonomy_version: Optional[str] = None,
        benchmark_field: str = "sw_l2_code",
        as_of_date: Optional[str] = None,
        limit: Optional[int] = None,
        include_details: bool = False,
        calc_method: Optional[str] = None,
        calc_version: Optional[str] = None,
        parameter_hash: Optional[str] = None,
        parameter_hashes: Optional[List[str]] = None,
    ) -> list[Dict[str, Any]]:
        """Fetch latest valuation rows for peers in the configured Shenwan level."""
        if benchmark_field not in {"sw_l1_code", "sw_l2_code", "sw_l3_code"}:
            return []

        cutoff = str(as_of_date)[:10] if as_of_date else None
        membership_query = f"""
            SELECT instrument_id FROM industry_memberships
            WHERE taxonomy_system = ? AND mapping_status = 'authoritative'
              AND {benchmark_field} = ?
        """
        membership_parameters: list[Any] = [taxonomy_system, benchmark_code]
        if taxonomy_version is not None:
            membership_query += " AND taxonomy_version = ?"
            membership_parameters.append(taxonomy_version)
        if exclude_instrument_id is not None:
            membership_query += " AND instrument_id != ?"
            membership_parameters.append(exclude_instrument_id)

        uses_separate_fn = getattr(self._storage, "_uses_separate_valuation_database", None)
        uses_separate = bool(callable(uses_separate_fn) and uses_separate_fn())
        has_active_route = hasattr(self._storage, "_active_db_path")
        previous_db_path = getattr(self._storage, "_active_db_path", None)
        if uses_separate and has_active_route and previous_db_path is None:
            self._storage._active_db_path = self._storage.db_path
        try:
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                tables = {
                    str(r["name"])
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                if cutoff and "industry_classification_history" in tables:
                    target_codes: set[str] = {str(benchmark_code)}
                    if "industry_taxonomy" in tables:
                        frontier: List[str] = [str(benchmark_code)]
                        for _ in range(2):
                            if not frontier:
                                break
                            ph = ", ".join("?" for _ in frontier)
                            tax_params: List[Any] = [taxonomy_system, *frontier]
                            tax_sql = (
                                f"SELECT industry_code FROM industry_taxonomy "
                                f"WHERE taxonomy_system = ? AND parent_code IN ({ph})"
                            )
                            if taxonomy_version is not None:
                                tax_sql += " AND taxonomy_version = ?"
                                tax_params.append(taxonomy_version)
                            children = [
                                str(r["industry_code"])
                                for r in conn.execute(tax_sql, tuple(tax_params)).fetchall()
                                if r["industry_code"] is not None
                            ]
                            frontier = [c for c in children if c not in target_codes]
                            target_codes.update(frontier)
                    hist_sql = """
                        SELECT instrument_id, official_industry_code,
                               substr(COALESCE(official_start_date, official_update_time, ''), 1, 10) AS eff_date
                        FROM industry_classification_history
                        WHERE taxonomy_system = ?
                    """
                    hist_params: List[Any] = [taxonomy_system]
                    if taxonomy_version is not None:
                        hist_sql += " AND taxonomy_version = ?"
                        hist_params.append(taxonomy_version)
                    if exclude_instrument_id is not None:
                        hist_sql += " AND instrument_id != ?"
                        hist_params.append(exclude_instrument_id)
                    hist_sql += (
                        " ORDER BY COALESCE(official_start_date, official_update_time, created_at) ASC,"
                        " COALESCE(official_update_time, updated_at) ASC"
                    )
                    hist_rows = conn.execute(hist_sql, tuple(hist_params)).fetchall()
                    instruments_with_history: set[str] = set()
                    latest_eligible: Dict[str, str] = {}
                    for hrow in hist_rows:
                        iid = str(hrow["instrument_id"])
                        instruments_with_history.add(iid)
                        eff = str(hrow["eff_date"] or "")
                        if eff and eff <= cutoff:
                            latest_eligible[iid] = str(hrow["official_industry_code"] or "")
                    peer_ids = [
                        iid for iid, code in latest_eligible.items() if code in target_codes
                    ]
                    if "industry_memberships" in tables:
                        fallback_sql = (
                            membership_query
                            + " AND (effective_date IS NULL OR substr(effective_date, 1, 10) <= ?)"
                        )
                        fallback_rows = conn.execute(
                            fallback_sql, tuple([*membership_parameters, cutoff])
                        ).fetchall()
                        for frow in fallback_rows:
                            iid = str(frow["instrument_id"])
                            if iid not in instruments_with_history and iid not in peer_ids:
                                peer_ids.append(iid)
                else:
                    peer_ids = [
                        row["instrument_id"]
                        for row in conn.execute(
                            membership_query, tuple(membership_parameters)
                        ).fetchall()
                    ]
        finally:
            if has_active_route:
                self._storage._active_db_path = previous_db_path

        if not peer_ids:
            return []

        peer_placeholders = ", ".join("?" for _ in peer_ids)
        valuation_filters: list[str] = []
        latest_filters: list[str] = []
        valuation_params: list[Any] = []
        latest_params: list[Any] = []
        if cutoff:
            valuation_filters.append("vh.as_of_date <= ?")
            valuation_params.append(cutoff)
            latest_filters.append("vh2.as_of_date <= ?")
            latest_params.append(cutoff)
        if calc_method:
            valuation_filters.append("vh.calc_method = ?")
            valuation_params.append(calc_method)
            latest_filters.append("vh2.calc_method = ?")
            latest_params.append(calc_method)
        if calc_version:
            valuation_filters.append("vh.calc_version = ?")
            valuation_params.append(calc_version)
            latest_filters.append("vh2.calc_version = ?")
            latest_params.append(calc_version)
        hash_values = [
            str(item)
            for item in (parameter_hashes or ([parameter_hash] if parameter_hash else []))
            if str(item)
        ]
        if hash_values:
            hash_placeholders = ", ".join("?" for _ in hash_values)
            valuation_filters.append(f"vh.parameter_hash IN ({hash_placeholders})")
            valuation_params.extend(hash_values)
            latest_filters.append(f"vh2.parameter_hash IN ({hash_placeholders})")
            latest_params.extend(hash_values)
        valuation_where = "" if not valuation_filters else " AND " + " AND ".join(valuation_filters)
        latest_where = "" if not latest_filters else " AND " + " AND ".join(latest_filters)
        latest_query = f"""
            SELECT vh.instrument_id, vh.symbol, vh.exchange, vh.as_of_date, vh.currency,
                   vh.close_price, vh.market_cap, vh.pe_ratio, vh.pb_ratio, vh.ps_ratio,
                   vh.pe_static, vh.pe_ttm, vh.pe_forward, vh.pb_mrq,
                   vh.ps_static, vh.ps_ttm, vh.ps_forward,
                   vh.calc_method, vh.calc_version, vh.parameter_hash,
                   vh.source, vh.source_mode, vh.data_as_of, vh.details_json,
                   vh.ingestion_run_id, vh.created_at, vh.updated_at
            FROM valuation_history vh
            WHERE vh.instrument_id IN ({peer_placeholders}) {valuation_where}
              AND vh.as_of_date = (
                  SELECT MAX(vh2.as_of_date) FROM valuation_history vh2
                  WHERE vh2.instrument_id = vh.instrument_id {latest_where}
              )
            ORDER BY vh.pe_ratio ASC, vh.instrument_id ASC
        """
        query_params = tuple(peer_ids) + tuple(valuation_params) + tuple(latest_params)
        with self._valuation_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                sql_limit = None if (parameter_hash and len(hash_values) > 1) else limit
                if sql_limit is not None and sql_limit > 0:
                    latest_query += " LIMIT ?"
                    valuation_rows = conn.execute(
                        latest_query, query_params + (sql_limit,)
                    ).fetchall()
                else:
                    valuation_rows = conn.execute(latest_query, query_params).fetchall()

        items = []
        by_instrument: dict[str, Dict[str, Any]] = {}
        for row in valuation_rows:
            item = dict(row)
            if parameter_hash and len(hash_values) > 1:
                instrument_id = str(item.get("instrument_id") or "")
                existing = by_instrument.get(instrument_id)
                if existing is None or (
                    existing.get("parameter_hash") != parameter_hash
                    and item.get("parameter_hash") == parameter_hash
                ):
                    by_instrument[instrument_id] = item
                continue
            details_json = item.pop("details_json", None)
            if include_details:
                item["details"] = deserialize_valuation_json(details_json)
            items.append(item)
            if limit is not None and limit > 0 and len(items) >= limit:
                break
        if parameter_hash and len(hash_values) > 1:
            raw_items = sorted(
                by_instrument.values(),
                key=lambda item: (
                    item.get("pe_ratio") is None,
                    item.get("pe_ratio") if item.get("pe_ratio") is not None else 0,
                    str(item.get("instrument_id") or ""),
                ),
            )
            for item in raw_items:
                details_json = item.pop("details_json", None)
                if include_details:
                    item["details"] = deserialize_valuation_json(details_json)
                items.append(item)
                if limit is not None and limit > 0 and len(items) >= limit:
                    break
        return items
