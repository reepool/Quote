"""Narrow repository for ingestion runs, raw payload audits, announcement governance, and disclosure events."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict
from typing import Any, Dict, List, Optional, Sequence

from research.announcements.models import (
    AnnouncementRecord,
    AnnouncementScanResult,
    ProviderCursor,
)
from utils import db_logger
from utils.date_utils import get_shanghai_time


class IngestionWatermarkRepository:
    """Persist and query ingestion run watermarks, announcement scan/audit state, and disclosure events."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def start_ingestion_run(
        self,
        *,
        domain: str,
        job_name: str,
        market: Optional[str] = None,
        source: Optional[str] = None,
        mode: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> int:
        """Create a new ingestion run row."""
        if self._is_financial_domain(domain) and self.storage._active_db_path is None:
            with self.storage.financial_database_scope():
                return self.start_ingestion_run(
                    domain=domain, job_name=job_name, market=market, source=source, mode=mode,
                    metadata=metadata,
                )
        if self._is_valuation_domain(domain) and self.storage._active_db_path is None:
            with self.storage.valuation_database_scope():
                return self.start_ingestion_run(
                    domain=domain, job_name=job_name, market=market, source=source, mode=mode,
                    metadata=metadata,
                )
        now = get_shanghai_time().isoformat()
        metadata_json = json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                INSERT INTO ingestion_runs (
                    domain, job_name, market, source, mode, status, shadow_mode, started_at, metadata_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    domain,
                    job_name,
                    market,
                    source,
                    mode,
                    "running",
                    1 if self.storage.research_config.storage.shadow_mode else 0,
                    now,
                    metadata_json,
                    now,
                    now,
                ),
            )
            conn.commit()
            run_id = int(cursor.lastrowid)
            if self._is_financial_domain(domain):
                self.storage._financial_ingestion_run_ids.add(run_id)
            if self._is_valuation_domain(domain):
                self.storage._valuation_ingestion_run_ids.add(run_id)
            return run_id

    def finish_ingestion_run(
        self,
        run_id: int,
        *,
        status: str,
        rows_written: int = 0,
        error_message: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Update an ingestion run on completion."""
        if run_id in self.storage._financial_ingestion_run_ids and self.storage._active_db_path is None:
            with self.storage.financial_database_scope():
                return self.finish_ingestion_run(
                    run_id,
                    status=status,
                    rows_written=rows_written,
                    error_message=error_message,
                    metadata=metadata,
                )
        if run_id in self.storage._valuation_ingestion_run_ids and self.storage._active_db_path is None:
            with self.storage.valuation_database_scope():
                return self.finish_ingestion_run(
                    run_id,
                    status=status,
                    rows_written=rows_written,
                    error_message=error_message,
                    metadata=metadata,
                )
        now = get_shanghai_time().isoformat()
        metadata_json = json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                UPDATE ingestion_runs
                SET status = ?,
                    rows_written = ?,
                    error_message = ?,
                    metadata_json = ?,
                    completed_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    status, rows_written, error_message, metadata_json, now, now, run_id,
                ),
            )
            conn.commit()

        from research.storage import IngestionRunRecord

        return IngestionRunRecord(run_id=run_id, status=status)

    def finalize_stale_ingestion_runs(
        self, *, domain: str, job_names: Sequence[str], stale_before: str
    ) -> List[Dict[str, Any]]:
        """Mark stale running ingestion records as failed and return their details."""
        if self._is_financial_domain(domain) and self.storage._active_db_path is None:
            with self.storage.financial_database_scope():
                return self.finalize_stale_ingestion_runs(
                    domain=domain,
                    job_names=job_names,
                    stale_before=stale_before,
                )
        if self._is_valuation_domain(domain) and self.storage._active_db_path is None:
            with self.storage.valuation_database_scope():
                return self.finalize_stale_ingestion_runs(
                    domain=domain,
                    job_names=job_names,
                    stale_before=stale_before,
                )

        normalized_job_names = [
            str(name).strip() for name in job_names if str(name).strip()
        ]
        if not normalized_job_names:
            return []

        now = get_shanghai_time().isoformat()
        reason = "auto-finalized stale running ingestion record"
        placeholders = ", ".join("?" for _ in normalized_job_names)
        params: List[Any] = [domain, *normalized_job_names, stale_before]
        recovered: List[Dict[str, Any]] = []

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT id, job_name, started_at, updated_at, metadata_json
                FROM ingestion_runs
                WHERE domain = ?
                  AND job_name IN ({placeholders})
                  AND status = 'running'
                  AND COALESCE(updated_at, started_at, created_at) < ?
                ORDER BY started_at, id
                """,
                params,
            ).fetchall()
            for row in rows:
                item = dict(row)
                metadata = self.storage._deserialize_json(item.get("metadata_json")) or {}
                if not isinstance(metadata, dict):
                    metadata = {"original_metadata": metadata}
                metadata["stale_run_recovery"] = {
                    "recovered_at": now,
                    "stale_before": stale_before,
                    "reason": reason,
                }
                cursor = conn.execute(
                    """
                    UPDATE ingestion_runs
                    SET status = 'failed',
                        completed_at = ?,
                        updated_at = ?,
                        error_message = ?,
                        metadata_json = ?
                    WHERE id = ? AND status = 'running'
                    """,
                    (
                        now,
                        now,
                        reason,
                        json.dumps(metadata, ensure_ascii=False, sort_keys=True),
                        item["id"],
                    ),
                )
                if cursor.rowcount != 1:
                    continue
                recovered.append(
                    {
                        "run_id": int(item["id"]),
                        "job_name": str(item["job_name"]),
                        "started_at": item.get("started_at"),
                        "last_updated_at": item.get("updated_at"),
                    }
                )
            conn.commit()

        return recovered

    def get_latest_successful_ingestion_run(
        self, *, domain: str, job_name: str, market: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Return the latest successful ingestion run for checkpointing."""
        if self._is_financial_domain(domain) and self.storage._active_db_path is None:
            with self.storage.financial_database_scope():
                return self.get_latest_successful_ingestion_run(
                    domain=domain,
                    job_name=job_name,
                    market=market,
                )
        if self._is_valuation_domain(domain) and self.storage._active_db_path is None:
            with self.storage.valuation_database_scope():
                return self.get_latest_successful_ingestion_run(
                    domain=domain,
                    job_name=job_name,
                    market=market,
                )
        filters = ["domain = ?", "job_name = ?", "status = ?"]
        params: List[Any] = [domain, job_name, "success"]
        if market is not None:
            filters.append("market = ?")
            params.append(market)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                f"""
                SELECT *
                FROM ingestion_runs
                WHERE {' AND '.join(filters)}
                ORDER BY completed_at DESC, id DESC
                LIMIT 1
                """,
                params,
            ).fetchone()

        if row is None:
            return None
        item = dict(row)
        item["metadata"] = self.storage._deserialize_json(item.pop("metadata_json", None)) or {}
        return item

    def store_raw_payload(
        self,
        *,
        domain: str,
        instrument_id: Optional[str],
        source: str,
        source_mode: str,
        payload: Dict[str, Any],
        payload_hash: str,
        ingestion_run_id: Optional[int] = None,
    ) -> int:
        """Store or replace a raw payload snapshot."""
        if self._is_financial_domain(domain) and self.storage._active_db_path is None:
            with self.storage.financial_database_scope():
                return self.store_raw_payload(
                    domain=domain, instrument_id=instrument_id, source=source, source_mode=source_mode,
                    payload=payload, payload_hash=payload_hash, ingestion_run_id=ingestion_run_id,
                )
        if self._is_valuation_domain(domain) and self.storage._active_db_path is None:
            with self.storage.valuation_database_scope():
                return self.store_raw_payload(
                    domain=domain, instrument_id=instrument_id, source=source, source_mode=source_mode,
                    payload=payload, payload_hash=payload_hash, ingestion_run_id=ingestion_run_id,
                )
        now = get_shanghai_time().isoformat()
        payload_json = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                INSERT INTO raw_payload_audit (
                    domain, instrument_id, source, source_mode, payload_hash, payload_json, fetched_at,
                    ingestion_run_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain, instrument_id, source, payload_hash)
                DO UPDATE SET
                    payload_json = excluded.payload_json, fetched_at = excluded.fetched_at,
                    ingestion_run_id = excluded.ingestion_run_id""",
                (
                    domain, instrument_id, source, source_mode, payload_hash, payload_json, now,
                    ingestion_run_id, now,
                ),
            )
            conn.commit()
            return int(cursor.lastrowid or 0)

    @staticmethod
    def _is_financial_domain(domain: Optional[str]) -> bool:
        return str(domain or "").startswith("financial")

    @staticmethod
    def _is_valuation_domain(domain: Optional[str]) -> bool:
        return str(domain or "").startswith("valuation")

    def get_announcement_scan_state(
        self, *, purpose_key: str, source: str, scope_key: str
    ) -> Optional[Dict[str, Any]]:
        """Return one source-neutral announcement checkpoint."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT *
                FROM announcement_scan_state
                WHERE purpose_key = ? AND source = ? AND scope_key = ?
                LIMIT 1
                """,
                (
                    str(purpose_key).strip(),
                    str(source).strip().lower(),
                    str(scope_key).strip(),
                ),
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        item["scope"] = self.storage._deserialize_json(item.pop("scope_json", None)) or {}
        item["attempts"] = self.storage._deserialize_json(item.pop("attempts_json", None)) or []
        item["metadata"] = self.storage._deserialize_json(item.pop("metadata_json", None)) or {}
        item["is_complete"] = bool(item.get("is_complete"))
        if item.get("committed_cursor_kind") and item.get("committed_cursor_value"):
            item["committed_cursor"] = {
                "kind": item["committed_cursor_kind"],
                "value": item["committed_cursor_value"],
            }
        else:
            item["committed_cursor"] = None
        return item

    def upsert_announcement_scan_state(
        self,
        *,
        scan_result: AnnouncementScanResult,
        normalized_scope: Optional[Dict[str, Any]] = None,
        selected_announcements: Optional[int] = None,
        last_scan_started_at: Optional[str] = None,
        last_scan_completed_at: Optional[str] = None,
        attempts: Optional[List[Dict[str, Any]]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Atomically persist diagnostics and conservatively commit provider cursor."""
        query = scan_result.query
        scope_key = query.scope.scope_key
        scope = normalized_scope or query.scope.stable_scope_payload()
        source = scan_result.source
        purpose_key = query.purpose_key
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            prior = conn.execute(
                """
                SELECT committed_cursor_kind, committed_cursor_value, max_published_at,
                       created_at
                FROM announcement_scan_state
                WHERE purpose_key = ? AND source = ? AND scope_key = ?
                """,
                (purpose_key, source, scope_key),
            ).fetchone()
            prior_cursor = (
                ProviderCursor(
                    kind=str(prior["committed_cursor_kind"]),
                    value=str(prior["committed_cursor_value"]),
                )
                if prior is not None
                and prior["committed_cursor_kind"]
                and prior["committed_cursor_value"]
                else None
            )
            committed_cursor = (
                scan_result.provider_cursor
                if scan_result.cursor_commit_allowed
                and scan_result.provider_cursor is not None
                else prior_cursor
            )
            if (
                committed_cursor is not None
                and prior_cursor is not None
                and committed_cursor.kind == prior_cursor.kind == "published_at"
                and committed_cursor.value < prior_cursor.value
            ):
                committed_cursor = prior_cursor
            committed_max_published_at = (
                scan_result.max_published_at
                if scan_result.cursor_commit_allowed
                and scan_result.max_published_at is not None
                else (None if prior is None else prior["max_published_at"])
            )
            if (
                committed_max_published_at is not None
                and prior is not None
                and prior["max_published_at"] is not None
            ):
                committed_max_published_at = max(
                    str(committed_max_published_at),
                    str(prior["max_published_at"]),
                )
            merged_metadata = {
                **(metadata or {}),
                "cursor_commit_allowed": scan_result.cursor_commit_allowed,
                "observed_max_published_at": scan_result.max_published_at,
            }
            conn.execute(
                """
                INSERT INTO announcement_scan_state (
                    purpose_key, source, scope_key, scope_json,
                    committed_cursor_kind, committed_cursor_value,
                    max_published_at, last_scan_started_at,
                    last_scan_completed_at, pages_scanned, requests_made,
                    announcements_seen, selected_announcements, status,
                    is_complete, stop_reason, attempts_json, metadata_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(purpose_key, source, scope_key) DO UPDATE SET
                    scope_json = excluded.scope_json, committed_cursor_kind = excluded.committed_cursor_kind,
                    committed_cursor_value = excluded.committed_cursor_value,
                    max_published_at = excluded.max_published_at,
                    last_scan_started_at = excluded.last_scan_started_at,
                    last_scan_completed_at = excluded.last_scan_completed_at,
                    pages_scanned = excluded.pages_scanned, requests_made = excluded.requests_made,
                    announcements_seen = excluded.announcements_seen,
                    selected_announcements = excluded.selected_announcements, status = excluded.status,
                    is_complete = excluded.is_complete, stop_reason = excluded.stop_reason,
                    attempts_json = excluded.attempts_json, metadata_json = excluded.metadata_json,
                    updated_at = excluded.updated_at""",
                (
                    purpose_key,
                    source,
                    scope_key,
                    json.dumps(scope, ensure_ascii=False, sort_keys=True, default=str),
                    None if committed_cursor is None else committed_cursor.kind,
                    None if committed_cursor is None else committed_cursor.value,
                    committed_max_published_at,
                    last_scan_started_at,
                    last_scan_completed_at or now,
                    scan_result.pages_scanned,
                    scan_result.requests_made,
                    scan_result.announcements_seen,
                    len(scan_result.selected_records)
                    if selected_announcements is None
                    else int(selected_announcements),
                    scan_result.status,
                    int(scan_result.is_complete),
                    scan_result.stop_reason,
                    json.dumps(attempts or [], ensure_ascii=False, sort_keys=True, default=str),
                    json.dumps(merged_metadata, ensure_ascii=False, sort_keys=True, default=str),
                    now if prior is None else prior["created_at"],
                    now,
                ),
            )
            conn.commit()
        db_logger.info(
            "[ResearchStorage] Announcement cursor decision: purpose=%s source=%s scope_key=%s "
            "status=%s complete=%s commit_allowed=%s committed_cursor=%s stop_reason=%s "
            "pages=%s records=%s selected=%s",
            purpose_key,
            source,
            scope_key,
            scan_result.status,
            scan_result.is_complete,
            scan_result.cursor_commit_allowed,
            None if committed_cursor is None else committed_cursor.value,
            scan_result.stop_reason,
            scan_result.pages_scanned,
            scan_result.announcements_seen,
            len(scan_result.selected_records)
            if selected_announcements is None
            else int(selected_announcements),
        )
        state = self.get_announcement_scan_state(
            purpose_key=purpose_key,
            source=source,
            scope_key=scope_key,
        )
        if state is None:
            raise RuntimeError("announcement scan state write did not persist")
        return state

    def store_announcement_audit(
        self,
        *,
        purpose_key: str,
        record: AnnouncementRecord,
        instrument_id: Optional[str] = None,
        symbol: Optional[str] = None,
        ingestion_run_id: Optional[int] = None,
        scope_key: Optional[str] = None,
        context_metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Idempotently store one purpose-specific normalized announcement."""
        now = get_shanghai_time().isoformat()
        effective_symbol = symbol or (record.symbols[0] if record.symbols else None)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO announcement_audit (
                    purpose_key, source, announcement_key,
                    source_announcement_id, instrument_id, symbol,
                    exchange, market, published_at, published_at_raw,
                    title, attachments_json, selection_reasons_json,
                    diagnostics_json, raw_payload_json, ingestion_run_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(purpose_key, announcement_key, instrument_id)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange, market = excluded.market,
                    published_at = excluded.published_at, published_at_raw = excluded.published_at_raw,
                    title = excluded.title, attachments_json = excluded.attachments_json,
                    selection_reasons_json = excluded.selection_reasons_json,
                    diagnostics_json = excluded.diagnostics_json, raw_payload_json = excluded.raw_payload_json,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    str(purpose_key).strip(),
                    record.source,
                    record.announcement_key,
                    record.source_announcement_id,
                    instrument_id or "",
                    effective_symbol,
                    record.exchange,
                    record.market,
                    record.published_at,
                    None
                    if record.published_at_raw is None
                    else str(record.published_at_raw),
                    record.title,
                    json.dumps(
                        [asdict(item) for item in record.attachments],
                        ensure_ascii=False,
                        sort_keys=True,
                        default=str,
                    ),
                    json.dumps(record.selection_reasons, ensure_ascii=False, sort_keys=True),
                    json.dumps(record.diagnostics, ensure_ascii=False, sort_keys=True),
                    json.dumps(record.raw_payload, ensure_ascii=False, sort_keys=True, default=str),
                    ingestion_run_id,
                    now,
                    now,
                ),
            )
            normalized_scope_key = str(scope_key or "").strip()
            if normalized_scope_key:
                context = dict(context_metadata or {})
                conn.execute(
                    """
                    INSERT INTO announcement_audit_context (
                        purpose_key, source, announcement_key, instrument_id,
                        scope_key, source_event_key, window_index,
                        search_start_date, search_end_date, search_basis,
                        context_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(
                        purpose_key, announcement_key, instrument_id, scope_key
                    ) DO UPDATE SET
                        source_event_key = excluded.source_event_key, window_index = excluded.window_index,
                        search_start_date = excluded.search_start_date,
                        search_end_date = excluded.search_end_date, search_basis = excluded.search_basis,
                        context_json = excluded.context_json, ingestion_run_id = excluded.ingestion_run_id,
                        updated_at = excluded.updated_at""",
                    (
                        str(purpose_key).strip(),
                        record.source,
                        record.announcement_key,
                        instrument_id or "",
                        normalized_scope_key,
                        str(context.get("source_event_key") or ""),
                        context.get("window_index"),
                        context.get("search_start_date"),
                        context.get("search_end_date"),
                        context.get("search_basis"),
                        json.dumps(
                            context,
                            ensure_ascii=False,
                            sort_keys=True,
                            default=str,
                        ),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
            conn.commit()

    def list_announcement_audit(
        self, *, purpose_key: str, source: Optional[str] = None, instrument_ids: Optional[List[str]] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Return bounded source-neutral operational audit rows."""
        bounded_limit = min(1000, max(1, int(limit)))
        params: List[Any] = [str(purpose_key).strip()]
        where = ["purpose_key = ?"]
        if source:
            where.append("source = ?")
            params.append(str(source).strip().lower())
        ids = [str(item) for item in (instrument_ids or []) if str(item)]
        if ids:
            where.append(f"instrument_id IN ({','.join('?' for _ in ids)})")
            params.extend(ids)
        params.append(bounded_limit)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT *
                FROM announcement_audit
                WHERE {' AND '.join(where)}
                ORDER BY published_at DESC, updated_at DESC
                LIMIT ?
                """,
                params,
            ).fetchall()
        output: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["attachments"] = self.storage._deserialize_json(
                item.pop("attachments_json", None)
            ) or []
            item["selection_reasons"] = self.storage._deserialize_json(
                item.pop("selection_reasons_json", None)
            ) or []
            item["diagnostics"] = self.storage._deserialize_json(
                item.pop("diagnostics_json", None)
            ) or []
            item["raw_payload"] = self.storage._deserialize_json(
                item.pop("raw_payload_json", None)
            ) or {}
            output.append(item)
        return output

    def reset_corporate_action_announcement_governance(
        self, *, purpose_key: str, instrument_ids: List[str], source_event_keys: List[str],
        preserve_instrument_ids: Optional[List[str]] = None,
        preserve_announcement_ids: Optional[List[str]] = None, dry_run: bool = True
    ) -> Dict[str, int]:
        """Remove selected corporate-action scan lineage for a clean rebuild."""
        normalized_instruments = {
            str(item).strip() for item in instrument_ids if str(item).strip()
        }
        normalized_events = {
            str(item).strip() for item in source_event_keys if str(item).strip()
        }
        protected_instruments = {
            str(item).strip() for item in (preserve_instrument_ids or [])
            if str(item).strip()
        }
        preserved = {
            str(item).strip() for item in (preserve_announcement_ids or [])
            if str(item).strip()
        }
        if not normalized_instruments and not normalized_events:
            return {
                "scan_states": 0,
                "announcement_audit_contexts": 0,
                "announcement_audits": 0,
            }

        def matches_scope(row: sqlite3.Row) -> bool:
            scope = self.storage._deserialize_json(row["scope_json"]) or {}
            metadata = self.storage._deserialize_json(row["metadata_json"]) or {}
            options = scope.get("source_options") or {}
            selection = metadata.get("selection_metadata") or {}
            event_key = str(
                options.get("source_event_key")
                or selection.get("source_event_key")
                or ""
            ).strip()
            instrument_id = str(scope.get("instrument_id") or "").strip()
            if event_key:
                return event_key in normalized_events
            return bool(
                instrument_id
                and instrument_id in normalized_instruments
                and instrument_id not in protected_instruments
            )

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            scan_rows = conn.execute(
                """
                SELECT purpose_key, source, scope_key, scope_json, metadata_json
                FROM announcement_scan_state
                WHERE purpose_key = ? AND source = 'cninfo'
                """,
                (str(purpose_key).strip(),),
            ).fetchall()
            scan_keys = [
                (row["purpose_key"], row["source"], row["scope_key"])
                for row in scan_rows if matches_scope(row)
            ]
            audit_rows = []
            context_rows = []
            if normalized_instruments:
                placeholders = ",".join("?" for _ in normalized_instruments)
                audit_rows = conn.execute(
                    f"""
                    SELECT purpose_key, announcement_key, instrument_id,
                           source_announcement_id
                    FROM announcement_audit
                    WHERE purpose_key = ? AND source = 'cninfo'
                      AND instrument_id IN ({placeholders})
                    """,
                    [str(purpose_key).strip(), *sorted(normalized_instruments)],
                ).fetchall()
                context_rows = conn.execute(
                    f"""
                    SELECT purpose_key, announcement_key, instrument_id,
                           scope_key, source_event_key
                    FROM announcement_audit_context
                    WHERE purpose_key = ? AND source = 'cninfo'
                      AND instrument_id IN ({placeholders})
                    """,
                    [str(purpose_key).strip(), *sorted(normalized_instruments)],
                ).fetchall()
            deleted_scope_keys = {item[2] for item in scan_keys}
            context_keys = [
                (
                    row["purpose_key"],
                    row["announcement_key"],
                    row["instrument_id"],
                    row["scope_key"],
                )
                for row in context_rows
                if (
                    str(row["source_event_key"] or "") in normalized_events
                    or str(row["scope_key"] or "") in deleted_scope_keys
                )
            ]
            deleted_context_keys = set(context_keys)
            announcements_with_remaining_context = {
                (
                    row["purpose_key"],
                    row["announcement_key"],
                    row["instrument_id"],
                )
                for row in context_rows
                if (
                    row["purpose_key"],
                    row["announcement_key"],
                    row["instrument_id"],
                    row["scope_key"],
                ) not in deleted_context_keys
            }
            audit_keys = [
                (row["purpose_key"], row["announcement_key"], row["instrument_id"])
                for row in audit_rows
                if str(row["source_announcement_id"] or "") not in preserved
                and (
                    row["purpose_key"],
                    row["announcement_key"],
                    row["instrument_id"],
                ) not in announcements_with_remaining_context
            ]
            if not dry_run:
                conn.executemany(
                    """
                    DELETE FROM announcement_scan_state
                    WHERE purpose_key = ? AND source = ? AND scope_key = ?
                    """,
                    scan_keys,
                )
                conn.executemany(
                    """
                    DELETE FROM announcement_audit_context
                    WHERE purpose_key = ? AND announcement_key = ?
                      AND instrument_id = ? AND scope_key = ?
                    """,
                    context_keys,
                )
                conn.executemany(
                    """
                    DELETE FROM announcement_audit
                    WHERE purpose_key = ? AND announcement_key = ?
                      AND instrument_id = ?
                    """,
                    audit_keys,
                )
                conn.commit()
        return {
            "scan_states": len(scan_keys),
            "announcement_audit_contexts": len(context_keys),
            "announcement_audits": len(audit_keys),
        }

    def upsert_financial_disclosure_event_state(
        self,
        *,
        instrument_id: str,
        report_period: str,
        announcement_id: str,
        symbol: Optional[str],
        exchange: Optional[str],
        status: str,
        classification: str,
        title: Optional[str],
        announcement_time: Optional[str],
        selection_reasons: Optional[List[str]] = None,
        missing_fields: Optional[List[Dict[str, Any]]] = None,
        first_pending_at: Optional[str] = None,
        pending_recheck_until: Optional[str] = None,
        processed_at: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Persist financial announcement maintenance state by instrument-period."""
        now = get_shanghai_time().isoformat()
        reasons_json = json.dumps(selection_reasons or [], ensure_ascii=False, sort_keys=True)
        missing_json = json.dumps(missing_fields or [], ensure_ascii=False, sort_keys=True)
        metadata_json = json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True, default=str)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO financial_disclosure_event_state (
                    instrument_id, report_period, announcement_id, symbol, exchange, status, classification,
                    title, announcement_time, selection_reasons_json, missing_fields_json, first_pending_at,
                    pending_recheck_until, processed_at, metadata_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id, report_period, announcement_id)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange, status = excluded.status,
                    classification = excluded.classification, title = excluded.title,
                    announcement_time = excluded.announcement_time,
                    selection_reasons_json = excluded.selection_reasons_json,
                    missing_fields_json = excluded.missing_fields_json,
                    first_pending_at = COALESCE(
                        financial_disclosure_event_state.first_pending_at,
                        excluded.first_pending_at
                    ),
                    pending_recheck_until = CASE
                        WHEN excluded.status IN ('pending_recheck', 'pending_delisting_risk')
                        THEN COALESCE(
                            financial_disclosure_event_state.pending_recheck_until,
                            excluded.pending_recheck_until
                        )
                        ELSE excluded.pending_recheck_until
                    END,
                    processed_at = excluded.processed_at,
                    metadata_json = excluded.metadata_json,
                    ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at
                """,
                (
                    instrument_id, report_period, announcement_id, symbol, exchange, status, classification,
                    title, announcement_time, reasons_json, missing_json, first_pending_at,
                    pending_recheck_until, processed_at, metadata_json, ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def list_financial_disclosure_event_states(
        self, *, statuses: Optional[List[str]] = None, limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """Return persisted financial announcement maintenance state."""
        params: List[Any] = []
        where = ""
        if statuses:
            placeholders = ",".join("?" for _ in statuses)
            where = f"WHERE status IN ({placeholders})"
            params.extend(statuses)
        limit_clause = ""
        if limit is not None:
            limit_clause = "LIMIT ?"
            params.append(int(limit))
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT *
                FROM financial_disclosure_event_state
                {where}
                ORDER BY updated_at ASC
                {limit_clause}
                """,
                params,
            ).fetchall()
        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["selection_reasons"] = self.storage._deserialize_json(
                item.pop("selection_reasons_json", None)
            ) or []
            item["missing_fields"] = self.storage._deserialize_json(
                item.pop("missing_fields_json", None)
            ) or []
            item["metadata"] = self.storage._deserialize_json(item.pop("metadata_json", None)) or {}
            result.append(item)
        return result

    def delete_financial_disclosure_event_state(
        self, *, instrument_id: str, report_period: str, announcement_id: str,
        statuses: Optional[List[str]] = None
    ) -> int:
        """Delete obsolete financial disclosure maintenance state rows."""
        params: List[Any] = [instrument_id, report_period, announcement_id]
        status_clause = ""
        if statuses:
            placeholders = ",".join("?" for _ in statuses)
            status_clause = f" AND status IN ({placeholders})"
            params.extend(statuses)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                f"""
                DELETE FROM financial_disclosure_event_state
                WHERE instrument_id = ?
                  AND report_period = ?
                  AND announcement_id = ?
                  {status_clause}
                """,
                params,
            )
            conn.commit()
            return int(cursor.rowcount or 0)
