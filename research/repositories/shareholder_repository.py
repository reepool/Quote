"""Narrow repository for shareholder snapshots, control changes, and change manifests."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Dict, List, Optional

from research.change_watermarks import append_change_record
from research.providers.base import ShareholderSnapshot
from utils.date_utils import get_shanghai_time


class ShareholderRepository:
    """Persist and query shareholder snapshots, ownership clues, control changes, and manifests."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def upsert_shareholder_snapshot(
        self, snapshot: ShareholderSnapshot, *, ingestion_run_id: Optional[int] = None,
        return_stats: bool = False
    ) -> Optional[Dict[str, int]]:
        """Upsert one normalized shareholder summary snapshot."""
        now = get_shanghai_time().isoformat()
        snapshot_json = json.dumps(
            snapshot.snapshot_json,
            ensure_ascii=False,
            sort_keys=True,
        )
        semantic_payload = {
            "instrument_id": snapshot.instrument_id, "symbol": snapshot.symbol, "exchange": snapshot.exchange,
            "coverage_status": snapshot.coverage_status, "holder_count": snapshot.holder_count,
            "holder_count_report_date": snapshot.holder_count_report_date,
            "top_holders_report_date": snapshot.top_holders_report_date,
            "top_holders_count": snapshot.top_holders_count,
            "top_holders_total_ratio": snapshot.top_holders_total_ratio,
            "control_owner_name": snapshot.control_owner_name,
            "control_owner_ratio": snapshot.control_owner_ratio, "schema_version": snapshot.schema_version,
            "source": snapshot.source, "source_mode": snapshot.source_mode, "snapshot": snapshot.snapshot_json,
        }
        row_hash = hashlib.sha256(
            json.dumps(
                semantic_payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
        ).hexdigest()

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            existing = conn.execute(
                """
                SELECT *
                FROM shareholder_snapshots
                WHERE instrument_id = ?
                """,
                (snapshot.instrument_id,),
            ).fetchone()
            old_hash = None
            if existing is not None:
                old_snapshot = self.storage._deserialize_json(existing["snapshot_json"]) or {}
                old_payload = {
                    key: existing[key]
                    for key in (
                        "instrument_id",
                        "symbol",
                        "exchange",
                        "coverage_status",
                        "holder_count",
                        "holder_count_report_date",
                        "top_holders_report_date",
                        "top_holders_count",
                        "top_holders_total_ratio",
                        "control_owner_name",
                        "control_owner_ratio",
                        "schema_version",
                        "source",
                        "source_mode",
                    )
                }
                old_payload["snapshot"] = old_snapshot
                old_hash = existing["row_hash"] or hashlib.sha256(
                    json.dumps(
                        old_payload,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        default=str,
                    ).encode("utf-8")
                ).hexdigest()
                if old_hash == row_hash:
                    if not existing["row_hash"]:
                        conn.execute(
                            """
                            UPDATE shareholder_snapshots
                            SET row_hash = ?
                            WHERE instrument_id = ?
                            """,
                            (row_hash, snapshot.instrument_id),
                        )
                        conn.commit()
                    stats = {
                        "inserted": 0, "changed": 0, "unchanged": 1, "changelog_written": 0,
                    }
                    return stats if return_stats else None
            row_version = int(existing["row_version"] or 1) + 1 if existing else 1
            conn.execute(
                """
                INSERT INTO shareholder_snapshots (
                    instrument_id, symbol, exchange, coverage_status, holder_count, holder_count_report_date,
                    top_holders_report_date, top_holders_count, top_holders_total_ratio, control_owner_name,
                    control_owner_ratio, schema_version, source, source_mode, data_as_of, snapshot_json,
                    row_hash, row_version, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    coverage_status = excluded.coverage_status, holder_count = excluded.holder_count,
                    holder_count_report_date = excluded.holder_count_report_date,
                    top_holders_report_date = excluded.top_holders_report_date,
                    top_holders_count = excluded.top_holders_count,
                    top_holders_total_ratio = excluded.top_holders_total_ratio,
                    control_owner_name = excluded.control_owner_name,
                    control_owner_ratio = excluded.control_owner_ratio,
                    schema_version = excluded.schema_version, source = excluded.source,
                    source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                    snapshot_json = excluded.snapshot_json, row_hash = excluded.row_hash,
                    row_version = excluded.row_version, ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id, snapshot.symbol, snapshot.exchange, snapshot.coverage_status,
                    snapshot.holder_count, snapshot.holder_count_report_date, snapshot.top_holders_report_date,
                    snapshot.top_holders_count, snapshot.top_holders_total_ratio, snapshot.control_owner_name,
                    snapshot.control_owner_ratio, snapshot.schema_version, snapshot.source,
                    snapshot.source_mode, now, snapshot_json, row_hash, row_version, ingestion_run_id, now, now,
                ),
            )
            changelog_written = append_change_record(
                conn,
                config=self.storage.change_watermark_config,
                domain="shareholder",
                dataset="shareholder_snapshots",
                change_type="update" if existing else "insert",
                business_key={
                    "instrument_id": snapshot.instrument_id,
                    "holder_count_report_date": snapshot.holder_count_report_date,
                    "top_holders_report_date": snapshot.top_holders_report_date,
                    "coverage_status": snapshot.coverage_status,
                },
                instrument_id=snapshot.instrument_id,
                period=snapshot.top_holders_report_date or snapshot.holder_count_report_date,
                old_hash=old_hash,
                new_hash=row_hash,
                row_version=row_version,
                source=snapshot.source,
                source_mode=snapshot.source_mode,
                source_profile=snapshot.schema_version,
                ingestion_run_id=ingestion_run_id,
                changed_at=now,
            )
            conn.commit()
        stats = {
            "inserted": int(existing is None),
            "changed": int(existing is not None),
            "unchanged": 0,
            "changelog_written": int(changelog_written),
        }
        return stats if return_stats else None

    def upsert_shareholder_control_changes(
        self,
        records: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> int:
        """Upsert CNInfo actual-controller change history rows."""
        if not records:
            return 0
        now = get_shanghai_time().isoformat()
        written = 0
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            for record in records:
                instrument_id = str(record.get("instrument_id") or "").strip()
                change_date = str(record.get("change_date") or "").strip()
                if not instrument_id or not change_date:
                    continue
                change_key = "|".join(
                    [
                        change_date,
                        str(record.get("control_type") or ""),
                        str(record.get("actual_controller_name") or ""),
                        str(record.get("direct_controller_name") or ""),
                    ]
                )
                conn.execute(
                    """
                    INSERT INTO shareholder_control_changes (
                        instrument_id, change_key, symbol, exchange, change_date, actual_controller_name,
                        direct_controller_name, control_type, control_holding_shares, control_holding_ratio,
                        source, source_mode, payload_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(instrument_id, change_key)
                    DO UPDATE SET
                        symbol = excluded.symbol, exchange = excluded.exchange,
                        change_date = excluded.change_date,
                        actual_controller_name = excluded.actual_controller_name,
                        direct_controller_name = excluded.direct_controller_name,
                        control_type = excluded.control_type,
                        control_holding_shares = excluded.control_holding_shares,
                        control_holding_ratio = excluded.control_holding_ratio, source = excluded.source,
                        source_mode = excluded.source_mode, payload_json = excluded.payload_json,
                        ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                    (
                        instrument_id,
                        change_key,
                        str(record.get("symbol") or "").strip(),
                        str(record.get("exchange") or "").strip(),
                        change_date,
                        record.get("actual_controller_name"),
                        record.get("direct_controller_name"),
                        record.get("control_type"),
                        record.get("control_holding_shares"),
                        record.get("control_holding_ratio"),
                        str(record.get("source") or "cninfo"),
                        str(record.get("source_mode") or "direct"),
                        json.dumps(
                            record.get("payload") or {},
                            ensure_ascii=False,
                            sort_keys=True,
                            default=str,
                        ),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
                written += 1
            conn.commit()
        return written

    def list_shareholder_control_changes(self, instrument_id: str) -> List[Dict[str, Any]]:
        """Return actual-controller change history for one instrument."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, change_date, actual_controller_name,
                    direct_controller_name, control_type, control_holding_shares, control_holding_ratio, source,
                    source_mode, payload_json, ingestion_run_id, created_at, updated_at
                FROM shareholder_control_changes
                WHERE instrument_id = ?
                ORDER BY change_date ASC, control_type ASC
                """,
                (str(instrument_id).strip(),),
            ).fetchall()
        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["payload"] = self.storage._deserialize_json(item.pop("payload_json", None)) or {}
            result.append(item)
        return result

    def get_shareholder_profile_projection(
        self, instrument_id: str, *, knowledge_cutoff: str
    ) -> Dict[str, Any]:
        """Project local shareholder facts at a cutoff without acquisition."""
        cutoff = str(knowledge_cutoff or "")[:10]
        snapshot = self.get_shareholder_snapshot(instrument_id, include_snapshot=True)
        if snapshot is None:
            return {
                "status": "local_data_gap",
                "reason": "shareholder_snapshot_missing",
                "knowledge_cutoff": cutoff,
                "top_holders": [],
                "actual_controller": None,
            }
        snapshot_available = str(snapshot.get("data_as_of") or "")[:10]
        if not cutoff or not snapshot_available or snapshot_available > cutoff:
            return {
                "status": "local_data_gap",
                "reason": "shareholder_snapshot_not_available_at_cutoff",
                "knowledge_cutoff": cutoff,
                "top_holders": [],
                "actual_controller": None,
            }
        payload = snapshot.get("snapshot") if isinstance(snapshot.get("snapshot"), dict) else {}
        eligible_history = [
            item
            for item in self.list_shareholder_control_changes(instrument_id)
            if str(item.get("change_date") or "")[:10] <= cutoff
            and str(item.get("created_at") or "")[:10] <= cutoff
            and str(item.get("actual_controller_name") or "").strip()
        ]
        controller = None
        if eligible_history:
            selected = max(
                eligible_history,
                key=lambda item: (
                    str(item.get("change_date") or ""),
                    str(item.get("updated_at") or ""),
                ),
            )
            controller = {
                "actual_controller_name": selected.get("actual_controller_name"),
                "direct_controller_name": selected.get("direct_controller_name"),
                "control_method": selected.get("control_type"),
                "control_holding_ratio": selected.get("control_holding_ratio"),
                "source": selected.get("source"),
                "source_mode": selected.get("source_mode"),
                "report_date": selected.get("change_date"),
                "availability_date": str(selected.get("created_at") or "")[:10],
            }
        return {
            "status": "success",
            "knowledge_cutoff": cutoff,
            "holder_count": snapshot.get("holder_count"),
            "holder_count_report_date": snapshot.get("holder_count_report_date"),
            "top_holders": list(payload.get("top_holders") or []),
            "top_holders_report_date": snapshot.get("top_holders_report_date"),
            "actual_controller": controller,
            "snapshot_source": snapshot.get("source"),
            "snapshot_source_mode": snapshot.get("source_mode"),
            "snapshot_availability_date": snapshot_available,
        }

    def merge_shareholder_ownership_clues(
        self,
        instrument_id: str,
        clues: Dict[str, Any],
        *,
        ingestion_run_id: Optional[int] = None,
        source_key: str = "cninfo:direct",
    ) -> bool:
        """Patch ownership clues on an existing snapshot without replacing holders."""
        existing = self.get_shareholder_snapshot(instrument_id)
        if existing is None:
            return False
        snapshot_json = dict(existing.get("snapshot") or {})
        ownership_clues = {
            "control_owner_name": clues.get("control_owner_name"),
            "control_owner_ratio": clues.get("control_owner_ratio"),
            "report_date": clues.get("report_date"),
            "direct_controller_name": clues.get("direct_controller_name"),
            "control_type": clues.get("control_type"),
            "control_holding_shares": clues.get("control_holding_shares"),
        }
        current_clues = snapshot_json.get("ownership_clues") or {}
        if current_clues == ownership_clues and existing.get("control_owner_name") == ownership_clues[
            "control_owner_name"
        ] and existing.get("control_owner_ratio") == ownership_clues["control_owner_ratio"]:
            return False
        coverage_scope = {
            str(item).strip()
            for item in snapshot_json.get("coverage_scope", []) or []
            if str(item).strip()
        }
        coverage_scope.add("reference_only_ownership_clues")
        scope_sources = dict(snapshot_json.get("scope_sources") or {})
        scope_sources["reference_only_ownership_clues"] = source_key
        snapshot_json["ownership_clues"] = ownership_clues
        snapshot_json["coverage_scope"] = sorted(coverage_scope)
        snapshot_json["scope_sources"] = scope_sources
        self.upsert_shareholder_snapshot(
            ShareholderSnapshot(
                instrument_id=str(existing.get("instrument_id") or instrument_id),
                symbol=str(existing.get("symbol") or ""),
                exchange=str(existing.get("exchange") or ""),
                coverage_status=str(existing.get("coverage_status") or "reference_only"),
                holder_count=existing.get("holder_count"),
                holder_count_report_date=existing.get("holder_count_report_date"),
                top_holders_report_date=existing.get("top_holders_report_date"),
                top_holders_count=existing.get("top_holders_count"),
                top_holders_total_ratio=existing.get("top_holders_total_ratio"),
                control_owner_name=ownership_clues["control_owner_name"],
                control_owner_ratio=ownership_clues["control_owner_ratio"],
                schema_version=str(existing.get("schema_version") or "shareholders.v1"),
                source=str(existing.get("source") or "cninfo"),
                source_mode=str(existing.get("source_mode") or "direct"),
                snapshot_json=snapshot_json,
            ),
            ingestion_run_id=ingestion_run_id,
        )
        return True

    def get_shareholder_snapshot(
        self, instrument_id: str, *, include_snapshot: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch one latest shareholder summary snapshot."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, coverage_status, holder_count, holder_count_report_date,
                    top_holders_report_date, top_holders_count, top_holders_total_ratio, control_owner_name,
                    control_owner_ratio, schema_version, source, source_mode, data_as_of, snapshot_json,
                    ingestion_run_id, created_at, updated_at
                FROM shareholder_snapshots
                WHERE instrument_id = ?
                LIMIT 1
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        snapshot_json = data.pop("snapshot_json", None)
        if include_snapshot:
            data["snapshot"] = self.storage._deserialize_json(snapshot_json)
        return data

    def summarize_shareholder_snapshots(self) -> Dict[str, Any]:
        """Return aggregate summary for latest shareholder snapshots."""
        return self._summarize_shareholder_snapshots()

    def summarize_shareholder_snapshots_by_exchanges(self, exchanges: List[str]) -> Dict[str, Any]:
        """Return aggregate shareholder snapshot summary for selected exchanges."""
        normalized_exchanges = [
            str(exchange).strip()
            for exchange in exchanges
            if str(exchange).strip()
        ]
        if not normalized_exchanges:
            return {
                "total": 0,
                "coverage_status_counts": {},
                "source_counts": {},
                "source_mode_counts": {},
                "scope_counts": {},
                "latest_updated_at": None,
                "latest_data_as_of": None,
            }
        return self._summarize_shareholder_snapshots(
            exchanges=normalized_exchanges,
        )

    def _summarize_shareholder_snapshots(self, exchanges: Optional[List[str]] = None) -> Dict[str, Any]:
        """Return aggregate summary for latest shareholder snapshots."""
        where_clause = ""
        params: List[str] = []
        if exchanges:
            placeholders = ",".join("?" for _ in exchanges)
            where_clause = f"WHERE exchange IN ({placeholders})"
            params = list(exchanges)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            coverage_rows = conn.execute(
                f"""
                SELECT coverage_status, COUNT(*) AS row_count
                FROM shareholder_snapshots
                {where_clause}
                GROUP BY coverage_status
                """,
                params,
            ).fetchall()
            source_rows = conn.execute(
                f"""
                SELECT source, COUNT(*) AS row_count
                FROM shareholder_snapshots
                {where_clause}
                GROUP BY source
                """,
                params,
            ).fetchall()
            mode_rows = conn.execute(
                f"""
                SELECT source_mode, COUNT(*) AS row_count
                FROM shareholder_snapshots
                {where_clause}
                GROUP BY source_mode
                """,
                params,
            ).fetchall()
            snapshot_rows = conn.execute(
                f"""
                SELECT exchange, holder_count, snapshot_json
                FROM shareholder_snapshots
                {where_clause}
                """,
                params,
            ).fetchall()
            summary_row = conn.execute(
                f"""
                SELECT
                    COUNT(*) AS total,
                    MAX(updated_at) AS latest_updated_at,
                    MAX(data_as_of) AS latest_data_as_of
                FROM shareholder_snapshots
                {where_clause}
                """,
                params,
            ).fetchone()

        scope_counts: Dict[str, int] = {}
        for row in snapshot_rows:
            snapshot = self.storage._deserialize_json(row["snapshot_json"])
            if not isinstance(snapshot, dict):
                continue
            from research.shareholder_snapshot_policy import actual_shareholder_coverage_scope

            for scope_text in actual_shareholder_coverage_scope(
                exchange=str(row["exchange"] or ""),
                snapshot_json=snapshot,
                holder_count=row["holder_count"],
            ):
                scope_counts[scope_text] = scope_counts.get(scope_text, 0) + 1

        return {
            "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
            "coverage_status_counts": {
                str(row["coverage_status"]): int(row["row_count"] or 0)
                for row in coverage_rows
                if row["coverage_status"] is not None
            },
            "source_counts": {
                str(row["source"]): int(row["row_count"] or 0)
                for row in source_rows
                if row["source"] is not None
            },
            "source_mode_counts": {
                str(row["source_mode"]): int(row["row_count"] or 0)
                for row in mode_rows
                if row["source_mode"] is not None
            },
            "scope_counts": scope_counts,
            "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
            "latest_data_as_of": None if summary_row is None else summary_row["latest_data_as_of"],
        }

    def count_shareholder_snapshots_by_exchange(self) -> Dict[str, int]:
        """Count shareholder snapshots per exchange."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                """
                SELECT exchange, COUNT(*) AS row_count
                FROM shareholder_snapshots
                GROUP BY exchange
                """
            ).fetchall()
        return {
            str(row["exchange"]): int(row["row_count"] or 0)
            for row in rows
            if row["exchange"] is not None
        }

    def get_shareholder_snapshots(
        self, instrument_ids: List[str], *, include_snapshot: bool = True
    ) -> Dict[str, Dict[str, Any]]:
        """Fetch latest shareholder snapshots for a bounded instrument list."""
        normalized_ids = [
            str(instrument_id).strip()
            for instrument_id in instrument_ids
            if str(instrument_id).strip()
        ]
        if not normalized_ids:
            return {}

        result: Dict[str, Dict[str, Any]] = {}
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            for start in range(0, len(normalized_ids), 500):
                batch = normalized_ids[start : start + 500]
                placeholders = ",".join("?" for _ in batch)
                rows = conn.execute(
                    f"""
                    SELECT
                        instrument_id,
                        symbol,
                        exchange,
                        coverage_status,
                        holder_count,
                        holder_count_report_date,
                        top_holders_report_date,
                        top_holders_count,
                        top_holders_total_ratio,
                        control_owner_name,
                        control_owner_ratio,
                        schema_version,
                        source,
                        source_mode,
                        data_as_of,
                        snapshot_json,
                        ingestion_run_id,
                        created_at,
                        updated_at
                    FROM shareholder_snapshots
                    WHERE instrument_id IN ({placeholders})
                    """,
                    batch,
                ).fetchall()
                for row in rows:
                    data = dict(row)
                    snapshot_json = data.pop("snapshot_json", None)
                    if include_snapshot:
                        data["snapshot"] = self.storage._deserialize_json(snapshot_json)
                    result[str(data["instrument_id"])] = data
        return result

    def get_shareholder_change_manifest(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        """Return one shareholder incremental manifest row."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT *
                FROM shareholder_change_manifest
                WHERE instrument_id = ?
                LIMIT 1
                """,
                (instrument_id,),
            ).fetchone()
        if row is None:
            return None
        return self._decode_shareholder_manifest_row(row)

    def get_shareholder_change_manifests(self, instrument_ids: List[str]) -> Dict[str, Dict[str, Any]]:
        """Return shareholder incremental manifests for a bounded instrument list."""
        normalized_ids = [
            str(instrument_id).strip()
            for instrument_id in instrument_ids
            if str(instrument_id).strip()
        ]
        if not normalized_ids:
            return {}
        result: Dict[str, Dict[str, Any]] = {}
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            for start in range(0, len(normalized_ids), 500):
                batch = normalized_ids[start : start + 500]
                placeholders = ",".join("?" for _ in batch)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM shareholder_change_manifest
                    WHERE instrument_id IN ({placeholders})
                    """,
                    batch,
                ).fetchall()
                for row in rows:
                    item = self._decode_shareholder_manifest_row(row)
                    result[str(item["instrument_id"])] = item
        return result

    def list_pending_shareholder_rechecks(
        self, *, as_of: Optional[str] = None, limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """Return shareholder manifests still inside pending recheck horizon."""
        as_of_value = as_of or get_shanghai_time().isoformat()
        sql = """
            SELECT *
            FROM shareholder_change_manifest
            WHERE status = 'pending_recheck'
              AND pending_recheck_until IS NOT NULL
              AND pending_recheck_until >= ?
            ORDER BY pending_recheck_until ASC
        """
        params: List[Any] = [as_of_value]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()
        return [self._decode_shareholder_manifest_row(row) for row in rows]

    def upsert_shareholder_change_manifest(
        self,
        *,
        instrument_id: str,
        symbol: str,
        exchange: str,
        content_hash: Optional[str],
        top_holders_hash: Optional[str],
        holder_count_hash: Optional[str],
        ownership_hash: Optional[str],
        latest_report_date: Optional[str],
        coverage_scope: List[str],
        status: str,
        last_checked_at: Optional[str] = None,
        last_changed_at: Optional[str] = None,
        pending_recheck_until: Optional[str] = None,
        last_announcement_time: Optional[str] = None,
        reasons: Optional[List[str]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert one shareholder incremental change-check manifest."""
        now = get_shanghai_time().isoformat()
        checked_at = last_checked_at or now
        scope_json = json.dumps(coverage_scope or [], ensure_ascii=False, sort_keys=True)
        reasons_json = json.dumps(reasons or [], ensure_ascii=False, sort_keys=True)
        metadata_json = json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True, default=str)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO shareholder_change_manifest (
                    instrument_id, symbol, exchange, content_hash, top_holders_hash, holder_count_hash,
                    ownership_hash, latest_report_date, coverage_scope_json, status, last_checked_at,
                    last_changed_at, pending_recheck_until, last_announcement_time, reasons_json, metadata_json,
                    ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    content_hash = excluded.content_hash, top_holders_hash = excluded.top_holders_hash,
                    holder_count_hash = excluded.holder_count_hash, ownership_hash = excluded.ownership_hash,
                    latest_report_date = excluded.latest_report_date,
                    coverage_scope_json = excluded.coverage_scope_json, status = excluded.status,
                    last_checked_at = excluded.last_checked_at,
                    last_changed_at = COALESCE(excluded.last_changed_at, shareholder_change_manifest.last_changed_at),
                    pending_recheck_until = excluded.pending_recheck_until,
                    last_announcement_time = excluded.last_announcement_time,
                    reasons_json = excluded.reasons_json,
                    metadata_json = excluded.metadata_json,
                    ingestion_run_id = excluded.ingestion_run_id,
                    updated_at = excluded.updated_at
                """,
                (
                    instrument_id, symbol, exchange, content_hash, top_holders_hash, holder_count_hash,
                    ownership_hash, latest_report_date, scope_json, status, checked_at, last_changed_at,
                    pending_recheck_until, last_announcement_time, reasons_json, metadata_json,
                    ingestion_run_id, now, now,
                ),
            )
            conn.commit()

    def _decode_shareholder_manifest_row(self, row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item["coverage_scope"] = (
            self.storage._deserialize_json(item.pop("coverage_scope_json", None)) or []
        )
        item["reasons"] = self.storage._deserialize_json(item.pop("reasons_json", None)) or []
        item["metadata"] = self.storage._deserialize_json(item.pop("metadata_json", None)) or {}
        return item
