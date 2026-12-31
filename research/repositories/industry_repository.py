"""Narrow repository for industry memberships, taxonomy, source files, and classification history."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Dict, List, Optional, Tuple

from research.change_watermarks import append_change_record
from research.providers.base import (
    IndustryClassificationHistorySnapshot,
    IndustrySnapshot,
    IndustrySourceFileSnapshot,
    IndustryTaxonomySnapshot,
    OfficialIndustryHistorySnapshot,
)
from research.repositories.industry_mapping_repository import IndustryMappingRepository
from utils.date_utils import get_shanghai_time


class IndustryRepository:
    """Persist and query industry memberships, taxonomy, history, and unified mapping access."""

    def __init__(self, storage: Any, *, mapping: Optional[IndustryMappingRepository] = None) -> None:
        self.storage = storage
        self.mapping = mapping if mapping is not None else IndustryMappingRepository(storage)

    def list_industry_taxonomy(self, *args: Any, **kwargs: Any) -> List[IndustryTaxonomySnapshot]:
        """Delegate taxonomy listing to IndustryMappingRepository."""
        return self.mapping.list_industry_taxonomy(*args, **kwargs)

    def list_industry_taxonomy_records(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        """Delegate paginated taxonomy record listing to IndustryMappingRepository."""
        return self.mapping.list_industry_taxonomy_records(*args, **kwargs)

    def count_industry_taxonomy_records(self, *args: Any, **kwargs: Any) -> int:
        """Delegate taxonomy record counting to IndustryMappingRepository."""
        return self.mapping.count_industry_taxonomy_records(*args, **kwargs)

    def _industry_taxonomy_filter_sql(self, *args: Any, **kwargs: Any) -> Tuple[str, List[Any]]:
        """Delegate taxonomy filter SQL builder to IndustryMappingRepository."""
        return self.mapping._industry_taxonomy_filter_sql(*args, **kwargs)

    def upsert_industry_membership(
        self, snapshot: IndustrySnapshot, *, ingestion_run_id: Optional[int] = None, return_stats: bool = False
    ) -> Optional[Dict[str, int]]:
        """Upsert one normalized industry membership snapshot and taxonomy row."""
        now = get_shanghai_time().isoformat()
        membership_json = json.dumps(snapshot.membership_json, ensure_ascii=False, sort_keys=True)
        semantic_payload = self._industry_membership_semantic_payload(snapshot)
        row_hash = self.storage._semantic_hash(semantic_payload)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            self._upsert_industry_taxonomy_row(
                conn,
                IndustryTaxonomySnapshot(
                    taxonomy_system=snapshot.taxonomy_system, taxonomy_version=snapshot.taxonomy_version,
                    industry_code=snapshot.industry_code, industry_name=snapshot.industry_name,
                    industry_level=snapshot.industry_level, parent_code=snapshot.parent_code,
                    source_classification=snapshot.source_classification, source=snapshot.source,
                    source_mode=snapshot.source_mode,
                ),
                ingestion_run_id=ingestion_run_id,
                now=now,
            )
            existing = conn.execute(
                """
                SELECT * FROM industry_memberships
                WHERE instrument_id = ?
                  AND taxonomy_system = ?
                  AND taxonomy_version = ?
                """,
                (
                    snapshot.instrument_id,
                    snapshot.taxonomy_system,
                    snapshot.taxonomy_version or "",
                ),
            ).fetchone()
            old_hash = None
            if existing is not None:
                old_hash = existing["row_hash"] or self.storage._semantic_hash(
                    self._industry_membership_row_semantic_payload(existing)
                )
            changed = existing is None or old_hash != row_hash
            if existing is None:
                previous_version = self._latest_industry_membership_version(
                    conn,
                    instrument_id=snapshot.instrument_id,
                    taxonomy_system=snapshot.taxonomy_system,
                    taxonomy_version=snapshot.taxonomy_version or "",
                )
                row_version = previous_version + 1
            else:
                row_version = int(existing["row_version"] or 1) + int(changed)
            conn.execute(
                """
                INSERT INTO industry_memberships (
                    instrument_id, symbol, exchange, taxonomy_system, taxonomy_version, industry_code,
                    industry_name, industry_level, parent_code, mapping_status, effective_date,
                    source_classification, source_industry_name, sw_l1_code, sw_l1_name, sw_l2_code, sw_l2_name,
                    sw_l3_code, sw_l3_name, sw_l1_index_code, sw_l2_index_code, sw_l3_index_code, source,
                    source_mode, data_as_of, membership_json, row_hash, row_version, ingestion_run_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id, taxonomy_system, taxonomy_version)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    industry_code = excluded.industry_code, industry_name = excluded.industry_name,
                    industry_level = excluded.industry_level, parent_code = excluded.parent_code,
                    mapping_status = excluded.mapping_status, effective_date = excluded.effective_date,
                    source_classification = excluded.source_classification,
                    source_industry_name = excluded.source_industry_name, sw_l1_code = excluded.sw_l1_code,
                    sw_l1_name = excluded.sw_l1_name, sw_l2_code = excluded.sw_l2_code,
                    sw_l2_name = excluded.sw_l2_name, sw_l3_code = excluded.sw_l3_code,
                    sw_l3_name = excluded.sw_l3_name, sw_l1_index_code = excluded.sw_l1_index_code,
                    sw_l2_index_code = excluded.sw_l2_index_code, sw_l3_index_code = excluded.sw_l3_index_code,
                    source = excluded.source, source_mode = excluded.source_mode,
                    data_as_of = excluded.data_as_of, membership_json = excluded.membership_json,
                    row_hash = excluded.row_hash, row_version = excluded.row_version,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id,
                    snapshot.symbol,
                    snapshot.exchange,
                    snapshot.taxonomy_system,
                    snapshot.taxonomy_version or "",
                    snapshot.industry_code,
                    snapshot.industry_name,
                    snapshot.industry_level,
                    snapshot.parent_code,
                    snapshot.mapping_status,
                    snapshot.effective_date,
                    snapshot.source_classification,
                    snapshot.source_industry_name,
                    snapshot.sw_l1_code,
                    snapshot.sw_l1_name,
                    snapshot.sw_l2_code,
                    snapshot.sw_l2_name,
                    snapshot.sw_l3_code,
                    snapshot.sw_l3_name,
                    snapshot.sw_l1_index_code,
                    snapshot.sw_l2_index_code,
                    snapshot.sw_l3_index_code,
                    snapshot.source,
                    snapshot.source_mode,
                    now,
                    membership_json,
                    row_hash,
                    row_version,
                    ingestion_run_id,
                    now,
                    now,
                ),
            )
            changelog_written = False
            if changed:
                changelog_written = append_change_record(
                    conn,
                    config=self.storage.change_watermark_config,
                    domain="industry",
                    dataset="industry_memberships",
                    change_type="update" if existing else "insert",
                    business_key={
                        "instrument_id": snapshot.instrument_id, "taxonomy_system": snapshot.taxonomy_system,
                        "taxonomy_version": snapshot.taxonomy_version or "",
                        "effective_date": snapshot.effective_date,
                    },
                    instrument_id=snapshot.instrument_id,
                    observation_date=snapshot.effective_date,
                    old_hash=old_hash,
                    new_hash=row_hash,
                    row_version=row_version,
                    source=snapshot.source,
                    source_mode=snapshot.source_mode,
                    source_profile=snapshot.source_classification,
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

    def delete_industry_memberships(
        self, *, taxonomy_system: str, taxonomy_version: str, instrument_ids: List[str],
        ingestion_run_id: Optional[int] = None
    ) -> int:
        """Delete normalized industry memberships for one taxonomy and instrument set."""
        normalized_ids = [
            str(instrument_id).strip()
            for instrument_id in instrument_ids
            if str(instrument_id).strip()
        ]
        if not normalized_ids:
            return 0

        placeholders = ",".join("?" for _ in normalized_ids)
        sql = f"""
            DELETE FROM industry_memberships
            WHERE taxonomy_system = ?
              AND taxonomy_version = ?
              AND instrument_id IN ({placeholders})
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT * FROM industry_memberships
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                  AND instrument_id IN ({placeholders})
                """,
                [taxonomy_system, taxonomy_version or "", *normalized_ids],
            ).fetchall()
            cursor = conn.execute(
                sql,
                [taxonomy_system, taxonomy_version or "", *normalized_ids],
            )
            now = get_shanghai_time().isoformat()
            for row in rows:
                old_hash = row["row_hash"] or self.storage._semantic_hash(
                    self._industry_membership_row_semantic_payload(row)
                )
                append_change_record(
                    conn,
                    config=self.storage.change_watermark_config,
                    domain="industry",
                    dataset="industry_memberships",
                    change_type="delete_marker",
                    business_key={
                        "instrument_id": row["instrument_id"],
                        "taxonomy_system": row["taxonomy_system"],
                        "taxonomy_version": row["taxonomy_version"],
                        "effective_date": row["effective_date"],
                    },
                    instrument_id=row["instrument_id"],
                    observation_date=row["effective_date"],
                    old_hash=old_hash,
                    row_version=int(row["row_version"] or 1) + 1,
                    source=row["source"],
                    source_mode=row["source_mode"],
                    source_profile=row["source_classification"],
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                )
            conn.commit()
            return int(cursor.rowcount or 0)

    def upsert_industry_source_file(
        self, snapshot: IndustrySourceFileSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> int:
        """Persist one industry source-file manifest row and return its id."""
        now = get_shanghai_time().isoformat()
        raw_headers_json = json.dumps(snapshot.raw_headers, ensure_ascii=False, sort_keys=True)
        metadata_json = json.dumps(snapshot.metadata_json, ensure_ascii=False, sort_keys=True)

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                INSERT INTO industry_source_files (
                    source, source_mode, artifact_kind, url, parser_version, status, etag, last_modified,
                    content_length, sha256, row_count, max_source_update_time, raw_headers_json, metadata_json,
                    ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, source_mode, artifact_kind, sha256)
                DO UPDATE SET
                    url = excluded.url, parser_version = excluded.parser_version, status = excluded.status,
                    etag = excluded.etag, last_modified = excluded.last_modified,
                    content_length = excluded.content_length, row_count = excluded.row_count,
                    max_source_update_time = excluded.max_source_update_time,
                    raw_headers_json = excluded.raw_headers_json, metadata_json = excluded.metadata_json,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.source,
                    snapshot.source_mode,
                    snapshot.artifact_kind,
                    snapshot.url,
                    snapshot.parser_version,
                    snapshot.status,
                    snapshot.etag,
                    snapshot.last_modified,
                    snapshot.content_length,
                    snapshot.sha256 or "",
                    snapshot.row_count,
                    snapshot.max_source_update_time,
                    raw_headers_json,
                    metadata_json,
                    ingestion_run_id,
                    now,
                    now,
                ),
            )
            row = conn.execute(
                """
                SELECT id
                FROM industry_source_files
                WHERE source = ?
                  AND source_mode = ?
                  AND artifact_kind = ?
                  AND sha256 = ?
                """,
                (
                    snapshot.source,
                    snapshot.source_mode,
                    snapshot.artifact_kind,
                    snapshot.sha256 or "",
                ),
            ).fetchone()
            source_file_id = 0 if row is None else int(row["id"])
            conn.commit()
        return source_file_id

    def get_latest_industry_source_file(
        self, *, source: str, source_mode: str, artifact_kind: str
    ) -> Optional[Dict[str, Any]]:
        """Return latest source-file manifest metadata for one artifact."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    id, source, source_mode, artifact_kind, url, parser_version, status, etag, last_modified,
                    content_length, sha256, row_count, max_source_update_time, raw_headers_json, metadata_json,
                    ingestion_run_id, created_at, updated_at
                FROM industry_source_files
                WHERE source = ?
                  AND source_mode = ?
                  AND artifact_kind = ?
                  AND status IN ('downloaded', 'unchanged')
                ORDER BY updated_at DESC, id DESC
                LIMIT 1
                """,
                (source, source_mode, artifact_kind),
            ).fetchone()

        if row is None:
            return None
        item = dict(row)
        item["raw_headers"] = self.storage._deserialize_json(item.pop("raw_headers_json", None)) or {}
        item["metadata"] = self.storage._deserialize_json(item.pop("metadata_json", None)) or {}
        return item

    def get_latest_industry_source_files(
        self, *, source: str, source_mode: str, artifact_kinds: List[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Return latest source-file manifests keyed by artifact kind."""
        result: Dict[str, Dict[str, Any]] = {}
        for artifact_kind in artifact_kinds:
            item = self.get_latest_industry_source_file(
                source=source,
                source_mode=source_mode,
                artifact_kind=artifact_kind,
            )
            if item is not None:
                result[artifact_kind] = item
        return result

    def replace_industry_classification_history(
        self, rows: List[IndustryClassificationHistorySnapshot], *, taxonomy_system: str, taxonomy_version: str,
        ingestion_run_id: Optional[int] = None
    ) -> None:
        """Replace full official classification history rows for one taxonomy version."""
        now = get_shanghai_time().isoformat()

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                DELETE FROM industry_classification_history
                WHERE taxonomy_system = ? AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            )
            for row in rows:
                classification_json = json.dumps(
                    row.classification_json,
                    ensure_ascii=False,
                    sort_keys=True,
                )
                conn.execute(
                    """
                    INSERT INTO industry_classification_history (
                        row_hash, instrument_id, symbol, exchange, taxonomy_system, taxonomy_version,
                        official_industry_code, official_start_date, official_update_time, source_file_id,
                        source, source_mode, classification_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        row.row_hash,
                        row.instrument_id,
                        row.symbol,
                        row.exchange,
                        row.taxonomy_system,
                        row.taxonomy_version or "",
                        row.official_industry_code,
                        row.official_start_date,
                        row.official_update_time,
                        row.source_file_id,
                        row.source,
                        row.source_mode,
                        classification_json,
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
            conn.commit()

    def clear_industry_standard_slice(
        self, *, taxonomy_system: str, taxonomy_version: str, include_source_files: bool = False,
        preserve_change_tracked: bool = False
    ) -> Dict[str, int]:
        """Delete rebuildable strict-industry rows for one taxonomy version."""
        tables = [
            "industry_official_classifications",
            "industry_classification_history",
            "industry_component_sets",
            "industry_official_code_mappings",
        ]
        if not preserve_change_tracked:
            tables = ["industry_memberships", *tables, "industry_taxonomy"]
        deleted: Dict[str, int] = {}
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            for table in tables:
                cursor = conn.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE taxonomy_system = ? AND taxonomy_version = ?
                    """,
                    (taxonomy_system, taxonomy_version or ""),
                )
                deleted[table] = int(cursor.rowcount or 0)

            if include_source_files:
                cursor = conn.execute(
                    """
                    DELETE FROM industry_source_files
                    WHERE source IN ('swsresearch', 'akshare')
                      AND artifact_kind LIKE 'shenwan_%'
                    """
                )
                deleted["industry_source_files"] = int(cursor.rowcount or 0)
            conn.commit()
        return deleted

    def deactivate_missing_industry_taxonomy(
        self, *, taxonomy_system: str, taxonomy_version: str, active_industry_codes: List[str],
        ingestion_run_id: Optional[int] = None
    ) -> int:
        """Mark taxonomy nodes absent from a complete refresh as inactive."""
        normalized_codes = sorted(
            {str(code).strip() for code in active_industry_codes if str(code).strip()}
        )
        params: List[Any] = [taxonomy_system, taxonomy_version or ""]
        exclusion = ""
        if normalized_codes:
            placeholders = ",".join("?" for _ in normalized_codes)
            exclusion = f"AND industry_code NOT IN ({placeholders})"
            params.extend(normalized_codes)
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT * FROM industry_taxonomy
                WHERE taxonomy_system = ? AND taxonomy_version = ?
                  AND is_active = 1
                  {exclusion}
                """,
                params,
            ).fetchall()
            for row in rows:
                old_hash = row["row_hash"] or self.storage._semantic_hash(
                    self._industry_taxonomy_row_semantic_payload(row)
                )
                new_payload = self._industry_taxonomy_row_semantic_payload(row)
                new_payload["is_active"] = 0
                new_hash = self.storage._semantic_hash(new_payload)
                row_version = int(row["row_version"] or 1) + 1
                conn.execute(
                    """
                    UPDATE industry_taxonomy
                    SET is_active = 0, row_hash = ?, row_version = ?, updated_at = ?
                    WHERE taxonomy_system = ? AND taxonomy_version = ?
                      AND industry_code = ?
                    """,
                    (
                        new_hash,
                        row_version,
                        now,
                        row["taxonomy_system"],
                        row["taxonomy_version"],
                        row["industry_code"],
                    ),
                )
                append_change_record(
                    conn,
                    config=self.storage.change_watermark_config,
                    domain="industry",
                    dataset="industry_taxonomy",
                    change_type="update",
                    business_key={
                        "taxonomy_system": row["taxonomy_system"],
                        "taxonomy_version": row["taxonomy_version"],
                        "industry_code": row["industry_code"],
                    },
                    series_id=row["industry_code"],
                    old_hash=old_hash,
                    new_hash=new_hash,
                    row_version=row_version,
                    source=row["source"],
                    source_mode=row["source_mode"],
                    source_profile=row["source_classification"],
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                )
            conn.commit()
        return len(rows)

    def delete_industry_memberships_outside_universe(
        self, *, taxonomy_system: str, taxonomy_version: str, exchanges: List[str],
        active_instrument_ids: List[str], ingestion_run_id: Optional[int] = None
    ) -> int:
        """Delete memberships no longer present in the refreshed target universe."""
        normalized_exchanges = sorted(
            {str(exchange).strip() for exchange in exchanges if str(exchange).strip()}
        )
        if not normalized_exchanges:
            return 0
        normalized_ids = sorted(
            {
                str(instrument_id).strip()
                for instrument_id in active_instrument_ids
                if str(instrument_id).strip()
            }
        )
        exchange_placeholders = ",".join("?" for _ in normalized_exchanges)
        params: List[Any] = [
            taxonomy_system,
            taxonomy_version or "",
            *normalized_exchanges,
        ]
        universe_clause = ""
        if normalized_ids:
            id_placeholders = ",".join("?" for _ in normalized_ids)
            universe_clause = f"AND instrument_id NOT IN ({id_placeholders})"
            params.extend(normalized_ids)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT instrument_id
                FROM industry_memberships
                WHERE taxonomy_system = ? AND taxonomy_version = ?
                  AND exchange IN ({exchange_placeholders})
                  {universe_clause}
                """,
                params,
            ).fetchall()
        return self.delete_industry_memberships(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            instrument_ids=[str(row["instrument_id"]) for row in rows],
            ingestion_run_id=ingestion_run_id,
        )

    def summarize_industry_classification_history(
        self, *, taxonomy_system: str, taxonomy_version: str
    ) -> Dict[str, Any]:
        """Return summary metadata for official classification history rows."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            summary_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(DISTINCT symbol) AS distinct_symbols,
                    MAX(official_update_time) AS latest_official_update_time,
                    MAX(updated_at) AS latest_updated_at
                FROM industry_classification_history
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()
            exchange_rows = conn.execute(
                """
                SELECT exchange, COUNT(DISTINCT symbol) AS symbol_count
                FROM industry_classification_history
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                GROUP BY exchange
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchall()

        return {
            "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
            "distinct_symbols": int(
                (summary_row["distinct_symbols"] if summary_row is not None else 0) or 0
            ),
            "latest_official_update_time": None
            if summary_row is None
            else summary_row["latest_official_update_time"],
            "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
            "symbols_by_exchange": {
                str(row["exchange"]): int(row["symbol_count"] or 0)
                for row in exchange_rows
                if row["exchange"] is not None
            },
        }

    def list_latest_industry_classification_history(
        self, *, taxonomy_system: str, taxonomy_version: str, exchange: Optional[str] = None,
        instrument_ids: Optional[List[str]] = None, symbols: Optional[List[str]] = None
    ) -> List[OfficialIndustryHistorySnapshot]:
        """Return latest cached official classification rows for selected instruments."""
        conditions = [
            "taxonomy_system = ?",
            "taxonomy_version = ?",
        ]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if exchange:
            conditions.append("exchange = ?")
            params.append(exchange)

        normalized_ids = [
            str(instrument_id).strip()
            for instrument_id in (instrument_ids or [])
            if str(instrument_id).strip()
        ]
        normalized_symbols = [
            str(symbol).strip()
            for symbol in (symbols or [])
            if str(symbol).strip()
        ]
        lookup_clauses = []
        if normalized_ids:
            lookup_clauses.append(
                "instrument_id IN (" + ",".join("?" for _ in normalized_ids) + ")"
            )
            params.extend(normalized_ids)
        if normalized_symbols:
            lookup_clauses.append(
                "symbol IN (" + ",".join("?" for _ in normalized_symbols) + ")"
            )
            params.extend(normalized_symbols)
        if lookup_clauses:
            conditions.append("(" + " OR ".join(lookup_clauses) + ")")

        where_sql = " AND ".join(conditions)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT
                    instrument_id,
                    symbol,
                    exchange,
                    official_industry_code,
                    official_start_date,
                    official_update_time,
                    source,
                    source_mode,
                    classification_json
                FROM industry_classification_history
                WHERE {where_sql}
                ORDER BY
                    symbol ASC,
                    official_start_date ASC,
                    official_update_time ASC,
                    updated_at ASC
                """,
                params,
            ).fetchall()

        latest_by_symbol: Dict[str, sqlite3.Row] = {}
        for row in rows:
            latest_by_symbol[str(row["symbol"]).strip()] = row

        return [
            OfficialIndustryHistorySnapshot(
                instrument_id=str(row["instrument_id"]),
                symbol=str(row["symbol"]),
                exchange=str(row["exchange"]),
                official_industry_code=str(row["official_industry_code"]),
                start_date=row["official_start_date"],
                update_time=row["official_update_time"],
                source=str(row["source"]),
                source_mode=str(row["source_mode"]),
                raw_payload=self.storage._deserialize_json(row["classification_json"]) or {},
            )
            for row in latest_by_symbol.values()
        ]

    def summarize_industry_memberships(self, *, taxonomy_system: str, taxonomy_version: str) -> Dict[str, Any]:
        """Return mapping-status summary for normalized industry memberships."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count_rows = conn.execute(
                """
                SELECT mapping_status, COUNT(*) AS row_count
                FROM industry_memberships
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                GROUP BY mapping_status
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchall()
            summary_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    MAX(updated_at) AS latest_updated_at,
                    MAX(data_as_of) AS latest_data_as_of
                FROM industry_memberships
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()

        counts = {"authoritative": 0, "reference_only": 0}
        for row in count_rows:
            counts[str(row["mapping_status"])] = int(row["row_count"] or 0)

        return {
            "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
            "counts": counts,
            "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
            "latest_data_as_of": None if summary_row is None else summary_row["latest_data_as_of"],
        }

    def count_industry_memberships_by_exchange(
        self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str] = None
    ) -> Dict[str, int]:
        """Count industry memberships per exchange with optional status filter."""
        conditions = [
            "taxonomy_system = ?",
            "taxonomy_version = ?",
        ]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if mapping_status:
            conditions.append("mapping_status = ?")
            params.append(mapping_status)

        where_sql = " AND ".join(conditions)
        sql = f"""
            SELECT exchange, COUNT(*) AS row_count
            FROM industry_memberships
            WHERE {where_sql}
            GROUP BY exchange
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        return {
            str(row["exchange"]): int(row["row_count"] or 0)
            for row in rows
            if row["exchange"] is not None
        }

    def list_industry_membership_instrument_ids(
        self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str] = None,
        exchange: Optional[str] = None
    ) -> List[str]:
        """List distinct instrument ids covered by industry memberships."""
        conditions = [
            "taxonomy_system = ?",
            "taxonomy_version = ?",
        ]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if mapping_status:
            conditions.append("mapping_status = ?")
            params.append(mapping_status)
        if exchange:
            conditions.append("exchange = ?")
            params.append(exchange)

        where_sql = " AND ".join(conditions)
        sql = f"""
            SELECT DISTINCT instrument_id
            FROM industry_memberships
            WHERE {where_sql}
              AND instrument_id IS NOT NULL
              AND instrument_id != ''
            ORDER BY instrument_id ASC
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        return [str(row["instrument_id"]) for row in rows if row["instrument_id"]]

    def upsert_industry_taxonomy(
        self, snapshot: IndustryTaxonomySnapshot, *, ingestion_run_id: Optional[int] = None,
        return_stats: bool = False
    ) -> Optional[Dict[str, int]]:
        """Upsert one normalized industry taxonomy node."""
        now = get_shanghai_time().isoformat()

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            stats = self._upsert_industry_taxonomy_row(
                conn,
                snapshot,
                ingestion_run_id=ingestion_run_id,
                now=now,
            )
            conn.commit()
        return stats if return_stats else None

    def _upsert_industry_taxonomy_row(
        self, conn: sqlite3.Connection, snapshot: IndustryTaxonomySnapshot, *, ingestion_run_id: Optional[int],
        now: str
    ) -> Dict[str, int]:
        semantic_payload = self._industry_taxonomy_semantic_payload(snapshot)
        row_hash = self.storage._semantic_hash(semantic_payload)
        existing = conn.execute(
            """
            SELECT * FROM industry_taxonomy
            WHERE taxonomy_system = ?
              AND taxonomy_version = ?
              AND industry_code = ?
            """,
            (
                snapshot.taxonomy_system,
                snapshot.taxonomy_version or "",
                snapshot.industry_code,
            ),
        ).fetchone()
        old_hash = None
        if existing is not None:
            old_hash = existing["row_hash"] or self.storage._semantic_hash(
                self._industry_taxonomy_row_semantic_payload(existing)
            )
        changed = existing is None or old_hash != row_hash
        row_version = (
            1
            if existing is None
            else int(existing["row_version"] or 1) + int(changed)
        )
        conn.execute(
            """
            INSERT INTO industry_taxonomy (
                taxonomy_system, taxonomy_version, industry_code, industry_name, industry_level, parent_code,
                sw_index_code, aliases_json, source_classification, source, source_mode, is_active, row_hash,
                row_version, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(taxonomy_system, taxonomy_version, industry_code)
            DO UPDATE SET
                industry_name = excluded.industry_name, industry_level = excluded.industry_level,
                parent_code = excluded.parent_code, sw_index_code = excluded.sw_index_code,
                aliases_json = excluded.aliases_json, source_classification = excluded.source_classification,
                source = excluded.source, source_mode = excluded.source_mode, is_active = excluded.is_active,
                row_hash = excluded.row_hash, row_version = excluded.row_version,
                updated_at = excluded.updated_at""",
            (
                snapshot.taxonomy_system,
                snapshot.taxonomy_version or "",
                snapshot.industry_code,
                snapshot.industry_name,
                snapshot.industry_level,
                snapshot.parent_code,
                snapshot.sw_index_code,
                json.dumps(snapshot.aliases_json, ensure_ascii=False, sort_keys=True),
                snapshot.source_classification,
                snapshot.source,
                snapshot.source_mode,
                1,
                row_hash,
                row_version,
                now,
                now,
            ),
        )
        changelog_written = False
        if changed:
            changelog_written = append_change_record(
                conn,
                config=self.storage.change_watermark_config,
                domain="industry",
                dataset="industry_taxonomy",
                change_type="update" if existing else "insert",
                business_key={
                    "taxonomy_system": snapshot.taxonomy_system,
                    "taxonomy_version": snapshot.taxonomy_version or "",
                    "industry_code": snapshot.industry_code,
                },
                series_id=snapshot.industry_code,
                old_hash=old_hash,
                new_hash=row_hash,
                row_version=row_version,
                source=snapshot.source,
                source_mode=snapshot.source_mode,
                source_profile=snapshot.source_classification,
                ingestion_run_id=ingestion_run_id,
                changed_at=now,
            )
        return {
            "inserted": int(existing is None),
            "changed": int(existing is not None and changed),
            "unchanged": int(existing is not None and not changed),
            "changelog_written": int(changelog_written),
        }

    def get_industry_membership(
        self, instrument_id: str, *, include_snapshot: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch the preferred latest industry membership row for one instrument."""
        with self.storage.get_connection() as conn:
            self.storage._apply_read_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, taxonomy_system, taxonomy_version, industry_code,
                    industry_name, industry_level, parent_code, mapping_status, effective_date,
                    source_classification, source_industry_name, sw_l1_code, sw_l1_name, sw_l2_code, sw_l2_name,
                    sw_l3_code, sw_l3_name, sw_l1_index_code, sw_l2_index_code, sw_l3_index_code, source,
                    source_mode, data_as_of, membership_json, ingestion_run_id, created_at, updated_at
                FROM industry_memberships
                WHERE instrument_id = ?
                ORDER BY
                    CASE
                        WHEN source = 'dev_validation'
                            OR taxonomy_version LIKE 'dryrun%' THEN 1
                        ELSE 0
                    END,
                    CASE
                        WHEN mapping_status = 'authoritative' THEN 0
                        ELSE 1
                    END,
                    CASE
                        WHEN taxonomy_system LIKE 'sw%' THEN 0
                        ELSE 1
                    END,
                    updated_at DESC
                LIMIT 1
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        membership_json = data.pop("membership_json", None)
        if include_snapshot:
            data["membership"] = self.storage._deserialize_json(membership_json)
        return data

    def get_industry_membership_as_of(
        self, instrument_id: str, as_of_date: str, *, taxonomy_system: Optional[str] = None,
        include_snapshot: bool = True
    ) -> Optional[Dict[str, Any]]:
        """时点化行业归属 (REQ-07.2)。

        基于 industry_classification_history 的官方分类变更留痕, 返回在 as_of_date
        当日生效的分类, 并推导 effective_date/expiry_date 区间。
        as_of_date 为 'YYYY-MM-DD' 字符串; official_start_date 亦为 ISO 文本, 可字典序比较。
        不命中(该日之前无已知分类)时返回 None。
        """
        as_of_str = str(as_of_date)[:10]
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, taxonomy_system, taxonomy_version, official_industry_code,
                    official_start_date, official_update_time, classification_json, source, source_mode,
                    created_at, updated_at
                FROM industry_classification_history
                WHERE instrument_id = ?
                  AND (? IS NULL OR taxonomy_system = ?)
                ORDER BY
                    COALESCE(official_start_date, official_update_time, created_at) ASC,
                    COALESCE(official_update_time, updated_at) ASC
                """,
                (instrument_id, taxonomy_system, taxonomy_system),
            ).fetchall()

        if not rows:
            return None

        def _start(row: sqlite3.Row) -> str:
            return (row["official_start_date"] or row["official_update_time"] or "")[:10]

        eligible = [row for row in rows if _start(row) and _start(row) <= as_of_str]
        if not eligible:
            return None
        chosen = eligible[-1]
        chosen_start = _start(chosen)
        later_starts = sorted(
            {_start(row) for row in rows if _start(row) and _start(row) > chosen_start}
        )
        expiry = later_starts[0] if later_starts else None

        data = dict(chosen)
        classification_json = data.pop("classification_json", None)
        if include_snapshot:
            data["classification"] = self.storage._deserialize_json(classification_json)
        data["effective_date"] = chosen_start
        data["expiry_date"] = expiry
        data["as_of_date"] = as_of_str
        return data

    def industry_classification_history_blocks_current_membership(
        self, instrument_id: str, as_of_date: str, *, taxonomy_system: str | None = None
    ) -> bool:
        """True when history exists but none of it is effective on as_of_date."""

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                """
                SELECT official_start_date, official_update_time
                FROM industry_classification_history
                WHERE instrument_id = ?
                  AND (? IS NULL OR taxonomy_system = ?)
                """,
                (instrument_id, taxonomy_system, taxonomy_system),
            ).fetchall()
        if not rows:
            return False
        as_of_str = str(as_of_date)[:10]

        def _start(row: sqlite3.Row) -> str:
            return (row["official_start_date"] or row["official_update_time"] or "")[:10]

        return not any(_start(row) and _start(row) <= as_of_str for row in rows)

    def resolve_industry_taxonomy_l1_name(
        self, *, taxonomy_system: str, taxonomy_version: str | None, industry_code: str
    ) -> str | None:
        """Walk the active taxonomy parent chain to the level-1 industry name."""

        code = str(industry_code or "").strip()
        system = str(taxonomy_system or "").strip()
        version = str(taxonomy_version or "")
        if not code or not system:
            return None
        seen: set[str] = set()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            for _ in range(6):
                if code in seen:
                    return None
                seen.add(code)
                node = conn.execute(
                    """
                    SELECT industry_name, industry_level, parent_code
                    FROM industry_taxonomy
                    WHERE taxonomy_system = ?
                      AND taxonomy_version = ?
                      AND industry_code = ?
                      AND is_active = 1
                    LIMIT 1
                    """,
                    (system, version, code),
                ).fetchone()
                if node is None:
                    return None
                if int(node["industry_level"] or 0) == 1:
                    name = str(node["industry_name"] or "").strip()
                    return name or None
                parent = str(node["parent_code"] or "").strip()
                if not parent or parent == code:
                    return None
                code = parent
        return None

    def list_industry_memberships_as_of(
        self, as_of_date: str, *, taxonomy_system: Optional[str] = None, exchange: Optional[str] = None,
        resolve_l1_name: bool = True, limit: int = 2000, offset: int = 0
    ) -> Dict[str, Any]:
        """批量时点行业归属 (REQ-07.2 批量形态)。

        返回每只股票在 as_of_date 当日生效的最新官方行业分类；as_of 当日
        无生效分类的股票不返回（不回填最新分类，保持时点语义）。
        effective_to 取下一任分类的 official_start_date（排他），无后任则为 null。
        """
        as_of_str = str(as_of_date)[:10]
        limit = max(1, min(int(limit), 5000))
        offset = max(0, int(offset))
        taxonomy_filter = ""
        taxonomy_params: List[Any] = []
        if taxonomy_system:
            taxonomy_filter = "AND taxonomy_system = ?"
            taxonomy_params.append(taxonomy_system)
        exchange_filter = ""
        if exchange:
            exchange_filter = "AND exchange = ?"
            taxonomy_params.append(exchange)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            total = conn.execute(
                f"""
                SELECT COUNT(DISTINCT instrument_id)
                FROM industry_classification_history
                WHERE COALESCE(official_start_date, official_update_time, created_at) <= ?
                  {taxonomy_filter} {exchange_filter}
                """,
                [as_of_str, *taxonomy_params],
            ).fetchone()[0]
            rows = conn.execute(
                f"""
                WITH led AS (
                    SELECT instrument_id, symbol, exchange, taxonomy_system,
                           taxonomy_version, official_industry_code,
                           COALESCE(official_start_date, official_update_time, created_at) AS start_key,
                           LEAD(COALESCE(official_start_date, official_update_time, created_at))
                               OVER (
                                   PARTITION BY instrument_id
                                   ORDER BY COALESCE(official_start_date, official_update_time, created_at)
                               ) AS next_start
                    FROM industry_classification_history
                    WHERE 1 = 1 {taxonomy_filter} {exchange_filter}
                ),
                eligible AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY instrument_id ORDER BY start_key DESC
                    ) AS rn
                    FROM led WHERE start_key <= ?
                )
                SELECT instrument_id, symbol, exchange, taxonomy_system,
                       taxonomy_version, official_industry_code,
                       start_key AS effective_from, next_start AS effective_to
                FROM eligible WHERE rn = 1
                ORDER BY instrument_id
                LIMIT ? OFFSET ?
                """,
                [*taxonomy_params, as_of_str, limit, offset],
            ).fetchall()
        items: List[Dict[str, Any]] = []
        l1_cache: Dict[Tuple[str, str, str], Optional[str]] = {}
        for row in rows:
            industry_code = row["official_industry_code"]
            industry_name: Optional[str] = None
            if resolve_l1_name and industry_code:
                cache_key = (
                    row["taxonomy_system"],
                    row["taxonomy_version"] or "",
                    industry_code,
                )
                if cache_key not in l1_cache:
                    l1_cache[cache_key] = self.resolve_industry_taxonomy_l1_name(
                        taxonomy_system=row["taxonomy_system"],
                        taxonomy_version=row["taxonomy_version"],
                        industry_code=industry_code,
                    )
                industry_name = l1_cache[cache_key]
            items.append(
                {
                    "instrument_id": row["instrument_id"],
                    "symbol": row["symbol"],
                    "exchange": row["exchange"],
                    "taxonomy_system": row["taxonomy_system"],
                    "taxonomy_version": row["taxonomy_version"],
                    "industry_code": industry_code,
                    "industry_name": industry_name,
                    # API layer date convention: YYYYMMDD (PIT panel family).
                    "effective_from": str(row["effective_from"])[:10].replace("-", ""),
                    "effective_to": str(row["effective_to"])[:10].replace("-", "")
                    if row["effective_to"]
                    else None,
                }
            )
        return {
            "as_of": as_of_str.replace("-", ""),
            "taxonomy_system": taxonomy_system,
            "total": total,
            "limit": limit,
            "offset": offset,
            "items": items,
        }

    @staticmethod
    def _industry_taxonomy_semantic_payload(
        snapshot: IndustryTaxonomySnapshot,
    ) -> Dict[str, Any]:
        return {
            "taxonomy_system": snapshot.taxonomy_system, "taxonomy_version": snapshot.taxonomy_version or "",
            "industry_code": snapshot.industry_code, "industry_name": snapshot.industry_name,
            "industry_level": snapshot.industry_level, "parent_code": snapshot.parent_code,
            "sw_index_code": snapshot.sw_index_code, "aliases_json": snapshot.aliases_json or {},
            "source_classification": snapshot.source_classification, "source": snapshot.source,
            "source_mode": snapshot.source_mode, "is_active": 1,
        }

    def _industry_taxonomy_row_semantic_payload(self, row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item["aliases_json"] = self.storage._deserialize_json(item.get("aliases_json")) or {}
        for key in ("created_at", "updated_at", "row_hash", "row_version"):
            item.pop(key, None)
        return item

    @staticmethod
    def _industry_membership_semantic_payload(
        snapshot: IndustrySnapshot,
    ) -> Dict[str, Any]:
        return {
            "instrument_id": snapshot.instrument_id, "symbol": snapshot.symbol, "exchange": snapshot.exchange,
            "taxonomy_system": snapshot.taxonomy_system, "taxonomy_version": snapshot.taxonomy_version or "",
            "industry_code": snapshot.industry_code, "industry_name": snapshot.industry_name,
            "industry_level": snapshot.industry_level, "parent_code": snapshot.parent_code,
            "mapping_status": snapshot.mapping_status, "effective_date": snapshot.effective_date,
            "source_classification": snapshot.source_classification,
            "source_industry_name": snapshot.source_industry_name, "sw_l1_code": snapshot.sw_l1_code,
            "sw_l1_name": snapshot.sw_l1_name, "sw_l2_code": snapshot.sw_l2_code,
            "sw_l2_name": snapshot.sw_l2_name, "sw_l3_code": snapshot.sw_l3_code,
            "sw_l3_name": snapshot.sw_l3_name, "sw_l1_index_code": snapshot.sw_l1_index_code,
            "sw_l2_index_code": snapshot.sw_l2_index_code, "sw_l3_index_code": snapshot.sw_l3_index_code,
            "source": snapshot.source, "source_mode": snapshot.source_mode,
            "membership_json": snapshot.membership_json or {},
        }

    def _industry_membership_row_semantic_payload(self, row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item["membership_json"] = self.storage._deserialize_json(
            item.get("membership_json")
        ) or {}
        for key in (
            "data_as_of",
            "ingestion_run_id",
            "created_at",
            "updated_at",
            "row_hash",
            "row_version",
        ):
            item.pop(key, None)
        return item

    @staticmethod
    def _latest_industry_membership_version(
        conn: sqlite3.Connection, *, instrument_id: str, taxonomy_system: str, taxonomy_version: str
    ) -> int:
        rows = conn.execute(
            """
            SELECT business_key_json, row_version
            FROM data_change_log
            WHERE dataset = 'industry_memberships' AND instrument_id = ?
            ORDER BY sequence_id DESC
            LIMIT 50
            """,
            (instrument_id,),
        ).fetchall()
        for row in rows:
            try:
                business_key = json.loads(str(row["business_key_json"]))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if (
                str(business_key.get("taxonomy_system") or "") == taxonomy_system
                and str(business_key.get("taxonomy_version") or "")
                == taxonomy_version
            ):
                return int(row["row_version"] or 0)
        return 0
