"""Narrow read repository for financial domain SQLite tables and facade."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from typing import Any, Callable, Dict, Generator, List, Optional, Sequence

from research.financial_fact_aliases import (
    describe_core_financial_fact_alias,
    get_core_financial_fact_derivation_rules,
)
from research.financial_source_field_mapping import FinancialSourceFieldMapping
from research.providers.base import (
    FinancialFactsSnapshot,
    FinancialNumericFactSnapshot,
    FinancialSourceFileManifest,
)
from research.repositories.financial_tier_repository import FinancialTierRepository

logger = logging.getLogger(__name__)

_REGISTRY_WARNING_KEYS: set = set()
_REGISTRY_WARNING_KEYS_CAP = 64

_FINANCIAL_MAPPING_REGISTRY_TTL_SECONDS = 60.0
_FINANCIAL_MAPPING_REGISTRY_CACHE: Dict[Any, Any] = {}
_FINANCIAL_MAPPING_REGISTRY_LOCK = threading.Lock()


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _apply_read_pragmas(storage: Any, conn: sqlite3.Connection) -> None:
    pinned_fn = getattr(storage, "_pinned_read_scope", None)
    if callable(pinned_fn) and pinned_fn() is not None:
        return
    _apply_pragmas(conn)


def _deserialize_json(value: Optional[str]) -> Optional[Dict[str, Any]]:
    if not value:
        return None
    return json.loads(value)


class FinancialStatementStorageRepository:
    """Backend-portable facade for financial statement storage operations."""

    def __init__(self, storage: Any):
        self._storage = storage

    def upsert_source_file_manifest(
        self,
        manifest: FinancialSourceFileManifest,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> str:
        with self._storage.financial_database_scope():
            return self._storage.upsert_financial_source_file_manifest(
                manifest, ingestion_run_id=ingestion_run_id
            )

    def get_source_file_manifests(
        self,
        *,
        instrument_id: Optional[str] = None,
        exchange: Optional[str] = None,
        report_period: Optional[str] = None,
        source: Optional[str] = None,
        report_types: Optional[Sequence[str]] = None,
        filing_id: Optional[str] = None,
        schema_version: Optional[str] = None,
        statuses: Optional[Sequence[str]] = None,
        published_before: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_source_file_manifests(
                instrument_id=instrument_id, exchange=exchange,
                report_period=report_period, source=source,
                report_types=report_types, filing_id=filing_id,
                schema_version=schema_version, statuses=statuses,
                published_before=published_before,
            )

    def upsert_numeric_facts(
        self,
        facts: List[FinancialNumericFactSnapshot],
        *,
        ingestion_run_id: Optional[int] = None,
        tier: str = "hot",
    ) -> int:
        with self._storage.financial_database_scope():
            return self._storage.upsert_financial_numeric_facts(
                facts, ingestion_run_id=ingestion_run_id, tier=tier
            )

    def upsert_source_field_mappings(
        self,
        mappings: List[FinancialSourceFieldMapping],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> int:
        with self._storage.financial_database_scope():
            return self._storage.upsert_financial_source_field_mappings(
                mappings, ingestion_run_id=ingestion_run_id
            )

    def get_source_field_mappings(
        self,
        *,
        profile: Optional[str] = None,
        approved_for_core: Optional[bool] = None,
        mapping_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_source_field_mappings(
                profile=profile,
                approved_for_core=approved_for_core,
                mapping_version=mapping_version,
            )

    def upsert_mapping_audit_result(
        self,
        audit_result: Dict[str, Any],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> str:
        with self._storage.financial_database_scope():
            return self._storage.upsert_financial_mapping_audit_result(
                audit_result, ingestion_run_id=ingestion_run_id
            )

    def get_mapping_audit_results(
        self,
        *,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_mapping_audit_results(
                profile=profile, mapping_version=mapping_version, limit=limit
            )

    def get_local_core_facts(
        self,
        instrument_id: str,
        *,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_history: bool = False,
    ) -> Dict[str, Any]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_local_core_facts(
                instrument_id,
                report_period=report_period,
                requested_canonical_facts=requested_canonical_facts,
                profile=profile,
                mapping_version=mapping_version,
                include_history=include_history,
            )

    def get_core_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool = False,
        report_period: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_core_facts(
                instrument_id,
                include_history=include_history,
                report_period=report_period,
                limit=limit,
            )

    def get_numeric_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool = False,
        report_period: Optional[str] = None,
        fact_name: Optional[str] = None,
        canonical_fact_name: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        with self._storage.financial_database_scope():
            return self._storage.get_financial_numeric_facts(
                instrument_id,
                include_history=include_history,
                report_period=report_period,
                fact_name=fact_name,
                canonical_fact_name=canonical_fact_name,
                limit=limit,
            )

    def get_official_merge_candidates(
        self,
        instrument_id: str,
        *,
        report_period: str,
        missing_canonical_facts: Sequence[str],
    ) -> List[Dict[str, Any]]:
        """Read full-lineage rows only for the missing canonicals of one target."""
        canonical = sorted(set(missing_canonical_facts))
        if not instrument_id or not report_period or not canonical:
            return []
        with self._storage.financial_database_scope():
            return self._storage._query_financial_numeric_facts(
                instrument_id,
                include_history=True,
                report_period=report_period,
                canonical_facts=canonical,
            )

    def has_official_merge_source(
        self,
        instrument_id: str,
        *,
        report_period: str,
        checked_canonical_facts: Sequence[str],
        is_official: Callable[[Dict[str, Any]], bool],
    ) -> bool:
        """Check only for an official source outside the already-tested canonicals."""
        if not instrument_id or not report_period or not checked_canonical_facts:
            return False
        with self._storage.financial_database_scope():
            return self._storage._has_financial_numeric_fact_source(
                instrument_id,
                report_period=report_period,
                checked_canonical_facts=checked_canonical_facts,
                is_official=is_official,
            )

    def detect_coverage_gaps(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
        required_core_facts: List[str],
        fallback_sources: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        with self._storage.financial_database_scope():
            return self._storage.detect_financial_coverage_gaps(
                expected_periods=expected_periods,
                instrument_ids=instrument_ids,
                required_core_facts=required_core_facts,
                fallback_sources=fallback_sources,
            )

    def validate_readiness(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
        required_core_facts: List[str],
        fallback_sources: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        with self._storage.financial_database_scope():
            return self._storage.validate_financial_statement_readiness(
                expected_periods=expected_periods,
                instrument_ids=instrument_ids,
                required_core_facts=required_core_facts,
                fallback_sources=fallback_sources,
            )

    def maintain_tiers(
        self,
        *,
        instrument_id: Optional[str] = None,
        hot_quarter_window: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self._storage.financial_database_scope():
            return self._storage.maintain_financial_hot_cold_tiers(
                instrument_id=instrument_id,
                hot_quarter_window=hot_quarter_window,
            )


class FinancialReadRepository:
    """Narrow read, derivation, and tier-delegation repository for financial tables."""

    def __init__(self, storage: Any):
        self._storage = storage
        self._tiers = FinancialTierRepository(storage)

    @contextmanager
    def _financial_scope(self) -> Generator[None, None, None]:
        if getattr(self._storage, "_active_db_path", None) is not None:
            yield
            return
        with self._storage.financial_database_scope():
            yield

    def _active_db_path(self) -> str:
        active_fn = getattr(self._storage, "active_storage_db_path", None)
        if callable(active_fn):
            return str(active_fn())
        return str(
            getattr(self._storage, "financials_db_path", None)
            or getattr(self._storage, "db_path", "")
        )

    def get_financial_source_field_mappings(
        self,
        *,
        profile: Optional[str] = None,
        approved_for_core: Optional[bool] = None,
        mapping_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Read persisted source-field mapping decisions.

        Results are memoized per (database, profile, approved_for_core, mapping_version)
        with a short TTL; empty results are never cached so a catalog loaded
        while the process runs is picked up on the next call (V6 incident).
        """
        with self._financial_scope():
            cache_key = (
                os.path.abspath(self._active_db_path()),
                profile if profile is not None else None,
                approved_for_core if approved_for_core is not None else None,
                mapping_version if mapping_version is not None else None,
            )
            now = time.monotonic()
            with _FINANCIAL_MAPPING_REGISTRY_LOCK:
                cached = _FINANCIAL_MAPPING_REGISTRY_CACHE.get(cache_key)
                if cached is not None and cached[0] > now:
                    return [dict(row) for row in cached[1]]
            reader = (
                self._storage.__dict__.get("_read_financial_source_field_mappings")
                if hasattr(self._storage, "__dict__")
                else None
            )
            if not callable(reader):
                reader = self._read_financial_source_field_mappings
            rows = reader(
                profile=profile,
                approved_for_core=approved_for_core,
                mapping_version=mapping_version,
            )
            if rows:
                with _FINANCIAL_MAPPING_REGISTRY_LOCK:
                    for key, (expires, _) in list(_FINANCIAL_MAPPING_REGISTRY_CACHE.items()):
                        if expires <= now:
                            del _FINANCIAL_MAPPING_REGISTRY_CACHE[key]
                    _FINANCIAL_MAPPING_REGISTRY_CACHE[cache_key] = (
                        time.monotonic() + _FINANCIAL_MAPPING_REGISTRY_TTL_SECONDS,
                        rows,
                    )
            return rows

    def _read_financial_source_field_mappings(
        self,
        *,
        profile: Optional[str] = None,
        approved_for_core: Optional[bool] = None,
        mapping_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if profile is not None:
            clauses.append("profile = ?")
            params.append(profile)
        if approved_for_core is not None:
            clauses.append("approved_for_core = ?")
            params.append(1 if approved_for_core else 0)
        if mapping_version is not None:
            clauses.append("mapping_version = ?")
            params.append(mapping_version)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._storage.get_connection() as conn:
            _apply_read_pragmas(self._storage, conn)
            rows = conn.execute(
                f"""
                SELECT *
                FROM financial_source_field_mappings
                {where_sql}
                ORDER BY mapping_version, profile, statement_family, canonical_fact, sina_field
                """,
                params,
            ).fetchall()
        return [self._row_to_financial_source_field_mapping(row) for row in rows]

    def get_financial_mapping_audit_results(
        self,
        *,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """Read bounded source-field mapping audit results."""
        clauses: List[str] = []
        params: List[Any] = []
        if profile is not None:
            clauses.append("profile = ?")
            params.append(profile)
        if mapping_version is not None:
            clauses.append("mapping_version = ?")
            params.append(mapping_version)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(int(limit), 1))
        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM financial_source_mapping_audits
                    {where_sql}
                    ORDER BY updated_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_financial_mapping_audit(row) for row in rows]

    def _row_to_financial_source_field_mapping(self, row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item["approved_for_core"] = bool(item.get("approved_for_core"))
        item["mapping"] = _deserialize_json(item.pop("mapping_json", None)) or {}
        return item

    def _row_to_financial_mapping_audit(self, row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item["summary"] = _deserialize_json(item.pop("summary_json", None)) or {}
        item["audit"] = _deserialize_json(item.pop("audit_json", None)) or {}
        return item

    @staticmethod
    def _numeric_fact_has_local_core_lineage(
        row: Dict[str, Any],
        *,
        profile: Optional[str],
        mapping_version: Optional[str],
    ) -> bool:
        raw_fact = row.get("raw_fact") or {}
        lineage = raw_fact.get("local_core_mapping") or {}
        if not bool(lineage.get("approved_for_core")):
            return False
        if mapping_version is not None and lineage.get("mapping_version") != mapping_version:
            return False
        if profile is not None and profile not in set(lineage.get("profiles") or []):
            return False
        return True

    def get_financial_source_file_manifests(
        self,
        *,
        instrument_id: Optional[str] = None,
        exchange: Optional[str] = None,
        report_period: Optional[str] = None,
        source: Optional[str] = None,
        report_types: Optional[Sequence[str]] = None,
        filing_id: Optional[str] = None,
        schema_version: Optional[str] = None,
        statuses: Optional[Sequence[str]] = None,
        published_before: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Fetch financial source-file manifests with optional filters."""
        filters = []
        params: List[Any] = []
        if instrument_id:
            filters.append("instrument_id = ?")
            params.append(instrument_id)
        if exchange:
            filters.append("exchange = ?")
            params.append(exchange)
        if report_period:
            filters.append("report_period = ?")
            params.append(report_period)
        if source:
            filters.append("source = ?")
            params.append(source)
        normalized_report_types = tuple(
            sorted({str(item).strip() for item in (report_types or ()) if str(item).strip()})
        )
        if normalized_report_types:
            placeholders = ",".join("?" for _ in normalized_report_types)
            filters.append(f"report_type IN ({placeholders})")
            params.extend(normalized_report_types)
        if filing_id:
            filters.append("filing_id = ?")
            params.append(filing_id)
        if schema_version:
            filters.append("schema_version = ?")
            params.append(schema_version)
        normalized_statuses = tuple(
            sorted({str(item).strip() for item in (statuses or ()) if str(item).strip()})
        )
        if normalized_statuses:
            placeholders = ",".join("?" for _ in normalized_statuses)
            filters.append(f"status IN ({placeholders})")
            params.extend(normalized_statuses)
        if published_before:
            filters.append(
                "COALESCE(substr(published_at, 1, 10), "
                "substr(downloaded_at, 1, 10), substr(created_at, 1, 10)) <= ?"
            )
            params.append(str(published_before)[:10])
        where_clause = "" if not filters else "WHERE " + " AND ".join(filters)

        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT * FROM financial_source_files
                    {where_clause}
                    ORDER BY report_period DESC, updated_at DESC
                    """,
                    params,
                ).fetchall()

        manifests: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["parser_diagnostics"] = _deserialize_json(
                item.pop("parser_diagnostics_json", None)
            ) or {}
            item["metadata"] = _deserialize_json(item.pop("metadata_json", None)) or {}
            manifests.append(item)
        return manifests

    def get_financial_numeric_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool = False,
        report_period: Optional[str] = None,
        fact_name: Optional[str] = None,
        canonical_fact_name: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Fetch long-form financial numeric facts through logical tier semantics."""
        return self._query_financial_numeric_facts(
            instrument_id,
            include_history=include_history,
            report_period=report_period,
            fact_name=fact_name,
            canonical_fact_name=canonical_fact_name,
            limit=limit,
        )

    def _query_financial_numeric_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool,
        report_period: Optional[str],
        fact_name: Optional[str] = None,
        canonical_fact_name: Optional[str] = None,
        canonical_facts: Sequence[str] = (),
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        tables = ["financial_numeric_facts_hot"]
        if include_history:
            tables.append("financial_numeric_facts_history")
        select_sql = " UNION ALL ".join(
            f"SELECT *, '{table_name}' AS physical_table FROM {table_name}"
            for table_name in tables
        )
        filters = ["instrument_id = ?"]
        params: List[Any] = [instrument_id]
        if report_period:
            filters.append("report_period = ?")
            params.append(report_period)
        if fact_name:
            filters.append("fact_name = ?")
            params.append(fact_name)
        if canonical_fact_name:
            filters.append("canonical_fact_name = ?")
            params.append(canonical_fact_name)
        if canonical_facts:
            placeholders = ", ".join("?" for _ in canonical_facts)
            filters.append(f"canonical_fact_name IN ({placeholders})")
            params.extend(canonical_facts)
        limit_clause = "" if limit is None else "LIMIT ?"
        if limit is not None:
            params.append(int(limit))

        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_read_pragmas(self._storage, conn)
                rows = conn.execute(
                    f"""
                    SELECT * FROM ({select_sql})
                    WHERE {' AND '.join(filters)}
                    ORDER BY report_period DESC, fact_name ASC, updated_at DESC
                    {limit_clause}
                    """,
                    params,
                ).fetchall()

        return [self._decode_financial_numeric_fact_row(row) for row in rows]

    def _has_financial_numeric_fact_source(
        self,
        instrument_id: str,
        *,
        report_period: str,
        checked_canonical_facts: Sequence[str],
        is_official: Callable[[Dict[str, Any]], bool],
    ) -> bool:
        placeholders = ", ".join("?" for _ in checked_canonical_facts)
        other_facts = " UNION ALL ".join(
            f"""
            SELECT source, source_mode, parser_version, raw_fact_json
            FROM {table}
            WHERE instrument_id = ? AND report_period = ?
              AND canonical_fact_name <> ''
              AND canonical_fact_name NOT IN ({placeholders})
            """
            for table in ("financial_numeric_facts_hot", "financial_numeric_facts_history")
        )
        params = (instrument_id, report_period, *checked_canonical_facts)
        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_read_pragmas(self._storage, conn)
                with closing(conn.execute(other_facts, params * 2)) as rows:
                    for row in rows:
                        metadata = dict(row)
                        metadata["raw_fact"] = _deserialize_json(metadata.pop("raw_fact_json")) or {}
                        if is_official(metadata):
                            return True
        return False

    def get_financial_core_fact_readiness_rows(
        self,
        instrument_id: str,
        *,
        report_period: Optional[str] = None,
        canonical_facts: Sequence[str],
        include_history: bool = True,
    ) -> List[Dict[str, Any]]:
        """Narrow readiness row fetch projecting only evaluated columns."""
        canonical = sorted({str(item) for item in (canonical_facts or []) if str(item)})
        if not canonical:
            return []
        tables = ["financial_numeric_facts_hot"]
        if include_history:
            tables.append("financial_numeric_facts_history")
        select_sql = " UNION ALL ".join(
            f"""
            SELECT instrument_id, report_period, fact_name, canonical_fact_name,
                   fact_value, unit, updated_at, raw_fact_json
            FROM {table_name}
            """
            for table_name in tables
        )
        filters = ["instrument_id = ?"]
        params: List[Any] = [instrument_id]
        if report_period:
            filters.append("report_period = ?")
            params.append(report_period)
        placeholders = ", ".join("?" for _ in canonical)
        filters.append(f"canonical_fact_name IN ({placeholders})")
        params.extend(canonical)
        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_read_pragmas(self._storage, conn)
                rows = conn.execute(
                    f"""
                    SELECT instrument_id, report_period, fact_name, canonical_fact_name,
                           fact_value, unit, updated_at, raw_fact_json
                    FROM ({select_sql})
                    WHERE {' AND '.join(filters)}
                    ORDER BY report_period DESC, fact_name ASC, updated_at DESC
                    """,
                    params,
                ).fetchall()
        decoded: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["raw_fact"] = _deserialize_json(item.pop("raw_fact_json", None)) or {}
            decoded.append(item)
        return decoded

    def get_financial_local_core_facts(
        self,
        instrument_id: str,
        *,
        report_period: Optional[str] = None,
        requested_canonical_facts: Optional[List[str]] = None,
        profile: Optional[str] = None,
        mapping_version: Optional[str] = None,
        include_history: bool = False,
    ) -> Dict[str, Any]:
        """Read approved local-core facts with structured missing-field diagnostics."""
        approved_mappings = self.get_financial_source_field_mappings(
            profile=profile,
            approved_for_core=True,
            mapping_version=mapping_version,
        )
        if not approved_mappings:
            warning_key = (str(mapping_version), str(profile))
            if warning_key not in _REGISTRY_WARNING_KEYS and (
                len(_REGISTRY_WARNING_KEYS) < _REGISTRY_WARNING_KEYS_CAP
            ):
                _REGISTRY_WARNING_KEYS.add(warning_key)
                logger.warning(
                    "financial mapping registry has no rows for mapping_version=%r "
                    "(profile=%r): readiness will report mapping_catalog_empty for "
                    "the entire market; load the catalog via "
                    "scripts/financial_pit_panel/load_mapping_catalog.py and then "
                    "re-run",
                    mapping_version,
                    profile,
                )
        approved_core_facts = sorted(
            {
                str(mapping.get("canonical_fact") or "")
                for mapping in approved_mappings
                if str(mapping.get("canonical_fact") or "")
            }
        )
        requested = (
            [str(item) for item in requested_canonical_facts if str(item)]
            if requested_canonical_facts is not None
            else list(approved_core_facts)
        )
        if getattr(self._storage, "financial_readiness_narrow_rows", False):
            rows = self.get_financial_core_fact_readiness_rows(
                instrument_id,
                report_period=report_period,
                canonical_facts=requested,
                include_history=include_history,
            )
        else:
            rows = self.get_financial_numeric_facts(
                instrument_id,
                include_history=include_history,
                report_period=report_period,
            )
        local_rows = [
            row
            for row in rows
            if self._numeric_fact_has_local_core_lineage(
                row, profile=profile, mapping_version=mapping_version
            )
        ]
        if report_period is None and local_rows:
            selected_period = max(str(row["report_period"]) for row in local_rows)
            local_rows = [
                row for row in local_rows if str(row["report_period"]) == selected_period
            ]
        else:
            selected_period = report_period

        facts_by_canonical: Dict[str, Dict[str, Any]] = {}
        for row in local_rows:
            canonical_fact = str(row.get("canonical_fact_name") or "")
            if not canonical_fact or canonical_fact not in requested:
                continue
            facts_by_canonical.setdefault(canonical_fact, row)

        missing_fields = []
        if not approved_core_facts:
            missing_fields.append(
                {
                    "canonical_fact": None,
                    "reason": "mapping_catalog_empty",
                    "mapping_version": mapping_version,
                    "profile": profile,
                }
            )
        for canonical_fact in requested:
            if canonical_fact not in approved_core_facts:
                missing_fields.append(
                    {
                        "canonical_fact": canonical_fact,
                        "reason": "outside_approved_local_core",
                        "mapping_version": mapping_version,
                        "profile": profile,
                    }
                )
                continue
            if canonical_fact not in facts_by_canonical:
                missing_fields.append(
                    {
                        "canonical_fact": canonical_fact,
                        "reason": "missing_local_core_fact",
                        "mapping_version": mapping_version,
                        "profile": profile,
                        "report_period": selected_period,
                    }
                )

        return {
            "instrument_id": instrument_id,
            "report_period": selected_period,
            "profile": profile,
            "mapping_version": mapping_version,
            "requested_canonical_facts": requested,
            "approved_canonical_facts": approved_core_facts,
            "facts": facts_by_canonical,
            "missing_fields": missing_fields,
            "ready": not missing_fields,
        }

    def get_financial_summary(
        self,
        instrument_id: str,
        *,
        include_snapshot: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Fetch one normalized financial summary row."""
        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                row = conn.execute(
                    """
                    SELECT instrument_id, symbol, exchange, report_date, pub_date,
                           fiscal_year, fiscal_quarter, currency, schema_version,
                           roe, gross_margin, net_margin, current_ratio, quick_ratio,
                           liability_to_asset, yoy_asset, yoy_equity, yoy_net_profit,
                           cfo_to_revenue, cfo_to_net_profit, asset_turnover, eps,
                           source, source_mode, data_as_of, summary_json,
                           ingestion_run_id, created_at, updated_at
                    FROM financial_summaries
                    WHERE instrument_id = ?
                    """,
                    (instrument_id,),
                ).fetchone()

        if row is None:
            return None
        data = dict(row)
        summary_json = data.pop("summary_json", None)
        if include_snapshot:
            data["summary"] = _deserialize_json(summary_json)
        return data

    def get_financial_statement_bundle(
        self,
        instrument_id: str,
        *,
        include_statements: bool = True,
        include_details: bool = True,
        report_period: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch one latest financial statement bundle for an instrument."""
        filters = ["instrument_id = ?"]
        params: List[Any] = [instrument_id]
        if report_period:
            filters.append("report_period = ?")
            params.append(report_period)
        facts_detail_cols = "facts_json, lineage_json," if include_details else ""
        ind_detail_cols = "indicators_json," if include_details else ""

        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                facts_row = conn.execute(
                    f"""
                    SELECT instrument_id, symbol, exchange, report_period, report_type,
                           statement_family, data_available_date, source_file_id, filing_id,
                           publish_date, fiscal_year, fiscal_quarter, currency, schema_version,
                           revenue, gross_profit, operating_profit, pre_tax_profit, net_income,
                           operating_cf, total_cf, total_assets, total_liabilities, equity,
                           equity_total, minority_equity, current_assets, current_liabilities,
                           inventory, receivables, fixed_assets, intangible_assets,
                           shares_outstanding, source, source_mode, data_as_of,
                           {facts_detail_cols} ingestion_run_id, created_at, updated_at
                    FROM financial_facts
                    WHERE {' AND '.join(filters)}
                    ORDER BY report_period DESC, updated_at DESC
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
                if facts_row is None:
                    return None

                report_period = facts_row["report_period"]
                indicators_row = conn.execute(
                    f"""
                    SELECT instrument_id, report_period, gross_margin, operating_margin,
                           net_margin, roe, roa, current_ratio, quick_ratio,
                           asset_liability_ratio, revenue_per_share, operating_cf_to_revenue,
                           operating_cf_to_net_income, book_value_per_share,
                           {ind_detail_cols} source, source_mode, data_as_of,
                           ingestion_run_id, created_at, updated_at
                    FROM financial_indicator_snapshots
                    WHERE instrument_id = ? AND report_period = ?
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """,
                    (instrument_id, report_period),
                ).fetchone()
                statement_rows = []
                if include_details and include_statements:
                    statement_rows = conn.execute(
                        """
                        SELECT instrument_id, symbol, exchange, statement_type, report_period,
                               publish_date, fiscal_year, fiscal_quarter, currency, schema_version,
                               source, source_mode, data_as_of, statement_json,
                               ingestion_run_id, created_at, updated_at
                        FROM financial_statements_raw
                        WHERE instrument_id = ? AND report_period = ?
                        ORDER BY statement_type ASC
                        """,
                        (instrument_id, report_period),
                    ).fetchall()

        facts = dict(facts_row)
        facts_json = facts.pop("facts_json", None)
        lineage_json = facts.pop("lineage_json", None)
        indicators = dict(indicators_row) if indicators_row is not None else None
        if indicators is not None:
            indicators_json = indicators.pop("indicators_json", None)
            if include_details:
                indicators["details"] = _deserialize_json(indicators_json)

        statements = []
        for row in statement_rows:
            item = dict(row)
            item["statement"] = _deserialize_json(item.pop("statement_json", None))
            statements.append(item)

        if include_details:
            facts["facts"] = _deserialize_json(facts_json)
            facts["lineage"] = _deserialize_json(lineage_json) or {}
        facts["indicators"] = indicators
        if include_statements:
            facts["statements"] = statements
        return facts

    def get_financial_statement_bundles(
        self,
        instrument_id: str,
        *,
        include_statements: bool = True,
        include_details: bool = True,
        report_periods: Optional[List[str]] = None,
        limit: int = 12,
    ) -> List[Dict[str, Any]]:
        """Fetch multiple financial statement bundles for one instrument."""
        normalized_limit = max(1, min(int(limit), 80))
        requested_periods = [
            str(item).strip() for item in (report_periods or []) if str(item).strip()
        ]
        params: List[Any] = [instrument_id]
        if requested_periods:
            placeholders = ",".join("?" for _ in requested_periods)
            where_period = f"AND report_period IN ({placeholders})"
            params.extend(requested_periods)
            limit_clause = ""
        else:
            where_period = ""
            limit_clause = "LIMIT ?"
            params.append(normalized_limit)

        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT DISTINCT report_period
                    FROM financial_facts
                    WHERE instrument_id = ?
                    {where_period}
                    ORDER BY report_period DESC
                    {limit_clause}
                    """,
                    params,
                ).fetchall()

        periods = [str(row["report_period"]) for row in rows if row["report_period"]]
        if requested_periods:
            periods = periods[:normalized_limit]
        bundles: List[Dict[str, Any]] = []
        for period in periods:
            bundle = self.get_financial_statement_bundle(
                instrument_id,
                include_statements=include_statements,
                include_details=include_details,
                report_period=period,
            )
            if bundle is not None:
                bundles.append(bundle)
        return bundles

    def get_financial_core_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool = False,
        report_period: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Read normalized financial facts through hot/history logical tiers."""
        tables = ["financial_core_facts_hot"]
        if include_history:
            tables.append("financial_core_facts_history")
        select_sql = " UNION ALL ".join(
            f"SELECT *, '{table_name}' AS physical_table FROM {table_name}"
            for table_name in tables
        )
        filters = ["instrument_id = ?"]
        params: List[Any] = [instrument_id]
        if report_period:
            filters.append("report_period = ?")
            params.append(report_period)
        limit_clause = "" if limit is None else "LIMIT ?"
        if limit is not None:
            params.append(int(limit))

        with self._financial_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT * FROM ({select_sql})
                    WHERE {' AND '.join(filters)}
                    ORDER BY report_period DESC, updated_at DESC
                    {limit_clause}
                    """,
                    params,
                ).fetchall()

        return [self._decode_financial_core_fact_row(row) for row in rows]

    def summarize_financial_period_coverage(
        self,
        *,
        expected_periods: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        include_history: bool = True,
    ) -> Dict[str, Any]:
        """Summarize core-fact period coverage for readiness and rollout checks."""
        return self._tiers.summarize_financial_period_coverage(
            expected_periods=expected_periods,
            instrument_ids=instrument_ids,
            include_history=include_history,
        )

    def detect_financial_coverage_gaps(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
        required_core_facts: List[str],
        include_history: bool = True,
        fallback_sources: Optional[List[str]] = None,
        detail_limit: int = 50,
    ) -> Dict[str, Any]:
        """Detect financial statement coverage gaps through storage semantics."""
        return self._tiers.detect_financial_coverage_gaps(
            expected_periods=expected_periods,
            instrument_ids=instrument_ids,
            required_core_facts=required_core_facts,
            include_history=include_history,
            fallback_sources=fallback_sources,
            detail_limit=detail_limit,
        )

    def validate_financial_statement_readiness(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
        required_core_facts: List[str],
        include_history: bool = True,
        fallback_sources: Optional[List[str]] = None,
        readiness_config: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Validate financial statement rollout readiness at repository level."""
        return self._tiers.validate_financial_statement_readiness(
            expected_periods=expected_periods,
            instrument_ids=instrument_ids,
            required_core_facts=required_core_facts,
            include_history=include_history,
            fallback_sources=fallback_sources,
            readiness_config=readiness_config,
        )

    def summarize_financial_tier_coverage(
        self,
        *,
        instrument_ids: Optional[List[str]] = None,
        hot_quarter_window: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Summarize hot/history tier coverage without moving data."""
        return self._tiers.summarize_financial_tier_coverage(
            instrument_ids=instrument_ids,
            hot_quarter_window=hot_quarter_window,
        )

    def maintain_financial_hot_cold_tiers(
        self,
        *,
        instrument_id: Optional[str] = None,
        hot_quarter_window: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Move financial rows outside the configured hot window into history."""
        return self._tiers.maintain_financial_hot_cold_tiers(
            instrument_id=instrument_id,
            hot_quarter_window=hot_quarter_window,
        )

    def derive_financial_core_facts_from_numeric_facts(
        self,
        instrument_id: str,
        report_period: str,
        *,
        alias_mapping: Dict[str, List[str]],
        include_history: bool = True,
    ) -> Optional[FinancialFactsSnapshot]:
        """Build a normalized core-fact snapshot from long-form numeric facts."""
        numeric_facts = self.get_financial_numeric_facts(
            instrument_id, include_history=include_history, report_period=report_period
        )
        if not numeric_facts:
            return None

        facts_by_name = {
            str(row.get("fact_name")): row
            for row in numeric_facts
            if row.get("fact_name")
        }
        core_values: Dict[str, Optional[float]] = {}
        supported_fields = {
            "revenue", "gross_profit", "operating_profit", "pre_tax_profit",
            "net_income", "operating_cf", "total_cf", "total_assets",
            "total_liabilities", "equity", "current_assets", "current_liabilities",
            "inventory", "receivables", "fixed_assets", "intangible_assets",
            "shares_outstanding", "equity_total", "minority_equity",
        }
        alias_matches: Dict[str, Dict[str, Any]] = {}
        alias_warnings: List[Dict[str, Any]] = []
        derivation_rules = get_core_financial_fact_derivation_rules()
        for core_field, aliases in alias_mapping.items():
            if core_field not in supported_fields:
                continue
            skipped_candidates: List[Dict[str, Any]] = []
            for alias in aliases:
                row = facts_by_name.get(alias)
                if row is None:
                    continue
                alias_info = describe_core_financial_fact_alias(core_field, alias)
                match_info = {
                    **alias_info,
                    "fact_name": row.get("fact_name"),
                    "fact_value": row.get("fact_value"),
                    "statement_family": row.get("statement_family"),
                    "source_file_id": row.get("source_file_id"),
                    "parser_version": row.get("parser_version"),
                    "unit": row.get("unit"),
                    "currency": row.get("currency"),
                }
                if alias_info["canonical_compatible"]:
                    core_values[core_field] = row.get("fact_value")
                    alias_matches[core_field] = match_info
                    break
                skipped_candidates.append({**match_info, "skipped": True})
                for warning in alias_info.get("warnings", []):
                    alias_warnings.append(
                        {
                            "core_field": core_field,
                            "fact_name": row.get("fact_name"),
                            "fact_value": row.get("fact_value"),
                            "warning": warning,
                            "canonical_semantic": alias_info.get("canonical_semantic"),
                            "alias_semantic": alias_info.get("alias_semantic"),
                        }
                    )
            else:
                if skipped_candidates:
                    alias_matches[core_field] = {
                        "selected": None,
                        "skipped_candidates": skipped_candidates,
                    }
            if core_field not in core_values:
                derived_match = self._derive_core_fact_from_components(
                    core_field, facts_by_name, derivation_rules.get(core_field, [])
                )
                if derived_match is not None:
                    core_values[core_field] = derived_match["fact_value"]
                    alias_matches[core_field] = derived_match
                    alias_warnings = [
                        warning
                        for warning in alias_warnings
                        if warning.get("core_field") != core_field
                    ]

        first = numeric_facts[0]
        source_file_id = first.get("source_file_id")
        return FinancialFactsSnapshot(
            instrument_id=instrument_id,
            symbol=str(first.get("symbol") or ""),
            exchange=str(first.get("exchange") or ""),
            report_period=report_period,
            report_type=first.get("report_type"),
            statement_family="core",
            source_file_id=source_file_id,
            currency=str(first.get("currency") or "CNY"),
            schema_version="financial_facts.derived.v1",
            source=str(first.get("source") or ""),
            source_mode=str(first.get("source_mode") or "direct"),
            facts_json={
                "derived_from_numeric_facts": True,
                "alias_mapping": alias_mapping,
                "core_fact_alias_matches": alias_matches,
                "core_fact_warnings": alias_warnings,
                "source_file_id": source_file_id,
            },
            lineage_json={
                "source_file_id": source_file_id,
                "numeric_fact_count": len(numeric_facts),
                "core_fact_alias_matches": alias_matches,
                "core_fact_warnings": alias_warnings,
            },
            **core_values,
        )

    @classmethod
    def _derive_core_fact_from_components(
        cls,
        core_field: str,
        facts_by_name: Dict[str, Dict[str, Any]],
        rules: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        for rule in rules:
            components = rule.get("components") or {}
            total = cls._first_numeric_component(facts_by_name, components.get("total") or [])
            minority = cls._first_numeric_component(
                facts_by_name, components.get("minority") or []
            )
            if total is None or minority is None:
                continue
            value = total["fact_value"] - minority["fact_value"]
            return {
                "core_field": core_field,
                "fact_name": f"{total['fact_name']}-{minority['fact_name']}",
                "fact_value": value,
                "method": rule.get("method"),
                "canonical_compatible": True,
                "derived": True,
                "components": {"total": total, "minority": minority},
            }
        return None

    @staticmethod
    def _first_numeric_component(
        facts_by_name: Dict[str, Dict[str, Any]],
        aliases: List[str],
    ) -> Optional[Dict[str, Any]]:
        for alias in aliases:
            row = facts_by_name.get(alias)
            if row is None or row.get("fact_value") is None:
                continue
            return {
                "fact_name": row.get("fact_name"),
                "fact_value": row.get("fact_value"),
                "statement_family": row.get("statement_family"),
                "source_file_id": row.get("source_file_id"),
                "parser_version": row.get("parser_version"),
                "unit": row.get("unit"),
                "currency": row.get("currency"),
            }
        return None

    @staticmethod
    def _decode_financial_numeric_fact_row(row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item.pop("row_hash", None)
        item.pop("row_version", None)
        item["dimensions"] = _deserialize_json(item.pop("dimensions_json", None)) or {}
        item["raw_fact"] = _deserialize_json(item.pop("raw_fact_json", None)) or {}
        return item

    @staticmethod
    def _decode_financial_core_fact_row(row: sqlite3.Row) -> Dict[str, Any]:
        item = dict(row)
        item.pop("row_hash", None)
        item.pop("row_version", None)
        item["facts"] = _deserialize_json(item.pop("facts_json", None)) or {}
        item["lineage"] = _deserialize_json(item.pop("lineage_json", None)) or {}
        return item
