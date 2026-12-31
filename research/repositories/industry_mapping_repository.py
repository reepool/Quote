"""Narrow repository for official industry classifications, mappings, component sets, and index analysis."""

from __future__ import annotations

import json
from dataclasses import asdict
from datetime import timedelta
from typing import Any, Dict, List, Optional

from research.official_shenwan_mapping import OfficialShenwanCodeMapping
from research.providers.base import (
    IndustryIndexAnalysisSnapshot,
    IndustryTaxonomySnapshot,
    OfficialIndustryClassificationSnapshot,
)
from utils.date_utils import get_shanghai_time


class IndustryMappingRepository:
    """Persist and query official industry classifications, mappings, component sets, and index analysis."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def upsert_industry_index_analysis(
        self, snapshot: IndustryIndexAnalysisSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one official Shenwan industry index-analysis daily row."""
        now = get_shanghai_time().isoformat()
        raw_payload_json = json.dumps(
            snapshot.raw_payload,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO industry_index_analysis_daily (
                    taxonomy_system, taxonomy_version, sw_index_code, trade_date, sw_index_name, index_type,
                    close_index, bargain_volume, markup, turnover_rate, pe, pb, mean_price, bargain_sum_rate,
                    negotiable_share_sum, average_negotiable_share_sum, dividend_yield, source, source_mode,
                    raw_payload_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(taxonomy_system, taxonomy_version, sw_index_code, trade_date)
                DO UPDATE SET
                    sw_index_name = excluded.sw_index_name, index_type = excluded.index_type,
                    close_index = excluded.close_index, bargain_volume = excluded.bargain_volume,
                    markup = excluded.markup, turnover_rate = excluded.turnover_rate, pe = excluded.pe,
                    pb = excluded.pb, mean_price = excluded.mean_price,
                    bargain_sum_rate = excluded.bargain_sum_rate,
                    negotiable_share_sum = excluded.negotiable_share_sum,
                    average_negotiable_share_sum = excluded.average_negotiable_share_sum,
                    dividend_yield = excluded.dividend_yield, source = excluded.source,
                    source_mode = excluded.source_mode, raw_payload_json = excluded.raw_payload_json,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.taxonomy_system,
                    snapshot.taxonomy_version or "",
                    snapshot.sw_index_code,
                    snapshot.trade_date,
                    snapshot.sw_index_name,
                    snapshot.index_type,
                    snapshot.close_index,
                    snapshot.bargain_volume,
                    snapshot.markup,
                    snapshot.turnover_rate,
                    snapshot.pe,
                    snapshot.pb,
                    snapshot.mean_price,
                    snapshot.bargain_sum_rate,
                    snapshot.negotiable_share_sum,
                    snapshot.average_negotiable_share_sum,
                    snapshot.dividend_yield,
                    snapshot.source,
                    snapshot.source_mode,
                    raw_payload_json,
                    ingestion_run_id,
                    now,
                    now,
                ),
            )
            conn.commit()

    def summarize_industry_index_analysis_daily(
        self, *, taxonomy_system: str, taxonomy_version: str
    ) -> Dict[str, Any]:
        """Return readiness summary for official index-analysis daily rows."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            summary_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(DISTINCT sw_index_code) AS distinct_index_codes,
                    MAX(trade_date) AS latest_trade_date,
                    MAX(updated_at) AS latest_updated_at
                FROM industry_index_analysis_daily
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()
            type_rows = conn.execute(
                """
                SELECT index_type, COUNT(*) AS row_count, COUNT(DISTINCT sw_index_code) AS code_count
                FROM industry_index_analysis_daily
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                GROUP BY index_type
                ORDER BY index_type ASC
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchall()

        return {
            "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
            "distinct_index_codes": int(
                (summary_row["distinct_index_codes"] if summary_row is not None else 0)
                or 0
            ),
            "latest_trade_date": None if summary_row is None else summary_row["latest_trade_date"],
            "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
            "index_type_counts": {
                str(row["index_type"]): {
                    "rows": int(row["row_count"] or 0),
                    "codes": int(row["code_count"] or 0),
                }
                for row in type_rows
                if row["index_type"] is not None
            },
        }

    def get_latest_industry_index_analysis(
        self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: str, include_payload: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch latest official index-analysis row for one Shenwan index code."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT *
                FROM industry_index_analysis_daily
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                  AND sw_index_code = ?
                ORDER BY trade_date DESC, updated_at DESC
                LIMIT 1
                """,
                (taxonomy_system, taxonomy_version or "", sw_index_code),
            ).fetchone()

        if row is None:
            return None
        item = dict(row)
        payload_json = item.pop("raw_payload_json", None)
        if include_payload:
            item["raw_payload"] = self.storage._deserialize_json(payload_json) or {}
        return item

    def list_industry_index_analysis_daily(
        self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str] = None,
        index_type: Optional[str] = None, trade_date: Optional[str] = None, start_date: Optional[str] = None,
        end_date: Optional[str] = None, limit: Optional[int] = 100, offset: int = 0,
        include_payload: bool = True
    ) -> list[Dict[str, Any]]:
        """List official Shenwan industry index-analysis rows with filters."""
        where_sql, params = self._industry_index_analysis_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code,
            index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date,
        )
        sql = f"""
            SELECT *
            FROM industry_index_analysis_daily
            {where_sql}
            ORDER BY trade_date DESC, index_type ASC, sw_index_code ASC
        """
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend((int(limit), max(int(offset), 0)))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        records: list[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            payload_json = item.pop("raw_payload_json", None)
            if include_payload:
                item["raw_payload"] = self.storage._deserialize_json(payload_json) or {}
            records.append(item)
        return records

    def count_industry_index_analysis_daily(
        self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str] = None,
        index_type: Optional[str] = None, trade_date: Optional[str] = None, start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> int:
        """Count official Shenwan industry index-analysis rows with filters."""
        where_sql, params = self._industry_index_analysis_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code,
            index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date,
        )
        sql = f"""
            SELECT COUNT(*)
            FROM industry_index_analysis_daily
            {where_sql}
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count = conn.execute(sql, params).fetchone()[0]
        return int(count or 0)

    def _industry_index_analysis_filter_sql(
        self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str] = None,
        index_type: Optional[str] = None, trade_date: Optional[str] = None, start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> tuple[str, list[Any]]:
        """Build a WHERE clause for official Shenwan index-analysis queries."""
        conditions = ["taxonomy_system = ?", "taxonomy_version = ?"]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if sw_index_code:
            conditions.append("sw_index_code = ?")
            params.append(sw_index_code)
        if index_type:
            conditions.append("index_type = ?")
            params.append(index_type)
        if trade_date:
            conditions.append("trade_date = ?")
            params.append(trade_date)
        else:
            if start_date:
                conditions.append("trade_date >= ?")
                params.append(start_date)
            if end_date:
                conditions.append("trade_date <= ?")
                params.append(end_date)
        return "WHERE " + " AND ".join(conditions), params

    def upsert_official_industry_classification(
        self, snapshot: OfficialIndustryClassificationSnapshot, *, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Upsert one latest official industry classification snapshot."""
        now = get_shanghai_time().isoformat()
        classification_json = json.dumps(
            snapshot.classification_json,
            ensure_ascii=False,
            sort_keys=True,
        )

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO industry_official_classifications (
                    instrument_id, symbol, exchange, taxonomy_system, taxonomy_version, official_industry_code,
                    official_start_date, official_update_time, mapped_industry_code, mapped_industry_name,
                    mapped_industry_level, mapped_parent_code, mapping_status, mapping_confidence, source,
                    source_mode, classification_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id, taxonomy_system, taxonomy_version)
                DO UPDATE SET
                    symbol = excluded.symbol, exchange = excluded.exchange,
                    official_industry_code = excluded.official_industry_code,
                    official_start_date = excluded.official_start_date,
                    official_update_time = excluded.official_update_time,
                    mapped_industry_code = excluded.mapped_industry_code,
                    mapped_industry_name = excluded.mapped_industry_name,
                    mapped_industry_level = excluded.mapped_industry_level,
                    mapped_parent_code = excluded.mapped_parent_code, mapping_status = excluded.mapping_status,
                    mapping_confidence = excluded.mapping_confidence, source = excluded.source,
                    source_mode = excluded.source_mode, classification_json = excluded.classification_json,
                    ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at""",
                (
                    snapshot.instrument_id,
                    snapshot.symbol,
                    snapshot.exchange,
                    snapshot.taxonomy_system,
                    snapshot.taxonomy_version or "",
                    snapshot.official_industry_code,
                    snapshot.official_start_date,
                    snapshot.official_update_time,
                    snapshot.mapped_industry_code,
                    snapshot.mapped_industry_name,
                    snapshot.mapped_industry_level,
                    snapshot.mapped_parent_code,
                    snapshot.mapping_status,
                    snapshot.mapping_confidence,
                    snapshot.source,
                    snapshot.source_mode,
                    classification_json,
                    ingestion_run_id,
                    now,
                    now,
                ),
            )
            conn.commit()

    def replace_official_industry_code_mappings(
        self, mappings: list[OfficialShenwanCodeMapping], *, taxonomy_system: str, taxonomy_version: str,
        source: str, source_mode: str, ingestion_run_id: Optional[int] = None
    ) -> None:
        """Replace the persisted official-code mapping cache for one taxonomy version."""
        now = get_shanghai_time().isoformat()

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                DELETE FROM industry_official_code_mappings
                WHERE taxonomy_system = ? AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            )
            for mapping in mappings:
                mapping_json = json.dumps(asdict(mapping), ensure_ascii=False, sort_keys=True)
                conn.execute(
                    """
                    INSERT INTO industry_official_code_mappings (
                        taxonomy_system, taxonomy_version, official_industry_code, best_taxonomy_industry_code,
                        mapped_industry_code, mapping_status, mapping_confidence, overlap_count,
                        official_symbol_count, taxonomy_symbol_count, precision, recall, source, source_mode,
                        built_at, mapping_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        taxonomy_system,
                        taxonomy_version or "",
                        mapping.official_industry_code,
                        mapping.best_taxonomy_industry_code,
                        mapping.taxonomy_industry_code,
                        "mapped" if mapping.taxonomy_industry_code is not None else "unmapped",
                        mapping.confidence,
                        mapping.overlap_count,
                        mapping.official_symbol_count,
                        mapping.taxonomy_symbol_count,
                        mapping.precision,
                        mapping.recall,
                        source,
                        source_mode,
                        now,
                        mapping_json,
                        ingestion_run_id,
                        now,
                        now,
                    ),
            )
            conn.commit()

    def replace_industry_component_sets(
        self,
        component_sets: Dict[str, set[str]],
        *,
        taxonomy_system: str,
        taxonomy_version: str,
        source: str,
        source_mode: str,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Replace persisted Shenwan component-set cache for one taxonomy version."""
        now = get_shanghai_time().isoformat()

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                DELETE FROM industry_component_sets
                WHERE taxonomy_system = ? AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            )
            for industry_code, symbols in component_sets.items():
                normalized_symbols = sorted(
                    {
                        str(symbol).strip()
                        for symbol in (symbols or set())
                        if str(symbol).strip()
                    }
                )
                conn.execute(
                    """
                    INSERT INTO industry_component_sets (
                        taxonomy_system, taxonomy_version, industry_code, component_count, source, source_mode,
                        built_at, symbols_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        taxonomy_system,
                        taxonomy_version or "",
                        industry_code,
                        len(normalized_symbols),
                        source,
                        source_mode,
                        now,
                        json.dumps(normalized_symbols, ensure_ascii=False, sort_keys=True),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
            conn.commit()

    def get_industry_component_sets(
        self, *, taxonomy_system: str, taxonomy_version: str, max_age_days: Optional[int] = None
    ) -> Dict[str, set[str]]:
        """Return cached Shenwan component sets for one taxonomy version."""
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        age_filter = ""
        if max_age_days is not None:
            cutoff = get_shanghai_time() - timedelta(days=int(max_age_days))
            age_filter = " AND built_at >= ?"
            params.append(cutoff.isoformat())

        sql = f"""
            SELECT industry_code, symbols_json
            FROM industry_component_sets
            WHERE taxonomy_system = ?
              AND taxonomy_version = ?
              {age_filter}
            ORDER BY industry_code ASC
        """

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        component_sets: Dict[str, set[str]] = {}
        for row in rows:
            symbols = self.storage._deserialize_json(row["symbols_json"]) or []
            component_sets[str(row["industry_code"])] = {
                str(symbol).strip() for symbol in symbols if str(symbol).strip()
            }
        return component_sets

    def list_industry_component_set_records(
        self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str] = None,
        max_age_days: Optional[int] = None, limit: Optional[int] = 100, offset: int = 0,
        include_symbols: bool = True
    ) -> list[Dict[str, Any]]:
        """List cached Shenwan component-set rows with metadata."""
        where_sql, params = self._industry_component_set_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code,
            max_age_days=max_age_days,
        )
        sql = f"""
            SELECT
                taxonomy_system,
                taxonomy_version,
                industry_code,
                component_count,
                source,
                source_mode,
                built_at,
                symbols_json,
                ingestion_run_id,
                created_at,
                updated_at
            FROM industry_component_sets
            {where_sql}
            ORDER BY industry_code ASC
        """
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend((int(limit), max(int(offset), 0)))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        records: list[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            symbols_json = item.pop("symbols_json", None)
            if include_symbols:
                item["symbols"] = self.storage._deserialize_json(symbols_json) or []
            records.append(item)
        return records

    def list_industry_component_set_records_from_memberships(
        self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str] = None,
        max_age_days: Optional[int] = None, limit: Optional[int] = 100, offset: int = 0,
        include_symbols: bool = True
    ) -> tuple[list[Dict[str, Any]], int]:
        """Derive Shenwan component sets from authoritative stock memberships."""
        taxonomy_version = taxonomy_version or ""
        conditions = [
            "m.taxonomy_system = ?",
            "m.taxonomy_version = ?",
            "m.mapping_status = 'authoritative'",
        ]
        params: list[Any] = [taxonomy_system, taxonomy_version]

        group_override: Optional[str] = None
        if industry_code:
            with self.storage.get_connection() as conn:
                self.storage._apply_pragmas(conn)
                node = conn.execute(
                    """
                    SELECT industry_level
                    FROM industry_taxonomy
                    WHERE taxonomy_system = ?
                      AND taxonomy_version = ?
                      AND industry_code = ?
                      AND is_active = 1
                    LIMIT 1
                    """,
                    (taxonomy_system, taxonomy_version, industry_code),
                ).fetchone()

            group_override = industry_code
            if node and int(node["industry_level"] or 0) == 1:
                conditions.append("m.sw_l1_code = ?")
                params.append(industry_code)
            elif node and int(node["industry_level"] or 0) == 2:
                conditions.append("m.sw_l2_code = ?")
                params.append(industry_code)
            elif node and int(node["industry_level"] or 0) == 3:
                conditions.append("(m.sw_l3_code = ? OR m.industry_code = ?)")
                params.extend((industry_code, industry_code))
            else:
                conditions.append(
                    """
                    (
                        m.industry_code = ?
                        OR m.sw_l1_code = ?
                        OR m.sw_l2_code = ?
                        OR m.sw_l3_code = ?
                    )
                    """
                )
                params.extend((industry_code, industry_code, industry_code, industry_code))

        if max_age_days is not None and max_age_days >= 0:
            cutoff = get_shanghai_time() - timedelta(days=int(max_age_days))
            conditions.append("m.updated_at >= ?")
            params.append(cutoff.isoformat())

        where_sql = " AND ".join(conditions)
        sql = f"""
            SELECT
                m.instrument_id,
                m.symbol,
                m.industry_code,
                m.source,
                m.source_mode,
                m.ingestion_run_id,
                m.created_at,
                m.updated_at
            FROM industry_memberships m
            WHERE {where_sql}
            ORDER BY m.industry_code ASC, m.symbol ASC, m.instrument_id ASC
        """

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        grouped: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            code = group_override or str(row["industry_code"])
            item = grouped.setdefault(
                code,
                {
                    "taxonomy_system": taxonomy_system,
                    "taxonomy_version": taxonomy_version,
                    "industry_code": code,
                    "symbols": set(),
                    "sources": set(),
                    "source_modes": set(),
                    "ingestion_run_ids": set(),
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                },
            )
            symbol = str(row["symbol"] or "").strip()
            if symbol:
                item["symbols"].add(symbol)
            if row["source"]:
                item["sources"].add(str(row["source"]))
            if row["source_mode"]:
                item["source_modes"].add(str(row["source_mode"]))
            if row["ingestion_run_id"] is not None:
                item["ingestion_run_ids"].add(int(row["ingestion_run_id"]))
            if row["created_at"] and (
                item["created_at"] is None or row["created_at"] < item["created_at"]
            ):
                item["created_at"] = row["created_at"]
            if row["updated_at"] and (
                item["updated_at"] is None or row["updated_at"] > item["updated_at"]
            ):
                item["updated_at"] = row["updated_at"]

        records: list[Dict[str, Any]] = []
        for code in sorted(grouped):
            item = grouped[code]
            symbols = sorted(item["symbols"])
            sources = sorted(item["sources"])
            source_modes = sorted(item["source_modes"])
            run_ids = sorted(item["ingestion_run_ids"])
            record = {
                "taxonomy_system": item["taxonomy_system"],
                "taxonomy_version": item["taxonomy_version"],
                "industry_code": code,
                "component_count": len(symbols),
                "source": sources[0] if len(sources) == 1 else "industry_memberships",
                "source_mode": source_modes[0] if len(source_modes) == 1 else "derived",
                "built_at": item["updated_at"],
                "ingestion_run_id": run_ids[-1] if len(run_ids) == 1 else None,
                "created_at": item["created_at"],
                "updated_at": item["updated_at"],
            }
            if include_symbols:
                record["symbols"] = symbols
            records.append(record)

        total = len(records)
        if limit is not None:
            start = max(int(offset), 0)
            end = start + int(limit)
            records = records[start:end]
        return records, total

    def count_industry_component_sets(
        self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str] = None,
        max_age_days: Optional[int] = None
    ) -> int:
        """Count cached Shenwan component-set rows for one taxonomy version."""
        where_sql, params = self._industry_component_set_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code,
            max_age_days=max_age_days,
        )
        sql = f"""
            SELECT COUNT(*)
            FROM industry_component_sets
            {where_sql}
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count = conn.execute(sql, params).fetchone()[0]
        return int(count or 0)

    def _industry_component_set_filter_sql(
        self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str] = None,
        max_age_days: Optional[int] = None
    ) -> tuple[str, list[Any]]:
        """Build a WHERE clause for Shenwan component-set cache queries."""
        conditions = ["taxonomy_system = ?", "taxonomy_version = ?"]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if industry_code:
            conditions.append("industry_code = ?")
            params.append(industry_code)
        if max_age_days is not None and max_age_days >= 0:
            cutoff = (get_shanghai_time() - timedelta(days=int(max_age_days))).isoformat()
            conditions.append("built_at >= ?")
            params.append(cutoff)
        return "WHERE " + " AND ".join(conditions), params

    def get_latest_industry_component_set_cache_info(
        self, *, taxonomy_system: str, taxonomy_version: str
    ) -> Optional[Dict[str, Any]]:
        """Return the latest persisted component-set cache build info."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    source, source_mode, built_at, updated_at
                FROM industry_component_sets
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                ORDER BY COALESCE(built_at, updated_at) DESC, updated_at DESC
                LIMIT 1
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()
        return None if row is None else dict(row)

    def get_official_industry_code_mappings(
        self, *, taxonomy_system: str, taxonomy_version: str, max_age_days: Optional[int] = None
    ) -> list[Dict[str, Any]]:
        """Return persisted official-code mapping rows for one taxonomy version."""
        return self.list_official_industry_code_mappings(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, max_age_days=max_age_days,
            limit=None, offset=0, include_mapping=True,
        )

    def list_official_industry_code_mappings(
        self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str] = None,
        source: Optional[str] = None, source_mode: Optional[str] = None, max_age_days: Optional[int] = None,
        limit: Optional[int] = 100, offset: int = 0, include_mapping: bool = True
    ) -> list[Dict[str, Any]]:
        """List persisted official-code mapping rows with optional filters."""
        where_sql, params = self._official_mapping_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status,
            source=source, source_mode=source_mode, max_age_days=max_age_days,
        )
        sql = f"""
            SELECT
                taxonomy_system,
                taxonomy_version,
                official_industry_code,
                best_taxonomy_industry_code,
                mapped_industry_code,
                mapping_status,
                mapping_confidence,
                overlap_count,
                official_symbol_count,
                taxonomy_symbol_count,
                precision,
                recall,
                source,
                source_mode,
                built_at,
                mapping_json,
                ingestion_run_id,
                created_at,
                updated_at
            FROM industry_official_code_mappings
            {where_sql}
            ORDER BY
                CASE
                    WHEN mapping_status = 'unmapped' THEN 0
                    ELSE 1
                END,
                official_industry_code ASC
        """
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend((int(limit), max(int(offset), 0)))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        records: list[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            mapping_json = item.pop("mapping_json", None)
            if include_mapping:
                item["mapping"] = self.storage._deserialize_json(mapping_json)
            records.append(item)
        return records

    def count_official_industry_code_mappings(
        self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str] = None,
        source: Optional[str] = None, source_mode: Optional[str] = None, max_age_days: Optional[int] = None
    ) -> int:
        """Count persisted official-code mapping rows with optional filters."""
        where_sql, params = self._official_mapping_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status,
            source=source, source_mode=source_mode, max_age_days=max_age_days,
        )
        sql = f"""
            SELECT COUNT(*)
            FROM industry_official_code_mappings
            {where_sql}
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count = conn.execute(sql, params).fetchone()[0]
        return int(count or 0)

    def summarize_official_industry_code_mappings(
        self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str] = None,
        source_mode: Optional[str] = None, max_age_days: Optional[int] = None
    ) -> Dict[str, int]:
        """Return mapping-status counts for one taxonomy version."""
        where_sql, params = self._official_mapping_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source,
            source_mode=source_mode, max_age_days=max_age_days,
        )
        sql = f"""
            SELECT mapping_status, COUNT(*) AS row_count
            FROM industry_official_code_mappings
            {where_sql}
            GROUP BY mapping_status
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()
        summary = {"mapped": 0, "unmapped": 0}
        for row in rows:
            summary[str(row["mapping_status"])] = int(row["row_count"] or 0)
        return summary

    def get_latest_official_industry_code_mapping_cache_info(
        self, *, taxonomy_system: str, taxonomy_version: str
    ) -> Optional[Dict[str, Any]]:
        """Return the latest persisted mapping-cache build info."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    source, source_mode, built_at, updated_at
                FROM industry_official_code_mappings
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                ORDER BY COALESCE(built_at, updated_at) DESC, updated_at DESC
                LIMIT 1
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()
        return None if row is None else dict(row)

    def summarize_official_industry_classifications(
        self, *, taxonomy_system: str, taxonomy_version: str
    ) -> Dict[str, Any]:
        """Return mapping-status summary for latest official classifications."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count_rows = conn.execute(
                """
                SELECT mapping_status, COUNT(*) AS row_count
                FROM industry_official_classifications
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
                    MAX(official_update_time) AS latest_official_update_time
                FROM industry_official_classifications
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                """,
                (taxonomy_system, taxonomy_version or ""),
            ).fetchone()

        counts = {"mapped": 0, "unmapped": 0}
        for row in count_rows:
            counts[str(row["mapping_status"])] = int(row["row_count"] or 0)

        return {
            "total": int((summary_row["total"] if summary_row is not None else 0) or 0),
            "counts": counts,
            "latest_updated_at": None if summary_row is None else summary_row["latest_updated_at"],
            "latest_official_update_time": None
            if summary_row is None
            else summary_row["latest_official_update_time"],
        }

    def get_official_industry_code_mapping(
        self, official_industry_code: str, *, taxonomy_system: str, taxonomy_version: str,
        include_mapping: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch one persisted official-code mapping row."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    taxonomy_system, taxonomy_version, official_industry_code, best_taxonomy_industry_code,
                    mapped_industry_code, mapping_status, mapping_confidence, overlap_count,
                    official_symbol_count, taxonomy_symbol_count, precision, recall, source, source_mode,
                    built_at, mapping_json, ingestion_run_id, created_at, updated_at
                FROM industry_official_code_mappings
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                  AND official_industry_code = ?
                LIMIT 1
                """,
                (taxonomy_system, taxonomy_version or "", official_industry_code),
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        mapping_json = item.pop("mapping_json", None)
        if include_mapping:
            item["mapping"] = self.storage._deserialize_json(mapping_json)
        return item

    def list_unmapped_official_industry_code_backlog(
        self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str] = None,
        source_mode: Optional[str] = None, max_age_days: Optional[int] = None, limit: Optional[int] = 100,
        offset: int = 0, include_mapping: bool = True, sample_limit: int = 5
    ) -> list[Dict[str, Any]]:
        """List prioritized unmapped official-code backlog rows."""
        where_sql, params = self._official_mapping_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status="unmapped",
            source=source, source_mode=source_mode, max_age_days=max_age_days, table_alias="m",
        )
        sql = f"""
            WITH classification_counts AS (
                SELECT
                    official_industry_code,
                    COUNT(*) AS current_classification_count
                FROM industry_official_classifications
                WHERE taxonomy_system = ?
                  AND taxonomy_version = ?
                GROUP BY official_industry_code
            )
            SELECT
                m.taxonomy_system,
                m.taxonomy_version,
                m.official_industry_code,
                m.best_taxonomy_industry_code,
                m.mapped_industry_code,
                m.mapping_status,
                m.mapping_confidence,
                m.overlap_count,
                m.official_symbol_count,
                m.taxonomy_symbol_count,
                m.precision,
                m.recall,
                m.source,
                m.source_mode,
                m.built_at,
                m.mapping_json,
                m.ingestion_run_id,
                m.created_at,
                m.updated_at,
                COALESCE(cc.current_classification_count, 0) AS current_classification_count
            FROM industry_official_code_mappings AS m
            LEFT JOIN classification_counts AS cc
              ON cc.official_industry_code = m.official_industry_code
            {where_sql}
            ORDER BY
                current_classification_count DESC,
                m.official_symbol_count DESC,
                m.overlap_count DESC,
                m.official_industry_code ASC
        """
        query_params: list[Any] = [
            taxonomy_system,
            taxonomy_version or "",
            *params,
        ]
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            query_params.extend((int(limit), max(int(offset), 0)))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, query_params).fetchall()

        records: list[Dict[str, Any]] = []
        official_codes = [str(row["official_industry_code"]) for row in rows]
        exchange_counts = self._get_official_classification_exchange_counts(
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            official_codes=official_codes,
        )
        sample_instruments = self._get_official_classification_sample_instruments(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, official_codes=official_codes,
            sample_limit=sample_limit,
        )

        for row in rows:
            item = dict(row)
            mapping_json = item.pop("mapping_json", None)
            official_code = str(item["official_industry_code"])
            item["impacted_exchange_counts"] = exchange_counts.get(official_code, {})
            item["sample_instruments"] = sample_instruments.get(official_code, [])
            if include_mapping:
                item["mapping"] = self.storage._deserialize_json(mapping_json)
            records.append(item)
        return records

    def summarize_unmapped_official_industry_code_backlog(
        self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str] = None,
        source_mode: Optional[str] = None, max_age_days: Optional[int] = None
    ) -> Dict[str, int]:
        """Summarize backlog size and current impact for unmapped official codes."""
        where_sql, params = self._official_mapping_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status="unmapped",
            source=source, source_mode=source_mode, max_age_days=max_age_days, table_alias="m",
        )
        sql = f"""
            SELECT COALESCE(SUM(backlog.current_classification_count), 0) AS current_classification_total
            FROM (
                SELECT
                    m.official_industry_code,
                    COUNT(c.instrument_id) AS current_classification_count
                FROM industry_official_code_mappings AS m
                LEFT JOIN industry_official_classifications AS c
                  ON c.taxonomy_system = m.taxonomy_system
                 AND c.taxonomy_version = m.taxonomy_version
                 AND c.official_industry_code = m.official_industry_code
                {where_sql}
                GROUP BY m.official_industry_code
            ) AS backlog
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            current_classification_total = conn.execute(sql, params).fetchone()[0]

        return {
            "official_code_total": self.count_official_industry_code_mappings(
                taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status="unmapped",
                source=source, source_mode=source_mode, max_age_days=max_age_days,
            ),
            "current_classification_total": int(current_classification_total or 0),
        }

    def _official_mapping_filter_sql(
        self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str] = None,
        source: Optional[str] = None, source_mode: Optional[str] = None, max_age_days: Optional[int] = None,
        table_alias: Optional[str] = None
    ) -> tuple[str, list[Any]]:
        """Build a reusable WHERE clause for official mapping cache queries."""
        prefix = f"{table_alias}." if table_alias else ""
        conditions = [
            f"{prefix}taxonomy_system = ?",
            f"{prefix}taxonomy_version = ?",
        ]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if mapping_status:
            conditions.append(f"{prefix}mapping_status = ?")
            params.append(mapping_status)
        if source:
            conditions.append(f"{prefix}source = ?")
            params.append(source)
        if source_mode:
            conditions.append(f"{prefix}source_mode = ?")
            params.append(source_mode)
        if max_age_days is not None and max_age_days >= 0:
            cutoff = (
                get_shanghai_time() - timedelta(days=int(max_age_days))
            ).isoformat()
            conditions.append(f"{prefix}built_at >= ?")
            params.append(cutoff)
        return "WHERE " + " AND ".join(conditions), params

    def _get_official_classification_exchange_counts(
        self, *, taxonomy_system: str, taxonomy_version: str, official_codes: list[str]
    ) -> Dict[str, Dict[str, int]]:
        """Return current impacted exchange counts for a set of official codes."""
        if not official_codes:
            return {}
        placeholders = ", ".join("?" for _ in official_codes)
        params: list[Any] = [taxonomy_system, taxonomy_version or "", *official_codes]
        sql = f"""
            SELECT official_industry_code, exchange, COUNT(*) AS row_count
            FROM industry_official_classifications
            WHERE taxonomy_system = ?
              AND taxonomy_version = ?
              AND official_industry_code IN ({placeholders})
            GROUP BY official_industry_code, exchange
            ORDER BY official_industry_code ASC, exchange ASC
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        result: Dict[str, Dict[str, int]] = {}
        for row in rows:
            official_code = str(row["official_industry_code"])
            result.setdefault(official_code, {})[str(row["exchange"])] = int(
                row["row_count"] or 0
            )
        return result

    def _get_official_classification_sample_instruments(
        self, *, taxonomy_system: str, taxonomy_version: str, official_codes: list[str], sample_limit: int
    ) -> Dict[str, list[str]]:
        """Return sample instruments for a set of official codes."""
        if not official_codes:
            return {}
        placeholders = ", ".join("?" for _ in official_codes)
        params: list[Any] = [taxonomy_system, taxonomy_version or "", *official_codes]
        sql = f"""
            SELECT official_industry_code, instrument_id
            FROM industry_official_classifications
            WHERE taxonomy_system = ?
              AND taxonomy_version = ?
              AND official_industry_code IN ({placeholders})
            ORDER BY official_industry_code ASC, exchange ASC, instrument_id ASC
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        result: Dict[str, list[str]] = {}
        per_code_limit = max(1, int(sample_limit))
        for row in rows:
            official_code = str(row["official_industry_code"])
            bucket = result.setdefault(official_code, [])
            if len(bucket) >= per_code_limit:
                continue
            bucket.append(str(row["instrument_id"]))
        return result

    def get_official_industry_classification(
        self, instrument_id: str, *, include_snapshot: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Fetch one latest official industry classification row."""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                """
                SELECT
                    instrument_id, symbol, exchange, taxonomy_system, taxonomy_version, official_industry_code,
                    official_start_date, official_update_time, mapped_industry_code, mapped_industry_name,
                    mapped_industry_level, mapped_parent_code, mapping_status, mapping_confidence, source,
                    source_mode, classification_json, ingestion_run_id, created_at, updated_at
                FROM industry_official_classifications
                WHERE instrument_id = ?
                """,
                (instrument_id,),
            ).fetchone()

        if row is None:
            return None

        data = dict(row)
        classification_json = data.pop("classification_json", None)
        if include_snapshot:
            data["classification"] = self.storage._deserialize_json(classification_json)
        return data

    def list_industry_taxonomy(
        self, *, taxonomy_system: str, taxonomy_version: Optional[str] = None, active_only: bool = True
    ) -> List[IndustryTaxonomySnapshot]:
        """Return persisted taxonomy nodes for one taxonomy version."""
        where = "taxonomy_system = ? AND taxonomy_version = ?"
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if active_only:
            where += " AND is_active = 1"

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT
                    taxonomy_system,
                    taxonomy_version,
                    industry_code,
                    industry_name,
                    industry_level,
                    parent_code,
                    sw_index_code,
                    aliases_json,
                    source_classification,
                    source,
                    source_mode
                FROM industry_taxonomy
                WHERE {where}
                ORDER BY industry_level ASC, industry_code ASC
                """,
                params,
            ).fetchall()

        return [
            IndustryTaxonomySnapshot(
                taxonomy_system=str(row["taxonomy_system"]),
                taxonomy_version=str(row["taxonomy_version"] or "") or None,
                industry_code=str(row["industry_code"]),
                industry_name=str(row["industry_name"]),
                industry_level=int(row["industry_level"]),
                parent_code=row["parent_code"],
                sw_index_code=row["sw_index_code"],
                aliases_json=self.storage._deserialize_json(row["aliases_json"]) or {},
                source_classification=row["source_classification"],
                source=str(row["source"]),
                source_mode=str(row["source_mode"]),
                raw_payload={"cache_source": "industry_taxonomy"},
            )
            for row in rows
        ]

    def list_industry_taxonomy_records(
        self, *, taxonomy_system: str, taxonomy_version: Optional[str] = None,
        industry_level: Optional[int] = None, parent_code: Optional[str] = None,
        industry_code: Optional[str] = None, sw_index_code: Optional[str] = None, active_only: bool = True,
        limit: Optional[int] = 100, offset: int = 0
    ) -> list[Dict[str, Any]]:
        """List persisted taxonomy nodes as API-ready dictionaries."""
        where_sql, params = self._industry_taxonomy_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level,
            parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code,
            active_only=active_only,
        )
        sql = f"""
            SELECT
                taxonomy_system,
                taxonomy_version,
                industry_code,
                industry_name,
                industry_level,
                parent_code,
                sw_index_code,
                aliases_json,
                source_classification,
                source,
                source_mode,
                is_active,
                created_at,
                updated_at
            FROM industry_taxonomy
            {where_sql}
            ORDER BY industry_level ASC, industry_code ASC
        """
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend((int(limit), max(int(offset), 0)))

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(sql, params).fetchall()

        records: list[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["is_active"] = bool(item.get("is_active"))
            aliases_json = item.pop("aliases_json", None)
            item["aliases"] = self.storage._deserialize_json(aliases_json) or {}
            records.append(item)
        return records

    def count_industry_taxonomy_records(
        self, *, taxonomy_system: str, taxonomy_version: Optional[str] = None,
        industry_level: Optional[int] = None, parent_code: Optional[str] = None,
        industry_code: Optional[str] = None, sw_index_code: Optional[str] = None, active_only: bool = True
    ) -> int:
        """Count persisted taxonomy nodes with optional filters."""
        where_sql, params = self._industry_taxonomy_filter_sql(
            taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level,
            parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code,
            active_only=active_only,
        )
        sql = f"""
            SELECT COUNT(*)
            FROM industry_taxonomy
            {where_sql}
        """
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            count = conn.execute(sql, params).fetchone()[0]
        return int(count or 0)

    def _industry_taxonomy_filter_sql(
        self, *, taxonomy_system: str, taxonomy_version: Optional[str] = None,
        industry_level: Optional[int] = None, parent_code: Optional[str] = None,
        industry_code: Optional[str] = None, sw_index_code: Optional[str] = None, active_only: bool = True
    ) -> tuple[str, list[Any]]:
        """Build a WHERE clause for industry taxonomy queries."""
        conditions = ["taxonomy_system = ?", "taxonomy_version = ?"]
        params: list[Any] = [taxonomy_system, taxonomy_version or ""]
        if industry_level is not None:
            conditions.append("industry_level = ?")
            params.append(int(industry_level))
        if parent_code is not None:
            conditions.append("parent_code = ?")
            params.append(parent_code)
        if industry_code:
            conditions.append("industry_code = ?")
            params.append(industry_code)
        if sw_index_code:
            conditions.append("sw_index_code = ?")
            params.append(sw_index_code)
        if active_only:
            conditions.append("is_active = 1")
        return "WHERE " + " AND ".join(conditions), params
