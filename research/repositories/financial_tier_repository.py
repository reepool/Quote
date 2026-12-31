"""Narrow repository for financial hot/cold tier maintenance and coverage readiness."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Dict, List, Optional


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _deserialize_json(value: Optional[str]) -> Optional[Dict[str, Any]]:
    if not value:
        return None
    return json.loads(value)


class FinancialTierRepository:
    """Financial hot/history tier maintenance, gap detection, and rollout readiness checks."""

    def __init__(self, storage: Any):
        self._storage = storage

    def summarize_financial_period_coverage(
        self,
        *,
        expected_periods: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        include_history: bool = True,
    ) -> Dict[str, Any]:
        """Summarize core-fact period coverage for readiness and rollout checks."""
        tables = ["financial_core_facts_hot"]
        if include_history:
            tables.append("financial_core_facts_history")
        select_sql = " UNION ALL ".join(
            f"SELECT instrument_id, report_period FROM {table_name}"
            for table_name in tables
        )

        filters: List[str] = []
        params: List[Any] = []
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            filters.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        where_clause = "" if not filters else "WHERE " + " AND ".join(filters)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT instrument_id, report_period
                    FROM ({select_sql})
                    {where_clause}
                    GROUP BY instrument_id, report_period
                    """,
                    params,
                ).fetchall()

        periods_by_instrument: Dict[str, set[str]] = {}
        for row in rows:
            periods_by_instrument.setdefault(row["instrument_id"], set()).add(
                row["report_period"]
            )

        missing: Dict[str, List[str]] = {}
        expected = expected_periods or []
        if expected:
            target_instruments = instrument_ids or sorted(periods_by_instrument)
            for target in target_instruments:
                present = periods_by_instrument.get(target, set())
                missing_periods = [period for period in expected if period not in present]
                if missing_periods:
                    missing[target] = missing_periods

        covered_period_rows = sum(len(periods) for periods in periods_by_instrument.values())
        expected_rows = len(expected) * len(instrument_ids or periods_by_instrument)
        return {
            "instrument_count": len(periods_by_instrument),
            "covered_period_rows": covered_period_rows,
            "expected_period_rows": expected_rows,
            "coverage_ratio": None
            if expected_rows == 0
            else covered_period_rows / expected_rows,
            "missing_periods": missing,
        }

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
        expected = sorted(set(expected_periods or []))
        instruments = sorted(set(instrument_ids or []))
        required_fields = [
            field
            for field in required_core_facts
            if field in self._financial_core_fact_fields()
        ]
        fallback_source_set = set(fallback_sources or ["akshare"])
        with self._storage.financial_database_scope():
            core_rows = self._fetch_financial_core_rows_for_gap_detection(
                expected_periods=expected,
                instrument_ids=instruments,
                include_history=include_history,
            )
            manifest_rows = self._fetch_financial_manifest_rows_for_gap_detection(
                expected_periods=expected,
                instrument_ids=instruments,
            )

            core_by_key: Dict[tuple[str, str], Dict[str, Any]] = {}
            source_distribution: Dict[str, int] = {}
            source_mode_distribution: Dict[str, int] = {}
            fallback_core_rows = 0
            semantic_warning_count = 0
            semantic_warnings: List[Dict[str, Any]] = []
            for row in core_rows:
                item = dict(row)
                key = (item["instrument_id"], item["report_period"])
                core_by_key[key] = item
                source = str(item.get("source") or "unknown")
                mode = str(item.get("source_mode") or "unknown")
                source_distribution[source] = source_distribution.get(source, 0) + 1
                source_mode_distribution[mode] = source_mode_distribution.get(mode, 0) + 1
                if source in fallback_source_set:
                    fallback_core_rows += 1
                lineage = _deserialize_json(item.get("lineage_json")) or {}
                for warning in lineage.get("core_fact_warnings") or []:
                    semantic_warning_count += 1
                    if len(semantic_warnings) < detail_limit:
                        semantic_warnings.append(
                            {
                                "instrument_id": item.get("instrument_id"),
                                "report_period": item.get("report_period"),
                                "source": source,
                                "source_mode": mode,
                                **warning,
                            }
                        )

            source_file_keys: set[tuple[str, str]] = set()
            parser_version_distribution: Dict[str, int] = {}
            manifest_status_counts: Dict[str, int] = {}
            for row in manifest_rows:
                instrument_id = row["instrument_id"]
                report_period = row["report_period"]
                status = str(row["status"] or "unknown")
                if instrument_id and report_period and status == "parsed":
                    source_file_keys.add((instrument_id, report_period))
                parser_version = str(row["parser_version"] or "unknown")
                parser_version_distribution[parser_version] = (
                    parser_version_distribution.get(parser_version, 0) + 1
                )
                manifest_status_counts[status] = manifest_status_counts.get(status, 0) + 1

            missing_periods: Dict[str, List[str]] = {}
            missing_instruments: List[str] = []
            missing_source_files: List[Dict[str, str]] = []
            missing_core_facts: List[Dict[str, Any]] = []
            field_present_counts = {field: 0 for field in required_fields}
            present_core_cells = 0
            expected_keys = [
                (instrument_id, period)
                for instrument_id in instruments
                for period in expected
            ]

            for instrument_id in instruments:
                has_any_core = any((instrument_id, period) in core_by_key for period in expected)
                if expected and not has_any_core:
                    missing_instruments.append(instrument_id)
                for period in expected:
                    key = (instrument_id, period)
                    row = core_by_key.get(key)
                    if row is None:
                        missing_periods.setdefault(instrument_id, []).append(period)
                        self._append_limited(
                            missing_core_facts,
                            {
                                "instrument_id": instrument_id,
                                "report_period": period,
                                "missing_fields": list(required_fields),
                            },
                            detail_limit,
                        )
                    else:
                        missing_fields = []
                        for field in required_fields:
                            if row.get(field) is None:
                                missing_fields.append(field)
                            else:
                                field_present_counts[field] += 1
                                present_core_cells += 1
                        if missing_fields:
                            self._append_limited(
                                missing_core_facts,
                                {
                                    "instrument_id": instrument_id,
                                    "report_period": period,
                                    "missing_fields": missing_fields,
                                },
                                detail_limit,
                            )
                    if key not in source_file_keys:
                        self._append_limited(
                            missing_source_files,
                            {"instrument_id": instrument_id, "report_period": period},
                            detail_limit,
                        )

            covered_period_rows = sum(1 for key in expected_keys if key in core_by_key)
            expected_period_rows = len(expected_keys)
            expected_core_cells = expected_period_rows * len(required_fields)
            missing_period_row_count = expected_period_rows - covered_period_rows
            missing_source_file_count = sum(
                1 for key in expected_keys if key not in source_file_keys
            )
            missing_core_fact_count = expected_core_cells - present_core_cells
            parser_failure_count = sum(
                count
                for status, count in manifest_status_counts.items()
                if status in {"failed", "parse_failed"}
            )
            manifest_count = len(manifest_rows)
            core_row_count = len(core_rows)

            tier_coverage = self.summarize_financial_tier_coverage(
                instrument_ids=instruments or None,
            )

        return {
            "target_instrument_count": len(instruments),
            "expected_periods": expected,
            "expected_period_rows": expected_period_rows,
            "required_core_facts": required_fields,
            "period_coverage": {
                "covered_period_rows": covered_period_rows,
                "missing_period_row_count": missing_period_row_count,
                "coverage_ratio": None
                if expected_period_rows == 0
                else covered_period_rows / expected_period_rows,
                "missing_periods": {
                    key: value[:detail_limit]
                    for key, value in list(missing_periods.items())[:detail_limit]
                },
            },
            "missing_instruments": missing_instruments[:detail_limit],
            "source_files": {
                "manifest_count": manifest_count,
                "missing_source_file_count": missing_source_file_count,
                "missing_source_files": missing_source_files,
                "status_counts": manifest_status_counts,
                "parser_version_distribution": parser_version_distribution,
                "parser_failure_count": parser_failure_count,
                "parser_failure_ratio": None
                if manifest_count == 0
                else parser_failure_count / manifest_count,
            },
            "core_facts": {
                "core_row_count": core_row_count,
                "expected_core_fact_cells": expected_core_cells,
                "present_core_fact_cells": present_core_cells,
                "missing_core_fact_count": missing_core_fact_count,
                "semantic_warning_count": semantic_warning_count,
                "semantic_warnings": semantic_warnings,
                "coverage_ratio": None
                if expected_core_cells == 0
                else present_core_cells / expected_core_cells,
                "missing_core_facts": missing_core_facts,
                "field_present_counts": field_present_counts,
            },
            "source_distribution": source_distribution,
            "source_mode_distribution": source_mode_distribution,
            "fallback_sources": sorted(fallback_source_set),
            "fallback_core_rows": fallback_core_rows,
            "fallback_share": None
            if core_row_count == 0
            else fallback_core_rows / core_row_count,
            "tier_coverage": tier_coverage,
        }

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
        research_config = getattr(self._storage, "research_config", None)
        modules = getattr(research_config, "modules", None) or {}
        readiness_cfg = readiness_config or modules.get(
            "financial_statements",
            {},
        ).get("readiness", {})
        gaps = self.detect_financial_coverage_gaps(
            expected_periods=expected_periods,
            instrument_ids=instrument_ids,
            required_core_facts=required_core_facts,
            include_history=include_history,
            fallback_sources=fallback_sources,
        )
        blockers: List[str] = []
        if not instrument_ids:
            blockers.append("no_target_instruments")
        if not expected_periods:
            blockers.append("no_expected_report_periods")
        if gaps["period_coverage"]["missing_period_row_count"]:
            blockers.append("missing_required_report_periods")
        if gaps["source_files"]["missing_source_file_count"]:
            blockers.append("missing_source_files")
        if gaps["core_facts"]["missing_core_fact_count"]:
            blockers.append("missing_core_facts")
        if (
            bool(readiness_cfg.get("block_on_core_fact_semantic_warnings", True))
            and gaps["core_facts"].get("semantic_warning_count")
        ):
            blockers.append("core_fact_semantic_warnings")

        min_period_coverage = float(
            readiness_cfg.get("min_period_coverage_ratio", 0.95)
        )
        period_coverage = gaps["period_coverage"]["coverage_ratio"]
        if period_coverage is not None and period_coverage < min_period_coverage:
            blockers.append("period_coverage_below_threshold")

        min_core_coverage = float(
            readiness_cfg.get("min_core_fact_coverage_ratio", 0.95)
        )
        core_coverage = gaps["core_facts"]["coverage_ratio"]
        if core_coverage is not None and core_coverage < min_core_coverage:
            blockers.append("core_fact_coverage_below_threshold")

        max_fallback_share = float(readiness_cfg.get("max_fallback_share", 0.5))
        fallback_share = gaps["fallback_share"]
        if fallback_share is not None and fallback_share > max_fallback_share:
            blockers.append("fallback_share_above_threshold")

        max_parser_failure_ratio = float(
            readiness_cfg.get("max_parser_failure_ratio", 0.05)
        )
        parser_failure_ratio = gaps["source_files"]["parser_failure_ratio"]
        if (
            parser_failure_ratio is not None
            and parser_failure_ratio > max_parser_failure_ratio
        ):
            blockers.append("parser_failure_ratio_above_threshold")

        tier_coverage = gaps["tier_coverage"]
        duplicate_conflicts = tier_coverage.get("duplicate_tier_conflicts", {})
        if any(int(value) > 0 for value in duplicate_conflicts.values()):
            blockers.append("duplicate_tier_conflicts")
        if int(tier_coverage.get("stale_hot_rows", 0)) > 0:
            blockers.append("stale_hot_rows")

        return {
            "status": "ready" if not blockers else "not_ready",
            "ready_for_rollout": not blockers,
            "blockers": blockers,
            "thresholds": {
                "min_period_coverage_ratio": min_period_coverage,
                "min_core_fact_coverage_ratio": min_core_coverage,
                "max_fallback_share": max_fallback_share,
                "max_parser_failure_ratio": max_parser_failure_ratio,
                "block_on_core_fact_semantic_warnings": bool(
                    readiness_cfg.get("block_on_core_fact_semantic_warnings", True)
                ),
            },
            "gaps": gaps,
        }

    def summarize_financial_tier_coverage(
        self,
        *,
        instrument_ids: Optional[List[str]] = None,
        hot_quarter_window: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Summarize hot/history tier coverage without moving data."""
        window = hot_quarter_window or self._financial_hot_quarter_window()
        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                coverage = {
                    table_name: self._count_financial_tier_table(
                        conn,
                        table_name,
                        instrument_ids=instrument_ids,
                    )
                    for table_name in (
                        "financial_core_facts_hot",
                        "financial_core_facts_history",
                        "financial_numeric_facts_hot",
                        "financial_numeric_facts_history",
                        "financial_indicator_snapshots_hot",
                        "financial_indicator_snapshots_history",
                    )
                }
                duplicate_conflicts = self._count_duplicate_tier_conflicts(conn)
                instruments = self._financial_tier_instruments(conn, instrument_id=None)
                if instrument_ids:
                    instruments = [
                        instrument_id
                        for instrument_id in instruments
                        if instrument_id in set(instrument_ids)
                    ]
                stale_hot_rows = 0
                for instrument_id in instruments:
                    periods = [
                        row["report_period"]
                        for row in conn.execute(
                            """
                            SELECT DISTINCT report_period
                            FROM financial_core_facts_hot
                            WHERE instrument_id = ?
                            ORDER BY report_period DESC
                            """,
                            (instrument_id,),
                        ).fetchall()
                    ]
                    stale_hot_rows += self._count_stale_hot_rows(
                        conn,
                        instrument_id,
                        set(periods[:window]),
                    )

        return {
            "hot_quarter_window": window,
            "tables": coverage,
            "duplicate_tier_conflicts": duplicate_conflicts,
            "stale_hot_rows": stale_hot_rows,
        }

    def maintain_financial_hot_cold_tiers(
        self,
        *,
        instrument_id: Optional[str] = None,
        hot_quarter_window: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Move financial rows outside the configured hot window into history."""
        window = hot_quarter_window or self._financial_hot_quarter_window()
        if window < 1:
            raise ValueError("hot_quarter_window must be positive")

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                instruments = self._financial_tier_instruments(
                    conn,
                    instrument_id=instrument_id,
                )
                moved_core = 0
                moved_numeric = 0
                moved_indicators = 0
                stale_hot_rows = 0

                for target in instruments:
                    periods = [
                        row["report_period"]
                        for row in conn.execute(
                            """
                            SELECT DISTINCT report_period
                            FROM financial_core_facts_hot
                            WHERE instrument_id = ?
                            ORDER BY report_period DESC
                            """,
                            (target,),
                        ).fetchall()
                    ]
                    keep_periods = set(periods[:window])
                    stale_periods = [period for period in periods if period not in keep_periods]
                    for period in stale_periods:
                        moved_core += self._move_tier_rows(
                            conn,
                            "financial_core_facts_hot",
                            "financial_core_facts_history",
                            "instrument_id = ? AND report_period = ?",
                            (target, period),
                        )
                        moved_numeric += self._move_tier_rows(
                            conn,
                            "financial_numeric_facts_hot",
                            "financial_numeric_facts_history",
                            "instrument_id = ? AND report_period = ?",
                            (target, period),
                        )
                        moved_indicators += self._move_tier_rows(
                            conn,
                            "financial_indicator_snapshots_hot",
                            "financial_indicator_snapshots_history",
                            "instrument_id = ? AND report_period = ?",
                            (target, period),
                        )

                    stale_hot_rows += self._count_stale_hot_rows(
                        conn,
                        target,
                        keep_periods,
                    )

                duplicate_conflicts = self._count_duplicate_tier_conflicts(conn)
                conn.commit()

        return {
            "hot_quarter_window": window,
            "instrument_count": len(instruments),
            "moved_rows": {
                "core_facts": moved_core,
                "numeric_facts": moved_numeric,
                "indicators": moved_indicators,
            },
            "stale_hot_rows": stale_hot_rows,
            "duplicate_tier_conflicts": duplicate_conflicts,
        }

    @staticmethod
    def _financial_core_fact_fields() -> set[str]:
        return {
            "revenue",
            "gross_profit",
            "operating_profit",
            "pre_tax_profit",
            "net_income",
            "operating_cf",
            "total_cf",
            "total_assets",
            "total_liabilities",
            "equity",
            "equity_total",
            "minority_equity",
            "current_assets",
            "current_liabilities",
            "inventory",
            "receivables",
            "fixed_assets",
            "intangible_assets",
            "shares_outstanding",
        }

    @staticmethod
    def _append_limited(items: List[Any], item: Any, limit: int) -> None:
        if len(items) < limit:
            items.append(item)

    def _fetch_financial_core_rows_for_gap_detection(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
        include_history: bool,
    ) -> List[sqlite3.Row]:
        tables = ["financial_core_facts_hot"]
        if include_history:
            tables.append("financial_core_facts_history")
        select_sql = " UNION ALL ".join(f"SELECT * FROM {table}" for table in tables)
        filters: List[str] = []
        params: List[Any] = []
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            filters.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        if expected_periods:
            placeholders = ",".join("?" for _ in expected_periods)
            filters.append(f"report_period IN ({placeholders})")
            params.extend(expected_periods)
        where_clause = "" if not filters else "WHERE " + " AND ".join(filters)

        with self._storage.get_connection() as conn:
            _apply_pragmas(conn)
            return conn.execute(
                f"""
                SELECT *
                FROM ({select_sql})
                {where_clause}
                ORDER BY report_period DESC, updated_at DESC
                """,
                params,
            ).fetchall()

    def _fetch_financial_manifest_rows_for_gap_detection(
        self,
        *,
        expected_periods: List[str],
        instrument_ids: List[str],
    ) -> List[sqlite3.Row]:
        filters: List[str] = []
        params: List[Any] = []
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            filters.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        if expected_periods:
            placeholders = ",".join("?" for _ in expected_periods)
            filters.append(f"report_period IN ({placeholders})")
            params.extend(expected_periods)
        where_clause = "" if not filters else "WHERE " + " AND ".join(filters)

        with self._storage.get_connection() as conn:
            _apply_pragmas(conn)
            return conn.execute(
                f"""
                SELECT instrument_id, report_period, source, source_mode,
                       parser_version, status
                FROM financial_source_files
                {where_clause}
                ORDER BY report_period DESC, updated_at DESC
                """,
                params,
            ).fetchall()

    @classmethod
    def _count_financial_tier_table(
        cls,
        conn: sqlite3.Connection,
        table_name: str,
        *,
        instrument_ids: Optional[List[str]] = None,
    ) -> Dict[str, int]:
        cls._assert_financial_table_name(
            table_name,
            {
                "financial_core_facts_hot",
                "financial_core_facts_history",
                "financial_numeric_facts_hot",
                "financial_numeric_facts_history",
                "financial_indicator_snapshots_hot",
                "financial_indicator_snapshots_history",
            },
        )
        filters: List[str] = []
        params: List[Any] = []
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            filters.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        where_clause = "" if not filters else "WHERE " + " AND ".join(filters)
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS row_count,
                   COUNT(DISTINCT instrument_id) AS instrument_count,
                   COUNT(DISTINCT report_period) AS report_period_count
            FROM {table_name}
            {where_clause}
            """,
            params,
        ).fetchone()
        return {
            "row_count": int(row["row_count"]),
            "instrument_count": int(row["instrument_count"]),
            "report_period_count": int(row["report_period_count"]),
        }

    @staticmethod
    def _assert_financial_table_name(table_name: str, allowed: set[str]) -> None:
        if table_name not in allowed:
            raise ValueError(f"unsupported financial storage table: {table_name}")

    def _financial_hot_quarter_window(self) -> int:
        research_config = getattr(self._storage, "research_config", None)
        modules = getattr(research_config, "modules", None) or {}
        module_cfg = modules.get("financial_statements", {})
        storage_cfg = module_cfg.get("storage", {}) if isinstance(module_cfg, dict) else {}
        return int(storage_cfg.get("hot_quarter_window", 12))

    @staticmethod
    def _financial_tier_instruments(
        conn: sqlite3.Connection,
        *,
        instrument_id: Optional[str],
    ) -> List[str]:
        if instrument_id:
            return [instrument_id]
        rows = conn.execute(
            """
            SELECT instrument_id FROM financial_core_facts_hot
            UNION
            SELECT instrument_id FROM financial_core_facts_history
            UNION
            SELECT instrument_id FROM financial_facts
            ORDER BY instrument_id
            """
        ).fetchall()
        return [row["instrument_id"] for row in rows]

    @classmethod
    def _move_tier_rows(
        cls,
        conn: sqlite3.Connection,
        source_table: str,
        target_table: str,
        where_clause: str,
        params: tuple[Any, ...],
    ) -> int:
        allowed = {
            "financial_core_facts_hot",
            "financial_core_facts_history",
            "financial_numeric_facts_hot",
            "financial_numeric_facts_history",
            "financial_indicator_snapshots_hot",
            "financial_indicator_snapshots_history",
        }
        cls._assert_financial_table_name(source_table, allowed)
        cls._assert_financial_table_name(target_table, allowed)
        rows_to_move = conn.execute(
            f"SELECT COUNT(*) AS count FROM {source_table} WHERE {where_clause}",
            params,
        ).fetchone()["count"]
        if rows_to_move == 0:
            return 0
        conn.execute(
            f"""
            INSERT OR REPLACE INTO {target_table}
            SELECT *
            FROM {source_table}
            WHERE {where_clause}
            """,
            params,
        )
        conn.execute(f"DELETE FROM {source_table} WHERE {where_clause}", params)
        return int(rows_to_move)

    @staticmethod
    def _count_stale_hot_rows(
        conn: sqlite3.Connection,
        instrument_id: str,
        keep_periods: set[str],
    ) -> int:
        if not keep_periods:
            return int(
                conn.execute(
                    """
                    SELECT COUNT(*) AS count
                    FROM financial_core_facts_hot
                    WHERE instrument_id = ?
                    """,
                    (instrument_id,),
                ).fetchone()["count"]
            )
        placeholders = ",".join("?" for _ in keep_periods)
        params: List[Any] = [instrument_id]
        params.extend(sorted(keep_periods))
        return int(
            conn.execute(
                f"""
                SELECT COUNT(*) AS count
                FROM financial_core_facts_hot
                WHERE instrument_id = ? AND report_period NOT IN ({placeholders})
                """,
                params,
            ).fetchone()["count"]
        )

    @staticmethod
    def _count_duplicate_tier_conflicts(conn: sqlite3.Connection) -> Dict[str, int]:
        core = conn.execute(
            """
            SELECT COUNT(*) AS count
            FROM financial_core_facts_hot h
            INNER JOIN financial_core_facts_history c
                ON h.instrument_id = c.instrument_id
               AND h.report_period = c.report_period
            """
        ).fetchone()["count"]
        numeric = conn.execute(
            """
            SELECT COUNT(*) AS count
            FROM financial_numeric_facts_hot h
            INNER JOIN financial_numeric_facts_history c
                ON h.source_file_id = c.source_file_id
               AND h.fact_name = c.fact_name
               AND h.context_id = c.context_id
               AND h.unit = c.unit
               AND h.dimensions_hash = c.dimensions_hash
            """
        ).fetchone()["count"]
        indicators = conn.execute(
            """
            SELECT COUNT(*) AS count
            FROM financial_indicator_snapshots_hot h
            INNER JOIN financial_indicator_snapshots_history c
                ON h.instrument_id = c.instrument_id
               AND h.report_period = c.report_period
            """
        ).fetchone()["count"]
        return {
            "core_facts": int(core),
            "numeric_facts": int(numeric),
            "indicators": int(indicators),
        }
