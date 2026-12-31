"""Narrow write repository for financial domain SQLite tables."""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from dataclasses import asdict
from typing import Any, Dict, List, Optional

from research.change_watermarks import append_change_record
from research.financial_source_field_mapping import FinancialSourceFieldMapping
from research.providers.base import (
    FinancialFactsSnapshot,
    FinancialIndicatorSnapshot,
    FinancialNumericFactSnapshot,
    FinancialSourceFileManifest,
    FinancialStatementBundle,
    FinancialStatementRawSnapshot,
    FinancialSummarySnapshot,
)
from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _deserialize_json(value: Optional[str]) -> Optional[Dict[str, Any]]:
    if not value:
        return None
    return json.loads(value)


def _json_text(value: Dict[str, Any]) -> str:
    return json.dumps(value or {}, ensure_ascii=False, sort_keys=True)


def _semantic_hash(value: Dict[str, Any]) -> str:
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _assert_financial_table_name(table_name: str, allowed: set[str]) -> None:
    if table_name not in allowed:
        raise ValueError(f"unsupported financial storage table: {table_name}")


_INDICATOR_UPSERT_SQL_TEMPLATE = """
    INSERT INTO {table_name} (
        instrument_id, symbol, exchange, report_period, publish_date,
        fiscal_year, fiscal_quarter, currency, schema_version,
        gross_margin, operating_margin, net_margin, roe, roa,
        current_ratio, quick_ratio, asset_liability_ratio,
        revenue_per_share, operating_cf_to_revenue, operating_cf_to_net_income,
        book_value_per_share, source, source_mode, data_as_of,
        indicators_json, ingestion_run_id, created_at, updated_at
    ) VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
    )
    ON CONFLICT(instrument_id, report_period)
    DO UPDATE SET
        symbol = excluded.symbol,
        exchange = excluded.exchange,
        publish_date = excluded.publish_date,
        fiscal_year = excluded.fiscal_year,
        fiscal_quarter = excluded.fiscal_quarter,
        currency = excluded.currency,
        schema_version = excluded.schema_version,
        gross_margin = excluded.gross_margin,
        operating_margin = excluded.operating_margin,
        net_margin = excluded.net_margin,
        roe = excluded.roe,
        roa = excluded.roa,
        current_ratio = excluded.current_ratio,
        quick_ratio = excluded.quick_ratio,
        asset_liability_ratio = excluded.asset_liability_ratio,
        revenue_per_share = excluded.revenue_per_share,
        operating_cf_to_revenue = excluded.operating_cf_to_revenue,
        operating_cf_to_net_income = excluded.operating_cf_to_net_income,
        book_value_per_share = excluded.book_value_per_share,
        source = excluded.source,
        source_mode = excluded.source_mode,
        data_as_of = excluded.data_as_of,
        indicators_json = excluded.indicators_json,
        ingestion_run_id = excluded.ingestion_run_id,
        updated_at = excluded.updated_at
"""


class FinancialWriteRepository:
    """Narrow write repository for financial summaries, statements, manifests, facts, and indicators.

    Accepts a ``ResearchStorageManager`` or any lightweight host exposing
    ``get_connection()``, ``financial_database_scope()``, and ``coordinated_writes()``.
    """

    def __init__(self, storage: Any):
        self._storage = storage

    def upsert_financial_summary(
        self,
        snapshot: FinancialSummarySnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert one normalized financial summary snapshot."""
        now = get_shanghai_time().isoformat()
        summary_json = json.dumps(snapshot.summary_json, ensure_ascii=False, sort_keys=True)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                conn.execute(
                    """
                    INSERT INTO financial_summaries (
                        instrument_id, symbol, exchange, report_date, pub_date,
                        fiscal_year, fiscal_quarter, currency, schema_version,
                        roe, gross_margin, net_margin, current_ratio, quick_ratio,
                        liability_to_asset, yoy_asset, yoy_equity, yoy_net_profit,
                        cfo_to_revenue, cfo_to_net_profit, asset_turnover, eps,
                        source, source_mode, data_as_of, summary_json,
                        ingestion_run_id, created_at, updated_at
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                    )
                    ON CONFLICT(instrument_id)
                    DO UPDATE SET
                        symbol = excluded.symbol, exchange = excluded.exchange,
                        report_date = excluded.report_date, pub_date = excluded.pub_date,
                        fiscal_year = excluded.fiscal_year, fiscal_quarter = excluded.fiscal_quarter,
                        currency = excluded.currency, schema_version = excluded.schema_version,
                        roe = excluded.roe, gross_margin = excluded.gross_margin,
                        net_margin = excluded.net_margin, current_ratio = excluded.current_ratio,
                        quick_ratio = excluded.quick_ratio, liability_to_asset = excluded.liability_to_asset,
                        yoy_asset = excluded.yoy_asset, yoy_equity = excluded.yoy_equity,
                        yoy_net_profit = excluded.yoy_net_profit, cfo_to_revenue = excluded.cfo_to_revenue,
                        cfo_to_net_profit = excluded.cfo_to_net_profit, asset_turnover = excluded.asset_turnover,
                        eps = excluded.eps, source = excluded.source, source_mode = excluded.source_mode,
                        data_as_of = excluded.data_as_of, summary_json = excluded.summary_json,
                        ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
                    """,
                    (
                        snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                        snapshot.report_date, snapshot.pub_date, snapshot.fiscal_year,
                        snapshot.fiscal_quarter, snapshot.currency, snapshot.schema_version,
                        snapshot.roe, snapshot.gross_margin, snapshot.net_margin,
                        snapshot.current_ratio, snapshot.quick_ratio, snapshot.liability_to_asset,
                        snapshot.yoy_asset, snapshot.yoy_equity, snapshot.yoy_net_profit,
                        snapshot.cfo_to_revenue, snapshot.cfo_to_net_profit,
                        snapshot.asset_turnover, snapshot.eps, snapshot.source,
                        snapshot.source_mode, now, summary_json, ingestion_run_id, now, now,
                    ),
                )
                conn.commit()

    def upsert_financial_statement_bundle(
        self,
        bundle: FinancialStatementBundle,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert one latest financial statement bundle."""
        for raw_statement in bundle.raw_statements:
            self.upsert_financial_statement_raw(
                raw_statement,
                ingestion_run_id=ingestion_run_id,
            )

        if bundle.facts is not None:
            self.upsert_financial_facts(
                bundle.facts,
                ingestion_run_id=ingestion_run_id,
            )

        if bundle.indicators is not None:
            self.upsert_financial_indicator_snapshot(
                bundle.indicators,
                ingestion_run_id=ingestion_run_id,
            )

    def upsert_financial_statement_raw(
        self,
        snapshot: FinancialStatementRawSnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert one raw financial statement row."""
        now = get_shanghai_time().isoformat()
        statement_json = json.dumps(snapshot.statement_json, ensure_ascii=False, sort_keys=True)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                conn.execute(
                    """
                    INSERT INTO financial_statements_raw (
                        instrument_id, symbol, exchange, statement_type, report_period,
                        publish_date, fiscal_year, fiscal_quarter, currency, schema_version,
                        source, source_mode, data_as_of, statement_json,
                        ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(instrument_id, statement_type, report_period)
                    DO UPDATE SET
                        symbol = excluded.symbol, exchange = excluded.exchange,
                        publish_date = excluded.publish_date, fiscal_year = excluded.fiscal_year,
                        fiscal_quarter = excluded.fiscal_quarter, currency = excluded.currency,
                        schema_version = excluded.schema_version, source = excluded.source,
                        source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                        statement_json = excluded.statement_json,
                        ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
                    """,
                    (
                        snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                        snapshot.statement_type, snapshot.report_period, snapshot.publish_date,
                        snapshot.fiscal_year, snapshot.fiscal_quarter, snapshot.currency,
                        snapshot.schema_version, snapshot.source, snapshot.source_mode,
                        now, statement_json, ingestion_run_id, now, now,
                    ),
                )
                conn.commit()

    def upsert_financial_source_file_manifest(
        self,
        manifest: FinancialSourceFileManifest,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> str:
        """Upsert one financial source-file manifest and return its stable id."""
        now = get_shanghai_time().isoformat()
        source_file_id = manifest.source_file_id or self._build_financial_source_file_id(
            manifest
        )
        parser_diagnostics_json = json.dumps(
            manifest.parser_diagnostics, ensure_ascii=False, sort_keys=True
        )
        metadata_json = json.dumps(manifest.metadata_json, ensure_ascii=False, sort_keys=True)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                conn.execute(
                    """
                    INSERT INTO financial_source_files (
                        source_file_id, instrument_id, symbol, exchange, report_period,
                        report_type, filing_id, source_url, archive_path, content_hash,
                        content_length, published_at, downloaded_at, parser_version,
                        parser_diagnostics_json, schema_version, source, source_mode,
                        source_tier, status, supersedes_source_file_id, metadata_json,
                        ingestion_run_id, created_at, updated_at
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                    )
                    ON CONFLICT(source_file_id)
                    DO UPDATE SET
                        instrument_id = excluded.instrument_id, symbol = excluded.symbol,
                        exchange = excluded.exchange, report_period = excluded.report_period,
                        report_type = excluded.report_type, filing_id = excluded.filing_id,
                        source_url = excluded.source_url, archive_path = excluded.archive_path,
                        content_hash = excluded.content_hash, content_length = excluded.content_length,
                        published_at = excluded.published_at, downloaded_at = excluded.downloaded_at,
                        parser_version = excluded.parser_version,
                        parser_diagnostics_json = excluded.parser_diagnostics_json,
                        schema_version = excluded.schema_version, source = excluded.source,
                        source_mode = excluded.source_mode, source_tier = excluded.source_tier,
                        status = excluded.status,
                        supersedes_source_file_id = excluded.supersedes_source_file_id,
                        metadata_json = excluded.metadata_json,
                        ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
                    """,
                    (
                        source_file_id, manifest.instrument_id, manifest.symbol,
                        manifest.exchange, manifest.report_period, manifest.report_type,
                        manifest.filing_id, manifest.source_url, manifest.archive_path,
                        manifest.content_hash, manifest.content_length, manifest.published_at,
                        manifest.downloaded_at, manifest.parser_version,
                        parser_diagnostics_json, manifest.schema_version, manifest.source,
                        manifest.source_mode, manifest.source_tier, manifest.status,
                        manifest.supersedes_source_file_id, metadata_json,
                        ingestion_run_id, now, now,
                    ),
                )
                conn.commit()
        return source_file_id

    def upsert_financial_source_field_mappings(
        self,
        mappings: List[FinancialSourceFieldMapping],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> int:
        """Persist versioned source-field mapping decisions as long-form rows."""
        if not mappings:
            return 0
        now = get_shanghai_time().isoformat()
        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                for mapping in mappings:
                    mapping_json = json.dumps(
                        mapping.to_dict(), ensure_ascii=False, sort_keys=True
                    )
                    conn.execute(
                        """
                        INSERT INTO financial_source_field_mappings (
                            mapping_version, profile, canonical_fact, statement_family,
                            sina_field, ths_metric, relationship, source_unit,
                            canonical_unit, unit_multiplier, value_type, approved_for_core,
                            semantic, rejection_reason, mapping_json,
                            ingestion_run_id, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(mapping_version, profile, canonical_fact, sina_field, ths_metric)
                        DO UPDATE SET
                            statement_family = excluded.statement_family,
                            relationship = excluded.relationship,
                            source_unit = excluded.source_unit,
                            canonical_unit = excluded.canonical_unit,
                            unit_multiplier = excluded.unit_multiplier,
                            value_type = excluded.value_type,
                            approved_for_core = excluded.approved_for_core,
                            semantic = excluded.semantic,
                            rejection_reason = excluded.rejection_reason,
                            mapping_json = excluded.mapping_json,
                            ingestion_run_id = excluded.ingestion_run_id,
                            updated_at = excluded.updated_at
                        """,
                        (
                            mapping.mapping_version, mapping.profile, mapping.canonical_fact,
                            mapping.statement_family, mapping.sina_field, mapping.ths_metric,
                            mapping.relationship, mapping.source_unit, mapping.canonical_unit,
                            mapping.unit_multiplier, mapping.value_type,
                            1 if mapping.approved_for_core else 0, mapping.semantic,
                            mapping.rejection_reason, mapping_json, ingestion_run_id, now, now,
                        ),
                    )
                conn.commit()
        return len(mappings)

    def upsert_financial_mapping_audit_result(
        self,
        audit_result: Dict[str, Any],
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> str:
        """Persist one bounded mapping audit result as JSON plus queryable summary."""
        now = get_shanghai_time().isoformat()
        mapping_version = str(audit_result.get("mapping_version") or "")
        profile = str(audit_result.get("profile") or "")
        instrument_id = audit_result.get("instrument_id")
        report_period = audit_result.get("report_period")
        status = str(audit_result.get("status") or "unknown")
        summary = audit_result.get("summary") or {}
        audit_json = json.dumps(audit_result, ensure_ascii=False, sort_keys=True)
        summary_json = json.dumps(summary, ensure_ascii=False, sort_keys=True)
        audit_hash = hashlib.sha256(audit_json.encode("utf-8")).hexdigest()
        audit_id = str(audit_result.get("audit_id") or f"{mapping_version}:{profile}:{audit_hash}")

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                conn.execute(
                    """
                    INSERT INTO financial_source_mapping_audits (
                        audit_id, mapping_version, profile, instrument_id, report_period,
                        status, summary_json, audit_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(audit_id)
                    DO UPDATE SET
                        mapping_version = excluded.mapping_version,
                        profile = excluded.profile,
                        instrument_id = excluded.instrument_id,
                        report_period = excluded.report_period,
                        status = excluded.status,
                        summary_json = excluded.summary_json,
                        audit_json = excluded.audit_json,
                        ingestion_run_id = excluded.ingestion_run_id,
                        updated_at = excluded.updated_at
                    """,
                    (
                        audit_id, mapping_version, profile, instrument_id, report_period,
                        status, summary_json, audit_json, ingestion_run_id, now, now,
                    ),
                )
                conn.commit()
        return audit_id

    def upsert_financial_numeric_facts(
        self,
        facts: List[FinancialNumericFactSnapshot],
        *,
        ingestion_run_id: Optional[int] = None,
        tier: str = "hot",
    ) -> int:
        """Upsert long-form numeric facts into the canonical and tier tables."""
        if not facts:
            return 0
        if tier not in {"hot", "history"}:
            raise ValueError("financial numeric fact tier must be 'hot' or 'history'")

        now = get_shanghai_time().isoformat()
        tier_table = (
            "financial_numeric_facts_hot"
            if tier == "hot"
            else "financial_numeric_facts_history"
        )
        change_watermark_config = getattr(self._storage, "change_watermark_config", None)
        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                for fact in facts:
                    self._upsert_financial_numeric_fact_row(
                        conn,
                        fact,
                        table_name=tier_table,
                        ingestion_run_id=ingestion_run_id,
                        change_watermark_config=change_watermark_config,
                        now=now,
                    )
                conn.commit()
        return len(facts)

    def replace_financial_numeric_facts_for_source_file(
        self,
        source_file_id: str,
        facts: List[FinancialNumericFactSnapshot],
        *,
        ingestion_run_id: Optional[int] = None,
        tier: str = "hot",
        parser_version: Optional[str] = None,
        statement_family: Optional[str] = None,
    ) -> Dict[str, int]:
        """Replace parsed numeric facts for one source file in a physical tier table.

        This is intended for parser repair runs where newly rejected facts must
        remove stale rows that an earlier parser version wrote for the same
        source file.
        """
        if tier not in {"hot", "history"}:
            raise ValueError("financial numeric fact tier must be 'hot' or 'history'")
        table_name = (
            "financial_numeric_facts_hot"
            if tier == "hot"
            else "financial_numeric_facts_history"
        )
        now = get_shanghai_time().isoformat()
        filters = ["source_file_id = ?"]
        params: List[Any] = [source_file_id]
        if parser_version:
            filters.append("parser_version = ?")
            params.append(parser_version)
        if statement_family:
            filters.append("statement_family = ?")
            params.append(statement_family)
        change_watermark_config = getattr(self._storage, "change_watermark_config", None)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                existing_rows = conn.execute(
                    f"SELECT * FROM {table_name} WHERE {' AND '.join(filters)}",
                    params,
                ).fetchall()
                incoming_keys = {
                    (
                        fact.source_file_id,
                        fact.fact_name,
                        fact.context_id or "",
                        fact.unit or "",
                        self._financial_dimensions_hash(fact.dimensions_json),
                    )
                    for fact in facts
                }
                for fact in facts:
                    self._upsert_financial_numeric_fact_row(
                        conn,
                        fact,
                        table_name=table_name,
                        ingestion_run_id=ingestion_run_id,
                        change_watermark_config=change_watermark_config,
                        now=now,
                    )
                deleted = 0
                for row in existing_rows:
                    row_key = (
                        row["source_file_id"],
                        row["fact_name"],
                        row["context_id"],
                        row["unit"],
                        row["dimensions_hash"],
                    )
                    if row_key in incoming_keys:
                        continue
                    cursor = conn.execute(
                        f"""
                        DELETE FROM {table_name}
                        WHERE source_file_id = ? AND fact_name = ?
                          AND context_id = ? AND unit = ? AND dimensions_hash = ?
                        """,
                        row_key,
                    )
                    deleted += int(cursor.rowcount or 0)
                    old_hash = self._financial_numeric_fact_row_hash(row)
                    append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="financial",
                        dataset="financial_numeric_facts",
                        change_type="delete_marker",
                        business_key={
                            "source_file_id": row["source_file_id"],
                            "instrument_id": row["instrument_id"],
                            "report_period": row["report_period"],
                            "fact_name": row["fact_name"],
                            "canonical_fact_name": row["canonical_fact_name"],
                            "context_id": row["context_id"],
                            "unit": row["unit"],
                            "dimensions_hash": row["dimensions_hash"],
                        },
                        instrument_id=row["instrument_id"],
                        period=row["report_period"],
                        old_hash=old_hash,
                        row_version=int(row["row_version"] or 1) + 1,
                        source=row["source"],
                        source_mode=row["source_mode"],
                        source_profile=row["parser_version"],
                        ingestion_run_id=ingestion_run_id,
                        changed_at=now,
                    )
                conn.commit()
        return {"deleted": deleted, "inserted": len(facts)}

    @staticmethod
    def _warn_balance_identity_mismatch(snapshot: FinancialFactsSnapshot) -> None:
        """Warn when assets != liabilities + equity_total beyond tolerance.

        The identity must use equity_total (所有者权益合计), not the parent
        column `equity`, which excludes minority equity by design.
        """
        assets = snapshot.total_assets
        liabilities = snapshot.total_liabilities
        equity_total = snapshot.equity_total
        if assets is None or liabilities is None or equity_total is None:
            return
        if assets <= 0:
            return
        gap = abs(assets - (liabilities + equity_total))
        if gap > 0.01 * abs(assets):
            logger.warning(
                "[FinancialFacts] balance identity mismatch: "
                "instrument_id=%s report_period=%s assets=%.2f "
                "liabilities=%.2f equity_total=%.2f gap_ratio=%.4f",
                snapshot.instrument_id,
                snapshot.report_period,
                assets,
                liabilities,
                equity_total,
                gap / abs(assets),
            )

    def upsert_financial_facts(
        self,
        snapshot: FinancialFactsSnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
        return_stats: bool = False,
    ) -> Optional[Dict[str, int]]:
        """Upsert one normalized financial facts row."""
        self._warn_balance_identity_mismatch(snapshot)
        now = get_shanghai_time().isoformat()
        facts_json = json.dumps(snapshot.facts_json, ensure_ascii=False, sort_keys=True)
        semantic_payload = asdict(snapshot)
        semantic_payload["data_available_date"] = (
            snapshot.data_available_date or snapshot.publish_date
        )
        row_hash = _semantic_hash(semantic_payload)
        change_watermark_config = getattr(self._storage, "change_watermark_config", None)

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                existing = conn.execute(
                    """
                    SELECT * FROM financial_facts
                    WHERE instrument_id = ? AND report_period = ?
                    """,
                    (snapshot.instrument_id, snapshot.report_period),
                ).fetchone()
                old_hash = None
                if existing is not None:
                    old_payload = dict(existing)
                    old_payload["facts_json"] = _deserialize_json(
                        old_payload.get("facts_json")
                    ) or {}
                    old_payload["lineage_json"] = _deserialize_json(
                        old_payload.get("lineage_json")
                    ) or {}
                    for key in (
                        "data_as_of", "ingestion_run_id", "created_at",
                        "updated_at", "row_hash", "row_version",
                    ):
                        old_payload.pop(key, None)
                    old_hash = existing["row_hash"] or _semantic_hash(old_payload)
                row_version = (
                    int(existing["row_version"] or 1) + 1
                    if existing and old_hash != row_hash
                    else 1
                )
                if existing and old_hash == row_hash:
                    row_version = int(existing["row_version"] or 1)
                self._upsert_financial_core_fact_row(
                    conn, snapshot, table_name="financial_facts", facts_json=facts_json,
                    row_hash=row_hash, row_version=row_version,
                    ingestion_run_id=ingestion_run_id, now=now,
                )
                self._upsert_financial_core_fact_row(
                    conn, snapshot, table_name="financial_core_facts_hot", facts_json=facts_json,
                    row_hash=row_hash, row_version=row_version,
                    ingestion_run_id=ingestion_run_id, now=now,
                )
                changelog_written = False
                if existing is None or old_hash != row_hash:
                    lineage = snapshot.lineage_json or {}
                    changelog_written = append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="financial",
                        dataset="financial_facts",
                        change_type="update" if existing else "insert",
                        business_key={
                            "instrument_id": snapshot.instrument_id,
                            "report_period": snapshot.report_period,
                            "statement_family": snapshot.statement_family,
                            "source_file_id": snapshot.source_file_id,
                        },
                        instrument_id=snapshot.instrument_id,
                        period=snapshot.report_period,
                        old_hash=old_hash,
                        new_hash=row_hash,
                        row_version=row_version,
                        source=snapshot.source,
                        source_mode=snapshot.source_mode,
                        source_profile=str(
                            lineage.get("mapping_version")
                            or lineage.get("parser_version")
                            or snapshot.schema_version
                        ),
                        ingestion_run_id=ingestion_run_id,
                        changed_at=now,
                    )
                conn.commit()
        stats = {
            "inserted": int(existing is None),
            "changed": int(existing is not None and old_hash != row_hash),
            "unchanged": int(existing is not None and old_hash == row_hash),
            "changelog_written": int(changelog_written),
        }
        return stats if return_stats else None

    def upsert_financial_indicator_snapshot(
        self,
        snapshot: FinancialIndicatorSnapshot,
        *,
        ingestion_run_id: Optional[int] = None,
    ) -> None:
        """Upsert one derived financial indicator row."""
        now = get_shanghai_time().isoformat()
        indicators_json = json.dumps(
            snapshot.indicators_json, ensure_ascii=False, sort_keys=True
        )

        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                self._upsert_financial_indicator_row(
                    conn, snapshot, table_name="financial_indicator_snapshots",
                    indicators_json=indicators_json, ingestion_run_id=ingestion_run_id, now=now,
                )
                self._upsert_financial_indicator_row(
                    conn, snapshot, table_name="financial_indicator_snapshots_hot",
                    indicators_json=indicators_json, ingestion_run_id=ingestion_run_id, now=now,
                )
                conn.commit()

    def clear_financial_source_fact_comparison_results(self) -> int:
        """Drop prior-run comparison rows; the table keeps only the latest run."""
        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                cursor = conn.execute(
                    "DELETE FROM financial_source_fact_comparison_results"
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def insert_financial_source_fact_comparison_records(
        self,
        records: List[Dict[str, Any]],
        *,
        run_id: Optional[int] = None,
    ) -> int:
        """Persist one run's comparison and sanity records (process data)."""
        if not records:
            return 0
        now = get_shanghai_time().isoformat()
        with self._storage.financial_database_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                inserted = 0
                for record in records:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO financial_source_fact_comparison_results (
                            run_id, instrument_id, report_period, canonical_fact,
                            record_kind, official_source, official_value,
                            fallback_source, fallback_value, relative_diff,
                            detail_json, compared_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            str(record.get("instrument_id") or ""),
                            str(record.get("report_period") or ""),
                            str(record.get("canonical_fact") or ""),
                            str(record.get("record_kind") or ""),
                            record.get("official_source"),
                            record.get("official_value"),
                            record.get("fallback_source"),
                            record.get("fallback_value"),
                            record.get("relative_diff"),
                            json.dumps(
                                record.get("detail_json") or {},
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                            now,
                        ),
                    )
                    inserted += 1
                conn.commit()
                return inserted

    @staticmethod
    def _is_share_unit(unit: Optional[str]) -> bool:
        normalized = str(unit or "").strip().lower()
        return normalized in {"share", "shares", "股"}

    @staticmethod
    def _build_financial_source_file_id(manifest: FinancialSourceFileManifest) -> str:
        identity = {
            "source": manifest.source,
            "source_mode": manifest.source_mode,
            "instrument_id": manifest.instrument_id,
            "exchange": manifest.exchange,
            "report_period": manifest.report_period,
            "report_type": manifest.report_type,
            "filing_id": manifest.filing_id,
            "source_url": manifest.source_url,
            "content_hash": manifest.content_hash,
        }
        raw = json.dumps(identity, ensure_ascii=False, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @staticmethod
    def _financial_dimensions_hash(dimensions_json: Dict[str, Any]) -> str:
        if not dimensions_json:
            return ""
        raw = json.dumps(dimensions_json, ensure_ascii=False, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @classmethod
    def _financial_numeric_fact_row_hash(cls, row: sqlite3.Row) -> str:
        if row["row_hash"]:
            return str(row["row_hash"])
        old_payload = dict(row)
        old_payload["dimensions_json"] = _deserialize_json(
            old_payload.get("dimensions_json")
        ) or {}
        old_payload["raw_fact_json"] = _deserialize_json(
            old_payload.get("raw_fact_json")
        ) or {}
        for key in (
            "dimensions_hash", "ingestion_run_id", "created_at",
            "updated_at", "row_hash", "row_version",
        ):
            old_payload.pop(key, None)
        return _semantic_hash(old_payload)

    @classmethod
    def _upsert_financial_numeric_fact_row(
        cls,
        conn: sqlite3.Connection,
        fact: FinancialNumericFactSnapshot,
        *,
        table_name: str,
        ingestion_run_id: Optional[int],
        change_watermark_config: Optional[Dict[str, Any]],
        now: str,
    ) -> Dict[str, int]:
        _assert_financial_table_name(
            table_name,
            {
                "financial_numeric_facts",
                "financial_numeric_facts_hot",
                "financial_numeric_facts_history",
            },
        )
        dimensions_json = _json_text(fact.dimensions_json)
        raw_fact_json = _json_text(fact.raw_fact_json)
        dimensions_hash = cls._financial_dimensions_hash(fact.dimensions_json)
        value_text = fact.value_text
        if value_text is None and fact.fact_value is not None:
            value_text = str(fact.fact_value)
        semantic_payload = asdict(fact)
        semantic_payload["context_id"] = fact.context_id or ""
        semantic_payload["unit"] = fact.unit or ""
        semantic_payload["value_text"] = value_text
        row_hash = _semantic_hash(semantic_payload)
        existing = conn.execute(
            f"""
            SELECT * FROM {table_name}
            WHERE source_file_id = ? AND fact_name = ?
              AND context_id = ? AND unit = ? AND dimensions_hash = ?
            """,
            (
                fact.source_file_id, fact.fact_name,
                fact.context_id or "", fact.unit or "", dimensions_hash,
            ),
        ).fetchone()
        old_hash = cls._financial_numeric_fact_row_hash(existing) if existing is not None else None
        row_version = (
            int(existing["row_version"] or 1) + 1
            if existing and old_hash != row_hash
            else 1
        )
        if existing and old_hash == row_hash:
            row_version = int(existing["row_version"] or 1)

        conn.execute(
            f"""
            INSERT INTO {table_name} (
                source_file_id, instrument_id, symbol, exchange, report_period,
                report_type, statement_family, fact_name, canonical_fact_name,
                canonical_statement_family, canonical_semantic, canonical_unit,
                canonical_version, taxonomy_namespace, context_id, unit,
                decimals, precision, period_start, period_end, instant, currency,
                fact_value, value_text, dimensions_hash, dimensions_json,
                parser_version, source, source_mode, raw_fact_json,
                row_hash, row_version, ingestion_run_id, created_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT(source_file_id, fact_name, context_id, unit, dimensions_hash)
            DO UPDATE SET
                instrument_id = excluded.instrument_id, symbol = excluded.symbol,
                exchange = excluded.exchange, report_period = excluded.report_period,
                report_type = excluded.report_type, statement_family = excluded.statement_family,
                canonical_fact_name = excluded.canonical_fact_name,
                canonical_statement_family = excluded.canonical_statement_family,
                canonical_semantic = excluded.canonical_semantic,
                canonical_unit = excluded.canonical_unit,
                canonical_version = excluded.canonical_version,
                taxonomy_namespace = excluded.taxonomy_namespace,
                decimals = excluded.decimals, precision = excluded.precision,
                period_start = excluded.period_start, period_end = excluded.period_end,
                instant = excluded.instant, currency = excluded.currency,
                fact_value = excluded.fact_value, value_text = excluded.value_text,
                dimensions_json = excluded.dimensions_json,
                parser_version = excluded.parser_version, source = excluded.source,
                source_mode = excluded.source_mode, raw_fact_json = excluded.raw_fact_json,
                row_hash = excluded.row_hash, row_version = excluded.row_version,
                ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
            """,
            (
                fact.source_file_id, fact.instrument_id, fact.symbol, fact.exchange,
                fact.report_period, fact.report_type, fact.statement_family, fact.fact_name,
                fact.canonical_fact_name, fact.canonical_statement_family,
                fact.canonical_semantic, fact.canonical_unit, fact.canonical_version,
                fact.taxonomy_namespace, fact.context_id or "", fact.unit or "",
                fact.decimals, fact.precision, fact.period_start, fact.period_end,
                fact.instant, fact.currency, fact.fact_value, value_text, dimensions_hash,
                dimensions_json, fact.parser_version, fact.source, fact.source_mode,
                raw_fact_json, row_hash, row_version, ingestion_run_id, now, now,
            ),
        )
        changelog_written = False
        if existing is None or old_hash != row_hash:
            changelog_written = append_change_record(
                conn,
                config=change_watermark_config,
                domain="financial",
                dataset="financial_numeric_facts",
                change_type="update" if existing else "insert",
                business_key={
                    "source_file_id": fact.source_file_id,
                    "instrument_id": fact.instrument_id,
                    "report_period": fact.report_period,
                    "fact_name": fact.fact_name,
                    "canonical_fact_name": fact.canonical_fact_name,
                    "context_id": fact.context_id or "",
                    "unit": fact.unit or "",
                    "dimensions_hash": dimensions_hash,
                },
                instrument_id=fact.instrument_id,
                period=fact.report_period,
                old_hash=old_hash,
                new_hash=row_hash,
                row_version=row_version,
                source=fact.source,
                source_mode=fact.source_mode,
                source_profile=fact.parser_version,
                ingestion_run_id=ingestion_run_id,
                changed_at=now,
            )
        return {
            "inserted": int(existing is None),
            "changed": int(existing is not None and old_hash != row_hash),
            "unchanged": int(existing is not None and old_hash == row_hash),
            "changelog_written": int(changelog_written),
        }

    @classmethod
    def _upsert_financial_core_fact_row(
        cls,
        conn: sqlite3.Connection,
        snapshot: FinancialFactsSnapshot,
        *,
        table_name: str,
        facts_json: str,
        row_hash: str,
        row_version: int,
        ingestion_run_id: Optional[int],
        now: str,
    ) -> None:
        _assert_financial_table_name(
            table_name,
            {"financial_facts", "financial_core_facts_hot", "financial_core_facts_history"},
        )
        lineage_json = _json_text(snapshot.lineage_json)
        data_available_date = snapshot.data_available_date or snapshot.publish_date
        conn.execute(
            f"""
            INSERT INTO {table_name} (
                instrument_id, symbol, exchange, report_period, report_type,
                statement_family, data_available_date, source_file_id, filing_id,
                publish_date, fiscal_year, fiscal_quarter, currency, schema_version,
                revenue, gross_profit, operating_profit, pre_tax_profit, net_income,
                operating_cf, total_cf, total_assets, total_liabilities, equity,
                equity_total, minority_equity, current_assets, current_liabilities,
                inventory, receivables, fixed_assets, intangible_assets,
                shares_outstanding, source, source_mode, data_as_of, facts_json,
                lineage_json, row_hash, row_version, ingestion_run_id,
                created_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT(instrument_id, report_period)
            DO UPDATE SET
                symbol = excluded.symbol, exchange = excluded.exchange,
                report_type = excluded.report_type, statement_family = excluded.statement_family,
                data_available_date = excluded.data_available_date,
                source_file_id = excluded.source_file_id, filing_id = excluded.filing_id,
                publish_date = excluded.publish_date, fiscal_year = excluded.fiscal_year,
                fiscal_quarter = excluded.fiscal_quarter, currency = excluded.currency,
                schema_version = excluded.schema_version, revenue = excluded.revenue,
                gross_profit = excluded.gross_profit, operating_profit = excluded.operating_profit,
                pre_tax_profit = excluded.pre_tax_profit, net_income = excluded.net_income,
                operating_cf = excluded.operating_cf, total_cf = excluded.total_cf,
                total_assets = excluded.total_assets, total_liabilities = excluded.total_liabilities,
                equity = excluded.equity, equity_total = excluded.equity_total,
                minority_equity = excluded.minority_equity,
                current_assets = excluded.current_assets,
                current_liabilities = excluded.current_liabilities,
                inventory = excluded.inventory, receivables = excluded.receivables,
                fixed_assets = excluded.fixed_assets, intangible_assets = excluded.intangible_assets,
                shares_outstanding = excluded.shares_outstanding, source = excluded.source,
                source_mode = excluded.source_mode, data_as_of = excluded.data_as_of,
                facts_json = excluded.facts_json, lineage_json = excluded.lineage_json,
                row_hash = excluded.row_hash, row_version = excluded.row_version,
                ingestion_run_id = excluded.ingestion_run_id, updated_at = excluded.updated_at
            """,
            (
                snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                snapshot.report_period, snapshot.report_type, snapshot.statement_family,
                data_available_date, snapshot.source_file_id, snapshot.filing_id,
                snapshot.publish_date, snapshot.fiscal_year, snapshot.fiscal_quarter,
                snapshot.currency, snapshot.schema_version, snapshot.revenue,
                snapshot.gross_profit, snapshot.operating_profit, snapshot.pre_tax_profit,
                snapshot.net_income, snapshot.operating_cf, snapshot.total_cf,
                snapshot.total_assets, snapshot.total_liabilities, snapshot.equity,
                snapshot.equity_total, snapshot.minority_equity, snapshot.current_assets,
                snapshot.current_liabilities, snapshot.inventory, snapshot.receivables,
                snapshot.fixed_assets, snapshot.intangible_assets, snapshot.shares_outstanding,
                snapshot.source, snapshot.source_mode, now, facts_json, lineage_json,
                row_hash, row_version, ingestion_run_id, now, now,
            ),
        )

    @classmethod
    def _upsert_financial_indicator_row(
        cls,
        conn: sqlite3.Connection,
        snapshot: FinancialIndicatorSnapshot,
        *,
        table_name: str,
        indicators_json: str,
        ingestion_run_id: Optional[int],
        now: str,
    ) -> None:
        _assert_financial_table_name(
            table_name,
            {
                "financial_indicator_snapshots",
                "financial_indicator_snapshots_hot",
                "financial_indicator_snapshots_history",
            },
        )
        conn.execute(
            _INDICATOR_UPSERT_SQL_TEMPLATE.format(table_name=table_name),
            (
                snapshot.instrument_id, snapshot.symbol, snapshot.exchange,
                snapshot.report_period, snapshot.publish_date, snapshot.fiscal_year,
                snapshot.fiscal_quarter, snapshot.currency, snapshot.schema_version,
                snapshot.gross_margin, snapshot.operating_margin, snapshot.net_margin,
                snapshot.roe, snapshot.roa, snapshot.current_ratio, snapshot.quick_ratio,
                snapshot.asset_liability_ratio, snapshot.revenue_per_share,
                snapshot.operating_cf_to_revenue, snapshot.operating_cf_to_net_income,
                snapshot.book_value_per_share, snapshot.source, snapshot.source_mode,
                now, indicators_json, ingestion_run_id, now, now,
            ),
        )
