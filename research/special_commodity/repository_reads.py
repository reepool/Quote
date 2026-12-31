"""SQLite read and query operations mixin for special commodity storage."""

from __future__ import annotations

import json
from datetime import datetime

from typing import Any, Dict, List, Optional, Sequence

from research.temporal_data_availability import require_aware

from .common import _row_to_dict


class SpecialCommodityReadMixin:
    """Read-only queries for special commodity storage."""

    def read_source_documents(
        self,
        *,
        source_profile: Optional[str] = None,
        include_content: bool = False,
    ) -> List[Dict[str, Any]]:
        where = "WHERE source_profile = ?" if source_profile else ""
        params: Sequence[Any] = (source_profile,) if source_profile else ()
        columns = "*" if include_content else """
            document_id, source_profile, source_url, document_number, title,
            published_date, retrieved_at, content_hash, content_type,
            parser_version, metadata_json, created_at, updated_at
        """
        with self.get_connection() as conn:
            rows = conn.execute(
                f"SELECT {columns} FROM commodity_source_documents {where} ORDER BY published_date, document_id",
                params,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def read_policy_candidates(self, *, review_status: Optional[str] = None) -> List[Dict[str, Any]]:
        where = "WHERE review_status = ?" if review_status else ""
        params: Sequence[Any] = (review_status,) if review_status else ()
        with self.get_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM commodity_policy_candidates {where} ORDER BY updated_at DESC, candidate_id",
                params,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def read_series_candidates(
        self,
        *,
        rollout_state: Optional[str] = None,
        category: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if rollout_state:
            clauses.append("rollout_state = ?")
            params.append(rollout_state)
        if category:
            clauses.append("category = ?")
            params.append(category)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM commodity_series_candidates {where} ORDER BY category, candidate_id",
                params,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def read_master_governance(
        self, series_ids: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        normalized = sorted({str(value).strip() for value in series_ids if str(value).strip()})
        if not normalized:
            return {}
        placeholders = ",".join("?" for _ in normalized)
        with self.get_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM commodity_master_governance WHERE series_id IN ({placeholders})",
                normalized,
            ).fetchall()
        result: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            record = _row_to_dict(row)
            try:
                record["metadata"] = json.loads(str(record.get("metadata_json") or "{}"))
            except (TypeError, ValueError, json.JSONDecodeError):
                record["metadata"] = {}
            result[str(record["series_id"])] = record
        return result

    def get_series(self, series_id: str) -> Optional[Dict[str, Any]]:
        """Return one local special-commodity price series by stable id."""
        normalized = str(series_id or "").strip()
        if not normalized:
            return None
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM commodity_price_series WHERE series_id = ?",
                (normalized,),
            ).fetchone()
        return _row_to_dict(row) if row is not None else None

    def read_dictionary(self) -> Dict[str, Any]:
        with self.get_connection() as conn:
            instruments = [_row_to_dict(row) for row in conn.execute("SELECT * FROM commodity_price_instruments ORDER BY commodity_id")]
            series = [_row_to_dict(row) for row in conn.execute("SELECT * FROM commodity_price_series ORDER BY series_id")]
            master_governance = [
                _row_to_dict(row)
                for row in conn.execute(
                    "SELECT * FROM commodity_master_governance ORDER BY series_id"
                )
            ]
            series_candidates = [
                _row_to_dict(row)
                for row in conn.execute(
                    "SELECT * FROM commodity_series_candidates ORDER BY category, candidate_id"
                )
            ]
        return {
            "instruments": instruments,
            "series": series,
            "master_governance": master_governance,
            "series_candidates": series_candidates,
        }

    def read_publication_calendar(
        self,
        *,
        series_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if series_id:
            clauses.append("series_id = ?")
            params.append(series_id)
        if start_date:
            clauses.append("observation_date >= ?")
            params.append(start_date)
        if end_date:
            clauses.append("observation_date <= ?")
            params.append(end_date)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM commodity_publication_calendar
                {where}
                ORDER BY series_id, observation_date
                """,
                params,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def read_observations(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        available_at_lte: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses = ["o.series_id = ?"]
        params: List[Any] = [series_id]
        if start_date:
            clauses.append("o.observation_date >= ?")
            params.append(start_date)
        if end_date:
            clauses.append("o.observation_date <= ?")
            params.append(end_date)
        join = ""
        select = "o.*"
        if available_at_lte is not None:
            cutoff = datetime.fromisoformat(str(available_at_lte).replace("Z", "+00:00"))
            require_aware(cutoff, field_name="available_at_lte")
            join = """
                JOIN commodity_publication_calendar c
                  ON c.series_id = o.series_id
                 AND c.observation_date = o.observation_date
                 AND c.source_profile = o.source_profile
            """
            clauses.extend(
                [
                    "c.available_at IS NOT NULL",
                    "julianday(c.available_at) <= julianday(?)",
                ]
            )
            params.append(cutoff.isoformat())
            select = (
                "o.*, c.available_at, c.availability_quality, "
                "c.release_status"
            )
        with self.get_connection() as conn:
            return [
                _row_to_dict(row)
                for row in conn.execute(
                    f"SELECT {select} FROM commodity_price_observations o "
                    f"{join} WHERE {' AND '.join(clauses)} "
                    "ORDER BY o.observation_date",
                    params,
                )
            ]

    def latest_observations(self) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT o.*
                FROM commodity_price_observations o
                JOIN (
                    SELECT series_id, MAX(observation_date) AS latest_date
                    FROM commodity_price_observations
                    GROUP BY series_id
                ) latest
                ON latest.series_id = o.series_id
                AND latest.latest_date = o.observation_date
                ORDER BY o.series_id
                """
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def read_policy_events(
        self,
        *,
        commodity_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if commodity_id:
            clauses.append("commodity_id = ?")
            params.append(commodity_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM commodity_policy_events
                {where}
                ORDER BY effective_start, commodity_id, policy_type
                """,
                params,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]
