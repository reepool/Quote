"""Read-only candidate rows, annual report asset records, universe/census reads, and coverage queries."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from .models import normalize_instrument_id, normalize_source
from .schema_store import (
    _confirmed_missing_evidence_error,
    _decode_row,
    _json_load,
    _optional_int,
    _snapshot_at_not_after,
)


class ReadinessQueries:
    """Read-only candidate rows, annual report asset records, universe/census reads, and coverage queries."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def list_candidate_rows(
        self,
        *,
        instrument_id: str | None = None,
        fiscal_year: int | None = None,
        source: str | None = None,
        source_announcement_id: str | None = None,
        attachment_ids: Iterable[str] | None = None,
        observation_cutoff: str | None = None,
        include_shadow: bool = False,
        prefer_content_observation: bool = False,
    ) -> list[dict[str, Any]]:
        """Return attachment observations plus newest evidence visible at cutoff.

        A bootstrap must not let a later observation hide the last evidence
        visible at its fixed cutoff.  Without a cutoff this retains the legacy
        newest-observation behavior used by daily consumers.

        Read-only report reconstruction may prefer the latest actual body:
        a later empty failed download is not replacement content. A newer
        observation with known bytes, even invalid, still takes precedence.
        Acquisition diagnostics retain the newest attempt by default.
        """
        clauses: list[str] = []
        params: list[Any] = []
        if instrument_id:
            clauses.append("a.instrument_id=?")
            params.append(normalize_instrument_id(instrument_id))
        if source:
            clauses.append("a.source=?")
            params.append(normalize_source(source))
        if source_announcement_id:
            clauses.append("a.source_announcement_id=?")
            params.append(str(source_announcement_id).strip())
        normalized_attachment_ids = tuple(
            dict.fromkeys(str(item).strip() for item in attachment_ids or () if item)
        )
        if attachment_ids is not None and not normalized_attachment_ids:
            return []
        if normalized_attachment_ids:
            clauses.append(
                "aa.attachment_id IN ("
                + ",".join("?" for _ in normalized_attachment_ids)
                + ")"
            )
            params.extend(normalized_attachment_ids)
        if not include_shadow:
            clauses.append(
                "(NOT EXISTS (SELECT 1 FROM official_attachment_versions av "
                "WHERE av.attachment_id=aa.attachment_id) OR EXISTS ("
                "SELECT 1 FROM official_attachment_versions av "
                "WHERE av.attachment_id=aa.attachment_id "
                "AND av.visibility_state='production'))"
            )
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._repo.connection() as conn:
            version_cutoff_clause = (
                "" if include_shadow else " AND v2.visibility_state='production'"
            )
            version_params: list[Any] = []
            content_order = (
                "CASE WHEN v2.content_hash IS NULL THEN 1 ELSE 0 END, "
                if prefer_content_observation else ""
            )
            if observation_cutoff is not None:
                version_cutoff_clause += (
                    " AND julianday(v2.version_available_at)<=julianday(?)"
                )
                version_params.append(str(observation_cutoff))
            rows = conn.execute(
                f"""
                SELECT
                    a.announcement_id, a.source, a.source_announcement_id,
                    a.title, a.instrument_id, a.exchange, a.published_at,
                    a.first_observed_at AS announcement_first_observed_at,
                    a.last_observed_at AS announcement_last_observed_at,
                    a.status AS announcement_status,
                    aa.attachment_id, aa.attachment_identity,
                    aa.source_attachment_id, aa.source_url,
                    aa.normalized_source_url, aa.name, aa.media_type,
                    aa.metadata_json AS attachment_metadata_json,
                    v.version_id, v.observation_key, v.content_hash,
                    v.final_url, v.retrieval_status, v.integrity_status,
                    v.attempt, v.observed_at, v.version_available_at,
                    v.available_time_source, v.available_time_precision,
                    v.response_evidence_json AS version_response_evidence_json,
                    v.content_length_observed, v.content_hash_observed,
                    v.temporary_path, v.temporary_bytes, v.quarantine_path,
                    v.metadata_json AS version_metadata_json,
                    v.visibility_state AS version_visibility_state,
                    a.metadata_json AS announcement_metadata_json,
                    b.canonical_path, b.content_length,
                    b.integrity_status AS blob_integrity_status
                FROM official_announcements a
                JOIN official_announcement_attachments aa
                  ON aa.announcement_id=a.announcement_id
                LEFT JOIN official_attachment_versions v
                  ON v.version_id=(
                    SELECT v2.version_id FROM official_attachment_versions v2
                    WHERE v2.attachment_id=aa.attachment_id
                      {version_cutoff_clause}
                    ORDER BY {content_order}v2.version_available_at DESC, v2.observed_at DESC,
                             v2.version_id DESC LIMIT 1
                  )
                LEFT JOIN official_document_blobs b ON b.content_hash=v.content_hash
                {where}
                ORDER BY a.published_at DESC, aa.attachment_id
                """,
                tuple(version_params + params),
            ).fetchall()
        output: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            metadata = _json_load(item.pop("attachment_metadata_json", None), {})
            item["announcement_metadata"] = _json_load(
                item.pop("announcement_metadata_json", None), {}
            )
            item["version_response_evidence"] = _json_load(
                item.pop("version_response_evidence_json", None), {}
            )
            item["version_metadata"] = _json_load(
                item.pop("version_metadata_json", None), {}
            )
            classification = metadata.get("asset_classification") or {}
            if fiscal_year is not None and _optional_int(
                classification.get("fiscal_year")
            ) != int(fiscal_year):
                continue
            item["attachment_metadata"] = metadata
            item["classification"] = classification
            output.append(item)
        return output

    def list_annual_report_asset_records(
        self,
        *,
        document_family: str = "annual_report",
        instrument_id: str | None = None,
        fiscal_year: int | None = None,
        source: str | None = None,
        source_announcement_id: str | None = None,
        integrity: str | None = None,
        acquisition_status: str | None = None,
        effective_state: str | None = None,
        asset_availability: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """List current and historical annual-report filing records locally."""
        bounded_limit = max(1, min(int(limit), 1000))
        bounded_offset = max(0, int(offset))
        clauses = ["document_family=?", "is_full_report=1"]
        params: list[Any] = [str(document_family).strip().lower()]
        for clause, value in (
            (
                "instrument_id=?",
                normalize_instrument_id(instrument_id) if instrument_id else None,
            ),
            ("fiscal_year=?", int(fiscal_year) if fiscal_year is not None else None),
            ("source=?", normalize_source(source) if source else None),
            (
                "source_announcement_id=?",
                str(source_announcement_id).strip() if source_announcement_id else None,
            ),
            ("integrity=?", str(integrity).strip() if integrity else None),
            (
                "acquisition_status=?",
                str(acquisition_status).strip() if acquisition_status else None,
            ),
            (
                "effective_state=?",
                str(effective_state).strip() if effective_state else None,
            ),
            (
                "asset_availability=?",
                str(asset_availability).strip() if asset_availability else None,
            ),
        ):
            if value is not None:
                clauses.append(clause)
                params.append(value)
        with self._repo.connection() as conn:
            rows = conn.execute(
                """
                WITH latest_versions AS (
                    SELECT ranked.* FROM (
                        SELECT version.*,
                               ROW_NUMBER() OVER (
                                   PARTITION BY version.attachment_id
                                   ORDER BY version.version_available_at DESC,
                                            version.observed_at DESC,
                                            version.version_id DESC
                               ) AS row_number
                        FROM official_attachment_versions AS version
                        WHERE version.visibility_state='production'
                    ) AS ranked WHERE ranked.row_number=1
                ),
                base AS (
                    SELECT
                        announcement.instrument_id,
                        CAST(json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.fiscal_year'
                        ) AS INTEGER) AS fiscal_year,
                        json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.report_period'
                        ) AS report_period,
                        announcement.source,
                        announcement.source_announcement_id,
                        announcement.announcement_id,
                        attachment.attachment_id,
                        attachment.source_attachment_id,
                        version.version_id AS observation_version,
                        version.version_available_at,
                        announcement.published_at,
                        json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.document_family'
                        ) AS document_family,
                        json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.variant'
                        ) AS variant,
                        CAST(COALESCE(json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.is_full_report'
                        ), 0) AS INTEGER) AS is_full_report,
                        json_extract(
                            attachment.metadata_json,
                            '$.asset_classification.vocabulary_version'
                        ) AS classification_vocabulary_version,
                        version.content_hash,
                        blob.content_length,
                        COALESCE(
                            blob.integrity_status,
                            version.integrity_status,
                            'unchecked'
                        ) AS integrity,
                        COALESCE(version.retrieval_status, 'metadata_only')
                            AS acquisition_status,
                        effective.asset_id,
                        effective.predecessor_asset_id,
                        effective.pending_candidate_id,
                        effective.activated_at,
                        COALESCE(
                            effective.last_checked_at,
                            announcement.last_observed_at
                        ) AS last_checked_at,
                        effective.decision_reasons_json,
                        effective.equivalent_source_filings_json,
                        effective.canonical_projection_policy_version,
                        effective.evidence_set_hash,
                        CASE
                            WHEN effective.asset_id IS NOT NULL
                                THEN effective.decision_state
                            WHEN announcement.status IN ('withdrawn', 'cancelled')
                                THEN 'withdrawn'
                            WHEN EXISTS (
                                SELECT 1 FROM official_annual_report_decisions decision
                                WHERE decision.predecessor_version_id=version.version_id
                            ) THEN 'superseded'
                            ELSE 'historical'
                        END AS effective_state,
                        CASE
                            WHEN effective.asset_id IS NOT NULL
                                THEN effective.availability
                            WHEN EXISTS (
                                SELECT 1 FROM official_annual_report_decisions decision
                                WHERE decision.predecessor_version_id=version.version_id
                            ) THEN 'superseded'
                            ELSE 'metadata_only'
                        END AS asset_availability
                    FROM official_announcements AS announcement
                    JOIN official_announcement_attachments AS attachment
                      ON attachment.announcement_id=announcement.announcement_id
                    LEFT JOIN latest_versions AS version
                      ON version.attachment_id=attachment.attachment_id
                    LEFT JOIN official_document_blobs AS blob
                      ON blob.content_hash=version.content_hash
                    LEFT JOIN effective_annual_reports AS effective
                      ON effective.version_id=version.version_id
                     AND effective.visibility_state='production'
                )
                SELECT * FROM base
                WHERE """
                + " AND ".join(clauses)
                + """
                ORDER BY instrument_id ASC, fiscal_year DESC,
                         published_at DESC, source ASC,
                         source_announcement_id ASC, attachment_id ASC,
                         COALESCE(observation_version, '') ASC
                LIMIT ? OFFSET ?
                """,
                tuple(params + [bounded_limit, bounded_offset]),
            ).fetchall()
        output: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["decision_reasons"] = _json_load(
                item.pop("decision_reasons_json", None), []
            )
            item["equivalent_source_filings"] = _json_load(
                item.pop("equivalent_source_filings_json", None), []
            )
            output.append(item)
        return output

    def get_universe_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_universe_snapshots WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        return (
            None
            if row is None
            else _decode_row(
                row,
                json_fields=(
                    "instrument_rows_json",
                    "indeterminate_rows_json",
                    "metadata_json",
                ),
            )
        )

    def get_listed_security_census_snapshot(
        self, census_snapshot_id: str
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_listed_security_census_snapshots "
                "WHERE census_snapshot_id=?",
                (str(census_snapshot_id),),
            ).fetchone()
        return (
            None
            if row is None
            else _decode_row(
                row,
                json_fields=(
                    "query_boundary_json",
                    "instrument_rows_json",
                    "metadata_json",
                ),
            )
        )

    def get_latest_complete_listed_security_census_snapshot(
        self,
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT *
                   FROM official_asset_listed_security_census_snapshots
                   WHERE status='complete'
                   ORDER BY snapshot_at DESC LIMIT 1"""
            ).fetchone()
        return (
            None
            if row is None
            else _decode_row(
                row,
                json_fields=(
                    "query_boundary_json",
                    "instrument_rows_json",
                    "metadata_json",
                ),
            )
        )

    def get_latest_complete_universe_snapshot(self) -> dict[str, Any] | None:
        return self._select_complete_universe_snapshot(as_of=None)

    def get_complete_universe_snapshot_as_of(self, as_of: str) -> dict[str, Any] | None:
        return self._select_complete_universe_snapshot(as_of=str(as_of).strip())

    def get_latest_full_market_universe_snapshot(self) -> dict[str, Any] | None:
        """Return the newest denominator with an independently paired census."""

        return self._select_full_market_universe_snapshot(as_of=None)

    def get_full_market_universe_snapshot_as_of(
        self, as_of: str
    ) -> dict[str, Any] | None:
        return self._select_full_market_universe_snapshot(as_of=str(as_of).strip())

    def _select_complete_universe_snapshot(
        self, *, as_of: str | None
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            rows = conn.execute(
                """SELECT * FROM official_asset_universe_snapshots
                   WHERE status='complete' AND source_complete=1
                   ORDER BY snapshot_at DESC"""
            ).fetchall()
        for row in rows:
            item = _decode_row(
                row,
                json_fields=(
                    "instrument_rows_json",
                    "indeterminate_rows_json",
                    "metadata_json",
                ),
            )
            if as_of is None or _snapshot_at_not_after(item.get("snapshot_at"), as_of):
                return item
        return None

    def _select_full_market_universe_snapshot(
        self, *, as_of: str | None
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            rows = conn.execute(
                """SELECT * FROM official_asset_universe_snapshots
                   WHERE status='complete' AND source_complete=1
                     AND paired_census_snapshot_id IS NOT NULL
                   ORDER BY snapshot_at DESC"""
            ).fetchall()
        for row in rows:
            item = _decode_row(
                row,
                json_fields=(
                    "instrument_rows_json",
                    "indeterminate_rows_json",
                    "metadata_json",
                ),
            )
            if as_of is not None and not _snapshot_at_not_after(
                item.get("snapshot_at"), as_of
            ):
                continue
            metadata = item.get("metadata") or item.get("metadata_json") or {}
            reconciliation = (
                metadata.get("census_reconciliation")
                if isinstance(metadata, Mapping)
                else None
            )
            if (
                isinstance(reconciliation, Mapping)
                and reconciliation.get("status") == "complete"
            ):
                return item
        return None

    def list_asset_coverage(
        self,
        universe_snapshot_id: str,
        *,
        instrument_ids: Iterable[str] | None = None,
        now: str | None = None,
        fingerprints: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        normalized_instrument_ids = tuple(
            dict.fromkeys(
                normalize_instrument_id(str(item))
                for item in instrument_ids or ()
                if item
            )
        )
        if instrument_ids is not None and not normalized_instrument_ids:
            return []
        clauses = ["universe_snapshot_id=?"]
        params: list[Any] = [universe_snapshot_id]
        if normalized_instrument_ids:
            clauses.append(
                "instrument_id IN ("
                + ",".join("?" for _ in normalized_instrument_ids)
                + ")"
            )
            params.extend(normalized_instrument_ids)
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_coverage WHERE "
                + " AND ".join(clauses)
                + " ORDER BY instrument_id",
                tuple(params),
            ).fetchall()
        output: list[dict[str, Any]] = []
        for row in rows:
            item = _decode_row(row, json_fields=("evidence_json",))
            if item["status"] == "confirmed_missing":
                evidence = item.get("evidence") or item.get("evidence_json") or {}
                error = _confirmed_missing_evidence_error(
                    evidence, item.get("evidence_expires_at")
                )
                expired = bool(
                    now
                    and (
                        item.get("evidence_expires_at")
                        or evidence.get("evidence_expires_at")
                    )
                    and str(
                        item.get("evidence_expires_at")
                        or evidence.get("evidence_expires_at")
                    )
                    <= str(now)
                )
                fingerprint_changed = False
                if fingerprints:
                    fingerprint_changed = any(
                        str(evidence.get(key) or "") != str(value or "")
                        for key, value in fingerprints.items()
                    )
                if error or expired or fingerprint_changed:
                    # Do not erase the durable negative evidence.  Consumers
                    # receive a non-terminal projection and must schedule a
                    # bounded repair before granting missing credit again.
                    item["status"] = "incomplete"
                    item["terminal_restore_blocked"] = error or (
                        "confirmed_missing evidence expired"
                        if expired
                        else "confirmed_missing evidence fingerprint changed"
                    )
            output.append(item)
        return output

    def get_latest_asset_coverage_for_query(
        self,
        *,
        instrument_id: str,
        query_fingerprint: str,
    ) -> dict[str, Any] | None:
        """Return the newest coverage checkpoint for one stable bootstrap query."""

        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_coverage
                   WHERE instrument_id=?
                     AND json_extract(evidence_json, '$.query_fingerprint')=?
                   ORDER BY updated_at DESC, universe_snapshot_id DESC
                   LIMIT 1""",
                (
                    normalize_instrument_id(instrument_id),
                    str(query_fingerprint),
                ),
            ).fetchone()
        return None if row is None else _decode_row(row, json_fields=("evidence_json",))

    def list_latest_asset_coverage_for_query(
        self,
        query_fingerprint: str,
    ) -> list[dict[str, Any]]:
        """Return one newest durable coverage checkpoint per instrument."""

        with self._repo.connection() as conn:
            rows = conn.execute(
                """WITH ranked AS (
                       SELECT coverage.*,
                              ROW_NUMBER() OVER (
                                  PARTITION BY instrument_id
                                  ORDER BY updated_at DESC,
                                           universe_snapshot_id DESC
                              ) AS query_rank
                       FROM official_asset_coverage AS coverage
                       WHERE json_extract(
                           evidence_json, '$.query_fingerprint'
                       )=?
                   )
                   SELECT * FROM ranked WHERE query_rank=1
                   ORDER BY instrument_id""",
                (str(query_fingerprint),),
            ).fetchall()
        return [_decode_row(row, json_fields=("evidence_json",)) for row in rows]
